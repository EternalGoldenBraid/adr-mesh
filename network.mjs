import { lstatSync, readFileSync } from "node:fs";
import { execFile } from "node:child_process";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

export const meshDirectory = dirname(fileURLToPath(import.meta.url));
// Machine-local state (database, machines.json) lives in MESH_DIR, default ~/.agent-mesh.
// A checkout that still holds a real database file beside the code keeps using it until that file is moved.
function resolveDataDirectory() {
    if (process.env?.MESH_DIR) return process.env.MESH_DIR;
    try {
        if (lstatSync(join(meshDirectory, "agent-mesh.db")).isFile()) return meshDirectory;
    } catch (error) {
        if (error.code !== "ENOENT") throw error;
    }
    return join(homedir(), ".agent-mesh");
}
export const dataDirectory = resolveDataDirectory();
const machinePattern = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$/;
export const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Load per-machine enrollment and SSH routes. Only a missing file means local-only;
 * malformed or unreadable configuration is an explicit startup error.
 */
export function loadMachines(path = join(dataDirectory, "machines.json")) {
    let text;
    try {
        text = readFileSync(path, "utf8");
    } catch (error) {
        if (error.code === "ENOENT") return null;
        throw error;
    }
    const config = JSON.parse(text);
    const validMachine = (name) => typeof name === "string" && machinePattern.test(name)
        && !["local", "all"].includes(name);
    if (!config || !validMachine(config.machine) || !config.peers
        || typeof config.peers !== "object" || Array.isArray(config.peers)) {
        throw new Error("machines.json requires a machine ID and a peers object.");
    }
    for (const [machine, peer] of Object.entries(config.peers)) {
        if (!validMachine(machine) || machine === config.machine
            || !peer || typeof peer.ssh !== "string" || !/^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/.test(peer.ssh)
            || typeof peer.helper !== "string" || !peer.helper.startsWith("/")
            || typeof peer.node !== "string" || !peer.node.startsWith("/")
            || /[\0\r\n]/.test(peer.helper + peer.node)) {
            throw new Error(`Invalid peer configuration for "${machine}": use an SSH alias and absolute helper/node paths.`);
        }
    }
    return config;
}

/** Reject malformed wire data before the helper mutates its local database. */
export function validateEnvelope(envelope) {
    const identity = (value) => value && typeof value === "object"
        && typeof value.machine === "string" && machinePattern.test(value.machine)
        && typeof value.session === "string" && value.session.length > 0 && value.session.length <= 256
        && typeof value.repo === "string" && value.repo.length > 0 && value.repo.length <= 1024;
    if (!envelope || envelope.version !== 1 || !uuidPattern.test(envelope.id)
        || !identity(envelope.source) || !identity(envelope.destination)
        || typeof envelope.content !== "string" || Buffer.byteLength(envelope.content, "utf8") > 10_240
        || !["low", "normal", "high", "urgent"].includes(envelope.priority)
        || (envelope.replyTo !== null && !uuidPattern.test(envelope.replyTo))
        || typeof envelope.createdAt !== "string" || !Number.isFinite(Date.parse(envelope.createdAt))) {
        throw new Error("Invalid mesh transfer envelope.");
    }
}

// SSH sends its command through the remote login shell, even with execFile locally.
// Only configured executable paths enter that command; message data uses stdin.
const quote = (value) => `'${value.replaceAll("'", "'\\''")}'`;

/**
 * Run one bounded JSON request over an existing, externally authenticated SSH route.
 * Never prompt for passwords or accept new host keys. Rejections include transport
 * failures, incompatible responses, and explicit application errors from the peer.
 */
export function requestPeer(config, machine, operation, data = {}) {
    const peer = config && Object.hasOwn(config.peers, machine) ? config.peers[machine] : null;
    if (!peer) return Promise.reject(new Error(`Machine "${machine}" is not configured.`));
    const request = JSON.stringify({ version: 1, machine, operation, ...data });
    return new Promise((resolve, reject) => {
        const child = execFile("ssh", [
            "-T", "-x", "-a", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
            "-o", "ConnectTimeout=10", "-o", "ConnectionAttempts=1",
            "--", peer.ssh, `${quote(peer.node)} ${quote(peer.helper)}`,
        ], { timeout: 15_000, maxBuffer: 1_048_576, windowsHide: true }, (error, stdout, stderr) => {
            if (error) {
                reject(new Error(`SSH to "${machine}" failed: ${stderr.trim() || error.message}`));
                return;
            }
            try {
                const response = JSON.parse(stdout);
                if (!response || response.version !== 1 || typeof response.ok !== "boolean") {
                    throw new Error("Invalid mesh helper response.");
                }
                if (!response.ok) throw new Error(response.error || "Remote mesh request failed.");
                if (response.machine !== machine) throw new Error("Remote helper machine identity mismatch.");
                resolve(response.result);
            } catch (error) {
                reject(new Error(`Mesh request to "${machine}" failed: ${error.message}`));
            }
        });
        child.stdin.on("error", (error) => {
            if (error.code !== "EPIPE") reject(error);
        });
        child.stdin.end(request);
    });
}
