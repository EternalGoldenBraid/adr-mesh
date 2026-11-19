import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { dataDirectory, requestPeer } from "./network.mjs";

export const probeStatePath = join(dataDirectory, "probe.json");

export function readProbeState(path = probeStatePath) {
    try {
        return JSON.parse(readFileSync(path, "utf8"));
    } catch (error) {
        if (error.code === "ENOENT" || error instanceof SyntaxError) return {};
        throw error;
    }
}

/**
 * Probe every enrolled peer once and persist per-peer reachability. The state keeps
 * last_ok and consecutive failures so a transient SSH failure is distinguishable
 * from a peer that has been down for a while. Times come from this machine's clock.
 */
export async function probePeers(config, { request = (peer, op, data) => requestPeer(config, peer, op, data), path = probeStatePath, now = () => Date.now() } = {}) {
    const previous = readProbeState(path);
    const state = {};
    await Promise.all(Object.keys(config.peers).map(async (peer) => {
        const started = now();
        const before = previous[peer] || {};
        try {
            const result = await request(peer, "list", { status: "active" });
            state[peer] = { ok: true, rtt_ms: now() - started, last_ok: new Date(started).toISOString(), last_try: new Date(started).toISOString(), failures: 0, active_sessions: result.agents.length };
        } catch (error) {
            state[peer] = { ok: false, error: error.message, last_ok: before.last_ok ?? null, last_try: new Date(started).toISOString(), failures: (before.failures ?? 0) + 1 };
        }
    }));
    mkdirSync(join(path, ".."), { recursive: true });
    writeFileSync(`${path}.tmp`, JSON.stringify(state, null, 2));
    renameSync(`${path}.tmp`, path);
    return state;
}
