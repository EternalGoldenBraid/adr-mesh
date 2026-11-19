#!/usr/bin/env node
import { hostname } from "node:os";
import { join } from "node:path";
import { joinMesh } from "./node.mjs";
import { dataDirectory, loadMachines } from "./network.mjs";
import { createRouter } from "./router.mjs";
import { openStore } from "./store.mjs";

const usage = `Usage: mesh-bell (--face FACE_ID | --to SESSION_ID [--machine NAME]) [--name NAME] [--host HOST] [--stdin | "text"]

Post a completion bell to this machine's mesh. The sender is kind=script,
identified as NAME@HOST (defaults: mesh-bell and this hostname).
--machine sends --to a session on an enrolled peer machine (machines.json) through
the router, as send_message machine=NAME does; it is not valid with --face.
--stdin reads UTF-8 text from stdin, useful for safe delivery over SSH.
MESH_DIR selects the local database directory (default ~/.agent-mesh).
Exit 0 means accepted into the local inbox/face log, not read by an agent.
Face members are pinged using the normal once-until-read room policy.
`;

let me;
try {
    const args = process.argv.slice(2);
    if (args.length === 1 && ["--help", "-h"].includes(args[0])) {
        process.stdout.write(usage);
    } else {
        const options = {};
        let text;
        for (let i = 0; i < args.length; i++) {
            const arg = args[i];
            if (["--face", "--to", "--name", "--host", "--machine"].includes(arg)) {
                if (options[arg] !== undefined || !args[i + 1] || args[i + 1].startsWith("--")) {
                    throw new Error(`Missing or repeated ${arg}.`);
                }
                options[arg] = args[++i];
            } else if (arg === "--stdin") {
                if (options.stdin) throw new Error("Repeated --stdin.");
                options.stdin = true;
            } else if (arg === "--") {
                if (text !== undefined || args.length !== i + 2) throw new Error("Provide one quoted text argument.");
                text = args[++i];
            } else {
                if (arg.startsWith("-") || text !== undefined) throw new Error(`Unexpected argument: ${arg}`);
                text = arg;
            }
        }
        if (Boolean(options["--face"]) === Boolean(options["--to"])) {
            throw new Error("Provide exactly one of --face or --to.");
        }
        if (options["--machine"] && !options["--to"]) throw new Error("--machine requires --to.");
        if (options.stdin && text !== undefined) throw new Error("Use either --stdin or a text argument.");
        // Bound pipe input as well as messages; a runaway producer must fail rather than exhaust memory.
        if (options.stdin) {
            const chunks = [];
            let bytes = 0;
            for await (const chunk of process.stdin) {
                bytes += chunk.length;
                if (bytes > 10_240) throw new Error("Content exceeds the 10240-byte UTF-8 limit.");
                chunks.push(chunk);
            }
            text = Buffer.concat(chunks).toString("utf8");
        }
        if (typeof text !== "string" || !text.trim() || Buffer.byteLength(text) > 10_240) {
            throw new Error("Provide nonempty text of at most 10240 UTF-8 bytes.");
        }
        const name = options["--name"] ?? "mesh-bell";
        const host = options["--host"] ?? hostname();
        if ([name, host].some(value => !value.trim() || value.length > 200 || /[\x00-\x1f\x7f]/.test(value))) {
            throw new Error("Name and host must be nonempty, single-line strings of at most 200 characters.");
        }
        me = joinMesh({ name: `${name}@${host}`, kind: "script" });
        let router, routerStore;
        const result = options["--machine"]
            ? await (async () => {
                routerStore = openStore(join(dataDirectory, "agent-mesh.db"));
                router = createRouter(routerStore, loadMachines());
                return router.sendMessage(me.sessionId, { recipient_session_id: options["--to"], content: text, priority: "high", machine: options["--machine"] });
            })().finally(() => routerStore?.close())
            : options["--face"]
            ? me.faces.post(options["--face"], text, "high")
            : me.send({ recipient_session_id: options["--to"], content: text, priority: "high" });
        if (result.error) throw new Error(result.error);
        process.stdout.write(`${JSON.stringify(result)}\n`);
    }
} catch (error) {
    process.stderr.write(`mesh-bell: ${error.message}\n`);
    process.exitCode = 1;
} finally {
    me?.close();
}
