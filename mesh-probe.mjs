#!/usr/bin/env node
import { loadMachines } from "./network.mjs";
import { probePeers } from "./probe.mjs";

const usage = `Usage: mesh-probe

Probe every peer in machines.json over SSH and record reachability in
MESH_DIR/probe.json (default ~/.agent-mesh). Prints one line per peer.
Exit 1 if any peer is unreachable, 2 on configuration errors.
`;

if (process.argv.length > 2) {
    process.stdout.write(usage);
    process.exit(process.argv[2] === "--help" || process.argv[2] === "-h" ? 0 : 2);
}
try {
    const config = loadMachines();
    if (!config || Object.keys(config.peers).length === 0) {
        process.stdout.write("No peers configured.\n");
    } else {
        const state = await probePeers(config);
        for (const [peer, s] of Object.entries(state).sort()) {
            process.stdout.write(s.ok
                ? `${peer}: ok ${s.rtt_ms}ms, ${s.active_sessions} active\n`
                : `${peer}: UNREACHABLE x${s.failures}, last ok ${s.last_ok ?? "never"} (${s.error})\n`);
        }
        process.exitCode = Object.values(state).every((s) => s.ok) ? 0 : 1;
    }
} catch (error) {
    process.stderr.write(`mesh-probe: ${error.message}\n`);
    process.exitCode = 2;
}
