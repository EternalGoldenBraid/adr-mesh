import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { probePeers, readProbeState } from "./probe.mjs";
import { createRouter } from "./router.mjs";
import { openStore } from "./store.mjs";

test("probe keeps last_ok and counts consecutive failures, and discovery reports them", async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "probe-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    const path = join(dir, "probe.json");
    const config = { machine: "a", peers: { gpu: {}, other: {} } };
    let gpuUp = true;
    const request = async (peer) => {
        if (peer === "gpu" && !gpuUp) throw new Error("SSH to \"gpu\" failed: timed out");
        return { agents: [{ repo: "r", session_id: "s1" }, { repo: "r", session_id: "s2" }] };
    };

    await probePeers(config, { request, path, now: () => 1_000 });
    gpuUp = false;
    await probePeers(config, { request, path, now: () => 2_000 });
    const state = await probePeers(config, { request, path, now: () => 3_000 });

    assert.equal(state.other.ok, true);
    assert.equal(state.other.active_sessions, 2);
    assert.deepEqual(
        { ok: state.gpu.ok, failures: state.gpu.failures, last_ok: state.gpu.last_ok },
        { ok: false, failures: 2, last_ok: new Date(1_000).toISOString() },
    );
    assert.deepEqual(readProbeState(path), state);

    const store = openStore(join(dir, "mesh.db"));
    t.after(() => store.close());
    const router = createRouter(store, config, request, () => readProbeState(path));
    const listed = await router.listAgents("self", { machine: "all" });
    assert.deepEqual(
        listed.unreachable.map(({ machine, last_ok, failures }) => ({ machine, last_ok, failures })),
        [{ machine: "gpu", last_ok: new Date(1_000).toISOString(), failures: 2 }],
    );
});
