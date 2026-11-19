import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";
import test from "node:test";
import { openStore } from "./store.mjs";

function authFixture(t) {
    const root = mkdtempSync(join(tmpdir(), "mesh-script-auth-"));
    const store = openStore(join(root, "agent-mesh.db"));
    t.after(() => { store.close(); rmSync(root, { recursive: true }); });
    for (const id of ["a", "b", "c", "outsider"]) store.register(id, { cwd: "/test", repo: id });
    const { faceId } = store.openFace("a", { members: ["b", "c"], topic: "run" });
    return { store, faceId };
}

test("only members or active self-registered script nodes can post to an existing face", t => {
    const { store, faceId } = authFixture(t);
    assert.match(store.postToFace("outsider", faceId, "agent nonmember").error, /not a member/);
    assert.match(store.postToFace("unknown", faceId, "unregistered").error, /not a member/);
    store.register("site", { cwd: "/test", repo: "site", kind: "site" });
    assert.match(store.postToFace("site", faceId, "site nonmember").error, /not a member/);
    store.register("script", { cwd: "/test", repo: "train@gpu", kind: "script" });
    assert.equal(store.postToFace("script", faceId, "run done").error, undefined);
    assert.match(store.postToFace("script", "missing", "done").error, /does not exist/);
    assert.match(store.postToFace("script", faceId, " ").error, /nonempty/);
    assert.match(store.readFace("script", faceId).error, /not a member/);
    assert.deepEqual(store.faceLog("a", faceId).members.sort(), ["a", "b", "c"]);
    store.stop("script");
    assert.match(store.postToFace("script", faceId, "stopped").error, /not a member/);
    // Identity is caller supplied, not authenticated: any trusted local process can register again.
    store.register("script", { cwd: "/test", repo: "train@gpu", kind: "script" });
    assert.equal(store.postToFace("script", faceId, "active again").error, undefined);
});

test("nonmember script posts preserve face log, ping deduplication and read cursors", t => {
    const { store, faceId } = authFixture(t);
    store.register("script", { cwd: "/test", repo: "train@gpu", kind: "script" });
    const first = store.postToFace("script", faceId, "run done");
    assert.deepEqual(first.pinged.sort(), ["a", "b", "c"]);
    const posts = store.readFace("a", faceId).posts;
    assert.equal(posts.length, 1);
    assert.equal(posts[0].content, "run done");
    assert.equal(posts[0].sender_repo, "train@gpu");
    assert.deepEqual(store.postToFace("script", faceId, "next run").pinged, ["a"]);
    assert.equal(store.inbox("b").unreadCount, 1);
    assert.equal(store.readFace("b", faceId).posts.length, 2);
    assert.deepEqual(store.faceLog("a", faceId).members.sort(), ["a", "b", "c"]);
});

function fixture(t) {
    const root = mkdtempSync(join(tmpdir(), "mesh-bell-"));
    const store = openStore(join(root, "agent-mesh.db"));
    t.after(() => { store.close(); rmSync(root, { recursive: true }); });
    for (const id of ["a", "b", "c", "outsider"]) store.register(id, { cwd: "/test", repo: id });
    const { faceId } = store.openFace("a", { members: ["b", "c"], topic: "run" });
    const bell = (...args) => spawnSync(process.execPath, [fileURLToPath(new URL("./mesh-bell.mjs", import.meta.url)), ...args], {
        env: { ...process.env, MESH_DIR: root }, encoding: "utf8", timeout: 5000,
    });
    return { store, faceId, bell, root };
}

test("script bells post to a face without joining, retaining room ping/read semantics", t => {
    const { store, faceId, bell } = fixture(t);
    assert.match(store.postToFace("outsider", faceId, "not a script").error, /not a member/);
    const result = bell("--face", faceId, "--name", "train", "--host", "gpu", "run done");
    assert.equal(result.status, 0, result.stderr);
    assert.deepEqual(JSON.parse(result.stdout).pinged.sort(), ["a", "b", "c"]);
    const post = store.readFace("a", faceId).posts[0];
    assert.equal(post.content, "run done");
    assert.equal(post.sender_repo, "train@gpu");
    const sender = store.listAgents("all").agents.find(a => a.session_id === post.sender_session_id);
    assert.equal(sender.kind, "script");
    assert.equal(sender.status, "stopped");
    assert.deepEqual(store.faceLog("a", faceId).members.sort(), ["a", "b", "c"]);
    const again = bell("--face", faceId, "next run done");
    assert.equal(again.status, 0, again.stderr);
    assert.deepEqual(JSON.parse(again.stdout).pinged, ["a"]);
    assert.equal(store.inbox("b").unreadCount, 1);
    assert.equal(store.readFace("b", faceId).posts.length, 2);
});

test("direct bells accept literal stdin safely and reject stopped/missing targets", t => {
    const { store, bell, root } = fixture(t);
    const text = "done: 'quotes' $(touch /not-executed)\nsecond line ☃";
    const result = spawnSync(process.execPath, [fileURLToPath(new URL("./mesh-bell.mjs", import.meta.url)),
        "--to", "a", "--stdin", "--name", "test", "--host", "gpu"], {
        env: { ...process.env, MESH_DIR: root }, encoding: "utf8", input: text, timeout: 5000,
    });
    assert.equal(result.status, 0, result.stderr);
    assert.equal(store.inbox("a").messages[0].content, text);
    assert.equal(store.inbox("a").messages[0].sender_repo, "test@gpu");
    store.stop("a");
    for (const args of [["--to", "a", "done"], ["--to", "missing", "done"], ["--face", "missing", "done"]]) {
        const failed = bell(...args);
        assert.equal(failed.status, 1);
        assert.match(failed.stderr, /not active|does not exist/);
        assert.equal(failed.stdout, "");
    }
    assert.equal(store.listAgents("active").agents.some(a => a.kind === "script"), false);
});

test("CLI rejects ambiguous/invalid content and supports help without a sender", t => {
    const { store, bell, faceId } = fixture(t);
    const before = store.listAgents("all").agents.length;
    for (const args of [[], ["--face", faceId], ["--to", "a", "--face", faceId, "done"],
        ["--to", "a", "--to", "b", "done"], ["--to", "a", " "], ["--to", "a", "é".repeat(5121)],
        ["--to", "a", "--stdin", "done"], ["--to", "a", "--host", "bad\nhost", "done"],
        ["--to", "a", "extra", "text"], ["--to", "a", "--unknown"]]) {
        const result = bell(...args);
        assert.equal(result.status, 1, JSON.stringify(args));
    }
    assert.equal(bell("--help").status, 0);
    assert.equal(store.listAgents("all").agents.length, before);
});

test("stdin bounds and database errors return failure without delivery", t => {
    const { store, root } = fixture(t);
    const run = (input, directory = root) => spawnSync(process.execPath,
        [fileURLToPath(new URL("./mesh-bell.mjs", import.meta.url)), "--to", "a", "--stdin"], {
            env: { ...process.env, MESH_DIR: directory }, encoding: "utf8", input, timeout: 5000,
        });
    for (const text of ["", "   ", "x".repeat(10_241)]) {
        const result = run(text);
        assert.equal(result.status, 1);
        assert.equal(result.stdout, "");
    }
    const broken = run("done", join(root, "agent-mesh.db"));
    assert.equal(broken.status, 1);
    assert.match(broken.stderr, /mesh-bell:/);
    assert.equal(store.inbox("a").unreadCount, 0);
    const maximum = run("x".repeat(10_240));
    assert.equal(maximum.status, 0, maximum.stderr);
    assert.equal(store.inbox("a").messages[0].content.length, 10_240);
});
