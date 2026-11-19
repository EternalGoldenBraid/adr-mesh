import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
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
