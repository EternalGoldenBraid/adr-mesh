import assert from "node:assert/strict";
import { copyFileSync, mkdtempSync, mkdirSync, rmSync, writeFileSync, readFileSync } from "node:fs";
import { tmpdir, userInfo } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { spawn, spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { createServer } from "node:net";
import { once } from "node:events";
import test from "node:test";
import { openStore } from "./store.mjs";
import { loadMachines, validateEnvelope } from "./network.mjs";
import { createRouter } from "./router.mjs";

const directory = dirname(fileURLToPath(import.meta.url));

function machines(t) {
    const root = mkdtempSync(join(tmpdir(), "mesh-network-"));
    const stores = [];
    t.after(() => {
        for (const store of stores) store.close();
        rmSync(root, { recursive: true });
    });
    const nodes = {};
    for (const machine of ["a", "b"]) {
        const path = join(root, machine);
        mkdirSync(path);
        for (const file of ["helper.mjs", "store.mjs", "network.mjs"]) {
            copyFileSync(join(directory, file), join(path, file));
        }
        const config = {
            machine,
            peers: { [machine === "a" ? "b" : "a"]: {
                ssh: "mesh-peer", node: process.execPath, helper: join(path, "helper.mjs"),
            } },
        };
        writeFileSync(join(path, "machines.json"), JSON.stringify(config));
        const store = openStore(join(path, "agent-mesh.db"));
        stores.push(store);
        store.register(machine, { cwd: `/workspace/${machine}`, repo: "shared" });
        nodes[machine] = { path, store, config };
    }
    function request(machine, operation, data = {}) {
        const result = spawnSync(process.execPath, [join(nodes[machine].path, "helper.mjs")], {
            input: JSON.stringify({ version: 1, machine, operation, ...data }),
            encoding: "utf8", timeout: 5000,
        });
        assert.equal(result.status, 0, result.stderr);
        return JSON.parse(result.stdout);
    }
    return { root, ...nodes, request };
}

test("networking is opt-in and machine configuration rejects unsafe or ambiguous destinations", (t) => {
    const root = mkdtempSync(join(tmpdir(), "mesh-config-"));
    t.after(() => rmSync(root, { recursive: true }));
    const path = join(root, "machines.json");
    assert.equal(loadMachines(path), null);
    const config = { machine: "a", peers: { b: { ssh: "vpn-b", node: "/usr/bin/node", helper: "/opt/mesh/helper.mjs" } } };
    writeFileSync(path, JSON.stringify(config));
    assert.deepEqual(loadMachines(path), config);
    config.peers.b.ssh = "-oProxyCommand=bad";
    writeFileSync(path, JSON.stringify(config));
    assert.throws(() => loadMachines(path), /Invalid peer/);
    writeFileSync(path, "{");
    assert.throws(() => loadMachines(path), SyntaxError);
});

test("two machine databases exchange persistent, deduplicated messages and replies through the helper", (t) => {
    const f = machines(t);
    const sent = f.a.store.queueRemote("a", "a", { machine: "b", session: "b", repo: "shared" }, {
        content: "Endpoint? \u00e9", priority: "high", request_id: randomUUID(),
    });
    assert.equal(sent.error, undefined);
    validateEnvelope(sent.envelope);
    assert.equal(f.a.store.findTransfer(sent.envelope.id).state, "pending");
    const accepted = f.request("b", "receive", { envelope: sent.envelope });
    assert.equal(accepted.ok, true, accepted.error);
    f.a.store.completeTransfer(sent.envelope.id);
    const localId = accepted.result.messageId;
    f.b.store.stop("b");
    const retry = f.request("b", "receive", { envelope: sent.envelope });
    assert.equal(retry.ok, true);
    assert.equal(retry.result.messageId, localId);
    const changed = f.request("b", "receive", { envelope: { ...sent.envelope, content: "different" } });
    assert.equal(changed.ok, false);
    assert.match(changed.error, /different message/);
    f.b.store.register("b", { cwd: "/workspace/b", repo: "shared" });
    const received = f.b.store.inbox("b");
    assert.equal(received.unreadCount, 1);
    assert.equal(received.messages[0].content, "Endpoint? \u00e9");
    f.b.store.markRead(localId);
    const response = f.b.store.queueRemote("b", "b", sent.envelope.source, {
        content: "GET /users",
    }, localId);
    assert.equal(response.envelope.replyTo, sent.envelope.id);
    assert.equal(response.envelope.priority, "high");
    const replied = f.request("a", "receive", { envelope: response.envelope });
    assert.equal(replied.ok, true, replied.error);
    const threadA = f.a.store.getMessage(Number(sent.messageId));
    const threadB = f.b.store.getMessage(localId);
    assert.equal(threadA.replies[0].content, "GET /users");
    assert.equal(threadB.replies[0].content, "GET /users");
    assert.equal(f.a.store.inbox("a").unreadCount, 1);
    assert.deepEqual(f.a.store.listAgents().agents.map((peer) => peer.session_id), ["a"]);
    assert.deepEqual(f.request("b", "list", { status: "active" }).result.agents.map((peer) => peer.session_id), ["b"]);
    assert.equal(f.request("b", "get", { message_id: localId }).result.replies.length, 1);
});

test("helper rejects malformed requests, unknown machines, stale recipients, and oversized input", (t) => {
    const f = machines(t);
    const sent = f.a.store.queueRemote("a", "a", { machine: "b", session: "b", repo: "shared" }, {
        content: "hello",
    });
    assert.equal(f.request("b", "executeSQL", { sql: "DROP TABLE agent_messages" }).ok, false);
    assert.equal(f.request("b", "receive", { envelope: {} }).ok, false);
    assert.equal(f.request("b", "receive", {
        envelope: { ...sent.envelope, source: { ...sent.envelope.source, machine: "stranger" } },
    }).ok, false);
    assert.equal(f.request("b", "list", { machine: "wrong" }).ok, false);
    f.b.store.stop("b");
    assert.equal(f.request("b", "receive", { envelope: sent.envelope }).ok, false);
    assert.equal(f.b.store.inbox("b").unreadCount, 0);
    const huge = spawnSync(process.execPath, [join(f.b.path, "helper.mjs")], {
        input: "x".repeat(65_537), encoding: "utf8", timeout: 5000,
    });
    assert.equal(JSON.parse(huge.stdout).ok, false);
    assert.match(JSON.parse(huge.stdout).error, /exceeds/);
});

test("routing stays local by default and discovers enrolled machines live with explicit outage reports", async (t) => {
    const f = machines(t);
    const local = createRouter(f.a.store, null, () => { throw new Error("Unexpected network access"); });
    assert.equal((await local.listAgents("a")).agents.length, 1);
    assert.equal((await local.listAgents("a", { machine: "all" })).agents.length, 1);
    assert.match((await local.sendMessage("a", {
        machine: "b", workspace: "shared", content: "hello",
    })).error, /not configured/);

    const config = { ...f.a.config, peers: { ...f.a.config.peers, offline: {} } };
    const request = async (machine, operation, data) => {
        if (machine === "offline") throw new Error("VPN unreachable");
        const response = f.request(machine, operation, data);
        if (!response.ok) throw new Error(response.error);
        return response.result;
    };
    const router = createRouter(f.a.store, config, request);
    const all = await router.listAgents("a", { machine: "all", status: "active" });
    assert.deepEqual(all.agents.map((peer) => peer.machine), ["a", "b"]);
    assert.deepEqual(all.unreachable, [{ machine: "offline", error: "VPN unreachable" }]);
    f.b.store.register("another-b", { cwd: "/other", repo: "shared" });
    assert.match((await router.sendMessage("a", {
        machine: "b", workspace: "shared", content: "ambiguous",
    })).error, /Multiple peers/);
    assert.equal(f.b.store.inbox("b").unreadCount, 0);
    f.b.store.stop("another-b");
    assert.equal((await router.listAgents("a", { machine: "b", status: "active" })).agents.length, 1);
});

test("lost acceptance replies retry the original UUID and automatic reply routing preserves both threads", async (t) => {
    const f = machines(t);
    const request = async (machine, operation, data) => {
        const response = f.request(machine, operation, data);
        if (!response.ok) throw new Error(response.error);
        return response.result;
    };
    let dropReceipt = true;
    let receiveCount = 0;
    const a = createRouter(f.a.store, f.a.config, async (machine, operation, data) => {
        const result = await request(machine, operation, data);
        if (operation === "receive") {
            receiveCount++;
            if (dropReceipt) {
                dropReceipt = false;
                throw new Error("SSH disconnected after remote commit");
            }
        }
        return result;
    });
    const b = createRouter(f.b.store, f.b.config, request);
    const args = { machine: "b", workspace: "shared", content: "Which endpoint?" };
    assert.match((await a.sendMessage("a", {
        ...args, request_id: randomUUID(),
    })).error, /Unknown or expired/);
    const uncertain = await a.sendMessage("a", args);
    assert.match(uncertain.error, /unconfirmed/);
    const requestId = uncertain.error.match(/request_id="([^"]+)"/)[1];
    const pending = f.a.store.findTransfer(requestId);
    assert.equal(f.a.store.getMessage(pending.messageId).transfer.state, "pending");
    assert.equal(f.b.store.inbox("b").unreadCount, 1);
    assert.match((await a.sendMessage("a", {
        ...args, request_id: requestId, content: "changed",
    })).error, /different message/);

    // The peer can stop or its workspace become ambiguous after acceptance.
    // A retry must deliver the stored envelope without selecting a new session.
    f.b.store.stop("b");
    f.b.store.register("new-b", { cwd: "/new", repo: "shared" });
    const accepted = await a.sendMessage("a", { ...args, request_id: requestId });
    assert.equal(accepted.error, undefined);
    assert.equal(accepted.requestId, requestId);
    assert.equal(f.a.store.getMessage(Number(accepted.messageId)).transfer.state, "sent");
    assert.equal(receiveCount, 2);
    assert.equal((await a.sendMessage("a", { ...args, request_id: requestId })).requestId, requestId);
    assert.equal(receiveCount, 2);
    assert.equal(f.b.store.inbox("b").unreadCount, 1);
    assert.equal(f.b.store.inbox("new-b").unreadCount, 0);

    f.b.store.register("b", { cwd: "/workspace/b", repo: "shared" });
    const originalId = f.b.store.inbox("b").messages[0].message_id;
    const reply = await b.replyToMessage("b", { message_id: originalId, content: "GET /users" });
    assert.equal(reply.error, undefined);
    const thread = await a.getMessage({ message_id: Number(accepted.messageId) });
    assert.equal(thread.replies[0].content, "GET /users");
    assert.equal((await a.getMessage({ machine: "b", message_id: originalId })).replies.length, 1);
    const followup = await a.replyToMessage("a", {
        message_id: thread.replies[0].message_id, content: "Does it paginate?",
    });
    assert.equal(followup.error, undefined);
    assert.match((await b.replyToMessage("new-b", {
        message_id: originalId, content: "not my message",
    })).error, /received by this session/);
});

test("SSH transport keeps content on stdin, quotes configured paths, and disables interactive authentication", (t) => {
    const f = machines(t);
    const bin = join(f.root, "bin");
    mkdirSync(bin);
    const log = join(f.root, "ssh-args.json");
    const ssh = join(bin, "ssh");
    writeFileSync(ssh, `#!${process.execPath}
import { readFileSync, writeFileSync } from "node:fs";
import { spawnSync } from "node:child_process";
const args = process.argv.slice(2);
writeFileSync(process.env.MESH_SSH_LOG, JSON.stringify(args));
if (process.env.MESH_FAIL_SSH) {
    process.stderr.write("authentication required");
    process.exit(255);
}
const result = spawnSync("/bin/sh", ["-c", args.at(-1)], {
    input: readFileSync(0), encoding: "utf8",
});
process.stdout.write(result.stdout);
process.stderr.write(result.stderr);
process.exit(result.status ?? 1);
`, { mode: 0o755 });
    const special = join(f.root, "b's mesh");
    mkdirSync(special);
    for (const file of ["helper.mjs", "store.mjs", "network.mjs", "machines.json"]) {
        copyFileSync(join(f.b.path, file), join(special, file));
    }
    const db = openStore(join(special, "agent-mesh.db"));
    db.register("b", { cwd: "/workspace/b", repo: "shared" });
    db.close();
    const config = {
        machine: "a",
        peers: { b: { ssh: "mesh-b", node: process.execPath, helper: join(special, "helper.mjs") } },
    };
    const envelope = f.a.store.queueRemote("a", "a", {
        machine: "b", session: "b", repo: "shared",
    }, { content: "literal $(not-a-command); 'quotes' \u00e9" }).envelope;
    const script = `
import { requestPeer } from ${JSON.stringify(new URL("./network.mjs", import.meta.url).href)};
try {
    console.log(JSON.stringify(await requestPeer(${JSON.stringify(config)}, "b", "receive",
        { envelope: ${JSON.stringify(envelope)} })));
} catch (error) {
    console.error(error.message);
    process.exitCode = 1;
}`;
    const env = { ...process.env, PATH: `${bin}:${process.env.PATH}`, MESH_SSH_LOG: log };
    const result = spawnSync(process.execPath, ["--input-type=module", "-e", script], {
        env, encoding: "utf8", timeout: 5000,
    });
    assert.equal(result.status, 0, result.stderr);
    assert.ok(JSON.parse(result.stdout).messageId);
    const args = JSON.parse(readFileSync(log, "utf8"));
    assert.ok(args.includes("BatchMode=yes"));
    assert.ok(args.includes("StrictHostKeyChecking=yes"));
    assert.ok(args.includes("-T"));
    assert.ok(args.includes("-x") && args.includes("-a"));
    assert.ok(!args.join(" ").includes(envelope.content));
    const failed = spawnSync(process.execPath, ["--input-type=module", "-e", script], {
        env: { ...env, MESH_FAIL_SSH: "1" }, encoding: "utf8", timeout: 5000,
    });
    assert.equal(failed.status, 1);
    assert.match(failed.stderr, /authentication required/);
});

test("real OpenSSH exchanges messages and replies over an isolated loopback server", {
    skip: process.env.MESH_TEST_SSH !== "1",
    timeout: 30_000,
}, async (t) => {
    const originalPath = process.env.PATH;
    let daemon;
    t.after(async () => {
        process.env.PATH = originalPath;
        if (daemon && daemon.exitCode === null && daemon.signalCode === null) {
            const exited = once(daemon, "exit");
            daemon.kill("SIGTERM");
            await exited;
        }
    });
    const f = machines(t);
    const hostKey = join(f.root, "host-key");
    const clientKey = join(f.root, "client-key");
    for (const path of [hostKey, clientKey]) {
        const generated = spawnSync("/usr/bin/ssh-keygen", [
            "-q", "-t", "ed25519", "-N", "", "-f", path,
        ], { encoding: "utf8" });
        assert.equal(generated.status, 0, generated.stderr);
    }
    const reservation = createServer();
    reservation.listen(0, "127.0.0.1");
    await once(reservation, "listening");
    const port = reservation.address().port;
    await new Promise((resolve) => reservation.close(resolve));
    const serverConfig = join(f.root, "sshd-config");
    // The private fixture lives below /tmp, outside the user's home. Only this
    // disposable server relaxes ancestor-directory checks for its authorized key.
    writeFileSync(serverConfig, [
        `Port ${port}`, "ListenAddress 127.0.0.1", `HostKey ${hostKey}`,
        `PidFile ${join(f.root, "sshd.pid")}`, `AuthorizedKeysFile ${clientKey}.pub`,
        "StrictModes no", "PasswordAuthentication no", "KbdInteractiveAuthentication no",
        "UsePAM no", "PermitRootLogin no", "LogLevel VERBOSE",
    ].join("\n") + "\n");
    daemon = spawn("/usr/sbin/sshd", ["-D", "-e", "-f", serverConfig], {
        stdio: ["ignore", "ignore", "pipe"],
    });
    await new Promise((resolve, reject) => {
        let diagnostics = "";
        const deadline = setTimeout(() => reject(new Error(`SSH server startup timed out: ${diagnostics}`)), 5000);
        daemon.once("error", (error) => { clearTimeout(deadline); reject(error); });
        daemon.once("exit", () => { clearTimeout(deadline); reject(new Error(diagnostics)); });
        daemon.stderr.on("data", (chunk) => {
            diagnostics += chunk;
            if (diagnostics.includes("Server listening on")) {
                clearTimeout(deadline);
                resolve();
            }
        });
    });
    const knownHosts = join(f.root, "known-hosts");
    const publicKey = readFileSync(`${hostKey}.pub`, "utf8").trim().split(" ").slice(0, 2).join(" ");
    writeFileSync(knownHosts, `[127.0.0.1]:${port} ${publicKey}\n`);
    const sshConfig = join(f.root, "ssh-config");
    writeFileSync(sshConfig, [
        "Host mesh-a mesh-b", "  HostName 127.0.0.1", `  Port ${port}`,
        `  User ${userInfo().username}`, `  IdentityFile ${clientKey}`,
        "  IdentitiesOnly yes", `  UserKnownHostsFile ${knownHosts}`,
        "  GlobalKnownHostsFile /dev/null", "  ControlMaster no", "  ForwardAgent no",
    ].join("\n") + "\n");
    const bin = join(f.root, "bin");
    mkdirSync(bin);
    // Use the production SSH transport with only its config source redirected.
    // Real host trust, authentication, encryption, and remote command execution apply.
    writeFileSync(join(bin, "ssh"),
        `#!/bin/sh\nexec /usr/bin/ssh -F '${sshConfig}' "$@"\n`, { mode: 0o755 });
    process.env.PATH = `${bin}:${originalPath}`;
    const configA = { machine: "a", peers: { b: {
        ssh: "mesh-b", node: process.execPath, helper: join(f.b.path, "helper.mjs"),
    } } };
    const configB = { machine: "b", peers: { a: {
        ssh: "mesh-a", node: process.execPath, helper: join(f.a.path, "helper.mjs"),
    } } };
    const a = createRouter(f.a.store, configA);
    const b = createRouter(f.b.store, configB);
    const discovery = await a.listAgents("a", { machine: "all", status: "active" });
    assert.deepEqual(discovery.agents.map((peer) => peer.machine), ["a", "b"]);
    assert.deepEqual(discovery.unreachable, []);
    const sent = await a.sendMessage("a", { machine: "b", workspace: "shared", content: "Actual SSH delivery" });
    assert.equal(sent.error, undefined, sent.error);
    const received = f.b.store.inbox("b");
    assert.equal(received.messages[0].content, "Actual SSH delivery");
    const reply = await b.replyToMessage("b", {
        message_id: received.messages[0].message_id, content: "Actual SSH reply",
    });
    assert.equal(reply.error, undefined, reply.error);
    const inbox = f.a.store.inbox("a");
    assert.equal(inbox.messages[0].content, "Actual SSH reply");
    assert.equal(inbox.messages[0].original_message_id, Number(sent.messageId));
    writeFileSync(`${clientKey}.pub`, "");
    await assert.rejects(a.listAgents("a", { machine: "b" }), /Permission denied/);
    writeFileSync(knownHosts, "");
    await assert.rejects(a.listAgents("a", { machine: "b" }), /Host key verification failed/);
});
