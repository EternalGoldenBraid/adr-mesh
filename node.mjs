import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { dataDirectory } from "./network.mjs";
import { openStore } from "./store.mjs";

/**
 * Join the local mesh as a non-agent node, for example a preview server or a dashboard.
 * The node appears in get_agents with its `kind`, can message peers and read its own inbox.
 * It owns heartbeats; call close() to leave.
 */
export function joinMesh({ name, kind = "site", cwd = process.cwd(), sessionId = randomUUID(), databasePath, heartbeatMs = 30_000 }) {
    const store = openStore(databasePath ?? join(dataDirectory, "agent-mesh.db"));
    store.register(sessionId, { cwd, repo: name, kind });
    const timer = setInterval(() => store.heartbeat(sessionId), heartbeatMs);
    timer.unref?.();
    return {
        sessionId,
        agents: (status = "active") => store.listAgents(status),
        send: (args) => store.sendMessage(sessionId, args),
        reply: (args) => store.replyToMessage(sessionId, args),
        inbox: () => store.inbox(sessionId),
        read: (messageId) => store.markReadFor(messageId, sessionId),
        faces: {
            open: args => store.openFace(sessionId, args),
            post: (faceId, content, priority) => store.postToFace(sessionId, faceId, content, priority),
            read: faceId => store.readFace(sessionId, faceId),
            log: faceId => store.faceLog(sessionId, faceId),
            status: () => store.faceStatus(sessionId),
        },
        close() {
            clearInterval(timer);
            store.stop(sessionId);
            store.close();
        },
    };
}
