// Adapted from htekdev/agent-mesh, commit 5cd38ec7c8a350ebb8cc4338b8b45958279e8194.
// Copyright (c) 2026 htekdev. MIT license; see LICENSE.
import { DatabaseSync } from "node:sqlite";
import { randomUUID } from "node:crypto";
import { mkdirSync } from "node:fs";
import { dirname } from "node:path";

const MAX_MESSAGE_BYTES = 10_240;
const MAX_MESSAGES_PER_POLL = 5;
const MAX_MESSAGES_PER_MINUTE = 10;
export const PRIORITIES = ["low", "normal", "high", "urgent"];

export function validateContent(content, priority) {
    if (typeof content !== "string" || !content.trim()) {
        return "Content must be a nonempty string.";
    }
    if (Buffer.byteLength(content, "utf8") > MAX_MESSAGE_BYTES) {
        return `Content exceeds the ${MAX_MESSAGE_BYTES}-byte UTF-8 limit.`;
    }
    if (priority !== undefined && !PRIORITIES.includes(priority)) {
        return `Priority must be one of: ${PRIORITIES.join(", ")}.`;
    }
    return null;
}

function validateMessageId(messageId) {
    return Number.isSafeInteger(messageId) && messageId > 0
        ? null
        : "message_id must be a positive safe integer.";
}

/**
 * Open one caller-owned connection to a machine-local mesh database.
 * Operations return data or { error } for rejected requests; SQLite failures throw.
 * Callers supply session identity, schedule heartbeats/cleanup, and close the store.
 */
export function openStore(databasePath) {
    mkdirSync(dirname(databasePath), { recursive: true });
    const db = new DatabaseSync(databasePath);
    db.exec(`
        PRAGMA busy_timeout = 5000;
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA foreign_keys = ON;
        CREATE TABLE IF NOT EXISTS agent_sessions (
            session_id TEXT PRIMARY KEY,
            cwd TEXT NOT NULL,
            repo TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active',
            last_heartbeat TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS agent_messages (
            message_id INTEGER PRIMARY KEY AUTOINCREMENT,
            sender_session_id TEXT NOT NULL REFERENCES agent_sessions(session_id),
            recipient_session_id TEXT NOT NULL REFERENCES agent_sessions(session_id),
            content TEXT NOT NULL,
            original_message_id INTEGER REFERENCES agent_messages(message_id) ON DELETE SET NULL,
            priority TEXT NOT NULL DEFAULT 'normal',
            created_at TEXT NOT NULL,
            read INTEGER NOT NULL DEFAULT 0,
            read_at TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_messages_recipient
            ON agent_messages(recipient_session_id, read);
        CREATE INDEX IF NOT EXISTS idx_messages_sender
            ON agent_messages(sender_session_id, created_at);
        CREATE INDEX IF NOT EXISTS idx_messages_original
            ON agent_messages(original_message_id);
        CREATE TABLE IF NOT EXISTS mesh_remote_sessions (
            session_id TEXT PRIMARY KEY REFERENCES agent_sessions(session_id),
            machine TEXT NOT NULL,
            remote_session_id TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS mesh_transfers (
            transfer_id TEXT PRIMARY KEY,
            message_id INTEGER NOT NULL UNIQUE REFERENCES agent_messages(message_id) ON DELETE CASCADE,
            envelope TEXT NOT NULL,
            state TEXT NOT NULL
        );
        -- A face is a set of three or more members that share one log. Its posts are not copied onto the pairwise edges.
        CREATE TABLE IF NOT EXISTS mesh_faces (
            face_id TEXT PRIMARY KEY,
            topic TEXT NOT NULL,
            created_by TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS mesh_face_members (
            face_id TEXT NOT NULL REFERENCES mesh_faces(face_id) ON DELETE CASCADE,
            session_id TEXT NOT NULL,
            read_through INTEGER NOT NULL DEFAULT 0,
            pinged INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (face_id, session_id)
        );
        CREATE TABLE IF NOT EXISTS mesh_face_posts (
            post_id INTEGER PRIMARY KEY AUTOINCREMENT,
            face_id TEXT NOT NULL REFERENCES mesh_faces(face_id) ON DELETE CASCADE,
            sender_session_id TEXT NOT NULL,
            content TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_face_posts ON mesh_face_posts(face_id, post_id);
    `);

    // Non-agent nodes (a preview server, a tool) register with a kind of their own; agents stay the default.
    if (!db.prepare("PRAGMA table_info(agent_sessions)").all().some(column => column.name === "kind")) {
        db.exec("ALTER TABLE agent_sessions ADD COLUMN kind TEXT NOT NULL DEFAULT 'agent'");
    }

    function markStaleSessions() {
        db.prepare(`
            UPDATE agent_sessions SET status = 'stopped'
            WHERE status = 'active' AND last_heartbeat < ?
        `).run(new Date(Date.now() - 600_000).toISOString());
    }

    function cleanup() {
        markStaleSessions();
        db.prepare(`
            DELETE FROM agent_messages
            WHERE created_at < ? AND (
                read = 1 OR recipient_session_id IN (
                    SELECT session_id FROM agent_sessions WHERE status = 'stopped'
                )
            )
        `).run(new Date(Date.now() - 86_400_000).toISOString());
    }

    function enqueue(senderId, recipientId, content, priority, originalMessageId = null, transfer = null) {
        if (recipientId === senderId) {
            return { error: "Cannot send a message to yourself." };
        }
        const recipient = db.prepare(
            "SELECT status FROM agent_sessions WHERE session_id = ?"
        ).get(recipientId);
        if (!recipient || (recipient.status !== "active" && transfer?.state !== "pending")) {
            return { error: "Recipient is not active. Use get_agents to select a live session." };
        }

        // Count and insert under one write lock so concurrent senders cannot exceed the limit.
        db.exec("BEGIN IMMEDIATE");
        try {
            if (transfer) {
                const previous = db.prepare(
                    "SELECT message_id, envelope FROM mesh_transfers WHERE transfer_id = ?"
                ).get(transfer.envelope.id);
                if (previous) {
                    db.exec("ROLLBACK");
                    return previous.envelope === JSON.stringify(transfer.envelope)
                        ? { messageId: previous.message_id }
                        : { error: "Transfer ID already belongs to a different message." };
                }
            }
            const recent = db.prepare(`
                SELECT COUNT(*) AS count FROM agent_messages
                WHERE ((sender_session_id = ? AND recipient_session_id = ?)
                    OR (sender_session_id = ? AND recipient_session_id = ?))
                    AND created_at > ?
            `).get(
                senderId, recipientId, recipientId, senderId,
                new Date(Date.now() - 60_000).toISOString()
            );
            if (recent.count >= MAX_MESSAGES_PER_MINUTE) {
                db.exec("ROLLBACK");
                return { error: "Rate limit: at most 10 messages per session pair per minute." };
            }
            const result = db.prepare(`
                INSERT INTO agent_messages (
                    sender_session_id, recipient_session_id, content,
                    original_message_id, priority, created_at
                ) VALUES (?, ?, ?, ?, ?, ?)
            `).run(
                senderId, recipientId, content, originalMessageId,
                priority, new Date().toISOString()
            );
            if (transfer) {
                db.prepare(`
                    INSERT INTO mesh_transfers (transfer_id, message_id, envelope, state)
                    VALUES (?, ?, ?, ?)
                `).run(
                    transfer.envelope.id, result.lastInsertRowid,
                    JSON.stringify(transfer.envelope), transfer.state
                );
                if (transfer.state === "pending") {
                    // This is the sender's thread copy, not work for a local inbox.
                    // Remote acceptance is tracked separately by the transfer state.
                    db.prepare("UPDATE agent_messages SET read = 1, read_at = ? WHERE message_id = ?")
                        .run(new Date().toISOString(), result.lastInsertRowid);
                }
            }
            db.exec("COMMIT");
            return { messageId: result.lastInsertRowid };
        } catch (error) {
            db.exec("ROLLBACK");
            throw error;
        }
    }

    function remoteSession(machine, sessionId, repo) {
        // Foreign keys reference both ends of a conversation. Remote references
        // stay stopped and are excluded from local discovery; they are not presence.
        const id = `remote:${JSON.stringify([machine, sessionId])}`;
        db.exec("BEGIN IMMEDIATE");
        try {
            db.prepare(`
                INSERT INTO agent_sessions (session_id, cwd, repo, status, last_heartbeat)
                VALUES (?, '', ?, 'stopped', ?)
                ON CONFLICT(session_id) DO NOTHING
            `).run(id, repo, new Date().toISOString());
            db.prepare(`
                INSERT INTO mesh_remote_sessions (session_id, machine, remote_session_id)
                VALUES (?, ?, ?) ON CONFLICT(session_id) DO NOTHING
            `).run(id, machine, sessionId);
            db.exec("COMMIT");
        } catch (error) {
            db.exec("ROLLBACK");
            throw error;
        }
        return id;
    }

    function findTransfer(transferId) {
        const row = db.prepare(
            "SELECT * FROM mesh_transfers WHERE transfer_id = ?"
        ).get(transferId);
        return row ? { messageId: row.message_id, envelope: JSON.parse(row.envelope), state: row.state } : null;
    }

    function transferForMessage(messageId) {
        const row = db.prepare("SELECT transfer_id FROM mesh_transfers WHERE message_id = ?").get(messageId);
        return row ? findTransfer(row.transfer_id) : null;
    }

    return {
        register(sessionId, { cwd, repo, kind = "agent" }) {
            if (!/^[a-z][\w-]{0,23}$/.test(kind)) throw new Error("Node kind must be a short lowercase word.");
            db.prepare(`
                INSERT INTO agent_sessions (session_id, cwd, repo, kind, last_heartbeat)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(session_id) DO UPDATE SET
                    cwd = excluded.cwd, repo = excluded.repo, kind = excluded.kind,
                    status = 'active', last_heartbeat = excluded.last_heartbeat
            `).run(sessionId, cwd, repo, kind, new Date().toISOString());
        },

        heartbeat(sessionId) {
            db.prepare(
                "UPDATE agent_sessions SET last_heartbeat = ?, status = 'active' WHERE session_id = ?"
            ).run(new Date().toISOString(), sessionId);
        },

        stop(sessionId) {
            db.prepare(
                "UPDATE agent_sessions SET status = 'stopped' WHERE session_id = ?"
            ).run(sessionId);
        },

        cleanup,

        listAgents(status = "all") {
            if (!["active", "stopped", "all"].includes(status)) {
                return { error: "Status must be active, stopped, or all." };
            }
            markStaleSessions();
            const agents = status === "all"
                ? db.prepare(`
                    SELECT * FROM agent_sessions
                    WHERE session_id NOT IN (SELECT session_id FROM mesh_remote_sessions)
                    ORDER BY repo, session_id
                `).all()
                : db.prepare(
                    `SELECT * FROM agent_sessions WHERE status = ?
                    AND session_id NOT IN (SELECT session_id FROM mesh_remote_sessions)
                    ORDER BY repo, session_id`
                ).all(status);
            return { agents };
        },

        sendMessage(senderId, args) {
            const error = validateContent(args.content, args.priority);
            if (error) return { error };
            if (Boolean(args.workspace) === Boolean(args.recipient_session_id)) {
                return { error: "Provide exactly one of workspace or recipient_session_id." };
            }
            markStaleSessions();
            let recipientId = args.recipient_session_id;
            if (args.workspace) {
                const matches = db.prepare(`
                    SELECT session_id FROM agent_sessions
                    WHERE repo = ? AND status = 'active' AND session_id != ?
                `).all(args.workspace, senderId);
                if (matches.length !== 1) {
                    return {
                        error: matches.length === 0
                            ? "No active peer in that workspace. Launch its CLI session manually."
                            : "Multiple peers match that workspace. Use get_agents and an exact recipient_session_id.",
                    };
                }
                recipientId = matches[0].session_id;
            }
            return enqueue(senderId, recipientId, args.content, args.priority || "normal");
        },

        replyToMessage(senderId, args) {
            const error = validateContent(args.content, args.priority) || validateMessageId(args.message_id);
            if (error) return { error };
            const original = db.prepare(
                "SELECT * FROM agent_messages WHERE message_id = ?"
            ).get(args.message_id);
            if (!original) return { error: "Message not found." };
            if (original.recipient_session_id !== senderId) {
                return {
                    error: "Reply to a message received by this session, not one sent by it or another peer.",
                };
            }
            if (db.prepare("SELECT 1 FROM mesh_remote_sessions WHERE session_id = ?").get(original.sender_session_id)) {
                return { error: "This message requires remote reply routing." };
            }
            markStaleSessions();
            return enqueue(
                senderId, original.sender_session_id, args.content,
                args.priority || original.priority, args.message_id
            );
        },

        getMessage(messageId) {
            const error = validateMessageId(messageId);
            if (error) return { error };
            const message = db.prepare(
                "SELECT * FROM agent_messages WHERE message_id = ?"
            ).get(messageId);
            if (!message) return { error: "Message not found." };
            const replies = db.prepare(
                "SELECT * FROM agent_messages WHERE original_message_id = ? ORDER BY message_id"
            ).all(messageId);
            const transfer = transferForMessage(messageId);
            return {
                message, replies,
                ...(transfer ? { transfer: {
                    request_id: transfer.envelope.id,
                    state: transfer.state,
                    source: transfer.envelope.source,
                    destination: transfer.envelope.destination,
                } } : {}),
            };
        },

        findTransfer,

        transferForMessage,

        /**
         * Persist the outgoing thread copy and its immutable retry envelope together.
         * A pending transfer is retried explicitly by the router, never by inbox polling.
         */
        queueRemote(machine, senderId, destination, args, originalMessageId = null) {
            const error = validateContent(args.content, args.priority);
            if (error) return { error };
            const source = db.prepare("SELECT repo FROM agent_sessions WHERE session_id = ?").get(senderId);
            if (!source) return { error: "Sender is not registered." };
            const parent = originalMessageId === null ? null : transferForMessage(originalMessageId);
            const envelope = {
                version: 1,
                id: args.request_id || randomUUID(),
                source: { machine, session: senderId, repo: source.repo },
                destination,
                content: args.content,
                priority: args.priority || parent?.envelope.priority || "normal",
                replyTo: parent?.envelope.id || null,
                createdAt: new Date().toISOString(),
            };
            const recipient = remoteSession(destination.machine, destination.session, destination.repo);
            const result = enqueue(
                senderId, recipient, envelope.content, envelope.priority,
                originalMessageId, { envelope, state: "pending" }
            );
            return result.error ? result : { ...result, envelope };
        },

        /**
         * Accept a protocol-validated envelope using the receiver's own message ID.
         * UUID deduplication survives process restarts while the transfer is retained.
         */
        receiveRemote(machine, envelope) {
            if (envelope.destination.machine !== machine || envelope.source.machine === machine) {
                return { error: "Transfer machine identity mismatch." };
            }
            // An accepted retry must still succeed if its recipient has since stopped.
            const previous = findTransfer(envelope.id);
            if (previous) {
                return JSON.stringify(previous.envelope) === JSON.stringify(envelope)
                    ? { messageId: previous.messageId }
                    : { error: "Transfer ID already belongs to a different message." };
            }
            const error = validateContent(envelope.content, envelope.priority);
            if (error) return { error };
            markStaleSessions();
            const destination = db.prepare(`
                SELECT session_id FROM agent_sessions WHERE session_id = ?
                AND session_id NOT IN (SELECT session_id FROM mesh_remote_sessions)
            `).get(envelope.destination.session);
            if (!destination) return { error: "Recipient is not registered on this machine." };
            const sender = remoteSession(envelope.source.machine, envelope.source.session, envelope.source.repo);
            const parent = envelope.replyTo ? findTransfer(envelope.replyTo) : null;
            if (parent && (parent.envelope.source.machine !== envelope.destination.machine
                || parent.envelope.source.session !== envelope.destination.session
                || parent.envelope.destination.machine !== envelope.source.machine
                || parent.envelope.destination.session !== envelope.source.session)) {
                return { error: "Reply transfer does not match the original participants." };
            }
            return enqueue(
                sender, destination.session_id, envelope.content, envelope.priority,
                parent?.messageId || null, { envelope, state: "received" }
            );
        },

        completeTransfer(transferId) {
            db.prepare("UPDATE mesh_transfers SET state = 'sent' WHERE transfer_id = ? AND state = 'pending'")
                .run(transferId);
        },

        inbox(sessionId) {
            const messages = db.prepare(`
                SELECT m.*, s.repo AS sender_repo FROM agent_messages m
                JOIN agent_sessions s ON s.session_id = m.sender_session_id
                WHERE m.recipient_session_id = ? AND m.read = 0
                ORDER BY CASE m.priority
                    WHEN 'urgent' THEN 0 WHEN 'high' THEN 1 WHEN 'normal' THEN 2 ELSE 3 END,
                    m.message_id
                LIMIT ?
            `).all(sessionId, MAX_MESSAGES_PER_POLL);
            const unread = db.prepare(`
                SELECT COUNT(*) AS count FROM agent_messages
                WHERE recipient_session_id = ? AND read = 0
            `).get(sessionId);
            return { messages, unreadCount: unread.count };
        },

        /** Unread messages of the given priorities, oldest first, for hints that do not interrupt. */
        unread(sessionId, priorities) {
            const marks = priorities.map(() => "?").join(",");
            return db.prepare(`
                SELECT m.message_id, m.priority, m.content, s.repo AS sender_repo FROM agent_messages m
                JOIN agent_sessions s ON s.session_id = m.sender_session_id
                WHERE m.recipient_session_id = ? AND m.read = 0 AND m.priority IN (${marks})
                ORDER BY m.message_id LIMIT 20
            `).all(sessionId, ...priorities);
        },

        /** Mark read only when the message was addressed to this session. */
        markReadFor(messageId, sessionId) {
            db.prepare(
                "UPDATE agent_messages SET read = 1, read_at = ? WHERE message_id = ? AND recipient_session_id = ?"
            ).run(new Date().toISOString(), messageId, sessionId);
        },

        markRead(messageId) {
            db.prepare(
                "UPDATE agent_messages SET read = 1, read_at = ? WHERE message_id = ?"
            ).run(new Date().toISOString(), messageId);
        },

        /** Open a face over the caller and at least two other active sessions. */
        openFace(senderId, { members, topic }) {
            const all = [...new Set([senderId, ...(members ?? [])])];
            if (all.length < 3) return { error: "A face needs at least three members including you; use send_message for two." };
            const marks = all.map(() => "?").join(",");
            const live = new Set(db.prepare(`SELECT session_id FROM agent_sessions WHERE status = 'active' AND session_id IN (${marks})`).all(...all).map(row => row.session_id));
            const missing = all.filter(id => !live.has(id));
            if (missing.length) return { error: `Not active: ${missing.join(", ")}. Use get_agents to select live sessions.` };
            const faceId = randomUUID();
            db.exec("BEGIN IMMEDIATE");
            try {
                db.prepare("INSERT INTO mesh_faces (face_id, topic, created_by, created_at) VALUES (?, ?, ?, ?)").run(faceId, String(topic ?? "").slice(0, 200), senderId, new Date().toISOString());
                for (const id of all) db.prepare("INSERT INTO mesh_face_members (face_id, session_id) VALUES (?, ?)").run(faceId, id);
                db.exec("COMMIT");
            } catch (error) { db.exec("ROLLBACK"); throw error; }
            return { faceId, members: all };
        },

        /** One log entry, pinging each live member once until read. Scripts may ring a face without joining it. */
        postToFace(senderId, faceId, content, priority = "high") {
            const invalid = validateContent(content, priority);
            if (invalid) return { error: invalid };
            if (!db.prepare("SELECT 1 FROM mesh_faces WHERE face_id = ?").get(faceId)) return { error: "Face does not exist on this machine." };
            const member = db.prepare("SELECT 1 FROM mesh_face_members WHERE face_id = ? AND session_id = ?").get(faceId, senderId);
            const script = db.prepare("SELECT 1 FROM agent_sessions WHERE session_id = ? AND kind = 'script' AND status = 'active'").get(senderId);
            if (!member && !script) return { error: "You are not a member of this face." };
            const now = new Date().toISOString();
            db.exec("BEGIN IMMEDIATE");
            try {
                const postId = Number(db.prepare("INSERT INTO mesh_face_posts (face_id, sender_session_id, content, created_at) VALUES (?, ?, ?, ?)").run(faceId, senderId, content, now).lastInsertRowid);
                db.prepare("UPDATE mesh_face_members SET read_through = ?, pinged = 0 WHERE face_id = ? AND session_id = ?").run(postId, faceId, senderId);
                const topic = db.prepare("SELECT topic FROM mesh_faces WHERE face_id = ?").get(faceId).topic;
                const pings = [];
                for (const { session_id: member } of db.prepare("SELECT session_id FROM mesh_face_members WHERE face_id = ? AND session_id != ? AND pinged = 0").all(faceId, senderId)) {
                    const result = db.prepare(`INSERT INTO agent_messages (sender_session_id, recipient_session_id, content, priority, created_at)
                        SELECT ?, ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM agent_sessions WHERE session_id = ? AND status = 'active')`).run(
                        senderId, member, `FACE ${faceId}${topic ? ` (${topic})` : ""}: new activity. Read it with room_read; reply with room_post. Further posts will not ping you again until you have read.`, priority, now, member);
                    if (result.changes) { db.prepare("UPDATE mesh_face_members SET pinged = 1 WHERE face_id = ? AND session_id = ?").run(faceId, member); pings.push(member); }
                }
                db.exec("COMMIT");
                return { postId, pinged: pings };
            } catch (error) { db.exec("ROLLBACK"); throw error; }
        },

        /** Posts after the caller's cursor; advances it and re-arms the ping. */
        readFace(sessionId, faceId) {
            const member = db.prepare("SELECT read_through FROM mesh_face_members WHERE face_id = ? AND session_id = ?").get(faceId, sessionId);
            if (!member) return { error: "You are not a member of this face." };
            const posts = db.prepare(`SELECT p.post_id, p.sender_session_id, s.repo AS sender_repo, p.content, p.created_at FROM mesh_face_posts p
                LEFT JOIN agent_sessions s ON s.session_id = p.sender_session_id WHERE p.face_id = ? AND p.post_id > ? ORDER BY p.post_id`).all(faceId, member.read_through);
            if (posts.length) db.prepare("UPDATE mesh_face_members SET read_through = ?, pinged = 0 WHERE face_id = ? AND session_id = ?").run(posts.at(-1).post_id, faceId, sessionId);
            else db.prepare("UPDATE mesh_face_members SET pinged = 0 WHERE face_id = ? AND session_id = ?").run(faceId, sessionId);
            return { topic: db.prepare("SELECT topic FROM mesh_faces WHERE face_id = ?").get(faceId).topic, posts };
        },

        /** The whole log of a face the caller belongs to, without moving the cursor. */
        faceLog(sessionId, faceId) {
            if (!db.prepare("SELECT 1 FROM mesh_face_members WHERE face_id = ? AND session_id = ?").get(faceId, sessionId)) return { error: "You are not a member of this face." };
            return {
                topic: db.prepare("SELECT topic FROM mesh_faces WHERE face_id = ?").get(faceId).topic,
                members: db.prepare("SELECT session_id FROM mesh_face_members WHERE face_id = ?").all(faceId).map(row => row.session_id),
                posts: db.prepare(`SELECT p.post_id, p.sender_session_id, p.content, p.created_at FROM mesh_face_posts p WHERE p.face_id = ? ORDER BY p.post_id`).all(faceId),
            };
        },

        /** The caller's faces with members and unread counts. */
        faceStatus(sessionId) {
            return { faces: db.prepare(`SELECT f.face_id, f.topic, m.read_through,
                    (SELECT COUNT(*) FROM mesh_face_posts p WHERE p.face_id = f.face_id AND p.post_id > m.read_through) AS unread,
                    (SELECT group_concat(session_id) FROM mesh_face_members x WHERE x.face_id = f.face_id) AS members
                FROM mesh_faces f JOIN mesh_face_members m ON m.face_id = f.face_id AND m.session_id = ?`).all(sessionId).map(row => ({ ...row, members: row.members.split(",") })) };
        },

        close() {
            db.close();
        },
    };
}
