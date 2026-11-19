import { requestPeer, uuidPattern } from "./network.mjs";
import { readProbeState } from "./probe.mjs";
import { validateContent } from "./store.mjs";

/**
 * Route tool operations to the local store or an explicitly enrolled machine.
 * Null configuration preserves local-only operation. The injected request function
 * uses the same protocol as SSH and lets tests run against isolated helper processes.
 * Request rejections propagate on discovery/get; all-machine discovery collects
 * per-peer failures. Sends return { error } with a retry UUID after uncertain delivery.
 */
export function createRouter(store, config, request = (machine, operation, data) =>
    requestPeer(config, machine, operation, data), probeState = readProbeState) {
    const isLocal = (machine) => !machine || machine === "local" || machine === config?.machine;
    const knownPeer = (machine) => config && Object.hasOwn(config.peers, machine);

    async function deliver(transfer) {
        try {
            const accepted = await request(transfer.envelope.destination.machine, "receive", {
                envelope: transfer.envelope,
            });
            if (!Number.isSafeInteger(accepted?.messageId) || accepted.messageId <= 0) {
                throw new Error("Remote helper returned an invalid acceptance receipt.");
            }
            store.completeTransfer(transfer.envelope.id);
            return { messageId: transfer.messageId, requestId: transfer.envelope.id };
        } catch (error) {
            // A dropped response cannot tell us whether the peer committed the write.
            // Reuse the durable envelope UUID so retrying cannot duplicate acceptance.
            return {
                error: `Remote delivery is unconfirmed: ${error.message} ` +
                    `Local message ID: ${transfer.messageId}. ` +
                    `Retry the same tool call with request_id="${transfer.envelope.id}". ` +
                    "The destination deduplicates this request ID; do not send a new request ID.",
            };
        }
    }

    async function remoteSend(senderId, machine, args, originalMessageId = null) {
        const error = validateContent(args.content, args.priority);
        if (error) return { error };
        if (!knownPeer(machine)) return { error: `Machine "${machine}" is not configured.` };
        if (args.request_id !== undefined && !uuidPattern.test(args.request_id)) {
            return { error: "request_id must be a UUID." };
        }
        const parent = originalMessageId === null ? null : store.transferForMessage(originalMessageId);
        const existing = args.request_id ? store.findTransfer(args.request_id) : null;
        if (args.request_id && !existing) {
            return { error: "Unknown or expired request_id. Do not assume an earlier remote send was undelivered." };
        }
        if (existing) {
            // Retry the originally resolved session, even if workspace membership changed.
            const envelope = existing.envelope;
            if (envelope.source.machine !== config.machine || envelope.source.session !== senderId
                || envelope.destination.machine !== machine || envelope.content !== args.content
                || envelope.priority !== (args.priority || parent?.envelope.priority || "normal")
                || envelope.replyTo !== (parent?.envelope.id || null)
                || (args.recipient_session_id && envelope.destination.session !== args.recipient_session_id)
                || (args.workspace && envelope.destination.repo !== args.workspace)) {
                return { error: "request_id belongs to a different message." };
            }
            if (existing.state === "sent") {
                return { messageId: existing.messageId, requestId: envelope.id };
            }
            return deliver(existing);
        }
        const result = await request(machine, "list", { status: "active" });
        const matches = result.agents.filter((agent) =>
            args.recipient_session_id
                ? agent.session_id === args.recipient_session_id
                : agent.repo === args.workspace);
        if (matches.length !== 1) {
            return { error: matches.length === 0
                ? `No active recipient on "${machine}". Launch it manually and rediscover it.`
                : "Multiple peers match that workspace. Use an exact recipient_session_id." };
        }
        const destination = { machine, session: matches[0].session_id, repo: matches[0].repo };
        const queued = store.queueRemote(config.machine, senderId, destination, args, originalMessageId);
        return queued.error ? queued : deliver(queued);
    }

    return {
        async listAgents(sessionId, { status = "all", machine } = {}) {
            if (!["active", "stopped", "all"].includes(status)) {
                return { error: "Status must be active, stopped, or all." };
            }
            if (isLocal(machine)) {
                const result = store.listAgents(status);
                return { self: sessionId, ...result };
            }
            if (machine !== "all") {
                const result = await request(machine, "list", { status });
                return { self: sessionId, agents: result.agents.map((agent) => ({ ...agent, machine })) };
            }
            const agents = store.listAgents(status).agents.map((agent) => ({
                ...agent, machine: config?.machine || "local",
            }));
            const unreachable = [];
            await Promise.all(Object.keys(config?.peers || {}).map(async (peer) => {
                try {
                    const result = await request(peer, "list", { status });
                    agents.push(...result.agents.map((agent) => ({ ...agent, machine: peer })));
                } catch (error) {
                    const probe = probeState()[peer];
                    unreachable.push({ machine: peer, error: error.message, ...(probe && { last_ok: probe.last_ok, failures: probe.failures }) });
                }
            }));
            agents.sort((a, b) => a.machine.localeCompare(b.machine)
                || a.repo.localeCompare(b.repo) || a.session_id.localeCompare(b.session_id));
            unreachable.sort((a, b) => a.machine.localeCompare(b.machine));
            return { self: sessionId, agents, unreachable };
        },

        async sendMessage(senderId, args) {
            if (isLocal(args.machine)) {
                return args.request_id === undefined
                    ? store.sendMessage(senderId, args)
                    : { error: "request_id is only supported for remote messages." };
            }
            if (Boolean(args.workspace) === Boolean(args.recipient_session_id)) {
                return { error: "Provide exactly one of workspace or recipient_session_id." };
            }
            return remoteSend(senderId, args.machine, args);
        },

        async replyToMessage(senderId, args) {
            const original = store.getMessage(args.message_id);
            if (original.error) return original;
            if (original.message.recipient_session_id !== senderId) {
                return { error: "Reply to a message received by this session, not one sent by it or another peer." };
            }
            const transfer = store.transferForMessage(args.message_id);
            if (!transfer) {
                return args.request_id === undefined
                    ? store.replyToMessage(senderId, args)
                    : { error: "request_id is only supported for remote messages." };
            }
            const source = transfer.envelope.source;
            return remoteSend(senderId, source.machine, {
                ...args, recipient_session_id: source.session,
            }, args.message_id);
        },

        async getMessage({ message_id: messageId, machine }) {
            return isLocal(machine)
                ? store.getMessage(messageId)
                : request(machine, "get", { message_id: messageId });
        },
    };
}
