import { join } from "node:path";
import { openStore } from "./store.mjs";
import { dataDirectory, loadMachines, validateEnvelope } from "./network.mjs";

// One SSH invocation handles one request. Stdout is exclusively the JSON response;
// runtime diagnostics remain on stderr. There is no SQL or process-execution API.
let machine = null;
let store;
try {
    const config = loadMachines();
    if (!config) throw new Error("Remote messaging is disabled: machines.json is missing.");
    machine = config.machine;
    let input = "";
    let bytes = 0;
    process.stdin.setEncoding("utf8");
    for await (const chunk of process.stdin) {
        bytes += Buffer.byteLength(chunk, "utf8");
        if (bytes > 65_536) throw new Error("Mesh request exceeds 65536 bytes.");
        input += chunk;
    }
    const request = JSON.parse(input);
    if (request.version !== 1 || request.machine !== machine) {
        throw new Error("Mesh protocol version or destination machine mismatch.");
    }
    if (!["list", "get", "receive"].includes(request.operation)) {
        throw new Error("Unsupported mesh operation.");
    }
    if (request.operation === "receive") {
        validateEnvelope(request.envelope);
        if (!Object.hasOwn(config.peers, request.envelope.source.machine)) {
            throw new Error("Source machine is not enrolled in this mesh.");
        }
    }
    store = openStore(join(dataDirectory, "agent-mesh.db"));
    const result = request.operation === "list"
        ? store.listAgents(request.status)
        : request.operation === "get"
            ? store.getMessage(request.message_id)
            : store.receiveRemote(machine, request.envelope);
    if (result.error) throw new Error(result.error);
    process.stdout.write(JSON.stringify({ version: 1, machine, ok: true, result }, (_, value) =>
        typeof value === "bigint" ? Number(value) : value));
} catch (error) {
    process.stdout.write(JSON.stringify({ version: 1, machine, ok: false, error: error.message }));
} finally {
    store?.close();
}
