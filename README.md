# agent-mesh

A small message mesh for coding agents: sessions on one machine share a SQLite database, peers on other machines are reached over SSH, and three or more sessions can share a room (a "face") with one log.

Adapted from [htekdev/agent-mesh](https://github.com/htekdev/agent-mesh) (commit `5cd38ec`, MIT, see `LICENSE`).

## Modules

| Import | Role |
|---|---|
| `store.mjs` | `openStore(path)`: sessions, messages, rate limits, rooms (`openFace`, `postToFace`, `readFace`, `faceLog`, `faceStatus`) |
| `router.mjs` | `createRouter(store, machines)`: local or remote delivery and replies |
| `network.mjs` | `loadMachines`, SSH transport (`requestPeer`), `dataDirectory` |
| `node.mjs` | `joinMesh({ name, kind })`: a non-agent node (dashboards, sites) with heartbeats |
| `helper.mjs` | The SSH entry point run on a peer; reads one JSON request on stdin |

Adapters live in the consuming tools: `copilot-config/mesh/extension.mjs` (Copilot CLI) and `pi-config/extensions/agent-mesh.ts` (Pi).

## Data directory

State is machine-local, never in this repository: `MESH_DIR`, default `~/.agent-mesh/`, holding `agent-mesh.db` (+ `-wal`/`-shm`) and `machines.json` (see `machines.example.json`). A checkout that still has a real `agent-mesh.db` beside the code keeps using it until that file is moved.

SQLite WAL needs every connection on the same host: never share the directory across machines. SSH carries requests only.

## Tests

`npm test` (Node 22.5+, uses `node:sqlite`).
