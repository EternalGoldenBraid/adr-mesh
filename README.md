# adr-mesh

![Agents exchanging messages; rooms form when three or more are all connected](assets/teaser.gif)

A small message mesh for programs that act as agents. Sessions on one machine share a SQLite database; machines are linked over SSH. Three or more sessions can share a room (a "face") with a single log.

Adapted from [htekdev/agent-mesh](https://github.com/htekdev/agent-mesh) (MIT; see `LICENSE`).

> **Disclaimer.** This is a personal project, provided as is, without warranty. It is not a security boundary: every participant is trusted equally, and anyone who can write the database or log in over SSH to an enrolled machine can message, and be messaged by, every agent on it. Do not use it to protect anything that matters.

## Use

Requires Node 22.5 or newer (`node:sqlite`).

```js
import { joinMesh } from "adr-mesh/node";

const me = joinMesh({ name: "my-tool" });
me.agents();                                   // who is online
me.send({ workspace: "other-repo", content: "hello" });
me.inbox();                                    // unread messages
const { faceId } = me.faces.open({ members: [a, b], topic: "plan" });
me.faces.post(faceId, "first post");
me.close();
```

The lower-level pieces are `store` (database), `router` (local or remote delivery) and `network` (SSH transport). `helper.mjs` is the entry point that runs on a peer machine.

## Data

State lives in `MESH_DIR`, default `~/.agent-mesh/`: `agent-mesh.db` and, for multiple machines, `machines.json` (see `machines.example.json`). Keep the directory on a local disk and never sync or mount it across machines; SSH carries requests, not database files.

## Test

```
npm test
```
