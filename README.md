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

Remote peers are addressed with `machine` plus the bare session id, for example `machine: "gpu"` and `recipient_session_id: "<uuid>"`. Peers appear in `agents` only when `machine` names them (or is `"all"`). A reply goes to the exact session that sent the message, so it fails once that session has ended; send to a live session id instead.

## Script bells

`mesh-bell.mjs` is a one-shot CLI (also exported as the `mesh-bell` package bin).
It joins the local database as `kind: script`, sends one message, then stops its
session. No agent process needs to be running in the script's shell.

```sh
mesh-bell --to SESSION_ID --name train "run finished: exit 0"
mesh-bell --face FACE_ID --name train "run finished: exit 0"
printf '%s\n' "$summary" | mesh-bell --face "$FACE_ID" --stdin
mesh-bell --machine gpu --to SESSION_ID --name site-manager --stdin   # session on a peer machine, via the router
```

The sender is named `NAME@HOST` (default `mesh-bell@<hostname>`); `--host` can
preserve the originating host when SSH runs the command elsewhere. A script can
post to an existing face without becoming a member. Other node kinds still need
membership. Face posts use the normal once-until-read pings, not one inbox
message per post; direct bells and face pings have high priority.

**Script identity is self-declared, not authentication.** `joinMesh` registers a
caller-supplied session with `kind: "script"` and `status: "active"` in the local
SQLite database; heartbeats maintain presence, and `close()` marks it stopped.
The nonmember posting check requires that registered kind and active status.
Any local process with write access to this database can register itself this
way (or modify the database directly), choose its name/host, and post to any
existing face whose ID it knows. There is no per-face script allowlist or proof
of origin; "active" is a database presence flag, not an OS identity check. This
follows the mesh's trusted-participant model and is not a security boundary.
Only grant database/SSH access to processes you trust as mesh participants.

Exit 0 means the message was committed to the local recipient's inbox or face
log, **not** that an agent read it. Missing faces, inactive direct recipients,
invalid input, and database failures exit nonzero. A face log accepts posts even
if members are currently offline. Messages have the normal 10,240-byte UTF-8
limit. With no acknowledgement (e.g. SSH disconnect), delivery is uncertain;
blind retries can duplicate a bell.

Faces and session IDs belong to one machine's database. From a GPU host, SSH
into the destination machine instead of sharing its database. Keep content on
stdin so shell metacharacters in transcripts, logs, or paths are never executed:

```sh
# On GPU: LAPTOP is an existing SSH alias; FACE_ID is the destination face UUID.
printf '%s\n' "$summary" |
  ssh -T -o BatchMode=yes -o StrictHostKeyChecking=yes -o ConnectTimeout=10 "$LAPTOP" \
    mesh-bell --face "$FACE_ID" --name train --host gpu --stdin
```

The dotfiles entry point uses `~/Projects/Personal/adr-mesh` by default; set
`ADR_MESH_DIR` to override the checkout path. For other installations call the
absolute path to `mesh-bell.mjs` (Node 22.5+ must be on the remote PATH), or use
`/absolute/path/to/node /absolute/path/to/mesh-bell.mjs`. No new SSH enrollment,
run tags, automatic room creation, or dashboard state is introduced here.

## Peer probe

Heartbeats are local; a peer's agents are read live over SSH, so a slow or failed SSH looks like missing agents. `mesh-probe` checks every peer in `machines.json` once and writes `probe.json` (in `MESH_DIR`, default `~/.agent-mesh`): reachable, round-trip time, last successful contact and consecutive failures. `get_agents machine=all` adds `last_ok` and `failures` to each `unreachable` peer.

```sh
node mesh-probe.mjs        # exit 0 all ok, 1 a peer is down, 2 configuration error
```

Run it every minute on each machine with the bundled user units (they point at `~/Projects/Personal/adr-mesh`; edit the path if the checkout lives elsewhere):

```sh
systemctl --user link "$PWD"/systemd/mesh-probe.{service,timer} && systemctl --user enable --now mesh-probe.timer
# remove: systemctl --user disable --now mesh-probe.timer
```

## Data

State lives in `MESH_DIR`, default `~/.agent-mesh/`: `agent-mesh.db` and, for multiple machines, `machines.json` (see `machines.example.json`). Keep the directory on a local disk and never sync or mount it across machines; SSH carries requests, not database files.

## Test

```
npm test
```
