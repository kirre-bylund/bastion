# 0004 — The wire: a generic agent control protocol

- **Status:** proposed
- **Date:** 2026-12-11
- **Decides:** the protocol between a connector and `bastion`, and whether it is
  dm-specific.
- **Depends on:** [0003](0003-hierarchy.md) (outbound-only, the agent API).

## The question

Two agents will work in parallel: one on the connector, one on `dm`. They need a
contract before they start, or they will invent two.

The question is what shape that contract takes.

| Option | What it means | Cost |
| --- | --- | --- |
| **A. dm-shaped** | the connector forwards `dm`'s own wire frames | fast; `bastion` becomes a `dm` client and no other harness can ever connect |
| **B. generic** | define the smallest vocabulary `bastion` needs; `dm` is one adapter | a spec to write; a translation layer to maintain |

## Recommendation: generic shape, minimal vocabulary

**`bastion` accepts one protocol. Connectors adapt to it.**

This is the same principle as `dm`'s provision adapters: one neutral package, N
adapters, no harness name in the core. `dm`'s own internals doc states the rule —
*"No harness name inside the neutral package. Not a path, not a branch, not an
error string."* The wire should hold the same line.

The vocabulary is deliberately small. It models only what `bastion` needs to
answer one question: **what needs me, and let me act on it.**

| | Count | What |
| --- | --- | --- |
| Objects | 4 | node, unit, ask, message |
| Statuses | 5 | `idle`, `working`, `blocked`, `done`, `error` |
| Capabilities | 5 | `report`, `answer`, `message`, `spawn`, `focus` |

That is the whole protocol. Anything a harness has beyond this is **metadata**,
not protocol. A harness that cannot express its work in these four objects is
not a harness `bastion` can drive — and that is a useful boundary, not a
limitation.

## Why not dm-shaped

A dm-shaped wire would be faster to build and would make `bastion` a `dm` client
in all but name. Three things break:

1. **`bastion` inherits `dm`'s version.** Every `dm` wire change becomes a
   `bastion` change. The two repos stop being independent, which is the whole
   reason they are separate.
2. **The pane becomes the unit.** `dm`'s unit is a pane. Claude Code's unit is a
   session. A CI job's unit is a job. Baking "pane" into the wire means every
   future connector lies about what it has.
3. **The human gate gets lost in the transport.** `dm`'s wire carries screen
   bytes, VT snapshots, layout trees, scrollback. `bastion` needs none of that.
   It needs *what needs me*. Forwarding the transport drags the screen along.

## Why not fully generic either

The honest risk: a protocol that tries to fit everything fits nothing. Every
"universal" agent protocol has died of this.

The mitigation is that the vocabulary is **opinionated and minimal**. We do not
model harness features. We model the human gate. A connector that wants to send
a diff sends it as a message body. A connector that wants to send a transcript
sends it as a message body. The protocol does not know what a diff is, and that
is the point.

The test for whether something belongs in the protocol: **does `bastion` need to
act on it?** If yes, it is protocol. If it is only displayed, it is a message
body.

## The protocol

Working name: **ACP** (Agent Control Protocol). Version string `acp/1`.

### Transport

**One WebSocket per connector, dialed outbound.** JSON frames, one object per
message.

WebSocket because 0003's outbound-only rule needs full-duplex over a single
connection the connector opened. `bastion` writes commands back down the same
pipe; there is no inbound port on the connector's side.

Fallback: **SSE + POST** where WebSocket is blocked by a proxy. Same frames, two
channels. Not built until needed.

### Identity and auth

The connector dials `wss://<bastion>/connect` with a bearer token in the
`Authorization` header. The token is minted by `bastion` per node and stored in
the connector's state directory.

The token identifies the **node**, not the user. A node is one connector
instance on one machine.

### The four objects

**Node** — the connector itself.

```json
{
  "id": "laptop",
  "kind": "dm",
  "label": "Erik's laptop",
  "host": "Eriks-Laptop",
  "capabilities": ["report", "answer", "message", "spawn", "focus"],
  "meta": {}
}
```

`kind` is free text. `dm`, `claude`, `codex`, `ci`. `bastion` never branches on
it; it is for the human and for routing rules.

**Unit** — anything that can need attention.

```json
{
  "id": "w1p1",
  "label": "pi · my-agent-env",
  "status": "working",
  "detail": "running go test",
  "meta": { "cwd": "/home/erik/src/x", "branch": "main" }
}
```

`status` is one of the five. `detail` is one line, for the list. `meta` is
free-form and never interpreted by `bastion`.

**Ask** — a request for a human decision.

```json
{
  "id": "a1",
  "unit": "w1p1",
  "title": "Which base do we branch from?",
  "created": "2026-12-11T13:00:00Z",
  "questions": [
    {
      "header": "base",
      "question": "Which base do we branch from?",
      "multi": false,
      "options": [
        { "label": "main", "description": "the default branch" },
        { "label": "release/0.5", "description": "the shipped line" }
      ]
    }
  ]
}
```

A question with no options is freeform. This mirrors `dm`'s ask shape because
that shape is already the right one — but the protocol does not require `dm`'s
storage, ids or limits.

**Message** — a log entry.

```json
{
  "seq": 41,
  "key": "lane/provision/w3",
  "state": "blocked",
  "body": "cloudflare-worker-token does not exist in the vault",
  "at": "2026-12-11T13:00:00Z"
}
```

`seq` is per node and only grows. It is the resume cursor.

### Frames

**Connector → bastion**

| Type | Payload | When |
| --- | --- | --- |
| `hello` | `protocol`, `node`, `since` | on connect |
| `snapshot` | `units`, `asks`, `messages`, `seq` | after `welcome` |
| `event` | `seq`, `kind`, `object` | on change |
| `result` | `id`, `ok`, `error` | after a command |
| `pong` | `nonce` | after a ping |

**bastion → connector**

| Type | Payload | When |
| --- | --- | --- |
| `welcome` | `node_id`, `server_time`, `limits`, `snapshot` | after `hello` |
| `command` | `id`, `action`, `target`, `args` | when the human acts |
| `ping` | `nonce` | every 30s |
| `ack` | `seq` | after an event |

`welcome.snapshot` is a boolean: `true` means send a `snapshot` now, `false` means
resume from `hello.since`. `welcome.limits` carries `max_frame_bytes`,
`ping_interval_ms` and `replay_window`.

`event.kind` is one of `unit`, `ask`, `message`, `gone`. `object` is the object
itself, or `{ "id": ... }` for `gone`.

A version refusal happens before any command exists, so it is delivered as a
`result` with an empty `id` and `ok: false`.

### Commands

| Action | Target | Args | Capability |
| --- | --- | --- | --- |
| `answer` | ask id | `items`, `note` | `answer` |
| `message` | key | `state`, `body` | `message` |
| `spawn` | — | `spec` | `spawn` |
| `focus` | unit id | — | `focus` |

A command the connector did not declare is refused with `result.ok = false` and
an error naming the capability. `bastion` must not send it in the first place;
the refusal is a guard, not a flow.

### Lifecycle

```
connector                          bastion
    │                                 │
    ├── hello {protocol, node, since} ─▶
    │                                 │
    ◀── welcome {node_id, limits} ─────┤
    │                                 │
    ├── snapshot {units, asks, ...} ──▶   (full state)
    │                                 │
    ├── event {seq: 42, ...} ─────────▶
    │                                 │
    ◀── ack {seq: 42} ─────────────────┤
    │                                 │
    ◀── command {answer, a1} ──────────┤
    │                                 │
    ├── result {id, ok} ──────────────▶
    │                                 │
    ◀── ping {nonce} ──────────────────┤
    ├── pong {nonce} ─────────────────▶
```

**Resume.** `hello.since` is the last `seq` the connector delivered. If `bastion`
still holds that cursor, it replays from there and sends no `snapshot` request.
If it does not, it asks for a `snapshot`. The connector always keeps its cursor
in `DM_PLUGIN_STATE_DIR` (or its own state dir), so a restart resumes rather than
replays.

**A cursor is not a resume point without a baseline.** This was missing from the
first draft and the implementer caught it. A `bastion` that has never received a
snapshot holds no state to replay *onto* — a cursor alone says "start here" with
nothing to start from. So resume has two preconditions, not one:

| Condition | Result |
| --- | --- |
| cursor held **and** a baseline snapshot exists | replay from `since` |
| cursor held, **no** baseline | request a snapshot |
| cursor not held | request a snapshot |

The `welcome` frame therefore carries a `snapshot` boolean: `false` means resume,
`true` means send one. The first draft said "asks for a snapshot" without naming
a field, which left the connector guessing.

**Ingestion is idempotent.** A seq at or below the cursor was already delivered,
so it is acknowledged and ignored: it neither changes state nor enters the replay
log a second time. A retried event must not rewind state that a later seq already
moved.

**A snapshot may not regress.** A snapshot behind the cursor is refused, because
applying it would leave the state of an earlier seq while still advertising the
later cursor as a resumable baseline. The one exception is the snapshot `bastion`
asked for in `welcome`: that is a new baseline, so its seq may be behind and the
cursor moves with it.

**Heartbeat.** `bastion` pings every 30s. A node that misses two pings is marked
`stale` and its units are shown as unknown, not as `working`. This is the
"never block longer than 90 seconds" rule applied to the control plane: a silent
connector is a cue to look, not a verdict.

`stale` is **not** a sixth status. The five statuses belong to the connector and
describe its work; `stale` is a `bastion`-side liveness mark about the
connection. A stale node's units render as `Unknown`, which is a rendering
decision, not a protocol value. Adding a sixth status would have let the control
plane lie about what the connector said.

Liveness is counted on the tick, before the ping is written, and the write itself
is bounded by a ping timeout. A write that cannot complete within that budget is
a socket that is not draining, which is the same verdict the miss counter
reaches; `bastion` disconnects rather than parking behind a peer that stopped
reading. Counting before the write is what makes the counter reach two: a loop
that only counts after a successful write would stall on the first blocked write
and never mark the node stale.

**Synchronization is not liveness.** A pong proves the socket is alive; it does
not prove the cached state is current. When a reconnect needs a snapshot, the
cached units stay unknown until that snapshot arrives, even while pings are
answered. Otherwise the previous connection's `working` units would be
republished as known before the replacement has reported anything.

A dropped socket is stale immediately. Waiting for two missed pings assumes the
pings can still be sent; when the connection is gone they cannot, so the miss
counter would never reach two and the cached units would keep looking known and
working behind a connection that no longer exists. The stale mark on disconnect
is the same verdict the heartbeat reaches, arrived at sooner.

**Disconnect.** A dropped connection changes nothing on the connector's side.
Units keep running, asks stay open in the local state file, and the connector
redials with backoff. This is 0003's optionality requirement, enforced by the
protocol rather than by convention.

**Replay window.** "Still holds that cursor" needs a bound, or `bastion` grows
without limit. The window is configurable, default 512 events per node. Past it,
the cursor is treated as not held and a snapshot is requested. The bound is
announced in `welcome.limits` so a connector can reason about it rather than
discover it.

**Handshake ordering.** `welcome` is the first frame `bastion` sends on a
connection. A connection becomes dispatchable only after `welcome` and any
replay are on the wire, so a command issued during a reconnect waits for the
handshake rather than overtaking it. A command whose connection closes before
its result arrives fails rather than waiting for a result that can no longer
come.

The welcome and replay writes are bounded by a startup timeout. A peer that
stops reading a large replay would otherwise hold the handler open after the
stale mark was cleared and before the heartbeat starts, leaving cached units
looking known with nothing watching the socket. If the timeout expires the
connection is dropped, which marks the node stale.

**Replay floor.** `bastion` records the last seq it can no longer replay from:
the seq of the snapshot that established the baseline, or of the last event
evicted from the replay window. A cursor at or above that floor is resumable.
The floor is recorded rather than derived from the oldest retained seq minus
one, because seqs only grow and need not be contiguous: after snapshot 40 and
event 42, a cursor of 40 is fully held even though 41 never existed.

**Object identity.** A unit, ask or `gone` object without an id is refused on
both ingestion paths, before any state changes. An id is the key the object is
stored under, so a missing one would overwrite the empty-string entry and
advance the cursor, after which a corrected retry at the same seq would look
already applied and be ignored.

**One connector, one owner.** A node has one live connection. A replacement
retires the previous one, and frames read from the retired socket are discarded:
they describe a session that is no longer the node's, so they may not mutate its
state or answer its commands. The ownership check is made under the same lock as
the mutation.
### Versioning

`hello.protocol` is `acp/1`. `bastion` refuses a major version it does not speak
and names the one it saw. A minor addition is a new optional field; a connector
that omits it is valid.

## The dm adapter

The connector is a `dm` plugin. It maps `dm`'s objects onto ACP:

| ACP | `dm` source |
| --- | --- |
| node | the session: `dm ls`, `DM_SESSION` |
| unit | a pane: `dm list --json` |
| unit.status | `dm status` (OSC 7501) |
| unit.meta | cwd, branch, app, dirty from `dm list --json` |
| ask | `dm ask list --json` |
| message | `dm msg list --after <seq> --json` |
| `answer` command | `dm ask answer <id>` |
| `message` command | `dm msg post` |
| `spawn` command | `dm split` / `dm new-window` |
| `focus` command | `dm focus` |
| cursor | `DM_PLUGIN_STATE_DIR/cursor` |

Every mapping is a CLI call. **The connector needs no `dm` change**, which is
what 0003 established.

A second harness writes a second connector with a different table. `bastion`
does not change.

## What would make this wrong

- **The four objects cannot express a real harness.** If a connector has to
  smuggle meaning into `meta` to be usable, the vocabulary is too small and the
  protocol is a lie.
- **`bastion` starts branching on `kind`.** The moment it does, the protocol is
  no longer generic and the adapter boundary has leaked.
- **The resume cursor is not enough.** *Resolved:* a cursor needs a baseline
  snapshot to replay onto, and the replay window needs a bound. Both are now in
  §Lifecycle, and `welcome.snapshot` names the field the first draft left
  implicit.
- **WebSocket is blocked in practice.** If a proxy on any of the three machines
  refuses the upgrade, the SSE fallback is not optional and must be built first.
- **The connector's CLI polling is too slow.** ACP assumes the connector can
  report a change promptly. If `dm msg list --after` polling is the only source,
  the latency may be worse than the human gate needs.
- **A second connector is never written.** Then the generic shape cost more than
  it returned, and a dm-shaped wire would have been correct. This is the honest
  test: the second connector is what justifies the first abstraction.

## Not decided here

- The exact `spawn` spec shape. It is the one command with a rich argument, and
  it should be designed against a real use case rather than guessed.
- Whether `bastion` stores history or is a live view only.
- Whether a node can have more than one connector (it should not).
- The SSE fallback's frame mapping.
- Authentication beyond the node token — see 0003's open question on the phone.
