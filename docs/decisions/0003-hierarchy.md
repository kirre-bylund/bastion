# 0003 — Hierarchy: one root, many dms, outbound-only

- **Status:** proposed
- **Date:** 2026-12-11
- **Decides:** whether dm can be hierarchical, what the root is, how transport
  works across boundaries, and where the code lives.
- **Corrects:** [0002](0002-adoption-scope.md) on two points — Windows panes are
  display-first, not participation-first, and the hub is not a nicety but the
  only cross-boundary channel.

## The state we are in

Recorded because this is the design that survived the conversation. If a later
session reads only one section, read this one.

1. **`dm` is the session layer.** Adopted, not forked wholesale. It owns panes,
   durability, the ask/msg/plan protocol, and the web view.
2. **Unix sockets do not cross boundaries.** This is the single constraint that
   shapes everything below. It is true for containers, for Windows, and for
   other machines — one problem in three costumes.
3. **HTTP crosses boundaries.** Therefore HTTP is the participation channel for
   anything that is not a local Linux process.
4. **A Windows pane is a display surface, not an agent.** dm owns the PTY, so
   screen, scrollback and input work. But a Windows process cannot dial a Linux
   unix socket and there is no `dm.exe`, so it cannot report status, post to the
   box, or open an ask. 0002's "first-class pane target" was too strong.
5. **The sandbox and the single session are in tension.** Mounting the state
   socket into a container hands it a remote control for every pane on the host.
   That is not a sandbox.
6. **The resolution is hierarchy, not a bigger session.** Each boundary gets its
   own dm; the root aggregates. No boundary ever sees another's socket.
7. **The root is a control plane, not a session host.** It must never be a
   liveness dependency for work.

## The model

```
bastion  (always-on host, the only thing with an inbound port)
├── dm@laptop        (WSL2)
│   ├── pane  w1p1   Linux agent, unix socket
│   └── dm@container (sub-dm, own state dir)
│       └── pane w1p1  containerized agent, unix socket
├── dm@desktop       (WSL2)
└── dm@server        (Linux)
```

Three roles, and the distinction between them is the whole design:

| Role | Owns | Does not own |
| --- | --- | --- |
| **pane** | one process, one PTY | anything else |
| **dm** | its panes, its session, its state dir | other machines |
| **bastion** | the view, the routing, the phone | any pane, any session |

**Ownership never moves up.** A pane belongs to the dm that spawned it. `bastion`
can ask a dm to spawn, but it does not hold the pane. If `bastion` dies, every pane
keeps running and every dm keeps working. That is the durability premise applied
to the control plane.

**Registration is a tree, not a flat list.** A container cannot be dialled from
outside, so it registers through its machine dm. The tree is real, not metadata.

## The transport rule

Not a mode switch. **Both transports are always supported and end in the same
place.**

| Listener | When it binds | Who uses it | Auth |
| --- | --- | --- | --- |
| unix socket | always | local Linux agents | filesystem permissions |
| HTTP | when configured | containers, Windows, other machines | token |

Both dispatch to the same action set. After parse, there is one code path. The
config controls **whether the HTTP listener binds**, not which semantics apply.
That keeps the "one address per rule" premise intact: an action means the same
thing whichever door it came through.

The reason HTTP is opt-in rather than always-on is that binding a port is a
security decision, and a default-open port on a laptop is a mistake waiting to
happen.

## The agent API

The existing `dm web` token grants **full control** — `POST /api/action`,
`/api/keys`, `/api/msg` reach any pane. Handing that to a containerized agent
re-opens the hole the container was meant to close. `--read-only` does not help;
it is all-or-nothing.

So the HTTP listener needs a second, narrower surface for agents:

| Allowed | Denied |
| --- | --- |
| report my own status | write to another pane |
| post to the box under my own key | read another pane's screen |
| open and await my own ask | answer someone else's ask |
| read my own plan unit | dispatch or land a plan |

The token is minted **per pane at spawn** and passed in the pane's environment,
so the server knows which pane is calling without trusting the caller to say.
This is the one place dm must change: it currently has no per-pane credential.

### The rights model already exists — it is not pane-scoped

This was the open question that gated the design. It is answered, and the answer
is better than expected.

`internal/server/server_viewer.go` already implements a **three-tier rights
model** on the attach frame:

```go
wire.Msg{Type: "attach", Role: role, Input: input, Control: control}
```

| Tier | Actions | Gate |
| --- | --- | --- |
| `viewerReads` | `read`, `screen`, `status`, `ask-list`, `ask-await`, `msg-list`, `msg-wait`, `history`, `yank`, `replay` | always allowed |
| `viewerInputs` | `keys`, `write-to`, `exec`, `ask-answer`, `form-answer`, `focus` | requires `Input` |
| `viewerControls` | `split`, `close-pane`, `new-window`, `rename-workspace`, `zoom-pane` | requires `Control` |

The default is **refusal**: *"an action no list names is not run by a viewer, so
a new request action cannot quietly hand one the layout or the session's size."*
That is a deny-by-default allowlist, which is exactly the shape the agent API
needs.

**What is missing is the scope, not the mechanism.** The rights are per
*connection*, not per *pane*. A viewer with `Input` can `write-to` any pane in
the session. So the agent API is not a new subsystem — it is one more field on
the attach frame:

```
Role: "agent", Pane: "w1p1", Input: true, Control: false
```

and a scope check: when the role is `agent`, `m.Target` must equal the pane the
connection was minted for. Everything else — the allowlists, the refusal lines,
the deny-by-default — is already written and tested.

This is a much smaller change than 0003 originally assumed. It is a field and a
guard, not a new authorization layer.

#### The scope check is not one place — corrected after implementation

The first draft of this section said "one check in `viewerReqRefused`". That is
wrong, and the implementer caught it. `viewerReqRefused` guards `req` frames
only; two other frame types carry a target and would have escaped:

| Frame | Why it escapes a `req`-only check | Where the check belongs |
| --- | --- | --- |
| `keys` | a separate frame type, not a `req` | `serveKeys` |
| `resize` | a separate frame type, not a `req` | `serveResize` — refused outright; an agent is a subscription and never sizes |

There is a third hole that is not about targets at all. The stated rule was
"every request whose `Target` is set must equal that pane", which covers
*requests* but not *broadcasts*. A viewer's picture and byte lane is pushed, not
requested, so an agent would have received another pane's `screen` and `bytes`
without ever naming a target. The lane must be scoped too — `client.seesPane` —
or the read half of the boundary is decorative.

Two smaller rules the implementation had to settle:

- **An empty `Target` is not a scope escape**, but it must not resolve to the
  active window's focus either. For `keys`, an empty target resolves to the
  agent's own pane. Otherwise an untargeted keystroke lands in whatever pane the
  human happens to have focused.
- **A pane-less agent attach is refused.** A scope with no pane is the whole
  session, which is the hole the role exists to close.

The general lesson, worth carrying to any future role: **a rights model that
gates on request actions is not the same as a rights model that gates on
targets.** The first is a list; the second is a predicate that must hold on
every path a target can travel — request, frame type, and broadcast.

## Optionality: bastion is a view, never a dependency

This is a hard requirement, and dm's design already satisfies it. Three
properties, each verified in the source:

**1. State is a file, and asks live in it.** `internal/session/state.go` carries
the ask store in the session state:

```go
// Ask is the session's questions for the reader: the open ones and the
// answered ones not yet closed, oldest first.
Ask    []ask.Request `json:"ask,omitempty"`
AskSeq int           `json:"askSeq,omitempty"`
```

So an open ask survives a full reboot. A `bastion` that connects late reads the
state file and sees every open ask — it does not need to have been present when
the ask was opened. **Late connection is not a special case; it is the normal
case.**

**2. The local human keeps full control.** `bastion` attaches as a viewer. The
sizing client — the TUI — is a different role, and a viewer *cannot* size the
session or change the layout. So a local terminal is always the authoritative
client, and `bastion` can never take that away. Verified: `refuseViewerSize`,
`refuseViewerScreen`, `refuseViewerLayout`.

**3. Nothing depends on `bastion` being up.** Because state is in the file and
the local client is authoritative, killing `bastion` changes nothing about the
session. The test is in "what would make this wrong" below.

### Multiple bastions

The architecture permits it, and the reason is the same property: `bastion` is a
read-mostly viewer over replicated state. Two bastions are two viewers. They do
not coordinate, because they do not own anything.

The one thing that would need care is **answering** an ask from two bastions at
once. dm's claim-once model handles it: *"A verdict is claimed once, so a stale
approval cannot be handed to the next round."* The second answer is refused.

No use case is known. The design does not forbid it, and that is the correct
posture — it falls out of the optionality requirement rather than being built
for.

## Outbound-only

Every dm dials **up** to its parent. Nothing dials down.

```
container dm  ──outbound──▶  machine dm  ──outbound──▶  bastion
```

This single rule solves four problems at once:

- **Containers** have no inbound route, and need none.
- **NAT and changing networks** do not matter, because the connection is
  outbound and re-established.
- **Firewalls** need one rule on one host, not one per machine.
- **The phone** reaches one address, not three.

`bastion` is the only component with an inbound port, and it is the only
component that must be always-on.

### Outbound-only is about who dials, not which way data flows

This is the part that is easy to misread, so it is stated plainly: **once a dm
has dialled up, the connection is full-duplex.** `bastion` writes the answer
back down the same pipe. There is no inbound port and no NAT hole. This is how
every NAT-traversal system works — Tailscale, MQTT, ngrok.

So an ask travels:

```
agent ──unix──▶ container dm ──established──▶ machine dm ──established──▶ bastion
                                                                          │
                                                                       human
                                                                          │
agent ◀──unix── container dm ◀──established── machine dm ◀──established── bastion
```

Three hops each way, but **no connection setup** — the pipes are already open.
It is a write, not a handshake.

### Asks are replicated, not proxied

If an ask lived only at `bastion`, every ask would have to reach the top, and
`bastion` would become a liveness dependency for the human gate. That violates
the premise above: kill `bastion` and work must continue.

So the ask is **replicated up the tree**, not proxied through it:

| | Proxied | Replicated |
| --- | --- | --- |
| Ask lives | only at `bastion` | at every dm in the path |
| Local human can answer | no | **yes** |
| `bastion` down | asks stall | **asks still answerable locally** |
| Double answers | n/a | prevented by claim-once |

dm already has the claim model — *"A verdict is claimed once, so a stale approval
cannot be handed to the next round."* That is exactly what replication needs, and
it is why this is a small change rather than a distributed-consensus problem.

### Why the latency is smaller than it looks

Two reasons:

1. **The human is the bottleneck by orders of magnitude.** Hop latency is
   single-digit milliseconds; a human takes seconds to minutes. Three hops is
   noise against that.
2. **dm's ask is already asynchronous.** `dm ask await <id> --timeout 25s`
   returns `pending` and the agent calls again. The agent never blocks on a
   synchronous round trip, so tree depth adds *propagation* delay, not *blocking*
   delay.

The one case where depth genuinely hurts: an ask that must reach the phone while
the local human is away. Then it is three hops plus a phone round trip. Still
bounded and still asynchronous, but it is the case to measure before building
the UI.

## Naming

**Recommendation: `bastion`.**

A bastion is the fortified position at the exposed edge — the one place an
attacker must pass through, and the one place that is built to be reached. That
is precisely the root's role: it is the only component with an inbound port and
the only one the phone talks to. The name describes the network topology, which
is the load-bearing property, rather than the ownership topology.

It also fits the existing vocabulary (`dm` = dungeon master, `dungeon`,
`encounter`, `minion`, `lane`, `plan`), it is seven letters, and it has no
consumer-product collision.

One nuance worth knowing: a bastion is an *outpost*, not a *center*. The root is
both — exposed at the edge and the place everything reports to. `bastion` names
the first, which is the property that makes outbound-only work.

Alternates, with their costs:

| Name | Why | Cost |
| --- | --- | --- |
| `keep` | the central stronghold; everything reports here | **collides with Google Keep**; names the center, not the edge |
| `tower` | watchtower; you see everything from it | generic, many products |
| `spire` | high vantage | less obvious meaning |
| `crown` | top of the hierarchy | implies ownership, which is wrong |
| `helm` | where you steer from | collides with Helm (Kubernetes) |
| `perch` | where you sit and watch | passive; no control connotation |

Known collision: **Azure Bastion** is a jump-host service, which is closer in
domain than Google Keep. It is an enterprise product rather than a consumer one,
so it is judged acceptable — but it is a real cost and worth knowing.

**The project name is still open.** `bastion` names the root component. The thing
that is not `dm` and not the orchestrator is still unnamed, and this document
does not settle it.

## Repo split

**Two repos, and a one-patch fork. The connector needs no dm change at all.**

| Piece | Where | Why |
| --- | --- | --- |
| `dm` upstream | pinned version | the session layer, unchanged where possible |
| `dm` fork branch | **one patch** | the per-pane agent role |
| `bastion` | **separate repo** | the root: registration, aggregation, web UI, phone |
| `bastion-connector` | **a dm plugin** | dials out; no dm change |

### The connector is a plugin, not a patch

`PLUGINS.md` defines a plugin as *"a program in a pane"* whose API is the whole
CLI. That is exactly what a connector needs, and it means the connector requires
**no dm change**:

| Need | Available to a plugin |
| --- | --- |
| Dial out to `bastion` | it is just a program |
| Read session state | `dm list --json`, `dm status`, `dm msg sub` |
| Answer an ask | `dm ask answer <id>` |
| Post to the box | `dm msg post` |
| Keep its cursor | `DM_PLUGIN_STATE_DIR` (0700, dm never touches it) |
| Survive detach and server restart | by contract |
| Respawn after reboot | argv pinned in `state.json` |

The limits are all workable:

| Limit | Consequence | Fix |
| --- | --- | --- |
| No restart policy | a crash closes the pane | wrapper loop in the same pane |
| No `dm plugin stop` | stop by closing the pane | acceptable |
| Cannot be a float | must be `split` or `window` | a dedicated window, or shelve it |
| `dm` calls fail during a server restart | the connector must redial | resume from the last `seq` |
| Runs as the user, unsandboxed | trusted component | correct — it *is* trusted infrastructure |

The connector is a pane, so it is visible. A dedicated window named `bastion` is
the clean answer; a shelved pane has no rect and no window but keeps running.

### Why the agent API is still a patch

A plugin could also bridge a containerized agent — the agent talks HTTP to the
plugin, the plugin talks CLI to dm — and that would remove the fork entirely.

It is rejected because it **moves the security boundary into our code.** The
plugin runs as the user with full CLI access; a bug in it is an escape. dm's
server is tested, and the scoping there is a field plus a guard. For an
*untrusted* agent, the boundary belongs in dm.

So the split is: **plugin for the trusted connector, patch for the untrusted
agent.** The fork is one patch, not two.

### The patch

**Per-pane agent role** — one field on the attach frame (`Role: "agent"`,
`Pane: <id>`) and a scope predicate that must hold on every path a target can
travel: `req` actions, the `keys` and `resize` frame types, and the broadcast
lane. The allowlists already exist; this scopes them. See §The scope check is
not one place for the three holes the first draft missed.

Everything else — registration, aggregation, the web UI, the phone, the
connector — lives outside dm. That keeps the dependency honest: if `bastion` is
abandoned, dm still works as a plain session layer.

## What would make this wrong

- **The per-pane token cannot be enforced.** *Resolved:* dm already has a
  deny-by-default rights model (`viewerReads` / `viewerInputs` /
  `viewerControls`). The change is one field on the attach frame plus a scope
  predicate across `req`, `keys`, `resize` and the broadcast lane — not a new
  authorization layer. See §The rights model already exists and §The scope check
  is not one place.
- **`bastion` becomes a liveness dependency.** If panes stop working when
  `bastion` is down, the design has failed its own premise. Test this by killing
  `bastion` and confirming work continues. *Mitigated by design:* state is in
  the file, asks are in the state, and the local TUI is the authoritative
  sizing client. `bastion` is a viewer and cannot take control.
- **The tree becomes a routing problem.** If a container's ask must traverse two
  hops to reach the phone, latency or loss makes it unusable. Measure the round
  trip before building the UI. Note that replication (§Asks are replicated)
  removes the *liveness* risk but not the *latency* risk — the ask is still
  answerable locally, but the phone still waits for propagation.
- **Replication produces double answers.** Two humans answer the same ask at two
  levels. dm's claim-once model should prevent it; if it does not hold across
  hops, the ask needs a single owner and the design gets harder.
- **The fork drifts.** If the one patch grows past a few hundred lines, it is a
  fork in fact and the upstream dependency is a fiction.
- **The connector plugin is not durable enough.** A plugin has no restart policy
  and no `dm plugin stop`. If the wrapper loop proves fragile, the connector
  needs a supervisor outside dm, and the "no dm change" claim weakens.
- **The plugin's CLI access is too broad.** A connector plugin can drive every
  pane. That is correct for trusted infrastructure, but it means the connector
  must be reviewed like a credential, not like a script.
- **`bastion` is more work than the work it serves.** It is a control plane with
  auth, aggregation, and a UI. If it takes longer than the sessions it manages,
  the project has inverted.
- **The name collides.** If `bastion` is confusing in practice, rename it before
  anything is published.

## Build order, mapped to the slices

The brief's slices still govern. This is how the hierarchy serves them:

| Slice | What it needs from this design |
| --- | --- |
| 1. Policy removes the prompt tax | agent API (containers) + native sandbox (Windows) |
| 2. One session survives a closed lid | nothing new — `dm` already does this |
| 3. Attach from a second machine | the connector plugin, dialing out to `bastion` |
| 4. Approve from the phone | `bastion` web UI over the aggregated view |

So the build order is:

1. **`bastion-connector` as a dm plugin** — dials out, reports, answers asks.
   **No dm change.** Unblocks slice 3, and it is the cheapest thing on the list.
2. **Agent API over HTTP** — the per-pane agent role. Unblocks containers and
   Windows. This is the only dm patch.
3. **`bastion` web UI** — the aggregated view and the phone. Unblocks slice 4.
4. **Sub-dm registration** — containers register through their machine dm.

The order changed from the earlier draft: the connector moved to the front
because it needs no dm change, so it can prove the outbound model before any
patch is written. Item 2 is the one that must be right; everything else is
aggregation over it.

## Not decided here

- The project name.
- How the phone authenticates to `bastion` — Tailscale identity, token, or both.
- Whether `bastion` stores history or is purely a live view.
- Whether a dm can have two parents (it should not, but the failure mode is
  unexamined).
- What happens to a container dm when its machine dm restarts.
