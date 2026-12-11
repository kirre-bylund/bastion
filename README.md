# bastion

The control plane for a fleet of `dm` sessions. One root, many dms,
outbound-only.

`bastion` is the only component with an inbound port. Every `dm` dials **up** to
it. It holds the view, the routing and the phone — and it holds no panes.

## What it is not

- **Not a session host.** Panes belong to the `dm` that spawned them. Kill
  `bastion` and every pane keeps running.
- **Not a fork of `dm`.** It talks to `dm` over HTTP and the CLI. The only `dm`
  change it needs is a per-pane agent role, which lives in the fork.
- **Not required.** A `dm` with no `bastion` configured is a plain `dm`.

## The shape

```
bastion  (always-on host, the only thing with an inbound port)
├── dm@laptop        (WSL2)
│   ├── pane  w1p1   Linux agent, unix socket
│   └── dm@container (sub-dm, own state dir)
├── dm@desktop       (WSL2)
└── dm@server        (Linux)
```

## Read first

- [0003 — Hierarchy](docs/decisions/0003-hierarchy.md): the design. Transport,
  the agent API, optionality, naming, repo split, build order.
- [0002 — Adoption scope](docs/decisions/0002-adoption-scope.md): what `dm` and
  Copilot CLI already give us.
- [0001 — Session layer](docs/decisions/0001-session-layer.md): `dm` in WSL2.

## Build order

1. **`bastion-connector` as a `dm` plugin** — dials out, reports, answers asks.
   No `dm` change.
2. **Agent API over HTTP** — the per-pane agent role. The only `dm` patch.
3. **`bastion` web UI** — the aggregated view and the phone.
4. **Sub-dm registration** — containers register through their machine dm.

## Status

Design, and the first slice of code: the ACP wire and the control plane.

| Package | What |
| --- | --- |
| `internal/acp` | the wire: the four objects, five statuses, five capabilities, nine frames, `acp/1` |
| `internal/server` | the control plane: `/connect`, token auth, handshake, ingest, resume, ping, command dispatch |

`go test ./...` covers both, including a fake connector that speaks ACP so the
server is testable without `dm`.

The decisions in `docs/decisions/` are the specification.
