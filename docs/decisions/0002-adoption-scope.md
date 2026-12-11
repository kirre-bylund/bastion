# 0002 — Adoption scope: what `dm` and Copilot CLI already give us

- **Status:** proposed
- **Date:** 2026-12-11
- **Supersedes in part:** [0001](0001-session-layer.md). 0001 called fork 3 (the
  sandbox) the critical path and implied we would build one. That is wrong:
  Copilot CLI already ships an OS-level sandbox. 0001's session-layer decision
  stands unchanged.
- **Corrected by:** [0003](0003-hierarchy.md). Two claims below are too strong:
  Windows panes are **display-first, not participation-first** (a Windows process
  cannot dial a Linux unix socket), and the hub is not a nicety but the **only
  cross-boundary channel**. 0003 replaces the hub with a hierarchical root
  (`keep`) and adds the agent API that makes participation real.
- **Decides:** what we adopt, what we build, and where each kind of work runs.

## The short version

Three of the four premises are already implemented, and the fourth — the
sandbox — is implemented in the agent harness rather than in the session layer.
The build list is four items, and none of them is a sandbox:

1. Mount `dm-fleet` and `dungeon` into Copilot CLI.
2. Write the sandbox policy file.
3. Adopt a placement rule: Windows-native agents for Windows work, Linux panes
   for everything else.
4. Build the hub as a wrapper over N `dm web` listeners.

Everything below is the evidence for that list.

## 1. What `dm` already is

Measured against `dm 0.13.0+e4af6d7 (linux/amd64)` in WSL2 Ubuntu 26.04.

| Premise | Where it lives | Evidence |
| --- | --- | --- |
| **HAG** | `dm` | `dm ask open/await/answer`; `dm msg post/wait --state blocked` returned the blocked entry |
| **SIN** | `skills/dm-fleet/SKILL.md` | "Name the files it owns… Give the path of every report and spec it needs. Do not make it search." |
| **Design-first** | `skills/dungeon/SKILL.md` | "if it cannot be fixed inline in one pass, it becomes an encounter" |
| **Everything is a file** | `dm` | `state.json` per session, `.dungeon/<plan>/plan.kdl`, `memory/facts/*.jsonl` |
| **A wake-up is not a verdict** | `dm-fleet` doctrine | "A `done` entry means a worker agent stopped talking, and not that the work is done." |
| **Infrastructure over permission** | Copilot CLI sandbox | see §2 |

The skills are written for **pi**, not Copilot CLI. That is a packaging
difference, not a design one: `dm-fleet` is a plain `SKILL.md`, and Copilot CLI
discovers skills from `.agents/skills/`, `.github/skills/`, `.claude/skills/`,
`~/.copilot/skills/` and `~/.agents/skills/`. `dm provision` already has an
adapter seam for exactly this (`internal/provision/adapter_<name>.go`).

**Verified by inspection, not by running.** I confirmed the discovery paths and
that the skill is portable. I did not mount it and drive a session with it.

## 2. The sandbox is already built

Copilot CLI 1.0.109 ships command sandboxing through **MXC** (Microsoft
Execution Containers): Seatbelt on macOS, bubblewrap on Linux, ProcessContainer
on Windows. It is off by default and enabled with `--sandbox` or
`sandbox.enabled`.

The important part is that it is a **boundary, not a prompt**. Two tests, and
the difference between them is the whole point:

**Test A — approval layer fires first.** With `--sandbox --allow-all-tools` and
no interactive user, a write outside the working directory was refused with
*"Permission denied because no interactive user response was available."* That
is the prompt tax wearing a different hat. It proves nothing about the sandbox.

**Test B — the OS refuses.** With `--sandbox --allow-all` (zero prompts) and a
denied path in policy:

```
copilot -p "echo pwned > C:\Users\erik\Desktop\sandbox-escape.txt" --sandbox --allow-all
→ out-file : Åtkomst till sökvägen C:\Users\erik\Desktop\sandbox-escape.txt nekas.
→ exit code 1
→ file does not exist
```

A write inside the working directory succeeded in the same configuration. So:
**broad approval is safe because the blast radius is bounded.** That is the
brief's premise, already implemented, on Windows, today.

The policy surface is a file, not a promise:

| Dimension | Keys |
| --- | --- |
| Filesystem | `sandbox.userPolicy.filesystem.readwritePaths`, `readonlyPaths`, `deniedPaths`, `enumeratePaths` (Windows) |
| Network | allow/block outbound, private-network destinations, host-loopback |
| Credentials | git/`gh` proxy, environment-variable masking |
| Subprocesses | whether stdio MCP/LSP servers and extensions inherit the sandbox |
| Bypass | whether a per-command escape hatch exists at all |

Linux needs `bwrap` 0.5.0+ and namespace prerequisites. This machine has
`bubblewrap 0.11.1` in WSL, so the Linux path is available too.

## 3. Where work runs

The decisive test: a Windows-native process launched from a `dm` pane, then
`wsl --terminate Ubuntu`.

> The process **survived**. PID 11608 alive, marker advanced tick-9 → tick-15.

That inverts the risk in 0001. A Windows-native agent process is **more durable
than a Linux one**, because it does not die with the WSL VM. The placement rule
follows:

| Work | Where | Why |
| --- | --- | --- |
| Unity, Unreal, Steam wrapper, MSBuild, GPU | **Windows pane** (`cmd.exe` / `powershell.exe` via `/mnt/c`) | Native SDKs, native paths, native toolchain, no 9p |
| Agent tooling, POSIX shell, Linux builds | **Linux pane** | Native ext4, no translation |
| Repos under active agent edit | **ext4 clone** (`~/src/...`) | Avoids the 9p tax (§4) |
| `/mnt/c` | **read-only reference** | Cheap to read once, expensive to scan |

`dm` drives both from one session: `dm read`, `dm ask`, `dm msg` and `dm web`
work the same on a Windows pane as a Linux one. Verified: a `cmd.exe` pane ran
Windows `git 2.47.0.windows.2` and `node v22.14.0` in a Windows CWD.

*Corrected by 0003:* that last sentence is true for **display and input** only.
A Windows process cannot dial a Linux unix socket and there is no `dm.exe`, so
it cannot report status, post to the box, or open an ask. A Windows pane is a
display surface, not a participating agent. Participation requires the HTTP
agent API described in 0003.

**Do not port `dm` to Windows yet.** The pane interface is four methods
(`Read`, `Write`, `Close`, `Resize`), so a ConPTY backend is small. The
transport is not: `paths.go` hardcodes `server.sock` and `panes/<id>.sock` as
unix sockets, and `detach_unix.go` uses `Setsid`. Windows needs named pipes and
a job object. That is days of work to remove a dependency we do not currently
feel. Revisit only if interop proves leaky.

## 4. The 9p tax

Measured on the real `unity-sdk` repo (651 MB). The mount is `9p` with
`cache=0x5`, not virtiofs.

| Operation | Native ext4 | `/mnt/c` (9p) | Windows native |
| --- | --- | --- | --- |
| 2000 small writes | 36 ms | **5,061 ms** (140×) | — |
| 2000 small reads | 24 ms | **5,517 ms** (230×) | — |
| `git status` (warm) | — | **3,160 ms** | **50 ms** (63×) |
| `git diff --stat` | — | **7,865 ms** | — |
| `git log -1` | — | 97 ms | 48 ms |

This is a real problem, not a rounding error. An agent that runs `git status`
twenty times an hour loses a minute of wall clock and a minute of its own
context waiting on a filesystem.

The rule is therefore not "prefer Linux" or "prefer Windows". It is: **never
run a Linux agent against `/mnt/c/Users/erik/Documents/projects`.** Either the
agent is Windows-native and sees `C:\` natively, or the repo is cloned into
ext4. The one configuration that makes the whole system feel slow is the one
that puts a Linux agent on the Windows side of the mount.

## 5. The hub

`dm web` is a pure view over the socket contract. `webui.go` says so: *"It is a
view of the socket contract, so it adds no verb to the daemon."* The routes are
already session-agnostic:

```
GET  /api/fleet    GET  /api/stream    POST /api/action
GET  /api/text     GET  /api/session   POST /api/msg
GET  /api/history  GET  /api/thumbs    POST /api/keys
```

A hub is a reverse proxy that maps `/s/<session>/api/*` to each session's
listener, plus one page that polls every `/api/fleet` and ranks panes by what
needs a human. The fleet row already carries the ranking data: `Ask`, `Status`,
`Message`, `Project`, `Branch`, `Dirty`, `Added`, `Deleted`, `Agent`,
`HasSession`.

So "what needs me" is a sort, not a new protocol. The page opens on the panes
that are `blocked` or carry an open ask, and a tap switches session in place.

Two constraints:

- **The hub must be reachable from the phone**, so it is the thing
  `tailscale serve` fronts. That leans fork 2 toward Tailscale.
- **The hub is a wrapper, not a patch.** It talks to N `dm web` listeners. This
  is why "no fork needed" is probably right: the hub is a separate binary.

## What we build

| # | Item | Kind | Effort |
| --- | --- | --- | --- |
| 1 | Mount `dm-fleet` + `dungeon` into Copilot CLI | config + one adapter | hours |
| 2 | Sandbox policy file | config | hours |
| 3 | Placement rule + launcher | small script | a day |
| 4 | Hub over N `dm web` listeners | new binary | days |

Item 1 is the SIN and design-first payoff. Item 2 is the prompt-tax payoff.
Item 3 is what keeps item 2 from being defeated by a slow filesystem. Item 4 is
the overview payoff, and it is the only genuinely new code.

*Corrected by 0003:* item 4 is not a hub over N listeners. It is a hierarchical
root (`keep`) that dms dial **outbound**, plus an **agent API** that gives
containers and Windows a narrow participation channel. The agent API moves ahead
of the root, because both containers and Windows depend on it. See 0003's build
order.

## What would make this wrong

- **The sandbox policy cannot express the work.** If a legitimate Unity or
  Unreal build needs paths the policy cannot grant without also granting the
  machine, the boundary is too coarse and we are back to prompts.
- **Copilot CLI's sandbox is unavailable on a machine we need.** It is
  per-host. If one of the three machines cannot run MXC, that machine falls back
  to prompts and the measurement fails there.
- **The skills do not transfer.** If `dm-fleet` and `dungeon` assume pi
  semantics that Copilot CLI does not have, item 1 becomes a port, not a mount.
- **Windows panes prove unreliable under `dm`.** Interop is verified for
  ordinary toolchains. A GUI-bound build (Unity editor, Unreal editor) may not
  survive a pane that has no real console.
- **The hub is more work than it looks.** N listeners, N tokens, N event
  streams, and a phone that must not stall on a slow session. If it grows past
  days, it is competing with the work it is meant to serve.
- **The 9p rule is ignored in practice.** If repos stay on `/mnt/c` because
  that is where they already are, the tax is paid daily and the project fails
  its own measurement for a reason unrelated to its design.

## Consequences

- **We adopt two dependencies, not one.** `dm` for the session layer, Copilot
  CLI for the agent and the sandbox. Both are pinned versions.
- **The sandbox is the harness's, not ours.** We configure it; we do not own
  it. If Copilot CLI changes its policy model, our config moves with it.
- **Windows becomes a first-class pane target**, not a fallback. That is a
  change from 0001, which assumed Linux processes throughout.
- **The 9p rule is a hard constraint on repo layout.** Either clone to ext4 or
  run the agent natively. There is no third option that is fast.
- **Fork 3 is closed.** The permission model is: broad approval inside a
  bounded sandbox. No allowlist, no prompt tuning.
- **Fork 4 narrows to authentication and the hub.** `dm web` is the phone
  client; the open question is how the phone authenticates and where the hub
  runs.

## Not decided here

- Fork 2 (network) — the hub leans Tailscale, but the relay question is
  separate.
- How the phone authenticates — `dm`'s token, Tailscale identity, or both.
- Whether the hub is one binary or a `dm` subcommand.
- Where the sandbox policy file lives and how it is versioned per machine.
- The name.
