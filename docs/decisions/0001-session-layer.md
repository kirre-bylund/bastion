# 0001 — Session layer: WSL2 + `dm`, not ConPTY

- **Status:** proposed
- **Date:** 2026-12-11
- **Fork:** 1 of 4 (session layer)
- **Decides:** where agent processes run, what keeps them alive, and what a client attaches to.
- **Corrected by:** [0002](0002-adoption-scope.md). The session-layer decision
  below stands. Two claims in it do not: fork 3 is not the critical path (the
  sandbox already ships in Copilot CLI), and "everything runs in Linux" is too
  strong (Windows-native panes are first-class and more durable than Linux
  ones). Read 0002 for the corrected scope.

## Recommendation

**Run the session layer as `dm` inside WSL2 Ubuntu, with WSL2 configured for
mirrored networking and hibernate-on-lid-close. Do not build a ConPTY pane
layer. Do not adopt `tmux`.**

`dm` is the session layer. What we build is the layer `dm` does not have: the
sandbox and the policy that removes the prompt tax (fork 3), plus the glue that
makes a session addressable from three machines and a phone.

*Corrected by 0002:* the sandbox is not ours to build — Copilot CLI ships it.
What we build is the policy file, the skill mounts, and the hub.

## Why the fork as posed is the wrong fork

The fork offered two options and priced them as:

- WSL2 — "durability for free", cost is awkward Windows toolchains.
- ConPTY — native, cost is rebuilding `dm`'s pane layer.

Both prices are wrong, and I measured it rather than assuming:

1. **WSL2 does not give durability for free.** Terminating the WSL VM killed
   every pane process and wiped `/tmp`. On restart `dm` reported the session
   `dead` and the pane `restart: true` — layout restored, **screen and
   scrollback gone**. WSL2 is a VM with its own lifetime; it is not a durable
   host. Durability comes from `dm`'s pane daemons, and those die with the VM.
2. **The Windows-toolchain cost is much smaller than stated.** A `dm` pane
   launched `/mnt/c/Windows/System32/cmd.exe` and ran Windows-native
   `git 2.47.0.windows.2` and `node v22.14.0` in a Windows CWD, driven from the
   same session as the Linux panes. Windows toolchains are reachable from
   inside the session, not exiled from it.
3. **The ConPTY cost is larger than stated, and it is the wrong work.** `dm`'s
   `internal/ptyspawn` ships `start_unix.go` and `start_js.go` only — no
   Windows backend, no Windows release asset. Porting it means owning a PTY
   layer, a pane daemon model, a wire protocol, a TUI, a web client, an ask
   store, a message box and a plan runner. That is the largest schedule risk in
   the project for the least differentiation, and it is work someone else has
   already done and is still doing.

So the real fork is not "WSL2 vs ConPTY". It is **"adopt a solved pane layer
and spend our time on the sandbox" vs "rebuild the pane layer and have no time
for the sandbox"**. Problem 1 is the sandbox. The pane layer is not the problem.

## What `dm` already is

Measured on this machine, `dm 0.13.0+e4af6d7 (linux/amd64)`, installed from the
signed release:

| Requirement | `dm` surface | Verified |
| --- | --- | --- |
| Pane outlives the client | `d`/`q` detach, `dm attach -s` | yes |
| Pane outlives the server | pane daemons with own sockets, `setsid` | yes — `kill -9` on the server, marker kept ticking, screen intact on adoption |
| Layout survives reboot | `state.json` | yes — restored, screen lost (see below) |
| Human-at-the-Gate gate | `dm ask open/await/answer`, `dm msg post/wait --state blocked` | yes — `msg wait` returned the blocked entry |
| Phone client | `dm web` — token auth, ask forms, compose, plan tab, push | yes — page served, 401 without token, 200 with |
| Cross-machine reach | `dm web --addr`, tailnet-aware | yes — listener answers on LAN and Tailscale IPs from inside WSL |
| Agent status, not output-guessing | OSC 7501 status, `dm status` | yes |
| Plan/unit/accept model | `dm plan init/check/status/up/next/land` | present |
| Harness abstraction | `dm provision`, `internal/provision/adapter_*` | present |
| Everything is a file | `~/.local/state/dm/sessions/<name>/state.json` | yes |

That is forks 1, 2 (partly) and 4 (largely) already answered by a single static
binary. Adopting it is the highest-leverage decision available.

## What `dm` is not

- **No sandbox.** There is no `bwrap`, `seccomp`, `landlock`, `firejail` or
  policy file in the tree. `dm` bounds *lifetime*, not *blast radius*. Fork 3 is
  untouched by this decision and remains the real work.
- **No Windows backend.** `ptyspawn` is Unix-only. This decision accepts that.
- **Not ours.** It is a colleague's repo. We need a fork or a pinned-version
  strategy before we depend on it (see Consequences).

## The residual risk, and why it is acceptable

The one thing WSL2 genuinely costs is **VM lifetime**. A closed lid, a network
change or an idle timeout can end the VM and take the panes with it. That is
exactly problem 3, so it cannot be waved away.

Three mitigations, in order of preference:

1. **Hibernate on lid close.** Verified available on this machine (`powercfg /a`
   lists Hibernate). Hibernate preserves the VM's memory, so the panes survive a
   closed lid. This is a one-setting fix and it directly satisfies slice step 2.
2. **Keepalive.** A trivial process that touches the VM on a timer prevents the
   idle shutdown. Cheap, and it makes "closed lid, still working" true even
   without hibernate.
3. **Move the host, not the client.** `dm` is one static binary and the client
   speaks a socket protocol. If WSL2 proves unreliable, the same session moves to
   an always-on Linux box and every client keeps working. There is already a
   candidate: the TrueNAS host, 82 days uptime, 16 GB. This is the escape hatch
   that makes the decision reversible, and it is why adopting `dm` is *less*
   risky than building ConPTY — a ConPTY pane layer would be welded to Windows.

## What would make this wrong

Re-check these as we go. Any one means revisit the decision:

- **Hibernate plus keepalive still loses panes on a closed lid.** Then the
  session host moves to the always-on box, or we fall back to ConPTY. Measure
  this in slice step 2 before building anything on top.
- **A required tool cannot run under WSL.** A Windows-only agent harness, a
  Windows-only console semantic, or a GPU path that interop cannot serve. The
  `/mnt/c` interop covers ordinary toolchains; it does not cover everything.
- **Path translation becomes a daily tax.** `/mnt/c/...` vs `C:\...` in every
  config, every agent brief and every error message is a real cost. If it costs
  more than the prompts it saves, the decision is wrong.
- **`dm` upstream diverges or stalls.** We depend on a colleague's repo. If it
  stops tracking our needs, we own a fork we did not plan to own.
- **The maintenance cost of the session layer exceeds the time it saves.** This
  is a standing kill criterion from the brief.

## Consequences

- **Everything runs in Linux.** Agents, shells and tooling are Linux processes.
  Windows tools are reached through `/mnt/c` interop, which is verified but is a
  translation layer, not a native path.

  *Corrected by 0002:* Windows-native processes are first-class pane targets and
  are **more durable** than Linux ones — a Windows process launched from a `dm`
  pane survived `wsl --terminate`, while every Linux pane died. The placement
  rule is per-workload, not "Linux everywhere".
- **WSL2 config becomes part of the product.** `networkingMode=mirrored` is
  required for the listener to be reachable on the host's LAN and Tailscale
  interfaces; without it WSL sits behind a NAT and no other machine can reach a
  session. This is a documented, versioned file, not a manual step.
- **The Windows firewall is a real gate.** With mirrored networking the listener
  answers on the LAN and Tailscale IPs *from inside WSL*, but host→WSL traffic
  was blocked by the Windows firewall. `tailscale serve` in front of the
  loopback listener sidesteps it and gives a TLS name, which the phone push path
  requires anyway. Prefer that over opening a port.
- **We take a dependency on `dm`.** Pin a version, vendor the binary, and keep a
  fork point. Do not track `main`.
- **Fork 3 is now the critical path.** With the pane layer adopted, the sandbox
  and policy are the only things between us and the prompt tax. That is the
  correct place for the effort.

  *Corrected by 0002:* the sandbox already ships in Copilot CLI via MXC, and it
  is a boundary rather than a prompt. Fork 3 is closed by configuration, not by
  building. The critical path is mounting the skills and writing the policy.
- **Fork 4 is mostly answered.** `dm web` is the phone client: token auth, ask
  forms, compose, push. The open question narrows to *how the phone
  authenticates* — `dm`'s token, or Tailscale identity in front of it.
- **The name question is now about the wrapper.** `dm` is the session layer. The
  thing we name is the sandbox-and-policy layer on top of it.

## Not decided here

- Fork 2 (network) — `dm web` is tailnet-aware, which leans Tailscale, but the
  relay question is separate.
- Fork 3 (permission model) — untouched. `dm` has no sandbox.
- Fork 4 (mobile scope) — narrowed to authentication, not surface.
- Where session metadata lives — `dm` already answers this with
  `state.json` per session. Confirm it is sufficient before adding a registry.
