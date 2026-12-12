# Go style

This page is the naming and structure rule for this repo. Read it before you
add a file, and cite it when you review one.

It is **Go-idiomatic**, not a house dialect. Where Go's own guidance and this
page disagree, Go wins and this page is wrong — say so and fix it.

## The rule

**A name must be readable by someone who is not steeped in this codebase.**

That is the whole rule. Everything below is how it applies.

### Short names are fine when the type is visible

Go's convention is short receivers and short locals, and this repo follows it.
`ctx` for `context.Context`, `err` for an error, `i` for a loop index, `ok` for
a comma-ok result — these are standard abbreviations and need no expansion.

A one- or two-letter name is fine when **all three** hold:

1. The scope is short — roughly a screen or less.
2. The type is visible at the declaration, so the reader does not have to
   remember it.
3. The name is not competing with another short name in the same scope.

```go
// Fine: short scope, type visible, one short name.
for _, unit := range units {
    if unit.Status == acp.StatusBlocked {
        blocked = append(blocked, unit)
    }
}
```

### Short names are not fine when the type is opaque

The failure this rule exists to prevent is a short name whose type is itself
short and generic. `c` for `*conn`, `n` for `*nodeState`, `l` for `*client` —
the reader has to hold the type in their head to decode the name, and a
reviewer who is not steeped in the package cannot.

```go
// Not fine: what is c? The reader must remember.
func (c *conn) write(ctx context.Context, f acp.Frame) error

// Fine: the receiver says what it is.
func (connection *conn) write(ctx context.Context, frame acp.Frame) error
```

The test is not length. It is **whether the name carries information the type
does not**. `ctx` carries it. `c` does not.

### Receivers

A receiver name should reflect the type's identity. Short is allowed and
preferred when the type name is itself descriptive:

| Type | Receiver | Why |
| --- | --- | --- |
| `Hub` | `h` | the type is one word and unambiguous |
| `conn` | `connection` | `conn` is too close to `c` to be self-describing |
| `nodeState` | `node` | reads as the thing, not an abbreviation of it |
| `client` | `client` | `l` is unreadable |
| `replayLog` | `log` | the type says log |

Do not use `this`, `self` or `me`.

### Locals

Prefer the noun the domain already uses. `unit`, `ask`, `message`, `node`,
`frame`, `command` — these are the protocol's own words, and using them keeps
the code and the spec in one vocabulary.

Avoid:

- Single letters for anything but loop indices and coordinates.
- Abbreviations that are not standard Go (`cfg` is standard, `cnf` is not).
- Names that restate the type (`unitUnit`, `frameFrame`).

### Parameters

A parameter name is documentation at the call site in every editor that shows
it. Name it for what it means, not for its type:

```go
// Not fine: the caller sees "string, string".
func (h *Hub) SendCommand(ctx context.Context, nodeID string, cmd acp.Command)

// Fine: the caller sees "nodeID, cmd".
```

## What the linter can and cannot do

`golangci-lint` enforces the mechanical half:

| Linter | Catches |
| --- | --- |
| `revive` (`var-naming`) | initialisms (`Id` → `ID`), underscores, package naming |
| `revive` (`receiver-naming`) | inconsistent receiver names for one type |
| `gocritic` | some shadowing and naming smells |
| `unused` | dead helpers |
| `errcheck` | ignored errors |

**No linter enforces "descriptive."** `revive` checks casing and consistency,
not whether `c` means `conn`. The judgement is yours, and this page is the
standard you cite when you make it.

That is why this page exists alongside the config rather than instead of it.

## Tests

### Name the file for what it protects

A test file is named for the subsystem or behaviour it covers, never for the
occasion it was written.

```
connect_test.go    handshake, auth, ping and staleness, reconnect, ownership
ingest_test.go     snapshot and event ingestion, sequence rules, validation
command_test.go    dispatch, capability, correlation, pending lifecycle
replay_test.go     cursor, replay floor, window, eviction
hub_test.go        state accessors, tokens
```

Not `review_test.go`, `review2_test.go`, `fix_test.go`, `round3_test.go`. A
future reader looking for the reconnect tests should find them by name.

### Keep tests that protect a property

A test earns its place when it would fail if the product regressed. That is a
higher bar than "it failed once."

| Test | Keep? | Why |
| --- | --- | --- |
| a retry at an old sequence changes nothing | **yes** | a permanent protocol property |
| a snapshot older than the cursor is rejected | **yes** | any future snapshot change could reintroduce it |
| a command cannot overtake the handshake | **yes** | a permanent ordering invariant |
| eviction does not copy the window | **borderline** | guards an implementation choice, not a behaviour |
| this specific bug from review round 2 | **no** | if it is not a property, it is a regression test for a bug that is gone |

A borderline test is allowed when the cost it guards is real and the assertion
is cheap. Say which it is in the test's comment, so the next reader knows
whether they may delete it.

### Name the test for the property

`TestIngestionIsIdempotent` says what must always be true.
`TestReviewRound2Finding4` says when someone was annoyed.

## Applying this to a fork

This repo is ours, so this page applies to all of it.

`dm` is a fork of someone else's code. **Follow the host repo's standard
there**, not this one. A repo-wide rename in a fork makes every future upstream
merge a conflict, and the cost lands on whoever merges next. New code in `dm`
matches its neighbours.
