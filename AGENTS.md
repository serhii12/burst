# burst

`burst` is a zero-dependency Go CLI for running isolated build, test, and coding jobs across disposable cloud sandboxes (Heaven, Boat, InstaBox, and Agent37 VMs). One static binary packs your working tree, runs your command, quarantines the returned patch, and guarantees every sandbox is deleted.

## What makes burst special

These are the properties we never compromise on.

### 1. Zero dependencies, one static binary

No daemon, no open port except the foreground loopback one of `burst ui` (`127.0.0.1` or `::1`, read only), no vendor CLI, and zero third-party Go modules (`go list -m all` has one module). Anyone on macOS or Linux can run `go install` or drop in a single static binary.

### 2. Performance without compromise

Cold startup stays in milliseconds (~4 ms), source export + secret scanning streams in one pass, and wave/account state stays flat in memory across thousands of jobs. Protect the core paths: startup, `source.Export`, `patch.Inspect`, `lease` account state, `engine.Wave`, and `engine.Reap`. If a change adds disk or network work to the normal path, benchmark before and after and include both numbers.

### 3. Secret-free and deletion-safe by construction

Secrets never enter sandboxes, returned patches stay quarantined in a throwaway Git index, and every sandbox deletion is backed by HMAC-signed ownership labels (proven from the signed list row or `Inspect`) and durable deletion tracking (local leases plus write-ahead receipts). Exit code `3` always means a machine may still exist.

### 4. Multi-host and cross-platform

Laptops (`darwin/arm64`, `darwin/amd64`) and servers (`linux/amd64`, `linux/arm64`) share one pool ID and reap key so any host can safely clean up sandboxes left behind by another.

## Philosophy

Understand the real constraint, then fight for the smallest **Deep Module** that makes the right behavior unsurprising. Do not preserve complexity just because it already exists, and do not introduce machinery because it looks impressive. Complexity belongs at the **Adapter** boundary (`internal/provider/<cloud>`); orchestration (`internal/engine`) stays pure, explicit, and deterministic.

Think of the workflow defaults below as strong defaults — the maintainer's explicit request overrides them (except never weaken security/deletion safety or touch live paid accounts without asking).

## Before you propose or ship

- **Fix the cause before adding config or flags.** Try a better default, a tighter invariant, or an explicit state machine first. Do not add new settings, CLI flags, or noisy warnings unless asked.
- **Don't bury the cost.** Right after the problem and fix, state plainly what gets slower, changes by default, breaks compatibility, or went untested (such as live paid clouds or real Linux runs). If there is nothing, add nothing.
- **Finish the job.** Say "fixed" only after you saw a test fail before the fix and pass afterward. If a change touches on-disk JSON (`lease`, `account`, `deletions`, `config`), test loading an existing file from disk.
- **Protect live state and paid accounts.** Never touch `~/.config/burst` or `~/.local/state/burst` during development or tests — always use `t.TempDir()` or `XDG_*` overrides. Never run `-tags live` against paid clouds unless explicitly asked.

## Hit every surface

The most common defect here is fixing only the one provider, mode, or OS you tested.

- **Provider changes:** when touching the `Provider` Seam, pagination, JSON decoding, fault mapping, or owner labels, check **all four default Adapters** (`boat`, `heaven`, `instabox`, `agent37`), the experimental Adapters (`boxd`, `e2b`, `daytona`), `fake`, `providertest.Conformance`, and `docs/providers.md`.
- **Reaper & deletion changes:** verify both **Mode A** (local leases + `burst reap`) and **Mode B** (`burst reap --stateless` with write-ahead receipts), plus `burst collect` and `burst doctor`.
- **Experimental Adapters:** experimental Adapters (`boxd`, `e2b`, `daytona`) stay out of an ordinary build. Their packages carry **no** build tag, so every `go test ./...` covers them. Only `internal/app/experimental_{on,off}.go` and their tests carry `experimental_adapters`, and `experimental_on.go` is the only file that imports them.
- **CLI & contract changes:** check human output, `--json` NDJSON records, exit codes (`0/1/2/3/4/130`), and `README.md`. Every record lives in `internal/app/wire.go` and in `schemas/v1.json`. `BURST_UPDATE=1 go test ./internal/app` rewrites what is made from them.
- **SDK changes:** `sdk/typescript` and `sdk/python` keep one set of limits, rules, and argument checks, so change both. Neither may get a runtime dependency, an install script, or a `SIGKILL`: only a living `burst` deletes its sandboxes.
- **Release changes:** tags, asset names, limits, and `SHA256SUMS` are one contract. Keep `.github/release/package.sh`, `.github/release/formula.sh`, `.github/workflows/release.yml`, `install.sh`, and `internal/release/` aligned.
- **Cross-OS changes:** check both macOS (`darwin`) and Linux (`linux/amd64`, `linux/arm64`) — especially `flock`, atomic renames, permissions, and POSIX guest scripts.

## Design Language (Deep Modules)

Use these exact terms in code, docs, and reviews. Avoid substituting "component", "service", "boundary", "signature", or internal "API":

- **Module**: anything with an Interface and an Implementation.
- **Interface**: everything a caller must know (types, invariants, ordering, error modes, config, performance).
- **Implementation**: the body of code inside a Module.
- **Depth**: leverage at the Interface — lots of behavior behind a small Interface.
- **Seam**: a place where behavior can be altered without editing in that place.
- **Adapter**: a concrete Implementation filling a Seam (for example, Boat, Heaven, InstaBox, Agent37, Fake).
- **Leverage**: capability a caller gains per unit of Interface learned.
- **Locality**: change, bugs, and verification concentrated in one place.

## Taste and Hard Invariants

Most rules below are mechanically enforced by `internal/archtest` on every `go test` run. When a check fails, fix the code — never disable or weaken the check.

- **Package DAG** (`internal/archtest`): obey the exact package import allowlist in `internal/archtest/arch_test.go`. Zero third-party modules (`go list -m all` == 1). No `net/http/pprof`, `reflect`, or `C` (cgo).
- **One cloud Seam**: `internal/provider.Provider` has 9 methods (`Traits`, `Preflight`, `Create`, `Inspect`, `List`, `Exec`, `Put`, `Get`, `Delete`). Never add env, secret, resume, pause, or fork methods. Adapters return concrete `*Adapter` structs.
- **Zero ambient globals** (`internal/archtest`): no package-level `var`s (use `const` errors or explicit structs), no `init()`, no `http.DefaultClient` / `http.DefaultTransport` (use `httpx.NewTransport()` with `Proxy: nil`), no `os.Getenv` outside `internal/app`, no `context.Background()` outside `cmd/burst` and tests, and no `context.Context` stored in structs.
- **Context propagation** (`internal/archtest`): blocking network, lock, process, and I/O functions take `ctx context.Context` first.
- **Strict typing** (`internal/archtest`): no `any`, `interface{}`, `map[string]any`, or empty-interface aliases (like `json.Token`) in domain or Adapter code, except tightly scoped printf-style formatters.
- **Explicit state machines**: every stateful lifecycle (HTTP retries, patch grammar validation, lease lifecycle, admission gate, deletion settlement, reaper reconciliation, run/recovery execution) lives in **one readable file** as an explicit reducer or transition table with clear state and event names. Impossible states must be unrepresentable or rejected at the transition boundary.
- **Clean Go & comment discipline** (`internal/archtest`):
  - No symbol name repeats its type. The check reads the type: a variable, parameter, or field may not end in `Map`/`Dict` (a map), `Slice`, `Array`, `List` (a slice or array), `Set` (a map to `bool` or `struct{}`), `Ptr` (a pointer), or `Obj` (a struct or a pointer to one). A type may not be called `IName` or `*Interface` (an interface), `*Struct` (a struct), or `*Impl` (anything). No symbol has "shape" in its name.
  - No loop clones what it builds (`acc = append(slices.Clone(acc), x)`): append in place.
  - No known type gets lost: no concrete value in an `any` variable, no assertion on a value whose type was known, and no function that asks its own `any` parameter for a type. `v, ok` and `// SAFETY:` don't excuse these.
  - Comments are extremely rare. No package, type, function, or method needs one. Write one only for a *why* that the code can't show: an OS or vendor quirk, a security invariant, or a subtle concurrency or lock rationale. Compiler directives (`//go:*`) and `// SAFETY:` stay.
  - Never write `// Package ...`, `// Command ...`, `// X implements Y`, or a comment that says what the code does. Max 2 lines per block, with zero narration comments, decorative banners, file-header banners, or review-tag comments (`// P0:`, `// P1:`).
  - Any `unsafe` or unchecked type assertion needs an inline `// SAFETY: <reason>` comment.
  - Prefer straight-line early returns, value semantics for pure logic, `errors.AsType` / `errors.Is`, and `omitzero` JSON tags.

## Security & Deletion Invariants (Never Weaken)

1. **Secrets stay local:** `internal/source` filters and scans before tar upload; `fsx.Secret` redacts in `String`, `GoString`, `MarshalJSON`, and `slog.LogValuer`.
2. **Prove ownership before deletion:** never delete or mark `close:gone` from a filtered-list absence alone. Prove `burst.pool`, `burst.lease`, `burst.exp`, and HMAC `burst.sig` from a verified list row (Pass A) or `Inspect` with exact matching `ID` (Pass B / unlisted / `collect`), and record durable deletion intent (local lease / write-ahead receipt in `<state>/deletions`) before dispatching `DELETE`.
3. **Pagination fails closed:** reject missing pagination fields and duplicate JSON keys (including case variants) before trusting list completeness.
4. **Patches stay quarantined:** stage-1 grammar validation + throwaway Git index (`git apply --cached` + `git diff-tree -r -z`); `burst apply` is always manual.

## Verifying

- Prove every fix with a realistic regression test that fails before the fix and passes afterward. Extend existing test suites at one layer rather than creating standalone one-off test files.
- Drain async work without real sleeps or polling — use `testing/synctest` for virtual-time concurrency and retry tests.
- Run the full gate before claiming done:

```bash
test -z "$(gofmt -l .)"
test "$(go list -m all | wc -l)" -eq 1
go vet ./...
GOOS=linux GOARCH=amd64 go vet ./...
GOOS=linux GOARCH=arm64 go vet ./...
go vet -tags live ./...
go vet -tags experimental_adapters ./...
GOOS=linux GOARCH=amd64 go vet -tags experimental_adapters ./...
GOOS=linux GOARCH=arm64 go vet -tags experimental_adapters ./...
go vet -tags live,experimental_adapters ./...
go test -race -count=1 ./...
go test -race -count=1 -tags experimental_adapters ./internal/app ./cmd/...
! go list -deps ./cmd/burst | grep -Eq 'internal/provider/(boxd|e2b|daytona)$'
go list -deps -tags experimental_adapters ./cmd/burst | grep -q 'internal/provider/boxd$'
go list -deps -tags experimental_adapters ./cmd/burst | grep -q 'internal/provider/e2b$'
go list -deps -tags experimental_adapters ./cmd/burst | grep -q 'internal/provider/daytona$'
for tags in "" experimental_adapters; do
  for t in darwin/arm64 darwin/amd64 linux/amd64 linux/arm64; do
    CGO_ENABLED=0 GOOS=${t%/*} GOARCH=${t#*/} go build -tags="$tags" -o /dev/null ./cmd/burst
  done
done
```

- Run the four builds again with `-tags experimental_adapters`.
- When changing `internal/provider/e2b/connect.go`, also run `go test -run '^$' -fuzz=FuzzReadExecStream -fuzztime=30s ./internal/provider/e2b`.
- When changing `internal/provider/daytona/wire.go`, also run `go test -run '^$' -fuzz=FuzzReadSandbox -fuzztime=30s ./internal/provider/daytona`. No 404 and no 410 may ever become `FaultGone` there, because an unknown route of Daytona gives the same answer as a deleted sandbox.
- When changing `sdk/`, `schemas/`, or a `--json` record, also run `npm ci --ignore-scripts && npm run check && npm test` in `sdk/typescript`, `python3 -m unittest discover -s tests` and `mypy` in `sdk/python`, and `python3 schemas/check.py`. `sdk/python/requirements-dev.txt` has the Python tools.
- When changing `install.sh`, `.github/release/`, or `internal/release`, also run `make shellcheck` and `make release-dry-run`. Neither publishes anything.
- When changing `internal/patch`, also run `go test -fuzz=FuzzInspect -fuzztime=30s ./internal/patch`.
- When changing `wire.go` or `frame.go` of `internal/provider/boxd`, also run `FuzzParse` and `FuzzReply` there for 30s each. `testdata/api.proto` is the pinned vendor document. Its codec in `proto_test.go` may never share code with `wire.go`.

## Pull requests & commits

- One problem, one PR (and one state machine per commit when refactoring state machines).
- Use the [PR template](.github/pull_request_template.md) and state clearly what was **not** tested.
- End commit messages with all `Co-authored-by` lines together in the final paragraph (no blank line between them, nothing after).
- Keep plans, research, and scratch files outside the repository worktree.

## Documentation

Correct outdated guidance in place; most changes need no new doc files. Keep `README.md` focused on users getting work done, `docs/providers.md` on cloud-specific contracts and quirks, and `AGENTS.md` on durable constraints and verification gates.
