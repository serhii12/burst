# Contributing

Thanks for looking. One person maintains `burst`, so here is what helps most:

| You                            | Do this                                                                                       |
| ------------------------------ | --------------------------------------------------------------------------------------------- |
| Found a bug                    | [Open an issue](https://github.com/serhii12/burst/issues/new/choose) with the steps to see it |
| Have an idea or a question     | The same. Say what you want to do, not only what to add                                       |
| Found a security problem       | Do not open an issue. Follow [SECURITY.md](SECURITY.md)                                       |
| Want to change it for yourself | Fork it. The [Apache-2.0](LICENSE) license allows it                                          |
| Want to send a pull request    | Open an issue first so we agree on the design before you write code                           |

Be kind. The [code of conduct](CODE_OF_CONDUCT.md) holds in every issue and pull request.

The rest of this page is for contributors, forks, and the coding agents that work for them.

## Set up

You need **Go 1.27** or newer and **git** on macOS or Linux. There are **zero third-party Go dependencies**, so no package download or Docker daemon is needed to build or test.

```bash
go test -race -count=1 ./...
```

## Run the checks

| When                                     | Run                                                                                                     |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| After each change                        | `go test -race -count=1 ./...`                                                                          |
| Before you say that it is done           | `gofmt -l .`, `go vet ./...`, `go vet -tags live ./...`, `go test -race -count=1 ./...`                 |
| You changed an experimental Adapter      | `go vet -tags experimental_adapters ./...`, `go test -race -count=1 -tags experimental_adapters ./internal/app ./cmd/...` |
| Cross-OS check                           | `GOOS=linux GOARCH=amd64 go vet ./...` and `GOOS=linux GOARCH=arm64 go vet ./...`                       |
| Dependency check                         | `test "$(go list -m all \| wc -l)" -eq 1`                                                               |
| You changed `internal/patch`             | `go test -fuzz=FuzzInspect -fuzztime=30s ./internal/patch`                                              |
| You changed `internal/provider/boxd`     | `go test -run xxx -fuzz=FuzzParse -fuzztime=30s ./internal/provider/boxd`, and the same with `FuzzReply` |
| You changed a provider Adapter (paid)    | `go test -tags live -v ./internal/provider/providertest` (against a disposable test account only)       |

## Rules

[AGENTS.md](AGENTS.md) holds the architecture, style, and state-machine rules for both people and coding agents. Read it before you write code. Most rules are checked mechanically by `internal/archtest`. When a check fails, fix the code and not the check.

These surprise people the most:

- **Zero third-party Go dependencies.** Everything uses the Go standard library.
- **No package-level `var`s or `init()` functions.** Pass dependencies explicitly.
- **No `any` or empty-interface aliases** in domain or Adapter code.
- **The `provider.Provider` Seam carries no env, secret, resume, fork, or pause methods.** Keep sandboxes disposable and secret-free.
- **Explicit state machines.** Stateful lifecycles live in one readable file with clear state and event names.

## A good pull request

- **It does one thing.** Two fixes are two pull requests.
- **The title says what changes** for someone who runs `burst`.
- **The text says why**, and links the issue.
- **It has a test** that fails without the change. For a security or deletion-safety control, the test must fail when the control is removed.
- **It says what you did not check.** That is more useful than a wall of green marks.
- **It has no real secrets, real keys, or real account data**, in the code, tests, or logs.

CI has one required check, `checks-passed`. It is green only when every platform test, architecture check, and secret scan passes. Your branch must also be up to date with `main`.

By sending a change, you agree that it has the license of this repo, [Apache-2.0](LICENSE).
