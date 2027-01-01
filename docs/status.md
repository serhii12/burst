# What works today

These tables show what `burst` can do, what it cannot do and how each part was tested. A live test uses a real account and costs money. A simulator is a local copy of a provider API.

Release `v0.2.0` is live on [GitHub Releases](https://github.com/serhii12/burst/releases/tag/v0.2.0) with signed macOS and Linux binaries. The TypeScript and Python SDK packages are not on npm or PyPI yet.

## Verified live on real clouds

Each provider below passed its contract test, a complete job run, and a timed session run (`burst up`, `burst ls`, `burst down`). E2B ran with a custom template, and the others with their stock image.

| Provider | Verified | Contract test | Complete job and session |
|---|---|---|---|
| [Boat](providers/boat.md) | 2027-01-01 | `TestLiveConformance/boat` | `burst run`, `burst apply`, `burst up`, `burst down`, then `burst reap` |
| [boxd](providers/boxd.md), built with `-tags experimental_adapters` | 2027-01-01 | `TestLiveConformance/boxd` | `burst run`, `burst apply`, `burst up`, `burst down`, then `burst reap` |
| [E2B](providers/e2b.md), built with `-tags experimental_adapters` | 2027-01-01 | `TestLiveConformance` with the network open, with `deny_egress`, and with `egress` and `dns` | `burst run`, `burst apply`, `burst up`, `burst down`, `burst wave`, `burst collect`, then `burst reap`. `burst reap --stateless` deleted an expired session from a host with an empty state directory |
| [Heaven](providers/heaven.md) | 2027-01-01 | `TestLiveConformance/heaven` | `burst run`, `burst apply`, `burst up`, `burst down`, then `burst reap` |

The contract test is in [internal/app/live_test.go](../internal/app/live_test.go). To run it on your account, see [Live checks](../README.md#live-checks-make-live).

## Works and tested with simulators and CI

No row in this table proves that a real account works.

| What works | Test |
|---|---|
| Create, run, copy files, list and delete on [InstaBox](providers/instabox.md) | [instabox_test.go](../internal/provider/instabox/instabox_test.go) |
| The same on [Agent37](providers/agent37.md) | [agent37_test.go](../internal/provider/agent37/agent37_test.go) |
| The same on [Daytona v2](providers/daytona.md), built with `-tags experimental_adapters`. The guide lists what is [unproven](providers/daytona.md#what-is-unproven) | [toolbox_test.go](../internal/provider/daytona/toolbox_test.go), [sandbox_test.go](../internal/provider/daytona/sandbox_test.go), [experimental_on_test.go](../internal/app/experimental_on_test.go) |
| Stop a run before the upload when the source contains a secret | [source_test.go](../internal/source/source_test.go) |
| Check each returned patch in a temporary Git index, and refuse a hostile one | [patch_test.go](../internal/patch/patch_test.go) |
| Fork a golden template on [Boat](providers/boat.md#fork-a-golden-template) with `fork_of`, and never delete the template | [fork_test.go](../internal/provider/boat/fork_test.go), [app_test.go](../internal/app/app_test.go) |
| Delete expired sandboxes, and leave a sandbox without a valid signature alone | [reap_test.go](../internal/engine/reap_test.go) |
| Follow a wave with `burst watch` or `burst ui`, and change nothing. No test used a real browser | [view_test.go](../internal/app/view_test.go), [serve_test.go](../internal/view/serve_test.go) |
| Open a session with `burst up`, keep it through each sweep, and delete it with `burst down` or at its expiry. Boat, `boxd`, E2B and Heaven also passed live session runs; the other providers used simulators | [session_test.go](../internal/app/session_test.go), [session_test.go](../internal/engine/session_test.go) |
| Run a hook once as a user without root, hide its output, and keep the processes that it starts | [hook_test.go](../internal/guest/hook_test.go) |
| Keep a session when an older `burst` shares the state directory | [session_test.go](../internal/lease/session_test.go) |
| Finish and delete every sandbox of a wave while nobody reads the output | [wire_test.go](../internal/app/wire_test.go) |
| Finish a job after a crash without starting it a second time | [reap_test.go](../internal/engine/reap_test.go) |
| Call `burst` from TypeScript on Node 22 or newer | [blackbox.test.ts](../sdk/typescript/test/blackbox.test.ts) |
| Call `burst` from Python 3.11 or newer, with threads or asyncio | [test_blackbox.py](../sdk/python/tests/test_blackbox.py) |
| Install with `install.sh`, and refuse a file with a wrong checksum | [install_test.go](../internal/app/install_test.go) |
| Run `burst demo` without an account, a key or a network | [app_test.go](../internal/app/app_test.go) |
| Replace the binary with `burst upgrade`, and keep the old one after an error | [release_test.go](../internal/release/release_test.go) |

Seven state machines control the work. Each one is in one file, and CI tests all of them.

- HTTP retries: [retry.go](../internal/httpx/retry.go)
- Patch grammar: [validate.go](../internal/patch/validate.go)
- Lease phases: [machine.go](../internal/lease/machine.go)
- Admission: [admission.go](../internal/engine/admission.go)
- Deletion: [deletion.go](../internal/engine/deletion.go)
- Reaper decisions: [reconcile.go](../internal/engine/reconcile.go)
- Run and recovery: [lifecycle.go](../internal/engine/lifecycle.go)

## Not possible by design

| What `burst` does not do | What to do |
|---|---|
| Run as a daemon | Schedule `burst reap` with cron, launchd or systemd. `burst print cron` shows a file |
| Open a port on your machine | Nothing. `burst` never opens a port except loopback `127.0.0.1` (or `::1`) when you run `burst ui`. That page only reads, needs the token of its link, and ends with the command |
| Open a shell in a sandbox | Use the console or the SSH command of the provider, or a hook of `burst up` |
| Extend a session | Open a new one. `burst up --ttl 24h` is the longest |
| Keep a session on a provider without a hard stop | Use another provider. `burst doctor` shows the backstop of each profile |
| Join a sandbox to your tailnet | Run jobs that need a private network on your own machine |
| Send your logins or provider keys to a sandbox | Use `--env-file` with values made for that one job |
| Apply, commit or push a patch after a job | Read the review with `burst apply LEASE --check`, then run `burst apply LEASE`. Commit and push it yourself |
| Enforce a spending cap | Set a hard cap at the provider. `max_live` and `--parallel` limit only how many sandboxes run at once |
