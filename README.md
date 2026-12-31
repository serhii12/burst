# burst

Run a job in a throwaway cloud sandbox and always clean up. `burst` sends your working tree to a fresh VM, runs one command (or a parallel wave of jobs), brings back logs and a quarantined patch, and deletes the machine. It knows four clouds: **Heaven**, **Boat**, **InstaBox**, and **Agent37 VMs**. Two more, [**boxd**](docs/providers.md#boxd-experimental) and [**E2B**](docs/providers.md#e2b-experimental-build), are experimental and not in an ordinary build.

One static Go binary. No daemon, no open port, no vendor CLI, and zero third-party Go packages.

<p>
  <a href="https://github.com/serhii12/burst/actions/workflows/ci.yml"><img src="https://github.com/serhii12/burst/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache-2.0"></a>
  <a href="https://scorecard.dev/viewer/?uri=github.com/serhii12/burst"><img src="https://api.scorecard.dev/projects/github.com/serhii12/burst/badge" alt="OpenSSF Scorecard"></a>
</p>

**Contents:** [Quick start](#quick-start) · [Update](#update) · [Verify a download](#verify-a-download) · [What you can count on](#what-you-can-count-on) · [Set up an account](#set-up-an-account) · [Use](#use) · [How a job moves](#how-a-job-moves) · [Patch review](#patch-review) · [The reaper](#the-reaper) · [Multi-host pools & host policy](#multi-host-pools--host-policy) · [For developers](#for-developers) · [Live checks](#live-checks-make-live) · [Contributing](#contributing) · [License](#license)

## Quick start

### 1. Install

You need **Git 2.40** or newer for the demo and for real jobs. `burst` runs on macOS and Linux, on `arm64` and `amd64`.

**Today: build it.** No release is published yet, so there is nothing to download. With **Go 1.27** or newer:

```bash
git clone https://github.com/serhii12/burst.git
cd burst
mkdir -p ~/.local/bin
CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -o ~/.local/bin/burst ./cmd/burst
```

**Once a release tag is out: take the binary.** `install.sh`, `burst upgrade`, and the Homebrew formula work only with a published release. Until then the script stops with `no release is published yet` and changes nothing. You don't need Go for it:

```bash
curl -fsSL https://raw.githubusercontent.com/serhii12/burst/main/install.sh | sh
```

The script never calls `sudo`. It checks the download against `SHA256SUMS`, puts one file into `~/.local/bin` (as root into `/usr/local/bin`), and edits no shell file.

Want one exact version? Put it in front of `sh`:

```bash
curl -fsSL https://raw.githubusercontent.com/serhii12/burst/main/install.sh | BURST_VERSION=v1.2.3 sh
```

Want to read it first? Good idea:

```bash
curl -fsSLO https://raw.githubusercontent.com/serhii12/burst/main/install.sh
less install.sh
sh install.sh
```

### 2. Try it for $0

```bash
burst demo
```

This is a local simulation. It needs no account, no key, and no network. The sandbox is made up, but the secret scan and the patch review are the real code. You see a key get blocked, a harmless patch wait for you, and a hostile one get refused. It works in a temporary directory and never reads your config.

### 3. Go live

```bash
burst init
```

This creates `~/.config/burst/config.json`, `config.example.json`, and an HMAC reap key at `~/.config/burst/secrets/reap-k1.key` (`0600`).

1. Put one provider API key in `~/.config/burst/secrets/<name>.key` (mode `0600`, single line).
2. Add the matching account and profile in `~/.config/burst/config.json` (copy from `config.example.json`).
3. Check everything before you spend a cent, then run your first job:

```bash
burst doctor
burst run -- pnpm test
```

## Update

This also needs a published release.

```bash
burst version --check   # is there a newer release?
burst upgrade           # get it
```

`burst` never phones home. Only these two commands ask GitHub, and only when you run them.

`burst upgrade` takes the same checks as the installer and swaps the file in one step. If anything goes wrong before that, your old version stays. It never goes back to an older one. It leaves a binary alone that a package manager installed or that you built yourself.

## Verify a download

For a published release, the installer and `burst upgrade` check `SHA256SUMS` on their own. That proves the download is complete. To prove that this repo built it, ask GitHub for the signed build record:

```bash
gh release download --repo serhii12/burst --pattern 'burst_*_linux_amd64.tar.gz'
gh attestation verify burst_*_linux_amd64.tar.gz --repo serhii12/burst
```

A release has all of its files on the [Releases](https://github.com/serhii12/burst/releases) page.

## What you can count on

- **No secret leaves by accident.** The source export drops `.env`, keys, submodules, and symlinks, then scans every file before upload. A hit stops the run before any VM exists. The `provider.Provider` Seam has no option to pass host credentials or cloud keys into a sandbox.
- **Every returned patch is hostile until proven clean.** Stage-1 grammar checks and a throwaway Git index inspect every file path, mode, and change. `burst` never applies a patch by itself, never stages, and never commits.
- **Machines die.** Three layers clean them up: the run itself, `burst reap` (from any host in the pool), and the cloud's own timer.
- **Two answers, not one.** Every job reports how your command ended *and* whether the machine is gone. If a machine may still exist, the exit code is `3`, whatever else happened.

## Set up an account

Use a dedicated project or workspace that does nothing except burst jobs, with a hard spending cap.

[docs/providers.md](docs/providers.md) lists links, exact API key scopes, rate limits, and quirks for every cloud. The short version:

| Cloud | `account_id` | Needs | What the cloud does alone |
|---|---|---|---|
| **InstaBox** | Workspace ID | `template_id` or `snapshot_id` | Deletes the machine at the deadline, in any state |
| **Heaven** | Project UUID | Key with `create`, `idle`, `pause`, `status`, `exec`, `result`, `files`, `delete` (`fork` for snapshots) | Stops at the deadline; storage is free |
| **Boat** | `team_...` ID (and same `org` in options; personal accounts omit `org`) | `from` requires $100 plan; network rules require $500 plan | Stops and erases the disk |
| **Agent37** | Any stable name (same on every host) | `type`, `region`, and automatic top-up turned off (network closed by default) | Sleeps after 5 idle minutes, deletes about an hour later |

Set `"policy": { "require_native_delete": true }` in `config.json` to allow only clouds that delete machines by themselves (today, InstaBox and the experimental boxd and E2B).

Set `patch_dir` if you want an extra copy of every returned patch saved outside `~/.local/state/burst/leases/`.

## Use

```bash
burst demo                                               # see the guards at work, for $0 and offline
burst run -- pnpm test                                   # run one job, bring back log + patch
burst run --no-patch --setup "pnpm i" -- pnpm lint       # run checks only, no patch
burst wave --shards 20 --no-patch -- ./shard.sh {i} {n}  # 20 sandboxes in parallel ({i}=1..20)
burst wave --jobs jobs.jsonl --parallel 10               # run a list of jobs
burst status                                             # list active and recent leases
burst apply LEASE --check                                # show what the patch would change
burst apply LEASE                                        # then apply it to your tree
burst apply LEASE --3way                                 # 3-way apply if local tree moved
burst cancel LEASE                                       # or --wave ID, or --all
burst collect LEASE                                      # recover a job after a local crash
burst reap                                               # clean up expired or orphaned VMs
burst prune --older 14d                                  # remove old finished leases
burst version --check                                    # ask GitHub for a newer release
burst upgrade                                            # replace this binary with it
```

One line of `jobs.jsonl`:

```json
{"name":"lint","argv":["pnpm","exec","eslint","src"],"timeout":"10m","reports":["out/junit.xml"],"no_patch":true}
```

Use `"command"` instead of `"argv"` for a bash line.

- **Export:** sends `HEAD` plus staged and unstaged changes to tracked files. Pass `--include PATH` for untracked files.
- **Per-job env:** `--env-file PATH` sends variables made for that job only. `burst` refuses its own keys and personal login tokens.
- **Output:** job stdout goes to stdout; status lines go to stderr. Pass `--json` for one JSON record per line on stdout. [schemas/v1.json](schemas/v1.json) describes every record, and [v1.examples.ndjson](schemas/v1.examples.ndjson) shows them.
- **Errors for programs:** a run ends with a `done` record. A command that fails prints `{"event":"error","exit":4,"code":"not_found","message":"...","next":"burst status"}`, as its last record or right before `done`. `code` comes from a closed list, and `exit` is the exit code of the process. Don't parse stderr, its text is for people.
- **Hints:** `next` in a record names a command that helps, one of `burst` or `brew upgrade burst`. It's a hint, and no permission to spend money or to apply a patch.
- **Coding agents:** [skills/burst/SKILL.md](skills/burst/SKILL.md) teaches an agent when to ask before it spends money or applies a patch. If you want, `npx skills add serhii12/burst` installs that skill. It doesn't install the `burst` binary.
- **Signals:** first Ctrl-C stops the job, collects results, and deletes the VM. A second Ctrl-C aborts cleanup immediately and exits `3`. It counts only after one second, so a doubled key press or a wrapper that passes the signal on can't abort by accident. When the reader of the output goes away (`burst run ... | head -1`), `burst` stops cleanly too.
- **Crash recovery:** `burst collect LEASE` finishes the job, fetches logs/patches, and deletes the VM (within the 15-minute orphan window before `reap` claims it). If `burst` dies after it has fetched the patch, the lease says `patch_rejected` until `burst collect` has reviewed that patch. Do not move or delete the local repo before `burst apply`, because patch verification reads unchanged files from its Git objects.

| Exit code | Meaning |
|---|---|
| `0` | Every job passed and every machine is gone |
| `1` | A job failed, exceeded its log limit, or returned a rejected patch (for `reap`: an alert, for `upgrade`: a damaged download) |
| `2` | The cloud failed; all machines are confirmed gone (for `upgrade` and `version --check`: GitHub gave no usable answer) |
| `3` | A machine may still exist. Run `burst reap` (for `reap`: pending deletion, broken list, or orphaned receipt) |
| `4` | Bad usage, config, or host policy; nothing was created |
| `130` | Interrupted cleanly; all machines are confirmed gone |

Files follow XDG directories (`XDG_CONFIG_HOME`, `XDG_STATE_HOME`, `XDG_CACHE_HOME`):

| What | Default location |
|---|---|
| Config and keys | `~/.config/burst` |
| Leases, logs, patches, deletion receipts | `~/.local/state/burst` |
| Secret-scan cache | `~/.cache/burst/scan` |

## How a job moves

1. **Export & scan:** packs `HEAD` + local edits into a throwaway Git index, drops secrets/symlinks/submodules, and scans every byte before any network call.
2. **Admit:** checks host policy, account quotas, cooldowns, and existing cleanup debt (stopping with `3` if cleanup debt occupies available slots).
3. **Create & tag:** boots a fresh VM tagged with HMAC-signed ownership labels (`burst.pool`, `burst.lease`, `burst.exp`, `burst.sig`).
4. **Run & poll:** uploads the archive, launches a detached POSIX job, and streams logs via byte-offset polling so dropped exec connections never kill the job.
5. **Quarantine & delete:** downloads logs/reports/patch, verifies the patch in a throwaway Git index, checks the owner labels once more, persists a write-ahead deletion receipt, and deletes the VM until confirmed gone. A VM with foreign or missing labels stays, and the exit code is `3`. The labels from the boot count only while the cloud is down. Any other unclear answer stops the delete.

## Patch review

`burst apply` enforces three tiers:

- **Always refused:** paths escaping the repo, `.git/` paths, submodules, and case-insensitive filename collisions.
- **Refused unless enabled in config:** symlinks and binary diffs.
- **Requires `--allow-path PATH`:** CI workflows, Git hooks, agent/editor configs, `.env`, and key files.
- **Requires `--force`:** scripts, lockfiles, `package.json`, `AGENTS.md`, new executables, Unicode bidi tricks, or patches that skipped binary/nested content.

## The reaper

`burst reap` lists each account once and reconciles machines against your pool's HMAC key:

- Deletes machines that are past their deadline, unhealthy, or whose owning process died.
- Never deletes a machine with missing or invalid `burst.sig` labels, or a lease seen twice — those raise alerts instead. Every signed row counts, even one that is unhealthy, already gone, or has no ID. An unsigned row that names the same lease counts too, even when its machine is already gone. So do receipts, local leases and `Inspect` answers, also under `--stateless`.
- Never believes an answer that names another machine ID or none, or an error reply that is cut, over 64 KiB, or ambiguous JSON. None of them proves that a machine is gone. Neither does a finished operation, unless it is the very deletion that was asked for.
- Never treats a broken or duplicate-key paginated list as complete (deletes nothing and exits `3`).
- Never deletes or closes a missing-from-list lease without calling `Inspect` first to verify current ownership or confirm `gone`.
- Works in a strict order: first every due `DELETE` for a listed machine, then a look at the hidden ones in turns, then the confirmations. One slow VM never starves the sweep.
- Asks all hidden machines at once before the first `DELETE`, because one of them may carry the labels of a due one. That takes 2.5 seconds at most, and nothing when no machine is hidden. One that doesn't answer in that time can't raise the alert.
- Writes a deletion receipt to `~/.local/state/burst/deletions` *before* sending `DELETE` and keeps it until the VM is confirmed gone (including under `--stateless`). It also stays after a broken list, and while a local lease that never learned its VM is still open. When a VM gets the labels of another lease, each lease keeps a receipt of its own. A receipt that was changed on disk counts as damaged, and the sweep exits `3`.

### Scheduling `burst reap`

Run `burst reap` every minute on an always-on host (or optionally on macOS):

```bash
burst print launchd        # macOS LaunchAgent plist
burst print cron           # Linux /etc/cron.d snippet
burst print systemd        # Linux systemd service + timer
burst print reaper-config  # minimal config for a dedicated low-privilege reaper user
```

**Dedicated reaper user (optional, strongest setup):** run `burst reap --stateless` as a separate Linux user (e.g. `burst-ctl`) holding list+delete-only cloud keys that your normal dev/agent user cannot read. Share the same `pool` ID and `reap-k1.key`, then verify with `burst doctor --reaper --config /etc/burst/reaper/config.json`.

**Rotating the reap key:** add the new key file under `reap_keys.files` on every host, switch `active` to it, and drop the old key after 24 hours.

## Multi-host pools & host policy

- **Share a pool across laptop and server:** run `burst init --pool <POOL_ID>` on the second host and copy `secrets/reap-k1.key` (`0600`). Either host can now reap sandboxes left behind if the other goes offline. Keep `reap-k1.key` and provider API keys in a password manager.
- **Optional host policy (`/etc/burst/policy.json`):** on a shared Linux machine, root can create `/etc/burst/policy.json` to block specific usernames or directory trees from running `burst`. If the file does not exist, `burst` runs normally; if it exists and is unreadable or invalid, `burst` fails closed with exit `4`.

## For developers

You need **Go 1.27** or newer. Build your own, or let Go install the latest tag (while there is none, it takes the newest commit on `main`):

```bash
git clone https://github.com/serhii12/burst.git
cd burst
CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -o /tmp/burst ./cmd/burst

go install github.com/serhii12/burst/cmd/burst@latest
```

`burst upgrade` leaves both alone. Update them the way you made them.

```bash
make                    # gofmt, go vet, race test suite + archtest
make fuzz               # 60s fuzz run on internal/patch
make shellcheck         # install.sh and the release scripts
make dist               # static binaries for macOS and Linux, each on arm64 and amd64
make release-dry-run    # pack a release and install it, without publishing anything
make live BURST_LIVE_CONFIG=~/.config/burst/config.json   # paid live check (1 VM/profile)
make live LIVE_TAGS=live,experimental_adapters BURST_LIVE_CONFIG=FILE   # the same with boxd and E2B
```

`sdk/typescript` and `sdk/python` are thin SDKs over the binary. They have no runtime dependency, and their tests run the real `burst` and one with a cloud in memory. Neither is published yet:

```bash
(cd sdk/typescript && npm ci --ignore-scripts && npm run check && npm test)
(cd sdk/python && python3 -m unittest discover -s tests)
```

Read [AGENTS.md](AGENTS.md) before changing code. `internal/archtest` mechanically enforces the import DAG, zero third-party deps, strict typing, zero globals/`init()`, context propagation, and comment hygiene.

| Module | What its Implementation hides |
|---|---|
| `internal/provider` | The single 9-method `Provider` Seam, fault taxonomy, and HMAC owner proof |
| `internal/provider/{heaven,boat,instabox,agent37}` | One Adapter per cloud with all wire-format quirks |
| `internal/provider/boxd` | The experimental Adapter for boxd: its messages, reply grammar and regions. Only `-tags experimental_adapters` builds it in |
| `internal/provider/e2b` | The experimental Adapter for E2B, behind the same tag |
| `internal/provider/execfs` | Chunked file transfer over an exec channel |
| `internal/guest` | Detached POSIX job scripts and strict output parsers |
| `internal/source` | Isolated Git export and streaming secret scanner |
| `internal/patch` | Stage-1 grammar validator, throwaway-index quarantine, and manual apply |
| `internal/lease` | Atomic JSON leases, `flock` locks, quotas, and deletion receipts |
| `internal/engine` | Admission gate, run/recovery lifecycle, waves, deletion settlement, and reaper |
| `internal/release` | Release lookup, checked download, and `burst upgrade` |
| `internal/{fsx,httpx,gitx}` | Durable files/locks, bounded HTTPS + retry/pacer, sealed Git helpers |
| `internal/app` | CLI dispatch, config validation, and optional host policy |

`internal/provider/providertest` runs one shared conformance suite against the in-memory Fake, OpenAPI-validated simulated clouds, and (under `-tags live`) real paid accounts.

## Live checks (`make live`)

CI runs the unit, race, and architecture tests on macOS and Linux, and a fuzz run on Linux. Each Adapter also passes one shared conformance suite against a simulated cloud, whose requests and replies are checked against the pinned OpenAPI document of the vendor (Agent37 publishes none, so its rules come from its docs). None of that talks to a paid cloud. After each release, the workflow installs it on four runners (macOS and Linux, `arm64` and `amd64`), runs the demo, and upgrades.

`make live` runs that same suite on real accounts and never takes a cached result. Run it on a disposable project with a spending cap before your first unattended wave:

```bash
make live BURST_LIVE_CONFIG=~/.config/burst/config.json   # paid: one small VM per profile
```

On each cloud in your config it checks that:

- a detached job survives the end of `Exec`, and a command over its time limit stops together with its children
- output comes home byte for byte, and output over the cap is an error
- the isolation holds: Boat's `holdsCreatorLogins` and network rules and InstaBox's `vault` and network policy are read back, and a profile that closes the network can't reach the metadata address or a public one
- files, ownership labels, lists, and the proven deletion of the VM work under the real request limits of the cloud

Then run one `burst run --profile NAME -- true` per profile. It also proves the guest user and, with `wait_docker`, Docker.

The [verification table](docs/providers.md#verification-status) shows the state of each cloud.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md), [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md), and [SECURITY.md](SECURITY.md).

## License

[Apache-2.0](LICENSE)
