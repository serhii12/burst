<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/banner-dark.svg">
    <img src=".github/assets/banner-light.svg" alt="burst" width="720">
  </picture>
</p>

<p align="center">
  Run a job in a throwaway cloud sandbox, get a reviewed patch back, and delete the sandbox.
</p>

<p align="center">
  <a href="https://github.com/serhii12/burst/actions/workflows/ci.yml"><img src="https://github.com/serhii12/burst/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache-2.0"></a>
  <a href="https://scorecard.dev/viewer/?uri=github.com/serhii12/burst"><img src="https://api.scorecard.dev/projects/github.com/serhii12/burst/badge" alt="OpenSSF Scorecard"></a>
</p>

Boat, Heaven, boxd and E2B passed live tests on real accounts on 2026-12-31 or 2027-01-01. The other providers are tested with simulators only. See [docs/status.md](docs/status.md).

**Contents:** [What it is](#what-it-is) · [What you get](#what-you-get) · [Quick start](#quick-start) · [Providers](#providers) · [Use](#use) · [Open a session](#open-a-session) · [Use from TypeScript or Python](#use-from-typescript-or-python) · [Review a patch](#review-a-patch) · [Clean up with the reaper](#clean-up-with-the-reaper) · [Update and verify](#update-and-verify) · [Guides](#guides) · [Layout](#layout) · [Live checks](#live-checks-make-live) · [Contributing, security and license](#contributing-security-and-license)

## What it is

`burst` is a command for macOS and Linux. It copies your Git working tree to a new cloud sandbox and runs one command there. It brings back the log and a patch, then deletes the sandbox. It can also run many jobs in parallel.

### What it is not

`burst` is not a CI service, a development server or a hosted platform. It has no daemon. It opens no port, except on `127.0.0.1` or `::1` while you run `burst ui`. It never commits or pushes your code, and it cannot cap your cloud bill.

## What you get

| Part | What it does |
|---|---|
| Secret scan | Leaves out `.env` files, key files, submodules and symlinks. Scans every other file and stops before the upload when it finds a secret |
| Patch review | Checks each returned patch in a temporary Git index. Your tree changes only when you run `burst apply` |
| Cleanup | Deletes the sandbox after the job. `burst reap` deletes what a crash left behind |
| Signed labels | Marks each sandbox with an HMAC signature. The reaper never deletes a sandbox without a valid one |
| Waves | Runs a list of jobs, or one command in many shards |
| Sessions | `burst up` opens a sandbox that stays until its time is over. `burst down` ends it |
| Recovery | `burst collect LEASE` finishes a job after your machine crashed |
| JSON output | Prints one record per line with `--json`. [schemas/v1.json](schemas/v1.json) describes each record |
| SDKs | Typed methods for TypeScript and Python |
| One binary | A static Go file with no third-party Go package |

## Quick start

You need macOS or Linux (`arm64` or `amd64`) and Git 2.40 or newer.

1. Install `burst` into `~/.local/bin`. The script checks `SHA256SUMS` and never calls `sudo`.

   ```bash
   curl -fsSL https://raw.githubusercontent.com/serhii12/burst/main/install.sh | sh
   ```

2. Try the demo. It costs $0 and needs no account, key or network. It simulates the sandbox and runs the real secret scan and patch review.

   ```bash
   burst demo
   ```

3. Create the config and the reap key in `~/.config/burst`.

   ```bash
   burst init
   ```

4. Add a provider. Follow one [setup guide](docs/providers/README.md), then check the account. This step creates no sandbox.

   ```bash
   burst doctor
   ```

5. Go to your Git repo and run a job. This step costs money.

   ```bash
   burst run -- pnpm test
   ```

### Pin a version or build from source

To install one release from the [releases page](https://github.com/serhii12/burst/releases), set `BURST_VERSION`:

```bash
curl -fsSL https://raw.githubusercontent.com/serhii12/burst/main/install.sh | BURST_VERSION=v1.2.3 sh
```

To build `burst` from source, install Go 1.27 or newer and run this command:

```bash
go install github.com/serhii12/burst/cmd/burst@latest
```

## Providers

| Provider | Status | Native delete | Template required? | Setup guide |
|---|---|---|---|---|
| Boat | Verified live 2026-12-31 | No | No | [Set up Boat](docs/providers/boat.md) |
| Heaven | Verified live 2027-01-01 | No | No | [Set up Heaven](docs/providers/heaven.md) |
| InstaBox | Simulated | Yes | Yes | [Set up InstaBox](docs/providers/instabox.md) |
| Agent37 | Simulated | No | No | [Set up Agent37](docs/providers/agent37.md) |
| boxd (experimental build) | Verified live 2026-12-31 | Yes | No | [Set up boxd](docs/providers/boxd.md) |
| E2B (experimental build) | Verified live 2027-01-01 | Yes | Yes | [Set up E2B](docs/providers/e2b.md) |

"Native delete" means that the provider deletes the sandbox at the deadline without `burst`. To allow only these providers, set `"policy": { "require_native_delete": true }` in the config.

Give `burst` its own project or organization at each provider, with a hard spending cap.

## Use

```bash
burst run -- pnpm test                                   # one job, returns a log and a patch
burst run --no-patch --setup "pnpm i" -- pnpm lint       # one job without a patch
burst wave --shards 20 --no-patch -- ./shard.sh {i} {n}  # 20 sandboxes, {i} is 1 to 20
burst wave --jobs jobs.jsonl --parallel 10               # a list of jobs, 10 at once
burst status                                             # active and recent leases
burst watch                                              # follow a wave in the terminal
burst ui                                                 # follow a wave in a browser
burst collect LEASE                                      # finish a job after a crash
burst cancel LEASE                                       # stop one job
burst reap                                               # delete expired sandboxes
burst prune --older 14d                                  # remove old finished leases
burst up --profile boat --name dev --ttl 4h              # open a session
burst ls                                                 # the open sessions
burst down dev                                           # end a session
```

A lease is the local record of one job or one session. `burst status` shows its ID.

### Follow a wave

`burst watch` and `burst ui` show each job of one wave, also the jobs that still wait for a sandbox. They only read local files. They never stop a job and never call a provider. Without an ID they show the wave that runs now, or the newest one. If more than one wave runs, give the ID: `burst watch --wave WAVE` or `burst ui --wave WAVE`. `burst watch WAVE` is the short form.

- `burst watch` draws a table once a second. In a pipe, or with `--plain`, it prints one line for each change. It exits with `0` when every job has an end, and with `1` when the process of the wave died or the wave was removed.
- `burst ui` prints one link such as `http://127.0.0.1:PORT/#TOKEN`. Open it in a browser or in the preview of your editor. Only `127.0.0.1` and `::1` are possible. Do not share the link, because its token opens the logs. The page ends with Ctrl-C, or after 30 minutes without a reader.
- One look reads at most 256 leases, and the rows of an open page come first. In a larger wave some rows can be a few seconds old. A wave counts as ended only after `burst` read all of its leases.
- Both hide the keys of your config and each line that looks like it holds a token. This check can miss a secret of another form.
- Both list the open sessions of this machine below the jobs.

### Describe the jobs

Each line of `jobs.jsonl` is one job:

```json
{"name":"lint","argv":["pnpm","exec","eslint","src"],"timeout":"10m","reports":["out/junit.xml"],"no_patch":true}
```

- `burst` sends `HEAD` and your changes to tracked files. Add `--include PATH` for an untracked file.
- `--max-report BYTES` raises the limit for the files of `--report`, from 64 MiB up to 256 MiB.
- `--env-file PATH` sends variables for one job. `burst` refuses its own keys and personal login tokens.
- Press Ctrl-C once to stop the job, collect its results and delete the sandbox. A second Ctrl-C stops the cleanup and exits with `3`.
- Run `burst collect LEASE` within 15 minutes after a crash. After that, the reaper can delete the sandbox.

| Exit code | Meaning |
|---|---|
| `0` | Every job passed and every sandbox is gone. Open sessions stay |
| `1` | A job failed, or its patch was refused. For `burst reap`, it is an alert |
| `2` | The provider failed. Every sandbox is gone |
| `3` | A sandbox may still exist and cost money. Run `burst reap`, or the command that the message names |
| `4` | The command, the config or the host policy is wrong. `burst` created no sandbox |
| `130` | You stopped the command. Every sandbox is gone |

The config and keys are in `~/.config/burst`. Leases, logs and patches are in `~/.local/state/burst`. The `XDG_CONFIG_HOME` and `XDG_STATE_HOME` variables change these paths.

## Open a session

A session is a sandbox that stays after the command ends. **It costs money until you end it or its time is over.** `burst up` exits with `0` and leaves the sandbox running.

```bash
burst up --profile boat --name dev --ttl 4h --upload   # open one and send your working tree
burst ls                                               # lease, phase, time left and remote ID
burst down dev                                         # end it by its name
burst down LEASE                                       # end it by its lease
burst down --all                                       # end every session of this pool
```

- Name exactly one profile. A session never moves to another one.
- `--ttl` is `4h` by default. It can be `5m` to `24h`, or up to `12h` for a profile with agent logins. You cannot extend it.
- The provider must stop a sandbox by itself. `burst up` reads that time back from the sandbox and deletes the sandbox when the time is missing or wrong. Agent37 has no such stop, so it cannot hold a session.
- The sandbox is empty unless you add `--upload`. Then `burst` sends the same files as `burst run`, after the same secret scan.
- `burst` has no remote shell. Connect with the console or the SSH command of your provider, or start your own access with a hook.
- A session uses a slot of `max_live`. When sessions fill every slot, a job exits with `2` and names `burst ls`.
- `burst ls` reads only local files. It needs no key and calls no provider.
- `burst down` also works after you removed the profile from the config. Keep the account there until the session has ended.
- `burst collect`, `burst apply` and `burst cancel` refuse an open session. `burst cancel LEASE` stops one that is still starting.

### Run a hook before the session opens

A hook is one command in the private config. It runs once, without root, before `burst up` hands the session to you.

```json
"hooks": {
  "dev": { "command": "./scripts/dev-server.sh &", "timeout": "45s", "env_file": "hooks/dev.env" }
}
```

```bash
burst up --profile boat --upload --hook dev
```

- The hook starts in your uploaded tree, or in the work directory without one. A process that it starts in the background goes on.
- `timeout` is `45s` by default and at most `75s`.
- `env_file` is a private file in `hooks/` next to the config, with mode `0600`. Each name must start with `BURST_HOOK_`.
- `burst` never shows the output of a hook. Write it to a file in the sandbox when you need it.
- `burst` refuses a hook with a provider key, a login token or another known form of secret. For an agent profile it also refuses raw model keys.
- When a hook fails, takes too long or gives no clear answer, `burst` deletes the sandbox. It never runs the hook again.

### Update every host first

Older versions of `burst` cannot read the lease of a session. They keep the sandbox until its time is over, and they never free its slot. They cannot end it, and `burst status` reports an error there. Update each `burst` that uses the same state directory, also the one in cron, before the first `burst up`.

## Use from TypeScript or Python

Both SDKs run the `burst` binary and use the same config. They have no runtime dependency.

```ts
import { burst } from "@serhii12/burst";

const b = burst();
const got = await b.run(["pnpm", "test"], { timeout: "10m" });

if (got.debt) await b.reap(); // a sandbox may still exist and cost money
if (got.result?.patch) await b.apply(got.result.lease!, { check: true });
```

```python
from burst_sandbox import Burst

b = Burst()
got = b.run(["pytest", "-q"], timeout="10m")

if got.debt:
    b.reap()  # a sandbox may still exist and cost money
if got.result and "patch" in got.result:
    b.apply(got.result["lease"], check=True)
```

With `--json`, a wave prints the `result` of each job as soon as its sandbox is settled, while other jobs still run. The SDKs pass it to `onResult` or `on_result`.

See the [TypeScript SDK](sdk/typescript/README.md) for Node 22 or newer and the [Python SDK](sdk/python/README.md) for Python 3.11 or newer. The packages are not on npm or PyPI yet.

## Review a patch

First read the review. Then put the patch into your working tree. `burst` does not stage or commit it.

```bash
burst apply LEASE --check   # changes nothing
burst apply LEASE           # changes your tree
```

Add `--3way` when your tree changed after the job started. Keep the repo in place until you apply the patch.

| What the patch contains | What `burst apply` does |
|---|---|
| A path outside the repo, a `.git/` path, a submodule or two names that differ only in case | Always refuses |
| A symlink or a binary change | Refuses unless the config allows it |
| A CI workflow, Git hook, agent or editor config, `.env` or key file | Needs `--allow-path PATH` |
| A script, lockfile, `package.json`, `AGENTS.md`, new executable or hidden Unicode control character | Needs `--force` |

## Clean up with the reaper

`burst reap` lists the sandboxes of each account. It deletes those that are expired, broken or left behind by a dead process. Run it every minute on a machine that is always on.

```bash
burst print cron           # file for /etc/cron.d on Linux
burst print systemd        # service and timer for Linux
burst print launchd        # LaunchAgent for macOS
burst print reaper-config  # config for a host that only runs the reaper
```

These files use the path `/usr/local/bin/burst`. Change the path when `command -v burst` shows another one.

To clean up from a second host, use the same pool. Run `burst init --pool <POOL_ID>` there and copy `secrets/reap-k1.key` with mode `0600`.

For the strictest setup, run `burst reap --stateless` as a separate Linux user with keys that only list and delete. Check that host with `burst doctor --reaper`.

To keep a sandbox that you use as a template, add its ID to `protected_ids` of the account. Do this in the config of every host, also the ones that only reap. `burst` then never runs a command in it and never deletes it.

On a shared Linux machine, root can block users or directories in `/etc/burst/policy.json`. When this file is invalid, `burst` exits with `4`.

## Update and verify

The commands in this section need a published release. Until then, run the `go install` command again to update.

```bash
burst version --check   # ask GitHub for a newer release
burst upgrade           # install it
```

Only these two commands contact GitHub. `burst upgrade` checks the download before it replaces the file. It does not change a binary from a package manager or your own build.

To prove that this repo built a release file, check its signed build record:

```bash
gh release download --repo serhii12/burst --pattern 'burst_*_linux_amd64.tar.gz'
gh attestation verify burst_*_linux_amd64.tar.gz --repo serhii12/burst
```

## Guides

| Read | When |
|---|---|
| [Provider catalog](docs/providers/README.md) | You want to compare providers or add one |
| [What works today](docs/status.md) | You want to see what was tested, and how |
| [Provider limits](docs/providers.md) | You need key scopes, network rules or rate limits |
| [TypeScript SDK](sdk/typescript/README.md) | You call `burst` from Node |
| [Python SDK](sdk/python/README.md) | You call `burst` from Python |
| [Agent skill](skills/burst/SKILL.md) | A coding agent runs `burst` for you |
| [Security policy](SECURITY.md) | You want the threat model, or you found a vulnerability |

To install the agent skill, run this command. It does not install the `burst` binary.

```bash
npx skills add serhii12/burst
```

## Layout

| Path | What is there |
|---|---|
| `cmd/burst/` | Entry point and signal handling |
| `internal/app/` | Commands, config and host policy |
| `internal/engine/` | Runs, waves, deletion and the reaper |
| `internal/provider/` | The provider interface and one adapter for each provider |
| `internal/source/` | Git export and secret scan |
| `internal/patch/` | Patch checks and `burst apply` |
| `internal/lease/` | Leases, quotas and deletion receipts |
| `internal/view/` | The read-only views of `burst watch` and `burst ui` |
| `internal/guest/` | Scripts that run in the sandbox |
| `internal/release/` | Release lookup and `burst upgrade` |
| `internal/archtest/` | Tests for the architecture rules |
| `sdk/` | TypeScript and Python SDKs |
| `schemas/` | JSON Schema of the `--json` records |
| `skills/burst/` | Skill for coding agents |
| `docs/` | Provider guides and test status |

## Live checks (`make live`)

CI uses simulators and never calls a paid provider. `make live` creates real sandboxes for each profile and costs money. Use a test account.

```bash
make live BURST_LIVE_CONFIG=~/.config/burst/config.json
```

boxd and E2B need their build tag:

```bash
make live LIVE_TAGS=live,experimental_adapters BURST_LIVE_CONFIG=~/.config/burst/config.json
```

## Contributing, security and license

[Open an issue](https://github.com/serhii12/burst/issues/new/choose) for a bug or an idea. Read [CONTRIBUTING.md](CONTRIBUTING.md) and [AGENTS.md](AGENTS.md) before you change code. The [code of conduct](CODE_OF_CONDUCT.md) applies everywhere in this project.

Do not open a public issue for a vulnerability. Follow [SECURITY.md](SECURITY.md).

The license is [Apache-2.0](LICENSE).
