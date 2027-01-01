# The four clouds, and three experimental ones

What you need from each cloud, where to click, and what will surprise you. Specs pinned 2026-12-31. Start with the [README](../README.md). For setup steps, follow the [guide of your provider](providers/README.md). For what was tested, see [status.md](status.md).

## Verification status

| Cloud | Verification status | Backstop | Egress default and read-back | Plan gates |
|---|---|---|---|---|
| **InstaBox** | Simulated (OpenAPI pinned 2026-12-31) | Deletes at the deadline in any state | Cloud default unspecified; `restricted` + allow lists and `vault: false` read back on every `Inspect` | Free plan requires card & pauses quiet machines after 30 min; `universal` needs paid plan; `ci` is GitHub Actions-only; snapshot fixes size |
| **Heaven** | Verified live 2027-01-01 | Stops at the deadline; never deletes (needs reaper) | Omitted or snapshot-inherited; `off` / `domains:...` sent at create; reply has no outbound field (no read-back) | Key requires `create`, `idle`, `pause`, `status`, `exec`, `result`, `files`, `delete` (`fork` for snapshots); `wallet` optional (owner keys) |
| **Boat** | Verified live 2026-12-31 | Stops and erases disk, but keeps the disk of a `fork_of` fork; deletion record can take hours (needs reaper) | Unspecified unless requested; `egress`, `deny_egress`, `inbound` and `holdsCreatorLogins: false` read back on every `Inspect`. With `allow_provider_agents`, the environment and its version instead (simulated only) | `from` and `--size l` require $100 plan; network rules require $500 plan (`networkControls` checked in `Preflight`) |
| **Agent37** | Simulated (prose docs, no OpenAPI spec) | Sleeps after 5 idle min, deletes ~60 min later; no running cutoff (needs reaper) | Closed (`deny-all`) by default; optional `allow` or `allow-all`; no read-back | Keys have no scopes; auto top-up must be off (`allow_auto_top_up` opt-in); awake RAM limit & 60 GB small-disk cap |

*A row moves to `Verified live YYYY-MM-DD` only after an uncached `make live` (`-count=1`) passes on that cloud on that date, one cloud at a time, recording the tested profile class and any skips without account IDs or keys.*

## Projects and keys

Give each cloud a project or workspace that does nothing but burst, with a hard spending cap. That cap is your real limit.

Two kinds of host need keys:

- **Mode A** runs jobs. Its key creates, runs, copies and deletes.
- **Mode B** only reaps. The user `burst-ctl` holds a second key that lists and deletes.

`burst doctor` checks a Mode A host. `burst doctor --reaper` checks a Mode B host. It only proves that a key can list. A missing delete permission shows at the first real delete.

## Protected sandboxes

`protected_ids` in an account lists sandboxes that `burst` must never touch, such as a golden template:

```json
"boat-main": { "provider": "boat", "account_id": "team_...", "key_file": "secrets/boat.key", "max_live": 30, "protected_ids": ["bx_..."] }
```

- Copy the list to the config of each Mode B host. A host without it doesn't know about the template.
- Use the exact ID of the cloud. For boxd that is the one with the region, such as `fra/vm_1`, and not the short form in a report.
- When such a sandbox carries the labels of a lease, `burst reap` shows an alert and deletes nothing.

## Sessions

`burst up` needs a cloud that stops a sandbox by itself, because nobody waits for a session.

| Cloud | Can hold a session? | What ends it without `burst` |
|---|---|---|
| InstaBox | Yes | The cloud deletes it |
| Heaven | Yes | The cloud stops it. The reaper deletes it |
| Boat | Yes | The cloud archives it. The reaper deletes it |
| Agent37 | No | Nothing stops a busy machine |
| boxd, E2B, Daytona (experimental) | Yes | The cloud deletes it |

- `burst up` reads the stop time from the sandbox twice: after the boot and right before the handoff. It must be 0 to 20 minutes after the expiry of the lease. Without it, `burst` deletes the sandbox and exits with `2`. No live test has checked this yet.
- With `require_native_delete` in the policy, only a cloud that deletes by itself can hold a session.
- An idle rule of the cloud still counts. Heaven pauses a machine after 10 idle minutes, and boxd can hibernate one after about 4 hours.
- In Mode A, the reaper keeps an open session until its expiry plus `reap.skew`. In Mode B, it does the same by the signed labels. Both delete a broken one earlier.
- When `burst up` dies before the handoff, a Mode A reaper deletes the sandbox at its next sweep. Mode B waits for the expiry.

## A create without an answer

When a cloud doesn't answer a create, `burst` looks twice for the new sandbox. If the list doesn't show it, the lease stays open, `burst` exits with `3`, and the lease keeps its slot. `burst reap` deletes the sandbox when it shows up. After the expiry plus `reap.skew` and `reap.create_grace`, a complete list without it closes the lease.

## InstaBox

| | |
|---|---|
| Keys | <https://dashboard.instabox.sh/api-keys> |
| Card and bill | <https://dashboard.instabox.sh/card> |
| `account_id` | The workspace ID. `curl -H "X-API-Key: $K" https://api.instabox.sh/v1/orgs` lists it |
| Mode A | A key of that workspace that can create, run, copy files and delete |
| Mode B | `machines:read` and `machines:delete` |

- `template_id` or `snapshot_id` is required. Use `agent-browser`. It works on the Free plan and on paid ones. `universal` needs a paid plan and has no desktop.
- Don't use `ci`. Only GitHub Actions jobs may start it. Everybody else gets `403 template_job_only`.
- A snapshot brings its own size. `--size` changes nothing then.
- It's the only cloud here that deletes a machine at the deadline by itself, in any state.
- The Free plan wants a card first. It also pauses a quiet machine after 30 minutes.
- A job only runs when the machine says `"vault": false`. With `restricted`, `allow_domains` or `allow_cidrs` it must also repeat exactly that policy. Otherwise `burst` deletes the machine and gives the profile no more jobs in that run. Entries are compared letter by letter, so write them the way the cloud shows them, and each only once.

## Heaven

| | |
|---|---|
| Projects | <https://heaven.dev/projects> |
| Keys | <https://heaven.dev/docs/keys> |
| Bill and caps | <https://heaven.dev/docs/spending> |
| `account_id` | The Project ID UUID from the project's General page, `hvn project list`, or `GET /v2/project` |
| Mode A | Full access key (or custom key with `create`, `idle`, `pause`, `status`, `exec`, `result`, `files`, `delete`, plus `fork` for a snapshot) |
| Mode B | `status` and `delete` (or a Full access key in a capped project if custom keys are unavailable) |

- `idle` and `pause` look odd, but each create sets a 10-minute idle timeout, and that needs both. Background jobs alone do not reset idle time if `burst` stops polling for 10 minutes. `result` reads any command that takes longer than 20 seconds.
- Two more are nice to have. `wallet` (owner keys only) lets `burst doctor` show the money that is left. `cancel` takes a machine out of the queue before it costs anything.
- A snapshot brings its own size, template, outbound rule and saved credentials. Leave those options out. Deleted snapshot names cannot be reused.
- Heaven stops a machine at the deadline but never deletes it. Keep a reaper running.

## Boat

| | |
|---|---|
| Dashboard | <https://boat.dev/dashboard> |
| Keys | `boat api-key create`, scopes at <https://docs.boat.dev/api-keys/scopes> |
| Bill | `boat billing` |
| `account_id` | For an organization, the `team_...` ID from `boat org list`. Set the same value as `org` in the options. For a personal account, your account ID, and no `org` |
| Mode A | Create, read, run, files and delete on sandboxes, plus `account.read`. Add `sandbox.fork` for `fork_of`, and `environment.read` for `allow_provider_agents` |
| Mode B | `sandbox.read` and `sandbox.delete` |

- **Don't use the `ci` preset for Mode B.** It has `sandbox.delete-own`, so it can't delete what the key of `agent` made. Your reaper would look fine and clean nothing.
- `from` (a saved snapshot) and `--size l` need the $100 plan. `egress`, `deny_egress` and `inbound` need the $500 plan.
- `fork_of` starts each job from a stopped template sandbox. The $20 plan is enough. Its ID must be in `protected_ids`. A job only runs when Boat says that the fork has no logins, no variables, no other labels, no inherited network rules or lists of who may connect, and a stop soon after its expiry. See [the guide](providers/boat.md#fork-a-golden-template).
- `"allow_provider_agents": "login"` puts the AI subscriptions of your Boat account into each sandbox. The $20 plan is enough. It needs a Boat `environment` that passes agent logins and nothing else. **Use it only for repos and tickets that you trust.** See [the guide](providers/boat.md#use-your-ai-subscriptions).
- With `egress`, `deny_egress` or `inbound`, a job only runs when Boat says that exactly these rules are enforced, and that nobody is on a list of who may connect. While it says `pending`, `burst` waits, up to `boot_timeout`. After any other answer it deletes the sandbox and gives the profile no more jobs in that run. Entries of `egress` are compared letter by letter, so write them the way Boat shows them, and each only once.
- Each plan has start limits per minute, hour and day. The first plan has 12, 60 and 200. `burst` reads them and waits. Starts of your other hosts count too, as of the newest answer of Boat, and for a full window after it. An older answer that comes late is ignored. Your own starts age from the moment Boat took them, not from the moment they got in line. One that was over when the answer came earns no extra room, and neither does one that an older `burst` wrote down without its waiting time. So the first day after an upgrade can be slower. It doesn't buy extra starts on purpose.
- A deletion can take hours while old file links run out. `burst reap` shows it as `pending` and exits with `3` until it's done.

## Agent37

| | |
|---|---|
| Keys | <https://www.agent37.com/dashboard/cloud/api-keys> |
| Bill | <https://www.agent37.com/dashboard/cloud/billing> |
| VM docs | <https://www.agent37.com/docs/agents-api/vm-instances> |
| `account_id` | A name that you choose. Use the same one on every host, because it's part of the proof on each machine |
| Mode A and B | One kind of key. It can do everything in the workspace |

- Keys have no scopes. For Mode B, set an IP allowlist and an expiry date on the key in the dashboard.
- **The network is closed by default** (`"deny-all"`). Even DNS is off, so `pnpm i` or `uv sync` fails. Set `"network": "allow-all"`, or `"allow": ["registry.npmjs.org"]`. Domain rules cover port 443 and IPv4 only.
- Turn automatic top-up off. It's on after your first payment. `burst` refuses the account while it's on, and also when the reply doesn't clearly say that it's off. A workspace without any top-up settings yet reports `null`, which counts as unclear. Set `allow_auto_top_up` if you accept that.
- `agent37-ubuntu` and `agent37-android` need `"type": "vm"`. For `"performance"`, name your own template.
- The limit is RAM that is awake, over all machines. `burst` keeps 2 GiB free. A large machine has 32 GiB, so it doesn't fit an account with a 32 GiB limit.
- A small machine takes at most 60 GB of disk. `upload_parallel` is 4 to 8.
- The timer only deletes a machine that sleeps. Keep a reaper running.
- The list comes in one reply. If it says in two fields whether more machines follow, such as `more` and `HAS_MORE`, `burst` treats it as broken and deletes nothing.

## boxd (experimental)

**Verified live 2026-12-31** against `boxd.sh`. It passed `burst doctor`, the full `TestLiveConformance/boxd`, and a complete job with `burst run`, `burst apply` and `burst reap`. An ordinary `burst` doesn't contain it yet. Build it in with:

```bash
go install -tags experimental_adapters ./cmd/burst
```

| | |
|---|---|
| Keys and bill | <https://app.boxd.sh> |
| `account_id` | The **ID** of the org, not its name |
| Mode A | A `bxd_...` API key of a member of the org. `burst` also checks the personal variables of that member, which a key of the org itself isn't expected to show |
| Mode B | An API key of any member, or one of the org itself |

```json
"accounts": { "boxd-main": { "provider": "boxd", "account_id": "ORG_ID", "key_file": "secrets/boxd.key", "max_live": 10 } },
"profiles": { "boxd": { "account": "boxd-main", "options": { "region": "fra", "egress": ["registry.npmjs.org"] } } }
```

- **Use an org and an account without any variable or secret.** boxd puts each one of them into every machine, your personal ones too. `burst` asks for them before a wave, and before a `burst collect` works in a machine. It refuses when there is one. It can't see one that somebody adds after that, so keep the org for burst alone.
- **Turn on the sign-in for web addresses:** `boxd manage defaults set proxy-auth on`. Else anybody can open a dev server in a machine at `https://NAME.boxd.sh`, whatever `egress` says. `burst` asks before a wave and before each create, and refuses with `proxy_auth_off`.
- Every machine is shared with the org. A private one would be invisible to the key of a reaper, and "not found" would look like "deleted".
- `region` is optional. Without it, machines go to the home region of the org. `burst reap` asks every region where the org can have machines. It fails when boxd counts some in a region that it can't ask.
- `egress` takes at most 256 hosts, `*.` wildcards, addresses and ranges. `"deny_egress": true` closes the network. Without either, the network is open.
- Sizes are 2 vCPU with 8 GiB, 4 with 16 and 8 with 32. That is twice the memory of most clouds here. A large one may need a grant from boxd.
- boxd deletes a machine at the deadline by itself, in any state. The longest TTL is 23h50m.
- `burst` turns the idle suspend off. It can't turn off a hibernation that the cluster sets, so it refuses a machine that would hibernate before its deadline. On `boxd.sh` that is 4 hours, so use `--ttl 3h50m` or less.
- An ID holds its region, such as `fra/vm_1`. Reports drop the slash and show `fravm_1`. The leases keep the exact ID.
- Set `base_url` in the account for a cluster of your own, such as `"base_url": "https://boxd.example.com"`. The port is 9443 unless you name one. The key only goes to that host and to hosts below it, always over HTTPS and never through a proxy. The certificate must be one that this machine trusts. `burst doctor` compares the clock with your cluster then, never with boxd.sh.
- An older cluster that doesn't take API keys directly answers with `key_not_direct`.
- A cluster can leave out whose key it is when `burst` asks for its regions. Then `account_id` must be in the list of orgs that the key sees, also for a cleanup. Else "not found" proves nothing, and the sandbox counts as alive.

## E2B (experimental build)

A normal `burst` doesn't know E2B and answers `provider "e2b" is unknown`. Build your own to try it:

```bash
go build -tags experimental_adapters -o burst ./cmd/burst
```

**Verified live 2027-01-01** with the custom template `burst-base` (the E2B base image and Git, 2 vCPUs, 4096 MiB, `--size small`). `TestLiveConformance` passed with the network open, with `deny_egress`, and with `egress` and `dns`. `burst run`, `burst apply`, `burst up`, `burst down`, `burst wave`, `burst collect` after a killed `burst`, `burst reap` and `burst reap --stateless` passed too. `burst reap --stateless` also deleted an expired session from a second host with an empty state directory.

The automated `Sealed` check of the network isn't wired for E2B. Jobs started by hand gave this result for two public sites: the open network reached both, `deny_egress` reached none, and `egress` with `dns` reached only the listed one.

Not tested live: the sizes `medium` and `large`, and the deletion by E2B itself at the deadline.

| | |
|---|---|
| Keys | <https://console.e2b.dev/?tab=keys> |
| Bill and limits | <https://console.e2b.dev/?tab=billing> and <https://console.e2b.dev/?tab=limits> |
| `account_id` | A name that you choose. Use the same one on every host, because it's part of the proof on each sandbox. `burst` can't compare it with E2B |
| Mode A and B | One kind of key. It can do everything in the team |

```json
{ "account": "e2b-main", "max_live": 10, "options": { "template": "burst-base", "egress": ["registry.npmjs.org"], "dns": ["8.8.8.8"] } }
```

- Keys have no scopes, so a Mode B host could also create sandboxes. Give `burst` a team of its own with a spending limit. That limit is the real cap.
- **Don't swap the key for one of another team.** E2B then answers "not found" for each old sandbox, and `burst` takes that for the proof that it's deleted.
- `template` is required to run jobs. It takes the ID or the name of a template. A host that only reaps needs none.
- A sandbox inherits the size of its template, so build one template for each `--size`. A resizable template serves only the size of its build. `burst doctor` checks that the two match.
- The template needs envd 0.12.0 or newer, the user `user` with the home `/home/user`, `bash` and `/bin/sh`. Build an old template again to get a new envd.
- `burst` starts short commands of its own in the sandbox, for example to unpack the source or to read the log. At the limit of such a command, E2B would end only one process. `burst` ends the whole process group, and that command gives `124`. This is not the exit code of your job, which the [guide](providers/e2b.md#limits) explains. A command that ends in time can leave a process running, such as a server that a hook starts. `burst` doesn't end it, so it goes on until the sandbox is deleted. Only after a job does `burst` end what is left in the process group of the job.
- A `SHELLOPTS` or `BASHOPTS` of the template doesn't reach your job.
- The network is open by default. `"deny_egress": true` closes it. `"egress"` takes domains, `*.domains`, IPv4 addresses and IPv4 ranges.
- A domain in `egress` also needs `dns`, one to ten IPv4 resolvers matching what the guest queries (e.g. `8.8.8.8`). E2B opens **all** traffic to these addresses, not only DNS. Without the list it would quietly open `8.8.8.8`, so `burst` refuses that.
- Nothing from outside reaches a sandbox. `burst` checks that, the network and the deadline before each command and each file. This costs one more request each time.
- E2B deletes a sandbox at its deadline by itself. One that somebody paused in the dashboard goes an hour after the pause.
- **The Hobby plan ends a sandbox after one hour.** Keep `--ttl` at `55m` or less there. A longer one fails at the first create, not in `burst doctor`, because the key can't read the plan.
- When the credits run out, a sandbox that runs can still cost money until its deadline.
- E2B counts only the running sandboxes of a list. If a proxy drops the word that more pages follow, `burst` sees missing running ones and deletes nothing. It can't notice a missing paused one.
- If E2B doesn't answer a create and shows the new sandbox in its list more than two seconds later, `burst` exits with `3` and keeps the lease open. Run `burst reap` to delete the sandbox. Until then it keeps its slot.

## Daytona (experimental build)

A normal `burst` doesn't contain Daytona and says how to build it in:

```bash
go install -tags experimental_adapters ./cmd/burst
```

Nobody has run it against the real Daytona yet. It was built from the public OpenAPI document `2.0.0-alpha.6` and the toolbox document at commit `869b57bf` of `daytona/clients`, and tested against a simulated cloud. The [guide](providers/daytona.md#what-is-unproven) lists each point that only a live test can settle. It is for Daytona v2 only.

| | |
|---|---|
| Keys | <https://app.daytona.com/dashboard/keys> |
| Bill | <https://app.daytona.com/dashboard/billing/wallet> |
| `account_id` | The ID of the project, a UUID in lower case |
| Mode A | `read:sandboxes`, `write:sandboxes`, `delete:sandboxes` and `read:limits`. Add `read:spending` to see the budget |
| Mode B | `read:sandboxes` and `delete:sandboxes` |

```json
{ "account": "daytona-main", "max_live": 2, "options": { "image": "img_...", "allow_domains": ["registry.npmjs.org"], "allow_uncapped_billing": true } }
```

- **Give `burst` a project of its own.** Everybody with `write:sandboxes` in a project can change labels, networks and deadlines.
- `burst` first asks Daytona whose key it has. This costs one more request per process and account. A key of another project would get "not found" for each old sandbox, so `burst` sends nothing else with it. It also refuses a key that Daytona copies to v0.
- No project key can read the wallet. `burst` shows a warning each time, and runs jobs only with `"allow_uncapped_billing": true`.
- A Mode A key needs all four rights also for `burst reap` on that host. Without `write:sandboxes` or `read:limits`, `burst` sends nothing else with it.
- **The network is closed by default.** A job only runs when Daytona says that exactly the rules of the profile are applied. `burst` reads them between two looks at the sandbox, and again before each token and each upload.
- Commands and files go to the toolbox with a token of one sandbox. It is good for at most five minutes and for nothing else. The project key never goes there.
- A sandbox has 1, 2 or 4 cores with 4, 8 or 16 GiB, and 10 GiB of disk. One core is 2 vCPU. `burst` sets the limits to the same numbers, so nothing above them is billed.
- Daytona stops waiting for a free machine after two minutes, and deletes a sandbox by itself at its deadline. The deadline must be 0 to 10 minutes after the expiry of the lease, or no job starts.
- Only the record of the sandbox with the status `deleted` proves a deletion. A 404 never does. When the record is gone before `burst` has seen it, the lease stays open and `burst` exits with `3`.
- A search can miss a new sandbox for some seconds. When a create gets no answer and the search doesn't show the sandbox, `burst` exits with `3` and keeps the slot until `burst reap` finds it.
