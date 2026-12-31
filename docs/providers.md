# The four clouds

What you need from each cloud, where to click, and what will surprise you. Checked against the live docs on 2026-12-31. Start with the [README](../README.md).

Give each cloud a project or workspace that does nothing but burst, with a hard spending cap. That cap is your real limit.

Two kinds of host need keys:

- **Mode A** runs jobs. Its key creates, runs, copies and deletes.
- **Mode B** only reaps. The user `burst-ctl` holds a second key that lists and deletes.

`burst doctor` checks a Mode A host. `burst doctor --reaper` checks a Mode B host. It only proves that a key can list. A missing delete permission shows at the first real delete.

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

## Heaven

| | |
|---|---|
| Projects | <https://heaven.dev/projects> |
| Keys | <https://heaven.dev/docs/keys> |
| Bill and caps | <https://heaven.dev/docs/spending> |
| `account_id` | The project UUID. It's in the URL as `?project=<uuid>`, and in `GET /v2/project` |
| Mode A | `create`, `idle`, `pause`, `status`, `exec`, `result`, `files`, `delete`. Add `fork` for a snapshot |
| Mode B | `status` and `delete` |

- `idle` and `pause` look odd, but each create sets an idle timeout, and that needs both. `result` reads any command that takes longer than 20 seconds.
- Two more are nice to have. `wallet` lets `burst doctor` show the money that is left. `cancel` takes a machine out of the queue before it costs anything.
- A snapshot brings its own size, template and outbound rule. Leave those options out.
- Heaven stops a machine at the deadline but never deletes it. Keep a reaper running.

## Boat

| | |
|---|---|
| Dashboard | <https://boat.dev/dashboard> |
| Keys | `boat api-key create`, scopes at <https://docs.boat.dev/api-keys/scopes> |
| Bill | `boat billing` |
| `account_id` | For an organization, the `team_...` ID from `boat org list`. Set the same value as `org` in the options. For a personal account, your account ID, and no `org` |
| Mode A | Create, read, run, files and delete on sandboxes, plus `account.read` |
| Mode B | `sandbox.read` and `sandbox.delete` |

- **Don't use the `ci` preset for Mode B.** It has `sandbox.delete-own`, so it can't delete what the key of `agent` made. Your reaper would look fine and clean nothing.
- `from` (a saved snapshot) and `--size l` need the $100 plan. `egress`, `deny_egress` and `inbound` need the $500 plan.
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

## E2B (experimental build)

A normal `burst` doesn't know E2B and answers `provider "e2b" is unknown`. Build your own to try it:

```bash
go build -tags experimental_adapters -o burst ./cmd/burst
```

Nobody has run it against the real E2B yet. It was built from the public E2B documents at commit `3b5bddd7` and tested against a simulated cloud.

| | |
|---|---|
| Keys | <https://console.e2b.dev/?tab=keys> |
| Bill and limits | <https://console.e2b.dev/?tab=billing> and <https://console.e2b.dev/?tab=limits> |
| `account_id` | A name that you choose. Use the same one on every host, because it's part of the proof on each sandbox. `burst` can't compare it with E2B |
| Mode A and B | One kind of key. It can do everything in the team |

```json
{ "account": "e2b-main", "max_live": 10, "options": { "template": "burst-base", "egress": ["registry.npmjs.org"], "dns": ["9.9.9.9"] } }
```

- Keys have no scopes, so a Mode B host could also create sandboxes. Give `burst` a team of its own with a spending limit. That limit is the real cap.
- **Don't swap the key for one of another team.** E2B then answers "not found" for each old sandbox, and `burst` takes that for the proof that it's deleted.
- `template` is required to run jobs. It takes the ID or the name of a template. A host that only reaps needs none.
- Build the template so that it can grow to the sizes that you use, up to 8 vCPUs and 16 GiB for `large`. Memory grows in steps of 128 MiB. A template of a fixed size only takes the one `--size` that matches it. `burst doctor` compares the two.
- The template needs envd 0.12.0 or newer, the user `user` with the home `/home/user`, and `/bin/sh`. Build an old template again to get a new envd.
- The network is open by default. `"deny_egress": true` closes it. `"egress"` takes domains, `*.domains`, IPv4 addresses and IPv4 ranges.
- A domain in `egress` also needs `dns`, one to ten IPv4 resolvers. E2B opens **all** traffic to these addresses, not only DNS. Without the list it would quietly open `8.8.8.8`, so `burst` refuses that.
- Nothing from outside reaches a sandbox. `burst` checks that, the network and the deadline before each command and each file. This costs one more request each time.
- E2B deletes a sandbox at its deadline by itself. One that somebody paused in the dashboard goes an hour after the pause.
- **The Hobby plan ends a sandbox after one hour.** Keep `--ttl` at `55m` or less there. A longer one fails at the first create, not in `burst doctor`, because the key can't read the plan.
- When the credits run out, a sandbox that runs can still cost money until its deadline.
- E2B counts only the running sandboxes of a list. If a proxy drops the word that more pages follow, `burst` sees missing running ones and deletes nothing. It can't notice a missing paused one.
- If E2B doesn't answer a create and shows the new sandbox in its list more than two seconds later, `burst` takes it for never made. It then runs until its deadline or until the next `burst reap` after its expiry.
