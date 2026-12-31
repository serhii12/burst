# The four clouds, and an experimental one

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

## boxd (experimental)

**Nobody has run this Adapter against a live cluster yet.** It passes the same Conformance suite as the others, but only against a simulated cluster. An ordinary `burst` doesn't contain it. Build it in on purpose:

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
- Every machine is shared with the org. A private one would be invisible to the key of a reaper, and "not found" would look like "deleted".
- `region` is optional. Without it, machines go to the home region of the org. `burst reap` asks every region where the org can have machines. It fails when boxd counts some in a region that it can't ask.
- `egress` takes at most 256 hosts, `*.` wildcards, addresses and ranges. `"deny_egress": true` closes the network. Without either, the network is open.
- Sizes are 2 vCPU with 8 GiB, 4 with 16 and 8 with 32. That is twice the memory of most clouds here. A large one may need a grant from boxd.
- boxd deletes a machine at the deadline by itself, in any state. The longest TTL is 23h50m.
- `burst` turns the idle suspend off. It can't turn off a hibernation that the cluster sets, so it refuses a machine that would hibernate before its deadline. Use a shorter `--ttl` then.
- An ID holds its region, such as `fra/vm_1`. Reports drop the slash and show `fravm_1`. The leases keep the exact ID.
- Set `base_url` in the account for a cluster of your own, such as `"base_url": "https://boxd.example.com"`. The port is 9443 unless you name one. The key only goes to that host and to hosts below it, always over HTTPS and never through a proxy. The certificate must be one that this machine trusts. `burst doctor` compares the clock with your cluster then, never with boxd.sh.
- An older cluster that doesn't take API keys directly answers with `key_not_direct`.
- A cluster can leave out whose key it is when `burst` asks for its regions. Then `account_id` must be in the list of orgs that the key sees, also for a cleanup. Else "not found" proves nothing, and the sandbox counts as alive.
