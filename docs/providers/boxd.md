# boxd

Run `burst` jobs on `boxd.sh` or on your own boxd cluster. You do not need a template.

| | |
|---|---|
| Status | Verified live 2026-12-31 with `-tags experimental_adapters`. See [status.md](../status.md) |
| Build | Experimental. A normal `burst` does not contain boxd |
| At the deadline | boxd deletes the sandbox, in any state |
| Longest TTL | `23h50m`, but `3h50m` on `boxd.sh`. See [Limits](#limits) |
| Keys and bill | <https://app.boxd.sh> |

## Set up

You need Go 1.27 or newer, the `boxd` CLI and a config from `burst init`.

1. Build `burst` with the tag in a clone of this repo. Then check that `command -v burst` shows the new file.

   ```bash
   go install -tags experimental_adapters ./cmd/burst
   ```

2. Make a boxd org for `burst` only. Remove every variable and secret from the org and from your own account. `boxd env list` shows what is left, and `burst doctor` checks it again.

3. Select that org in the `boxd` CLI and turn on the sign-in for its web addresses. `burst` refuses to run without it.

   ```bash
   boxd manage defaults set proxy-auth on
   ```

4. Create a member key for that org. It starts with `bxd_`. Replace `YOUR_ORG` with the org name.

   ```bash
   (umask 077; boxd auth keys create burst-run --org YOUR_ORG > ~/.config/burst/secrets/boxd.key)
   ```

5. Open `~/.config/burst/config.json`. Replace the empty `accounts`, `profiles` and `order` keys. `account_id` is the org ID. The org name does not work.

   ```json
   "accounts": {
     "boxd-main": { "provider": "boxd", "account_id": "YOUR_ORG_ID", "key_file": "secrets/boxd.key", "max_live": 4 }
   },
   "profiles": {
     "boxd": { "account": "boxd-main", "options": {} }
   },
   "order": ["boxd"]
   ```

6. Check the account, then run a small job in a Git repo. The job costs money.

   ```bash
   burst doctor
   burst run --size s --no-patch -- uname -a
   ```

A Mode B host can use a key of any member or a key of the org itself.

## Run an agent with a secret

An agent such as Claude Code needs a model key. boxd can keep the key and give the sandbox a placeholder that starts with `bxds_`. It puts the real key into the headers of HTTPS requests to the hosts of the secret.

1. Make a second boxd org for agents, and turn on `proxy-auth` there too. A profile without secrets refuses to run in an org that has one.

2. Create a key for that org as an owner or admin. No other key can list an `unattached` secret. Replace `YOUR_AGENT_ORG` with the org name.

   ```bash
   (umask 077; boxd auth keys create burst-agents --org YOUR_AGENT_ORG > ~/.config/burst/secrets/boxd-agents.key)
   ```

3. Make the secret in the console at <https://app.boxd.sh>. `boxd` 0.3.14 can't set the scope `unattached`.

   | Field | Value |
   |---|---|
   | Scope | `unattached` |
   | Replace in | `headers` only. The default also has the URL and the body |

   | Secret | Domains |
   |---|---|
   | `ANTHROPIC_API_KEY` | `api.anthropic.com` |
   | `OPENAI_API_KEY` | `api.openai.com` |
   | `GH_TOKEN` | `api.github.com`, `github.com` |

   Use a model key with a low spending limit. Use a GitHub token for one repo.

4. Replace the `accounts`, `profiles` and `order` keys again. The second account is the agent org. `egress` must name every domain of every secret.

   ```json
   "accounts": {
     "boxd-main": { "provider": "boxd", "account_id": "YOUR_ORG_ID", "key_file": "secrets/boxd.key", "max_live": 4 },
     "boxd-agents": { "provider": "boxd", "account_id": "YOUR_AGENT_ORG_ID", "key_file": "secrets/boxd-agents.key", "max_live": 4 }
   },
   "profiles": {
     "boxd": { "account": "boxd-main", "options": {} },
     "boxd-claude": {
       "account": "boxd-agents",
       "options": {
         "egress": ["api.anthropic.com", "registry.npmjs.org"],
         "allow_host_bound_secrets": ["ANTHROPIC_API_KEY"]
       }
     }
   },
   "order": ["boxd", "boxd-claude"]
   ```

5. Name the profile in each run. `burst` never picks it by itself.

   ```bash
   burst doctor
   burst run --profile boxd-claude -- claude -p "Fix the failing test"
   ```

`burst` checks the secrets before a wave, before each create and before the first command in a sandbox. It refuses to go on when:

- The org has a secret that the profile does not name, or lacks one that it names.
- The org or your account has a variable.
- A secret has another scope, a wildcard, a domain outside `egress`, or `replace_in` with more than `headers`.

A change after the first command is not seen until the next sandbox. A patch that contains a placeholder is rejected.

An agent can use the key for any request to its hosts while it runs. It can't read the key.

## Use your own cluster

Add `base_url` to the account. The port is 9443 unless you name one.

```json
"boxd-main": { "provider": "boxd", "account_id": "YOUR_ORG_ID", "key_file": "secrets/boxd.key", "max_live": 4, "base_url": "https://boxd.example.com" }
```

This machine must trust the certificate of the cluster. `burst` sends the key only to that host and the hosts below it.

## Limits

- boxd puts every variable of the org and of the member into each sandbox. `burst` refuses to run when it finds one. Only the secrets in `allow_host_bound_secrets` are allowed.
- `allow_host_bound_secrets` takes up to 8 names that end in `_KEY`, `_TOKEN` or `_SECRET`. A name has up to 64 characters: capital letters, digits and underscores. It needs `egress` and does not work with `deny_egress`.
- Each sandbox has a public address, `https://NAME.boxd.sh`. It finds a dev server on a usual port by itself, also when `egress` is closed. With `proxy-auth` on, a visitor must sign in. `burst` asks for this setting before a wave and before each create. When it is off or unclear, `burst` stops with `proxy_auth_off` or the fault of boxd and makes no sandbox.
- `boxd.sh` hibernates a sandbox after 4 hours without traffic. `burst` can't change that, so it deletes a sandbox that could hibernate before its deadline. Use `--ttl 3h50m` or less.
- The network is open by default. Set `egress` to a list of allowed hosts, or set `"deny_egress": true`.
- `region` is optional, such as `"fra"`. The default is the home region of the org.
- Sizes are 2 vCPU with 8 GiB, 4 with 16, and 8 with 32.
- Every sandbox is shared with the org, so that a reaper key can see it.
