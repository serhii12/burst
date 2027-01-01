# Boat

Run `burst` jobs on Boat with the stock image, or fork your own template.

| | |
|---|---|
| Status | Verified live 2026-12-31. See [status.md](../status.md) |
| Build | Default |
| At the deadline | Boat stops the sandbox and erases its disk. The disk of a fork stays. The reaper deletes the rest |
| Longest TTL | `24h` |
| Dashboard | <https://boat.dev/dashboard> |
| Key actions | <https://docs.boat.dev/api-keys/scopes> |

## Set up

You need the `boat` CLI, `jq` and a config from `burst init`.

1. Make a Boat organization for `burst` only. Run `boat org list` and copy its `team_...` ID.

2. Create the Mode A key. Replace `team_YOUR_ID`.

   ```bash
   (umask 077; boat --org team_YOUR_ID api-key create burst-run --ttl 90d --json \
     --actions account.read,sandbox.create,sandbox.read,sandbox.delete,exec,file.read,file.write \
     | jq -r '.secret' > ~/.config/burst/secrets/boat.key)
   ```

3. Open `~/.config/burst/config.json`. Replace the empty `accounts`, `profiles` and `order` keys.

   ```json
   "accounts": {
     "boat-main": { "provider": "boat", "account_id": "team_YOUR_ID", "key_file": "secrets/boat.key", "max_live": 5 }
   },
   "profiles": {
     "boat": { "account": "boat-main", "options": { "org": "team_YOUR_ID" } }
   },
   "order": ["boat"]
   ```

4. Check the account. This step creates no sandbox.

   ```bash
   burst doctor
   ```

5. Go to a Git repo and run a small job. This step costs money.

   ```bash
   burst run --size s --no-patch -- uname -a
   ```

For a personal account, set `account_id` to your account ID and leave out `org`.

## Fork a golden template

A template is a stopped sandbox with your tools in it. Each job gets a fork of it. This works on the $20 plan.

1. Make a sandbox without your logins. Install your tools in it, then stop it. Replace `bx_YOUR_ID` with its ID.

   ```bash
   boat --org team_YOUR_ID new --no-env --no-auto-stop
   boat --org team_YOUR_ID stop bx_YOUR_ID
   ```

2. Make the Mode A key again, and add `sandbox.fork` to its actions.

3. Set `fork_of` in the profile, and put the same ID in `protected_ids` of the account. Without that, `burst` exits with `4`.

   ```json
   "accounts": {
     "boat-main": { "provider": "boat", "account_id": "team_YOUR_ID", "key_file": "secrets/boat.key", "max_live": 5, "protected_ids": ["bx_YOUR_ID"] }
   },
   "profiles": {
     "boat": { "account": "boat-main", "options": { "org": "team_YOUR_ID", "fork_of": "bx_YOUR_ID" } }
   }
   ```

4. Copy `protected_ids` to the config of each Mode B host.

5. Run `burst doctor`. It checks the template and creates no sandbox.

- The template must be stopped, have snapshots on and have no `burst.*` label. A sandbox that `burst` made has snapshots off.
- A fork gets no variables, labels or logins of the template. `burst` runs nothing in it before Boat confirms that.
- Without network options in the profile, the template must have an open network. With them, the fork gets the rules of the profile.
- Boat can delete the disk of a stopped sandbox after 14 days. `burst doctor` warns 3 days before. Resume and stop the template to keep it.
- Boat keeps the disk of a stopped fork too, unless snapshots are off for the whole account. Run `burst reap` to delete it. `burst doctor` warns about this.
- `fork_of` and `from` exclude each other. An empty or `null` `fork_of` is an error, so leave it out to use the stock image.

## Use your AI subscriptions

An agent can use the Claude, ChatGPT or Kimi subscription that is connected to your Boat account. This works on the $20 plan. Boat renews the logins. `burst` copies no login from your computer. This part is tested against a simulated Boat only.

**Each sandbox then holds your real logins.** Every job in it can read them. Below the $500 plan it can also send them anywhere. Use this only for repos and tickets that you trust.

1. Connect the subscription in the Boat dashboard. Use a credential profile with no custom APIs, because Boat passes those too.

2. Make a Boat environment for `burst` only.

   ```bash
   boat --org team_YOUR_ID env new burst-agents --safe-for-third-parties false
   boat --org team_YOUR_ID env set burst-agents --agents-credentials true --github false --secrets false --boat-credentials false
   ```

3. Make the Mode A key again, and add `environment.read` to its actions.

4. Add a profile.

   ```json
   "boat-agents": {
     "account": "boat-main",
     "options": { "org": "team_YOUR_ID", "allow_provider_agents": "login", "environment": "burst-agents" }
   }
   ```

   Add `boat-agents` to `order` too.

5. Name the profile in each run. `burst` never picks it by itself, and never mixes it with other profiles.

   ```bash
   burst doctor
   burst run --profile boat-agents -- claude -p "Fix the failing test"
   ```

- `burst` reads the environment before a wave and before each create. It never changes it. It refuses one with other settings than above, or with variables, secret files, repositories or the AI proxy.
- A later `burst collect` reads the environment again. So does a run after a failed check. If you changed the environment since the start of a sandbox, `burst` can't check its old version. It then brings nothing home and deletes the sandbox.
- Before the upload, `burst` looks for a login of Claude Code, Codex or Kimi Code in the sandbox, and waits up to 10 seconds for it. Other logins alone are not enough.
- `burst` refuses a sandbox with a paid key such as `ANTHROPIC_API_KEY`, because an agent would use and bill that key first. It also refuses an `--env-file` with such a key, or with a GitHub login if `allow_github` is off.
- In the output, `burst` replaces each line that has a known token with `[redacted: ...]`. It does the same with each line of 64 KiB or more. It rejects a patch that has a token. It doesn't find a token that a job prints in another form. It doesn't search reports.
- `"allow_github": true` also gives each sandbox your GitHub token. The environment must then have `--github true`. Without the option, `burst` refuses such an environment and each sandbox with a GitHub login.
- With `fork_of`, make the template with `boat new --environment burst-agents`, and not with `--no-env`. Boat never gives a login to a fork of a `--no-env` sandbox. The template must have no variables of its own.
- `allow_provider_agents` takes only `"login"`. `environment` and `allow_github` need it.

## Add a reaper key

A Mode B host needs only `sandbox.read` and `sandbox.delete`:

```bash
boat --org team_YOUR_ID api-key create burst-reap --ttl 90d --actions sandbox.read,sandbox.delete
```

Do not use the `ci` preset. It has `sandbox.delete-own`, which deletes only the sandboxes that the same key made. The reaper would leave all others.

## Limits

- `from` starts a sandbox from a saved snapshot. It needs the $100 plan and the key action `snapshot.read`.
- `--size l` needs the $100 plan.
- `egress`, `deny_egress` and `inbound` need the $500 plan and the key action `network.write`.
- Each sandbox has an `ASCII_TOKEN` from Boat that can open its own ports. `burst` removes it from the environment of a job. A job can still read it in `~/.bashrc`, so `burst` replaces the value of each `ASCII_TOKEN=...`, also in JSON or YAML, in the output with `[redacted]`, and rejects a patch that has one. It doesn't find a token that a job prints in another form. `"inbound": "boat-only"` stops its use.
- Boat limits starts per minute, hour and day. `burst` reads these limits and waits.
- A deletion can take hours. `burst reap` shows it as `pending` and exits with `3` until it is done.
