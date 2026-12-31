# InstaBox

Run `burst` jobs on InstaBox with the template `agent-browser`. InstaBox deletes each sandbox at its deadline by itself.

| | |
|---|---|
| Status | Simulated (OpenAPI pinned 2026-12-31). Nobody has run it on a real account yet |
| Build | Default |
| At the deadline | InstaBox deletes the sandbox, in any state |
| Longest TTL | `23h50m` |
| Keys | <https://dashboard.instabox.sh/api-keys> |
| Card and bill | <https://dashboard.instabox.sh/card> |

## Set up

You need a config from `burst init`.

1. Make an InstaBox workspace for `burst` only. Add a card. The Free plan needs one too.

2. Create a key in that workspace. It must create machines, run commands, copy files and delete machines.

3. Save the key. Run the first command, paste the key, press Enter, then press Ctrl-D. The second command shows the workspace ID.

   ```bash
   (umask 077; cat > ~/.config/burst/secrets/instabox.key)
   curl -H "X-API-Key: $(cat ~/.config/burst/secrets/instabox.key)" https://api.instabox.sh/v1/orgs
   ```

4. Open `~/.config/burst/config.json`. Replace the empty `accounts`, `profiles` and `order` keys.

   ```json
   "accounts": {
     "instabox-main": { "provider": "instabox", "account_id": "YOUR_WORKSPACE_ID", "key_file": "secrets/instabox.key", "max_live": 5 }
   },
   "profiles": {
     "instabox": { "account": "instabox-main", "options": { "template_id": "agent-browser" } }
   },
   "order": ["instabox"]
   ```

5. Check the account, then run a small job in a Git repo. The job costs money.

   ```bash
   burst doctor
   burst run --size s --no-patch -- uname -a
   ```

## Add a reaper key

A Mode B host needs only `machines:read` and `machines:delete`.

## Limits

- Set `template_id` or `snapshot_id`. `burst` refuses a profile with both or with neither.
- Do not use the template `ci`. Only GitHub Actions jobs can start it. Everyone else gets `403 template_job_only`.
- The template `universal` needs a paid plan.
- A snapshot has its own size, so `--size` has no effect.
- The Free plan pauses a quiet sandbox after 30 minutes.
- To limit the network, set `"restricted": true` with `allow_domains` or `allow_cidrs`. Write each entry once, in the spelling that InstaBox shows.
- `burst` deletes a sandbox when InstaBox does not report `"vault": false` or the exact network rules.
