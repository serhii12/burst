# Agent37

Run `burst` jobs on Agent37 VMs with the template `agent37-ubuntu`. The network is closed until you open it.

| | |
|---|---|
| Status | Simulated (vendor docs, no OpenAPI file). Nobody has run it on a real account yet |
| Build | Default |
| At the deadline | Nothing. Agent37 deletes a sandbox about 60 minutes after it falls asleep |
| Longest TTL | `24h` |
| Keys | <https://www.agent37.com/dashboard/cloud/api-keys> |
| Bill | <https://www.agent37.com/dashboard/cloud/billing> |
| VM docs | <https://www.agent37.com/docs/agents-api/vm-instances> |

## Set up

You need a config from `burst init`.

1. Make an Agent37 workspace for `burst` only. Turn automatic top-up off on the billing page.

2. Create a key. Agent37 keys have no scopes, so this key can do everything in the workspace.

3. Save the key. Run this command, paste the key, press Enter, then press Ctrl-D.

   ```bash
   (umask 077; cat > ~/.config/burst/secrets/agent37.key)
   ```

4. Open `~/.config/burst/config.json`. Replace the empty `accounts`, `profiles` and `order` keys. `account_id` is a name that you choose. Use the same name on every host.

   ```json
   "accounts": {
     "agent37-main": { "provider": "agent37", "account_id": "agent37-burst", "key_file": "secrets/agent37.key", "max_live": 3 }
   },
   "profiles": {
     "agent37": {
       "account": "agent37-main",
       "options": { "type": "vm", "region": "us", "template": "agent37-ubuntu", "allow": ["registry.npmjs.org"] }
     }
   },
   "order": ["agent37"]
   ```

5. Check the account, then run a small job in a Git repo. The job costs money.

   ```bash
   burst doctor
   burst run --size s --no-patch -- uname -a
   ```

## Open the network

The default is `"network": "deny-all"`. DNS is off too, so `pnpm i` and `uv sync` fail. The `allow` list in step 4 opens one host. To open everything, replace `allow` with `"network": "allow-all"`. Domain rules cover port 443 and IPv4 only.

## Protect a reaper key

A Mode B host uses the same kind of key. Set an IP allowlist and an expiry date for it in the dashboard. A busy sandbox has no deadline at Agent37, so [schedule the reaper](../../README.md#clean-up-with-the-reaper).

## Limits

- `burst` refuses the account when automatic top-up is on or unclear. A new workspace reports `null`, which is unclear. Set `"allow_auto_top_up": true` to accept the risk.
- `region` is `us`, `us-east`, `us-west`, `eu` or `ap-south`.
- `"type": "performance"` needs your own template.
- Agent37 limits the RAM of all awake sandboxes. `burst` keeps 2 GiB free. A large sandbox uses 32 GiB.
- A small sandbox has at most 60 GB of disk.
