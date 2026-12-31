# Boat

Run `burst` jobs on Boat with the stock image. You do not need a template.

| | |
|---|---|
| Status | Verified live 2026-12-31. See [status.md](../status.md) |
| Build | Default |
| At the deadline | Boat stops the sandbox and erases its disk. The reaper deletes the record |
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
- Boat limits starts per minute, hour and day. `burst` reads these limits and waits.
- A deletion can take hours. `burst reap` shows it as `pending` and exits with `3` until it is done.
