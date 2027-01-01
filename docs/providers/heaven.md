# Heaven

Run `burst` jobs on Heaven with the stock image or with your own snapshot.

| | |
|---|---|
| Status | Verified live 2027-01-01 (stock image, default outbound) |
| Build | Default |
| At the deadline | Heaven stops the sandbox. The reaper deletes it |
| Longest TTL | `24h` |
| Projects | <https://heaven.dev/projects> |
| Keys | <https://heaven.dev/docs/keys> |
| Bill and caps | <https://heaven.dev/docs/spending> |

## Set up

You need a config from `burst init`.

1. Make a Heaven project for `burst` only and set a spending cap. Copy the **Project ID** UUID from the project's General page (or run `hvn project list`).

2. Create a Full access key in that project. If custom permissions are available, select these eight permissions:

   `create`, `idle`, `pause`, `status`, `exec`, `result`, `files`, `delete`

3. Save the key. Run this command, paste the key, press Enter, then press Ctrl-D.

   ```bash
   (umask 077; cat > ~/.config/burst/secrets/heaven.key)
   ```

4. Open `~/.config/burst/config.json`. Replace the empty `accounts`, `profiles` and `order` keys.

   ```json
   "accounts": {
     "heaven-main": { "provider": "heaven", "account_id": "00000000-0000-0000-0000-000000000000", "key_file": "secrets/heaven.key", "max_live": 5 }
   },
   "profiles": {
     "heaven": { "account": "heaven-main", "options": {} }
   },
   "order": ["heaven"]
   ```

5. Check the account, then run a small job in a Git repo. The job costs money.

   ```bash
   burst doctor
   burst run --size s --no-patch -- uname -a
   ```

## Add a reaper key

A Mode B host needs `status` and `delete`. If the dashboard offers only Full access and Read-only keys, use a dedicated project with a spending cap and key expiry. Heaven never deletes a sandbox by itself, so [schedule the reaper](../../README.md#clean-up-with-the-reaper).

## Use a snapshot

Add the permission `fork` to the Mode A key (included in Full access). Then name the snapshot in the profile:

```json
"heaven": { "account": "heaven-main", "options": { "snapshot": "burst-node22" } }
```

A snapshot has its own size, template, outbound rule and saved credentials. Do not set `template`, `template_digest` or `outbound` with it. A deleted snapshot name cannot be reused, so include a date in the name.

## Limits

- `idle` and `pause` are required because each create sets a 10-minute idle timeout. Detached jobs stay active while `burst` polls, but if your host sleeps for 10 minutes, Heaven pauses the sandbox and `burst` marks the job lost.
- `result` is required because `burst` reads commands that take longer than 20 seconds.
- The permission `wallet` is optional and available only on owner keys. It lets `burst doctor` show the money that is left.
- The permission `cancel` is optional. It removes a queued sandbox before it costs money.
- `outbound` is `"off"` or `"domains:..."` (ports 80 and 443 only). Omitting `outbound` uses the project's outbound setting. Heaven does not report the rule back, so `burst` cannot check it.
- Jobs that need Docker immediately after boot should set `"wait_docker": true`.
