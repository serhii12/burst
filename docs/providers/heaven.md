# Heaven

Run `burst` jobs on Heaven with the stock image or with your own snapshot.

| | |
|---|---|
| Status | Simulated (OpenAPI pinned 2026-12-31). Nobody has run it on a real account yet |
| Build | Default |
| At the deadline | Heaven stops the sandbox. The reaper deletes it |
| Longest TTL | `24h` |
| Projects | <https://heaven.dev/projects> |
| Keys | <https://heaven.dev/docs/keys> |
| Bill and caps | <https://heaven.dev/docs/spending> |

## Set up

You need a config from `burst init`.

1. Make a Heaven project for `burst` only and set a spending cap. Copy the project UUID from `?project=<uuid>` in the URL.

2. Create a key in that project with these eight permissions:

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

A Mode B host needs only `status` and `delete`. Heaven never deletes a sandbox by itself, so [schedule the reaper](../../README.md#clean-up-with-the-reaper).

## Use a snapshot

Add the permission `fork` to the Mode A key. Then name the snapshot in the profile:

```json
"heaven": { "account": "heaven-main", "options": { "snapshot": "burst-node22" } }
```

A snapshot has its own size, template and outbound rule. Do not set `template`, `template_digest` or `outbound` with it.

## Limits

- `idle` and `pause` are required because each create sets an idle timeout.
- `result` is required because `burst` reads commands that take longer than 20 seconds.
- The permission `wallet` is optional. It lets `burst doctor` show the money that is left.
- The permission `cancel` is optional. It removes a queued sandbox before it costs money.
- `outbound` is `"off"` or `"domains:..."`. Heaven does not report the rule back, so `burst` cannot check it.
