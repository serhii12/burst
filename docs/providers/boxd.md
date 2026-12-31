# boxd

Run `burst` jobs on `boxd.sh` or on your own boxd cluster. You do not need a template.

| | |
|---|---|
| Status | Verified live 2026-12-31 with `-tags experimental_adapters`. See [status.md](../status.md) |
| Build | Experimental. A normal `burst` does not contain boxd |
| At the deadline | boxd deletes the sandbox, in any state |
| Longest TTL | `23h50m` |
| Keys and bill | <https://app.boxd.sh> |

## Set up

You need Go 1.27 or newer, the `boxd` CLI and a config from `burst init`.

1. Build `burst` with the tag in a clone of this repo. Then check that `command -v burst` shows the new file.

   ```bash
   go install -tags experimental_adapters ./cmd/burst
   ```

2. Make a boxd org for `burst` only. Remove every variable and secret from the org and from your own account. `boxd env list` shows what is left, and `burst doctor` checks it again.

3. Create a member key for that org. It starts with `bxd_`. Replace `YOUR_ORG` with the org name.

   ```bash
   (umask 077; boxd auth keys create burst-run --org YOUR_ORG > ~/.config/burst/secrets/boxd.key)
   ```

4. Open `~/.config/burst/config.json`. Replace the empty `accounts`, `profiles` and `order` keys. `account_id` is the org ID. The org name does not work.

   ```json
   "accounts": {
     "boxd-main": { "provider": "boxd", "account_id": "YOUR_ORG_ID", "key_file": "secrets/boxd.key", "max_live": 4 }
   },
   "profiles": {
     "boxd": { "account": "boxd-main", "options": {} }
   },
   "order": ["boxd"]
   ```

5. Check the account, then run a small job in a Git repo. The job costs money.

   ```bash
   burst doctor
   burst run --size s --no-patch -- uname -a
   ```

A Mode B host can use a key of any member or a key of the org itself.

## Use your own cluster

Add `base_url` to the account. The port is 9443 unless you name one.

```json
"boxd-main": { "provider": "boxd", "account_id": "YOUR_ORG_ID", "key_file": "secrets/boxd.key", "max_live": 4, "base_url": "https://boxd.example.com" }
```

This machine must trust the certificate of the cluster. `burst` sends the key only to that host and the hosts below it.

## Limits

- boxd puts every variable of the org and of the member into each sandbox. `burst` refuses to run when it finds one.
- The network is open by default. Set `egress` to a list of allowed hosts, or set `"deny_egress": true`.
- `region` is optional, such as `"fra"`. The default is the home region of the org.
- Sizes are 2 vCPU with 8 GiB, 4 with 16, and 8 with 32.
- Every sandbox is shared with the org, so that a reaper key can see it.
