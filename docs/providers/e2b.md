# E2B

Run `burst` jobs on E2B with a template that you build. The Hobby plan ends each sandbox after one hour.

| | |
|---|---|
| Status | Verified live 2027-01-01 with `-tags experimental_adapters` and the template `burst-base` of step 3, not with a stock image. See [status.md](../status.md) |
| Build | Experimental. A normal `burst` answers `provider "e2b" is unknown` |
| At the deadline | E2B deletes the sandbox |
| Longest TTL | `55m` on Hobby. `burst` accepts up to `23h50m` |
| Keys and bill | <https://console.e2b.dev/?tab=keys> and <https://console.e2b.dev/?tab=billing> |

## Set up

You need Go 1.27 or newer, Node and a config from `burst init`.

1. Build `burst` with the tag in a clone of this repo. Then check that `command -v burst` shows the new file.

   ```bash
   go install -tags experimental_adapters ./cmd/burst
   ```

2. Make an E2B team for `burst` only, set a spending limit and create a key. Run this command, paste the key, press Enter, then press Ctrl-D.

   ```bash
   (umask 077; cat > ~/.config/burst/secrets/e2b.key)
   ```

3. Save this file as `build.mjs` in an empty directory. It builds a fixed template with 2 vCPU and 4 GiB.

   ```js
   import { Template, defaultBuildLogger } from "e2b";

   const template = Template().fromBaseImage().aptInstall(["git"]);
   await Template.build(template, "burst-base", { cpuCount: 2, memoryMB: 4096, onBuildLogs: defaultBuildLogger() });
   ```

   ```bash
   npm install e2b
   E2B_API_KEY="$(cat ~/.config/burst/secrets/e2b.key)" node build.mjs
   ```

4. Open `~/.config/burst/config.json`. Replace the empty `accounts`, `profiles` and `order` keys. `account_id` is a name that you choose. Use the same name on every host.

   ```json
   "defaults": { "size": "small" },
   "accounts": {
     "e2b-main": { "provider": "e2b", "account_id": "e2b-burst", "key_file": "secrets/e2b.key", "max_live": 8, "starts_per_min": 30 }
   },
   "profiles": {
     "e2b": { "account": "e2b-main", "options": { "template": "burst-base", "egress": ["registry.npmjs.org"], "dns": ["8.8.8.8"] } }
   },
   "order": ["e2b"]
   ```

5. Check the account and the template, then run a small job in a Git repo. The job costs money.

   ```bash
   burst doctor
   burst run --no-patch -- echo "Hello from E2B"
   ```

## Limits

- Keep `--ttl` at `55m` or less on Hobby. `burst doctor` cannot read the plan, so a longer TTL fails at the first create.
- A sandbox has the size of its template. Build one template for each `--size` that you use.
- Your own template needs `bash`, `/bin/sh` and Git.
- A job that runs over `--timeout` shows the exit code `124`, or `137` if the template has GNU `timeout` and the job ignores TERM until it is killed five seconds later. `burst` itself then exits with `1`, as for each failed job.
- A domain in `egress` needs `dns`. List the IPv4 resolvers that the sandbox queries, such as `8.8.8.8`. E2B opens all traffic to these addresses.
- The network is open without `egress`. Set `"deny_egress": true` to close it.
- Keys have no scopes, so a Mode B key can create sandboxes too.
- Do not replace the key with a key of another team. E2B then answers "not found" for old sandboxes, and `burst` records them as deleted.
