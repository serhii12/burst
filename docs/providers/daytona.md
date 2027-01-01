# Daytona

Run `burst` jobs on Daytona v2 with an image that you build. Nobody has run it on a real account yet, so read [what is unproven](#what-is-unproven) first.

| | |
|---|---|
| Status | Simulated (OpenAPI `2.0.0-alpha.6`, pinned 2027-01-01) |
| Build | Experimental. A normal `burst` does not contain Daytona |
| At the deadline | Daytona deletes the sandbox, 2 to 10 minutes after the lease ends |
| Longest TTL | `23h50m`, or less when your organization has a lower limit |
| Keys and bill | <https://app.daytona.com/dashboard/keys> and <https://app.daytona.com/dashboard/billing/wallet> |
| Vendor docs | <https://www.daytona.com/docs> (v2). Daytona v0 does not work |

## Set up

You need Go 1.27 or newer, `curl`, `jq` and a config from `burst init`.

1. Build `burst` with the tag in a clone of this repo. Then check that `command -v burst` shows the new file.

   ```bash
   go install -tags experimental_adapters ./cmd/burst
   ```

2. Make a Daytona project for `burst` only. Do not use the project `default`, because Daytona copies its keys to v0. `burst` refuses such a key.

3. Turn off the automatic top-up of the wallet. A project key cannot read that setting, so `burst` cannot check it.

4. Create a key in the project with `read:sandboxes`, `write:sandboxes`, `delete:sandboxes` and `read:limits`. Run this command, paste the key, press Enter, then press Ctrl-D.

   ```bash
   (umask 077; cat > ~/.config/burst/secrets/daytona.key)
   ```

5. Save this file as `Dockerfile` in an empty directory. The documented tools of the base image do not include Git, and `burst` needs Git 2.30 or newer in the sandbox.

   ```dockerfile
   FROM debian:stable-slim
   RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home burst
   ```

6. Build the image. This needs a second key with `write:images` in `DAYTONA_IMAGE_KEY`. Look up the price of a build first. The reply has the `img_...` ID.

   ```bash
   jq -Rs '{name: "burst-git", dockerfile: .}' Dockerfile |
     curl -sS https://api.daytona.com/images -H "Authorization: Bearer $DAYTONA_IMAGE_KEY" -H 'Content-Type: application/json' -d @-
   ```

7. Open `~/.config/burst/config.json`. Replace the empty `accounts`, `profiles` and `order` keys. `account_id` is the ID of the project. Its name does not work.

   ```json
   "accounts": {
     "daytona-main": { "provider": "daytona", "account_id": "YOUR_PROJECT_ID", "key_file": "secrets/daytona.key", "max_live": 2, "http_per_min": 60 }
   },
   "profiles": {
     "daytona": { "account": "daytona-main", "options": { "image": "img_...", "allow_uncapped_billing": true } }
   },
   "order": ["daytona"]
   ```

8. Check the account, then run a small job in a Git repo. The job costs money.

   ```bash
   burst doctor
   burst run --size s --ttl 10m --no-patch -- uname -a
   ```

A Mode B host needs a key with `read:sandboxes` and `delete:sandboxes`, and no profile.

## Options

| Option | Meaning |
|---|---|
| `image` | Required to run jobs. The `img_...` ID of an image with Git, or a name with its digest such as `ghcr.io/you/burst-git@sha256:...`. `burst` refuses a name or a tag alone, because it can mean another image tomorrow |
| `region` | A region ID such as `us`. Without it, Daytona uses the default of the project |
| `network` | `"deny-all"` (the default) or `"allow-all"` |
| `allow_domains` | Hosts that stay open, such as `registry.npmjs.org`. Name each host, because `burst` refuses `*.example.com` and letters that are not ASCII |
| `passthrough_domains` | Entries of `allow_domains` whose TLS Daytona does not open. At least one entry of `allow_domains` must stay out of this list |
| `allow_cidrs` | IPv4 ranges that stay open. Needs `allow_domains`, which can be `[]` |
| `allow_uncapped_billing` | `true` says that you have checked the wallet yourself. `burst` runs no job without it |

## Limits

- The network is closed by default, so `pnpm install` fails until you add its registry to `allow_domains`.
- Daytona opens the TLS of each host in `allow_domains` and signs it with its own certificate. A tool with its own list of certificates fails. Put such a host into `passthrough_domains` too.
- Keep the clock of your machine right. When it is more than 2 minutes ahead, the deadline of each sandbox looks too early, and no job starts. When it is behind, even by a second, a token of Daytona looks longer than the 5 minutes that it may have, and no job starts either. `burst doctor` compares the clock.
- One source can have 32 MiB. A higher `max_source_bytes` has no effect.
- A budget of the project is no hard cap. Daytona checks it late and has a grace period. `burst doctor` shows it when the key has `read:spending`.
- `burst` refuses a sandbox that is a fork or an import, or that has an open port. A reaper shows an alert for a copy and does not delete it.
- Daytona keeps the record of a deleted sandbox for a while. After that it answers 404, and it gives the same answer for a wrong address. So `burst` takes no 404 as proof, and a deletion that was not confirmed in time stays open with exit code `3`.

## What is unproven

These points come from documents and a simulator. `burst` stops or keeps the lease open when one of them turns out to be different.

| Point | What `burst` does until a live test |
|---|---|
| The last page of a search has `"next_cursor": null` | Without that field the list fails, and a reaper deletes nothing |
| The 404 for a wrong address, a random ID, a sandbox of another project and an old deleted sandbox | Takes none of them as proof |
| How long a deleted sandbox stays readable, and what a second delete answers | Keeps the lease open when the record is gone too early |
| The status in the reply to a delete | Accepts only `deleting` and `deleted` |
| How many seconds a new sandbox is missing in a search | Keeps a create without an answer open, and starts no second one |
| A new key starts with `dtn_` | Looks for `dtn_` and 20 or more letters and digits in the source. It always finds your own key |
| The request limit, and whether commands count | Use `http_per_min` 60 or less |
| The user `burst` has no root rights and can write to its home | Checks the home before each job, but not the rights |
| The host of the toolbox in each region | Accepts only `https://api.daytona.com/toolbox` |
| How an open network reads back, as `null` or as rules | Accepts both |
| A closed network reads back with `"allow_domains": []` | Refuses the sandbox when it says `null` |
| `port_map` is empty for a sandbox without open ports | Refuses the sandbox when it is not empty or is missing |
| `idle_timeout_at` is `null` for a sandbox without an idle timer | Refuses the sandbox when the field is missing |
| The network policy always has `desired`, `applied`, `error`, `allow_domains` and `passthrough_domains` | Refuses the sandbox when one is missing |
| A background process lives on after its command, also for more than 11 minutes | Reports the job as lost when it is gone |
| Uploads of up to 32 MiB arrive in one piece | Compares the size after each upload |
| Daytona deletes a sandbox soon after its deadline, in any state | Needs the [reaper](../../README.md#clean-up-with-the-reaper) as for each provider |
| A low limit of the organization shortens a sandbox without an error | Compares the limit before the create, and the deadline before the job |
