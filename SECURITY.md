# Security

## Report a problem

Do not open a public issue for a security problem. Report it in private:

1. Open the **Security** tab of this repository on GitHub.
2. Choose **Report a vulnerability**.

Or go [straight to the form](https://github.com/serhii12/burst/security/advisories/new). You need a GitHub account.

Please say:

- what you found, and where
- how to make it happen
- what an attacker gains

Do not include real API keys, tokens, or personal data in the report.

## Supported versions

Fixes land on `main` and ship in the next tagged release (`v*`). Older tags are not backported.

## Install and upgrade

What you trust when you run `install.sh` or `burst upgrade`:

- **GitHub and this repo.** Both ask only `github.com` and follow at most one redirect, only to `release-assets.githubusercontent.com`. Any other target stops them.
- **`SHA256SUMS`.** The check is not optional. Without a hash tool the script stops. The digest is checked before anything is unpacked.
- **The old binary stays until the end.** The new one is complete on the disk before one rename puts it in place.

What that does not cover:

- `SHA256SUMS` sits next to the archives. It finds a damaged download. It can't help if somebody takes over the release itself. `gh attestation verify` can, because it proves which workflow built the file. It's a separate step that you have to run.
- `curl | sh` runs whatever `install.sh` on `main` says at that moment. Read it first, or take the archive from the release page and check it yourself.

Release tags match `v*`. A ruleset (`.github/rulesets/tags.json`) keeps them from being moved or deleted once the maintainer has imported it. In the release workflow, the job that runs code from this repo can't publish, and the job that publishes runs no code from this repo.

## The page of `burst ui`

`burst ui` is the only command that opens a port. It binds `127.0.0.1` or `::1`, runs in the foreground, and ends after 30 minutes without a reader.

- **It only reads.** Each route takes `GET` and `HEAD` and nothing else. So another page, such as the preview of an editor, may frame it.
- **The token is in the link.** It is new for each run. Whoever has the link and can reach your machine can read the logs of that wave.
- **Redaction is a net, not a proof.** The page hides the keys of your config and each line with a known form of token. A job can print a secret of another form.

## Sessions and hooks

`burst up` leaves a sandbox running on purpose. That changes what you trust:

- **It lives longer.** A job sandbox goes when its job ends. A session stays up to 24 hours, or 12 hours with agent logins. Somebody who gets into it has that much time.
- **Its network is the one of the profile.** `burst` opens nothing in it. A hook can, and a server that it starts is as public as your provider makes it.
- **A hook is code that you trust.** It comes only from the private config, never from the repo or the command line. It runs once, without root. Its output stays in the sandbox, because it could hold anything.
- **The scan of a hook is a net, not a proof.** `burst` refuses its own keys, login tokens and known forms of secrets in the command and in `env_file`. It can miss a secret of another form. Whoever can use the sandbox can read both.
- **The deletion rules stay the same.** `burst down` takes a lease or a name, never an ID of a cloud. It checks the signed labels, looks for a copy, and writes the deletion to the disk before it asks the cloud.

## What the checks hold

`AGENTS.md` lists the architectural and security invariants of this repository. Mechanical checks in `internal/archtest` and CI enforce:

- zero third-party Go dependencies (`go list -m all` has one module)
- no secret, environment-variable, or credential pass-through on the `provider.Provider` Seam
- source-export secret scanning before upload (`internal/source`)
- HMAC-signed ownership tags verified before deletion (`internal/provider`, `internal/engine`)
- throwaway-index patch quarantine before any local file is touched (`internal/patch`)
- optional root-owned host policy (`/etc/burst/policy.json`) on shared machines
- secret scanning on every pull request and push via Gitleaks
