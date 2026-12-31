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

## What the checks hold

`AGENTS.md` lists the architectural and security invariants of this repository. Mechanical checks in `internal/archtest` and CI enforce:

- zero third-party Go dependencies (`go list -m all` has one module)
- no secret, environment-variable, or credential pass-through on the `provider.Provider` Seam
- source-export secret scanning before upload (`internal/source`)
- HMAC-signed ownership tags verified before deletion (`internal/provider`, `internal/engine`)
- throwaway-index patch quarantine before any local file is touched (`internal/patch`)
- optional root-owned host policy (`/etc/burst/policy.json`) on shared machines
- secret scanning on every pull request and push via Gitleaks
