# Providers

`burst` can run jobs on seven providers. Four are in every build. boxd, E2B and Daytona need the build tag `experimental_adapters`.

Pick a provider, follow its guide, then run `burst doctor`. Each guide has five steps. The full list of limits is in [providers.md](../providers.md).

## Verification status

| Provider | Status | Build | Native delete | Template required? | Setup guide |
|---|---|---|---|---|---|
| **Boat** | Verified live 2026-12-31 | Default | No. Boat stops the sandbox and erases its disk | No | [boat.md](boat.md) |
| **Heaven** | Verified live 2027-01-01 | Default | No. Heaven stops the sandbox | No | [heaven.md](heaven.md) |
| **InstaBox** | Simulated (OpenAPI pinned 2026-12-31) | Default | Yes, in any state | Yes. Use `agent-browser` | [instabox.md](instabox.md) |
| **Agent37** | Simulated (vendor docs, no OpenAPI file) | Default | No. Agent37 deletes only a sandbox that sleeps | No. The default is `agent37-ubuntu` | [agent37.md](agent37.md) |

## Experimental providers

A normal `burst` does not contain these three. Their guides show the build command.

| Provider | Status | Build | Native delete | Template required? | Setup guide |
|---|---|---|---|---|---|
| boxd | Verified live 2026-12-31 | `-tags experimental_adapters` | Yes, in any state | No | [boxd.md](boxd.md) |
| E2B | Simulated (public E2B docs, commit `3b5bddd7`) | `-tags experimental_adapters` | Yes, at the deadline | Yes. Build your own | [e2b.md](e2b.md) |
| Daytona | Simulated (OpenAPI `2.0.0-alpha.6`, pinned 2027-01-01) | `-tags experimental_adapters` | Yes, at the deadline | Yes. Build an image with Git | [daytona.md](daytona.md) |

"Native delete" means that the provider deletes the sandbox at the deadline without `burst`. Run the [reaper](../../README.md#clean-up-with-the-reaper) for every provider. It is required when this column says "No".

[status.md](../status.md) shows what each test covers.

## Accounts and keys

Give each provider a project, workspace, team or organization for `burst` only. Set a hard spending cap there. That cap is your real limit.

`burst` uses two kinds of host:

- A Mode A host runs jobs. Its key creates sandboxes, runs commands, copies files and deletes sandboxes. Check it with `burst doctor`.
- A Mode B host only runs the reaper. Its key lists and deletes sandboxes. Check it with `burst doctor --reaper`.

`burst doctor --reaper` proves that the key can list. Only a real delete proves that the key can delete.

## Use more than one provider

Put all accounts in one `accounts` object and all profiles in one `profiles` object. Then list the profile names in `order`. `burst` tries them in that order.

```json
"order": ["boat", "instabox"]
```

Use one profile for one job:

```bash
burst run --profile boat -- pnpm test
```
