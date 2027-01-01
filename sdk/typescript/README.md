# @serhii12/burst

Run a job in a throwaway cloud sandbox and always clean up. This package brings the [`burst`](https://github.com/serhii12/burst) binary and typed methods for it. It has no runtime dependency and runs no install script.

```ts
import { burst } from "@serhii12/burst";

const b = burst();
const got = await b.run(["pnpm", "test"], {
  timeout: "10m",
  onEvent: (e) => e.event === "log" && process.stdout.write(e.text ?? ""),
});

if (got.debt) await b.reap(); // a sandbox may still exist and cost money
if (got.result?.patch) await b.apply(got.result.lease!, { check: true });
```

You need Node 22 or newer, Git 2.40 or newer, macOS or Linux, and a config. `npx @serhii12/burst init` makes one, and the [README of burst](https://github.com/serhii12/burst#readme) explains it.

| Method | Returns, next to `exit`, `debt` and `problem` |
|---|---|
| `run(command, options)` | `result`, `wave` |
| `wave({ jobs } \| { shards, command }, options)` | `results`, `wave` |
| `collect(lease, options)` | `result`, `wave` |
| `status({ lease } \| { wave })` | `leases` |
| `cancel({ lease } \| { wave } \| { all: true })` | |
| `apply(lease, options)` | `verdict` |
| `up({ profile, name, ttl, size, upload, repo, include, hook })` | `session` |
| `ls({ all })` | `sessions` |
| `down({ name } \| { lease } \| { all: true })` | `sessions` |
| `reap(options)` | `report` |
| `doctor(options)` | `checks` |

- **An exit code is an answer.** A job that fails gives `exit: 1`, and nothing is thrown. `problem` says why the command itself failed, with a `code` from a closed list and a `next` command that helps.
- **`debt: true` means money.** A sandbox may still exist. `reap` deletes it.
- **A session stays after the call.** `up` returns with `exit: 0` while the sandbox goes on and costs money. End it with `down`, or wait for its `ttl`. Nothing repeats `up` for you. After an error with `debt`, look at `ls` first.
- **`up` and `down` are strict about their end.** When `burst` dies or its output is cut, `debt` is `true`, and `sessions` of the `BurstError` has what was known.
- **A `BurstError` is a failure of the SDK:** a wrong argument, no binary, a broken stream, or an `onEvent` that threw. It still has `exit`, `debt` and `results`.
- **Stop with an `AbortSignal`.** `signal` stops the jobs, brings their work home, and deletes the sandboxes. `abort` gives up on that too. The SDK never kills `burst`, because then nobody deletes the sandboxes.
- **Ctrl-C:** while a call runs, a `SIGINT` or `SIGTERM` of your process stops its jobs, and your process lives on. Pass `handleSignals: false` when you handle signals yourself.
- **`onResult` sees each job of a wave as it ends**, while the others still run. Its sandbox is settled by then, so you can apply the patch at once. A slow one holds up no event, and the call waits for it. When it throws, the jobs are stopped.
- **A slow `onEvent`** gets a queue of 4096 events or 16 MiB. After that the jobs are stopped. Once `burst` has ended, a single `onEvent` may take 5 seconds more, or all of them 1 second after a stop.
- **Your secrets stay with you.** Of your environment, `burst` gets only `HOME`, `USER`, `PATH`, `TMPDIR`, `XDG_CONFIG_HOME`, `XDG_STATE_HOME`, `XDG_CACHE_HOME`, `SSL_CERT_FILE` and `SSL_CERT_DIR`.
- **`binary` is a path**, such as `/opt/burst` or `./burst`. A bare name is refused, because `PATH` would choose the file.

The records have the types of [schemas/v1.json](https://github.com/serhii12/burst/blob/main/schemas/v1.json).
