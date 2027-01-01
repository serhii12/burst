# burst-sandbox

Run a job in a throwaway cloud sandbox and always clean up. This package brings the [`burst`](https://github.com/serhii12/burst) binary and typed methods for it, for threads and for asyncio. It has no dependency.

```python
from burst_sandbox import Burst

b = Burst()
got = b.run(["pytest", "-q"], timeout="10m", on_event=lambda e: print(e.get("text", ""), end="") if e["event"] == "log" else None)

if got.debt:
    b.reap()  # a sandbox may still exist and cost money
if got.result and "patch" in got.result:
    b.apply(got.result["lease"], check=True)
```

```python
from burst_sandbox import AsyncBurst

async with asyncio.timeout(600):  # the sandbox is gone before TimeoutError is raised
    got = await AsyncBurst().run(["pytest", "-q"])
```

You need Python 3.11 or newer, Git 2.40 or newer, macOS or Linux, and a config. `uvx burst-sandbox init` makes one, and the [README of burst](https://github.com/serhii12/burst#readme) explains it.

| Method | Returns, next to `exit`, `debt` and `problem` |
|---|---|
| `run(command, ...)` | `result`, `wave` |
| `wave(jobs, ...)` or `wave(shards=, command=, ...)` | `results`, `wave` |
| `collect(lease, ...)` | `result`, `wave` |
| `status(lease)` or `status(wave=)` | `leases` |
| `cancel(lease)`, `cancel(wave=)` or `cancel(all=True)` | |
| `apply(lease, ...)` | `verdict` |
| `up(profile=, name=, ttl=, size=, upload=, repo=, include=, hook=)` | `session` |
| `ls()` or `ls(all=True)` | `sessions` |
| `down(name=)`, `down(lease=)` or `down(all=True)` | `sessions` |
| `reap(...)` | `report` |
| `doctor(...)` | `checks` |

- **An exit code is an answer.** A job that fails gives `exit=1`, and nothing is raised. `problem` says why the command itself failed, with a `code` from a closed list and a `next` command that helps.
- **`debt=True` means money.** A sandbox may still exist. `reap` deletes it.
- **A session stays after the call.** `up` returns with `exit=0` while the sandbox goes on and costs money. End it with `down`, or wait for its `ttl`. Nothing repeats `up` for you. After an error with `debt=True`, look at `ls` first.
- **`up` and `down` are strict about their end.** When `burst` dies or its output is cut, `debt` is `True`, and `sessions` of the `BurstError` has what was known. When you cancel an `AsyncBurst.up` that has just opened its session, you get such an error in place of `CancelledError`.
- **A `BurstError` is a failure of the SDK:** a wrong argument, no binary, a broken stream, or an `on_event` that raised. It still has `exit`, `debt` and `results`.
- **Stop a call** of `Burst` from another thread with a `Stop`: `stop()` stops the jobs, brings their work home, and deletes the sandboxes, and `abort()` gives up on that too. For `AsyncBurst`, cancel the task, and cancel it again to give up. When a sandbox may still exist after that, you get a `BurstError` with `debt=True` in place of `CancelledError`. The SDK never kills `burst`, because then nobody deletes the sandboxes.
- **Ctrl-C:** while a call of `Burst` runs in the main thread, a `SIGINT` or `SIGTERM` stops its jobs, and your process lives on. With `handle_signals=False`, `KeyboardInterrupt` is raised as always, but after the cleanup. `AsyncBurst` leaves the signals to your loop. `asyncio.run` turns a Ctrl-C into a cancel. For a `SIGTERM`, call `loop.add_signal_handler(signal.SIGTERM, task.cancel)`.
- **`on_result` sees each job of a wave as it ends**, while the others still run. Its sandbox is settled by then, so you can apply the patch at once. A slow one holds up no event, and the call waits for it. A Ctrl-C ends that wait. After a stop or a failure, or when a sandbox may still exist, `Burst` waits for one second at most. A `SIGINT` or `SIGTERM` in that time never hides a debt: you get a `BurstError` with `debt=True`. Without a debt it goes on to your own handler. `Burst` runs it in a thread of its own. When it raises, the jobs are stopped.
- **A slow `on_event`** gets a queue of 4096 events or 16 MiB. After that the jobs are stopped. Once `burst` has ended, a single `on_event` of `AsyncBurst` may take 5 seconds more. After a cancel it has 1 second to end, and is then canceled once more.
- **Your secrets stay with you.** Of your environment, `burst` gets only `HOME`, `USER`, `PATH`, `TMPDIR`, `XDG_CONFIG_HOME`, `XDG_STATE_HOME`, `XDG_CACHE_HOME`, `SSL_CERT_FILE` and `SSL_CERT_DIR`.
- **`binary` is a path**, such as `/opt/burst`. A bare name is refused, because `PATH` would choose the file.

The records have the types of [schemas/v1.json](https://github.com/serhii12/burst/blob/main/schemas/v1.json).
