from __future__ import annotations

import os
import signal
import subprocess
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from queue import Empty, SimpleQueue
from typing import Any, Final, Literal, Unpack

from . import _argv
from ._argv import ApplyOptions, CollectOptions, DoctorOptions, Invocation, ReapOptions, RunOptions, WaveOptions
from ._binary import environment, find_binary, given_binary
from ._errors import BurstError
from ._lifecycle import Happening, State, step
from ._records import EventRecord, JobInput, ResultRecord
from ._session import (
    MAX_STOPPED,
    MAX_WAITING_BYTES,
    MAX_WAITING_EVENTS,
    ApplyOutcome,
    CancelOutcome,
    DoctorOutcome,
    Ended,
    ReapOutcome,
    RunOutcome,
    Session,
    SessionsOutcome,
    StatusOutcome,
    UpOutcome,
    WaveOutcome,
)

OnEvent = Callable[[EventRecord], object]
OnResult = Callable[[ResultRecord], object]
#: A signal stays one in the inbox, because one that comes too late for burst is for the caller.
_Inbox = SimpleQueue[Happening | signal.Signals]
_CHUNK: Final = 64 * 1024


class Stop:
    """Stops calls from another thread. One Stop may serve many calls."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._said: Happening | None = None
        self._calls: list[_Inbox] = []

    def stop(self) -> None:
        """Stops the jobs, collects what they have, and deletes their sandboxes. The call ends with exit code 130."""
        self._say("stop")

    def abort(self) -> None:
        """Gives up on that cleanup too. Then a sandbox may stay, and the exit code is 3."""
        self._say("abort")

    def _say(self, what: Happening) -> None:
        with self._lock:
            self._said = what
            for inbox in self._calls:
                inbox.put(what)

    @contextmanager
    def _heard_by(self, inbox: _Inbox) -> Iterator[bool]:
        """Yields whether somebody has stopped already. Then nothing may start."""
        with self._lock:
            early = self._said is not None
            self._calls.append(inbox)
        try:
            yield early
        finally:
            with self._lock:
                self._calls.remove(inbox)


class Burst:
    """The burst command with typed methods. It works in any thread.

    While a call runs in the main thread, a SIGINT or SIGTERM stops its jobs cleanly, and this
    process lives on. With handle_signals=False a Ctrl-C raises KeyboardInterrupt as always,
    but only after the sandboxes are gone.
    """

    def __init__(self, *, config: str | None = None, cwd: str | os.PathLike[str] | None = None, binary: str | os.PathLike[str] | None = None, handle_signals: bool = True) -> None:
        self._config = config
        self._cwd = cwd
        self._binary = binary
        self._handle_signals = handle_signals

    def run(self, command: Sequence[str], *, on_event: OnEvent | None = None, stop: Stop | None = None, **options: Unpack[RunOptions]) -> RunOutcome:
        """Runs one command in a sandbox. Its output comes as events of the kind "log"."""
        return self._call(_argv.run(command, options), on_event, stop).one()

    def wave(
        self,
        jobs: Sequence[JobInput] | None = None,
        *,
        shards: int | None = None,
        command: Sequence[str] | None = None,
        on_event: OnEvent | None = None,
        on_result: OnResult | None = None,
        stop: Stop | None = None,
        **options: Unpack[WaveOptions],
    ) -> WaveOutcome:
        """Runs many jobs, or one command many times with {i} and {n} in it, each in a sandbox of its own.

        on_result sees the result of each job as soon as that job has ended and its sandbox is
        settled, while the others still run. It runs in a thread of its own, one result after the
        other, so a slow one holds up no event. The call waits for the last one. After a stop, a
        failure, or an end that may leave a sandbox behind, it waits for one second at most. When
        on_result raises, the jobs are stopped.
        """
        return self._call(_argv.wave(jobs, shards, command, options), on_event, stop, on_result).many()

    def collect(self, lease: str, *, on_event: OnEvent | None = None, stop: Stop | None = None, **options: Unpack[CollectOptions]) -> RunOutcome:
        """Finishes a job whose process died."""
        return self._call(_argv.collect(lease, options), on_event, stop).one()

    def status(self, lease: str | None = None, *, wave: str | None = None) -> StatusOutcome:
        """Tells what runs and what is left on this machine."""
        return self._call(_argv.status(lease, wave)).status()

    def cancel(self, lease: str | None = None, *, wave: str | None = None, all: bool = False) -> CancelOutcome:
        """Stops jobs of other processes."""
        return self._call(_argv.cancel(lease, wave, all)).cancel()

    def apply(self, lease: str, **options: Unpack[ApplyOptions]) -> ApplyOutcome:
        """Puts a reviewed patch into the working tree. It never stages and never commits."""
        return self._call(_argv.apply(lease, options)).apply()

    def up(
        self,
        *,
        profile: str,
        name: str | None = None,
        ttl: str | None = None,
        size: Literal["s", "m", "l"] | None = None,
        upload: bool = False,
        repo: str | None = None,
        include: Sequence[str] = (),
        hook: str | None = None,
        stop: Stop | None = None,
    ) -> UpOutcome:
        """Opens one sandbox that outlives this call, and costs money until its ttl or down.

        upload sends the working tree, and without it the sandbox is empty. hook is the name of one
        in the config. Nothing repeats this call: after a BurstError with debt=True, look at ls first.
        """
        return self._call(_argv.up(profile, {"name": name, "ttl": ttl, "size": size, "upload": upload, "repo": repo, "include": include, "hook": hook}), None, stop).up()

    def ls(self, *, all: bool = False) -> SessionsOutcome:
        """Lists the open sessions of this machine, and with all=True the ended ones too. It asks no cloud."""
        return self._call(_argv.ls(all)).sessions()

    def down(self, *, name: str | None = None, lease: str | None = None, all: bool = False, stop: Stop | None = None) -> SessionsOutcome:
        """Ends one session or all of them, and deletes their sandboxes."""
        return self._call(_argv.down(name, lease, all), None, stop).sessions()

    def reap(self, *, on_event: OnEvent | None = None, stop: Stop | None = None, **options: Unpack[ReapOptions]) -> ReapOutcome:
        """Deletes what is expired or orphaned."""
        return self._call(_argv.reap(options), on_event, stop).reap()

    def doctor(self, **options: Unpack[DoctorOptions]) -> DoctorOutcome:
        """Checks this machine and every account."""
        return self._call(_argv.doctor(options)).doctor()

    def _call(self, call: Invocation, on_event: OnEvent | None = None, stop: Stop | None = None, on_result: OnResult | None = None) -> Ended:
        inbox: _Inbox = SimpleQueue()
        session = Session(call)
        with (stop or Stop())._heard_by(inbox) as early:
            if early:
                return Ended(130, False, session.seen)
            argv = [find_binary() if self._binary is None else given_binary(self._binary), call.args[0], *([f"--config={self._config}"] if self._config is not None else []), *call.args[1:]]
            with _signals(inbox if self._handle_signals else None) as restore:
                return _Child(session, inbox, argv, self._cwd, call.stdin, on_event, on_result).wait(restore)


@contextmanager
def _signals(inbox: _Inbox | None) -> Iterator[Callable[[], None]]:
    """Puts signals into the inbox. Only the main thread may do that, and only it gets signals.

    It yields what ends that early, for a signal that the caller has to handle.
    """
    before: dict[signal.Signals, Any] = {}
    if inbox is not None and threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGINT, signal.SIGTERM):
            old = signal.getsignal(sig)
            # None: code outside of Python owns it. SIG_IGN: this is a background job of a shell.
            if old not in (None, signal.SIG_IGN):
                # put() of a SimpleQueue is safe in a handler, whatever it has interrupted.
                signal.signal(sig, lambda got, _: inbox.put(signal.Signals(got)))
                before[sig] = old

    def restore() -> None:
        for sig, old in before.items():
            signal.signal(sig, old)

    try:
        yield restore
    finally:
        restore()


class _Child:
    """One burst and the threads around it.

    One reads stdout and then waits for the end, one keeps the tail of stderr, one writes stdin,
    one runs on_result, and one owns the lifecycle and sends the signals. The caller runs on_event.
    """

    def __init__(self, session: Session, inbox: _Inbox, argv: list[str], cwd: str | os.PathLike[str] | None, stdin: bytes | None, on_event: OnEvent | None, on_result: OnResult | None) -> None:
        self._session = session
        self._inbox = inbox
        self._on_event = on_event
        self._events: SimpleQueue[tuple[EventRecord, int] | None] = SimpleQueue()
        self._results: SimpleQueue[ResultRecord | None] = SimpleQueue()
        # Each counter has one writer, so the two need no lock.
        self._offered = self._taken = 0
        self._watching = on_event is not None
        self._stopped = False  # somebody asked burst to stop
        self._over = False  # the call ends now, so nothing may call on_result any more
        self._late: signal.Signals | None = None  # came while only on_result still ran
        self._popen: subprocess.Popen[bytes] | None = None
        self._decided = threading.Event()  # whether there is a burst
        work: dict[str, Callable[[subprocess.Popen[bytes]], None]] = {"stderr": self._read_stderr, "stdout": self._read_stdout, "steer": self._steer}
        if stdin is not None:
            work["stdin"] = lambda popen: _write(popen, stdin)
        if on_result is not None:
            work["result"] = lambda _: self._show(on_result)
        self._threads = {name: threading.Thread(target=self._serve, args=(target,), name=f"burst-{name}", daemon=True) for name, target in work.items()}
        started: list[threading.Thread] = []
        try:
            # Before burst. One that nobody can read or stop must never run.
            for thread in self._threads.values():
                thread.start()
                started.append(thread)
            # Its own session: a Ctrl-C reaches burst once, from here, and not twice.
            self._popen = subprocess.Popen(
                argv, cwd=cwd, env=environment(), stdin=subprocess.DEVNULL if stdin is None else subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True
            )
            inbox.put("spawned")
        except Exception as cause:
            raise BurstError(f"can't start {argv[0]}: {cause}") from cause
        finally:
            self._decided.set()
            if self._popen is None:
                for thread in started:
                    thread.join()

    def _serve(self, work: Callable[[subprocess.Popen[bytes]], None]) -> None:
        self._decided.wait()
        if self._popen is not None:
            work(self._popen)

    def wait(self, restore: Callable[[], None]) -> Ended:
        """Runs on_event for each event, up to the end of burst, whatever is raised meanwhile.

        A signal after that ends the wait for on_result. It goes on to the handler of the caller,
        unless a sandbox may still exist: that handler could end this process before anybody knows.
        """
        interrupt: BaseException | None = None
        while True:
            try:
                item = self._events.get()
                if item is None:
                    break
                event, size = item
                self._taken += size
                if self._watching and self._on_event is not None:
                    self._on_event(event)
            except Exception as cause:
                self._watching = False
                self._session.fail("on_event failed, so the jobs were stopped", cause)
                self._inbox.put("stop")
            except BaseException as cause:  # KeyboardInterrupt, or a SystemExit of on_event
                self._watching = False
                interrupt = cause
                self._inbox.put("interrupt")
        assert self._popen is not None
        try:
            for name, thread in self._threads.items():
                if name != "result":
                    thread.join()
            self._session.judge(self._popen.returncode)  # before the wait, which is short after a failure
            self._finish(self._session.owed(self._popen.returncode) is not None, restore)
        except BaseException as cause:  # a Ctrl-C without a handler that gives up on on_result
            interrupt = interrupt or cause
        self._over = True
        owed = self._session.owed(self._popen.returncode)
        if self._late is not None and interrupt is None:
            if owed is None:
                signal.raise_signal(self._late)
            else:
                interrupt = KeyboardInterrupt(self._late.name)
        if interrupt is not None:
            raise owed or interrupt from interrupt
        return self._session.end(self._popen.returncode)

    def _finish(self, owes: bool, restore: Callable[[], None]) -> None:
        """Waits for the last on_result. After a stop, a failure or with a debt it has only MAX_STOPPED seconds."""
        thread = self._threads.get("result")
        if thread is None:
            return
        # The steering has ended, so this is the only reader. "wake" is the end of on_result.
        while not (owes or self._stopped or self._session.failed) and (what := self._inbox.get()) != "wake":
            self._heed(what)
        thread.join(MAX_STOPPED)
        if not owes:
            restore()  # before the last look, so that no signal gets lost between the two
        while not self._inbox.empty():
            self._heed(self._inbox.get())

    def _heed(self, what: Happening | signal.Signals) -> None:
        self._stopped = self._stopped or what != "wake"
        if isinstance(what, signal.Signals):
            self._late = what

    def _read_stdout(self, popen: subprocess.Popen[bytes]) -> None:
        assert popen.stdout is not None
        try:
            with popen.stdout as pipe:
                while chunk := os.read(pipe.fileno(), _CHUNK):
                    self._take(chunk)
        finally:
            self._threads["stderr"].join()
            popen.wait()
            self._inbox.put("closed")

    def _take(self, chunk: bytes) -> None:
        failed = self._session.failed
        for record, size in self._session.feed(chunk):
            if record["event"] == "result":
                self._results.put(record)
                continue
            if not self._watching:
                continue
            if self._events.qsize() >= MAX_WAITING_EVENTS or self._offered - self._taken + size > MAX_WAITING_BYTES:
                self._watching = False
                self._session.fail("on_event failed, so the jobs were stopped", BufferError("on_event is too slow for the events of this call"))
                continue
            self._offered += size
            self._events.put((record, size))
        if self._session.failed and not failed:
            self._inbox.put("stop")

    def _show(self, on_result: OnResult) -> None:
        while (result := self._results.get()) is not None:
            if self._over or self._session.failed:
                return
            try:
                on_result(result)
            except BaseException as cause:  # a SystemExit would only end this thread
                self._session.fail("on_result failed, so the jobs were stopped", cause)
                self._inbox.put("stop")
                return
        self._inbox.put("wake")

    def _read_stderr(self, popen: subprocess.Popen[bytes]) -> None:
        assert popen.stderr is not None
        with popen.stderr as pipe:
            while chunk := os.read(pipe.fileno(), _CHUNK):
                self._session.tail.add(chunk)

    def _steer(self, popen: subprocess.Popen[bytes]) -> None:
        state = State()
        wake: float | None = None
        while state.stage != "exited":
            try:
                what = self._inbox.get(timeout=None if wake is None else max(wake - time.monotonic(), 0))
            except Empty:
                what, wake = "wake", None
            state, action = step(state, time.monotonic(), "interrupt" if isinstance(what, signal.Signals) else what)
            if action.signal:
                popen.send_signal(signal.SIGTERM)
            if action.wake_in is not None:
                wake = time.monotonic() + action.wake_in
        self._stopped = state.wants != "nothing"
        self._events.put(None)
        self._results.put(None)


def _write(popen: subprocess.Popen[bytes], data: bytes) -> None:
    assert popen.stdin is not None
    try:
        with popen.stdin as pipe:
            pipe.write(data)
    except OSError:
        pass  # burst may refuse the call before it reads the jobs
