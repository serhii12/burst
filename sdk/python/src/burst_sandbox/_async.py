from __future__ import annotations

import asyncio
import inspect
import os
import signal
import subprocess
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from typing import Final, Generic, Literal, TypeVar, Unpack, cast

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

OnEvent = Callable[[EventRecord], Awaitable[object] | object]
OnResult = Callable[[ResultRecord], Awaitable[object] | object]

#: How many seconds one on_event may take after the end of burst. After a cancel it has MAX_STOPPED,
#: and one that swallows the first cancel gets that once more.
MAX_LAST: Final = 5.0


class AsyncBurst:
    """The burst command with typed methods for asyncio.

    Cancel the task to stop a call: the jobs end, their work comes home, and their sandboxes are
    deleted before CancelledError goes on. A second cancel gives up on that cleanup. When a
    sandbox may still exist, a BurstError with debt=True comes in place of CancelledError.
    """

    def __init__(self, *, config: str | None = None, cwd: str | os.PathLike[str] | None = None, binary: str | os.PathLike[str] | None = None) -> None:
        self._config = config
        self._cwd = cwd
        self._binary = binary

    async def run(self, command: Sequence[str], *, on_event: OnEvent | None = None, **options: Unpack[RunOptions]) -> RunOutcome:
        """Runs one command in a sandbox. Its output comes as events of the kind "log"."""
        return (await self._call(_argv.run(command, options), on_event)).one()

    async def wave(
        self,
        jobs: Sequence[JobInput] | None = None,
        *,
        shards: int | None = None,
        command: Sequence[str] | None = None,
        on_event: OnEvent | None = None,
        on_result: OnResult | None = None,
        **options: Unpack[WaveOptions],
    ) -> WaveOutcome:
        """Runs many jobs, or one command many times with {i} and {n} in it, each in a sandbox of its own.

        on_result sees the result of each job as soon as that job has ended and its sandbox is
        settled, while the others still run. It is awaited before the next result, but holds up no
        event. The call waits for the last one, unless it was canceled. When it raises, the jobs
        are stopped.
        """
        return (await self._call(_argv.wave(jobs, shards, command, options), on_event, on_result)).many()

    async def collect(self, lease: str, *, on_event: OnEvent | None = None, **options: Unpack[CollectOptions]) -> RunOutcome:
        """Finishes a job whose process died."""
        return (await self._call(_argv.collect(lease, options), on_event)).one()

    async def status(self, lease: str | None = None, *, wave: str | None = None) -> StatusOutcome:
        """Tells what runs and what is left on this machine."""
        return (await self._call(_argv.status(lease, wave))).status()

    async def cancel(self, lease: str | None = None, *, wave: str | None = None, all: bool = False) -> CancelOutcome:
        """Stops jobs of other processes."""
        return (await self._call(_argv.cancel(lease, wave, all))).cancel()

    async def apply(self, lease: str, **options: Unpack[ApplyOptions]) -> ApplyOutcome:
        """Puts a reviewed patch into the working tree. It never stages and never commits."""
        return (await self._call(_argv.apply(lease, options))).apply()

    async def up(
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
    ) -> UpOutcome:
        """Opens one sandbox that outlives this call, and costs money until its ttl or down.

        upload sends the working tree, and without it the sandbox is empty. hook is the name of one
        in the config. Nothing repeats this call: after a BurstError with debt=True, look at ls first.
        A cancel that comes just after the session has opened raises such an error, with the session in it.
        """
        return (await self._call(_argv.up(profile, {"name": name, "ttl": ttl, "size": size, "upload": upload, "repo": repo, "include": include, "hook": hook}))).up()

    async def ls(self, *, all: bool = False) -> SessionsOutcome:
        """Lists the open sessions of this machine, and with all=True the ended ones too. It asks no cloud."""
        return (await self._call(_argv.ls(all))).sessions()

    async def down(self, *, name: str | None = None, lease: str | None = None, all: bool = False) -> SessionsOutcome:
        """Ends one session or all of them, and deletes their sandboxes."""
        return (await self._call(_argv.down(name, lease, all))).sessions()

    async def reap(self, *, on_event: OnEvent | None = None, **options: Unpack[ReapOptions]) -> ReapOutcome:
        """Deletes what is expired or orphaned."""
        return (await self._call(_argv.reap(options), on_event)).reap()

    async def doctor(self, **options: Unpack[DoctorOptions]) -> DoctorOutcome:
        """Checks this machine and every account."""
        return (await self._call(_argv.doctor(options))).doctor()

    async def _call(self, call: Invocation, on_event: OnEvent | None = None, on_result: OnResult | None = None) -> Ended:
        loop = asyncio.get_running_loop()
        argv = [find_binary() if self._binary is None else given_binary(self._binary), call.args[0], *([f"--config={self._config}"] if self._config is not None else []), *call.args[1:]]
        child = _Child(loop, Session(call), call.stdin)
        observers: list[tuple[asyncio.Task[None], _Feed[EventRecord] | _Feed[ResultRecord]]] = []
        if on_event is not None:
            child.events = _Feed("on_event", MAX_LAST)
            observers.append((asyncio.create_task(child.observe(child.events, on_event)), child.events))
        if on_result is not None:
            child.results = _Feed("on_result", None)
            observers.append((asyncio.create_task(child.observe(child.results, on_result)), child.results))
        start = asyncio.ensure_future(
            # Its own session: a Ctrl-C reaches burst once, through the cancel, and not twice.
            loop.subprocess_exec(lambda: child, *argv, cwd=self._cwd, env=environment(), stdin=subprocess.DEVNULL if call.stdin is None else subprocess.PIPE, start_new_session=True)
        )
        canceled = await child.outlive(start)
        if start.cancelled() or (cause := start.exception()) is not None:
            for observer, feed in observers:
                canceled = await child.drop(observer, feed) or canceled
            if canceled or start.cancelled():
                raise asyncio.CancelledError
            raise BurstError(f"can't start {argv[0]}: {cause}") from cause
        canceled = await child.outlive(child.closed) or canceled
        for observer, feed in observers:
            if not (canceled or child.session.failed):
                canceled = await child.finish(observer, feed)
        for observer, feed in observers:
            canceled = await child.drop(observer, feed) or canceled
        returncode = child.transport.get_returncode()
        child.transport.close()
        assert returncode is not None
        if canceled:
            raise child.session.owed(returncode) or asyncio.CancelledError
        return child.session.end(returncode)


T = TypeVar("T")


class _Feed(Generic[T]):
    """What waits for one observer."""

    def __init__(self, name: str, last: float | None) -> None:
        self.name = name
        #: How many seconds one call may take after the end of burst. None: as many as it needs.
        self.last = last
        self.waiting: deque[tuple[T, int]] = deque()
        self.bytes = 0
        self.more = asyncio.Event()
        self.since = 0.0  # when the end of burst or the last call of the observer began
        self.sdk_cancelled = False  # any other cancel of the observer is a failure of its own

    def put(self, record: T, size: int) -> None:
        self.waiting.append((record, size))
        self.bytes += size
        self.more.set()


class _Child(asyncio.SubprocessProtocol):
    """One burst. The loop calls it for all input and output, so no task has to outlive a cancel."""

    def __init__(self, loop: asyncio.AbstractEventLoop, session: Session, stdin: bytes | None) -> None:
        self.session = session
        self.closed: asyncio.Future[None] = loop.create_future()
        self.transport: asyncio.SubprocessTransport
        self._loop = loop
        self._stdin = stdin
        self._state = State()
        self._timer: asyncio.TimerHandle | None = None
        self._watched = True
        self.events: _Feed[EventRecord] | None = None
        self.results: _Feed[ResultRecord] | None = None

    async def outlive(self, goal: asyncio.Future[T]) -> bool:
        """Waits for goal, also through a cancel of this task. It returns whether there was one."""
        canceled = False
        while not goal.done():
            try:
                await asyncio.wait([goal])
            except asyncio.CancelledError:
                self._watched = False  # the one who watched is gone
                self.happen("abort" if canceled or self._state.stage == "stopping" else "stop")
                canceled = True
        return canceled

    async def finish(self, observer: asyncio.Task[None], feed: _Feed[EventRecord] | _Feed[ResultRecord]) -> bool:
        """Waits for the last record, but not for an on_event that hangs. A cancel ends the wait, and it returns whether there was one."""
        while not observer.done():
            left = None if feed.last is None else feed.since + feed.last - self._loop.time()
            if left is not None and left <= 0:
                self.fail(f"{feed.name} failed, so the jobs were stopped", TimeoutError(f"{feed.name} never ended"))
                break
            try:
                await asyncio.wait([observer], timeout=left)
            except asyncio.CancelledError:
                return True
        if observer.done() and observer.cancelled():  # it canceled itself in its very last call
            self.fail(f"{feed.name} failed, so the jobs were stopped", asyncio.CancelledError())
        return False

    async def drop(self, observer: asyncio.Task[None], feed: _Feed[EventRecord] | _Feed[ResultRecord]) -> bool:
        """Ends observer and returns whether this task was canceled meanwhile. Each cancel goes on to on_event.

        An on_event that swallows them all is left behind, because a debt must not wait for it.
        """
        canceled = False
        self._watched = False
        feed.sdk_cancelled = True
        for _ in range(2):
            observer.cancel()
            end = self._loop.time() + MAX_STOPPED
            while not observer.done() and (left := end - self._loop.time()) > 0:
                try:
                    await asyncio.wait([observer], timeout=left)
                except asyncio.CancelledError:
                    observer.cancel()
                    canceled = True
        return canceled

    def happen(self, what: Happening) -> None:
        self._state, action = step(self._state, self._loop.time(), what)
        if action.signal and self.transport.get_returncode() is None:
            # Not send_signal(): in older versions of Python it can swallow the exit code.
            with suppress(ProcessLookupError):
                os.kill(self.transport.get_pid(), signal.SIGTERM)
        if action.wake_in is not None:
            if self._timer is not None:
                self._timer.cancel()
            self._timer = self._loop.call_later(action.wake_in, self.happen, "wake")

    def fail(self, message: str, cause: BaseException | None = None) -> None:
        self._watched = False
        self.session.fail(message, cause)
        self.happen("stop")

    async def observe(self, feed: _Feed[T], see: Callable[[T], Awaitable[object] | object]) -> None:
        """Shows one record after the other, until the last one."""
        while True:
            try:
                while not feed.waiting:
                    if self.closed.done():
                        return
                    feed.more.clear()
                    await feed.more.wait()
                record, size = feed.waiting.popleft()
                feed.bytes -= size
                if not self._watched:
                    continue
                answer = see(record)
                if inspect.isawaitable(answer):
                    feed.since = self._loop.time()
                    await answer
            except (Exception, asyncio.CancelledError) as cause:
                if isinstance(cause, asyncio.CancelledError) and feed.sdk_cancelled:
                    raise
                self.fail(f"{feed.name} failed, so the jobs were stopped", cause)

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = cast(asyncio.SubprocessTransport, transport)
        self.happen("spawned")
        if self._stdin is not None:
            pipe = cast(asyncio.WriteTransport, self.transport.get_pipe_transport(0))
            pipe.write(self._stdin)
            pipe.close()

    def pipe_data_received(self, fd: int, data: bytes) -> None:
        if fd == 2:
            self.session.tail.add(data)
            return
        failed = self.session.failed
        for record, size in self.session.feed(data):
            if not self._watched:
                continue
            if record["event"] == "result":
                if self.results is not None:
                    self.results.put(record, 0)
                continue
            if self.events is None:
                continue
            if len(self.events.waiting) >= MAX_WAITING_EVENTS or self.events.bytes + size > MAX_WAITING_BYTES:
                self.fail("on_event failed, so the jobs were stopped", BufferError("on_event is too slow for the events of this call"))
                return
            self.events.put(record, size)
        if self.session.failed and not failed:
            self.happen("stop")

    def connection_lost(self, exc: Exception | None) -> None:
        """The process has ended, and every pipe is closed."""
        self.happen("closed")
        if self._timer is not None:
            self._timer.cancel()
        self.closed.set_result(None)
        for feed in (self.events, self.results):
            if feed is not None:
                feed.since = self._loop.time()
                feed.more.set()
