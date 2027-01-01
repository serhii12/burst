from __future__ import annotations

import signal
from dataclasses import dataclass, field
from typing import Final, cast

from ._argv import Invocation
from ._errors import BurstError
from ._records import CheckRecord, ErrorRecord, EventRecord, ExitCode, ReapReportRecord, ResultRecord, SessionRecord, StatusRecord, VerdictRecord
from ._stream import EXITS, HOLDS, SILENT, Lines, Seen, Tail

#: How many events may wait for a slow on_event, and how many bytes. Slowing burst down is no
#: way out: it would wait for the pipe and not for its sandboxes.
MAX_WAITING_EVENTS: Final = 4096
MAX_WAITING_BYTES: Final = 16 * 1024 * 1024
#: How many seconds an observer that still runs has to end once the call was stopped.
MAX_STOPPED: Final = 1.0


@dataclass(frozen=True)
class CallOutcome:
    """What each call returns. An exit code other than 0 is a normal answer and never raised."""

    exit: ExitCode
    #: A sandbox may still exist and cost money. Run reap.
    debt: bool
    #: Why the command failed. A job that failed is no problem of the command.
    problem: ErrorRecord | None = field(default=None, kw_only=True)


@dataclass(frozen=True)
class RunOutcome(CallOutcome):
    wave: str | None = None
    #: None when burst refused the call before it had a job.
    result: ResultRecord | None = None


@dataclass(frozen=True)
class WaveOutcome(CallOutcome):
    wave: str | None = None
    #: One for each job, in the order of the jobs. on_result has each one earlier.
    results: tuple[ResultRecord, ...] = ()


@dataclass(frozen=True)
class StatusOutcome(CallOutcome):
    leases: tuple[StatusRecord, ...] = ()


@dataclass(frozen=True)
class CancelOutcome(CallOutcome):
    pass


@dataclass(frozen=True)
class ApplyOutcome(CallOutcome):
    verdict: VerdictRecord | None = None


@dataclass(frozen=True)
class ReapOutcome(CallOutcome):
    report: ReapReportRecord | None = None


@dataclass(frozen=True)
class DoctorOutcome(CallOutcome):
    checks: tuple[CheckRecord, ...] = ()


@dataclass(frozen=True)
class UpOutcome(CallOutcome):
    #: With exit code 0 it is open, and it costs money until its ttl or down.
    session: SessionRecord | None = None


@dataclass(frozen=True)
class SessionsOutcome(CallOutcome):
    sessions: tuple[SessionRecord, ...] = ()


@dataclass(frozen=True)
class Ended:
    """The end of one call, for the outcome of each command."""

    exit: ExitCode
    debt: bool
    seen: Seen

    def one(self) -> RunOutcome:
        return RunOutcome(self.exit, self.debt, self._wave(), next(iter(self.seen.results), None), problem=self.seen.problem)

    def many(self) -> WaveOutcome:
        return WaveOutcome(self.exit, self.debt, self._wave(), tuple(self.seen.results), problem=self.seen.problem)

    def status(self) -> StatusOutcome:
        debt = self.debt or any(lease["debt"] for lease in self.seen.leases)
        return StatusOutcome(self.exit, debt, tuple(self.seen.leases), problem=self.seen.problem)

    def cancel(self) -> CancelOutcome:
        return CancelOutcome(self.exit, self.debt, problem=self.seen.problem)

    def apply(self) -> ApplyOutcome:
        return ApplyOutcome(self.exit, self.debt, self.seen.verdict, problem=self.seen.problem)

    def reap(self) -> ReapOutcome:
        return ReapOutcome(self.exit, self.debt, self.seen.report, problem=self.seen.problem)

    def doctor(self) -> DoctorOutcome:
        return DoctorOutcome(self.exit, self.debt, tuple(self.seen.checks), problem=self.seen.problem)

    def up(self) -> UpOutcome:
        return UpOutcome(self.exit, self.debt, next(iter(self.seen.sessions), None), problem=self.seen.problem)

    def sessions(self) -> SessionsOutcome:
        return SessionsOutcome(self.exit, self.debt, tuple(self.seen.sessions), problem=self.seen.problem)

    def _wave(self) -> str | None:
        return self.seen.done["wave"] if self.seen.done is not None else None


class Session:
    """What both Adapters know of one call. It does no input and output of its own."""

    def __init__(self, call: Invocation) -> None:
        self.command = call.args[0]
        self.seen = Seen(self.command, "--all" in call.args)
        self.tail = Tail()
        self._lines = Lines()
        self._broken = False
        self._failure: tuple[str, BaseException | None] | None = None

    def fail(self, message: str, cause: BaseException | None = None) -> None:
        """Remembers the first failure of the SDK. The jobs have to be stopped then."""
        self._failure = self._failure or (message, cause)

    @property
    def failed(self) -> bool:
        return self._failure is not None

    def feed(self, chunk: bytes) -> list[tuple[EventRecord | ResultRecord, int]]:
        """Takes bytes of stdout. It returns events and results with their sizes, and fails on what is no record."""
        told: list[tuple[EventRecord | ResultRecord, int]] = []
        if self._broken:
            return told  # keep reading, or burst waits for the pipe and not for its sandboxes
        try:
            for line in self._lines.push(chunk):
                record = self.seen.add(line)
                if record is not None:
                    told.append((record, len(line.encode())))
        except Exception as cause:  # also a RecursionError of json
            self._broken = True
            self.fail("burst printed something that is no record", cause)
        return told

    def judge(self, returncode: int) -> None:
        """Fails on a bad end of burst. A return code below 0 is a signal, as in package subprocess."""
        exit = self._exit(returncode)
        if not self._broken and self._lines.rest > 0:
            self.fail("the last record of burst was cut")
        if exit is None:
            self.fail(f"burst was ended by {signal.Signals(-returncode).name if returncode < 0 else f'exit code {returncode}'}")
        elif wrong := self.seen.contradiction(exit):
            self.fail(wrong)
        elif returncode >= 0 and not self.seen.explains(exit):
            self.fail(f"burst ended with {exit} and never said why")

    def end(self, returncode: int) -> Ended:
        """Returns what burst said, or raises the first failure."""
        self.judge(returncode)
        self.seen.arrange()
        exit = self._exit(returncode)
        if exit is None or self._failure is not None:
            message, cause = self._failure or ("burst ended without an exit code", None)
            raise self._error(message, returncode) from cause
        return Ended(exit, self._debt(returncode), self.seen)

    def owed(self, returncode: int) -> BurstError | None:
        """What a canceled call has to raise in place of the cancel. A debt costs money, so it comes first."""
        self.seen.arrange()
        if self.command == "up" and returncode == 0:  # it opened just before the cancel, and nobody else gets its name
            return self._error("the call was canceled, but the session is open", returncode, debt=True)
        return self._error("the call was canceled, and a sandbox may still exist", returncode) if self._debt(returncode) else None

    def _exit(self, returncode: int) -> ExitCode | None:
        if returncode in EXITS:
            return cast(ExitCode, returncode)
        # A signal can only kill burst before it listens for one, or after its last record.
        if returncode == -signal.SIGTERM and not self.seen.any:
            return 130
        return self.seen.told() if returncode < 0 else None

    def _debt(self, returncode: int) -> bool:
        exit = self._exit(returncode)
        # An error record alone is no whole end: the signal may have come before the cleanup was over.
        cut = returncode < 0 and self.seen.problem is not None and self.seen.done is None and self.seen.report is None
        holds = self.command in HOLDS and (cut or not self.seen.settled and exit in (None, 2))
        return exit == 3 or self.seen.debt or holds or self.command in SILENT and self._unsure(returncode)

    def _unsure(self, returncode: int) -> bool:
        """Whether burst didn't tell its whole end."""
        exit = self._exit(returncode)
        if exit is None or self._broken or self._lines.rest > 0 or self.seen.contradiction(exit):
            return True
        return returncode < 0 or not self.seen.explains(exit)

    def _error(self, message: str, returncode: int, debt: bool = False) -> BurstError:
        return BurstError(message, exit=self._exit(returncode), debt=debt or self._debt(returncode), results=tuple(self.seen.results), sessions=tuple(self.seen.sessions), problem=self.seen.problem, stderr_tail=self.tail.text())
