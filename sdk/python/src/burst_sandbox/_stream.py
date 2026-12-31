from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any, Final, cast, get_args

from ._records import (
    REQUIRED,
    CheckRecord,
    DoneRecord,
    ErrorRecord,
    EventRecord,
    ExitCode,
    ReapReportRecord,
    ResultRecord,
    StatusRecord,
    VerdictRecord,
)

#: The longest record that the SDK takes. A log event of burst is far smaller.
MAX_LINE: Final = 8 * 1024 * 1024
#: How much of the end of stderr is kept.
MAX_STDERR: Final = 64 * 1024


class Lines:
    """Cuts bytes into lines. A character that spans two chunks is never decoded in halves."""

    def __init__(self) -> None:
        self._parts: list[bytes] = []
        #: How many bytes came after the last line. Each record ends with a newline, so want 0.
        self.rest = 0

    def push(self, chunk: bytes) -> Iterator[str]:
        """Yields the lines that chunk ends. It raises on a line that is too long or not UTF-8."""
        first, *more = chunk.split(b"\n")
        self._add(first)
        for part in more:
            line = b"".join(self._parts)
            self._parts, self.rest = [], 0
            yield line.decode()
            self._add(part)

    def _add(self, part: bytes) -> None:
        self.rest += len(part)
        if self.rest > MAX_LINE:
            raise ValueError(f"a record has more than {MAX_LINE} bytes")
        if part:
            self._parts.append(part)


class Tail:
    """Keeps the end of a stream."""

    def __init__(self) -> None:
        self._kept = bytearray()

    def add(self, chunk: bytes) -> None:
        self._kept += chunk[-MAX_STDERR:]
        if len(self._kept) > 2 * MAX_STDERR:
            del self._kept[:-MAX_STDERR]

    def text(self) -> str:
        return self._kept[-MAX_STDERR:].decode(errors="replace")


_BY_EVENT: Final = {"result": "ResultRecord", "done": "DoneRecord", "status": "StatusRecord", "error": "ErrorRecord"}


def decode(line: str) -> tuple[str, dict[str, Any]]:
    """Reads one record. It wants the required fields, and takes others that it doesn't know."""
    record = json.loads(line)
    if not isinstance(record, dict):
        raise ValueError("a record is no object")
    if "event" in record:
        kind = _BY_EVENT.get(str(record["event"]), "EventRecord")
    elif "check" in record:
        kind = "CheckRecord"
    else:
        kind = "ReapReportRecord" if "accounts" in record else "VerdictRecord"
    missing = [name for name in REQUIRED[kind] if name not in record]
    if missing:
        raise ValueError(f"a {kind} misses {', '.join(missing)}")
    return kind, record


class Seen:
    """Everything that a command said, but for its events. Those would grow with the log."""

    def __init__(self) -> None:
        self.results: list[ResultRecord] = []
        self.leases: list[StatusRecord] = []
        self.checks: list[CheckRecord] = []
        self.done: DoneRecord | None = None
        self.verdict: VerdictRecord | None = None
        self.report: ReapReportRecord | None = None
        self.problem: ErrorRecord | None = None
        #: Whether burst said anything at all.
        self.any = False

    @property
    def settled(self) -> bool:
        """Whether burst told its end itself. A crash looks like exit code 2 and tells nothing."""
        return self.done is not None or self.problem is not None or self.report is not None

    def add(self, line: str) -> EventRecord | None:
        """Takes one record. It returns an event for the observer."""
        kind, record = decode(line)
        self.any = True
        if self.done is not None:
            raise ValueError("a record came after the last one")
        match kind:
            case "EventRecord":
                return cast(EventRecord, record)
            case "ResultRecord":
                self.results.append(cast(ResultRecord, record))
            case "StatusRecord":
                self.leases.append(cast(StatusRecord, record))
            case "CheckRecord":
                self.checks.append(cast(CheckRecord, record))
            case "DoneRecord":
                self.done = cast(DoneRecord, record)
            case "VerdictRecord":
                self.verdict = cast(VerdictRecord, record)
            case "ReapReportRecord":
                self.report = cast(ReapReportRecord, record)
            case "ErrorRecord":
                self.problem = cast(ErrorRecord, record)
        return None

    def told(self) -> ExitCode | None:
        """The exit code in the last record."""
        last = self.done or self.problem
        return last["exit"] if last is not None else None

    def mismatch(self, exit: ExitCode, command: str) -> str | None:
        """Says what doesn't fit between the records and the exit code of the process, or nothing."""
        told = self.told()
        if told is not None and told != exit:
            return f"burst ended with {exit}, but its last record says {told}"
        if told is not None or command == "doctor" or command == "reap" and self.report is not None:
            return None
        if exit != 0 or command in HOLDS:
            return f"burst ended with {exit} and never said why"
        return None


#: The commands that can leave a sandbox behind when they break.
HOLDS: Final = frozenset({"run", "wave", "collect", "reap"})
EXITS: Final[frozenset[int]] = frozenset(get_args(ExitCode))
