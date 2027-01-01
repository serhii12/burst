from __future__ import annotations

import copy
import json
import math
from collections.abc import Iterator
from typing import Final, cast, get_args

from ._records import (
    FORMS,
    CheckRecord,
    DoneRecord,
    ErrorRecord,
    EventRecord,
    ExitCode,
    ReapReportRecord,
    ResultRecord,
    SessionRecord,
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


_BY_EVENT: Final = {
    "result": "ResultRecord",
    "done": "DoneRecord",
    "status": "StatusRecord",
    "session": "SessionRecord",
    "error": "ErrorRecord",
    "version": "VersionRecord",
    "demo": "DemoRecord",
}


def _check(at: str, value: object, form: object) -> None:
    """Raises on a value that doesn't fit. A field that this version doesn't know is fine."""
    if isinstance(form, str):
        if form.endswith("[]"):
            if not isinstance(value, list):
                raise ValueError(f"{at} is no list")
            for n, one in enumerate(value):
                _check(f"{at}[{n}]", one, form.removesuffix("[]"))
        elif form in FORMS and form != "EventKind":
            _check(at, value, FORMS[form])
        elif not _fits(value, form):
            raise ValueError(f"{at} is no {form}")
    elif isinstance(form, list):
        if not any(type(word) is type(value) and word == value for word in form):  # True == 1
            raise ValueError(f"{at} is none of its words")
    elif isinstance(form, dict):
        if not isinstance(value, dict):
            raise ValueError(f"{at} is no object")
        for key, sub in form.items():
            name = key.removesuffix("?")
            if name in value:
                _check(f"{at}.{name}", value[name], sub)
            elif name == key:
                raise ValueError(f"{at} misses {name}")


def _fits(value: object, form: str) -> bool:
    match form:
        case "string" | "EventKind":  # an observer can pass over an event that it doesn't know
            return isinstance(value, str)
        case "boolean":
            return isinstance(value, bool)
        case "number":
            return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    return isinstance(value, int) and not isinstance(value, bool) and (form == "integer" or value >= 0)


def decode(line: str) -> tuple[str, dict[str, object]]:
    """Reads one record and checks every field that this version knows."""
    record: object = json.loads(line)
    if not isinstance(record, dict):
        raise ValueError("a record is no object")
    if "event" in record:
        kind = _BY_EVENT.get(str(record["event"]), "EventRecord")
    elif "check" in record:
        kind = "CheckRecord"
    else:
        kind = "ReapReportRecord" if "accounts" in record else "VerdictRecord"
    _check(kind, record, kind)
    return kind, record


_SUMMED: Final = ("EventRecord*", "ResultRecord*", "ErrorRecord", "DoneRecord")
#: In a wave, one job ends while others run.
_STREAMED: Final = ("EventRecord|ResultRecord*", "ErrorRecord", "DoneRecord")

#: The records of each command in their order. One with a star may come many times.
_ORDER: Final[dict[str, tuple[str, ...]]] = {
    "run": _SUMMED,
    "wave": _STREAMED,
    "collect": _SUMMED,
    "status": ("StatusRecord*", "ErrorRecord"),
    "apply": ("VerdictRecord", "ErrorRecord"),
    "reap": ("ReapReportRecord", "ErrorRecord"),
    "doctor": ("CheckRecord*", "ErrorRecord"),
    "cancel": ("ErrorRecord",),
    "up": ("SessionRecord", "ErrorRecord"),
    "ls": ("SessionRecord*", "ErrorRecord"),
    "down": ("SessionRecord*", "ErrorRecord"),
}


class Seen:
    """Everything that a command said, but for its events. Those would grow with the log."""

    def __init__(self, command: str, many: bool = False) -> None:
        self._command = command
        self._many = many  # the call names no single session, so it may find none
        self._order = _ORDER.get(command, ())  # what may still come
        self.results: list[ResultRecord] = []
        self.leases: list[StatusRecord] = []
        self.sessions: list[SessionRecord] = []
        self.checks: list[CheckRecord] = []
        self.done: DoneRecord | None = None
        self.verdict: VerdictRecord | None = None
        self.report: ReapReportRecord | None = None
        self.problem: ErrorRecord | None = None
        #: Whether burst said anything at all.
        self.any = False
        #: Whether any record said that a sandbox may still exist. Nothing takes that back.
        self.debt = False

    @property
    def settled(self) -> bool:
        """Whether burst told its end itself. A crash looks like exit code 2 and tells nothing."""
        return self.done is not None or self.problem is not None or self.report is not None

    def add(self, line: str) -> EventRecord | ResultRecord | None:
        """Takes one record. It returns an event or a result for its observer."""
        kind, record = decode(line)
        self.any = True
        if kind in ("DoneRecord", "ErrorRecord") and record["exit"] == 3:
            self.debt = True
        place = next((n for n, name in enumerate(self._order) if kind in name.removesuffix("*").split("|")), None)
        if place is None:
            raise ValueError(f"a {kind} has no place here in the output of {self._command}")
        self._order = self._order[place if self._order[place].endswith("*") else place + 1 :]
        match kind:
            case "EventRecord":
                return cast(EventRecord, record)
            case "ResultRecord":
                self.results.append(cast(ResultRecord, record))
                # The observer gets one of its own, so nothing that it writes there reaches the outcome.
                return copy.deepcopy(self.results[-1])
            case "StatusRecord":
                self.leases.append(cast(StatusRecord, record))
            case "SessionRecord":
                self.sessions.append(cast(SessionRecord, record))
                self.debt = self.debt or bool(record["debt"])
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

    def arrange(self) -> None:
        """Puts the results into the order of the jobs. They came as the jobs ended."""
        self.results.sort(key=lambda result: result.get("index", 0))

    def told(self) -> ExitCode | None:
        """The exit code in the last record."""
        last = self.done or self.problem
        return last["exit"] if last is not None else None

    def contradiction(self, exit: ExitCode) -> str | None:
        """Says which record doesn't fit the exit code, or nothing."""
        for last in (self.problem, self.done):
            if last is not None and last["exit"] != exit:
                return f"burst ended with {exit}, but a record says {last['exit']}"
        return "burst ended with 0 after an error" if self.problem is not None and exit == 0 else None

    def explains(self, exit: ExitCode) -> bool:
        """Whether the records are a reason for this exit code of the process."""
        if self.done is not None or self.problem is not None:
            return True
        match self._command:
            case "status" | "cancel" | "ls":
                return exit == 0
            case "up":
                return exit == 0 and len(self.sessions) == 1 and "opened_at" in self.sessions[0]
            case "down":  # one that is closed says nothing about the others
                return exit == 0 and (self._many or len(self.sessions) == 1) and all(s["phase"] in ("deleted", "abandoned") for s in self.sessions)
            case "apply":
                return exit == 0 and self.verdict is not None
            case "reap":
                return self.report is not None and exit in (0, 1, 3)
            case "doctor":
                failed = any(check["level"] == "fail" for check in self.checks)
                return exit in (1, 4) if failed else exit == 0 and bool(self.checks)
        return False


#: The commands that can leave a sandbox behind when they break.
HOLDS: Final = frozenset({"run", "wave", "collect", "reap"})
#: They print no progress, so a silent end says nothing about their sandboxes.
SILENT: Final = frozenset({"up", "down"})
EXITS: Final[frozenset[int]] = frozenset(get_args(ExitCode))
