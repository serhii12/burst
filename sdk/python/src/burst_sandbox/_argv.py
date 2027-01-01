from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Literal, TypedDict

from ._errors import BurstError
from ._records import JobInput


class JobOptions(TypedDict, total=False):
    """The flags that run and wave share."""

    #: Top directory of the Git working tree. Default: the working directory.
    repo: str
    #: Profiles to use, in order.
    profiles: Sequence[str]
    #: Hard life of each sandbox, such as "45m".
    ttl: str
    #: Time limit of each job, such as "30m".
    timeout: str
    size: Literal["s", "m", "l"]
    #: "always" makes an empty patch a failure.
    patch: Literal["auto", "always", "never"]
    allow_binary: bool
    #: Try again when a sandbox is lost while the job runs.
    retry_after_start: bool
    #: Bring no patch home after a cancel.
    no_collect_on_cancel: bool
    #: A bash line before the job.
    setup: str
    #: File with KEY=VALUE lines for the job.
    env_file: str
    #: Untracked paths to send too.
    include: Sequence[str]
    include_ignored: bool
    #: Fail when a submodule is left out.
    strict: bool
    #: Files or directories to bring home.
    reports: Sequence[str]
    #: Tries for each job before it starts.
    attempts: int
    #: Log limit of each job in bytes.
    max_log: int
    #: Limit of all reports of a job in bytes, up to 256 MiB.
    max_report: int


class RunOptions(JobOptions, total=False):
    #: Name of the job in the output.
    name: str


class WaveOptions(JobOptions, total=False):
    #: Sandboxes at once.
    parallel: int


class CollectOptions(TypedDict, total=False):
    #: Wait for a process that still holds the lease.
    wait: bool
    #: Copy the results into this directory.
    out: str


class ApplyOptions(TypedDict, total=False):
    #: Change nothing, only say what would happen.
    check: bool
    #: Accept the warnings.
    force: bool
    #: Merge when the tree has moved on.
    three_way: bool
    #: Default: the tree that the job started from.
    repo: str
    #: Protected paths to accept, each one exactly.
    allow_paths: Sequence[str]


class ReapOptions(TypedDict, total=False):
    dry_run: bool
    #: Settle no local lease, for a host that runs no jobs.
    stateless: bool


class DoctorOptions(TypedDict, total=False):
    #: Check a host that only deletes.
    reaper: bool


@dataclass(frozen=True)
class Invocation:
    """One call of the binary."""

    args: tuple[str, ...]
    stdin: bytes | None = None


MAX_JOBS: Final = 10_000
MAX_JOB_LINE: Final = 32 * 1024

#: What an option takes. "joined" is one flag with commas, "each" one flag for each string.
Kind = Literal["switch", "count", "text", "each", "joined"]
Flags = Mapping[str, tuple[str, Kind]]

_JOB: Final[Flags] = {
    "repo": ("repo", "text"),
    "profiles": ("profile", "joined"),
    "ttl": ("ttl", "text"),
    "timeout": ("timeout", "text"),
    "size": ("size", "text"),
    "patch": ("patch", "text"),
    "allow_binary": ("allow-binary", "switch"),
    "retry_after_start": ("retry-after-start", "switch"),
    "no_collect_on_cancel": ("no-collect-on-cancel", "switch"),
    "setup": ("setup", "text"),
    "env_file": ("env-file", "text"),
    "include": ("include", "each"),
    "include_ignored": ("include-ignored", "switch"),
    "strict": ("strict", "switch"),
    "reports": ("report", "each"),
    "attempts": ("attempts", "count"),
    "max_log": ("max-log", "count"),
    "max_report": ("max-report", "count"),
}


def _flags(command: str, options: Mapping[str, object], known: Flags) -> list[str]:
    out: list[str] = []
    for name in options:
        if name not in known:
            raise TypeError(f"{command}() got an unexpected keyword argument {name!r}")
    for name, (flag, kind) in known.items():
        value = options.get(name)
        if value is not None:
            out.extend(_flag(name, flag, kind, value))
    return out


def _flag(name: str, flag: str, kind: Kind, value: object) -> list[str]:
    """Each value is a part of its flag, so one that starts with a dash stays a value.

    No error repeats a value, here and below, because it may be a secret in the wrong place.
    """
    match kind:
        case "switch":
            if not isinstance(value, bool):
                raise BurstError(f"{name} must be True or False")
            return [f"--{flag}"] if value else []
        case "count":
            return [f"--{flag}={_whole(name, value)}"]
        case "text":
            if not isinstance(value, str):
                raise BurstError(f"{name} must be a string")
            return [f"--{flag}={value}"]
        case "each":
            return [f"--{flag}={one}" for one in _strings(name, value)]
        case "joined":
            return [f"--{flag}={','.join(_strings(name, value))}"]


def _strings(name: str, value: object) -> list[str]:
    """A string is a sequence of strings too, and never meant as one."""
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray, memoryview)):
        strings = [one for one in value if isinstance(one, str)]
        if len(strings) == len(value):
            return strings
    raise BurstError(f"{name} must be a list of strings")


def _whole(name: str, value: object) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise BurstError(f"{name} must be a whole number")
    return value


def _lease(id: str) -> str:
    """An ID often comes from somewhere else. One with a dash in front would be a flag."""
    return _word("a lease ID", id)


def _word(what: str, value: str) -> str:
    if not isinstance(value, str) or value == "" or value.startswith("-"):
        raise BurstError(f"{what} must be a string that is not empty and starts with no dash")
    return value


def _guest(command: Sequence[str]) -> list[str]:
    if isinstance(command, str) or not command:
        raise BurstError('want the command as a list, such as ["pytest", "-q"]')
    return ["--", *_strings("the command", command)]


def run(command: Sequence[str], options: Mapping[str, object]) -> Invocation:
    return Invocation(("run", "--json", *_flags("run", options, {**_JOB, "name": ("name", "text")}), *_guest(command)))


def wave(jobs: Sequence[JobInput] | None, shards: int | None, command: Sequence[str] | None, options: Mapping[str, object]) -> Invocation:
    args = ["wave", "--json", *_flags("wave", options, {**_JOB, "parallel": ("parallel", "count")})]
    if jobs is not None:
        if shards is not None or command is not None:
            raise BurstError("a wave has jobs, or shards and a command, not both")
        return Invocation((*args, "--jobs=-"), _job_lines(jobs))
    if shards is None or command is None:
        raise BurstError("a wave needs jobs, or shards and a command")
    if not 1 <= _whole("shards", shards) <= MAX_JOBS:
        raise BurstError(f"shards must be 1 to {MAX_JOBS}")
    return Invocation((*args, f"--shards={shards}", *_guest(command)))


def _job_lines(jobs: Sequence[JobInput]) -> bytes:
    """burst reads the lines before it makes any sandbox. A limit that is broken here has a name and a line."""
    if not 1 <= len(jobs) <= MAX_JOBS:
        raise BurstError(f"a wave has 1 to {MAX_JOBS} jobs, got {len(jobs)}")
    lines = []
    for n, job in enumerate(jobs, 1):
        line = json.dumps(job, ensure_ascii=False, separators=(",", ":")).encode() + b"\n"
        if len(line) > MAX_JOB_LINE:
            raise BurstError(f"job {n} has {len(line)} bytes as JSON, the limit is {MAX_JOB_LINE}")
        lines.append(line)
    return b"".join(lines)


def collect(lease: str, options: Mapping[str, object]) -> Invocation:
    return Invocation(("collect", "--json", *_flags("collect", options, {"wait": ("wait", "switch"), "out": ("out", "text")}), _lease(lease)))


def status(lease: str | None, wave: str | None) -> Invocation:
    if lease is not None and wave is not None:
        raise BurstError("status takes a lease or a wave, not both")
    return Invocation(("status", "--json", *(_flag("wave", "wave", "text", wave) if wave is not None else []), *([_lease(lease)] if lease is not None else [])))


def cancel(lease: str | None, wave: str | None, all: bool) -> Invocation:
    everything = _flag("all", "all", "switch", all)
    if (lease is not None) + (wave is not None) + len(everything) != 1:
        raise BurstError("cancel takes one of a lease, a wave, or all=True")
    target = [_lease(lease)] if lease is not None else _flag("wave", "wave", "text", wave) if wave is not None else everything
    return Invocation(("cancel", "--json", *target))


def apply(lease: str, options: Mapping[str, object]) -> Invocation:
    known: Flags = {"check": ("check", "switch"), "force": ("force", "switch"), "three_way": ("3way", "switch"), "repo": ("repo", "text"), "allow_paths": ("allow-path", "each")}
    return Invocation(("apply", "--json", *_flags("apply", options, known), _lease(lease)))


def up(profile: str, options: Mapping[str, object]) -> Invocation:
    known: Flags = {
        "name": ("name", "text"),
        "ttl": ("ttl", "text"),
        "size": ("size", "text"),
        "upload": ("upload", "switch"),
        "repo": ("repo", "text"),
        "include": ("include", "each"),
        "hook": ("hook", "text"),
    }
    return Invocation(("up", "--json", *_flag("profile", "profile", "text", profile), *_flags("up", options, known)))


def ls(all: bool) -> Invocation:
    return Invocation(("ls", "--json", *_flag("all", "all", "switch", all)))


def down(name: str | None, lease: str | None, all: bool) -> Invocation:
    everything = _flag("all", "all", "switch", all)
    if (name is not None) + (lease is not None) + len(everything) != 1:
        raise BurstError("down takes one of a name, a lease, or all=True")
    target = [_word("a name", name)] if name is not None else [_lease(lease)] if lease is not None else everything
    return Invocation(("down", "--json", *target))


def reap(options: Mapping[str, object]) -> Invocation:
    return Invocation(("reap", "--json", *_flags("reap", options, {"dry_run": ("dry-run", "switch"), "stateless": ("stateless", "switch")})))


def doctor(options: Mapping[str, object]) -> Invocation:
    return Invocation(("doctor", "--json", *_flags("doctor", options, {"reaper": ("reaper", "switch")})))
