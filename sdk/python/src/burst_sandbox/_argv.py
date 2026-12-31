from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal, TypedDict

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

_JOB: Final[Mapping[str, str]] = {
    "repo": "repo",
    "profiles": "profile",
    "ttl": "ttl",
    "timeout": "timeout",
    "size": "size",
    "patch": "patch",
    "allow_binary": "allow-binary",
    "retry_after_start": "retry-after-start",
    "no_collect_on_cancel": "no-collect-on-cancel",
    "setup": "setup",
    "env_file": "env-file",
    "include": "include",
    "include_ignored": "include-ignored",
    "strict": "strict",
    "reports": "report",
    "attempts": "attempts",
    "max_log": "max-log",
}


def _flags(command: str, options: Mapping[str, Any], known: Mapping[str, str]) -> list[str]:
    """Each value is a part of its flag, so one that starts with a dash stays a value."""
    out: list[str] = []
    for name in options:
        if name not in known:
            raise TypeError(f"{command}() got an unexpected keyword argument {name!r}")
    for name, flag in known.items():
        value = options.get(name)
        if value is None or value is False:
            continue
        if value is True:
            out.append(f"--{flag}")
        elif isinstance(value, int):
            out.append(f"--{flag}={_whole(name, value)}")
        elif isinstance(value, str):
            out.append(f"--{flag}={value}")
        elif isinstance(value, Sequence) and not isinstance(value, bytes):
            if name == "profiles":
                out.append(f"--{flag}={','.join(value)}")
            else:
                out.extend(f"--{flag}={one}" for one in value)
        else:
            raise BurstError(f"{name} can't be {value!r}")
    return out


def _whole(name: str, value: object) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise BurstError(f"{name} must be a whole number, got {value!r}")
    return value


def _lease(id: str) -> str:
    """An ID often comes from somewhere else. One with a dash in front would be a flag."""
    if not isinstance(id, str) or id == "" or id.startswith("-"):
        raise BurstError(f"{id!r} is not a lease ID")
    return id


def _guest(command: Sequence[str]) -> list[str]:
    if isinstance(command, str) or not command:
        raise BurstError('want the command as a list, such as ["pytest", "-q"]')
    return ["--", *command]


def run(command: Sequence[str], options: Mapping[str, Any]) -> Invocation:
    return Invocation(("run", "--json", *_flags("run", options, {**_JOB, "name": "name"}), *_guest(command)))


def wave(jobs: Sequence[JobInput] | None, shards: int | None, command: Sequence[str] | None, options: Mapping[str, Any]) -> Invocation:
    args = ["wave", "--json", *_flags("wave", options, {**_JOB, "parallel": "parallel"})]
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


def collect(lease: str, options: Mapping[str, Any]) -> Invocation:
    return Invocation(("collect", "--json", *_flags("collect", options, {"wait": "wait", "out": "out"}), _lease(lease)))


def status(lease: str | None, wave: str | None) -> Invocation:
    if lease is not None and wave is not None:
        raise BurstError("status takes a lease or a wave, not both")
    return Invocation(("status", "--json", *([f"--wave={wave}"] if wave is not None else []), *([_lease(lease)] if lease is not None else [])))


def cancel(lease: str | None, wave: str | None, all: bool) -> Invocation:
    if (lease is not None) + (wave is not None) + all != 1:
        raise BurstError("cancel takes one of a lease, a wave, or all=True")
    target = _lease(lease) if lease is not None else f"--wave={wave}" if wave is not None else "--all"
    return Invocation(("cancel", "--json", target))


def apply(lease: str, options: Mapping[str, Any]) -> Invocation:
    known = {"check": "check", "force": "force", "three_way": "3way", "repo": "repo", "allow_paths": "allow-path"}
    return Invocation(("apply", "--json", *_flags("apply", options, known), _lease(lease)))


def reap(options: Mapping[str, Any]) -> Invocation:
    return Invocation(("reap", "--json", *_flags("reap", options, {"dry_run": "dry-run", "stateless": "stateless"})))


def doctor(options: Mapping[str, Any]) -> Invocation:
    return Invocation(("doctor", "--json", *_flags("doctor", options, {"reaper": "reaper"})))
