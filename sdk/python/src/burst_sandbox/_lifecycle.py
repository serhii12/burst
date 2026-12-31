from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Final, Literal

#: Where a child is in its life.
Stage = Literal["starting", "running", "stopping", "aborting", "exited"]

#: What can happen to a child. "stop" is the wish of the caller, "interrupt" a signal to this
#: process, "abort" gives up on the cleanup, and "wake" ends the time of an Action.
Happening = Literal["spawned", "stop", "interrupt", "abort", "wake", "closed"]


@dataclass(frozen=True)
class Action:
    """What to do about it. Every signal is a SIGTERM to burst alone, and burst counts them."""

    signal: bool = False
    #: Come back with "wake" after this many seconds.
    wake_in: float | None = None


@dataclass(frozen=True)
class State:
    stage: Stage = "starting"
    #: When the first signal went out.
    stopped_at: float = 0.0
    #: Somebody asked for it before its time had come.
    wants: Literal["nothing", "stop", "abort"] = "nothing"


#: burst takes two signals within a second for one. This is a little more, for a slow machine.
ABORT_AFTER: Final = 1.25


def step(s: State, now: float, what: Happening) -> tuple[State, Action]:
    """The whole table. Nothing here ever sends a SIGKILL, because that leaves the sandbox behind."""
    if what == "closed":
        return replace(s, stage="exited"), Action()
    if s.stage == "starting" and what != "wake":
        if what != "spawned":
            return replace(s, wants="abort" if "abort" in (what, s.wants) else "stop"), Action()
        return (replace(s, stage="running"), Action()) if s.wants == "nothing" else _halt(s, now)
    if s.stage == "running" and what not in ("spawned", "wake"):
        return _halt(replace(s, wants="abort" if what == "abort" else "stop"), now)
    if s.stage == "stopping":
        left = s.stopped_at + ABORT_AFTER - now
        give_up = what == "abort" or what == "wake" and s.wants == "abort"
        if give_up and left > 0:
            return replace(s, wants="abort"), Action(wake_in=left)
        # A second Ctrl-C right after the first one is the same key press.
        if give_up or what == "interrupt" and left <= 0:
            return replace(s, stage="aborting"), Action(signal=True)
    return s, Action()


def _halt(s: State, now: float) -> tuple[State, Action]:
    return replace(s, stage="stopping", stopped_at=now), Action(signal=True, wake_in=ABORT_AFTER if s.wants == "abort" else None)
