from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "sdk" / "python" / "src"))


class Case(unittest.TestCase):
    def scratch(self) -> Path:
        dir = tempfile.TemporaryDirectory(prefix="burst-sdk-")
        self.addCleanup(dir.cleanup)
        return Path(dir.name).resolve()

    def fake(self, body: str) -> str:
        """Makes a burst out of a few lines of Python."""
        return str(executable(self.scratch() / "burst", FAKE + body))


# The start of every fake burst. It counts its signals and can wait for one.
FAKE = f"""#!{sys.executable} -I
import json, os, signal, sys, time
at = []
signal.signal(signal.SIGTERM, lambda *_: at.append(time.monotonic()))
def signals(n):
    while len(at) < n:
        time.sleep(0.005)
def write(fd, raw):
    while raw:
        raw = raw[os.write(fd, raw):]
def say(v): write(1, v if isinstance(v, bytes) else json.dumps(v).encode() + b"\\n")
def event(text, event="log"): say({{"time": "2026-12-31T00:00:00Z", "event": event, "text": text}})
def result(task): say({{"event": "result", "task": task, "outcome": "canceled", "cleanup": "confirmed"}})
def done(exit): say({{"event": "done", "wave": f"w{{len(at)}}", "exit": exit}}); os._exit(exit)
"""


def executable(path: Path, text: str) -> Path:
    path.write_text(text)
    path.chmod(0o755)
    return path


class Machine:
    """One machine with a home, a repo, and a config that knows only the cloud in memory."""

    def __init__(self, dir: Path, real: str, simulated: str) -> None:
        self.dir = dir
        self.repo = dir / "repo"
        self.config = dir / "config" / "burst" / "config.json"
        for name in ("repo", "home", "tmp"):
            (dir / name).mkdir()
        env = f"export HOME='{dir}/home' XDG_CONFIG_HOME='{dir}/config' XDG_STATE_HOME='{dir}/state' XDG_CACHE_HOME='{dir}/cache' TMPDIR='{dir}/tmp'\n"

        def wrap(name: str, binary: str, more: str = "") -> str:
            return str(executable(dir / name, f"#!/bin/sh\n{env}{more}exec '{binary}' \"$@\"\n"))

        #: The burst that people get.
        self.real = wrap("real", real)
        #: The same command with a cloud in memory, made by "go test -c".
        self.simulated = wrap("simulated", simulated, "export BURST_SDK_TEST_HELPER=1\n")
        #: The same, but no sandbox can be deleted.
        self.stuck = wrap("stuck", simulated, "export BURST_SDK_TEST_HELPER=1 BURST_SDK_TEST_FAIL=delete\n")
        (self.repo / "a.txt").write_text("one\n")
        self.git("init", "-q")
        self.git("add", "-A")
        self.git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "x")

    def git(self, *args: str) -> None:
        subprocess.run(["git", *args], cwd=self.repo, check=True, env={"PATH": os.environ["PATH"], "HOME": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"})

    def init(self) -> None:
        subprocess.run([self.real, "init"], check=True, stderr=subprocess.DEVNULL)
        config: dict[str, Any] = json.loads(self.config.read_text())
        config["accounts"] = {"main": {"provider": "fake", "account_id": "acct-fake", "key_file": "secrets/fake.key", "max_live": 10}}
        config["profiles"] = {"fast": {"account": "main"}}
        config["order"] = ["fast"]
        self.config.write_text(json.dumps(config))
        key = self.config.parent / "secrets" / "fake.key"
        key.write_text("key-of-the-fake-cloud\n")
        key.chmod(0o600)


def build(dir: Path) -> tuple[str, str]:
    """Builds both binaries once for each test module. CI can hand them over instead."""

    def go(name: str, given: str | None, *args: str) -> str:
        path = given or str(dir / name)
        if given is None:
            subprocess.run(["go", *args[:-1], "-o", path, args[-1]], cwd=ROOT, check=True)
        return path

    return go("burst", os.environ.get("BURST_BIN"), "build", "./cmd/burst"), go("burst-fake", os.environ.get("BURST_FAKE_BIN"), "test", "-c", "./internal/app")
