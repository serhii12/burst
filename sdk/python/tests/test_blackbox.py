from __future__ import annotations

import asyncio
import json
import os
import shutil
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any

from support import Case, Machine, build

from burst_sandbox import AsyncBurst, Burst, BurstError, EventRecord, Stop


class Blocking:
    """AsyncBurst with the methods of Burst, so that one test can check both."""

    def __init__(self, **options: Any) -> None:
        self._burst = AsyncBurst(**options)

    def __getattr__(self, name: str) -> Callable[..., Any]:
        return lambda *args, **options: asyncio.run(getattr(self._burst, name)(*args, **options))


def both(*bursts: Any) -> tuple[Any, ...]:
    return bursts


class BlackBox(Case):
    dir: Path
    real: str
    simulated: str

    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = Path(tempfile.mkdtemp(prefix="burst-sdk-"))
        cls.addClassCleanup(shutil.rmtree, cls.dir)
        cls.real, cls.simulated = build(cls.dir)

    def machine(self, init: bool = True) -> Machine:
        m = Machine(self.scratch(), self.real, self.simulated)
        if init:
            m.init()
        self.addCleanup(lambda: self.assertEqual(os.listdir(m.dir / "tmp"), [], "left in the temporary directory"))
        return m


class WhatPeopleGet(BlackBox):
    def test_without_a_config(self) -> None:
        m = self.machine(init=False)
        for b in both(Burst(binary=m.real, cwd=m.repo), Blocking(binary=m.real, cwd=m.repo)):
            refused = b.run(["true"])
            self.assertEqual((refused.exit, refused.debt, refused.problem["code"], refused.problem["next"], refused.result), (4, False, "config", "burst init", None))
            doctor = b.doctor()
            self.assertEqual((doctor.exit, {c["check"]: c["level"] for c in doctor.checks}["config"]), (4, "fail"))

    def test_with_a_config(self) -> None:
        m = self.machine()
        lost = "l" + "0" * 20
        for b in both(Burst(binary=m.real, cwd=m.repo), Blocking(binary=m.real, cwd=m.repo)):
            status = b.status()
            self.assertEqual((status.exit, status.debt, status.leases, status.problem), (0, False, (), None))
            for got in (b.status(lost), b.cancel(lost), b.collect(lost), b.apply(lost)):
                self.assertEqual((got.exit, got.problem["code"]), (4, "not_found"))
            doctor = b.doctor()  # this binary knows no cloud with the name "fake"
            self.assertEqual((doctor.exit, {c["check"]: c["level"] for c in doctor.checks}["profiles"]), (1, "fail"))
            self.assertEqual({c["check"]: c.get("next") for c in doctor.checks}["reaper"], "burst print cron")
        wrong = Burst(binary=m.real, config="/nowhere/config.json").status()
        assert wrong.problem is not None
        self.assertIn("/nowhere", wrong.problem["message"])

    def test_a_dry_sweep_without_an_account(self) -> None:
        m = self.machine()
        bare = m.config.with_name("bare.json")
        bare.write_text(json.dumps({**json.loads(m.config.read_text()), "accounts": {}, "profiles": {}, "order": []}))
        bare.chmod(0o600)
        for b in both(Burst(binary=m.real, config=str(bare)), Blocking(binary=m.real, config=str(bare))):
            got = b.reap(dry_run=True)
            self.assertEqual((got.exit, got.report["accounts"]), (0, []))


class WithACloudInMemory(BlackBox):
    def journey(self, b: Any, m: Machine) -> None:
        log: list[str] = []
        got = b.run(["bash", "-c", "echo größe; echo two >> a.txt"], name="edit", on_event=lambda e: log.append(e["text"]) if e["event"] == "log" else None)
        self.assertEqual((got.exit, got.debt, "".join(log)), (0, False, "größe\n"))
        self.assertEqual([got.result[k] for k in ("outcome", "cleanup", "verdict")], ["ok", "confirmed", "clean"])
        lease = got.result["lease"]
        self.assertEqual(got.result["next"], f"burst apply {lease} --check")
        leases = b.status().leases
        self.assertEqual([(x["lease"], x["task"], x["phase"], x["debt"], x["patch"]) for x in leases], [(lease, "edit", "deleted", False, got.result["patch"])])
        self.assertEqual(b.status(wave=got.wave).leases, leases)
        dry = b.apply(lease, check=True)
        self.assertEqual((dry.exit, [f["path"] for f in dry.verdict["files"]], (m.repo / "a.txt").read_text()), (0, ["a.txt"], "one\n"))
        self.assertEqual((b.apply(lease).exit, (m.repo / "a.txt").read_text()), (0, "one\ntwo\n"))
        again = b.apply(lease)
        self.assertEqual((again.exit, again.problem["code"]), (1, "failed"))
        out = m.dir / "out"
        home = b.collect(lease, out=str(out))
        self.assertEqual((home.exit, home.result["lease"], (out / "out.log").read_text()), (0, lease, "größe\n"))
        twice = b.collect(lease, out=str(out))
        self.assertEqual((twice.exit, twice.problem["code"], twice.result["outcome"]), (2, "infra", "ok"))
        sweep = b.reap()
        self.assertEqual((sweep.exit, [(a["account"], a["list_ok"]) for a in sweep.report["accounts"]]), (0, [("fake/acct-fake", True)]))
        self.assertEqual(b.doctor().exit, 0)

    def test_a_job_its_patch_and_its_lease(self) -> None:
        m = self.machine()
        self.journey(Burst(binary=m.simulated, cwd=m.repo), m)

    def test_a_job_its_patch_and_its_lease_with_asyncio(self) -> None:
        m = self.machine()
        self.journey(Blocking(binary=m.simulated, cwd=m.repo), m)

    def test_waves_and_a_job_that_fails(self) -> None:
        m = self.machine()
        for b in both(Burst(binary=m.simulated, cwd=m.repo), Blocking(binary=m.simulated, cwd=m.repo)):
            got = b.wave([{"name": "good", "argv": ["true"], "no_patch": True}, {"name": "bad", "command": "exit 3"}], parallel=2)
            self.assertEqual((got.exit, [(r["task"], r["outcome"], r["exit"]) for r in got.results]), (1, [("good", "ok", 0), ("bad", "job_failed", 3)]))
            self.assertIsNone(got.problem)
            live: list[str] = []
            mixed = b.wave([{"name": "slow", "command": "sleep 4"}, {"name": "quick", "argv": ["true"]}], patch="never", parallel=2, on_result=lambda r: live.append(f"{r['task']} {r['cleanup']}"))
            self.assertEqual((live, [(r["index"], r["task"]) for r in mixed.results]), (["quick confirmed", "slow confirmed"], [(0, "slow"), (1, "quick")]))
            said: set[str] = set()
            got = b.wave(shards=3, command=["echo", "{i}/{n}"], patch="never", on_event=lambda e: said.add(e["text"]) if e["event"] == "log" else None)
            self.assertEqual((got.exit, len(got.results), said), (0, 3, {"1/3\n", "2/3\n", "3/3\n"}))

    def test_a_stop_brings_the_work_home_and_deletes_the_sandbox(self) -> None:
        m, stop = self.machine(), Stop()
        job = ["bash", "-c", "echo work > w.txt; echo up; sleep 60"]
        got = Burst(binary=m.simulated, cwd=m.repo).run(job, stop=stop, on_event=lambda e: stop.stop() if e["event"] == "log" else None)
        assert got.result is not None
        self.assertEqual((got.exit, got.debt, got.result["outcome"], got.result["cleanup"]), (130, False, "canceled", "confirmed"))
        self.assertIn("patch", got.result)

        async def main() -> None:
            up = asyncio.Event()

            def on_event(e: EventRecord) -> None:
                if e["event"] == "log":
                    up.set()

            task = asyncio.create_task(AsyncBurst(binary=m.simulated, cwd=m.repo).run(job, on_event=on_event))
            await up.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        asyncio.run(main())
        leases = Burst(binary=m.simulated, cwd=m.repo).status().leases
        self.assertEqual([(x["outcome"], x["cleanup"], x["debt"], "patch" in x) for x in leases], [("canceled", "confirmed", False, True)] * 2)

    def test_a_sandbox_that_can_not_be_deleted_is_a_debt_until_a_collect(self) -> None:
        m = self.machine()

        async def main() -> str:
            """Cancels a call whose sandbox stays."""
            up = asyncio.Event()
            task = asyncio.create_task(AsyncBurst(binary=m.stuck, cwd=m.repo).run(["bash", "-c", "echo up; sleep 60"], patch="never", on_event=lambda e: up.set() if e["event"] == "log" else None))
            await up.wait()
            task.cancel()
            with self.assertRaises(BurstError) as caught:
                await task
            err = caught.exception
            self.assertEqual((err.exit, err.debt, err.results[0]["cleanup"]), (3, True, "blocked"))
            return err.results[0]["lease"]

        lease = asyncio.run(main())
        b = Burst(binary=m.simulated, cwd=m.repo)
        self.assertEqual((b.status().exit, b.status().debt), (0, True))
        b.collect(lease)
        self.assertFalse(b.status().debt)

    def test_a_session_from_up_to_down(self) -> None:
        m = self.machine()
        for b in both(Burst(binary=m.simulated, cwd=m.repo), Blocking(binary=m.simulated, cwd=m.repo)):
            got = b.up(profile="fast", name="dev", ttl="1h")
            self.assertEqual((got.exit, got.debt, got.problem, got.session["name"], got.session["managed"]), (0, False, None, "dev", True))
            lease = got.session["lease"]
            self.assertEqual([(s["lease"], s["debt"]) for s in b.ls().sessions], [(lease, False)])
            self.assertEqual([(x["kind"], x["debt"]) for x in b.status(lease).leases], [("session", False)])
            for refused in (b.collect(lease), b.apply(lease), b.cancel(lease)):
                self.assertEqual((refused.exit, refused.problem["next"]), (4, f"burst down {lease}"))
            twice = b.up(profile="fast", name="dev")
            self.assertEqual((twice.exit, twice.debt, twice.problem["next"], twice.session), (4, False, "burst ls", None))
            ended = b.down(name="dev")
            self.assertEqual((ended.exit, ended.debt, [(s["lease"], s["phase"]) for s in ended.sessions]), (0, False, [(lease, "deleted")]))
            self.assertEqual((b.down(lease=lease).exit, b.down(name="dev").problem["code"], b.down(all=True).sessions), (0, "not_found", ()))
            refused = b.up(profile="fast", ttl="1m")
            self.assertEqual((refused.exit, refused.debt, refused.problem["code"]), (4, False, "usage"))


if __name__ == "__main__":
    unittest.main()
