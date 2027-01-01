from __future__ import annotations

import _thread
import asyncio
import json
import os
import signal
import subprocess
import sys
import threading
import time
import unittest
from collections.abc import Callable
from contextlib import suppress
from typing import Any
from unittest import mock

from support import ROOT, Case

from burst_sandbox import AsyncBurst, Burst, BurstError, EventRecord, ResultRecord, RunOutcome, Stop, WaveOutcome
from burst_sandbox import _async, _sync
from burst_sandbox._session import MAX_STOPPED, MAX_WAITING_BYTES
from burst_sandbox._stream import MAX_LINE, MAX_STDERR

OnEvent = Callable[[EventRecord], object]


def call(adapter: str, binary: str, on_event: OnEvent | None = None) -> RunOutcome:
    if adapter == "sync":
        return Burst(binary=binary).run(["x"], on_event=on_event)
    return asyncio.run(AsyncBurst(binary=binary).run(["x"], on_event=on_event))


def setUpModule() -> None:
    # A shell starts a background job with an ignored SIGINT, and then no Ctrl-C can be tested.
    signal.signal(signal.SIGINT, signal.default_int_handler)


def handles() -> int:
    return len(os.listdir("/dev/fd"))


class Clean(Case):
    """Each test must leave no thread, no open file, no child and no handler behind."""

    def setUp(self) -> None:
        before = handles(), threading.active_count(), signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)

        def check() -> None:
            self.assertEqual((handles(), threading.active_count(), signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)), before)
            with self.assertRaises(ChildProcessError):
                os.waitpid(-1, os.WNOHANG)

        self.addCleanup(check)

    def each(self, body: str, on_event: Callable[[], OnEvent | None] = lambda: None) -> list[RunOutcome | BurstError]:
        """Runs one fake burst through both Adapters."""
        out: list[RunOutcome | BurstError] = []
        for adapter in ("sync", "async"):
            try:
                out.append(call(adapter, self.fake(body), on_event()))
            except BurstError as err:
                out.append(err)
        return out

    def failures(self, body: str, on_event: Callable[[], OnEvent | None] = lambda: None) -> list[BurstError]:
        got = self.each(body, on_event)
        errors = [err for err in got if isinstance(err, BurstError)]
        self.assertEqual(len(errors), 2, got)
        return errors


DEBT = 'say({"event": "error", "exit": 3, "code": "debt", "message": "m"})'


class BothAdapters(Clean):
    def test_records_of_another_command_and_an_exit_without_a_reason_are_errors(self) -> None:
        def fails(body: str, sync: Callable[[Burst], object], other: Callable[[AsyncBurst], Any]) -> list[BurstError]:
            binary, out = self.fake(body), []
            for start in (lambda: sync(Burst(binary=binary)), lambda: asyncio.run(other(AsyncBurst(binary=binary)))):
                with self.assertRaises(BurstError) as caught:
                    start()
                out.append(caught.exception)
            return out

        for err in fails("done(0)", lambda b: b.cancel(all=True), lambda b: b.cancel(all=True)):
            self.assertIn("DoneRecord has no place", str(err.__cause__))
        for body in ("os._exit(2)", 'say({"check": "git", "level": "ok"}); os._exit(2)', "os._exit(0)"):
            for err in fails(body, lambda b: b.doctor(), lambda b: b.doctor()):
                self.assertIn("never said why", str(err))

    def test_burst_gets_no_secret_of_this_process(self) -> None:
        texts: list[str] = []
        with mock.patch.dict(os.environ, {"BURST_SDK_TEST_MARKER": "secret"}):
            self.each("event(json.dumps(dict(os.environ))); done(0)", lambda: lambda e: texts.append(e["text"]))
        self.assertEqual(len(texts), 2)
        for text in texts:
            self.assertEqual(json.loads(text)["PATH"], os.environ["PATH"])
            self.assertNotIn("BURST_SDK_TEST_MARKER", text)

    def test_a_name_is_no_binary_whatever_path_has(self) -> None:
        dir = os.path.dirname(self.fake("done(0)"))
        with mock.patch.dict(os.environ, {"PATH": f"{dir}:{os.environ['PATH']}"}):
            for adapter in ("sync", "async"):
                with self.assertRaisesRegex(BurstError, "want the path"):
                    call(adapter, "burst")

    def test_the_queue_of_a_slow_on_event_counts_the_bytes_of_the_stream(self) -> None:
        text, count = "漢" * 80_000, 100
        self.assertTrue(len(text) * count < MAX_WAITING_BYTES < len(text.encode()) * count)
        binary = self.fake(
            f"""
raw = json.dumps({{"time": "t", "event": "log", "text": "漢" * 80_000}}, ensure_ascii=False).encode() + b"\\n"
for _ in range({count}): write(1, raw)
end = time.monotonic() + 1
while not at and time.monotonic() < end: time.sleep(0.005)
done(130 if at else 0)"""
        )
        waited: list[object] = []

        def hold(_: EventRecord) -> None:
            if not waited:
                waited.append(None)
                time.sleep(2)

        async def hold_too(e: EventRecord) -> None:
            await asyncio.sleep(0 if waited else 2)
            waited.append(e)

        for adapter, on_event in (("sync", hold), ("async", hold_too)):
            waited.clear()
            with self.subTest(adapter), self.assertRaises(BurstError) as caught:
                call(adapter, binary, on_event)
            self.assertRegex(str(caught.exception.__cause__), "too slow")

    def test_a_character_in_two_chunks_and_a_long_line_arrive_whole(self) -> None:
        texts: list[str | None] = []
        for got in self.each(
            """
raw = json.dumps({"time": "t", "event": "log", "text": "漢" + "x" * 200_000}, ensure_ascii=False).encode() + b"\\n"
cut = raw.index("漢".encode()) + 1
write(1, raw[:cut]); time.sleep(0.02); write(1, raw[cut:])
done(0)""",
            lambda: lambda e: texts.append(e.get("text")),
        ):
            self.assertEqual(got, RunOutcome(0, False, "w0"))
        self.assertEqual(texts, ["漢" + "x" * 200_000] * 2)

    def test_a_record_that_never_ends_stops_the_jobs_and_the_debt_still_counts(self) -> None:
        for err in self.failures(
            """
for _ in range(9): write(1, b"x" * 1024 * 1024)
signals(1)
for _ in range(3): write(1, b"x" * 1024 * 1024)
os._exit(3)"""
        ):
            self.assertEqual((err.exit, err.debt), (3, True))
            self.assertIn(f"more than {MAX_LINE}", str(err.__cause__))

    def test_a_flood_on_stderr_blocks_nothing_and_its_end_is_kept(self) -> None:
        for err in self.failures(
            """
for _ in range(80): write(2, b"e" * 64 * 1024)
write(2, b"the end"); say(b"nonsense\\n"); signals(1); done(0)"""
        ):
            self.assertEqual(len(err.stderr_tail), MAX_STDERR)
            self.assertTrue(err.stderr_tail.endswith("eethe end"))

    def test_an_on_event_that_raises_stops_the_jobs_once_and_keeps_their_results(self) -> None:
        calls: list[str | None] = []

        def on_event(e: EventRecord) -> None:
            calls.append(e.get("text"))
            raise RuntimeError("mine")

        for err in self.failures('event("up"); event("more"); signals(1); event("late"); result("a"); done(130)', lambda: on_event):
            self.assertEqual((err.exit, err.debt, err.results[0].get("task"), str(err.__cause__)), (130, False, "a", "mine"))
        self.assertEqual(calls, ["up", "up"])

    def test_an_on_event_that_raises_at_the_very_end_still_counts(self) -> None:
        def on_event(_: EventRecord) -> None:
            time.sleep(0.1)
            raise RuntimeError("mine")

        for err in self.failures('event("up"); done(0)', lambda: on_event):
            self.assertEqual((err.exit, str(err.__cause__)), (0, "mine"))

    def test_an_end_that_burst_did_not_choose_is_an_error_and_may_cost_money(self) -> None:
        for body, message, debt in (
            ("os._exit(2)", "never said why", True),  # as a crash of Go
            ('event("up"); os.kill(os.getpid(), signal.SIGKILL)', "ended by SIGKILL", True),
            ("os._exit(77)", "exit code 77", True),
            ('say({"event": "done", "wave": "w", "exit": 0}); os._exit(3)', "says 0", True),
            (f"{DEBT}; done(0)", "says 3", True),
            ('say({"event": "done", "wave": "w", "exit": 3}); os._exit(0)', "says 3", True),
            (f"""{DEBT}; say({{"event": "done", "wave": "w", "exit": 0}}); os.kill(os.getpid(), signal.SIGKILL)""", "says 3", True),
            ("""say({"event": "done", "wave": "w", "exit": 0}); say(b'{"event":'); os._exit(0)""", "was cut", False),
            ('say({"event": "result", "outcome": [], "cleanup": 99}); signals(1); done(1)', "no record", False),
            ('say(b"panic\\n"); signals(1); done(1)', "no record", False),
        ):
            for err in self.failures(body):
                with self.subTest(body):
                    self.assertRegex(str(err), message)
                    self.assertEqual(err.debt, debt)

    def sessions(self, body: str, call: Callable[[Any], Any]) -> list[Any]:
        """What both Adapters return, or the error that they raise."""
        binary, out = self.fake(SESSION + body), []
        starts: list[Callable[[], Any]] = [lambda: call(Burst(binary=binary)), lambda: asyncio.run(call(AsyncBurst(binary=binary)))]
        for start in starts:
            try:
                out.append(start())
            except BurstError as err:
                out.append(err)
        return out

    def test_an_up_or_a_down_that_does_not_tell_its_whole_end_may_cost_money(self) -> None:
        silent = "signal.signal(signal.SIGTERM, signal.SIG_DFL); os.kill(os.getpid(), signal.SIGTERM); time.sleep(60)"
        for body, names in (
            *((f"os._exit({n})", 0) for n in (1, 2, 77, 130)),
            ("os.kill(os.getpid(), signal.SIGKILL)", 0),
            ('ended("l1"); os.kill(os.getpid(), signal.SIGKILL)', 1),
            ("""ended("l1"); say(b'{"event":'); os._exit(0)""", 1),
            ('ended("l1"); say(b"panic\\n"); signals(1); os._exit(0)', 1),
            ('ended("l1"); tell(2); os._exit(0)', 1),
            ('ended("l1"); os._exit(2)', 1),
            ('ended("l1"); ended("l2"); session(); os._exit(0)', 3),
        ):
            for err in self.sessions(body, lambda b: b.down(all=True)):
                with self.subTest(body):
                    self.assertIsInstance(err, BurstError)
                    self.assertEqual((err.debt, len(err.sessions)), (True, names))
        for body in ("os._exit(0)", "session(); os._exit(1)", "session(); os.kill(os.getpid(), signal.SIGKILL)", "session(opened_at=None); os._exit(0)"):
            for err in self.sessions(body, lambda b: b.up(profile="fast")):
                with self.subTest(body):
                    self.assertIsInstance(err, BurstError)
                    self.assertTrue(err.debt)
        # Without a session, "down --all" has nothing to say. A single one has to be named.
        for err in self.sessions("os._exit(0)", lambda b: b.down(name="dev")) + self.sessions("os._exit(0)", lambda b: b.down(lease="l1")):
            self.assertIsInstance(err, BurstError)
            self.assertTrue(err.debt)
        calls: list[tuple[Callable[[Any], Any], bool]] = [
            (lambda b: b.up(profile="fast"), True),
            (lambda b: b.down(name="dev"), True),
            (lambda b: b.down(all=True), True),
            (lambda b: b.ls(), False),
        ]
        for call, debt in calls:
            for got in self.sessions(silent, call):
                self.assertEqual((got.exit, got.debt), (130, debt))

    def test_a_signal_after_the_error_record_leaves_it_open_what_became_of_the_sandbox(self) -> None:
        calls: list[Callable[[Any], Any]] = [
            lambda b: b.up(profile="fast"),
            lambda b: b.down(name="dev"),
            lambda b: b.down(all=True),
            lambda b: b.run(["x"]),
            lambda b: b.wave(shards=1, command=["x"]),
            lambda b: b.collect("l1"),
            lambda b: b.reap(),
        ]
        for name, exits in (("SIGTERM", (1, 2, 4)), ("SIGKILL", (2,))):
            die = f"signal.signal(signal.SIGTERM, signal.SIG_DFL); os.kill(os.getpid(), signal.{name}); time.sleep(10)"
            for exit in exits:
                for n, call in enumerate(calls):
                    for got in self.sessions(f"tell({exit}); {die}", call):
                        with self.subTest(signal=name, exit=exit, call=n):
                            self.assertNotIsInstance(got, BurstError)
                            self.assertEqual((got.exit, got.debt, got.problem["code"], got.problem["message"]), (exit, True, "infra", "m"))
            for got in self.sessions(f"tell(1); {die}", lambda b: b.ls()):
                self.assertEqual((got.exit, got.debt), (1, False))
            for got in self.sessions(f'tell(2); say({{"event": "done", "wave": "w", "exit": 2}}); {die}', lambda b: b.run(["x"])):
                self.assertEqual((got.exit, got.debt), (2, False))

    def test_a_whole_end_of_up_and_down_is_an_answer(self) -> None:
        for got in self.sessions("session(); os._exit(0)", lambda b: b.up(profile="fast")):
            self.assertEqual((got.exit, got.debt, got.session["lease"], got.problem), (0, False, "l1", None))
        for exit in (1, 2, 3, 4, 130):
            for got in self.sessions(f'ended("l1"); tell({exit}); os._exit({exit})', lambda b: b.up(profile="fast")):
                self.assertEqual((got.exit, got.debt, got.problem["exit"], got.session["phase"]), (exit, exit == 3, exit, "deleted"))
        for got in self.sessions('ended("l1"); session(lease="l2", phase="deleting", managed=False, debt=True); tell(3); os._exit(3)', lambda b: b.down(all=True)):
            self.assertEqual((got.exit, got.debt, [s["phase"] for s in got.sessions]), (3, True, ["deleted", "deleting"]))
        for got in self.sessions("os._exit(0)", lambda b: b.down(all=True)):
            self.assertEqual((got.exit, got.debt, got.sessions), (0, False, ()))

    def test_burst_may_end_without_reading_its_jobs(self) -> None:
        binary = self.fake('say({"event": "error", "exit": 4, "code": "config", "message": "no config", "next": "burst init"}); os._exit(4)')
        jobs: Any = [{"command": "x" * 20_000}] * 500
        for got in (Burst(binary=binary).wave(jobs), asyncio.run(AsyncBurst(binary=binary).wave(jobs))):
            self.assertEqual((got.exit, got.results, got.problem and got.problem.get("next")), (4, (), "burst init"))

    def test_a_burst_that_can_not_start_is_an_error_without_a_debt(self) -> None:
        for binary, cwd in (("/nowhere/burst", None), ("/bin/sh", "/nowhere")):
            starts: list[Callable[[], object]] = [
                lambda: Burst(binary=binary, cwd=cwd).status(),
                lambda: asyncio.run(AsyncBurst(binary=binary, cwd=cwd).status()),
            ]
            for start in starts:
                with self.assertRaisesRegex(BurstError, "can't start") as caught:
                    start()
                self.assertEqual((caught.exception.exit, caught.exception.debt), (None, False))


LINE = 'line = lambda index, exit="ok": say({"event": "result", "index": index, "task": f"t{index}", "outcome": exit, "cleanup": "confirmed"})\n'


class Results(Clean):
    """What on_result sees of a wave, through both Adapters."""

    def waves(self, body: str, on_result: Callable[[ResultRecord], object], slow: Callable[[ResultRecord], Any] | None = None, on_event: OnEvent | None = None) -> list[WaveOutcome | BurstError]:
        out: list[WaveOutcome | BurstError] = []
        starts: list[Callable[[], WaveOutcome]] = [
            lambda: Burst(binary=self.fake(LINE + body)).wave(shards=3, command=["x"], on_event=on_event, on_result=on_result),
            lambda: asyncio.run(AsyncBurst(binary=self.fake(LINE + body)).wave(shards=3, command=["x"], on_event=on_event, on_result=slow or on_result)),
        ]
        for start in starts:
            try:
                out.append(start())
            except BurstError as err:
                out.append(err)
        return out

    def test_each_result_arrives_while_the_other_jobs_still_run(self) -> None:
        seen: list[int] = []

        def on_result(result: ResultRecord) -> None:
            seen.append(result["index"])
            if result["index"] == 2:  # burst waits for this signal, so only a live result ends the call
                os.kill(os.getpid(), signal.SIGTERM)

        body = 'line(2); event("b"); signals(1); line(0); line(1); done(130)'
        got = Burst(binary=self.fake(LINE + body)).wave(shards=3, command=["x"], on_result=on_result)
        self.assertEqual((got.exit, seen, [r["index"] for r in got.results]), (130, [2, 0, 1], [0, 1, 2]))

        async def main() -> list[int]:
            live: list[int] = []
            first = asyncio.Event()

            def on_first(result: ResultRecord) -> None:
                live.append(result["index"])
                first.set()

            task = asyncio.create_task(AsyncBurst(binary=self.fake(LINE + body)).wave(shards=3, command=["x"], on_result=on_first))
            await first.wait()
            self.assertFalse(task.done())
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            return live

        self.assertEqual(asyncio.run(main()), [2])

    def test_a_slow_on_result_holds_up_no_event_and_the_call_waits_for_the_last_one(self) -> None:
        order: list[str] = []

        def slow(result: ResultRecord) -> None:
            order.append(f"begin {result['index']}")
            time.sleep(1.5)
            order.append(f"end {result['index']}")

        async def slow_too(result: ResultRecord) -> None:
            order.append(f"begin {result['index']}")
            await asyncio.sleep(1.5)
            order.append(f"end {result['index']}")

        def on_event(e: EventRecord) -> None:
            if e.get("text") == "last":
                order.append("events")

        with mock.patch.object(_async, "MAX_LAST", 0.1):
            for got in self.waves('line(1)\nfor i in range(4000): event("e")\nevent("last"); line(0); done(0)', slow, slow_too, on_event):
                self.assertIsInstance(got, WaveOutcome, got)
        self.assertEqual(len(order), 10)
        for run in (order[:5], order[5:]):
            self.assertEqual([x for x in run if x != "events"], ["begin 1", "end 1", "begin 0", "end 0"])
            self.assertIn("events", run)
            self.assertLess(run.index("events"), run.index("end 1"))

    def test_an_on_result_that_raises_stops_the_jobs(self) -> None:
        for cause in (RuntimeError("mine"), SystemExit("mine")):

            def on_result(_: ResultRecord) -> None:
                raise cause

            for adapter, err in zip(("sync", "async"), self.waves("line(1); signals(1); line(0); done(3)", on_result) if isinstance(cause, Exception) else [self.sync_only(on_result)]):
                with self.subTest(f"{adapter} {type(cause).__name__}"):
                    assert isinstance(err, BurstError)
                    self.assertIn("on_result failed", str(err))
                    self.assertEqual((err.exit, err.debt, [r["index"] for r in err.results], str(err.__cause__)), (3, True, [0, 1], "mine"))

    def sync_only(self, on_result: Callable[[ResultRecord], object]) -> BurstError:
        with self.assertRaises(BurstError) as caught:
            Burst(binary=self.fake(LINE + "line(1); signals(1); line(0); done(3)")).wave(shards=2, command=["x"], on_result=on_result)
        return caught.exception


    def test_an_observer_can_not_change_what_the_call_returns(self) -> None:
        def spoil(result: ResultRecord) -> None:
            fields: dict[str, Any] = result  # type: ignore[assignment]
            fields["index"] = "last"
            fields.setdefault("skipped", []).append("mine")
            del fields["task"]

        body = 'say({"event": "result", "index": 1, "task": "t1", "outcome": "ok", "cleanup": "confirmed", "skipped": ["a"]}); line(0); done(%d)'
        for got in self.waves(body % 0, spoil):
            assert isinstance(got, WaveOutcome), got
            self.assertEqual([(r["index"], r["task"], r.get("skipped")) for r in got.results], [(0, "t0", None), (1, "t1", ["a"])])

        def spoil_and_fail(result: ResultRecord) -> None:
            spoil(result)
            raise RuntimeError("mine")

        for err in self.waves(body.replace("done", "signals(1); done") % 3, spoil_and_fail):
            assert isinstance(err, BurstError), err
            self.assertEqual((err.exit, err.debt, [r["index"] for r in err.results]), (3, True, [0, 1]))

    def test_a_failure_elsewhere_ends_on_result_at_once(self) -> None:
        for body, on_event in (
            ('line(0); line(1); line(2); time.sleep(0.2); event("e"); signals(1); done(3)', True),
            ('line(0); line(1); line(2); time.sleep(0.2); say(b"nonsense\\n"); signals(1); done(3)', False),
        ):
            seen: list[int] = []
            failing = threading.Event()

            def fail(_: EventRecord) -> None:
                raise RuntimeError("mine")

            def on_result(result: ResultRecord) -> None:
                seen.append(result["index"])
                failing.wait(0.5)

            async def on_result_too(result: ResultRecord) -> None:
                seen.append(result["index"])
                await asyncio.sleep(0.5)

            for err in self.waves(body, on_result, on_result_too, fail if on_event else None):
                with self.subTest(on_event=on_event):
                    assert isinstance(err, BurstError), err
                    self.assertEqual((err.debt, len(err.results)), (True, 3))
            self.assertEqual(seen, [0, 0], "one for each Adapter")


LOOP = 'event("up"); signals(1); result("a"); done(130)'
STUBBORN = 'event("up"); signals(1); event("stopping"); signals(2); result(str(at[1] - at[0])); done(3)'


class Sync(Clean):
    def test_a_machine_without_a_free_thread_has_no_burst_left(self) -> None:
        start, jobs = threading.Thread.start, [{"command": "x"}]
        for last in range(5):  # stderr, stdout, steer and stdin, and then none that fails
            dir = self.scratch()
            binary = self.fake(f'open("{dir}/ran", "w").close(); signal.pause()' if last < 4 else "done(0)")
            count = 0

            def limited(thread: threading.Thread) -> None:
                nonlocal count
                count += 1
                if count > last:
                    raise RuntimeError("thread quota")
                start(thread)

            with self.subTest(last), mock.patch.object(threading.Thread, "start", limited):
                if last == 4:
                    self.assertEqual(Burst(binary=binary).wave(jobs).exit, 0)  # type: ignore[arg-type]
                    continue
                with self.assertRaisesRegex(BurstError, "thread quota") as caught:
                    Burst(binary=binary).wave(jobs)  # type: ignore[arg-type]
                self.assertIsInstance(caught.exception.__cause__, RuntimeError)
                self.assertEqual((caught.exception.debt, os.listdir(dir)), (False, []))

    def test_an_ignored_signal_stays_ignored(self) -> None:
        old = signal.signal(signal.SIGINT, signal.SIG_IGN)
        try:
            seen: list[object] = []
            Burst(binary=self.fake('event("up"); done(0)')).run(["x"], on_event=lambda _: seen.append(signal.getsignal(signal.SIGINT)))
            self.assertEqual(seen, [signal.SIG_IGN])
        finally:
            signal.signal(signal.SIGINT, old)

    def test_a_slow_on_event_ends_the_call_and_not_the_memory(self) -> None:
        go_on = threading.Event()
        binary = self.fake('for i in range(5000): event(str(i))\nsignals(1); event("late"); os._exit(130)')
        # The call goes on only after burst has got its signal and has ended.
        with self.assertRaises(BurstError) as caught:
            Burst(binary=binary).run(["x"], on_event=lambda _: go_on.wait(1))
        self.assertRegex(str(caught.exception.__cause__), "too slow")
        self.assertEqual(caught.exception.exit, 130)

    def test_a_signal_of_this_process_stops_the_jobs_and_nothing_else(self) -> None:
        for sig in (signal.SIGINT, signal.SIGTERM):
            got = Burst(binary=self.fake(LOOP)).run(["x"], on_event=lambda _: os.kill(os.getpid(), sig))
            self.assertEqual((got.exit, got.wave), (130, "w1"))

    def test_ctrl_c_without_a_handler_is_raised_after_the_cleanup(self) -> None:
        for body, error in ((LOOP, KeyboardInterrupt), (LOOP.replace("130", "3"), BurstError)):
            with self.assertRaises(error) as caught:
                Burst(binary=self.fake(body), handle_signals=False).run(["x"], on_event=lambda _: _thread.interrupt_main())
            if isinstance(caught.exception, BurstError):
                self.assertTrue(caught.exception.debt)
                self.assertIsInstance(caught.exception.__cause__, KeyboardInterrupt)

    def hanging(self, exit: int, *, stop: Stop | None = None, on_event: OnEvent | None = None, body: str = "", end: str | None = None, then: Callable[[], object] = lambda: None) -> WaveOutcome:
        """Runs a wave whose on_result hangs. Once burst has ended, it calls then from another thread."""
        go_on, shown, calls = threading.Event(), threading.Event(), list[int]()
        ended, steer = threading.Event(), _sync._Child._steer

        def on_result(result: ResultRecord) -> None:
            calls.append(result["index"])
            shown.set()
            go_on.wait(20)

        def steered(child: _sync._Child, popen: subprocess.Popen[bytes]) -> None:
            steer(child, popen)
            ended.set()

        def later() -> None:
            ended.wait(20)
            time.sleep(0.1)  # the call waits for on_result now
            then()

        before = set(threading.enumerate())
        helper = threading.Thread(target=later)
        helper.start()
        start = time.monotonic()
        try:
            with mock.patch.object(_sync._Child, "_steer", steered):
                return Burst(binary=self.fake(LINE + "line(0); line(1); " + body + (end or f"done({exit})"))).wave(shards=2, command=["x"], on_event=on_event, on_result=on_result, stop=stop)
        finally:
            took = time.monotonic() - start
            shown.wait(5)
            go_on.set()
            helper.join()
            for thread in set(threading.enumerate()) - before:
                thread.join(5)
            self.assertLess(took, 5)
            self.assertEqual(calls, [0], "the call was over, and on_result still ran")

    def test_an_on_result_that_hangs_hides_no_debt_from_a_ctrl_c(self) -> None:
        with self.assertRaises(BurstError) as caught:
            self.hanging(3, then=lambda: os.kill(os.getpid(), signal.SIGINT))
        self.assertEqual((caught.exception.exit, caught.exception.debt, len(caught.exception.results)), (3, True, 2))
        self.assertIsInstance(caught.exception.__cause__, KeyboardInterrupt)
        with self.assertRaises(KeyboardInterrupt):
            self.hanging(0, then=lambda: os.kill(os.getpid(), signal.SIGINT))

    def test_the_handlers_of_the_caller_are_back_once_burst_has_ended(self) -> None:
        def mine(*_: object) -> None:
            raise TimeoutError("mine")

        old = signal.signal(signal.SIGTERM, mine)
        try:
            with self.assertRaisesRegex(TimeoutError, "mine"):
                self.hanging(0, then=lambda: os.kill(os.getpid(), signal.SIGTERM))
            self.assertEqual(signal.getsignal(signal.SIGTERM), mine)
        finally:
            signal.signal(signal.SIGTERM, old)

    def test_a_bad_end_of_burst_does_not_wait_for_an_on_result_that_hangs(self) -> None:
        cut = '''say(b'{"event":'); '''
        for end, exit, debt, message in (
            (cut + "os._exit(3)", 3, True, "was cut"),
            (cut + "os._exit(0)", 0, False, "was cut"),
            ("os._exit(2)", 2, True, "never said why"),
            ("os._exit(77)", None, True, "exit code 77"),
        ):
            with self.subTest(end):
                start = time.monotonic()
                with self.assertRaisesRegex(BurstError, message) as caught:
                    self.hanging(0, end=end)
                self.assertLess(time.monotonic() - start, MAX_STOPPED + 1)
                self.assertEqual((caught.exception.exit, caught.exception.debt, len(caught.exception.results)), (exit, debt, 2))

    def test_a_debt_does_not_wait_for_an_on_result_that_hangs(self) -> None:
        start = time.monotonic()
        got = self.hanging(3)
        self.assertLess(time.monotonic() - start, MAX_STOPPED + 1)
        self.assertEqual((got.exit, got.debt, len(got.results)), (3, True, 2))

    def test_a_sigterm_after_the_end_of_burst_hides_no_debt(self) -> None:
        # A process of its own, with the default handler: a SIGTERM that gets through ends it.
        script = '''
import os, signal, sys, threading, time
from burst_sandbox import Burst, BurstError, _sync
waits, finish = threading.Event(), _sync._Child._finish
def finishing(*args):
    waits.set()
    return finish(*args)
_sync._Child._finish = finishing
def on_result(_):
    waits.wait(20)
    os.kill(os.getpid(), signal.SIGTERM)
    time.sleep(20)
try:
    print("no error", Burst(binary=sys.argv[1]).wave(shards=1, command=["x"], on_result=on_result))
except BurstError as err:
    print(err.exit, err.debt, len(err.results), repr(err.__cause__), signal.getsignal(signal.SIGTERM) is signal.SIG_DFL, signal.getsignal(signal.SIGINT) is signal.default_int_handler)
'''
        env = {**os.environ, "PYTHONPATH": str(ROOT / "sdk" / "python" / "src")}
        for end, code, said in (("done(3)", 0, "3 True 1 KeyboardInterrupt('SIGTERM') True True\n"), ("os._exit(3)", 0, "3 True 1 KeyboardInterrupt('SIGTERM') True True\n"), ("done(0)", -signal.SIGTERM, "")):
            with self.subTest(end):
                got = subprocess.run([sys.executable, "-c", script, self.fake(LINE + "line(0); " + end)], env=env, capture_output=True, text=True, timeout=15)
                self.assertEqual((got.returncode, got.stdout), (code, said), got.stderr)

    def test_a_ctrl_c_ends_the_wait_for_on_result_and_the_handlers_are_back(self) -> None:
        before = signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)
        during: list[object] = []

        def interrupt() -> None:
            during.append(signal.getsignal(signal.SIGINT))
            os.kill(os.getpid(), signal.SIGINT)

        start = time.monotonic()
        with self.assertRaises(KeyboardInterrupt):
            self.hanging(0, then=interrupt)
        self.assertLess(time.monotonic() - start, MAX_STOPPED + 1)
        self.assertNotIn(before[0], during, "the SDK has to hear the signal first")
        self.assertEqual((signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)), before)

    def test_an_on_result_that_hangs_can_not_hold_a_stopped_call(self) -> None:
        def raises(_: EventRecord) -> None:
            raise RuntimeError("mine")

        early, late = Stop(), Stop()
        got = self.hanging(3, stop=early, body='time.sleep(0.2); event("up"); signals(1); ', on_event=lambda _: early.stop())
        self.assertEqual((got.exit, got.debt, len(got.results)), (3, True, 2))
        got = self.hanging(3, stop=late, then=late.stop)
        self.assertEqual((got.exit, got.debt, len(got.results)), (3, True, 2))
        with self.assertRaises(BurstError) as caught:
            self.hanging(3, body='time.sleep(0.2); event("up"); signals(1); ', on_event=raises)
        self.assertEqual((caught.exception.debt, str(caught.exception.__cause__)), (True, "mine"))

    def test_another_thread_can_stop_and_abort(self) -> None:
        got: list[RunOutcome] = []
        stop = Stop()
        thread = threading.Thread(target=lambda: got.append(Burst(binary=self.fake(STUBBORN)).run(["x"], stop=stop, on_event=lambda e: stop.stop() if e.get("text") == "up" else stop.abort())))
        thread.start()
        thread.join()
        self.assertEqual((got[0].exit, got[0].debt, got[0].wave), (3, True, "w2"))
        assert got[0].result is not None
        self.assertGreaterEqual(float(got[0].result["task"]), 1)
        self.assertEqual(Burst(binary="/nowhere").run(["x"], stop=stop), RunOutcome(130, False), "a Stop that was used starts nothing")

    def test_two_threads_have_two_children(self) -> None:
        stop, got = Stop(), []
        up = threading.Barrier(2, action=stop.stop)
        threads = [threading.Thread(target=lambda: got.append(Burst(binary=self.fake(LOOP)).run(["x"], stop=stop, on_event=lambda _: up.wait()).wave)) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(got, ["w1", "w1"])

    def test_it_works_inside_of_a_running_loop(self) -> None:
        async def main() -> RunOutcome:
            return Burst(binary=self.fake("done(0)")).run(["x"])

        self.assertEqual(asyncio.run(main()).exit, 0)


SESSION = """
def session(**more):
    v = {"event": "session", "lease": "l1", "pool": "p", "account": {"provider": "fake", "account_id": "a"}, "profile": "fast", "phase": "ready", "created": "t", "updated": "t", "expires": "t", "opened_at": "t", "cleanup": "pending", "managed": True, "debt": False, **more}
    say({k: x for k, x in v.items() if x is not None})
def ended(lease): session(lease=lease, phase="deleted", managed=False)
def tell(exit): say({"event": "error", "exit": exit, "code": "infra", "message": "m"})
"""


class Async(Clean):
    def test_a_cancel_never_loses_a_session_that_has_just_opened(self) -> None:
        async def main(body: str) -> BaseException:
            ready = self.scratch() / "ready"
            task = asyncio.create_task(AsyncBurst(binary=self.fake(SESSION + f"open({str(ready)!r}, 'w').close(); signals(1); " + body)).up(profile="fast"))
            while not ready.exists():
                await asyncio.sleep(0.01)
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, BurstError) as err:
                return err
            self.fail("no error")

        err = asyncio.run(main("session(); os._exit(0)"))
        assert isinstance(err, BurstError)
        self.assertEqual((err.debt, err.exit, [s["lease"] for s in err.sessions]), (True, 0, ["l1"]))
        self.assertIsInstance(asyncio.run(main('ended("l1"); tell(130); os._exit(130)')), asyncio.CancelledError)
        owed = asyncio.run(main('ended("l1"); os._exit(130)'))
        assert isinstance(owed, BurstError)
        self.assertTrue(owed.debt)

    def run_canceled(self, body: str, cancels: int) -> tuple[type[BaseException], bool]:
        """Cancels a call when burst is up, and again when burst says that it stops."""

        async def main() -> tuple[type[BaseException], bool]:
            up = asyncio.Event()
            task = asyncio.create_task(AsyncBurst(binary=self.fake(body)).run(["x"], on_event=lambda _: up.set()))
            await up.wait()
            for _ in range(cancels):
                task.cancel()
                await asyncio.sleep(0.05)
            try:
                await task
            except (asyncio.CancelledError, BurstError) as err:
                self.assertEqual(asyncio.all_tasks(), {asyncio.current_task()})
                return type(err), isinstance(err, BurstError) and err.debt
            self.fail("no error")

        return asyncio.run(main())

    def test_a_cancel_waits_for_the_cleanup(self) -> None:
        self.assertEqual(self.run_canceled(LOOP, 1), (asyncio.CancelledError, False))

    def test_a_debt_comes_before_the_cancel(self) -> None:
        self.assertEqual(self.run_canceled(LOOP.replace("130", "3"), 1), (BurstError, True))

    def test_a_cancel_while_on_event_ends_hides_no_debt(self) -> None:
        async def main() -> None:
            up, ending = asyncio.Event(), asyncio.Event()

            async def on_event(_: EventRecord) -> None:
                up.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    ending.set()
                    await asyncio.sleep(5)

            task = asyncio.create_task(AsyncBurst(binary=self.fake(LOOP.replace("130", "3"))).run(["x"], on_event=on_event))
            await up.wait()
            task.cancel()
            await ending.wait()  # burst has ended, and only on_event is left
            for _ in range(3):
                task.cancel()
                await asyncio.sleep(0)
            with self.assertRaises(BurstError) as caught:
                await task
            self.assertEqual((caught.exception.exit, caught.exception.debt), (3, True))
            self.assertEqual(asyncio.all_tasks(), {asyncio.current_task()})

        asyncio.run(main())

    def after_the_end(self, body: str, on_event: Callable[[EventRecord], Any], cancels: int, leftover: int = 0) -> BaseException:
        """Ends burst while on_event still runs, and only then cancels the call."""

        async def main() -> BaseException:
            gone, lost = asyncio.Event(), _async._Child.connection_lost
            self.over = asyncio.Event()  # lets go of every on_event, so that a failure is no hang

            def ended(child: _async._Child, exc: Exception | None) -> None:
                lost(child, exc)
                gone.set()

            with mock.patch.object(_async._Child, "connection_lost", ended):
                task = asyncio.create_task(AsyncBurst(binary=self.fake(body)).run(["x"], on_event=on_event))
                await gone.wait()
                await asyncio.sleep(0)
                for _ in range(cancels):
                    task.cancel()
                    await asyncio.sleep(0)
                done, _ = await asyncio.wait([task], timeout=3)
                left = asyncio.all_tasks() - {asyncio.current_task(), task}
                self.over.set()
                self.assertEqual((len(done), len(left)), (1, leftover))
                err = task.exception() if not task.cancelled() else asyncio.CancelledError()
                assert err is not None
                return err

        return asyncio.run(main())

    def test_an_on_event_that_hangs_after_the_end_hides_no_debt(self) -> None:
        async def hang(_: EventRecord) -> None:
            await self.over.wait()

        async def cling(_: EventRecord) -> None:
            for _n in range(2):  # it swallows two cancels
                with suppress(asyncio.CancelledError):
                    await self.over.wait()

        body = 'event("up"); event("more"); done(3)'
        for on_event in (hang, cling):
            for cancels in (1, 3):
                with self.subTest((on_event.__name__, cancels)), mock.patch.object(_async, "MAX_STOPPED", 0.1, create=True):
                    err = self.after_the_end(body, on_event, cancels)
                    self.assertIsInstance(err, BurstError)
                    self.assertEqual((getattr(err, "exit"), getattr(err, "debt")), (3, True))
        self.assertIsInstance(self.after_the_end(body.replace("3", "0"), hang, 1), asyncio.CancelledError)

    def test_an_on_event_that_hangs_after_the_end_has_a_time_limit(self) -> None:
        async def hang(_: EventRecord) -> None:
            await self.over.wait()

        for exit in (0, 3):
            with self.subTest(exit), mock.patch.object(_async, "MAX_LAST", 0.1, create=True):
                err = self.after_the_end(f'event("up"); event("more"); done({exit})', hang, 0)
                self.assertIsInstance(err, BurstError)
                self.assertEqual((getattr(err, "exit"), getattr(err, "debt"), str(err.__cause__)), (exit, exit == 3, "on_event never ended"))

    def test_an_observer_that_cancels_itself_after_the_end_is_a_failure(self) -> None:
        async def gives_up(_: object) -> None:
            await self.over.wait()
            raise asyncio.CancelledError("mine")

        async def main(watch: str, exit: int) -> BurstError:
            self.over, lost = asyncio.Event(), _async._Child.connection_lost

            def ended(child: _async._Child, exc: Exception | None) -> None:
                lost(child, exc)
                self.over.set()

            observer: dict[str, Any] = {watch: gives_up}
            with mock.patch.object(_async._Child, "connection_lost", ended), self.assertRaises(BurstError) as caught:
                await AsyncBurst(binary=self.fake(LINE + f'event("up"); line(0); done({exit})')).wave(shards=1, command=["x"], **observer)
            self.assertEqual(asyncio.all_tasks(), {asyncio.current_task()})
            return caught.exception

        for watch in ("on_event", "on_result"):
            for exit in (0, 3):
                with self.subTest((watch, exit)):
                    err = asyncio.run(main(watch, exit))
                    self.assertEqual((err.exit, err.debt, str(err.__cause__)), (exit, exit == 3, "mine"))
                    self.assertIn(f"{watch} failed", str(err))

    def test_an_observer_that_cancels_its_own_task_is_a_failure(self) -> None:
        def cancel() -> None:
            task = asyncio.current_task()
            assert task is not None
            task.cancel()

        async def waits(_: object) -> None:
            await self.over.wait()
            cancel()
            await asyncio.sleep(5)

        async def returns(_: object) -> None:
            await self.over.wait()
            cancel()

        def at_once(_: object) -> None:  # burst still runs, and has to be stopped
            cancel()

        async def main(watch: str, see: Callable[[Any], object], body: str) -> BurstError:
            self.over, lost = asyncio.Event(), _async._Child.connection_lost

            def ended(child: _async._Child, exc: Exception | None) -> None:
                lost(child, exc)
                self.over.set()

            observer: dict[str, Any] = {watch: see}
            before = asyncio.all_tasks()
            with mock.patch.object(_async._Child, "connection_lost", ended), self.assertRaises(BurstError) as caught:
                await AsyncBurst(binary=self.fake(LINE + 'event("up"); line(0); ' + body)).wave(shards=1, command=["x"], **observer)
            self.assertEqual(asyncio.all_tasks(), before)
            return caught.exception

        for watch in ("on_event", "on_result"):
            for see, body, exit in ((waits, "done(0)", 0), (waits, "done(3)", 3), (returns, "done(0)", 0), (at_once, "signals(1); done(130)", 130)):
                with self.subTest((watch, see.__name__, exit)):
                    err = asyncio.run(asyncio.wait_for(main(watch, see, body), 10))
                    self.assertEqual((err.exit, err.debt), (exit, exit == 3))
                    self.assertIsInstance(err.__cause__, asyncio.CancelledError)
                    self.assertIn(f"{watch} failed", str(err))

    def test_the_time_limit_is_for_each_event_and_not_for_all(self) -> None:
        async def slow(_: EventRecord) -> None:
            await asyncio.sleep(0.1)

        with mock.patch.object(_async, "MAX_LAST", 0.5, create=True):
            got = asyncio.run(AsyncBurst(binary=self.fake("for i in range(10): event(str(i))\ndone(0)")).run(["x"], on_event=slow))
        self.assertEqual(got.exit, 0)

    def test_an_on_event_that_never_gives_up_can_not_hold_the_call(self) -> None:
        calls: list[EventRecord] = []

        async def never(e: EventRecord) -> None:
            calls.append(e)
            while not self.over.is_set():
                with suppress(asyncio.CancelledError):
                    await self.over.wait()

        with mock.patch.object(_async, "MAX_STOPPED", 0.1, create=True):
            err = self.after_the_end('event("up"); event("more"); done(3)', never, 1, leftover=1)
        self.assertEqual((getattr(err, "debt", None), len(calls)), (True, 1))

    def test_a_second_cancel_gives_the_cleanup_up(self) -> None:
        start = time.monotonic()
        self.assertEqual(self.run_canceled(STUBBORN, 2), (BurstError, True))
        self.assertGreaterEqual(time.monotonic() - start, 1)

    def test_a_cancel_before_burst_is_up(self) -> None:
        async def main() -> None:
            task = asyncio.create_task(AsyncBurst(binary=self.fake("signals(1); done(130)")).run(["x"]))
            await asyncio.sleep(0)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual(asyncio.all_tasks(), {asyncio.current_task()})

        asyncio.run(main())

    def test_a_timeout_is_a_timeout(self) -> None:
        async def main() -> None:
            async with asyncio.timeout(0.3):
                await AsyncBurst(binary=self.fake(LOOP)).run(["x"])

        with self.assertRaises(TimeoutError):
            asyncio.run(main())

    def test_ctrl_c_in_asyncio_run_stops_the_jobs(self) -> None:
        with self.assertRaises(KeyboardInterrupt):
            asyncio.run(AsyncBurst(binary=self.fake(LOOP)).run(["x"], on_event=lambda _: os.kill(os.getpid(), signal.SIGINT)))

    def test_an_on_event_that_hangs_ends_the_call(self) -> None:
        async def hang(_: EventRecord) -> None:
            await asyncio.Event().wait()

        async def main() -> None:
            with self.assertRaises(BurstError) as caught:
                await AsyncBurst(binary=self.fake("for i in range(5000): event(str(i))\nsignals(1); done(130)")).run(["x"], on_event=hang)
            self.assertRegex(str(caught.exception.__cause__), "too slow")
            self.assertEqual((caught.exception.exit, asyncio.all_tasks()), (130, {asyncio.current_task()}))

        asyncio.run(main())

    def test_events_come_in_order_one_after_the_other(self) -> None:
        seen: list[str | None] = []
        busy = 0

        async def on_event(e: EventRecord) -> None:
            nonlocal busy
            busy += 1
            self.assertEqual(busy, 1)
            await asyncio.sleep(0)
            seen.append(e.get("text"))
            busy -= 1

        got = asyncio.run(AsyncBurst(binary=self.fake("for i in range(50): event(str(i))\ndone(0)")).run(["x"], on_event=on_event))
        self.assertEqual((got.exit, seen), (0, [str(i) for i in range(50)]))

    def test_two_calls_at_once(self) -> None:
        async def main() -> list[RunOutcome]:
            b = AsyncBurst(binary=self.fake('event("up"); done(0)'))
            return list(await asyncio.gather(b.run(["a"]), b.run(["b"])))

        self.assertEqual([got.exit for got in asyncio.run(main())], [0, 0])


class Command(Clean):
    def test_the_module_hands_over_to_the_binary(self) -> None:
        package = self.scratch() / "burst_sandbox"
        import burst_sandbox

        subprocess.run(["cp", "-R", os.path.dirname(burst_sandbox.__file__), package], check=True)
        env = {"PATH": os.environ["PATH"], "PYTHONPATH": str(package.parent)}
        import sys

        without = subprocess.run([sys.executable, "-m", "burst_sandbox", "version"], env=env, capture_output=True, text=True)
        self.assertEqual(without.returncode, 4)
        self.assertIn("pip install", without.stderr)
        (package / "bin").mkdir()
        os.rename(self.fake("say(sys.argv[1:]); os._exit(3)"), package / "bin" / "burst")
        got = subprocess.run([sys.executable, "-m", "burst_sandbox", "run", "--", "a b"], env=env, capture_output=True, text=True)
        self.assertEqual((got.returncode, got.stdout, got.stderr), (3, '["run", "--", "a b"]\n', ""))


if __name__ == "__main__":
    unittest.main()
