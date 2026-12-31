from __future__ import annotations

import json
import signal
import unittest
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any, cast
from unittest import mock

from support import ROOT, Case

from burst_sandbox import BurstError, JobInput, _argv
from burst_sandbox import _binary
from burst_sandbox._lifecycle import ABORT_AFTER, Happening, State, step
from burst_sandbox._session import Session
from burst_sandbox._stream import MAX_LINE, MAX_STDERR, Lines, Seen, Tail, decode

CORPUS = (ROOT / "schemas" / "v1.examples.ndjson").read_bytes()


class Stream(Case):
    def test_every_example_of_the_schema_decodes_whatever_the_chunks(self) -> None:
        whole = list(Lines().push(CORPUS))
        kinds = [decode(line)[0] for line in whole]
        self.assertEqual(
            list(dict.fromkeys(kinds)),
            ["EventRecord", "ResultRecord", "DoneRecord", "StatusRecord", "VerdictRecord", "ReapReportRecord", "CheckRecord", "ErrorRecord"],
        )
        for size in (1, 2, 3, 7, 1000):
            lines = Lines()
            got = [line for at in range(0, len(CORPUS), size) for line in lines.push(CORPUS[at : at + size])]
            self.assertEqual(got, whole)
            self.assertEqual(lines.rest, 0)
        self.assertIn("größe", whole[0])
        self.assertEqual(json.loads(whole[6])["patch_bytes"], 9007199254740993)

    def test_a_stream_that_is_no_ndjson_is_refused(self) -> None:
        for raw in (b'"\xff"\n', b"\xe6\xbc\n"):
            with self.assertRaises(UnicodeDecodeError):
                list(Lines().push(raw))
        lines = Lines()
        self.assertEqual(list(lines.push(b"a" * MAX_LINE)), [])
        with self.assertRaisesRegex(ValueError, "more than"):
            list(lines.push(b"a"))
        cut = Lines()
        self.assertEqual(list(cut.push(b'{}\n{"a"')), ["{}"])
        self.assertEqual(cut.rest, 4)
        for text in ("", "null", "[]", "1", "{", "{}", '{"event":"done"}', '{"event":"log"}', '{"check":"git"}', '\ufeff{"check":"git","level":"ok"}'):
            with self.subTest(text), self.assertRaises(ValueError):
                decode(text)

    def test_nothing_in_a_record_can_break_the_reader(self) -> None:
        for raw in (b"[" * 200_000 + b"\n", b'{"event":["done"],"time":""}\n', b"\x00\n"):
            session = Session(_argv.Invocation(("run",)))
            session.feed(raw)
            self.assertEqual(session.feed(b'{"event":"done","wave":"w","exit":0}\n'), [])
            with self.subTest(raw[:9]):
                if session.failed:
                    with self.assertRaises(BurstError):
                        session.end(0)

    def test_a_record_may_have_fields_and_events_that_this_version_does_not_know(self) -> None:
        self.assertEqual(decode('{"event":"done","wave":"w","exit":0,"cost":1}')[0], "DoneRecord")
        self.assertEqual(decode('{"event":"paused","time":"t"}')[0], "EventRecord")

    def test_the_end_of_stderr_is_kept(self) -> None:
        tail = Tail()
        for n in range(3000):
            tail.add(f"{n:099}\n".encode())
        self.assertEqual(len(tail.text()), MAX_STDERR)
        self.assertTrue(tail.text().endswith("2999\n"))
        tail.add(b"x" * (3 * MAX_STDERR))
        self.assertEqual(tail.text(), "x" * MAX_STDERR)

    def test_the_records_and_the_exit_code_must_agree(self) -> None:
        def after(*lines: str) -> Seen:
            seen = Seen()
            for line in lines:
                seen.add(line)
            return seen

        def done(exit: int) -> str:
            return json.dumps({"event": "done", "wave": "w", "exit": exit})

        def error(exit: int) -> str:
            return json.dumps({"event": "error", "exit": exit, "code": "debt", "message": "m"})

        for exit in (0, 1, 2, 3, 130):
            self.assertIsNone(after(done(exit)).mismatch(cast(Any, exit), "run"))
        self.assertIsNone(after(error(4)).mismatch(4, "run"))
        self.assertIsNone(after(error(3), done(3)).mismatch(3, "collect"))
        self.assertIsNone(after().mismatch(0, "status"))
        self.assertIsNone(after('{"check":"git","level":"fail"}').mismatch(1, "doctor"))
        self.assertIsNone(after('{"time":"t","accounts":[]}').mismatch(3, "reap"))
        self.assertIn("says 0", after(done(0)).mismatch(3, "run") or "")
        self.assertIn("says 1", after(error(1)).mismatch(3, "apply") or "")
        for command, code in (("run", 0), ("status", 2), ("reap", 0)):
            self.assertIn("never said why", after().mismatch(cast(Any, code), command) or "")
        with self.assertRaisesRegex(ValueError, "after the last one"):
            after(done(0), done(0))

    def test_a_signal_can_only_kill_what_has_not_begun(self) -> None:
        call = _argv.Invocation(("run",))
        self.assertEqual((Session(call).end(-signal.SIGTERM).exit, Session(call).owed(-signal.SIGTERM)), (130, None))
        begun = Session(call)
        begun.feed(b'{"event":"exported","time":"t"}\n')
        with self.assertRaisesRegex(BurstError, "SIGTERM") as caught:
            begun.end(-signal.SIGTERM)
        self.assertEqual((caught.exception.exit, caught.exception.debt), (None, True))
        late = Session(call)
        late.feed(b'{"event":"done","wave":"w","exit":3}\n')
        self.assertEqual((late.end(-signal.SIGTERM).exit, late.end(-signal.SIGTERM).debt), (3, True))


class Arguments(Case):
    def test_options_become_flags_and_a_value_never_becomes_a_flag(self) -> None:
        self.assertEqual(
            _argv.run(["bash", "-c", "--json"], {"name": "--all", "profiles": ["a", "b"], "reports": ["x", "y"], "strict": True, "no_collect_on_cancel": False, "max_log": 5}).args,
            ("run", "--json", "--profile=a,b", "--strict", "--report=x", "--report=y", "--max-log=5", "--name=--all", "--", "bash", "-c", "--json"),
        )
        self.assertEqual(
            _argv.wave(None, 3, ["t", "{i}"], {"parallel": 2, "size": "s"}).args, ("wave", "--json", "--size=s", "--parallel=2", "--shards=3", "--", "t", "{i}")
        )
        self.assertEqual(
            _argv.apply("l1", {"check": True, "three_way": True, "allow_paths": ["-x"]}).args, ("apply", "--json", "--check", "--3way", "--allow-path=-x", "l1")
        )
        self.assertEqual(_argv.collect("l1", {"wait": True, "out": "o"}).args, ("collect", "--json", "--wait", "--out=o", "l1"))
        self.assertEqual(_argv.status(None, "w1").args, ("status", "--json", "--wave=w1"))
        self.assertEqual(_argv.cancel(None, None, True).args, ("cancel", "--json", "--all"))
        self.assertEqual(_argv.reap({"dry_run": True, "stateless": True}).args, ("reap", "--json", "--dry-run", "--stateless"))
        self.assertEqual(_argv.doctor({"reaper": True}).args, ("doctor", "--json", "--reaper"))

    def test_both_sdks_know_the_same_flags(self) -> None:
        typescript = (ROOT / "sdk" / "typescript" / "src" / "argv.ts").read_text()
        for flag in _argv._JOB.values():
            self.assertRegex(typescript, rf'\n    "?{flag}"?: o\.')

    def test_wrong_arguments_never_start_burst(self) -> None:
        for id in ("--all", "-h", ""):
            calls: list[Callable[[], object]] = [lambda: _argv.apply(id, {}), lambda: _argv.collect(id, {}), lambda: _argv.status(id, None), lambda: _argv.cancel(id, None, False)]
            for call in calls:
                with self.subTest(id), self.assertRaises(BurstError):
                    call()
        wrongs: list[Callable[[], object]] = [
            lambda: _argv.run([], {}),
            lambda: _argv.run("rm -rf x", {}),
            lambda: _argv.run(["x"], {"attempts": 1.5}),
            lambda: _argv.run(["x"], {"attempts": -1}),
            lambda: _argv.status("l1", "w1"),
            lambda: _argv.cancel(None, None, False),
            lambda: _argv.cancel("l1", None, True),
            lambda: _argv.wave(None, None, None, {}),
            lambda: _argv.wave([{"argv": ["x"]}], 2, None, {}),
            *(partial(_argv.wave, None, n, ["x"], {}) for n in (0, -1, 10_001, True)),
        ]
        for wrong in wrongs:
            with self.assertRaises(BurstError):
                wrong()
        with self.assertRaisesRegex(TypeError, "no_such"):
            _argv.run(["x"], {"no_such": 1})

    def test_the_jobs_of_a_wave_fit_the_limits_of_burst(self) -> None:
        def line(size: int) -> JobInput:
            return {"command": "x" * (size - len('{"command":""}\n'))}

        call = _argv.wave([line(32 * 1024), {"argv": ["größe"]}], None, None, {})
        self.assertEqual(call.args, ("wave", "--json", "--jobs=-"))
        self.assertEqual([len(x) for x in (call.stdin or b"").split(b"\n")], [32 * 1024 - 1, 20, 0])
        with self.assertRaisesRegex(BurstError, "job 2 has 32769 bytes"):
            _argv.wave([{"argv": ["x"]}, line(32 * 1024 + 1)], None, None, {})
        for n in (0, 10_001):
            with self.assertRaisesRegex(BurstError, f"got {n}"):
                _argv.wave([{"argv": ["x"]}] * n, None, None, {})
        self.assertEqual((_argv.wave([{"argv": ["x"]}] * 10_000, None, None, {}).stdin or b"").count(b"\n"), 10_000)


class Life(Case):
    def test_the_life_of_a_child(self) -> None:
        T = ABORT_AFTER

        def play(*events: tuple[float, Happening]) -> str:
            state, out = State(), []
            for at, what in events:
                state, action = step(state, at, what)
                out.append(state.stage + "!" * action.signal + ("" if action.wake_in is None else f"+{action.wake_in:g}"))
            return " ".join(out)

        for want, events in {
            "running exited": ((0, "spawned"), (1, "closed")),
            "running stopping! stopping stopping exited": ((0, "spawned"), (1, "stop"), (2, "stop"), (9, "stop"), (10, "closed")),
            "starting stopping!": ((0, "stop"), (1, "spawned")),
            f"starting starting stopping!+{T} aborting!": ((0, "abort"), (0, "stop"), (1, "spawned"), (1 + T, "wake")),
            "running stopping! stopping aborting! aborting": ((0, "spawned"), (1, "interrupt"), (1.5, "interrupt"), (1 + T, "interrupt"), (9, "interrupt")),
            f"running stopping! stopping+{T - 1} aborting! aborting": ((0, "spawned"), (1, "stop"), (2, "abort"), (1 + T, "wake"), (9, "abort")),
            f"running stopping!+{T} aborting!": ((0, "spawned"), (1, "abort"), (1 + T, "wake")),
            "running stopping! aborting!": ((0, "spawned"), (1, "stop"), (1 + T, "abort")),
            "running stopping! stopping": ((0, "spawned"), (1, "stop"), (1 + T, "wake")),
            "exited exited exited exited": ((0, "closed"), (1, "stop"), (2, "abort"), (3, "spawned")),
        }.items():
            self.assertEqual(play(*cast(Any, events)), want)


class Binary(Case):
    def test_a_missing_or_broken_binary_says_what_to_do(self) -> None:
        dir = self.scratch()
        with mock.patch.object(_binary, "__file__", str(dir / "_binary.py")):
            with self.assertRaisesRegex(BurstError, "pip install"):
                _binary.find_binary()
            Path(dir / "bin").mkdir()
            Path(dir / "bin" / "burst").write_text("")
            with self.assertRaisesRegex(BurstError, "can't be run"):
                _binary.find_binary()


if __name__ == "__main__":
    unittest.main()
