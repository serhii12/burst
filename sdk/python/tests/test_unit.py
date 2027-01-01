from __future__ import annotations

import ast
import json
import math
import os
import re
import signal
import unittest
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any, cast
from unittest import mock

from support import ROOT, Case, executable

import burst_sandbox
from burst_sandbox import BurstError, JobInput, _argv, _records
from burst_sandbox import _binary
from burst_sandbox._lifecycle import ABORT_AFTER, Happening, State, step
from burst_sandbox._session import Session
from burst_sandbox._stream import MAX_LINE, MAX_STDERR, Lines, Seen, Tail, decode

CORPUS = (ROOT / "schemas" / "v1.examples.ndjson").read_bytes()


EVENT = '{"event":"log","time":"t"}'
RESULT = '{"event":"result","outcome":"ok","cleanup":"confirmed"}'
REPORT = '{"time":"t","accounts":[]}'


def done(exit: int) -> str:
    return json.dumps({"event": "done", "wave": "w", "exit": exit})


def error(exit: int) -> str:
    return json.dumps({"event": "error", "exit": exit, "code": "debt", "message": "m"})


def check(level: str) -> str:
    return json.dumps({"check": "git", "level": level})


def after(command: str, *lines: str) -> Seen:
    seen = Seen(command)
    for line in lines:
        seen.add(line)
    return seen


def session(**more: object) -> str:
    record = {
        "event": "session", "lease": "l1", "pool": "p", "account": {"provider": "fake", "account_id": "a"}, "profile": "fast", "phase": "ready", "created": "t", "updated": "t", "expires": "t", "opened_at": "t",
        "cleanup": "pending", "managed": True, "debt": False,
    }  # fmt: skip
    return json.dumps({k: v for k, v in {**record, **more}.items() if v is not None})


ENDED = session(phase="deleted", managed=False)


class Package(Case):
    def test_every_word_and_record_of_a_call_has_a_public_name(self) -> None:
        # These belong to commands that the SDK doesn't have.
        private = {"DemoRecord", "DemoStep", "VersionRecord", "WireRecord", "FORMS"}
        made = {name for name in vars(_records) if name[0].isupper()} - {"Final", "Literal", "NotRequired", "TypedDict"} - private
        self.assertIn("Posture", made)
        self.assertEqual(made - set(burst_sandbox.__all__), set())
        for name in burst_sandbox.__all__:
            self.assertTrue(hasattr(burst_sandbox, name), name)

    def test_the_async_adapter_knows_each_type(self) -> None:
        tree = ast.parse((ROOT / "sdk/python/src/burst_sandbox/_async.py").read_text())
        self.assertEqual([node.lineno for node in ast.walk(tree) if isinstance(node, ast.Name) and node.id == "Any"], [])


class Stream(Case):
    def test_every_example_of_the_schema_decodes_whatever_the_chunks(self) -> None:
        whole = list(Lines().push(CORPUS))
        kinds = [decode(line)[0] for line in whole]
        self.assertEqual(
            list(dict.fromkeys(kinds)),
            ["EventRecord", "ResultRecord", "DoneRecord", "StatusRecord", "SessionRecord", "VerdictRecord", "ReapReportRecord", "CheckRecord", "ErrorRecord", "VersionRecord", "DemoRecord"],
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
        for exit in (0, 1, 2, 3, 130):
            self.assertIsNone(after("run", done(exit)).contradiction(cast(Any, exit)))
        self.assertIsNone(after("run", error(4)).contradiction(4))
        self.assertIsNone(after("collect", error(3), done(3)).contradiction(3))
        self.assertIn("says 0", after("run", done(0)).contradiction(3) or "")
        self.assertIn("says 1", after("apply", error(1)).contradiction(3) or "")
        self.assertIn("says 3", after("collect", error(3), done(0)).contradiction(0) or "")
        self.assertIn("after an error", after("status", error(0)).contradiction(0) or "")

    def test_a_debt_is_never_taken_back(self) -> None:
        self.assertTrue(after("collect", error(3), done(0)).debt)
        self.assertTrue(after("run", done(3)).debt)
        self.assertFalse(after("run", error(2), done(2)).debt)
        wrong = Seen("cancel")
        with self.assertRaisesRegex(ValueError, "no place"):
            wrong.add(done(3))
        self.assertTrue(wrong.debt)

    def test_each_exit_code_needs_a_reason(self) -> None:
        cases: list[tuple[str, tuple[str, ...], tuple[int, ...]]] = [
            ("run", (), ()),
            ("status", (), (0,)),
            ("cancel", (), (0,)),
            ("apply", (), ()),
            ("reap", (), ()),
            ("reap", (REPORT,), (0, 1, 3)),
            ("doctor", (), ()),
            ("doctor", (check("ok"), check("warn")), (0,)),
            ("doctor", (check("ok"), check("fail")), (1, 4)),
        ]
        for command, lines, good in cases:
            seen = after(command, *lines)
            self.assertEqual(tuple(exit for exit in (0, 1, 2, 3, 4, 130) if seen.explains(cast(Any, exit))), good, (command, lines))
        self.assertTrue(after("run", done(0)).explains(0) and after("collect", error(2)).explains(2))

    def test_one_session_that_has_ended_says_nothing_about_the_others(self) -> None:
        cases: list[tuple[str, bool, tuple[str, ...], tuple[int, ...]]] = [
            ("up", False, (), ()),
            ("up", False, (session(),), (0,)),
            ("up", False, (session(opened_at=None),), ()),
            ("ls", False, (), (0,)),
            ("ls", True, (session(), ENDED), (0,)),
            ("down", False, (), ()),
            ("down", False, (ENDED,), (0,)),
            ("down", False, (session(),), ()),
            ("down", False, (ENDED, ENDED), ()),
            ("down", True, (), (0,)),
            ("down", True, (ENDED, ENDED), (0,)),
            ("down", True, (ENDED, session()), ()),
        ]
        for command, many, lines, good in cases:
            seen = Seen(command, many)
            for line in lines:
                seen.add(line)
            self.assertEqual(tuple(exit for exit in (0, 1, 2, 3, 4, 130) if seen.explains(cast(Any, exit))), good, (command, lines))
            self.assertFalse(seen.settled)
        self.assertTrue(after("down", ENDED, session(debt=True), ENDED).debt)
        after("up", session(), error(3))
        after("down", ENDED, ENDED, error(3))
        wrongs: list[tuple[str, ...]] = [("up", session(), session()), ("up", EVENT), ("down", EVENT), ("ls", done(0)), ("status", session()), ("run", session())]
        for command, *rest in wrongs:
            with self.assertRaisesRegex(ValueError, "no place"):
                after(command, *rest)

    def test_each_command_has_its_own_records_in_one_order(self) -> None:
        for command in ("run", "wave", "collect"):
            after(command, EVENT, EVENT, RESULT, RESULT, error(2), done(2))
            if command == "wave":
                after(command, EVENT, RESULT, EVENT, RESULT, EVENT, error(2), done(2))
            else:
                with self.assertRaisesRegex(ValueError, "no place"):
                    after(command, RESULT, EVENT)
            after(command, error(4))
            for lines in ((done(0), EVENT), (error(2), RESULT), (done(0), done(0)), (error(2), error(2)), (done(0), RESULT), (REPORT,), (check("ok"),)):
                with self.assertRaisesRegex(ValueError, "no place"):
                    after(command, *lines)
        after("reap", REPORT, error(1))
        after("doctor", check("ok"), check("ok"), error(1))
        wrongs = (("cancel", done(0)), ("status", EVENT), ("status", error(1), done(1)), ("reap", EVENT), ("reap", REPORT, REPORT), ("doctor", REPORT), ("apply", RESULT))
        for command, *rest in wrongs:
            with self.subTest(command), self.assertRaisesRegex(ValueError, "no place"):
                after(command, *rest)

    def test_a_known_field_with_a_wrong_value_is_no_record(self) -> None:
        def spoil(value: Any, put: Callable[[Any], str]) -> None:
            """Every field, also further in, gets a value of another type."""
            bads: list[Any] = [None, 7]
            if not isinstance(value, (dict, list)):
                bads = [None, {"a": 1}, [], [value], 7 if isinstance(value, str) else "7", 1 if isinstance(value, bool) else True, math.nan if isinstance(value, float) else 1.5]
            for bad in bads:
                with self.subTest(put(bad)), self.assertRaises(ValueError):
                    decode(put(bad))
            if isinstance(value, dict):
                for key, sub in value.items():
                    spoil(sub, lambda x, key=key: put({**value, key: x}))  # type: ignore[misc]
            if isinstance(value, list):
                for n, sub in enumerate(value):
                    spoil(sub, lambda x, n=n: put([*value[:n], x, *value[n + 1 :]]))  # type: ignore[misc]

        for line in CORPUS.decode().splitlines():
            spoil(json.loads(line), json.dumps)
        result = {"event": "result", "outcome": "ok", "cleanup": "confirmed"}
        self.assertEqual(decode(json.dumps(result))[0], "ResultRecord")
        wrongs: list[dict[str, object]] = [{"outcome": []}, {"cleanup": 99}, {"outcome": "oops"}, {"exit": 1.0}, {"skipped": "a"}, {"skipped": [1]}]
        for wrong in wrongs:
            with self.subTest(wrong), self.assertRaises(ValueError):
                decode(json.dumps({**result, **wrong}))
        for text in (done(5), CORPUS.decode().splitlines()[6].replace('"attempt":2', '"attempt":-2')):
            with self.subTest(text), self.assertRaises(ValueError):
                decode(text)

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
            _argv.run(["bash", "-c", "--json"], {"name": "--all", "profiles": ["a", "b"], "reports": ["x", "y"], "strict": True, "no_collect_on_cancel": False, "max_log": 5, "max_report": 6}).args,
            ("run", "--json", "--profile=a,b", "--strict", "--report=x", "--report=y", "--max-log=5", "--max-report=6", "--name=--all", "--", "bash", "-c", "--json"),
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
        self.assertEqual(
            _argv.up("a", {"name": "--all", "ttl": "1h", "size": "s", "upload": True, "repo": "r", "include": ["-x", "y"], "hook": "dev"}).args,
            ("up", "--json", "--profile=a", "--name=--all", "--ttl=1h", "--size=s", "--upload", "--repo=r", "--include=-x", "--include=y", "--hook=dev"),
        )
        self.assertEqual(_argv.up("a", {"upload": False, "include": ()}).args, ("up", "--json", "--profile=a"))
        self.assertEqual((_argv.ls(False).args, _argv.ls(True).args), (("ls", "--json"), ("ls", "--json", "--all")))
        self.assertEqual([_argv.down(*c).args[2:] for c in (("dev", None, False), (None, "l1", False), (None, None, True))], [("dev",), ("l1",), ("--all",)])

    def test_both_sdks_know_the_same_flags(self) -> None:
        typescript = (ROOT / "sdk" / "typescript" / "src" / "argv.ts").read_text()
        words = {"switch": "on", "count": "count", "text": "text", "each": "each", "joined": "joined"}
        for flag, kind in _argv._JOB.values():
            self.assertRegex(typescript, rf'\n    \.\.\.{words[kind]}\("{flag}", o\.')
        for flag in ("profile", "name", "ttl", "size", "upload", "repo", "include", "hook"):
            self.assertRegex(typescript, rf'"up", "--json"[\s\S]*\("{flag}", o\.')
        passed = re.search(r"PASSED = \[(.*)\]", (ROOT / "sdk" / "typescript" / "src" / "binary.ts").read_text())
        assert passed is not None
        self.assertEqual(tuple(json.loads(f"[{passed[1]}]")), _binary.PASSED)

    def test_wrong_arguments_never_start_burst(self) -> None:
        for id in ("--all", "-h", ""):
            calls: list[Callable[[], object]] = [lambda: _argv.apply(id, {}), lambda: _argv.collect(id, {}), lambda: _argv.status(id, None), lambda: _argv.cancel(id, None, False), lambda: _argv.down(id, None, False), lambda: _argv.down(None, id, False)]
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
            lambda: _argv.down(None, None, False),
            lambda: _argv.down("a", "l1", False),
            lambda: _argv.down("a", None, True),
            lambda: _argv.up(cast(Any, None), {}),
            lambda: _argv.up(cast(Any, ["a"]), {}),
            lambda: _argv.up("a", {"include": "x"}),
            lambda: _argv.up("a", {"ttl": 5}),
            lambda: _argv.wave(None, None, None, {}),
            lambda: _argv.wave([{"argv": ["x"]}], 2, None, {}),
            *(partial(_argv.wave, None, n, ["x"], {}) for n in (0, -1, 10_001, True)),
        ]
        for wrong in wrongs:
            with self.assertRaises(BurstError):
                wrong()
        bad: list[dict[str, object]] = [
            {"attempts": True}, {"max_log": False}, {"attempts": "3"}, {"strict": 1}, {"strict": "yes"}, {"ttl": 45}, {"ttl": True}, {"ttl": b"45m"},
            {"profiles": "ab"}, {"profiles": [1]}, {"profiles": b"ab"}, {"profiles": bytearray(b"ab")}, {"profiles": memoryview(b"ab")}, {"profiles": {"a"}},
            {"reports": "x"}, {"reports": [None]}, {"include": bytearray(b"ab")}, {"include": [["x"]]}, {"name": 7}, {"name": ["x"]},
        ]  # fmt: skip
        for options in bad:
            with self.subTest(options), self.assertRaises(BurstError):
                _argv.run(["x"], options)
        with self.assertRaises(BurstError):
            _argv.wave(None, 1, ["x"], {"parallel": True})
        for command in (["x", 1], [None], bytearray(b"ab")):
            with self.subTest(command), self.assertRaises(BurstError):
                _argv.run(cast(Any, command), {})
        with self.assertRaisesRegex(TypeError, "no_such"):
            _argv.run(["x"], {"no_such": 1})

    def test_an_error_never_repeats_what_it_refuses(self) -> None:
        secret: Any = "fake-secret"
        calls: list[Callable[[], object]] = [
            lambda: _argv.run(["echo", secret, 1], {}),  # type: ignore[list-item]
            lambda: _argv.run(secret, {}),
            lambda: _argv.collect(f"-{secret}", {}),
            lambda: _argv.status(None, [secret]),  # type: ignore[arg-type]
            lambda: _argv.cancel(None, None, secret),
            lambda: _argv.down(None, None, secret),
            lambda: _argv.down(f"-{secret}", None, False),
            lambda: _argv.up([secret], {}),  # type: ignore[arg-type]
            lambda: _argv.wave(None, secret, ["x"], {}),
            *(partial(_argv.run, ["x"], {name: value}) for name, value in (("reports", [secret, None]), ("profiles", secret), ("strict", secret), ("attempts", secret), ("ttl", [secret]))),
        ]
        for n, call in enumerate(calls):
            with self.subTest(n), self.assertRaises(BurstError) as caught:
                call()
            self.assertNotIn(secret, str(caught.exception))

    def test_only_a_bool_turns_a_switch_on(self) -> None:
        for value in (1, 0, "yes", "", None, [1]):
            with self.subTest(value), self.assertRaises(BurstError):
                _argv.cancel(None, None, cast(Any, value))
            for lease, wave in (("l1", None), (None, "w1")):
                with self.subTest((lease, wave, value)), self.assertRaises(BurstError):
                    _argv.cancel(lease, wave, cast(Any, value))
        switches: list[tuple[Callable[[dict[str, object]], object], str]] = [
            *((partial(_argv.run, ["x"]), name) for name, (_, kind) in _argv._JOB.items() if kind == "switch"),
            (partial(_argv.collect, "l1"), "wait"),
            *((partial(_argv.apply, "l1"), name) for name in ("check", "force", "three_way")),
            *((_argv.reap, name) for name in ("dry_run", "stateless")),
            (_argv.doctor, "reaper"),
            (partial(_argv.up, "a"), "upload"),
        ]
        for start, name in switches:
            for value in (1, 0, "yes"):
                with self.subTest((name, value)), self.assertRaisesRegex(BurstError, name):
                    start({name: value})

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
    def test_a_binary_is_a_path_to_a_file_that_runs_and_never_a_name(self) -> None:
        dir = self.scratch()
        good = executable(dir / "burst", "#!/bin/sh\n")
        self.assertEqual((_binary.given_binary(good), _binary.given_binary(str(good))), (str(good), str(good)))
        (dir / "text").write_text("")
        (dir / "folder").mkdir()
        for bad in ("burst", "", "sh", Path("burst"), dir / "text", dir / "folder", dir / "nothing"):
            with self.subTest(bad), self.assertRaisesRegex(BurstError, "can't start"):
                _binary.given_binary(bad)

    def test_burst_gets_only_what_it_reads_from_the_environment(self) -> None:
        with mock.patch.dict(os.environ, {"BURST_SDK_TEST_MARKER": "secret"}):
            got = _binary.environment()
        self.assertEqual((got["PATH"], set(got) - set(_binary.PASSED)), (os.environ["PATH"], set()))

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
