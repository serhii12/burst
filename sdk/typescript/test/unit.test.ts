import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import * as argv from "../src/argv.ts";
import { findBinary } from "../src/binary.ts";
import { BurstError } from "../src/errors.ts";
import { ABORT_AFTER_MS, START, step } from "../src/lifecycle.ts";
import type { Happening, State } from "../src/lifecycle.ts";
import type { CallOptions, Outcome } from "../src/index.ts";
import { Lines, MAX_LINE, Seen, decode } from "../src/stream.ts";

const corpus = readFileSync(new URL("../../../schemas/v1.examples.ndjson", import.meta.url));

test("every example of the schema decodes, whatever the chunks", () => {
  const whole = [...new Lines().push(corpus)];
  const kinds = whole.map((line) => decode(line).kind);
  assert.deepEqual([...new Set(kinds)], [
    "EventRecord", "ResultRecord", "DoneRecord", "StatusRecord", "VerdictRecord", "ReapReportRecord", "CheckRecord", "ErrorRecord",
  ]);
  for (const size of [1, 2, 3, 7, 1000]) {
    const lines = new Lines();
    const got: string[] = [];
    for (let at = 0; at < corpus.length; at += size) got.push(...lines.push(corpus.subarray(at, at + size)));
    assert.deepEqual(got, whole);
    assert.equal(lines.rest, 0);
  }
  assert.match(whole[0] ?? "", /größe .* 漢字/);
});

test("a stream that is no NDJSON is refused", () => {
  assert.throws(() => [...new Lines().push(Buffer.from([0x22, 0xff, 0x22, 0x0a]))]);
  assert.throws(() => [...new Lines().push(Buffer.from([0xe6, 0xbc, 0x0a]))], "half of a character");
  const lines = new Lines();
  assert.deepEqual([...lines.push(Buffer.alloc(MAX_LINE, 97))], []);
  assert.throws(() => [...lines.push(Buffer.from("a"))], /more than/);
  const cut = new Lines();
  assert.deepEqual([...cut.push(Buffer.from('{}\n{"a"'))], ["{}"]);
  assert.equal(cut.rest, 4);
  for (const text of ["", "null", "[]", "1", "{", "{}", '{"event":"done"}', '{"event":"log"}', '{"check":"git"}', '\ufeff{"check":"git","level":"ok"}']) {
    assert.throws(() => decode(text), `took ${text}`);
  }
});

test("a record may have fields and events that this version doesn't know", () => {
  assert.equal(decode('{"event":"done","wave":"w","exit":0,"cost":1}').kind, "DoneRecord");
  assert.equal(decode('{"event":"paused","time":"2026-12-31T00:00:00Z"}').kind, "EventRecord");
  assert.equal(decode('{"event":"constructor","time":"2026-12-31T00:00:00Z"}').kind, "EventRecord");
});

test("the records and the exit code must agree", () => {
  const after = (...lines: string[]): Seen => {
    const seen = new Seen();
    for (const line of lines) seen.add(line);
    return seen;
  };
  const done = (exit: number): string => `{"event":"done","wave":"w","exit":${exit}}`;
  const error = (exit: number): string => `{"event":"error","exit":${exit},"code":"debt","message":"m"}`;
  for (const exit of [0, 1, 2, 3, 130] as const) assert.equal(after(done(exit)).mismatch(exit, "run"), undefined);
  assert.equal(after(error(4)).mismatch(4, "run"), undefined);
  assert.equal(after(error(3), done(3)).mismatch(3, "collect"), undefined);
  assert.match(after(done(0)).mismatch(3, "run") ?? "", /says 0/);
  assert.match(after(error(1)).mismatch(3, "apply") ?? "", /says 1/);
  assert.match(after().mismatch(0, "run") ?? "", /never said why/);
  assert.match(after().mismatch(2, "status") ?? "", /never said why/);
  assert.equal(after().mismatch(0, "status"), undefined);
  assert.equal(after('{"check":"git","level":"fail"}').mismatch(1, "doctor"), undefined);
  assert.equal(after('{"time":"t","accounts":[]}').mismatch(3, "reap"), undefined);
  assert.match(after().mismatch(0, "reap") ?? "", /never said why/);
  assert.throws(() => after(done(0), done(0)), /after the last one/);
});

test("options become flags, and a value never becomes a flag", () => {
  assert.deepEqual(argv.run(["bash", "-c", "--json"], { name: "--all", profiles: ["a", "b"], reports: ["x", "y"], strict: true, noCollectOnCancel: false, maxLog: 5 }).args, [
    "run", "--json", "--profile=a,b", "--strict", "--report=x", "--report=y", "--max-log=5", "--name=--all", "--", "bash", "-c", "--json",
  ]);
  assert.deepEqual(argv.wave({ shards: 3, command: ["t", "{i}"] }, { parallel: 2, size: "s" }).args, ["wave", "--json", "--size=s", "--parallel=2", "--shards=3", "--", "t", "{i}"]);
  assert.deepEqual(argv.apply("l1", { check: true, threeWay: true, allowPaths: ["-x"] }).args, ["apply", "--json", "--check", "--3way", "--allow-path=-x", "l1"]);
  assert.deepEqual(argv.collect("l1", { wait: true, out: "o" }).args, ["collect", "--json", "--wait", "--out=o", "l1"]);
  assert.deepEqual(argv.status({ wave: "w1" }).args, ["status", "--json", "--wave=w1"]);
  assert.deepEqual(argv.cancel({ all: true }).args, ["cancel", "--json", "--all"]);
  assert.deepEqual(argv.reap({ dryRun: true, stateless: true }).args, ["reap", "--json", "--dry-run", "--stateless"]);
  assert.deepEqual(argv.doctor({ reaper: true }).args, ["doctor", "--json", "--reaper"]);
});

test("wrong arguments never start burst", () => {
  for (const id of ["--all", "-h", ""]) {
    assert.throws(() => argv.apply(id, {}), BurstError);
    assert.throws(() => argv.collect(id, {}), BurstError);
    assert.throws(() => argv.status({ lease: id }), BurstError);
    assert.throws(() => argv.cancel({ lease: id }), BurstError);
  }
  assert.throws(() => argv.run([], {}), /empty/);
  assert.throws(() => argv.run(["x"], { attempts: 1.5 }), /whole/);
  assert.throws(() => argv.status({ lease: "l1", wave: "w1" }), /not both/);
  assert.throws(() => argv.cancel({ all: false } as never), BurstError);
  for (const shards of [0, -1, 1.5, 10_001]) assert.throws(() => argv.wave({ shards, command: ["x"] }, {}), BurstError);
});

test("the jobs of a wave fit the limits of burst", () => {
  const line = (size: number): { command: string } => ({ command: "x".repeat(size - '{"command":""}\n'.length) });
  const { args, stdin } = argv.wave({ jobs: [line(32 * 1024), { argv: ["größe"] }] }, {});
  assert.deepEqual(args, ["wave", "--json", "--jobs=-"]);
  assert.deepEqual(stdin?.split("\n").map((l) => Buffer.byteLength(l)), [32 * 1024 - 1, 20, 0]);
  assert.throws(() => argv.wave({ jobs: [{ argv: ["x"] }, line(32 * 1024 + 1)] }, {}), /job 2 has 32769 bytes/);
  assert.throws(() => argv.wave({ jobs: [] }, {}), /1 to 10000/);
  assert.throws(() => argv.wave({ jobs: Array(10_001).fill({ argv: ["x"] }) }, {}), /got 10001/);
  assert.equal(argv.wave({ jobs: Array(10_000).fill({ argv: ["x"] }) }, {}).stdin?.length, 10_000 * '{"argv":["x"]}\n'.length);
});

test("the life of a child", () => {
  const T = ABORT_AFTER_MS;
  const play = (...events: [number, Happening][]): string => {
    let state: State = START;
    const out: string[] = [];
    for (const [at, what] of events) {
      const [next, { signal, wakeIn }] = step(state, at, what);
      state = next;
      out.push(`${state.stage}${signal ? "!" : ""}${wakeIn === undefined ? "" : `+${wakeIn}`}`);
    }
    return out.join(" ");
  };
  assert.equal(play([0, "spawned"], [5, "closed"]), "running exited");
  assert.equal(play([0, "spawned"], [5, "stop"], [6, "stop"], [T + 9, "stop"], [T + 10, "closed"]), "running stopping! stopping stopping exited");
  assert.equal(play([0, "stop"], [5, "spawned"]), "starting stopping!");
  assert.equal(play([0, "abort"], [1, "stop"], [5, "spawned"], [5 + T, "wake"]), `starting starting stopping!+${T} aborting!`);
  assert.equal(play([0, "spawned"], [5, "interrupt"], [15, "interrupt"], [5 + T, "interrupt"], [6 + T, "interrupt"]), "running stopping! stopping aborting! aborting");
  assert.equal(play([0, "spawned"], [5, "stop"], [15, "abort"], [5 + T, "wake"], [6 + T, "abort"]), `running stopping! stopping+${T - 10} aborting! aborting`);
  assert.equal(play([0, "spawned"], [5, "abort"], [5 + T, "wake"]), `running stopping!+${T} aborting!`);
  assert.equal(play([0, "spawned"], [5, "stop"], [5 + T, "abort"]), "running stopping! aborting!");
  assert.equal(play([0, "spawned"], [5, "stop"], [5 + T, "wake"]), "running stopping! stopping");
  assert.equal(play([0, "closed"], [1, "stop"], [2, "abort"], [3, "spawned"]), "exited exited exited exited");
});

test("the package names the type of each record", () => {
  const outcome: Outcome = "job_failed"; // the word of a record, not the answer of a call
  const options: CallOptions = { onEvent: (e) => e.event === "log" && e.text };
  assert.ok(outcome && options);
});

test("a platform without a binary, and a package that is missing, say what to do", () => {
  assert.throws(() => findBinary("win32-x64"), /no binary for win32-x64/);
  assert.throws(() => findBinary("linux-x64"), /npm install @serhii12\/burst-linux-x64@0\.0\.0/);
});
