import assert from "node:assert/strict";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import * as argv from "../src/argv.ts";
import { PASSED, environment, findBinary, givenBinary } from "../src/binary.ts";
import { BurstError } from "../src/errors.ts";
import { ABORT_AFTER_MS, START, step } from "../src/lifecycle.ts";
import type { Happening, State } from "../src/lifecycle.ts";
import type { CallOptions, Outcome } from "../src/index.ts";
import { Lines, MAX_LINE, Seen, decode } from "../src/stream.ts";
import { executable, scratch } from "./support.ts";

const corpus = readFileSync(new URL("../../../schemas/v1.examples.ndjson", import.meta.url));

test("every example of the schema decodes, whatever the chunks", () => {
  const whole = [...new Lines().push(corpus)];
  const kinds = whole.map((line) => decode(line).kind);
  assert.deepEqual([...new Set(kinds)], [
    "EventRecord", "ResultRecord", "DoneRecord", "StatusRecord", "SessionRecord", "VerdictRecord", "ReapReportRecord", "CheckRecord", "ErrorRecord", "VersionRecord", "DemoRecord",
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

test("a known field with a wrong value is no record", () => {
  const good = corpus.toString("utf8").trimEnd().split("\n");
  // Every field of every example, also further in, gets a value of another type.
  const spoil = (v: unknown, put: (x: unknown) => string): void => {
    if (typeof v !== "object" || v === null) {
      for (const bad of [null, { a: 1 }, [], [v], typeof v === "string" ? 7 : "7", typeof v === "boolean" ? 1 : true]) {
        assert.throws(() => decode(put(bad)), `took ${put(bad)}`);
      }
      return;
    }
    assert.throws(() => decode(put(7)));
    assert.throws(() => decode(put(null)));
    for (const [key, sub] of Object.entries(v)) {
      spoil(sub, (x) => put(Array.isArray(v) ? v.map((old, i) => (String(i) === key ? x : old)) : { ...v, [key]: x }));
    }
  };
  for (const line of good) spoil(JSON.parse(line), JSON.stringify);
  const result = { event: "result", outcome: "ok", cleanup: "confirmed" };
  assert.equal(decode(JSON.stringify(result)).kind, "ResultRecord");
  for (const bad of [{ outcome: [] }, { cleanup: 99 }, { outcome: "oops" }, { exit: 1.5 }, { skipped: "a" }, { skipped: [1] }]) {
    assert.throws(() => decode(JSON.stringify({ ...result, ...bad })), JSON.stringify(bad));
  }
  assert.throws(() => decode('{"event":"done","wave":"w","exit":5}'), /exit/);
  assert.throws(() => decode(good.find((l) => l.includes('"attempt":2'))?.replace('"attempt":2', '"attempt":-2') ?? ""), /attempt/);
});

const after = (command: string, ...lines: string[]): Seen => {
  const seen = new Seen(command);
  for (const line of lines) seen.add(line);
  return seen;
};
const done = (exit: number): string => `{"event":"done","wave":"w","exit":${exit}}`;
const error = (exit: number): string => `{"event":"error","exit":${exit},"code":"debt","message":"m"}`;
const check = (level: string): string => `{"check":"git","level":"${level}"}`;
const EVENT = '{"event":"log","time":"t"}';
const RESULT = '{"event":"result","outcome":"ok","cleanup":"confirmed"}';
const REPORT = '{"time":"t","accounts":[]}';

const session = (more: object = {}): string =>
  JSON.stringify({
    event: "session", lease: "l1", pool: "p", account: { provider: "fake", account_id: "a" }, profile: "fast", phase: "ready", created: "t", updated: "t", expires: "t", opened_at: "t",
    cleanup: "pending", managed: true, debt: false, ...more,
  });
const ENDED = session({ phase: "deleted", managed: false });

test("one session that has ended says nothing about the others", () => {
  for (const [command, many, lines, good] of [
    ["up", false, [], []], ["up", false, [session()], [0]], ["up", false, [session({ opened_at: undefined })], []], ["ls", false, [], [0]], ["ls", true, [session(), ENDED], [0]],
    ["down", false, [], []], ["down", false, [ENDED], [0]], ["down", false, [session()], []], ["down", false, [ENDED, ENDED], []],
    ["down", true, [], [0]], ["down", true, [ENDED, ENDED], [0]], ["down", true, [ENDED, session()], []],
  ] as const) {
    const seen = new Seen(command, many);
    for (const line of lines) seen.add(line);
    assert.deepEqual(([0, 1, 2, 3, 4, 130] as const).filter((exit) => seen.explains(exit)), good, `${command} ${lines}`);
    assert.equal(seen.settled, false);
  }
  assert.equal(after("down", ENDED, session({ debt: true }), ENDED).debt, true);
  after("up", session(), error(3));
  after("down", ENDED, ENDED, error(3));
  for (const [command, ...lines] of [["up", session(), session()], ["up", EVENT], ["down", EVENT], ["ls", done(0)], ["status", session()], ["run", session()]] as const) {
    assert.throws(() => after(command, ...lines), /no place/, `${command} ${lines}`);
  }
});

test("the records and the exit code must agree", () => {
  for (const exit of [0, 1, 2, 3, 130] as const) assert.equal(after("run", done(exit)).contradiction(exit), undefined);
  assert.equal(after("run", error(4)).contradiction(4), undefined);
  assert.equal(after("collect", error(3), done(3)).contradiction(3), undefined);
  assert.match(after("run", done(0)).contradiction(3) ?? "", /says 0/);
  assert.match(after("apply", error(1)).contradiction(3) ?? "", /says 1/);
  assert.match(after("collect", error(3), done(0)).contradiction(0) ?? "", /says 3/);
  assert.match(after("status", error(0)).contradiction(0) ?? "", /after an error/);
});

test("a debt is never taken back", () => {
  assert.equal(after("collect", error(3), done(0)).debt, true);
  assert.equal(after("run", done(3)).debt, true);
  assert.equal(after("run", error(2), done(2)).debt, false);
  const wrong = new Seen("cancel");
  assert.throws(() => wrong.add(done(3)), /no place/);
  assert.equal(wrong.debt, true);
});

test("each exit code needs a reason", () => {
  for (const [command, lines, good] of [
    ["run", [], []], ["run", [done(0)], [0]], ["collect", [error(2)], [2]], ["status", [], [0]], ["cancel", [], [0]], ["apply", [], []],
    ["reap", [], []], ["reap", [REPORT], [0, 1, 3]], ["doctor", [], []], ["doctor", [check("ok"), check("warn")], [0]], ["doctor", [check("ok"), check("fail")], [1, 4]],
  ] as const) {
    const seen = after(command, ...lines);
    if (seen.done ?? seen.problem) assert.ok(good.every((exit) => seen.explains(exit)));
    else assert.deepEqual(([0, 1, 2, 3, 4, 130] as const).filter((exit) => seen.explains(exit)), good, `${command} ${lines}`);
  }
});

test("each command has its own records, in one order", () => {
  after("wave", EVENT, RESULT, EVENT, RESULT, EVENT, error(2), done(2));
  for (const command of ["run", "collect"]) assert.throws(() => after(command, RESULT, EVENT), /no place/, command);
  for (const command of ["run", "wave", "collect"]) {
    after(command, EVENT, EVENT, RESULT, RESULT, error(2), done(2));
    after(command, error(4));
    for (const lines of [[done(0), EVENT], [error(2), RESULT], [done(0), done(0)], [error(2), error(2)], [done(0), RESULT], [REPORT], [check("ok")]]) assert.throws(() => after(command, ...lines), /no place/, `${command} ${lines}`);
  }
  after("reap", REPORT, error(1));
  after("doctor", check("ok"), check("ok"), error(1));
  for (const [command, ...lines] of [["cancel", done(0)], ["status", EVENT], ["status", error(1), done(1)], ["reap", EVENT], ["reap", REPORT, REPORT], ["doctor", REPORT], ["apply", RESULT]] as const) {
    assert.throws(() => after(command, ...lines), /no place/, `${command} ${lines}`);
  }
});

test("options become flags, and a value never becomes a flag", () => {
  assert.deepEqual(argv.run(["bash", "-c", "--json"], { name: "--all", profiles: ["a", "b"], reports: ["x", "y"], strict: true, noCollectOnCancel: false, maxLog: 5, maxReport: 6 }).args, [
    "run", "--json", "--profile=a,b", "--strict", "--report=x", "--report=y", "--max-log=5", "--max-report=6", "--name=--all", "--", "bash", "-c", "--json",
  ]);
  assert.deepEqual(argv.wave({ shards: 3, command: ["t", "{i}"] }, { parallel: 2, size: "s" }).args, ["wave", "--json", "--size=s", "--parallel=2", "--shards=3", "--", "t", "{i}"]);
  assert.deepEqual(argv.apply("l1", { check: true, threeWay: true, allowPaths: ["-x"] }).args, ["apply", "--json", "--check", "--3way", "--allow-path=-x", "l1"]);
  assert.deepEqual(argv.collect("l1", { wait: true, out: "o" }).args, ["collect", "--json", "--wait", "--out=o", "l1"]);
  assert.deepEqual(argv.status({ wave: "w1" }).args, ["status", "--json", "--wave=w1"]);
  assert.deepEqual(argv.cancel({ all: true }).args, ["cancel", "--json", "--all"]);
  assert.deepEqual(argv.reap({ dryRun: true, stateless: true }).args, ["reap", "--json", "--dry-run", "--stateless"]);
  assert.deepEqual(argv.doctor({ reaper: true }).args, ["doctor", "--json", "--reaper"]);
  assert.deepEqual(argv.up({ profile: "a", name: "--all", ttl: "1h", size: "s", upload: true, repo: "r", include: ["-x", "y"], hook: "dev" }).args, [
    "up", "--json", "--profile=a", "--name=--all", "--ttl=1h", "--size=s", "--upload", "--repo=r", "--include=-x", "--include=y", "--hook=dev",
  ]);
  assert.deepEqual(argv.up({ profile: "a" }).args, ["up", "--json", "--profile=a"]);
  assert.deepEqual([argv.ls({}).args, argv.ls({ all: true }).args], [["ls", "--json"], ["ls", "--json", "--all"]]);
  assert.deepEqual([argv.down({ name: "dev" }), argv.down({ lease: "l1" }), argv.down({ all: true })].map((c) => c.args), [["down", "--json", "dev"], ["down", "--json", "l1"], ["down", "--json", "--all"]]);
});

test("wrong arguments never start burst", () => {
  for (const id of ["--all", "-h", ""]) {
    assert.throws(() => argv.apply(id, {}), BurstError);
    assert.throws(() => argv.collect(id, {}), BurstError);
    assert.throws(() => argv.status({ lease: id }), BurstError);
    assert.throws(() => argv.cancel({ lease: id }), BurstError);
    assert.throws(() => argv.down({ lease: id }), BurstError);
    assert.throws(() => argv.down({ name: id }), BurstError);
  }
  for (const o of [undefined, null, {}, { profile: 7 }, { profile: ["a"] }, { profile: "a", upload: 1 }, { profile: "a", include: "x" }, { profile: "a", ttl: 5 }]) assert.throws(() => argv.up(o as never), BurstError, JSON.stringify(o));
  for (const target of [{}, { all: false }, { all: 1 }, { name: "a", lease: "l1" }, { name: "a", all: true }, { name: undefined }, { id: "x" }]) assert.throws(() => argv.down(target as never), BurstError, JSON.stringify(target));
  for (const target of [undefined, null, [], [["lease", "l1"]], ["l1"], "l1", "", 7, true, () => {}, { lease: 7 }, { lease: null }, { name: ["a"] }]) assert.throws(() => argv.down(target as never), BurstError, String(target));
  assert.throws(() => argv.run([], {}), /empty/);
  assert.throws(() => argv.run(["x"], { attempts: 1.5 }), /whole/);
  for (const o of [
    { attempts: true }, { maxLog: false }, { attempts: "3" }, { attempts: -1 }, { strict: 1 }, { strict: "yes" }, { ttl: 45 }, { ttl: true },
    { profiles: "ab" }, { profiles: [1] }, { profiles: new Uint8Array([97]) }, { reports: "x" }, { reports: [null] }, { include: [["x"]] }, { name: 7 }, { name: ["x"] }, { ttl: null },
  ]) {
    assert.throws(() => argv.run(["x"], o as never), BurstError, JSON.stringify(o));
  }
  assert.throws(() => argv.wave({ shards: 1, command: ["x"] }, { parallel: true } as never), BurstError);
  for (const command of ["rm -rf x", ["x", 1], [null]]) assert.throws(() => argv.run(command as never, {}), BurstError);
  assert.throws(() => argv.status({ lease: "l1", wave: "w1" }), /not both/);
  assert.throws(() => argv.cancel({ all: false } as never), BurstError);
  for (const shards of [0, -1, 1.5, 10_001]) assert.throws(() => argv.wave({ shards, command: ["x"] }, {}), BurstError);
});

test("an error never repeats what it refuses", () => {
  const secret = "fake-secret";
  for (const call of [
    () => argv.run(["echo", secret, 1] as never, {}),
    () => argv.run(secret as never, {}),
    () => argv.collect(`-${secret}`, {}),
    () => argv.cancel({ all: secret } as never),
    () => argv.down({ all: secret } as never),
    () => argv.down({ name: `-${secret}` }),
    () => argv.up({ profile: [secret] } as never),
    () => argv.wave({ shards: secret, command: ["x"] } as never, {}),
    ...[{ reports: [secret, null] }, { profiles: secret }, { strict: secret }, { attempts: secret }, { ttl: [secret] }].map((o) => () => argv.run(["x"], o as never)),
  ]) {
    assert.throws(call, (err) => err instanceof BurstError && !err.message.includes(secret), String(call));
  }
});

test("only true turns a switch on", () => {
  for (const value of [1, 0, "yes", "", null, [1]]) {
    for (const call of [
      () => argv.cancel({ all: value } as never),
      ...["allowBinary", "retryAfterStart", "noCollectOnCancel", "includeIgnored", "strict"].map((name) => () => argv.run(["x"], { [name]: value })),
      () => argv.collect("l1", { wait: value } as never),
      ...["check", "force", "threeWay"].map((name) => () => argv.apply("l1", { [name]: value })),
      ...["dryRun", "stateless"].map((name) => () => argv.reap({ [name]: value })),
      () => argv.doctor({ reaper: value } as never),
      () => argv.up({ profile: "a", upload: value } as never),
      () => argv.ls({ all: value } as never),
      () => argv.down({ all: value } as never),
    ]) {
      assert.throws(call, BurstError, `${String(call)} ${String(value)}`);
    }
  }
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

test("a binary is a path to a file that runs, and never a name", (t) => {
  const dir = scratch((fn) => t.after(fn));
  const good = executable(join(dir, "burst"), "#!/bin/sh\n");
  assert.equal(givenBinary(good), good);
  writeFileSync(join(dir, "text"), "");
  mkdirSync(join(dir, "folder"));
  for (const bad of ["burst", "", "sh", join(dir, "text"), join(dir, "folder"), join(dir, "nothing"), 7 as never]) assert.throws(() => givenBinary(bad), BurstError, String(bad));
});

test("burst gets only what it reads from the environment", (t) => {
  process.env["BURST_SDK_TEST_MARKER"] = "secret";
  t.after(() => delete process.env["BURST_SDK_TEST_MARKER"]);
  const got = environment();
  assert.equal(got["PATH"], process.env["PATH"]);
  assert.deepEqual(Object.keys(got).filter((name) => !(PASSED as readonly string[]).includes(name)), []);
});
