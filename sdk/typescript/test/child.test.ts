import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import type { TestContext } from "node:test";
import { BurstError, burst } from "../src/index.ts";
import type { Burst, EventRecord } from "../src/index.ts";
import { MAX_STDERR, MAX_WAITING_BYTES } from "../src/child.ts";
import { MAX_LINE } from "../src/stream.ts";
import { fake, scratch } from "./support.ts";

function client(t: TestContext, body: string): Burst {
  return burst({ binary: fake(scratch((fn) => t.after(fn)), body) });
}

async function failure(call: Promise<unknown>): Promise<BurstError> {
  const err = await call.then(() => assert.fail("no error"), (e: unknown) => e);
  assert.ok(err instanceof BurstError, String(err));
  return err;
}

test("a character in two chunks and a long line arrive whole", async (t) => {
  const b = client(t, `
    const raw = Buffer.from(JSON.stringify({ time: "t", event: "log", text: "漢" + "x".repeat(200_000) }) + "\\n");
    const cut = raw.indexOf(Buffer.from("漢")) + 1;
    await new Promise((r) => process.stdout.write(raw.subarray(0, cut), r));
    await new Promise((r) => setImmediate(r));
    await new Promise((r) => process.stdout.write(raw.subarray(cut), r));
    await done(0);`);
  const texts: (string | undefined)[] = [];
  const got = await b.run(["x"], { onEvent: (e) => void texts.push(e.text) });
  assert.deepEqual([got.exit, got.debt, got.wave], [0, false, "w0"]);
  assert.deepEqual(texts, ["漢" + "x".repeat(200_000)]);
});

test("a record that never ends stops the jobs, and the debt still counts", async (t) => {
  const b = client(t, `
    const chunk = "x".repeat(1024 * 1024);
    for (let i = 0; i < 9; i++) await print(chunk);
    await signals(1);
    for (let i = 0; i < 3; i++) await print(chunk);
    await done(3);`);
  const err = await failure(b.run(["x"]));
  assert.deepEqual([err.exit, err.debt], [3, true]);
  assert.match(String(err.cause), new RegExp(`more than ${MAX_LINE}`));
});

test("a flood on stderr blocks nothing, and its end is kept", async (t) => {
  const b = client(t, `
    const chunk = "e".repeat(64 * 1024);
    for (let i = 0; i < 80; i++) await new Promise((r) => process.stderr.write(chunk, r));
    await new Promise((r) => process.stderr.write("the end", r));
    await print("nonsense\\n");
    await signals(1);
    await done(0);`);
  const err = await failure(b.run(["x"]));
  assert.equal(err.stderrTail.length, MAX_STDERR);
  assert.ok(err.stderrTail.endsWith("eethe end"));
});

const LOOP = `await event("up"); await signals(1); await result("a"); await done(130);`;

test("an onEvent that throws stops the jobs once and keeps their results", async (t) => {
  for (const onEvent of [() => { throw new Error("mine"); }, () => Promise.reject(new Error("mine"))]) {
    let calls = 0;
    const err = await failure(client(t, `await event("up"); await event("more"); await signals(1); await event("late"); await result("a"); await done(130);`).run(["x"], { onEvent: (_: EventRecord) => (calls++, onEvent()) }));
    assert.equal(calls, 1);
    assert.deepEqual([err.exit, err.debt, err.results[0]?.task, (err.cause as Error).message], [130, false, "a", "mine"]);
  }
});

test("an onEvent that is too slow ends the call and not the memory", async (t) => {
  const err = await failure(client(t, `for (let i = 0; i < 5000; i++) await event("e" + i); await signals(1); await done(130);`).run(["x"], { onEvent: () => new Promise(() => {}) }));
  assert.match(String(err.cause), /too slow/);
  assert.equal(err.exit, 130);
});

test("the queue of a slow onEvent counts the bytes of the stream", async (t) => {
  const count = 100;
  const text = "漢".repeat(80_000);
  assert.ok(text.length * count < MAX_WAITING_BYTES && Buffer.byteLength(text) * count > MAX_WAITING_BYTES);
  const b = client(t, `for (let i = 0; i < ${count}; i++) await event("漢".repeat(80_000)); await Promise.race([signals(1), new Promise((r) => setTimeout(r, 1000).unref())]); await done(at.length ? 130 : 0);`);
  let release = (): void => {};
  const hold = new Promise<void>((r) => (release = r));
  setTimeout(release, 3000).unref();
  const err = await failure(b.run(["x"], { onEvent: () => hold }));
  assert.match(String(err.cause), /too slow/);
  assert.equal(err.exit, 130);
});

test("an onEvent that hangs can't hold the end of the call", { timeout: 20_000 }, async (t) => {
  const listeners = (): number[] => [process.listenerCount("SIGINT"), process.listenerCount("SIGTERM")];
  const before = listeners();
  const stop = new AbortController();
  const hang = (): Promise<void> => new Promise(() => {});
  const start = performance.now();
  const stopped = await client(t, `await event("up"); await event("more"); await signals(1); await done(3);`).run(["x"], { signal: stop.signal, onEvent: () => (stop.abort(), hang()) });
  assert.deepEqual([stopped.exit, stopped.debt, listeners()], [3, true, before]);
  assert.ok(performance.now() - start < 4000);

  // Nobody has stopped this one, so the events that nobody saw are a failure.
  const err = await failure(client(t, `await event("up"); await result("a"); await done(3);`).run(["x"], { onEvent: hang }));
  assert.match(String(err.cause), /never ended/);
  assert.deepEqual([err.exit, err.debt, err.results.length, listeners()], [3, true, 1, before]);

  // A stop also ends the wait after the end of burst.
  const late = new AbortController();
  const call = client(t, `await event("up"); await done(0);`).run(["x"], { signal: late.signal, onEvent: () => (setTimeout(() => late.abort(), 500), hang()) });
  assert.deepEqual([(await call).exit, listeners()], [0, before]);
});

test("events come in order, one after the other", async (t) => {
  const seen: string[] = [];
  let busy = 0;
  const got = await client(t, `for (let i = 0; i < 50; i++) await event(String(i)); await done(0);`).run(["x"], {
    onEvent: async (e) => {
      assert.equal(++busy, 1);
      await new Promise((r) => setImmediate(r));
      seen.push(e.text ?? "");
      busy--;
    },
  });
  assert.equal(got.exit, 0);
  assert.deepEqual(seen, Array.from({ length: 50 }, (_, i) => String(i)));
});

test("a signal that is aborted already never starts burst", async (t) => {
  const dir = scratch((fn) => t.after(fn));
  const b = burst({ binary: fake(dir, `require("fs").writeFileSync(${JSON.stringify(join(dir, "ran"))}, ""); await done(0);`) });
  const got = await b.run(["x"], { signal: AbortSignal.abort() });
  assert.deepEqual(got, { exit: 130, debt: false });
  assert.equal(existsSync(join(dir, "ran")), false);
});

test("a stop before burst is up ends cleanly", async (t) => {
  const stop = new AbortController();
  const call = client(t, `await signals(1); await done(130);`).run(["x"], { signal: stop.signal });
  stop.abort();
  const got = await call;
  assert.deepEqual([got.exit, got.debt], [130, false]);
});

test("a stop is one signal, and an abort sends the second a second later", async (t) => {
  const stop = new AbortController();
  const stopped = await client(t, `${LOOP}`).run(["x"], { signal: stop.signal, onEvent: () => stop.abort() });
  assert.deepEqual([stopped.exit, stopped.wave, stopped.result?.outcome], [130, "w1", "canceled"]);

  const soft = new AbortController();
  const hard = new AbortController();
  const gone = await client(t, `await event("up"); await signals(1); await event("stopping"); await signals(2); await print({ event: "result", task: String(at[1] - at[0]), outcome: "canceled", cleanup: "blocked" }); await done(3);`)
    .run(["x"], { signal: soft.signal, abort: hard.signal, onEvent: (e) => (e.text === "up" ? soft : hard).abort() });
  assert.deepEqual([gone.exit, gone.debt, gone.wave], [3, true, "w2"]);
  assert.ok(Number(gone.result?.task) >= 1000, `the second signal came after ${gone.result?.task} ms`);
});

test("one listener stops every child of this process and then goes away", async (t) => {
  const before = [process.listenerCount("SIGINT"), process.listenerCount("SIGTERM")];
  let up = 0;
  const onEvent = (): void => {
    if (++up < 2) return;
    assert.deepEqual([process.listenerCount("SIGINT"), process.listenerCount("SIGTERM")], before.map((n) => n + 1));
    process.kill(process.pid, "SIGTERM");
  };
  const got = await Promise.all([client(t, LOOP).run(["a"], { onEvent }), client(t, LOOP).run(["b"], { onEvent })]);
  assert.deepEqual(got.map((g) => [g.exit, g.wave]), [[130, "w1"], [130, "w1"]]);
  assert.deepEqual([process.listenerCount("SIGINT"), process.listenerCount("SIGTERM")], before);
});

test("a host that handles signals itself gets no listener", async (t) => {
  const before = process.listenerCount("SIGINT");
  const b = burst({ binary: fake(scratch((fn) => t.after(fn)), `await event("up"); await done(0);`), handleSignals: false });
  let during = -1;
  await b.run(["x"], { onEvent: () => void (during = process.listenerCount("SIGINT")) });
  assert.equal(during, before);
});

test("burst may end without reading its jobs", async (t) => {
  const b = client(t, `await print({ event: "error", exit: 4, code: "config", message: "no config", next: "burst init" }); process.exit(4);`);
  const got = await b.wave({ jobs: Array(500).fill({ command: "x".repeat(20_000) }) });
  assert.deepEqual([got.exit, got.results, got.problem?.next], [4, [], "burst init"]);
});

test("an end that burst didn't choose is an error, and it may cost money", async (t) => {
  for (const [body, message, debt] of [
    [`process.exit(2);`, /never said why/, true], // as a crash of Go
    [`await event("up"); process.kill(process.pid, "SIGKILL");`, /ended by SIGKILL/, true],
    [`process.exit(77);`, /exit code 77/, true],
    [`await print({ event: "done", wave: "w", exit: 0 }); process.exit(3);`, /says 0/, true],
    [`await print({ event: "error", exit: 3, code: "debt", message: "m" }); await done(0);`, /says 3/, true],
    [`await print({ event: "done", wave: "w", exit: 3 }); process.exit(0);`, /says 3/, true],
    [`await print({ event: "error", exit: 3, code: "debt", message: "m" }); await print({ event: "done", wave: "w", exit: 0 }); process.kill(process.pid, "SIGKILL");`, /says 3/, true],
    [`await done(0); await print('{"event":');`, /cut/, false],
    [`await print({ event: "result", outcome: [], cleanup: 99 }); await signals(1); await done(1);`, /no record/, false],
    [`await print("panic\\n"); await signals(1); await done(1);`, /no record/, false],
  ] as const) {
    const err = await failure(client(t, body).run(["x"]));
    assert.match(err.message, message);
    assert.equal(err.debt, debt, body);
  }
});

test("records of another command and an exit without a reason are errors", async (t) => {
  const canceled = await failure(client(t, `await print({ event: "done", wave: "w", exit: 0 });`).cancel({ all: true }));
  assert.match(String(canceled.cause), /DoneRecord has no place/);
  for (const body of [`process.exit(2);`, `await print({ check: "git", level: "ok" }); process.exit(2);`, ``]) {
    assert.match((await failure(client(t, body).doctor())).message, /never said why/);
  }
  assert.equal((await client(t, `await print({ check: "git", level: "fail" }); process.exit(1);`).doctor()).exit, 1);
});

test("burst gets no secret of this process", async (t) => {
  process.env["BURST_SDK_TEST_MARKER"] = "secret";
  t.after(() => delete process.env["BURST_SDK_TEST_MARKER"]);
  let said = "";
  await client(t, `await event(JSON.stringify(process.env)); await done(0);`).run(["x"], { onEvent: (e) => void (said += e.text) });
  assert.equal(JSON.parse(said).PATH, process.env["PATH"]);
  assert.ok(!said.includes("BURST_SDK_TEST_MARKER"), said);
});

test("a name is no binary, whatever PATH has", async (t) => {
  const dir = scratch((fn) => t.after(fn));
  fake(dir, `await done(0);`);
  const old = process.env["PATH"];
  process.env["PATH"] = `${dir}:${old}`;
  t.after(() => (process.env["PATH"] = old));
  const err = await failure(burst({ binary: "burst" }).run(["x"]));
  assert.match(err.message, /want the path/);
});

test("a burst that can't start is an error without a debt", async () => {
  for (const b of [burst({ binary: "/nowhere/burst" }), burst({ binary: process.execPath, cwd: "/nowhere" })]) {
    const err = await failure(b.status());
    assert.match(err.message, /can't start/);
    assert.deepEqual([err.exit, err.debt], [undefined, false]);
  }
});

const LINE = `const line = (index, more = {}) => print({ event: "result", index, task: "t" + index, outcome: "ok", cleanup: "confirmed", ...more });`;

test("each result arrives while the other jobs still run, and the outcome has the order of the jobs", async (t) => {
  let open = (): void => {};
  const first = new Promise<void>((r) => (open = r));
  const stop = new AbortController();
  const seen: (number | undefined)[] = [];
  // This burst goes on only after a signal, so without the live result the call would never end.
  const call = client(t, `${LINE} await event("a"); await line(2, { posture: "agent_proxy" }); await event("b"); await signals(1); await line(0); await line(1); await done(130);`)
    .wave({ shards: 3, command: ["x"] }, { signal: stop.signal, onResult: (r) => (seen.push(r.index), open()) });
  await first;
  assert.deepEqual(seen, [2]);
  stop.abort();
  const got = await call;
  assert.deepEqual(seen, [2, 0, 1]);
  assert.deepEqual(got.results.map((r) => [r.index, r.task, r.posture]), [[0, "t0", undefined], [1, "t1", undefined], [2, "t2", "agent_proxy"]]);
});

test("a slow onResult holds up no event, and the call waits for the last one", async (t) => {
  const order: string[] = [];
  const got = await client(t, `${LINE} await line(1); for (let i = 0; i < 5000; i++) await event("e"); await line(0); await done(0);`).wave({ shards: 2, command: ["x"] }, {
    onEvent: () => void (order.at(-1) !== "event" && order.push("event")),
    onResult: async (r) => {
      order.push(`begin ${r.index}`);
      await new Promise((end) => setTimeout(end, 700));
      order.push(`end ${r.index}`);
    },
  });
  assert.equal(got.exit, 0);
  assert.deepEqual(order, ["begin 1", "event", "end 1", "begin 0", "end 0"]);
});

test("an onResult that throws stops the jobs, and one that hangs can't hold a stopped call", { timeout: 20_000 }, async (t) => {
  for (const onResult of [() => { throw new Error("mine"); }, () => Promise.reject(new Error("mine"))]) {
    const err = await failure(client(t, `${LINE} await line(1); await signals(1); await line(0); await done(3);`).wave({ shards: 2, command: ["x"] }, { onResult }));
    assert.match(err.message, /onResult failed/);
    assert.deepEqual([err.exit, err.debt, err.results.map((r) => r.index), (err.cause as Error).message], [3, true, [0, 1], "mine"]);
  }
  const stop = new AbortController();
  const got = await client(t, `${LINE} await line(0); await signals(1); await done(3);`).wave({ shards: 1, command: ["x"] }, { signal: stop.signal, onResult: () => (stop.abort(), new Promise(() => {})) });
  assert.deepEqual([got.exit, got.debt, got.results.length], [3, true, 1]);
});

test("an observer can't change what the call returns", async (t) => {
  const body = `${LINE} await line(1, { skipped: ["a"] }); await line(0); await done(0);`;
  const got = await client(t, body).wave({ shards: 2, command: ["x"] }, {
    onResult: (r) => {
      const fields = r as unknown as { index?: unknown; task?: unknown; skipped?: string[] };
      fields.index = "last";
      fields.skipped?.push("mine");
      delete fields.task;
    },
  });
  assert.deepEqual(got.results.map((r) => [r.index, r.task, r.skipped]), [[0, "t0", undefined], [1, "t1", ["a"]]]);
});

test("a failure elsewhere ends onResult at once", async (t) => {
  for (const [body, onEvent] of [
    [`await event("e");`, () => { throw new Error("mine"); }],
    [`await print("nonsense\\n");`, undefined],
  ] as const) {
    const seen: (number | undefined)[] = [];
    const err = await failure(client(t, `${LINE} await line(0); await line(1); await line(2); await new Promise((r) => setTimeout(r, 200)); ${body} await signals(1); await done(3);`).wave({ shards: 3, command: ["x"] }, {
      ...(onEvent && { onEvent }),
      onResult: async (r) => {
        seen.push(r.index);
        await new Promise((end) => setTimeout(end, 500));
      },
    }));
    assert.deepEqual([err.debt, err.results.length, seen], [true, 3, [0]]);
  }
});

const SESSION = `const session = (more = {}) => print({ event: "session", lease: "l1", pool: "p", account: { provider: "fake", account_id: "a" }, profile: "fast", phase: "ready", created: "t", updated: "t", expires: "t", opened_at: "t", cleanup: "pending", managed: true, debt: false, ...more });
const ended = (lease) => session({ lease, phase: "deleted", managed: false });
const problem = async (exit) => { await print({ event: "error", exit, code: "infra", message: "m" }); process.exitCode = exit; };`;

test("an up or a down that doesn't tell its whole end may cost money", async (t) => {
  const SILENT = `process.removeAllListeners("SIGTERM"); process.kill(process.pid, "SIGTERM"); await new Promise(() => {});`;
  for (const [body, names] of [
    [`process.exit(2);`, 0], [`process.exit(1);`, 0], [`process.exit(130);`, 0], [`process.exit(77);`, 0], [`process.kill(process.pid, "SIGKILL");`, 0],
    [`await ended("l1"); process.kill(process.pid, "SIGKILL");`, 1], [`await ended("l1"); await print('{"event":');`, 1], [`await ended("l1"); await print("panic\\n"); await signals(1);`, 1],
    [`await ended("l1"); await problem(2); process.exitCode = 0;`, 1], [`await ended("l1"); process.exit(2);`, 1], [`await ended("l1"); await ended("l2"); await session(); process.exit(0);`, 3],
  ] as const) {
    const err = await failure(client(t, SESSION + body).down({ all: true }));
    assert.deepEqual([err.debt, err.sessions.length], [true, names], body);
  }
  for (const body of [`process.exit(0);`, `await session(); process.exit(1);`, `await session(); process.kill(process.pid, "SIGKILL");`, `await session({ opened_at: undefined });`]) {
    const err = await failure(client(t, SESSION + body).up({ profile: "fast" }));
    assert.equal(err.debt, true, body);
  }
  // Without a session, "down --all" has nothing to say. A single one has to be named.
  for (const target of [{ name: "dev" }, { lease: "l1" }]) assert.equal((await failure(client(t, SESSION).down(target))).debt, true);
  const b = client(t, SESSION + SILENT);
  for (const call of [b.up({ profile: "fast" }), b.down({ name: "dev" }), b.down({ all: true })]) {
    const got = await call;
    assert.deepEqual([got.exit, got.debt], [130, true]);
  }
  const listed = await client(t, SESSION + SILENT).ls();
  assert.deepEqual([listed.exit, listed.debt], [130, false]);
});

test("a signal after the error record leaves it open what became of the sandbox", async (t) => {
  const error = (exit: number): string => `await print({ event: "error", exit: ${exit}, code: "infra", message: "m" });`;
  for (const [signal, exits] of [["SIGTERM", [1, 2, 4]], ["SIGKILL", [2]]] as const) {
    const die = `process.removeAllListeners("SIGTERM"); process.kill(process.pid, "${signal}"); await new Promise((r) => setTimeout(r, 10_000));`;
    for (const exit of exits) {
      const b = client(t, SESSION + error(exit) + die);
      for (const call of [b.up({ profile: "fast" }), b.down({ name: "dev" }), b.down({ all: true }), b.run(["x"]), b.wave({ shards: 1, command: ["x"] }), b.collect("l1"), b.reap()]) {
        const got = await call;
        assert.deepEqual([got.exit, got.debt, got.problem?.code, got.problem?.message], [exit, true, "infra", "m"]);
      }
    }
    const listed = await client(t, SESSION + error(1) + die).ls();
    assert.deepEqual([listed.exit, listed.debt], [1, false]);
    const settled = await client(t, `${error(2)} await print({ event: "done", wave: "w", exit: 2 }); ${die}`).run(["x"]);
    assert.deepEqual([settled.exit, settled.debt], [2, false]);
  }
});

test("a whole end of up and down is an answer", async (t) => {
  const open = await client(t, `${SESSION} await session();`).up({ profile: "fast" });
  assert.deepEqual([open.exit, open.debt, open.session?.lease], [0, false, "l1"]);
  for (const [exit, debt] of [[1, false], [2, false], [3, true], [4, false], [130, false]] as const) {
    const got = await client(t, `${SESSION} await ended("l1"); await problem(${exit});`).up({ profile: "fast" });
    assert.deepEqual([got.exit, got.debt, got.problem?.exit, got.session?.phase], [exit, debt, exit, "deleted"]);
  }
  const all = await client(t, `${SESSION} await ended("l1"); await session({ lease: "l2", phase: "deleting", managed: false, debt: true }); await problem(3);`).down({ all: true });
  assert.deepEqual([all.exit, all.debt, all.sessions.map((s) => s.phase)], [3, true, ["deleted", "deleting"]]);
  assert.deepEqual(await client(t, SESSION).down({ all: true }), { exit: 0, debt: false, sessions: [] });
  const stop = new AbortController();
  setTimeout(() => stop.abort(), 300);
  const late = await client(t, `${SESSION} await signals(1); await session();`).up({ profile: "fast", signal: stop.signal }); // it was open already
  assert.deepEqual([late.exit, late.session?.managed], [0, true]);
});
