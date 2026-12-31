import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import type { TestContext } from "node:test";
import { BurstError, burst } from "../src/index.ts";
import type { Burst, EventRecord } from "../src/index.ts";
import { MAX_STDERR } from "../src/child.ts";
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
    [`await done(0); await print('{"event":');`, /cut/, false],
    [`await print("panic\\n"); await signals(1); await done(1);`, /no record/, false],
  ] as const) {
    const err = await failure(client(t, body).run(["x"]));
    assert.match(err.message, message);
    assert.equal(err.debt, debt, body);
  }
});

test("a burst that can't start is an error without a debt", async () => {
  for (const b of [burst({ binary: "/nowhere/burst" }), burst({ binary: process.execPath, cwd: "/nowhere" })]) {
    const err = await failure(b.status());
    assert.match(err.message, /can't start/);
    assert.deepEqual([err.exit, err.debt], [undefined, false]);
  }
});
