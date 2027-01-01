import assert from "node:assert/strict";
import { readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { after, describe, test } from "node:test";
import { burst } from "../src/index.ts";
import { Machine, build, scratch } from "./support.ts";

const binaries = build(scratch(after));

describe("the burst that people get", { concurrency: true }, () => {
  const machine = (t: { after(fn: () => void): void }): Machine => new Machine(scratch((fn) => t.after(fn)), binaries);

  test("without a config", async (t) => {
    const m = machine(t);
    const b = burst({ binary: m.real, cwd: m.repo });
    const refused = await b.run(["true"]);
    assert.deepEqual([refused.exit, refused.debt, refused.problem?.code, refused.problem?.next, refused.result], [4, false, "config", "burst init", undefined]);
    const doctor = await b.doctor();
    assert.equal(doctor.exit, 4);
    assert.equal(doctor.checks.find((c) => c.check === "config")?.level, "fail");
  });

  test("with a config", async (t) => {
    const m = machine(t);
    m.init();
    const b = burst({ binary: m.real, cwd: m.repo });
    assert.deepEqual(await b.status(), { exit: 0, debt: false, leases: [] });
    const lost = "l" + "0".repeat(20);
    for (const call of [b.status({ lease: lost }), b.cancel({ lease: lost }), b.collect(lost), b.apply(lost)]) {
      const got = await call;
      assert.deepEqual([got.exit, got.problem?.code], [4, "not_found"]);
    }
    const doctor = await b.doctor(); // this binary knows no cloud with the name "fake"
    assert.deepEqual([doctor.exit, doctor.checks.find((c) => c.check === "profiles")?.level], [1, "fail"]);
    assert.equal(doctor.checks.find((c) => c.check === "reaper")?.next, "burst print cron");
    const wrong = await burst({ binary: m.real, config: "/nowhere/config.json" }).status();
    assert.match(wrong.problem?.message ?? "", /\/nowhere/);
  });

  test("a dry sweep without an account", async (t) => {
    const m = machine(t);
    m.init();
    const config = JSON.parse(readFileSync(m.config, "utf8"));
    const bare = join(m.dir, "config", "burst", "bare.json");
    writeFileSync(bare, JSON.stringify({ ...config, accounts: {}, profiles: {}, order: [] }), { mode: 0o600 });
    const got = await burst({ binary: m.real, config: bare }).reap({ dryRun: true });
    assert.deepEqual([got.exit, got.report?.accounts], [0, []]);
  });
});

describe("burst with a cloud in memory", { concurrency: true }, () => {
  const machine = (t: { after(fn: () => void): void }): Machine => {
    const dir = scratch((remove) =>
      t.after(() => {
        const left = readdirSync(join(dir, "tmp"));
        remove();
        assert.deepEqual(left, [], "left in the temporary directory");
      }),
    );
    const m = new Machine(dir, binaries);
    m.init();
    return m;
  };

  test("a job, its patch, and its lease", async (t) => {
    const m = machine(t);
    const b = burst({ binary: m.simulated, cwd: m.repo });
    let log = "";
    const got = await b.run(["bash", "-c", "echo größe; echo two >> a.txt"], { name: "edit", onEvent: (e) => void (e.event === "log" && (log += e.text)) });
    assert.deepEqual([got.exit, got.debt, got.result?.outcome, got.result?.cleanup, got.result?.verdict, log], [0, false, "ok", "confirmed", "clean", "größe\n"]);
    const lease = got.result?.lease ?? "";
    assert.equal(got.result?.next, `burst apply ${lease} --check`);
    const { leases } = await b.status();
    assert.deepEqual(leases.map((l) => [l.lease, l.task, l.phase, l.debt, l.patch]), [[lease, "edit", "deleted", false, got.result?.patch]]);
    assert.deepEqual((await b.status({ wave: got.wave ?? "" })).leases, leases);
    const dry = await b.apply(lease, { check: true });
    assert.deepEqual([dry.exit, dry.verdict?.files.map((f) => f.path)], [0, ["a.txt"]]);
    assert.equal(readFileSync(join(m.repo, "a.txt"), "utf8"), "one\n");
    assert.equal((await b.apply(lease)).exit, 0);
    assert.equal(readFileSync(join(m.repo, "a.txt"), "utf8"), "one\ntwo\n");
    const again = await b.apply(lease);
    assert.deepEqual([again.exit, again.problem?.code], [1, "failed"]);
    const out = join(m.dir, "out");
    const home = await b.collect(lease, { out });
    assert.deepEqual([home.exit, home.result?.lease, readFileSync(join(out, "out.log"), "utf8")], [0, lease, "größe\n"]);
    const twice = await b.collect(lease, { out });
    assert.deepEqual([twice.exit, twice.problem?.code, twice.result?.outcome], [2, "infra", "ok"]);
    const sweep = await b.reap();
    assert.deepEqual([sweep.exit, sweep.report?.accounts.map((a) => [a.account, a.list_ok])], [0, [["fake/acct-fake", true]]]);
    assert.equal((await b.doctor()).exit, 0);
  });

  test("a job that fails is an answer and no error", async (t) => {
    const m = machine(t);
    const got = await burst({ binary: m.simulated, cwd: m.repo }).run(["bash", "-c", "exit 9"], { patch: "never" });
    assert.deepEqual([got.exit, got.result?.outcome, got.result?.exit, got.problem], [1, "job_failed", 9, undefined]);
  });

  test("a wave of jobs and one of shards", async (t) => {
    const m = machine(t);
    const b = burst({ binary: m.simulated, cwd: m.repo });
    const jobs = await b.wave({ jobs: [{ name: "good", argv: ["true"], no_patch: true }, { name: "bad", command: "exit 3" }] }, { parallel: 2 });
    assert.deepEqual([jobs.exit, jobs.results.map((r) => [r.task, r.outcome, r.exit])], [1, [["good", "ok", 0], ["bad", "job_failed", 3]]]);
    const live: (string | undefined)[] = [];
    const mixed = await b.wave({ jobs: [{ name: "slow", command: "sleep 4" }, { name: "quick", argv: ["true"] }] }, { patch: "never", parallel: 2, onResult: (r) => void live.push(`${r.task} ${r.cleanup}`) });
    assert.deepEqual([live, mixed.results.map((r) => [r.index, r.task])], [["quick confirmed", "slow confirmed"], [[0, "slow"], [1, "quick"]]]);
    const said = new Set<string | undefined>();
    const shards = await b.wave({ shards: 3, command: ["echo", "{i}/{n}"] }, { patch: "never", onEvent: (e) => void (e.event === "log" && said.add(e.text)) });
    assert.deepEqual([shards.exit, shards.results.length, [...said].sort()], [0, 3, ["1/3\n", "2/3\n", "3/3\n"]]);
  });

  test("a stop brings the work home and deletes the sandbox", async (t) => {
    const m = machine(t);
    const stop = new AbortController();
    const got = await burst({ binary: m.simulated, cwd: m.repo }).run(["bash", "-c", "echo work > w.txt; echo up; sleep 60"], {
      signal: stop.signal,
      onEvent: (e) => void (e.event === "log" && stop.abort()),
    });
    assert.deepEqual([got.exit, got.debt, got.result?.outcome, got.result?.cleanup], [130, false, "canceled", "confirmed"]);
    assert.ok(got.result?.patch);
  });

  test("a sandbox that can't be deleted is a debt until a sweep", async (t) => {
    const m = machine(t);
    const got = await burst({ binary: m.stuck, cwd: m.repo }).run(["true"], { patch: "never" });
    assert.deepEqual([got.exit, got.debt, got.result?.outcome, got.result?.cleanup], [3, true, "ok", "blocked"]);
    const b = burst({ binary: m.simulated, cwd: m.repo });
    const open = await b.status();
    assert.deepEqual([open.exit, open.debt, open.leases[0]?.debt], [0, true, true]);
    rmSync(m.repo, { recursive: true }); // a sweep needs no working tree
    const { exit, debt } = await burst({ binary: m.simulated, cwd: m.dir }).collect(got.result?.lease ?? "");
    assert.deepEqual([exit, debt], [0, false]);
    assert.equal((await burst({ binary: m.simulated, cwd: m.dir }).status()).debt, false);
  });

  test("a session from up to down", async (t) => {
    const m = machine(t);
    const b = burst({ binary: m.simulated, cwd: m.repo });
    const got = await b.up({ profile: "fast", name: "dev", ttl: "1h" });
    assert.deepEqual([got.exit, got.debt, got.problem, got.session?.name, got.session?.managed], [0, false, undefined, "dev", true]);
    const lease = got.session?.lease ?? "";
    assert.deepEqual((await b.ls()).sessions.map((s) => [s.lease, s.debt]), [[lease, false]]);
    assert.deepEqual((await b.status()).leases.map((l) => [l.kind, l.debt]), [["session", false]]);
    for (const call of [b.collect(lease), b.apply(lease), b.cancel({ lease })]) {
      const refused = await call;
      assert.deepEqual([refused.exit, refused.problem?.next], [4, `burst down ${lease}`]);
    }
    const twice = await b.up({ profile: "fast", name: "dev" });
    assert.deepEqual([twice.exit, twice.debt, twice.problem?.next, twice.session], [4, false, "burst ls", undefined]);
    const ended = await b.down({ name: "dev" });
    assert.deepEqual([ended.exit, ended.debt, ended.sessions.map((s) => [s.lease, s.phase])], [0, false, [[lease, "deleted"]]]);
    assert.deepEqual([(await b.down({ lease })).exit, (await b.down({ name: "dev" })).problem?.code, (await b.down({ all: true })).sessions], [0, "not_found", []]);
    assert.equal((await b.ls({ all: true })).sessions.length, 1);
    const refused = await b.up({ profile: "fast", ttl: "1m" });
    assert.deepEqual([refused.exit, refused.debt, refused.problem?.code], [4, false, "usage"]);
  });
});
