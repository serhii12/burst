import assert from "node:assert/strict";
import { execFile, execFileSync, spawn, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { copyFileSync, mkdirSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { ROOT, executable, fake, scratch } from "./support.ts";

const TSC = fileURLToPath(new URL("../node_modules/typescript/bin/tsc", import.meta.url));
const PACK = fileURLToPath(new URL("../scripts/pack.mjs", import.meta.url));
const HERE = `${process.platform}-${process.arch}`;
const dir = scratch(after);
const binaries = join(dir, "binaries");
const tarballs = join(dir, "tarballs");
const app = join(dir, "an app with spaces");
const installed = join(app, "node_modules", "@serhii12", `burst-${HERE}`, "bin", "burst");
const shim = join(app, "node_modules", ".bin", "burst");
// Neither Go nor another burst is here.
const env = { PATH: `${dirname(process.execPath)}:/usr/bin:/bin`, HOME: join(dir, "home"), npm_config_cache: join(dir, "cache") };

const pack = (from: string, out: string): { status: number | null; stderr: string } =>
  spawnSync(process.execPath, [PACK, "--version", "1.2.3", "--binaries", from, "--out", out], { encoding: "utf8", env: { ...process.env, npm_config_cache: env.npm_config_cache } });

before(async () => {
  mkdirSync(binaries);
  await Promise.all(
    ["darwin", "linux"].flatMap((os) =>
      ["arm64", "amd64"].map((arch) =>
        promisify(execFile)("go", ["build", "-trimpath", "-ldflags", "-s -w", "-o", join(binaries, `burst-${os}-${arch}`), "./cmd/burst"], {
          cwd: ROOT,
          env: { ...process.env, CGO_ENABLED: "0", GOOS: os, GOARCH: arch },
        }),
      ),
    ),
  );
  const made = pack(binaries, tarballs);
  assert.equal(made.status, 0, made.stderr);
  mkdirSync(app);
  writeFileSync(join(app, "package.json"), '{"private":true,"type":"module"}');
  const mine = readdirSync(tarballs).filter((f) => f.includes(HERE) || /burst-1\.2\.3\.tgz$/.test(f));
  assert.equal(mine.length, 2);
  execFileSync("npm", ["install", "--offline", "--ignore-scripts", "--no-audit", "--no-fund", ...mine.map((f) => join(tarballs, f))], { cwd: app, env, stdio: "ignore" });
});

test("five packages, and the one of this platform has the binary byte for byte", () => {
  assert.deepEqual(readdirSync(tarballs).sort(), ["", "-darwin-arm64", "-darwin-x64", "-linux-arm64", "-linux-x64"].map((p) => `serhii12-burst${p}-1.2.3.tgz`).sort());
  const sum = (file: string): string => createHash("sha256").update(readFileSync(file)).digest("hex");
  assert.equal(sum(installed), sum(join(binaries, `burst-${process.platform}-${process.arch === "x64" ? "amd64" : "arm64"}`)));
  assert.equal(statSync(installed).mode & 0o777, 0o755);
  const manifest = JSON.parse(readFileSync(join(app, "node_modules", "@serhii12", "burst", "package.json"), "utf8"));
  assert.deepEqual([manifest.dependencies, manifest.scripts, manifest.devDependencies, Object.values(manifest.optionalDependencies)], [undefined, undefined, undefined, Array(4).fill("1.2.3")]);
});

for (const [way, more] of [["in place of Node", []], ["next to Node", ["--import", "data:text/javascript,process.execve=undefined"]]] as const) {
  test(`the command runs ${way}`, async (t) => {
    const run = (...args: string[]): string => execFileSync(process.execPath, [...more, shim, ...args], { cwd: app, env, encoding: "utf8" });
    assert.equal(run("version"), execFileSync(installed, ["version"], { encoding: "utf8" }));
    assert.match(run("help"), /burst runs jobs/);

    copyFileSync(installed, join(dir, "kept"));
    t.after(() => copyFileSync(join(dir, "kept"), installed));
    rmSync(installed);
    fake(dirname(installed), `await print({ args: process.argv.slice(2) }); await signals(1); await done(3);`);
    const child = spawn(process.execPath, [...more, shim, "run", "--", "a b", "--json"], { cwd: app, env, stdio: ["ignore", "pipe", "pipe"] });
    let out = "";
    let errors = "";
    child.stderr.on("data", (c) => (errors += c));
    child.stdout.on("data", (c) => {
      if (out === "") child.kill("SIGTERM");
      out += c;
    });
    const code = await new Promise((r) => child.once("close", r));
    assert.deepEqual([code, out, errors], [3, '{"args":["run","--","a b","--json"]}\n{"event":"done","wave":"w1","exit":3}\n', ""]);
  });
}

test("the package works as a library", () => {
  writeFileSync(join(app, "use.js"), 'import { burst } from "@serhii12/burst"; const got = await burst().status(); console.log(JSON.stringify([got.exit, got.problem.next]));');
  assert.equal(execFileSync(process.execPath, ["use.js"], { cwd: app, env, encoding: "utf8" }), '[4,"burst init"]\n');
});

test("the types need nothing but the package", () => {
  const dist = join(app, "node_modules", "@serhii12", "burst", "dist");
  const files = readdirSync(dist);
  assert.ok(files.includes("index.d.ts") && !files.some((f) => f.endsWith(".ts") && !f.endsWith(".d.ts")));
  for (const file of files) {
    const text = readFileSync(join(dist, file), "utf8");
    for (const [, name = ""] of text.matchAll(/(?:from|import)\s*\(?\s*["'](\.[^"']*)["']/g)) assert.ok(name.endsWith(".js") && files.includes(name.slice(2)), `${file} imports ${name}`);
    if (file.endsWith(".d.ts")) assert.doesNotMatch(text, /\b(Buffer|NodeJS)\b|<reference/, file);
  }
  const project = join(app, "typed");
  mkdirSync(project);
  writeFileSync(
    join(project, "use.ts"),
    `import { BurstError, burst } from "@serhii12/burst";
import type { CallOptions, EventRecord, Outcome, RunOutcome } from "@serhii12/burst";
const watch: CallOptions = { signal: new AbortController().signal, onEvent: (e: EventRecord) => e.text };
export async function use(): Promise<Outcome | undefined> {
  const got: RunOutcome = await burst({ binary: "/opt/burst" }).run(["true"], { attempts: 1, ...watch });
  // @ts-expect-error: a wrong type must not turn into any
  const wrong: number = got.wave;
  return got.debt ? undefined : got.result?.outcome ?? (wrong ? "lost" : undefined);
}
export const failed = (e: unknown): boolean => e instanceof BurstError && e.debt;
`,
  );
  const compilerOptions = { target: "ES2023", module: "NodeNext", moduleResolution: "NodeNext", strict: true, skipLibCheck: false, noEmit: true, types: [] };
  writeFileSync(join(project, "tsconfig.json"), JSON.stringify({ compilerOptions, files: ["use.ts"] }));
  const got = spawnSync(process.execPath, [TSC, "-p", project], { cwd: project, env, encoding: "utf8" });
  assert.equal(got.status, 0, got.stdout);
});

test("a missing platform package says how to get it", () => {
  const without = join(dir, "without");
  mkdirSync(without);
  writeFileSync(join(without, "package.json"), '{"private":true}');
  execFileSync("npm", ["install", "--offline", "--ignore-scripts", "--omit=optional", "--no-audit", "--no-fund", join(tarballs, "serhii12-burst-1.2.3.tgz")], { cwd: without, env, stdio: "ignore" });
  // The package is there for require.resolve(), and still not a part of this installation.
  for (const more of [{}, { NODE_PATH: join(app, "node_modules") }]) {
    const got = spawnSync(join(without, "node_modules", ".bin", "burst"), ["version"], { env: { ...env, ...more }, encoding: "utf8" });
    assert.equal(got.status, 4, got.stdout);
    assert.match(got.stderr, new RegExp(`npm install @serhii12/burst-${HERE}@1\\.2\\.3`));
  }
});

test("a release with a missing or a wrong binary fails", () => {
  const bad = join(dir, "bad");
  mkdirSync(bad);
  for (const f of readdirSync(binaries)) if (f !== "burst-linux-arm64") copyFileSync(join(binaries, f), join(bad, f));
  assert.match(pack(bad, join(dir, "nothing")).stderr, /burst-linux-arm64/);
  copyFileSync(join(binaries, "burst-linux-amd64"), join(bad, "burst-linux-arm64"));
  assert.match(pack(bad, join(dir, "nothing")).stderr, /no binary for linux-arm64/);
  executable(join(bad, "burst-linux-arm64"), "#!/bin/sh\n");
  assert.notEqual(pack(bad, join(dir, "nothing")).status, 0);
});
