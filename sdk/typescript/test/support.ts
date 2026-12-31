import { execFileSync } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

export const ROOT = fileURLToPath(new URL("../../..", import.meta.url));

export function scratch(clean: (fn: () => void) => void): string {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), "burst-sdk-")));
  clean(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

export function executable(path: string, text: string): string {
  writeFileSync(path, text);
  chmodSync(path, 0o755);
  return path;
}

/** The start of every fake burst. It counts its signals and can wait for one. */
const FAKE = `#!${process.execPath}
const at = [];
let wake = () => {};
process.on("SIGTERM", () => { at.push(performance.now()); wake(); });
const signals = async (n) => { const hold = setInterval(() => {}, 1000); while (at.length < n) await new Promise((r) => { wake = r; }); clearInterval(hold); };
const print = (v) => new Promise((r) => process.stdout.write(typeof v === "string" ? v : JSON.stringify(v) + "\\n", r));
const event = (text, event = "log") => print({ time: "2026-12-31T00:00:00Z", event, text });
const result = (task) => print({ event: "result", task, outcome: "canceled", cleanup: "confirmed" });
const done = async (exit) => { await print({ event: "done", wave: "w" + at.length, exit }); process.exitCode = exit; };
(async () => {
`;

/** Makes a burst out of a few lines of JavaScript. */
export function fake(dir: string, body: string, name = "burst"): string {
  return executable(join(dir, name), `${FAKE}${body}\n})();\n`);
}

/** One machine with a home, a repo, and a config that knows only the cloud in memory. */
export class Machine {
  readonly dir: string;
  readonly repo: string;
  readonly config: string;
  /** The burst that people get. */
  readonly real: string;
  /** The same command with a cloud in memory, made by "go test -c". */
  readonly simulated: string;
  /** The same, but no sandbox can be deleted. */
  readonly stuck: string;

  constructor(dir: string, binaries: Binaries) {
    this.dir = dir;
    this.repo = join(dir, "repo");
    this.config = join(dir, "config", "burst", "config.json");
    for (const name of ["repo", "home", "tmp"]) mkdirSync(join(dir, name));
    const env = `export HOME='${dir}/home' XDG_CONFIG_HOME='${dir}/config' XDG_STATE_HOME='${dir}/state' XDG_CACHE_HOME='${dir}/cache' TMPDIR='${dir}/tmp'\n`;
    const wrap = (name: string, binary: string, more = ""): string => executable(join(dir, name), `#!/bin/sh\n${env}${more}exec '${binary}' "$@"\n`);
    this.real = wrap("real", binaries.real);
    this.simulated = wrap("simulated", binaries.simulated, "export BURST_SDK_TEST_HELPER=1\n");
    this.stuck = wrap("stuck", binaries.simulated, "export BURST_SDK_TEST_HELPER=1 BURST_SDK_TEST_FAIL=delete\n");
    writeFileSync(join(this.repo, "a.txt"), "one\n");
    this.git("init", "-q");
    this.git("add", "-A");
    this.git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "x");
  }

  git(...args: string[]): string {
    return execFileSync("git", args, { cwd: this.repo, encoding: "utf8", env: { PATH: process.env["PATH"], HOME: "/dev/null", GIT_CONFIG_NOSYSTEM: "1" } });
  }

  init(): void {
    execFileSync(this.real, ["init"], { stdio: "ignore" });
    const config = JSON.parse(readFileSync(this.config, "utf8"));
    config.accounts = { main: { provider: "fake", account_id: "acct-fake", key_file: "secrets/fake.key", max_live: 10 } };
    config.profiles = { fast: { account: "main" } };
    config.order = ["fast"];
    writeFileSync(this.config, JSON.stringify(config));
    writeFileSync(join(this.dir, "config", "burst", "secrets", "fake.key"), "key-of-the-fake-cloud\n", { mode: 0o600 });
  }
}

export interface Binaries {
  readonly real: string;
  readonly simulated: string;
}

/** Builds both binaries once for each test file. CI can hand them over instead. */
export function build(dir: string): Binaries {
  const go = (...args: string[]): void => void execFileSync("go", args, { cwd: ROOT, stdio: ["ignore", "inherit", "inherit"] });
  let real = process.env["BURST_BIN"];
  let simulated = process.env["BURST_FAKE_BIN"];
  if (real === undefined) go("build", "-o", (real = join(dir, "burst")), "./cmd/burst");
  if (simulated === undefined) go("test", "-c", "-o", (simulated = join(dir, "burst-fake")), "./internal/app");
  return { real, simulated };
}
