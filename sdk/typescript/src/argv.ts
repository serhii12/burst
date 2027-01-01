import { BurstError } from "./errors.js";
import type { JobInput } from "./records.gen.js";

/** The flags that run and wave share. */
export interface JobOptions {
  /** Top directory of the Git working tree. Default: the working directory. */
  readonly repo?: string;
  /** Profiles to use, in order. */
  readonly profiles?: readonly string[];
  /** Hard life of each sandbox, such as "45m". */
  readonly ttl?: string;
  /** Time limit of each job, such as "30m". */
  readonly timeout?: string;
  readonly size?: "s" | "m" | "l";
  /** "always" makes an empty patch a failure. */
  readonly patch?: "auto" | "always" | "never";
  readonly allowBinary?: boolean;
  /** Try again when a sandbox is lost while the job runs. */
  readonly retryAfterStart?: boolean;
  /** Bring no patch home after a cancel. */
  readonly noCollectOnCancel?: boolean;
  /** A bash line before the job. */
  readonly setup?: string;
  /** File with KEY=VALUE lines for the job. */
  readonly envFile?: string;
  /** Untracked paths to send too. */
  readonly include?: readonly string[];
  readonly includeIgnored?: boolean;
  /** Fail when a submodule is left out. */
  readonly strict?: boolean;
  /** Files or directories to bring home. */
  readonly reports?: readonly string[];
  /** Tries for each job before it starts. */
  readonly attempts?: number;
  /** Log limit of each job in bytes. */
  readonly maxLog?: number;
  /** Limit of all reports of a job in bytes, up to 256 MiB. */
  readonly maxReport?: number;
}

export interface RunOptions extends JobOptions {
  /** Name of the job in the output. */
  readonly name?: string;
}

export interface WaveOptions extends JobOptions {
  /** Sandboxes at once. */
  readonly parallel?: number;
}

/** Many different jobs, or one command many times with {i} and {n} in it. */
export type WaveInput =
  | { readonly jobs: readonly JobInput[] }
  | { readonly shards: number; readonly command: readonly string[] };

export interface CollectOptions {
  /** Wait for a process that still holds the lease. */
  readonly wait?: boolean;
  /** Copy the results into this directory. */
  readonly out?: string;
}

/** Without a lease or a wave: every lease of this machine. */
export interface StatusOptions {
  readonly lease?: string;
  readonly wave?: string;
}

export type CancelTarget = { readonly lease: string } | { readonly wave: string } | { readonly all: true };

/** burst up makes a sandbox that stays and costs money until its ttl, or until down. */
export interface UpOptions {
  /** Exactly one profile. */
  readonly profile: string;
  /** Short name for ls and down, such as "dev". One open session has it at a time. */
  readonly name?: string;
  /** Life of the session, "5m" to "24h", or to "12h" for an agent. Default: "4h". */
  readonly ttl?: string;
  readonly size?: "s" | "m" | "l";
  /** Send the working tree too. Without it the sandbox is empty. */
  readonly upload?: boolean;
  /** Top directory of the Git working tree, only with upload. Default: the working directory. */
  readonly repo?: string;
  /** Untracked paths to send too, only with upload. */
  readonly include?: readonly string[];
  /** Name of a hook in the config. It runs once, before the session opens. */
  readonly hook?: string;
}

export interface LsOptions {
  /** Show the ended sessions too. */
  readonly all?: boolean;
}

export type DownTarget = { readonly name: string } | { readonly lease: string } | { readonly all: true };

export interface ApplyOptions {
  /** Change nothing, only say what would happen. */
  readonly check?: boolean;
  /** Accept the warnings. */
  readonly force?: boolean;
  /** Merge when the tree has moved on. */
  readonly threeWay?: boolean;
  /** Default: the tree that the job started from. */
  readonly repo?: string;
  /** Protected paths to accept, each one exactly. */
  readonly allowPaths?: readonly string[];
}

export interface ReapOptions {
  readonly dryRun?: boolean;
  /** Settle no local lease, for a host that runs no jobs. */
  readonly stateless?: boolean;
}

export interface DoctorOptions {
  /** Check a host that only deletes. */
  readonly reaper?: boolean;
}

/** One call of the binary. */
export interface Invocation {
  readonly args: readonly string[];
  readonly stdin?: string;
}

const MAX_JOBS = 10_000;
const MAX_JOB_LINE = 32 * 1024;

// A caller without types can pass anything. Each value is a part of its flag, so one that
// starts with a dash stays a value. No error repeats one, because it may be a secret.
function on(name: string, value: unknown): string[] {
  if (value === undefined || value === false) return [];
  if (value !== true) throw new BurstError(`${name} must be true or false`);
  return [`--${name}`];
}

function count(name: string, value: unknown): string[] {
  return value === undefined ? [] : [`--${name}=${whole(name, value)}`];
}

function text(name: string, value: unknown): string[] {
  if (value === undefined) return [];
  if (typeof value !== "string") throw new BurstError(`${name} must be a string`);
  return [`--${name}=${value}`];
}

function each(name: string, value: unknown): string[] {
  return value === undefined ? [] : strings(name, value).map((one) => `--${name}=${one}`);
}

function joined(name: string, value: unknown): string[] {
  return value === undefined ? [] : [`--${name}=${strings(name, value).join(",")}`];
}

function strings(name: string, value: unknown): string[] {
  if (!Array.isArray(value) || !value.every((one) => typeof one === "string")) throw new BurstError(`${name} must be a list of strings`);
  return value;
}

function whole(name: string, value: unknown): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) throw new BurstError(`${name} must be a whole number`);
  return value;
}

// An ID often comes from somewhere else. One with a dash in front would be a flag.
function leaseID(id: unknown): string {
  return word("a lease ID", id);
}

function word(what: string, value: unknown): string {
  if (typeof value !== "string" || value === "" || value.startsWith("-")) throw new BurstError(`${what} must be a string that is not empty and starts with no dash`);
  return value;
}

function guest(command: readonly string[]): string[] {
  if (!Array.isArray(command) || command.length === 0) throw new BurstError("the command is empty, want a list such as [\"pnpm\", \"test\"]");
  return ["--", ...strings("the command", command)];
}

function jobFlags(o: JobOptions): string[] {
  return [
    ...text("repo", o.repo),
    ...joined("profile", o.profiles),
    ...text("ttl", o.ttl),
    ...text("timeout", o.timeout),
    ...text("size", o.size),
    ...text("patch", o.patch),
    ...on("allow-binary", o.allowBinary),
    ...on("retry-after-start", o.retryAfterStart),
    ...on("no-collect-on-cancel", o.noCollectOnCancel),
    ...text("setup", o.setup),
    ...text("env-file", o.envFile),
    ...each("include", o.include),
    ...on("include-ignored", o.includeIgnored),
    ...on("strict", o.strict),
    ...each("report", o.reports),
    ...count("attempts", o.attempts),
    ...count("max-log", o.maxLog),
    ...count("max-report", o.maxReport),
  ];
}

export function run(command: readonly string[], o: RunOptions): Invocation {
  return { args: ["run", "--json", ...jobFlags(o), ...text("name", o.name), ...guest(command)] };
}

export function wave(input: WaveInput, o: WaveOptions): Invocation {
  const args = ["wave", "--json", ...jobFlags(o), ...count("parallel", o.parallel)];
  if ("jobs" in input) return { args: [...args, "--jobs=-"], stdin: jobLines(input.jobs) };
  if (whole("shards", input.shards) < 1 || input.shards > MAX_JOBS) throw new BurstError(`shards must be 1 to ${MAX_JOBS}`);
  return { args: [...args, `--shards=${input.shards}`, ...guest(input.command)] };
}

// burst reads the lines before it makes any sandbox. A limit that is broken here has a name
// and a line, instead of a scanner that stops.
function jobLines(jobs: readonly JobInput[]): string {
  if (jobs.length === 0 || jobs.length > MAX_JOBS) throw new BurstError(`a wave has 1 to ${MAX_JOBS} jobs, got ${jobs.length}`);
  return jobs
    .map((job, i) => {
      const line = JSON.stringify(job) + "\n";
      const size = Buffer.byteLength(line);
      if (size > MAX_JOB_LINE) throw new BurstError(`job ${i + 1} has ${size} bytes as JSON, the limit is ${MAX_JOB_LINE}`);
      return line;
    })
    .join("");
}

export function collect(lease: string, o: CollectOptions): Invocation {
  return { args: ["collect", "--json", ...on("wait", o.wait), ...text("out", o.out), leaseID(lease)] };
}

export function status(o: StatusOptions): Invocation {
  if (o.lease !== undefined && o.wave !== undefined) throw new BurstError("status takes a lease or a wave, not both");
  return { args: ["status", "--json", ...text("wave", o.wave), ...(o.lease === undefined ? [] : [leaseID(o.lease)])] };
}

export function cancel(target: CancelTarget): Invocation {
  if ("lease" in target) return { args: ["cancel", "--json", leaseID(target.lease)] };
  if ("wave" in target) return { args: ["cancel", "--json", ...text("wave", target.wave)] };
  if (target.all !== true) throw new BurstError("cancel takes a lease, a wave, or { all: true }");
  return { args: ["cancel", "--json", "--all"] };
}

export function apply(lease: string, o: ApplyOptions): Invocation {
  return {
    args: ["apply", "--json", ...on("check", o.check), ...on("force", o.force), ...on("3way", o.threeWay), ...text("repo", o.repo), ...each("allow-path", o.allowPaths), leaseID(lease)],
  };
}

export function up(o: UpOptions): Invocation {
  if (typeof o !== "object" || o === null || o.profile === undefined) throw new BurstError("up needs one profile");
  return {
    args: [
      "up", "--json", ...text("profile", o.profile), ...text("name", o.name), ...text("ttl", o.ttl), ...text("size", o.size),
      ...on("upload", o.upload), ...text("repo", o.repo), ...each("include", o.include), ...text("hook", o.hook),
    ],
  };
}

export function ls(o: LsOptions): Invocation {
  return { args: ["ls", "--json", ...on("all", o.all)] };
}

const DOWN = "down takes one of a name, a lease, or { all: true }";

export function down(target: DownTarget): Invocation {
  if (typeof target !== "object" || target === null || Array.isArray(target)) throw new BurstError(DOWN);
  const given = Object.entries<unknown>({ ...target }).filter(([, value]) => value !== undefined);
  const [[key, value] = [], ...more] = given;
  if (more.length === 0) {
    if (key === "lease") return { args: ["down", "--json", leaseID(value)] };
    if (key === "name") return { args: ["down", "--json", word("a name", value)] };
    if (key === "all" && value === true) return { args: ["down", "--json", "--all"] };
  }
  throw new BurstError(DOWN);
}

export function reap(o: ReapOptions): Invocation {
  return { args: ["reap", "--json", ...on("dry-run", o.dryRun), ...on("stateless", o.stateless)] };
}

export function doctor(o: DoctorOptions): Invocation {
  return { args: ["doctor", "--json", ...on("reaper", o.reaper)] };
}
