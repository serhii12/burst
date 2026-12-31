import { BurstError } from "./errors.ts";
import type { JobInput } from "./records.gen.ts";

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

type Value = string | number | boolean | readonly string[] | undefined;

// Each value is a part of its flag, so one that starts with a dash stays a value.
function flags(values: Readonly<Record<string, Value>>): string[] {
  const out: string[] = [];
  for (const [name, value] of Object.entries(values)) {
    if (value === undefined || value === false) continue;
    if (value === true) out.push(`--${name}`);
    else if (typeof value === "number") out.push(`--${name}=${whole(name, value)}`);
    else if (typeof value === "string") out.push(`--${name}=${value}`);
    else for (const one of value) out.push(`--${name}=${one}`);
  }
  return out;
}

function whole(name: string, value: number): number {
  if (!Number.isSafeInteger(value) || value < 0) throw new BurstError(`${name} must be a whole number, got ${value}`);
  return value;
}

// An ID often comes from somewhere else. One with a dash in front would be a flag.
function leaseID(id: string): string {
  if (typeof id !== "string" || id === "" || id.startsWith("-")) throw new BurstError(`${JSON.stringify(id)} is not a lease ID`);
  return id;
}

function guest(command: readonly string[]): string[] {
  if (!Array.isArray(command) || command.length === 0) throw new BurstError("the command is empty, want a list such as [\"pnpm\", \"test\"]");
  return ["--", ...command];
}

function jobFlags(o: JobOptions): string[] {
  return flags({
    repo: o.repo,
    profile: o.profiles?.join(","),
    ttl: o.ttl,
    timeout: o.timeout,
    size: o.size,
    patch: o.patch,
    "allow-binary": o.allowBinary,
    "retry-after-start": o.retryAfterStart,
    "no-collect-on-cancel": o.noCollectOnCancel,
    setup: o.setup,
    "env-file": o.envFile,
    include: o.include,
    "include-ignored": o.includeIgnored,
    strict: o.strict,
    report: o.reports,
    attempts: o.attempts,
    "max-log": o.maxLog,
  });
}

export function run(command: readonly string[], o: RunOptions): Invocation {
  return { args: ["run", "--json", ...jobFlags(o), ...flags({ name: o.name }), ...guest(command)] };
}

export function wave(input: WaveInput, o: WaveOptions): Invocation {
  const args = ["wave", "--json", ...jobFlags(o), ...flags({ parallel: o.parallel })];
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
  return { args: ["collect", "--json", ...flags({ wait: o.wait, out: o.out }), leaseID(lease)] };
}

export function status(o: StatusOptions): Invocation {
  if (o.lease !== undefined && o.wave !== undefined) throw new BurstError("status takes a lease or a wave, not both");
  return { args: ["status", "--json", ...flags({ wave: o.wave }), ...(o.lease === undefined ? [] : [leaseID(o.lease)])] };
}

export function cancel(target: CancelTarget): Invocation {
  if ("lease" in target) return { args: ["cancel", "--json", leaseID(target.lease)] };
  if ("wave" in target) return { args: ["cancel", "--json", `--wave=${target.wave}`] };
  if (target.all !== true) throw new BurstError("cancel takes a lease, a wave, or { all: true }");
  return { args: ["cancel", "--json", "--all"] };
}

export function apply(lease: string, o: ApplyOptions): Invocation {
  return {
    args: ["apply", "--json", ...flags({ check: o.check, force: o.force, "3way": o.threeWay, repo: o.repo, "allow-path": o.allowPaths }), leaseID(lease)],
  };
}

export function reap(o: ReapOptions): Invocation {
  return { args: ["reap", "--json", ...flags({ "dry-run": o.dryRun, stateless: o.stateless })] };
}

export function doctor(o: DoctorOptions): Invocation {
  return { args: ["doctor", "--json", ...flags({ reaper: o.reaper })] };
}
