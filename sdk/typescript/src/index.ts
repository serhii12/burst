import * as argv from "./argv.js";
import type {
  ApplyOptions, CancelTarget, CollectOptions, DoctorOptions, DownTarget, Invocation, LsOptions, ReapOptions, RunOptions, StatusOptions, UpOptions, WaveInput, WaveOptions,
} from "./argv.js";
import { findBinary, givenBinary } from "./binary.js";
import { launch } from "./child.js";
import type { CallOptions, Ended } from "./child.js";
import type { CheckRecord, ErrorRecord, ExitCode, ReapReportRecord, ResultRecord, SessionRecord, StatusRecord, VerdictRecord } from "./records.gen.js";

export { BurstError } from "./errors.js";
export type { Known } from "./errors.js";
export type { CallOptions } from "./child.js";
export type {
  ApplyOptions, CancelTarget, CollectOptions, DoctorOptions, DownTarget, JobOptions, LsOptions, ReapOptions, RunOptions, StatusOptions, UpOptions, WaveInput, WaveOptions,
} from "./argv.js";
export type * from "./records.gen.js";

export interface Options {
  /** Config file. Default: the one of burst itself. */
  readonly config?: string;
  /** Working directory of burst. Default: the one of this process. */
  readonly cwd?: string;
  /** Path of a burst binary, never a name for PATH. A relative one starts at the working directory of this process. Default: the one that came with this package. */
  readonly binary?: string;
  /**
   * While a call runs, a SIGINT or SIGTERM of this process stops its jobs cleanly, and this
   * process lives on. Set it to false when you handle signals yourself.
   */
  readonly handleSignals?: boolean;
}

/** What each call returns. An exit code other than 0 is a normal answer and never thrown. */
export interface CallOutcome {
  readonly exit: ExitCode;
  /** A sandbox may still exist and cost money. Run `reap`. */
  readonly debt: boolean;
  /** Why the command failed. A job that failed is no problem of the command. */
  readonly problem?: ErrorRecord;
}

export interface RunOutcome extends CallOutcome {
  readonly wave?: string;
  /** Missing when burst refused the call before it had a job. */
  readonly result?: ResultRecord;
}

export interface WaveOutcome extends CallOutcome {
  readonly wave?: string;
  /** One for each job, in the order of the jobs. `onResult` has each one earlier. */
  readonly results: readonly ResultRecord[];
}

export interface StatusOutcome extends CallOutcome {
  readonly leases: readonly StatusRecord[];
}

export type CancelOutcome = CallOutcome;

export interface ApplyOutcome extends CallOutcome {
  readonly verdict?: VerdictRecord;
}

export interface ReapOutcome extends CallOutcome {
  readonly report?: ReapReportRecord;
}

export interface DoctorOutcome extends CallOutcome {
  readonly checks: readonly CheckRecord[];
}

export interface UpOutcome extends CallOutcome {
  /** With exit code 0 it is open, and it costs money until its ttl or `down`. */
  readonly session?: SessionRecord;
}

export interface SessionsOutcome extends CallOutcome {
  readonly sessions: readonly SessionRecord[];
}

/** The burst command with typed methods. */
export interface Burst {
  /** Runs one command in a sandbox. Its output comes as events of the kind "log". */
  run(command: readonly string[], options?: RunOptions & CallOptions): Promise<RunOutcome>;
  /** Runs many jobs, each in a sandbox of its own. */
  wave(input: WaveInput, options?: WaveOptions & CallOptions): Promise<WaveOutcome>;
  /** Finishes a job whose process died. */
  collect(lease: string, options?: CollectOptions & CallOptions): Promise<RunOutcome>;
  /** Tells what runs and what is left on this machine. */
  status(options?: StatusOptions & CallOptions): Promise<StatusOutcome>;
  /** Stops jobs of other processes. */
  cancel(target: CancelTarget, options?: CallOptions): Promise<CancelOutcome>;
  /** Puts a reviewed patch into the working tree. It never stages and never commits. */
  apply(lease: string, options?: ApplyOptions & CallOptions): Promise<ApplyOutcome>;
  /**
   * Opens one sandbox that outlives this call. It is never repeated for you: after a BurstError
   * with `debt`, look at `ls` before you call it again.
   */
  up(options: UpOptions & CallOptions): Promise<UpOutcome>;
  /** Lists the open sessions of this machine. It asks no cloud. */
  ls(options?: LsOptions & CallOptions): Promise<SessionsOutcome>;
  /** Ends one session or all of them, and deletes their sandboxes. */
  down(target: DownTarget, options?: CallOptions): Promise<SessionsOutcome>;
  /** Deletes what is expired or orphaned. */
  reap(options?: ReapOptions & CallOptions): Promise<ReapOutcome>;
  /** Checks this machine and every account. */
  doctor(options?: DoctorOptions & CallOptions): Promise<DoctorOutcome>;
}

export function burst(options: Options = {}): Burst {
  const call = async <T>(make: () => Invocation, watch: CallOptions, answer: (e: Ended) => T): Promise<CallOutcome & T> => {
    const { args, stdin } = make();
    const [command = "", ...rest] = args;
    const config = options.config === undefined ? [] : [`--config=${options.config}`];
    const host = { binary: options.binary === undefined ? findBinary() : givenBinary(options.binary), cwd: options.cwd, handleSignals: options.handleSignals ?? true };
    const ended = await launch(host, { args: [command, ...config, ...rest], ...(stdin !== undefined && { stdin }) }, watch);
    return { exit: ended.exit, debt: ended.debt, ...(ended.seen.problem && { problem: ended.seen.problem }), ...answer(ended) };
  };
  const waveOf = ({ seen }: Ended): { wave?: string } => (seen.done === undefined ? {} : { wave: seen.done.wave });
  const one = (e: Ended): { wave?: string; result?: ResultRecord } => ({ ...waveOf(e), ...(e.seen.results[0] && { result: e.seen.results[0] }) });
  const sessions = ({ seen }: Ended): { sessions: readonly SessionRecord[] } => ({ sessions: seen.sessions });
  return {
    run: (command, o = {}) => call(() => argv.run(command, o), o, one),
    wave: (input, o = {}) => call(() => argv.wave(input, o), o, (e) => ({ ...waveOf(e), results: e.seen.results })),
    collect: (lease, o = {}) => call(() => argv.collect(lease, o), o, one),
    status: (o = {}) =>
      call(() => argv.status(o), o, ({ seen, debt }) => ({ leases: seen.leases, debt: debt || seen.leases.some((l) => l.debt) })),
    cancel: (target, o = {}) => call(() => argv.cancel(target), o, () => ({})),
    apply: (lease, o = {}) => call(() => argv.apply(lease, o), o, ({ seen }) => (seen.verdict ? { verdict: seen.verdict } : {})),
    up: (o) => call(() => argv.up(o), o, ({ seen }) => (seen.sessions[0] ? { session: seen.sessions[0] } : {})),
    ls: (o = {}) => call(() => argv.ls(o), o, sessions),
    down: (target, o = {}) => call(() => argv.down(target), o, sessions),
    reap: (o = {}) => call(() => argv.reap(o), o, ({ seen }) => (seen.report ? { report: seen.report } : {})),
    doctor: (o = {}) => call(() => argv.doctor(o), o, ({ seen }) => ({ checks: seen.checks })),
  };
}
