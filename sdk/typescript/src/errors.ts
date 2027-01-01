import type { ErrorRecord, ExitCode, ResultRecord, SessionRecord } from "./records.gen.js";

/** What was known about a run when the SDK had to give up on it. */
export interface Known {
  /** Exit code of burst. Missing when it never started or was killed. */
  readonly exit?: ExitCode;
  /** A sandbox may still exist and cost money. Run `reap`. */
  readonly debt?: boolean;
  /** The jobs that had ended by then. */
  readonly results?: readonly ResultRecord[];
  /** The sessions that up or down had named by then. One of them may still cost money. */
  readonly sessions?: readonly SessionRecord[];
  /** What burst itself said about its failure. */
  readonly problem?: ErrorRecord;
  /** The end of stderr. It is for people, so never parse it. */
  readonly stderrTail?: string;
}

/**
 * The SDK itself failed: a wrong argument, no binary, a broken stream, or an observer that threw.
 * An exit code other than 0 is no BurstError, it is a normal outcome.
 */
export class BurstError extends Error {
  readonly exit: ExitCode | undefined;
  readonly debt: boolean;
  readonly results: readonly ResultRecord[];
  readonly sessions: readonly SessionRecord[];
  readonly problem: ErrorRecord | undefined;
  readonly stderrTail: string;

  constructor(message: string, known: Known = {}, cause?: unknown) {
    super(message, cause === undefined ? undefined : { cause });
    this.name = "BurstError";
    this.exit = known.exit;
    this.debt = known.debt ?? false;
    this.results = known.results ?? [];
    this.sessions = known.sessions ?? [];
    this.problem = known.problem;
    this.stderrTail = known.stderrTail ?? "";
  }
}
