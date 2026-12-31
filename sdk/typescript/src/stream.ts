import { REQUIRED } from "./records.gen.ts";
import type {
  CheckRecord, DoneRecord, ErrorRecord, EventRecord, ExitCode, ReapReportRecord, ResultRecord, StatusRecord, VerdictRecord,
} from "./records.gen.ts";

/** The longest record that the SDK takes. A log event of burst is far smaller. */
export const MAX_LINE = 8 * 1024 * 1024;

/** Cuts bytes into lines. A character that spans two chunks is never decoded in halves. */
export class Lines {
  #parts: Buffer[] = [];
  #size = 0;
  readonly #text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

  /** Returns the lines that chunk ends. It throws on a line that is too long or not UTF-8. */
  *push(chunk: Buffer): Generator<string> {
    let from = 0;
    for (let at = chunk.indexOf(10); at >= 0; at = chunk.indexOf(10, from)) {
      this.#add(chunk.subarray(from, at));
      from = at + 1;
      const line = Buffer.concat(this.#parts);
      this.#parts = [];
      this.#size = 0;
      yield this.#text.decode(line);
    }
    this.#add(chunk.subarray(from));
  }

  /** How many bytes came after the last line. Each record ends with a newline, so want 0. */
  get rest(): number {
    return this.#size;
  }

  #add(part: Buffer): void {
    this.#size += part.length;
    if (this.#size > MAX_LINE) throw new Error(`a record has more than ${MAX_LINE} bytes`);
    if (part.length > 0) this.#parts.push(part);
  }
}

interface Kinds {
  EventRecord: EventRecord;
  ResultRecord: ResultRecord;
  DoneRecord: DoneRecord;
  StatusRecord: StatusRecord;
  VerdictRecord: VerdictRecord;
  ReapReportRecord: ReapReportRecord;
  CheckRecord: CheckRecord;
  ErrorRecord: ErrorRecord;
}

type Named = { [K in keyof Kinds]: { readonly kind: K; readonly record: Kinds[K] } }[keyof Kinds];

const BY_EVENT: Readonly<Record<string, keyof Kinds>> = {
  result: "ResultRecord",
  done: "DoneRecord",
  status: "StatusRecord",
  error: "ErrorRecord",
};

function kindOf(v: object): keyof Kinds {
  if ("event" in v) return (typeof v.event === "string" && Object.hasOwn(BY_EVENT, v.event) && BY_EVENT[v.event]) || "EventRecord";
  if ("check" in v) return "CheckRecord";
  return "accounts" in v ? "ReapReportRecord" : "VerdictRecord";
}

/** Reads one record. It wants the required fields, and takes others that it doesn't know. */
export function decode(line: string): Named {
  const v: unknown = JSON.parse(line);
  if (typeof v !== "object" || v === null || Array.isArray(v)) throw new Error("a record is no object");
  const kind = kindOf(v);
  const missing = REQUIRED[kind].filter((name) => !Object.hasOwn(v, name));
  if (missing.length > 0) throw new Error(`a ${kind} misses ${missing.join(", ")}`);
  return { kind, record: v } as Named; // burst checks the rest against the same schema
}

/** Everything that a command said, but for its events. Those would grow with the log. */
export class Seen {
  readonly results: ResultRecord[] = [];
  readonly leases: StatusRecord[] = [];
  readonly checks: CheckRecord[] = [];
  done: DoneRecord | undefined;
  verdict: VerdictRecord | undefined;
  report: ReapReportRecord | undefined;
  problem: ErrorRecord | undefined;
  /** Whether burst said anything at all. */
  any = false;

  /** Whether burst told its end itself. A crash looks like exit code 2 and tells nothing. */
  get settled(): boolean {
    return this.done !== undefined || this.problem !== undefined || this.report !== undefined;
  }

  /** Takes one record. It returns an event for the observer. */
  add(line: string): EventRecord | undefined {
    const { kind, record } = decode(line);
    this.any = true;
    if (this.done !== undefined) throw new Error("a record came after the last one");
    switch (kind) {
      case "EventRecord":
        return record;
      case "ResultRecord":
        this.results.push(record);
        break;
      case "StatusRecord":
        this.leases.push(record);
        break;
      case "CheckRecord":
        this.checks.push(record);
        break;
      case "DoneRecord":
        this.done = record;
        break;
      case "VerdictRecord":
        this.verdict = record;
        break;
      case "ReapReportRecord":
        this.report = record;
        break;
      case "ErrorRecord":
        this.problem = record;
    }
    return undefined;
  }

  /** Says what doesn't fit between the records and the exit code of the process, or nothing. */
  mismatch(exit: ExitCode, command: string): string | undefined {
    const told = this.done?.exit ?? this.problem?.exit;
    if (told !== undefined && told !== exit) return `burst ended with ${exit}, but its last record says ${told}`;
    if (told !== undefined || command === "doctor" || (command === "reap" && this.report !== undefined)) return undefined;
    const summed = command === "run" || command === "wave" || command === "collect" || command === "reap";
    return exit !== 0 || summed ? `burst ended with ${exit} and never said why` : undefined;
  }
}

const EXITS: readonly number[] = [0, 1, 2, 3, 4, 130] satisfies ExitCode[];

export function isExitCode(code: number | null): code is ExitCode {
  return code !== null && EXITS.includes(code);
}
