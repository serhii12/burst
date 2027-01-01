import { FORMS } from "./records.gen.js";
import type {
  CheckRecord, DemoRecord, DoneRecord, ErrorRecord, EventRecord, ExitCode, ReapReportRecord, ResultRecord, SessionRecord, StatusRecord, VerdictRecord, VersionRecord,
} from "./records.gen.js";

/** The longest record that the SDK takes. A log event of burst is far smaller. */
export const MAX_LINE = 8 * 1024 * 1024;

/** Cuts bytes into lines. A character that spans two chunks is never decoded in halves. */
export class Lines {
  #parts: Uint8Array[] = [];
  #size = 0;
  readonly #text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

  /** Returns the lines that chunk ends. It throws on a line that is too long or not UTF-8. */
  *push(chunk: Uint8Array): Generator<string> {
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

  #add(part: Uint8Array): void {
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
  SessionRecord: SessionRecord;
  VerdictRecord: VerdictRecord;
  ReapReportRecord: ReapReportRecord;
  CheckRecord: CheckRecord;
  ErrorRecord: ErrorRecord;
  VersionRecord: VersionRecord;
  DemoRecord: DemoRecord;
}

export type Named = { [K in keyof Kinds]: { readonly kind: K; readonly record: Kinds[K] } }[keyof Kinds];

const BY_EVENT: Readonly<Record<string, keyof Kinds>> = {
  result: "ResultRecord",
  done: "DoneRecord",
  status: "StatusRecord",
  session: "SessionRecord",
  error: "ErrorRecord",
  version: "VersionRecord",
  demo: "DemoRecord",
};

function kindOf(v: object): keyof Kinds {
  if ("event" in v) return (typeof v.event === "string" && Object.hasOwn(BY_EVENT, v.event) && BY_EVENT[v.event]) || "EventRecord";
  if ("check" in v) return "CheckRecord";
  return "accounts" in v ? "ReapReportRecord" : "VerdictRecord";
}

type Form = string | readonly (string | number)[] | { readonly [field: string]: Form };

const forms: Readonly<Record<string, Form>> = FORMS;

const basic: Readonly<Record<string, (v: unknown) => boolean>> = {
  string: (v) => typeof v === "string",
  boolean: (v) => typeof v === "boolean",
  integer: Number.isInteger,
  number: Number.isFinite,
  count: (v) => Number.isInteger(v) && Number(v) >= 0,
  EventKind: (v) => typeof v === "string", // an observer can pass over one that it doesn't know
};

/** Throws on a value that doesn't fit. A field that this version doesn't know is fine. */
function check(at: string, v: unknown, form: Form): void {
  if (typeof form === "string") {
    const fits = basic[form];
    const named = forms[form];
    if (fits !== undefined) {
      if (!fits(v)) throw new Error(`${at} is no ${form}`);
    } else if (named !== undefined) {
      check(at, v, named);
    } else {
      if (!Array.isArray(v)) throw new Error(`${at} is no list`);
      v.forEach((one: unknown, i) => check(`${at}[${i}]`, one, form.replace("[]", "")));
    }
    return;
  }
  if (isWords(form)) {
    if (!form.some((word) => word === v)) throw new Error(`${at} is none of its words`);
    return;
  }
  if (typeof v !== "object" || v === null || Array.isArray(v)) throw new Error(`${at} is no object`);
  const fields = new Map<string, unknown>(Object.entries(v));
  for (const [key, sub] of Object.entries(form)) {
    const name = key.replace("?", "");
    if (fields.has(name)) check(`${at}.${name}`, fields.get(name), sub);
    else if (name === key) throw new Error(`${at} misses ${name}`);
  }
}

function isWords(form: Form): form is readonly (string | number)[] {
  return Array.isArray(form);
}

/** Reads one record and checks every field that this version knows. */
export function decode(line: string): Named {
  const v: unknown = JSON.parse(line);
  if (typeof v !== "object" || v === null || Array.isArray(v)) throw new Error("a record is no object");
  const kind = kindOf(v);
  check(kind, v, kind);
  return { kind, record: v } as Named; // check has compared it with the schema of these types
}

const SUMMED = ["EventRecord*", "ResultRecord*", "ErrorRecord", "DoneRecord"] as const;
const STREAMED = ["EventRecord|ResultRecord*", "ErrorRecord", "DoneRecord"] as const; // one job ends while others run

/** The records of each command in their order. One with a star may come many times. */
const ORDER: Readonly<Record<string, readonly string[]>> = {
  run: SUMMED,
  wave: STREAMED,
  collect: SUMMED,
  status: ["StatusRecord*", "ErrorRecord"],
  apply: ["VerdictRecord", "ErrorRecord"],
  reap: ["ReapReportRecord", "ErrorRecord"],
  doctor: ["CheckRecord*", "ErrorRecord"],
  cancel: ["ErrorRecord"],
  up: ["SessionRecord", "ErrorRecord"],
  ls: ["SessionRecord*", "ErrorRecord"],
  down: ["SessionRecord*", "ErrorRecord"],
};

/** up and down print no progress, so a silent end says nothing about their sandboxes. */
export const SILENT: readonly string[] = ["up", "down"];

/** Everything that a command said, but for its events. Those would grow with the log. */
export class Seen {
  readonly results: ResultRecord[] = [];
  readonly leases: StatusRecord[] = [];
  readonly sessions: SessionRecord[] = [];
  readonly checks: CheckRecord[] = [];
  done: DoneRecord | undefined;
  verdict: VerdictRecord | undefined;
  report: ReapReportRecord | undefined;
  problem: ErrorRecord | undefined;
  /** Whether burst said anything at all. */
  any = false;
  /** Whether any record said that a sandbox may still exist. Nothing takes that back. */
  debt = false;
  readonly #command: string;
  readonly #many: boolean;
  #at = 0; // the place in ORDER

  /** many: the call names no single session, so it may find none. */
  constructor(command: string, many = false) {
    this.#command = command;
    this.#many = many;
  }

  /** Whether burst told its end itself. A crash looks like exit code 2 and tells nothing. */
  get settled(): boolean {
    return this.done !== undefined || this.problem !== undefined || this.report !== undefined;
  }

  /** Takes one record. It returns it for the observers. */
  add(line: string): Named {
    const told = decode(line);
    const { kind, record } = told;
    this.any = true;
    if ((kind === "DoneRecord" || kind === "ErrorRecord") && record.exit === 3) this.debt = true;
    const order = ORDER[this.#command] ?? [];
    const place = order.findIndex((name, i) => i >= this.#at && name.replace("*", "").split("|").includes(kind));
    if (place < 0) throw new Error(`a ${kind} has no place here in the output of ${this.#command}`);
    this.#at = order[place]?.endsWith("*") ? place : place + 1;
    switch (kind) {
      case "ResultRecord":
        this.results.push(record);
        break;
      case "StatusRecord":
        this.leases.push(record);
        break;
      case "SessionRecord":
        this.sessions.push(record);
        if (record.debt) this.debt = true;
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
    return told;
  }

  /** Puts the results into the order of the jobs. They came as the jobs ended. */
  arrange(): void {
    this.results.sort((a, b) => (a.index ?? 0) - (b.index ?? 0));
  }

  /** Says which record doesn't fit the exit code, or nothing. */
  contradiction(exit: ExitCode): string | undefined {
    for (const told of [this.problem?.exit, this.done?.exit]) {
      if (told !== undefined && told !== exit) return `burst ended with ${exit}, but a record says ${told}`;
    }
    return this.problem !== undefined && exit === 0 ? "burst ended with 0 after an error" : undefined;
  }

  /** Whether the records are a reason for this exit code of the process. */
  explains(exit: ExitCode): boolean {
    if (this.done !== undefined || this.problem !== undefined) return true;
    switch (this.#command) {
      case "status":
      case "cancel":
      case "ls":
        return exit === 0;
      case "up":
        return exit === 0 && this.sessions.length === 1 && this.sessions.every((s) => s.opened_at !== undefined);
      case "down": // one that is closed says nothing about the others
        return exit === 0 && (this.#many || this.sessions.length === 1) && this.sessions.every((s) => s.phase === "deleted" || s.phase === "abandoned");
      case "apply":
        return exit === 0 && this.verdict !== undefined;
      case "reap":
        return this.report !== undefined && (exit === 0 || exit === 1 || exit === 3);
      case "doctor":
        return this.checks.some((c) => c.level === "fail") ? exit === 1 || exit === 4 : exit === 0 && this.checks.length > 0;
    }
    return false;
  }
}

const EXITS: readonly number[] = [0, 1, 2, 3, 4, 130] satisfies ExitCode[];

export function isExitCode(code: number | null): code is ExitCode {
  return code !== null && EXITS.includes(code);
}
