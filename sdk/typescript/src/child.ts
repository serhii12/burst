import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { setTimeout as sleep } from "node:timers/promises";
import { environment } from "./binary.js";
import { BurstError } from "./errors.js";
import type { Known } from "./errors.js";
import type { Invocation } from "./argv.js";
import { START, step } from "./lifecycle.js";
import type { Happening } from "./lifecycle.js";
import type { EventRecord, ExitCode } from "./records.gen.js";
import { Lines, Seen, isExitCode } from "./stream.js";

export const MAX_STDERR = 64 * 1024;
export const MAX_WAITING_EVENTS = 4096;
export const MAX_WAITING_BYTES = 16 * 1024 * 1024;
/** How long one onEvent may take after the end of burst, and all of them after a stop. */
export const MAX_LAST_MS = 5000;
export const MAX_STOPPED_MS = 1000;

/** How to watch and stop one call. */
export interface CallOptions {
  /** Stops the jobs, collects what they have, and deletes their sandboxes. The call ends with exit code 130. */
  readonly signal?: AbortSignal;
  /** Gives up on that cleanup too. Then a sandbox may stay, and the exit code is 3. */
  readonly abort?: AbortSignal;
  /** Sees each event in order. A promise is awaited before the next event. When it throws, the jobs are stopped. */
  readonly onEvent?: (event: EventRecord) => unknown;
}

export interface Host {
  readonly binary: string;
  readonly cwd?: string | undefined;
  readonly handleSignals: boolean;
}

export interface Ended {
  readonly exit: ExitCode;
  readonly debt: boolean;
  readonly seen: Seen;
}

/**
 * Runs burst once. This is the only place that knows about processes. It always waits for the
 * end of the child, whatever else goes wrong, because burst deletes sandboxes until then.
 */
export async function launch(host: Host, call: Invocation, watch: CallOptions): Promise<Ended> {
  const command = call.args[0] ?? "";
  const seen = new Seen(command);
  if (watch.signal?.aborted || watch.abort?.aborted) return { exit: 130, debt: false, seen };
  const child = start(host, call);
  const tail = new Tail();
  const lines = new Lines();
  let state = START;
  let timer: NodeJS.Timeout | undefined;
  let failure: { readonly message: string; readonly cause: unknown } | undefined;
  let broken = false;
  const stopped = new AbortController(); // for the events that wait at the end

  const move = (what: Happening): void => {
    const [next, action] = step(state, performance.now(), what);
    state = next;
    if (state.wants !== "nothing") stopped.abort();
    if (action.signal) child.kill("SIGTERM");
    if (action.wakeIn !== undefined) {
      clearTimeout(timer);
      timer = setTimeout(move, action.wakeIn, "wake" satisfies Happening);
    }
  };
  const fail = (message: string, cause: unknown): void => {
    failure ??= { message, cause };
    move("stop");
  };
  const observer = new Observer(watch.onEvent, (cause) => fail("onEvent failed, so the jobs were stopped", cause));

  child.stderr?.on("data", (chunk: Buffer) => tail.add(chunk));
  child.stdout?.on("data", (chunk: Buffer) => {
    if (broken) return; // keep reading, or burst waits for the pipe and not for its sandboxes
    try {
      for (const line of lines.push(chunk)) {
        const event = seen.add(line);
        if (event !== undefined) observer.offer(event, Buffer.byteLength(line));
      }
    } catch (cause) {
      broken = true;
      fail("burst printed something that is no record", cause);
    }
  });
  child.stdin?.on("error", () => {}); // burst may refuse the call before it reads the jobs
  child.stdin?.end(call.stdin);

  const stop = (): void => move("stop");
  const abort = (): void => move("abort");
  watch.signal?.addEventListener("abort", stop, { once: true });
  watch.abort?.addEventListener("abort", abort, { once: true });
  const release = host.handleSignals ? onSignals(() => move("interrupt")) : undefined;
  let code: number | null;
  let killed: NodeJS.Signals | null;
  try {
    [code, killed] = await new Promise((resolve, reject) => {
      child.once("spawn", () => move("spawned"));
      child.on("error", (cause) => {
        if (child.pid === undefined) reject(new BurstError(`can't start ${host.binary}`, {}, cause));
      });
      child.once("close", (...how) => resolve(how));
    });
    await observer.end(stopped.signal);
  } finally {
    move("closed");
    clearTimeout(timer);
    release?.();
    watch.signal?.removeEventListener("abort", stop);
    watch.abort?.removeEventListener("abort", abort);
  }

  let exit = isExitCode(code) ? code : undefined;
  // A signal can only kill burst before it listens for one, or after its last record.
  if (killed !== null) exit = seen.done?.exit ?? seen.problem?.exit ?? (killed === "SIGTERM" && !seen.any ? 130 : undefined);
  const holds = command === "run" || command === "wave" || command === "collect" || command === "reap";
  const debt = exit === 3 || seen.debt || (holds && !seen.settled && (exit === undefined || exit === 2));
  if (failure === undefined && !broken && lines.rest > 0) failure = { message: "the last record of burst was cut", cause: undefined };
  if (failure === undefined && exit === undefined) failure = { message: `burst was ended by ${killed ?? `exit code ${code}`}`, cause: undefined };
  if (failure === undefined && exit !== undefined) {
    const message = seen.contradiction(exit) ?? (killed === null && !seen.explains(exit) ? `burst ended with ${exit} and never said why` : undefined);
    if (message !== undefined) failure = { message, cause: undefined };
  }
  if (failure !== undefined || exit === undefined) {
    const known: Known = { debt, results: seen.results, stderrTail: tail.text(), ...(exit !== undefined && { exit }), ...(seen.problem && { problem: seen.problem }) };
    throw new BurstError(failure?.message ?? "burst ended without an exit code", known, failure?.cause);
  }
  return { exit, debt, seen };
}

function start(host: Host, call: Invocation): ChildProcess {
  try {
    // Its own process group: a Ctrl-C reaches burst once, from here, and not twice.
    return spawn(host.binary, call.args, { cwd: host.cwd, env: environment(), detached: true, stdio: [call.stdin === undefined ? "ignore" : "pipe", "pipe", "pipe"] });
  } catch (cause) {
    throw new BurstError(`can't start ${host.binary}`, {}, cause);
  }
}

/** Keeps the end of a stream. */
class Tail {
  #parts: Buffer[] = [];
  #size = 0;

  add(chunk: Buffer): void {
    this.#parts.push(chunk);
    this.#size += chunk.length;
    if (this.#size > 2 * MAX_STDERR) this.#cut();
  }

  text(): string {
    this.#cut();
    return this.#parts.map((p) => p.toString("utf8")).join("");
  }

  #cut(): void {
    this.#parts = [Buffer.concat(this.#parts).subarray(-MAX_STDERR)];
    this.#size = this.#parts[0]?.length ?? 0;
  }
}

/** Calls onEvent for one event after the other. A slow one gets a queue, and that has an end. */
class Observer {
  #waiting: { readonly event: EventRecord; readonly size: number }[] = [];
  #bytes = 0;
  #busy: Promise<void> | undefined;
  #failed = false;
  readonly #see: CallOptions["onEvent"];
  readonly #onFail: (cause: unknown) => void;

  constructor(see: CallOptions["onEvent"], onFail: (cause: unknown) => void) {
    this.#see = see;
    this.#onFail = onFail;
  }

  offer(event: EventRecord, size: number): void {
    if (this.#failed || this.#see === undefined) return;
    if (this.#busy === undefined) {
      this.#show(event);
      return;
    }
    this.#waiting.push({ event, size });
    this.#bytes += size;
    // Slowing burst down is no way out: it would wait for the pipe and not for its sandboxes.
    if (this.#waiting.length > MAX_WAITING_EVENTS || this.#bytes > MAX_WAITING_BYTES) this.#fail(new Error("onEvent is too slow for the events of this call"));
  }

  /** Waits for the last event, but not for an onEvent that hangs. After a stop it hurries. */
  async end(stopped: AbortSignal): Promise<void> {
    while (this.#busy !== undefined && !this.#failed && !stopped.aborted) {
      if (!(await within(MAX_LAST_MS, this.#busy, stopped)) && !stopped.aborted) this.#fail(new Error("onEvent never ended"));
    }
    if (stopped.aborted) await within(MAX_STOPPED_MS, this.#drained());
    this.#failed = true; // nothing may call onEvent after the end of the call
  }

  async #drained(): Promise<void> {
    while (this.#busy !== undefined && !this.#failed) await this.#busy;
  }

  #show(event: EventRecord): void {
    try {
      const answer = this.#see?.(event);
      if (typeof answer !== "object" || answer === null || !("then" in answer)) return;
      this.#busy = Promise.resolve(answer).then(() => this.#next(), (cause: unknown) => this.#fail(cause));
    } catch (cause) {
      this.#fail(cause);
    }
  }

  #next(): void {
    this.#busy = undefined;
    while (this.#busy === undefined && !this.#failed) {
      const first = this.#waiting.shift();
      if (first === undefined) return;
      this.#bytes -= first.size;
      this.#show(first.event);
    }
  }

  #fail(cause: unknown): void {
    if (this.#failed) return;
    this.#failed = true;
    this.#waiting = [];
    this.#onFail(cause);
  }
}

/** Whether work ends in time. It stops waiting early when enough is aborted. */
async function within(ms: number, work: Promise<void>, enough?: AbortSignal): Promise<boolean> {
  const over = new AbortController();
  const signal = enough === undefined ? over.signal : AbortSignal.any([enough, over.signal]);
  const late = sleep(ms, false, { signal }).catch(() => false);
  try {
    return await Promise.race([work.then(() => true), late]);
  } finally {
    over.abort();
  }
}

// One listener for all children of this process. It is there only while one of them runs.
const running = new Set<() => void>();

function tellAll(): void {
  for (const tell of running) tell();
}

function onSignals(tell: () => void): () => void {
  if (running.size === 0) for (const name of ["SIGINT", "SIGTERM"] as const) process.on(name, tellAll);
  running.add(tell);
  return () => {
    running.delete(tell);
    if (running.size === 0) for (const name of ["SIGINT", "SIGTERM"] as const) process.off(name, tellAll);
  };
}
