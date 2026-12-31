/** Where a child is in its life. */
export type Stage = "starting" | "running" | "stopping" | "aborting" | "exited";

/** What can happen to a child. */
export type Happening =
  | "spawned"
  | "stop" // the caller wants a clean end
  | "interrupt" // this process got a SIGINT or SIGTERM
  | "abort" // the caller gives up on the cleanup
  | "wake" // the time of wakeIn is over
  | "closed";

/** What to do about it. Every signal is a SIGTERM to burst alone, and burst counts them. */
export interface Action {
  readonly signal: boolean;
  /** Come back with "wake" after this many milliseconds. */
  readonly wakeIn?: number;
}

export interface State {
  readonly stage: Stage;
  /** When the first signal went out. */
  readonly stoppedAt: number;
  /** Somebody asked for it before its time had come. */
  readonly wants: "nothing" | "stop" | "abort";
}

export const START: State = { stage: "starting", stoppedAt: 0, wants: "nothing" };

/** burst takes two signals within a second for one. This is a little more, for a slow machine. */
export const ABORT_AFTER_MS = 1250;

type Step = readonly [State, Action];

/** The whole table. Nothing here ever sends a SIGKILL, because that leaves the sandbox behind. */
export function step(s: State, now: number, what: Happening): Step {
  const stay: Step = [s, { signal: false }];
  if (what === "closed") return [{ ...s, stage: "exited" }, { signal: false }];
  switch (s.stage) {
    case "starting":
      if (what === "wake") return stay;
      if (what !== "spawned") return [{ ...s, wants: what === "abort" ? "abort" : s.wants === "abort" ? "abort" : "stop" }, { signal: false }];
      return s.wants === "nothing" ? [{ ...s, stage: "running" }, { signal: false }] : halt(s, now);
    case "running":
      return what === "spawned" || what === "wake" ? stay : halt({ ...s, wants: what === "abort" ? "abort" : "stop" }, now);
    case "stopping": {
      const left = s.stoppedAt + ABORT_AFTER_MS - now;
      const giveUp = what === "abort" || (what === "wake" && s.wants === "abort");
      if (giveUp && left > 0) return [{ ...s, wants: "abort" }, { signal: false, wakeIn: left }];
      // A second Ctrl-C right after the first one is the same key press.
      if (giveUp || (what === "interrupt" && left <= 0)) return [{ ...s, stage: "aborting" }, { signal: true }];
    }
  }
  return stay;
}

function halt(s: State, now: number): Step {
  return [{ ...s, stage: "stopping", stoppedAt: now }, s.wants === "abort" ? { signal: true, wakeIn: ABORT_AFTER_MS } : { signal: true }];
}
