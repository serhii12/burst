// Made from schemas/v1.json by "BURST_UPDATE=1 go test ./internal/app". Don't edit it.

/** One line of progress. */
export interface EventRecord {
  readonly time: string;
  readonly event: EventKind;
  readonly lease?: string;
  /** Name of the job. */
  readonly task?: string;
  readonly profile?: string;
  /** Job output for the kind log, else a note for a person. */
  readonly text?: string;
}

/** How one job ended, and whether its sandbox is gone. */
export interface ResultRecord {
  readonly event: "result";
  /** Place of the job in the wave, from 0. Results come as the jobs end, in any order. Missing after collect. */
  readonly index?: number;
  /** Missing when the job never got a sandbox. */
  readonly lease?: string;
  /** Name of the job. */
  readonly task?: string;
  readonly profile?: string;
  readonly posture?: Posture;
  readonly outcome: Outcome;
  readonly cleanup: Cleanup;
  /** Exit code of the job itself. */
  readonly exit?: number;
  readonly verdict?: VerdictLevel;
  /** SHA-256 of the returned patch. */
  readonly patch?: string;
  /** Directory of the reports inside the lease. */
  readonly report?: string;
  /** Paths that are not in the patch. */
  readonly skipped?: readonly string[];
  readonly detail?: string;
  /** A burst command that goes on from here. It is free and changes no working tree. */
  readonly next?: string;
}

/** The last record of run, wave and collect. */
export interface DoneRecord {
  readonly event: "done";
  readonly wave: string;
  /** Exit code of the process. */
  readonly exit: ExitCode;
  /** A burst command that helps. It never starts a job. */
  readonly next?: string;
}

/** One lease of this machine. */
export interface StatusRecord {
  readonly event: "status";
  readonly lease: string;
  readonly wave?: string;
  /** Name of the job. */
  readonly task?: string;
  readonly pool: string;
  readonly account: Account;
  readonly profile: string;
  /** Only a session has it. A job has none. */
  readonly kind?: "session";
  readonly posture?: Posture;
  readonly phase: Phase;
  readonly attempt: number;
  readonly created: string;
  readonly updated: string;
  readonly expires: string;
  /** When burst up handed the session to its user. Missing until then. */
  readonly opened_at?: string;
  /** ID of the sandbox at the cloud. */
  readonly remote_id?: string;
  /** Working tree that the job started from. */
  readonly repo?: string;
  readonly outcome: Outcome;
  /** Exit code of the job itself. */
  readonly exit?: number;
  readonly cleanup: Cleanup;
  readonly evidence?: Evidence;
  readonly detail?: string;
  /** SHA-256 of the returned patch. */
  readonly patch?: string;
  readonly patch_bytes?: number;
  readonly verdict?: VerdictLevel;
  /** Directory of the reports inside the lease. */
  readonly report?: string;
  /** Paths that are not in the patch. */
  readonly skipped?: readonly string[];
  /** A sandbox may still exist that nobody wants any more. An open session is none. */
  readonly debt: boolean;
}

/** One session, from up, ls and down. */
export interface SessionRecord {
  readonly event: "session";
  readonly lease: string;
  /** Name that up gave it, for down. */
  readonly name?: string;
  readonly pool: string;
  readonly account: Account;
  readonly profile: string;
  readonly posture?: Posture;
  readonly phase: Phase;
  readonly created: string;
  readonly updated: string;
  /** When the sandbox ends at the latest. */
  readonly expires: string;
  /** When burst up handed the session to its user. Missing until then. */
  readonly opened_at?: string;
  /** ID of the sandbox at the cloud. */
  readonly remote_id?: string;
  readonly cleanup: Cleanup;
  readonly evidence?: Evidence;
  /** It is open, and its time isn't over. */
  readonly managed: boolean;
  /** A sandbox may still exist that nobody wants any more. */
  readonly debt: boolean;
  /** A burst command that ends the session. */
  readonly next?: string;
}

/** The review of a patch, from apply. */
export interface VerdictRecord {
  readonly version: number;
  readonly sha256: string;
  readonly bytes: number;
  readonly policy_hash: string;
  readonly files: readonly VerdictFile[];
  readonly findings: readonly VerdictFinding[];
  readonly level: VerdictLevel;
}

/** One sweep over every account, from reap. */
export interface ReapReportRecord {
  readonly time: string;
  /** Another sweep is running. */
  readonly busy?: boolean;
  readonly accounts: readonly ReapAccount[];
}

/** One line of the doctor. */
export interface CheckRecord {
  readonly check: string;
  readonly level: CheckLevel;
  readonly detail?: string;
  /** A burst command that helps. It never starts a job. */
  readonly next?: string;
}

/** Why a command failed. It is the last record, or the one before done. */
export interface ErrorRecord {
  readonly event: "error";
  /** Exit code of the process. */
  readonly exit: ExitCode;
  readonly code: ErrorCode;
  /** One line of at most 500 bytes. */
  readonly message: string;
  /** A command that helps, of burst or of the package manager that owns this binary. It never starts a job. */
  readonly next?: string;
}

/** The only record of version and upgrade, unless they fail. */
export interface VersionRecord {
  readonly event: "version";
  /** What is installed when the command ends. */
  readonly version: string;
  /** What was installed before upgrade. */
  readonly previous?: string;
  /** The latest release. */
  readonly latest?: string;
  /** There is a newer release than this one. */
  readonly update_available?: boolean;
  /** The binary that upgrade looked at. */
  readonly path?: string;
  /** The binary was replaced. */
  readonly changed?: boolean;
  /** The new binary is in place, but a power cut could undo that. */
  readonly durability_warning?: string;
  /** The command that gets the latest release. */
  readonly next?: string;
}

/** One step of the demo. They all come at the end, once it has worked and cleaned up. */
export interface DemoRecord {
  readonly event: "demo";
  readonly step: DemoStep;
  /** The refusal is what the demo wants to show. */
  readonly expected?: boolean;
  /** The scan stopped the upload. */
  readonly blocked?: boolean;
  /** No sandbox was there. */
  readonly simulated?: boolean;
  readonly cost_usd?: number;
  readonly verdict?: VerdictLevel;
  readonly rule?: string;
  readonly path?: string;
  readonly files?: readonly string[];
  /** The patch changed the tree of the demo. */
  readonly applied?: boolean;
  /** Every step went as expected. */
  readonly ok?: boolean;
  readonly seconds?: number;
  readonly message?: string;
  /** A burst command that goes on from here. It never starts a job. */
  readonly next?: string;
}

/** One account at one cloud. */
export interface Account {
  readonly provider: string;
  readonly account_id: string;
}

/** One changed path. */
export interface VerdictFile {
  readonly path: string;
  /** A, M, D or T. */
  readonly status: "A" | "M" | "D" | "T";
  readonly old_mode: string;
  readonly mode: string;
  readonly size: number;
}

/** One reason for the level of a verdict. */
export interface VerdictFinding {
  readonly level: VerdictLevel;
  readonly rule: string;
  readonly path?: string;
  /** The flag --allow-path can open this refusal. */
  readonly override?: boolean;
}

/** The sweep of one account. */
export interface ReapAccount {
  readonly account: string;
  readonly seen: number;
  readonly kept: number;
  /** Confirmed by the cloud. */
  readonly deleted: number;
  /** Asked for or due, but not confirmed. */
  readonly pending: number;
  readonly failed: number;
  readonly alerts: number;
  /** Open leases and receipts whose sandbox belongs to another one now. */
  readonly debt?: number;
  /** The list of the cloud was complete. */
  readonly list_ok: boolean;
  readonly errors?: readonly string[];
  readonly items?: readonly ReapItem[];
}

/** One decision about one sandbox or lease. */
export interface ReapItem {
  readonly action: ReapAction;
  readonly reason: string;
  /** ID of the sandbox at the cloud. */
  readonly id?: string;
  readonly lease?: string;
}

/** One line for wave --jobs. It has either argv or command. */
export interface JobInput {
  readonly name?: string;
  readonly argv?: readonly string[];
  /** A bash line. */
  readonly command?: string;
  /** A bash line that runs first. */
  readonly setup?: string;
  /** A duration such as 45m. */
  readonly timeout?: string;
  readonly reports?: readonly string[];
  readonly no_patch?: boolean;
}

/** Exit code of the burst process. */
export type ExitCode =
  | 0 // All good, and every sandbox is gone but the open sessions.
  | 1 // A job failed, or a patch was refused.
  | 2 // The cloud failed. Every sandbox is gone.
  | 3 // A sandbox may still exist. Run the command in next, or: burst reap
  | 4 // Bad usage, config or host policy. Nothing was created.
  | 130; // Interrupted. Every sandbox is gone.

/** What happened. */
export type EventKind = "exported" | "left_out" | "waiting" | "creating" | "uploading" | "started" | "log" | "collecting" | "deleting" | "finished" | "retry" | "warning" | "alert" | "cleanup_failed";

/** How the work ended. Empty means not yet. */
export type Outcome = "" | "ok" | "job_failed" | "infra_failed" | "canceled" | "expired" | "lost" | "log_overflow" | "patch_rejected";

/** How the deletion stands. */
export type Cleanup = "none" | "pending" | "removing" | "confirmed" | "blocked";

/** Where a lease is in its life. */
export type Phase = "reserved" | "creating" | "ready" | "running" | "collecting" | "deleting" | "deleted" | "abandoned";

/** Why a deletion counts as confirmed. */
export type Evidence = "provider_confirmed" | "op_completed" | "not_found_verified" | "abandoned_uncreated";

/** How a review ended. Empty means that there was none. */
export type VerdictLevel = "" | "clean" | "warn" | "reject";

/** Whose logins the sandbox could use. Missing for a strict one, which holds none. */
export type Posture = "agent_proxy" | "agent_login";

/** How a check of the doctor ended. */
export type CheckLevel = "ok" | "warn" | "fail";

/** What a sweep decided. */
export type ReapAction = "keep" | "delete" | "would_delete" | "pending" | "failed" | "alert" | "close";

/** A step of the demo. */
export type DemoStep = "secret_scan" | "clean_job" | "hostile_patch" | "done";

/** What kind of problem ended the command. */
export type ErrorCode = "unknown_command" | "policy_denied" | "usage" | "config" | "export" | "not_found" | "busy" | "failed" | "infra" | "debt" | "interrupted" | "internal" | "error" | "git_missing" | "demo_failed" | "no_release" | "network" | "redirect_rejected" | "checksum_mismatch" | "bad_archive" | "managed_install" | "dev_build" | "target_unsafe";

/** One line that burst prints on stdout with --json. The text on stderr is for people and has no fixed form. */
export type WireRecord =
  | EventRecord
  | ResultRecord
  | DoneRecord
  | StatusRecord
  | SessionRecord
  | VerdictRecord
  | ReapReportRecord
  | CheckRecord
  | ErrorRecord
  | VersionRecord
  | DemoRecord;

/** What each record holds, for a check at run time. A list has the only words that fit, and a field with a question mark may be missing. */
export const FORMS = {
  "EventRecord": { "time": "string", "event": "EventKind", "lease?": "string", "task?": "string", "profile?": "string", "text?": "string" },
  "ResultRecord": { "event": ["result"], "index?": "count", "lease?": "string", "task?": "string", "profile?": "string", "posture?": "Posture", "outcome": "Outcome", "cleanup": "Cleanup", "exit?": "integer", "verdict?": "VerdictLevel", "patch?": "string", "report?": "string", "skipped?": "string[]", "detail?": "string", "next?": "string" },
  "DoneRecord": { "event": ["done"], "wave": "string", "exit": "ExitCode", "next?": "string" },
  "StatusRecord": { "event": ["status"], "lease": "string", "wave?": "string", "task?": "string", "pool": "string", "account": "Account", "profile": "string", "kind?": ["session"], "posture?": "Posture", "phase": "Phase", "attempt": "count", "created": "string", "updated": "string", "expires": "string", "opened_at?": "string", "remote_id?": "string", "repo?": "string", "outcome": "Outcome", "exit?": "integer", "cleanup": "Cleanup", "evidence?": "Evidence", "detail?": "string", "patch?": "string", "patch_bytes?": "count", "verdict?": "VerdictLevel", "report?": "string", "skipped?": "string[]", "debt": "boolean" },
  "SessionRecord": { "event": ["session"], "lease": "string", "name?": "string", "pool": "string", "account": "Account", "profile": "string", "posture?": "Posture", "phase": "Phase", "created": "string", "updated": "string", "expires": "string", "opened_at?": "string", "remote_id?": "string", "cleanup": "Cleanup", "evidence?": "Evidence", "managed": "boolean", "debt": "boolean", "next?": "string" },
  "VerdictRecord": { "version": "count", "sha256": "string", "bytes": "count", "policy_hash": "string", "files": "VerdictFile[]", "findings": "VerdictFinding[]", "level": "VerdictLevel" },
  "ReapReportRecord": { "time": "string", "busy?": "boolean", "accounts": "ReapAccount[]" },
  "CheckRecord": { "check": "string", "level": "CheckLevel", "detail?": "string", "next?": "string" },
  "ErrorRecord": { "event": ["error"], "exit": "ExitCode", "code": "ErrorCode", "message": "string", "next?": "string" },
  "VersionRecord": { "event": ["version"], "version": "string", "previous?": "string", "latest?": "string", "update_available?": "boolean", "path?": "string", "changed?": "boolean", "durability_warning?": "string", "next?": "string" },
  "DemoRecord": { "event": ["demo"], "step": "DemoStep", "expected?": "boolean", "blocked?": "boolean", "simulated?": "boolean", "cost_usd?": "count", "verdict?": "VerdictLevel", "rule?": "string", "path?": "string", "files?": "string[]", "applied?": "boolean", "ok?": "boolean", "seconds?": "number", "message?": "string", "next?": "string" },
  "Account": { "provider": "string", "account_id": "string" },
  "VerdictFile": { "path": "string", "status": ["A", "M", "D", "T"], "old_mode": "string", "mode": "string", "size": "count" },
  "VerdictFinding": { "level": "VerdictLevel", "rule": "string", "path?": "string", "override?": "boolean" },
  "ReapAccount": { "account": "string", "seen": "count", "kept": "count", "deleted": "count", "pending": "count", "failed": "count", "alerts": "count", "debt?": "count", "list_ok": "boolean", "errors?": "string[]", "items?": "ReapItem[]" },
  "ReapItem": { "action": "ReapAction", "reason": "string", "id?": "string", "lease?": "string" },
  "ExitCode": [0, 1, 2, 3, 4, 130],
  "EventKind": ["exported", "left_out", "waiting", "creating", "uploading", "started", "log", "collecting", "deleting", "finished", "retry", "warning", "alert", "cleanup_failed"],
  "Outcome": ["", "ok", "job_failed", "infra_failed", "canceled", "expired", "lost", "log_overflow", "patch_rejected"],
  "Cleanup": ["none", "pending", "removing", "confirmed", "blocked"],
  "Phase": ["reserved", "creating", "ready", "running", "collecting", "deleting", "deleted", "abandoned"],
  "Evidence": ["provider_confirmed", "op_completed", "not_found_verified", "abandoned_uncreated"],
  "VerdictLevel": ["", "clean", "warn", "reject"],
  "Posture": ["agent_proxy", "agent_login"],
  "CheckLevel": ["ok", "warn", "fail"],
  "ReapAction": ["keep", "delete", "would_delete", "pending", "failed", "alert", "close"],
  "DemoStep": ["secret_scan", "clean_job", "hostile_patch", "done"],
  "ErrorCode": ["unknown_command", "policy_denied", "usage", "config", "export", "not_found", "busy", "failed", "infra", "debt", "interrupted", "internal", "error", "git_missing", "demo_failed", "no_release", "network", "redirect_rejected", "checksum_mismatch", "bad_archive", "managed_install", "dev_build", "target_unsafe"],
} as const;
