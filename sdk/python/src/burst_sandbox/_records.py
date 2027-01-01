# Made from schemas/v1.json by "BURST_UPDATE=1 go test ./internal/app". Don't edit it.

from typing import Final, Literal, NotRequired, TypedDict

# What happened.
EventKind = Literal[
    "exported",
    "left_out",
    "waiting",
    "creating",
    "uploading",
    "started",
    "log",
    "collecting",
    "deleting",
    "finished",
    "retry",
    "warning",
    "alert",
    "cleanup_failed",
]


class EventRecord(TypedDict):
    """One line of progress."""

    time: str
    event: EventKind
    lease: NotRequired[str]
    # Name of the job.
    task: NotRequired[str]
    profile: NotRequired[str]
    # Job output for the kind log, else a note for a person.
    text: NotRequired[str]


# Whose logins the sandbox could use. Missing for a strict one, which holds none.
Posture = Literal[
    "agent_proxy",
    "agent_login",
]

# How the work ended. Empty means not yet.
Outcome = Literal[
    "",
    "ok",
    "job_failed",
    "infra_failed",
    "canceled",
    "expired",
    "lost",
    "log_overflow",
    "patch_rejected",
]

# How the deletion stands.
Cleanup = Literal[
    "none",
    "pending",
    "removing",
    "confirmed",
    "blocked",
]

# How a review ended. Empty means that there was none.
VerdictLevel = Literal[
    "",
    "clean",
    "warn",
    "reject",
]


class ResultRecord(TypedDict):
    """How one job ended, and whether its sandbox is gone."""

    event: Literal["result"]
    # Place of the job in the wave, from 0. Results come as the jobs end, in any order. Missing after collect.
    index: NotRequired[int]
    # Missing when the job never got a sandbox.
    lease: NotRequired[str]
    # Name of the job.
    task: NotRequired[str]
    profile: NotRequired[str]
    posture: NotRequired[Posture]
    outcome: Outcome
    cleanup: Cleanup
    # Exit code of the job itself.
    exit: NotRequired[int]
    verdict: NotRequired[VerdictLevel]
    # SHA-256 of the returned patch.
    patch: NotRequired[str]
    # Directory of the reports inside the lease.
    report: NotRequired[str]
    # Paths that are not in the patch.
    skipped: NotRequired[list[str]]
    detail: NotRequired[str]
    # A burst command that goes on from here. It is free and changes no working tree.
    next: NotRequired[str]


# Exit code of the burst process.
ExitCode = Literal[
    0,
    1,
    2,
    3,
    4,
    130,
]


class DoneRecord(TypedDict):
    """The last record of run, wave and collect."""

    event: Literal["done"]
    wave: str
    # Exit code of the process.
    exit: ExitCode
    # A burst command that helps. It never starts a job.
    next: NotRequired[str]



class Account(TypedDict):
    """One account at one cloud."""

    provider: str
    account_id: str


# Where a lease is in its life.
Phase = Literal[
    "reserved",
    "creating",
    "ready",
    "running",
    "collecting",
    "deleting",
    "deleted",
    "abandoned",
]

# Why a deletion counts as confirmed.
Evidence = Literal[
    "provider_confirmed",
    "op_completed",
    "not_found_verified",
    "abandoned_uncreated",
]


class StatusRecord(TypedDict):
    """One lease of this machine."""

    event: Literal["status"]
    lease: str
    wave: NotRequired[str]
    # Name of the job.
    task: NotRequired[str]
    pool: str
    account: Account
    profile: str
    # Only a session has it. A job has none.
    kind: NotRequired[Literal["session"]]
    posture: NotRequired[Posture]
    phase: Phase
    attempt: int
    created: str
    updated: str
    expires: str
    # When burst up handed the session to its user. Missing until then.
    opened_at: NotRequired[str]
    # ID of the sandbox at the cloud.
    remote_id: NotRequired[str]
    # Working tree that the job started from.
    repo: NotRequired[str]
    outcome: Outcome
    # Exit code of the job itself.
    exit: NotRequired[int]
    cleanup: Cleanup
    evidence: NotRequired[Evidence]
    detail: NotRequired[str]
    # SHA-256 of the returned patch.
    patch: NotRequired[str]
    patch_bytes: NotRequired[int]
    verdict: NotRequired[VerdictLevel]
    # Directory of the reports inside the lease.
    report: NotRequired[str]
    # Paths that are not in the patch.
    skipped: NotRequired[list[str]]
    # A sandbox may still exist that nobody wants any more. An open session is none.
    debt: bool



class SessionRecord(TypedDict):
    """One session, from up, ls and down."""

    event: Literal["session"]
    lease: str
    # Name that up gave it, for down.
    name: NotRequired[str]
    pool: str
    account: Account
    profile: str
    posture: NotRequired[Posture]
    phase: Phase
    created: str
    updated: str
    # When the sandbox ends at the latest.
    expires: str
    # When burst up handed the session to its user. Missing until then.
    opened_at: NotRequired[str]
    # ID of the sandbox at the cloud.
    remote_id: NotRequired[str]
    cleanup: Cleanup
    evidence: NotRequired[Evidence]
    # It is open, and its time isn't over.
    managed: bool
    # A sandbox may still exist that nobody wants any more.
    debt: bool
    # A burst command that ends the session.
    next: NotRequired[str]



class VerdictFile(TypedDict):
    """One changed path."""

    path: str
    # A, M, D or T.
    status: Literal["A", "M", "D", "T"]
    old_mode: str
    mode: str
    size: int



class VerdictFinding(TypedDict):
    """One reason for the level of a verdict."""

    level: VerdictLevel
    rule: str
    path: NotRequired[str]
    # The flag --allow-path can open this refusal.
    override: NotRequired[bool]



class VerdictRecord(TypedDict):
    """The review of a patch, from apply."""

    version: int
    sha256: str
    bytes: int
    policy_hash: str
    files: list[VerdictFile]
    findings: list[VerdictFinding]
    level: VerdictLevel


# What a sweep decided.
ReapAction = Literal[
    "keep",
    "delete",
    "would_delete",
    "pending",
    "failed",
    "alert",
    "close",
]


class ReapItem(TypedDict):
    """One decision about one sandbox or lease."""

    action: ReapAction
    reason: str
    # ID of the sandbox at the cloud.
    id: NotRequired[str]
    lease: NotRequired[str]



class ReapAccount(TypedDict):
    """The sweep of one account."""

    account: str
    seen: int
    kept: int
    # Confirmed by the cloud.
    deleted: int
    # Asked for or due, but not confirmed.
    pending: int
    failed: int
    alerts: int
    # Open leases and receipts whose sandbox belongs to another one now.
    debt: NotRequired[int]
    # The list of the cloud was complete.
    list_ok: bool
    errors: NotRequired[list[str]]
    items: NotRequired[list[ReapItem]]



class ReapReportRecord(TypedDict):
    """One sweep over every account, from reap."""

    time: str
    # Another sweep is running.
    busy: NotRequired[bool]
    accounts: list[ReapAccount]


# How a check of the doctor ended.
CheckLevel = Literal[
    "ok",
    "warn",
    "fail",
]


class CheckRecord(TypedDict):
    """One line of the doctor."""

    check: str
    level: CheckLevel
    detail: NotRequired[str]
    # A burst command that helps. It never starts a job.
    next: NotRequired[str]


# What kind of problem ended the command.
ErrorCode = Literal[
    "unknown_command",
    "policy_denied",
    "usage",
    "config",
    "export",
    "not_found",
    "busy",
    "failed",
    "infra",
    "debt",
    "interrupted",
    "internal",
    "error",
    "git_missing",
    "demo_failed",
    "no_release",
    "network",
    "redirect_rejected",
    "checksum_mismatch",
    "bad_archive",
    "managed_install",
    "dev_build",
    "target_unsafe",
]


class ErrorRecord(TypedDict):
    """Why a command failed. It is the last record, or the one before done."""

    event: Literal["error"]
    # Exit code of the process.
    exit: ExitCode
    code: ErrorCode
    # One line of at most 500 bytes.
    message: str
    # A command that helps, of burst or of the package manager that owns this binary. It never starts a job.
    next: NotRequired[str]



class VersionRecord(TypedDict):
    """The only record of version and upgrade, unless they fail."""

    event: Literal["version"]
    # What is installed when the command ends.
    version: str
    # What was installed before upgrade.
    previous: NotRequired[str]
    # The latest release.
    latest: NotRequired[str]
    # There is a newer release than this one.
    update_available: NotRequired[bool]
    # The binary that upgrade looked at.
    path: NotRequired[str]
    # The binary was replaced.
    changed: NotRequired[bool]
    # The new binary is in place, but a power cut could undo that.
    durability_warning: NotRequired[str]
    # The command that gets the latest release.
    next: NotRequired[str]


# A step of the demo.
DemoStep = Literal[
    "secret_scan",
    "clean_job",
    "hostile_patch",
    "done",
]


class DemoRecord(TypedDict):
    """One step of the demo. They all come at the end, once it has worked and cleaned up."""

    event: Literal["demo"]
    step: DemoStep
    # The refusal is what the demo wants to show.
    expected: NotRequired[bool]
    # The scan stopped the upload.
    blocked: NotRequired[bool]
    # No sandbox was there.
    simulated: NotRequired[bool]
    cost_usd: NotRequired[int]
    verdict: NotRequired[VerdictLevel]
    rule: NotRequired[str]
    path: NotRequired[str]
    files: NotRequired[list[str]]
    # The patch changed the tree of the demo.
    applied: NotRequired[bool]
    # Every step went as expected.
    ok: NotRequired[bool]
    seconds: NotRequired[float]
    message: NotRequired[str]
    # A burst command that goes on from here. It never starts a job.
    next: NotRequired[str]



class JobInput(TypedDict):
    """One line for wave --jobs. It has either argv or command."""

    name: NotRequired[str]
    argv: NotRequired[list[str]]
    # A bash line.
    command: NotRequired[str]
    # A bash line that runs first.
    setup: NotRequired[str]
    # A duration such as 45m.
    timeout: NotRequired[str]
    reports: NotRequired[list[str]]
    no_patch: NotRequired[bool]


# One line that burst prints on stdout with --json. The text on stderr is for people and has no fixed form.
WireRecord = (
    EventRecord
    | ResultRecord
    | DoneRecord
    | StatusRecord
    | SessionRecord
    | VerdictRecord
    | ReapReportRecord
    | CheckRecord
    | ErrorRecord
    | VersionRecord
    | DemoRecord
)

# What each record holds, for a check at run time. A list has the only words that fit, and a field with a question mark may be missing.
FORMS: Final[dict[str, object]] = {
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
}
