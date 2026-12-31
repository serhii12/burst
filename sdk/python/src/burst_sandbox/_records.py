# Made from schemas/v1.json by "BURST_UPDATE=1 go test ./internal/app". Don't edit it.

from typing import Final, Literal, NotRequired, TypedDict

# What happened.
EventKind = Literal[
    "exported",
    "left_out",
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
    # Missing when the job never got a sandbox.
    lease: NotRequired[str]
    # Name of the job.
    task: NotRequired[str]
    profile: NotRequired[str]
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
    phase: Phase
    attempt: int
    created: str
    updated: str
    expires: str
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
    # A sandbox may still exist.
    debt: bool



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
]


class ErrorRecord(TypedDict):
    """Why a command failed. It is the last record, or the one before done."""

    event: Literal["error"]
    # Exit code of the process.
    exit: ExitCode
    code: ErrorCode
    # One line of at most 500 bytes.
    message: str
    # A burst command that helps. It never starts a job.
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
    | VerdictRecord
    | ReapReportRecord
    | CheckRecord
    | ErrorRecord
)

# The fields that each record always has.
REQUIRED: Final[dict[str, tuple[str, ...]]] = {
    "EventRecord": ("time", "event"),
    "ResultRecord": ("event", "outcome", "cleanup"),
    "DoneRecord": ("event", "wave", "exit"),
    "StatusRecord": ("event", "lease", "pool", "account", "profile", "phase", "attempt", "created", "updated", "expires", "outcome", "cleanup", "debt"),
    "VerdictRecord": ("version", "sha256", "bytes", "policy_hash", "files", "findings", "level"),
    "ReapReportRecord": ("time", "accounts"),
    "CheckRecord": ("check", "level"),
    "ErrorRecord": ("event", "exit", "code", "message"),
}
