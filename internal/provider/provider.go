// Package provider owns the one polymorphic Seam of burst.
//
// The Provider Interface has nine methods. Four cloud Adapters and one test
// Fake satisfy it. The Interface has no env, secret, resume, fork, pause or
// snapshot method, so a caller can't inject a secret or reuse a machine.
//
// Create sends one request, never a second one, and returns at once. The caller
// stores the returned IDs, then polls Inspect. Inspect never runs a command and
// never wakes a sandbox. An error next to PhaseFailed means that the operation
// itself failed for good, so asking again about it is useless.
//
// A context can carry a check, see WithHalt. An Adapter asks it before each
// request that is no cleanup, also after a long wait for its turn.
//
// List ends without an error only when the cloud says that no page is missing.
//
// Delete is idempotent: a sandbox that is already gone is a success. PhaseGone
// needs proof of the deletion. A sandbox that stopped or sleeps still exists.
//
// Inspect and Delete return the ID that the reply names, also a wrong or an empty
// one. An answer about another sandbox proves nothing, so the caller compares. A
// reply about a deletion or an operation needs the exact ID, or it is an error. So is one
// that names another operation, or one that deletes no sandbox.
//
// Every enumeration has a safe zero value: a forgotten field means "uncertain",
// "terminal", "no backstop", "unknown phase" or "no size".
package provider

import (
	"context"
	"io"
	"iter"
	"time"
)

// AccountKey names one billing and quota scope. Several profiles may share it.
type AccountKey struct {
	Provider  string `json:"provider"`   // heaven, boat, instabox, agent37 or fake
	AccountID string `json:"account_id"` // project, org or workspace ID
}

// String returns "provider/account".
func (k AccountKey) String() string { return k.Provider + "/" + k.AccountID }

// Backstop says what the cloud does on its own when every controller is gone.
type Backstop uint8

const (
	BackstopNone       Backstop = iota // no native cutoff claimed
	BackstopIdleOnly                   // sleeps when idle, deleted later (Agent37)
	BackstopHardStop                   // wall-clock stop, the shell stays until reap (Heaven, Boat)
	BackstopHardDelete                 // wall-clock delete in any state (InstaBox)
)

// String implements fmt.Stringer.
func (b Backstop) String() string {
	switch b {
	case BackstopIdleOnly:
		return "idle_only"
	case BackstopHardStop:
		return "hard_stop"
	case BackstopHardDelete:
		return "hard_delete"
	}
	return "none"
}

// Phase is the state of one sandbox.
type Phase uint8

const (
	PhaseUnknown  Phase = iota // never authorizes work or deletion
	PhasePending               // queued, creating or booting
	PhaseReady                 // usable, identity and isolation verified
	PhaseInactive              // stopped, paused, archived or sleeping
	PhaseFailed                // terminal boot or provider failure
	PhaseRemoving              // delete accepted, not finished
	PhaseGone                  // confirmed deleted
)

// String implements fmt.Stringer.
func (p Phase) String() string {
	switch p {
	case PhasePending:
		return "pending"
	case PhaseReady:
		return "ready"
	case PhaseInactive:
		return "inactive"
	case PhaseFailed:
		return "failed"
	case PhaseRemoving:
		return "removing"
	case PhaseGone:
		return "gone"
	}
	return "unknown"
}

// Size is a machine size that means the same on every cloud.
type Size uint8

const (
	SizeUnset  Size = iota // invalid, refused at validation
	SizeSmall              // 2 vCPU, 4 GiB
	SizeMedium             // 4 vCPU, 8 GiB
	SizeLarge              // 8 vCPU, 16 GiB (32 GiB on Agent37)
)

// String implements fmt.Stringer.
func (s Size) String() string {
	switch s {
	case SizeSmall:
		return "small"
	case SizeMedium:
		return "medium"
	case SizeLarge:
		return "large"
	}
	return "unset"
}

// ParseSize reads s, m, l or the full names.
func ParseSize(s string) (Size, bool) {
	switch s {
	case "s", "small":
		return SizeSmall, true
	case "m", "medium":
		return SizeMedium, true
	case "l", "large":
		return SizeLarge, true
	}
	return SizeUnset, false
}

// Traits are the fixed facts of one Adapter instance.
type Traits struct {
	Provider       string
	Account        AccountKey
	MaxTTL         time.Duration // longest TTL that the native backstop can honor
	Backstop       Backstop
	MaxSourceBytes int64 // ceiling for the compressed source
	RunsAsRoot     bool  // guest drops privileges when the shell is root
	AwakeMiB       int64 // awake RAM of one sandbox
}

// AccountInfo is what Preflight learned about the account.
type AccountInfo struct {
	Account        AccountKey  `json:"account"`
	VerifiedID     string      `json:"verified_id,omitempty"`
	Plan           string      `json:"plan,omitempty"`
	PaidPlan       bool        `json:"paid_plan"`
	MemoryLimitMiB int64       `json:"memory_limit_mib,omitempty"`
	AutoTopUp      bool        `json:"auto_top_up,omitempty"`
	PastDue        bool        `json:"past_due,omitempty"`
	Starts         StartLimits `json:"starts,omitzero"`
	SnapshotSize   Size        `json:"-"`
	Features       []string    `json:"features,omitempty"`
	Balance        []string    `json:"balance,omitempty"` // money and hours left, ready to print
	Warnings       []string    `json:"warnings,omitempty"`
}

// StartLimits are the rolling start windows of a plan. A limit of zero means that
// the cloud publishes none.
type StartLimits struct {
	PerMinute int `json:"per_minute,omitempty"`
	PerHour   int `json:"per_hour,omitempty"`
	PerDay    int `json:"per_day,omitempty"`

	// Starts that the cloud counts right now, from every host.
	UsedMinute int `json:"used_minute,omitempty"`
	UsedHour   int `json:"used_hour,omitempty"`
	UsedDay    int `json:"used_day,omitempty"`
}

// Spec is one create request.
type Spec struct {
	Owner   Owner
	Attempt int // Idempotency-Key is "<lease>-<attempt>"
	Size    Size
	TTL     time.Duration // frozen at admission
}

// Ref points at one remote sandbox.
type Ref struct {
	ID       string // immutable provider ID, never a name
	CreateOp string // pending create run or operation
	DeleteOp string // pending delete operation
	WorkDir  string // absolute private work directory

	// NotAfter is the last moment to send a command or a file, checked when the
	// request leaves and not when it is queued. Zero means no limit.
	NotAfter time.Time
}

// Observation is one look at a sandbox. Owner comes from the provider's own
// metadata and is never copied from a Spec.
type Observation struct {
	Ref       Ref
	Phase     Phase
	Owner     Owner
	Created   time.Time
	Cutoff    time.Time // earliest native stop or delete, if reported
	Unhealthy bool
	Reason    string
}

// Sandbox is one row of List. Owner stays zero when the labels are malformed.
type Sandbox struct {
	ID        string
	Owner     Owner
	RawLabels map[string]string
	Created   time.Time
	Phase     Phase
	Unhealthy bool
	Reason    string
}

// Command is one short script. CallID is reused only for a transport retry of
// the same call. Every new logical call gets a new one.
type Command struct {
	CallID  string
	Script  string
	Timeout time.Duration
}

// ExecResult is the outcome of one Command. Exit means something only when
// Completed is true.
type ExecResult struct {
	Completed bool
	Exit      int
	Stdout    []byte // complete, at most MaxExecOutput
	Stderr    []byte // tail, at most 8 KiB
}

const (
	// MaxExecTimeout caps one Command.
	MaxExecTimeout = 90 * time.Second
	// MaxExecOutput caps the stdout of one Command.
	MaxExecOutput = 448 << 10
	// MaxCommandBytes stays below the 128 KiB argument limit of Linux, even
	// after shell quoting.
	MaxCommandBytes = 112 << 10
	// MaxStderr caps the diagnostic tail.
	MaxStderr = 8 << 10
)

// Provider is the Seam between burst and a sandbox cloud. The package comment
// holds the rules that every Adapter keeps.
type Provider interface {
	Traits() Traits
	Preflight(ctx context.Context) (AccountInfo, error)
	Create(ctx context.Context, spec Spec) (Observation, error)
	Inspect(ctx context.Context, ref Ref) (Observation, error)
	List(ctx context.Context, pool string) iter.Seq2[Sandbox, error]
	Exec(ctx context.Context, ref Ref, cmd Command) (ExecResult, error)
	Put(ctx context.Context, ref Ref, path string, r io.ReaderAt, size int64) error
	Get(ctx context.Context, ref Ref, path string, w io.Writer, limit int64) (int64, error)
	Delete(ctx context.Context, ref Ref, deleteKey string) (Observation, error)
}
