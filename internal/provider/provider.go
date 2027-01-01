package provider

import (
	"context"
	"fmt"
	"io"
	"iter"
	"time"
)

type AccountKey struct {
	Provider  string `json:"provider"`
	AccountID string `json:"account_id"`
}

func (k AccountKey) String() string { return k.Provider + "/" + k.AccountID }

// The zero value of every enumeration here is the safe one, so a forgotten field allows nothing.
type Backstop uint8

const (
	BackstopNone Backstop = iota
	BackstopIdleOnly
	BackstopHardStop
	BackstopHardDelete
)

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

type Phase uint8

const (
	PhaseUnknown Phase = iota
	PhasePending
	PhaseReady
	PhaseInactive
	PhaseFailed
	PhaseRemoving
	PhaseGone
)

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

type Size uint8

const (
	SizeUnset Size = iota
	SizeSmall
	SizeMedium
	SizeLarge
)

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

// Posture says whose credentials a sandbox may hold. A strict one holds none.
type Posture uint8

const (
	PostureStrict Posture = iota
	PostureAgentProxy
	PostureAgentLogin
)

func (p Posture) String() string {
	switch p {
	case PostureAgentProxy:
		return "agent_proxy"
	case PostureAgentLogin:
		return "agent_login"
	}
	return ""
}

func ParsePosture(s string) (Posture, bool) {
	switch s {
	case "":
		return PostureStrict, true
	case "agent_proxy":
		return PostureAgentProxy, true
	case "agent_login":
		return PostureAgentLogin, true
	}
	return PostureStrict, false
}

func (p Posture) MarshalText() ([]byte, error) {
	if p > PostureAgentLogin {
		return nil, fmt.Errorf("posture %d is unknown", uint8(p))
	}
	return []byte(p.String()), nil
}

func (p *Posture) UnmarshalText(text []byte) error {
	got, ok := ParsePosture(string(text))
	if !ok {
		return fmt.Errorf("posture %q is unknown", SafeCode(string(text)))
	}
	*p = got
	return nil
}

// SecretGitHub in Traits.Secrets allows the GitHub login of the user next to the ones for agents.
const SecretGitHub = "GH_TOKEN"

type Traits struct {
	Provider       string
	Account        AccountKey
	MaxTTL         time.Duration
	Backstop       Backstop
	MaxSourceBytes int64
	RunsAsRoot     bool
	AwakeMiB       int64
	Posture        Posture
	Secrets        []string
}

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
	Balance        []string    `json:"balance,omitempty"`
	Warnings       []string    `json:"warnings,omitempty"`
}

type StartLimits struct {
	PerMinute int `json:"per_minute,omitempty"`
	PerHour   int `json:"per_hour,omitempty"`
	PerDay    int `json:"per_day,omitempty"`

	UsedMinute int `json:"used_minute,omitempty"`
	UsedHour   int `json:"used_hour,omitempty"`
	UsedDay    int `json:"used_day,omitempty"`
}

type Spec struct {
	Owner   Owner
	Attempt int
	Size    Size
	TTL     time.Duration
}

type Ref struct {
	ID       string
	CreateOp string
	DeleteOp string
	WorkDir  string

	// NotAfter is the last moment to send a command or a file, checked when the
	// request leaves and not when it is queued. Zero means no limit.
	NotAfter time.Time
}

// Owner comes from the metadata of the provider and is never copied from a Spec.
type Observation struct {
	Ref       Ref
	Phase     Phase
	Owner     Owner
	Created   time.Time
	Cutoff    time.Time
	Unhealthy bool
	Reason    string
}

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

// Exit means something only when Completed is true.
type ExecResult struct {
	Completed bool
	Exit      int
	Stdout    []byte
	Stderr    []byte
}

const (
	MaxExecTimeout = 90 * time.Second
	MaxExecOutput  = 448 << 10
	// MaxCommandBytes stays below the 128 KiB argument limit of Linux, even
	// after shell quoting.
	MaxCommandBytes = 112 << 10
	MaxStderr       = 8 << 10
)

type Provider interface {
	Traits() Traits
	Preflight(ctx context.Context) (AccountInfo, error)
	// Create sends one request, never a second one. The caller stores the returned IDs, then polls
	// Inspect.
	Create(ctx context.Context, spec Spec) (Observation, error)
	// Inspect never wakes a sandbox. PhaseGone needs proof, and an error next to PhaseFailed is for
	// good. An answer can name another ID, which proves nothing, so the caller compares.
	Inspect(ctx context.Context, ref Ref) (Observation, error)
	// List ends without an error only when the cloud says that no page is missing.
	List(ctx context.Context, pool string) iter.Seq2[Sandbox, error]
	Exec(ctx context.Context, ref Ref, cmd Command) (ExecResult, error)
	Put(ctx context.Context, ref Ref, path string, r io.ReaderAt, size int64) error
	Get(ctx context.Context, ref Ref, path string, w io.Writer, limit int64) (int64, error)
	// Delete is idempotent: a sandbox that is already gone is a success. A reply about another
	// operation, or one that deletes no sandbox, is an error.
	Delete(ctx context.Context, ref Ref, deleteKey string) (Observation, error)
}
