package lease

import (
	"time"

	"github.com/serhii12/burst/internal/provider"
)

const (
	ErrTransition = Error("phase change not allowed")
	ErrNotFound   = Error("lease not found on this machine")
	ErrBusy       = Error("lease is held by a running burst process")
	ErrNameTaken  = Error("another open session has this name")
)

type Error string

func (e Error) Error() string { return string(e) }

type Kind string

const (
	KindJob     Kind = ""
	KindSession Kind = "session"
)

type Lease struct {
	Version int                 `json:"version"`
	ID      string              `json:"id"`
	Wave    string              `json:"wave,omitempty"`
	Name    string              `json:"name,omitempty"`
	Index   *int                `json:"index,omitempty"`
	Pool    string              `json:"pool"`
	Account provider.AccountKey `json:"account"`
	Profile string              `json:"profile"`
	Kind    Kind                `json:"kind,omitempty"`

	Phase     Phase     `json:"phase"`
	Attempt   int       `json:"attempt"`
	CreateKey string    `json:"create_key,omitempty"`
	Created   time.Time `json:"created"`
	Updated   time.Time `json:"updated"`
	Expires   time.Time `json:"expires"`
	OpenedAt  time.Time `json:"opened_at,omitzero"`
	AwakeMiB  int64     `json:"awake_mib,omitempty"`

	Posture   provider.Posture `json:"posture,omitempty"`
	Size      provider.Size    `json:"size,omitempty"`
	TimeoutNS int64            `json:"timeout_ns,omitempty"`
	RunUntil  time.Time        `json:"run_until,omitzero"`
	StartAck  bool             `json:"start_ack,omitempty"`

	RemoteID string `json:"remote_id,omitempty"`
	// Named is when this host first knew RemoteID, so the cloud had surely counted
	// the start by then.
	Named time.Time `json:"named,omitzero"`
	// Looked is when a reaper last asked for a sandbox that its scan didn't show, so
	// that one without an answer can't take the turn of the others.
	Looked    time.Time `json:"looked,omitzero"`
	CreateOp  string    `json:"create_op,omitempty"`
	DeleteOp  string    `json:"delete_op,omitempty"`
	WorkDir   string    `json:"work_dir,omitempty"`
	GuestUser string    `json:"guest_user,omitempty"`
	LogOffset int64     `json:"log_offset"`
	MaxLog    int64     `json:"max_log,omitempty"`
	MaxReport int64     `json:"max_report,omitempty"`

	NoPatch     bool     `json:"no_patch,omitempty"`
	NeedPatch   bool     `json:"need_patch,omitempty"`
	AllowBinary bool     `json:"allow_binary,omitempty"`
	Reports     []string `json:"reports,omitempty"`
	Repo        string   `json:"repo,omitempty"`

	Outcome  Outcome  `json:"outcome"`
	Exit     *int     `json:"exit,omitempty"`
	Cleanup  Cleanup  `json:"cleanup"`
	Evidence Evidence `json:"evidence,omitempty"`
	Detail   string   `json:"detail,omitempty"`

	PatchSHA   string   `json:"patch_sha,omitempty"`
	PatchBytes int64    `json:"patch_bytes,omitempty"`
	Skipped    []string `json:"skipped,omitempty"`
	Verdict    string   `json:"verdict,omitempty"`
	Report     bool     `json:"report,omitempty"`
	// Unreviewed is set after work that went well, until a review of its patch has ended.
	// Then, and only then, a later review may turn the outcome back to ok.
	Unreviewed bool `json:"unreviewed,omitempty"`
}

// CommandMargin is the time before the expiry in which no command may leave.
// On some clouds a late one would wake a sandbox that already sleeps.
const CommandMargin = 30 * time.Second

func (l Lease) Ref() provider.Ref {
	return provider.Ref{ID: l.RemoteID, CreateOp: l.CreateOp, DeleteOp: l.DeleteOp, WorkDir: l.WorkDir, NotAfter: l.Expires.Add(-CommandMargin)}
}

func (l Lease) Debt() bool {
	return !l.Phase.Terminal() && l.Phase != Reserved
}

func (l Lease) Managed(now time.Time) bool {
	return l.Kind == KindSession && l.Phase == Ready && !l.OpenedAt.IsZero() && now.Before(l.Expires)
}

func (l Lease) CleanupDebt(now time.Time) bool { return l.Debt() && !l.Managed(now) }
