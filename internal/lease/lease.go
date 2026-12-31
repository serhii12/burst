// Package lease is the Module that remembers every sandbox burst has asked for.
//
// Its Interface is a phase machine and a Store. Its Implementation keeps one
// atomic JSON file and one kernel lock per lease, plus one durable quota file
// per cloud account. A lease reaches the disk before the side effect that it
// describes, so a crash at any point leaves enough to clean up.
package lease

import (
	"time"

	"github.com/serhii12/burst/internal/provider"
)

// Reasons of this Module that callers test for.
const (
	ErrTransition = Error("phase change not allowed")
	ErrNotFound   = Error("lease not found on this machine")
	ErrBusy       = Error("lease is held by a running burst process")
)

// Error is a constant error, so that nobody can replace it at run time.
type Error string

// Error implements error.
func (e Error) Error() string { return string(e) }

// Lease is one sandbox and one job. It holds no secret.
type Lease struct {
	Version int                 `json:"version"`
	ID      string              `json:"id"`
	Wave    string              `json:"wave,omitempty"`
	Name    string              `json:"name,omitempty"`
	Pool    string              `json:"pool"`
	Account provider.AccountKey `json:"account"`
	Profile string              `json:"profile"`

	Phase     Phase     `json:"phase"`
	Attempt   int       `json:"attempt"`
	CreateKey string    `json:"create_key,omitempty"`
	Created   time.Time `json:"created"`
	Updated   time.Time `json:"updated"`
	Expires   time.Time `json:"expires"`
	AwakeMiB  int64     `json:"awake_mib,omitempty"`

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

// Ref returns the remote handle of l.
func (l Lease) Ref() provider.Ref {
	return provider.Ref{ID: l.RemoteID, CreateOp: l.CreateOp, DeleteOp: l.DeleteOp, WorkDir: l.WorkDir, NotAfter: l.Expires.Add(-CommandMargin)}
}

// Debt reports whether a sandbox may still exist because of l.
func (l Lease) Debt() bool {
	return !l.Phase.Terminal() && l.Phase != Reserved
}
