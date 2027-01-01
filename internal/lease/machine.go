package lease

import (
	"cmp"
	"fmt"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

type Phase string

const (
	Reserved   Phase = "reserved"
	Creating   Phase = "creating"
	Ready      Phase = "ready"
	Running    Phase = "running"
	Collecting Phase = "collecting"
	Deleting   Phase = "deleting"
	Deleted    Phase = "deleted"
	Abandoned  Phase = "abandoned"
)

func (p Phase) Terminal() bool { return p == Deleted || p == Abandoned }

type Outcome string

const (
	OutcomeNone          Outcome = ""
	OutcomeOK            Outcome = "ok"
	OutcomeJobFailed     Outcome = "job_failed"
	OutcomeInfraFailed   Outcome = "infra_failed"
	OutcomeCanceled      Outcome = "canceled"
	OutcomeExpired       Outcome = "expired"
	OutcomeLost          Outcome = "lost"
	OutcomeLogOverflow   Outcome = "log_overflow"
	OutcomePatchRejected Outcome = "patch_rejected"
)

type Cleanup string

const (
	CleanupNone      Cleanup = "none"
	CleanupPending   Cleanup = "pending"
	CleanupRemoving  Cleanup = "removing"
	CleanupConfirmed Cleanup = "confirmed"
	CleanupBlocked   Cleanup = "blocked"
)

type Evidence string

const (
	EvidenceProvider    Evidence = "provider_confirmed"
	EvidenceOperation   Evidence = "op_completed"
	EvidenceNotFound    Evidence = "not_found_verified"
	EvidenceNeverExists Evidence = "abandoned_uncreated"
)

func Next(from, to Phase) error {
	ok := false
	switch from {
	case Reserved:
		ok = to == Creating || to == Abandoned
	case Creating:
		ok = to == Ready || to == Abandoned || to == Deleting
	case Ready:
		ok = to == Running || to == Deleting
	case Running:
		ok = to == Collecting || to == Deleting
	case Collecting:
		ok = to == Deleting
	case Deleting:
		ok = to == Deleted
	}
	if !ok {
		return fmt.Errorf("%w: %q to %q", ErrTransition, from, to)
	}
	return nil
}

func (l Lease) enter(to Phase) (Lease, error) {
	if err := Next(l.Phase, to); err != nil {
		return l, err
	}
	l.Phase = to
	switch to {
	case Creating, Ready, Running, Collecting, Deleting:
		l.Cleanup = CleanupPending
	case Deleted:
		l.Cleanup = CleanupConfirmed
	case Abandoned:
		l.Cleanup, l.Evidence = CleanupConfirmed, EvidenceNeverExists
	}
	return l, nil
}

type Event interface {
	step(l Lease) (Lease, error)
}

func Step(l Lease, ev Event) (Lease, error) {
	next, err := ev.step(l)
	if err == nil {
		err = next.Validate()
	}
	if err == nil && next.Kind != l.Kind {
		err = misfit(l, "the kind can't change")
	}
	if err != nil {
		return l, err
	}
	return next, nil
}

func misfit(l Lease, format string, args ...any) error {
	return fmt.Errorf("%w: in phase %q, %s", ErrTransition, l.Phase, fmt.Sprintf(format, args...))
}

type Work struct {
	Outcome    Outcome
	Exit       *int
	Detail     string
	Unreviewed bool
}

func (l Lease) Work() Work { return Work{l.Outcome, l.Exit, l.Detail, l.Unreviewed} }

func (l Lease) with(w Work) Lease {
	if w.Outcome != OutcomeNone {
		l.Outcome, l.Exit, l.Detail, l.Unreviewed = w.Outcome, w.Exit, w.Detail, w.Unreviewed
	}
	return l
}

// guarded refuses good work whose patch has no verdict yet, so that a crash before the end of
// the review can't leave an accepted patch behind.
func (l Lease) guarded() Lease {
	if l.PatchSHA != "" && l.Verdict == "" && l.Outcome == OutcomeOK {
		l.Outcome, l.Detail, l.Unreviewed = OutcomePatchRejected, "the review of the patch never ended", true
	}
	return l
}

type CreateBegins struct {
	Attempt int
	Key     string
}

func (e CreateBegins) step(l Lease) (Lease, error) {
	l, err := l.enter(Creating)
	l.Attempt, l.CreateKey = e.Attempt, e.Key
	return l, err
}

// A lease never changes its sandbox, because it would forget the first one.
type RemoteNamed struct {
	ID       string
	CreateOp string
}

func (e RemoteNamed) step(l Lease) (Lease, error) {
	switch {
	case !l.Debt():
		return l, misfit(l, "there is no sandbox to name")
	case l.RemoteID != "" && e.ID != "" && e.ID != l.RemoteID:
		return l, misfit(l, "it has another sandbox already")
	case e.CreateOp != "" && l.Phase != Creating:
		return l, misfit(l, "no create is running")
	}
	if e.ID != "" {
		l.RemoteID = e.ID
	}
	if e.CreateOp != "" {
		l.CreateOp = e.CreateOp
	}
	return l, nil
}

type BootEnds struct{ WorkDir string }

func (e BootEnds) step(l Lease) (Lease, error) {
	l, err := l.enter(Ready)
	l.WorkDir, l.CreateOp = e.WorkDir, ""
	return l, err
}

type SessionOpened struct{ At time.Time }

func (e SessionOpened) step(l Lease) (Lease, error) {
	switch {
	case l.Kind != KindSession || l.Phase != Ready:
		return l, misfit(l, "there is no session to open")
	case !l.OpenedAt.IsZero():
		return l, misfit(l, "the session is open already")
	case l.RemoteID == "" || l.WorkDir == "" || l.Outcome != OutcomeNone || l.DeleteOp != "":
		return l, misfit(l, "the session isn't ready for its user")
	case e.At.IsZero() || e.At.Location() != time.UTC:
		return l, misfit(l, "the session needs the time in UTC")
	}
	l.OpenedAt = e.At.Round(0)
	return l, nil
}

type JobBegins struct {
	MaxLog int64
	Until  time.Time
}

func (e JobBegins) step(l Lease) (Lease, error) {
	l, err := l.enter(Running)
	l.MaxLog, l.RunUntil = e.MaxLog, e.Until.UTC().Round(0)
	return l, err
}

type StartConfirmed struct{}

func (StartConfirmed) step(l Lease) (Lease, error) {
	if l.Phase != Running {
		return l, misfit(l, "no job is starting")
	}
	l.StartAck = true
	return l, nil
}

type JobEnds struct{ Work Work }

func (e JobEnds) step(l Lease) (Lease, error) {
	if e.Work.Outcome == OutcomeNone {
		return l, misfit(l, "the end of the job has no outcome")
	}
	l, err := l.enter(Collecting)
	return l.with(e.Work), err
}

// The verdict on another patch says nothing about this one, and without a verdict good work isn't
// ok yet.
type PatchReceived struct {
	SHA256 string
	Bytes  int64
	Work   Work
}

func (e PatchReceived) step(l Lease) (Lease, error) {
	if l.Phase != Collecting {
		return l, misfit(l, "no patch is expected")
	}
	if l.PatchSHA != e.SHA256 {
		l.Verdict = ""
	}
	l.PatchSHA, l.PatchBytes = e.SHA256, e.Bytes
	return l.with(e.Work).guarded(), nil
}

type OutcomeKnown struct{ Work Work }

func (e OutcomeKnown) step(l Lease) (Lease, error) {
	if l.Phase.Terminal() && l.Outcome != OutcomeNone {
		return l, misfit(l, "the outcome is final")
	}
	return l.with(e.Work), nil
}

type ReviewEnds struct {
	Verdict    string
	Outcome    Outcome
	Detail     string
	Unreviewed bool
}

func (e ReviewEnds) step(l Lease) (Lease, error) {
	if l.PatchSHA == "" || l.Verdict != "" {
		return l, misfit(l, "there is no patch to review")
	}
	l.Verdict, l.Outcome, l.Detail, l.Unreviewed = e.Verdict, e.Outcome, e.Detail, e.Unreviewed
	return l, nil
}

type DeletionBegins struct{ Work Work }

func (e DeletionBegins) step(l Lease) (Lease, error) {
	if l.RemoteID == "" {
		return l, misfit(l, "there is no sandbox to delete")
	}
	if l.Phase == Deleting {
		return l.with(e.Work), nil
	}
	l, err := l.enter(Deleting)
	return l.with(e.Work), err
}

type DeletionRuns struct{ Op string }

func (e DeletionRuns) step(l Lease) (Lease, error) {
	if l.Phase != Deleting {
		return l, misfit(l, "nobody has asked for a deletion")
	}
	l.DeleteOp, l.Cleanup = e.Op, CleanupRemoving
	return l, nil
}

// Forget drops an operation that will never finish, so that the next pass sends a new request.
type DeletionBlocked struct {
	Detail string
	Forget bool
}

func (e DeletionBlocked) step(l Lease) (Lease, error) {
	if l.Phase != Deleting {
		return l, misfit(l, "nobody has asked for a deletion")
	}
	l.Cleanup = CleanupBlocked
	if e.Detail != "" {
		l.Detail = e.Detail
	}
	if e.Forget {
		l.DeleteOp = ""
	}
	return l, nil
}

type DeletionProven struct {
	Evidence Evidence
	Work     Work
}

func (e DeletionProven) step(l Lease) (Lease, error) {
	if e.Evidence == "" {
		return l, misfit(l, "the deletion has no evidence")
	}
	l, err := l.enter(Deleted)
	l.Evidence = e.Evidence
	return l.with(e.Work), err
}

type NothingCreated struct{ Work Work }

func (e NothingCreated) step(l Lease) (Lease, error) {
	l, err := l.enter(Abandoned)
	return l.with(e.Work), err
}

// Each version has one kind, so an older burst refuses a session instead of taking it for a job.
func (l Lease) versioned() bool {
	return l.Version == 1 && l.Kind == KindJob || l.Version == 2 && l.Kind == KindSession
}

func (l Lease) sessionOnly() error {
	opened := !l.OpenedAt.IsZero()
	switch {
	case l.Kind != KindSession && opened:
		return misfit(l, "only a session can be opened")
	case l.Kind != KindSession:
		return nil
	case l.Wave != "" || l.Index != nil:
		return misfit(l, "a session belongs to no wave")
	case l.Phase == Running || l.Phase == Collecting || l.StartAck || !l.RunUntil.IsZero() || l.TimeoutNS != 0 || l.MaxLog != 0 || l.LogOffset != 0:
		return misfit(l, "a session runs no job")
	case l.PatchSHA != "" || l.PatchBytes != 0 || l.Verdict != "" || l.Unreviewed || l.NoPatch || l.NeedPatch || l.AllowBinary || len(l.Skipped) > 0:
		return misfit(l, "a session has no patch")
	case l.Report || l.MaxReport != 0 || len(l.Reports) > 0:
		return misfit(l, "a session has no report")
	case l.Exit != nil || l.Outcome == OutcomeOK || l.Outcome == OutcomeJobFailed || l.Outcome == OutcomeLogOverflow || l.Outcome == OutcomePatchRejected:
		return misfit(l, "a session can't end as a job")
	case opened && l.Phase != Ready && l.Phase != Deleting && l.Phase != Deleted:
		return misfit(l, "the session can't be open")
	case opened && (l.OpenedAt.Before(l.Created) || !l.OpenedAt.Before(l.Expires)):
		return misfit(l, "the session was opened outside of its life")
	}
	return nil
}

func (l Lease) Validate() error {
	var cleanup, sandbox, proof bool
	switch l.Phase {
	case Reserved:
		cleanup, sandbox, proof = l.Cleanup == CleanupNone, l.RemoteID == "", l.Evidence == ""
	case Creating:
		cleanup, sandbox, proof = l.Cleanup == CleanupPending, true, l.Evidence == ""
	case Ready, Running, Collecting:
		cleanup, sandbox, proof = l.Cleanup == CleanupPending, l.RemoteID != "", l.Evidence == ""
	case Deleting:
		cleanup, sandbox, proof = l.Cleanup == CleanupPending || l.Cleanup == CleanupRemoving || l.Cleanup == CleanupBlocked, l.RemoteID != "", l.Evidence == ""
	case Deleted:
		cleanup, sandbox, proof = l.Cleanup == CleanupConfirmed, l.RemoteID != "", l.Evidence == EvidenceProvider || l.Evidence == EvidenceOperation || l.Evidence == EvidenceNotFound
	case Abandoned:
		cleanup, sandbox, proof = l.Cleanup == CleanupConfirmed, l.RemoteID == "", l.Evidence == "" || l.Evidence == EvidenceNeverExists
	default:
		return misfit(l, "which nobody knows")
	}
	booted := l.Phase == Ready || l.Phase == Running || l.Phase == Collecting
	collected := l.Phase == Collecting || l.Phase == Deleting || l.Phase == Deleted
	began := l.Phase == Running || collected
	switch {
	case !l.versioned():
		return misfit(l, "version %d doesn't fit its kind", l.Version)
	case l.TimeoutNS < 0 || l.MaxReport < 0 || l.Size > provider.SizeLarge || l.Posture > provider.PostureAgentLogin:
		return misfit(l, "a limit, the size or the posture is out of range")
	case !began && (l.StartAck || !l.RunUntil.IsZero()):
		return misfit(l, "no job can have begun")
	case !cleanup:
		return misfit(l, "the cleanup can't be %q", l.Cleanup)
	case !sandbox:
		return misfit(l, "the sandbox can't be %q", l.RemoteID)
	case !proof:
		return misfit(l, "the evidence can't be %q", l.Evidence)
	case l.CreateOp != "" && (booted || l.Phase == Reserved):
		return misfit(l, "no create can be running")
	case l.DeleteOp != "" && l.Phase != Deleting && l.Phase != Deleted:
		return misfit(l, "no deletion can be running")
	case !collected && (l.PatchSHA != "" || l.PatchBytes != 0 || l.Verdict != "" || l.Unreviewed):
		return misfit(l, "there can't be a patch or a review")
	case l.PatchSHA == "" && (l.Verdict != "" || l.Unreviewed):
		return misfit(l, "there is a review without a patch")
	case l.PatchSHA != "" && l.Verdict == "" && l.Outcome == OutcomeOK:
		return misfit(l, "a patch without a review can't be ok")
	case l.Unreviewed && (l.Verdict != "" || l.Outcome != OutcomePatchRejected):
		return misfit(l, "a patch without a review can't be %q with the verdict %q", l.Outcome, l.Verdict)
	}
	return l.sessionOnly()
}

// readable is Validate for a file. An older version could end a job without the name of its
// sandbox or its proof. That still loads, but Step takes no event that would keep it so.
func (l Lease) readable() error {
	if l.Version != 1 {
		return l.Validate()
	}
	if l.Phase == Deleting || l.Phase == Deleted {
		l.RemoteID = cmp.Or(l.RemoteID, "unknown")
	}
	if l.Phase == Deleted {
		l.Evidence = cmp.Or(l.Evidence, EvidenceNotFound)
	}
	return l.Validate()
}

// mended reads two states that older versions wrote when a disk or a process failed. Refusing
// them would hide a sandbox from the reaper. No such version ever wrote a session.
func (l Lease) mended() Lease {
	if l.Version != 1 {
		return l
	}
	switch l.Phase {
	case Creating, Ready, Running, Collecting:
		if l.RemoteID != "" && (l.DeleteOp != "" || l.Cleanup == CleanupRemoving) {
			l.Phase = Deleting // the cloud was asked, only the note of it got lost
		} else if l.Cleanup == CleanupBlocked {
			l.Cleanup = CleanupPending
		}
	}
	return l.guarded()
}
