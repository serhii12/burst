package lease

import (
	"cmp"
	"fmt"
)

// Phase is the local state of a lease. The empty value is unknown.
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

// Terminal reports whether nothing remote can remain.
func (p Phase) Terminal() bool { return p == Deleted || p == Abandoned }

// Outcome is how the work ended. It says nothing about cleanup.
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

// Cleanup is how the deletion stands. It says nothing about the work.
type Cleanup string

const (
	CleanupNone      Cleanup = "none"
	CleanupPending   Cleanup = "pending"
	CleanupRemoving  Cleanup = "removing"
	CleanupConfirmed Cleanup = "confirmed"
	CleanupBlocked   Cleanup = "blocked"
)

// Evidence says why cleanup counts as confirmed.
type Evidence string

const (
	EvidenceProvider    Evidence = "provider_confirmed"
	EvidenceOperation   Evidence = "op_completed"
	EvidenceNotFound    Evidence = "not_found_verified"
	EvidenceNeverExists Evidence = "abandoned_uncreated"
)

// Next reports whether a lease may go from one phase to another.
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

// enter changes the phase and what always goes with it.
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

// Event is one thing that happens to a lease. The types below are all of them.
type Event interface {
	step(l Lease) (Lease, error)
}

// Step returns l as it stands after ev. It refuses an event that doesn't fit the phase, and
// one that would leave a state behind which Validate refuses.
func Step(l Lease, ev Event) (Lease, error) {
	next, err := ev.step(l)
	if err == nil {
		err = next.Validate()
	}
	if err != nil {
		return l, err
	}
	return next, nil
}

func misfit(l Lease, format string, args ...any) error {
	return fmt.Errorf("%w: in phase %q, %s", ErrTransition, l.Phase, fmt.Sprintf(format, args...))
}

// Work is how a job ended. Without an Outcome it says nothing, and changes nothing.
type Work struct {
	Outcome Outcome
	Exit    *int
	Detail  string
	// Unreviewed says that Outcome refuses good work, only because no review of its patch has
	// ended yet.
	Unreviewed bool
}

// Work returns how the job of l ended.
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

// CreateBegins comes before the create request.
type CreateBegins struct {
	Attempt int
	Key     string
}

func (e CreateBegins) step(l Lease) (Lease, error) {
	l, err := l.enter(Creating)
	l.Attempt, l.CreateKey = e.Attempt, e.Key
	return l, err
}

// RemoteNamed stores what the cloud calls the sandbox. A lease never changes its sandbox,
// because it would forget the first one.
type RemoteNamed struct {
	ID       string
	CreateOp string // of a create that still runs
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

// BootEnds says that the sandbox is up and proven to be ours.
type BootEnds struct{ WorkDir string }

func (e BootEnds) step(l Lease) (Lease, error) {
	l, err := l.enter(Ready)
	l.WorkDir, l.CreateOp = e.WorkDir, ""
	return l, err
}

// JobBegins comes before the job. From here on it may have run.
type JobBegins struct{ MaxLog int64 }

func (e JobBegins) step(l Lease) (Lease, error) {
	l, err := l.enter(Running)
	l.MaxLog = e.MaxLog
	return l, err
}

// JobEnds comes before the collection, so that a crash can't forget how the work ended.
type JobEnds struct{ Work Work }

func (e JobEnds) step(l Lease) (Lease, error) {
	if e.Work.Outcome == OutcomeNone {
		return l, misfit(l, "the end of the job has no outcome")
	}
	l, err := l.enter(Collecting)
	return l.with(e.Work), err
}

// PatchReceived says that the patch file is here and complete. The verdict on another patch
// says nothing about this one, and without a verdict good work isn't ok yet.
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

// OutcomeKnown stores the end of the work without any other step. A finished lease takes
// an outcome only once, and after that only a review can change it.
type OutcomeKnown struct{ Work Work }

func (e OutcomeKnown) step(l Lease) (Lease, error) {
	if l.Phase.Terminal() && l.Outcome != OutcomeNone {
		return l, misfit(l, "the outcome is final")
	}
	return l.with(e.Work), nil
}

// ReviewEnds stores the verdict on the patch. Without one, Unreviewed says that only the
// review broke, after work that went well.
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

// DeletionBegins comes before the delete request. Doing it twice is fine.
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

// DeletionRuns says that the cloud works on the deletion. Some clouds name an operation.
type DeletionRuns struct{ Op string }

func (e DeletionRuns) step(l Lease) (Lease, error) {
	if l.Phase != Deleting {
		return l, misfit(l, "nobody has asked for a deletion")
	}
	l.DeleteOp, l.Cleanup = e.Op, CleanupRemoving
	return l, nil
}

// DeletionBlocked says that the deletion doesn't go on. Forget drops an operation that will
// never finish, so that the next pass sends a new request.
type DeletionBlocked struct {
	Detail string // empty leaves the old one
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

// DeletionProven ends a lease whose sandbox is surely gone.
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

// NothingCreated ends a lease that never had a sandbox.
type NothingCreated struct{ Work Work }

func (e NothingCreated) step(l Lease) (Lease, error) {
	l, err := l.enter(Abandoned)
	return l.with(e.Work), err
}

// Validate reports why no lease can be in the state of l, whatever has happened to it.
func (l Lease) Validate() error {
	var cleanup, sandbox, proof bool // whether each of them fits the phase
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
	switch {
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
	return nil
}

// readable is Validate for a file. An older version could end a lease without the name of its
// sandbox or its proof. That still loads, but Step takes no event that would keep it so.
func (l Lease) readable() error {
	if l.Phase == Deleting || l.Phase == Deleted {
		l.RemoteID = cmp.Or(l.RemoteID, "unknown")
	}
	if l.Phase == Deleted {
		l.Evidence = cmp.Or(l.Evidence, EvidenceNotFound)
	}
	return l.Validate()
}

// mended reads two states that older versions wrote when a disk or a process failed. Refusing
// them would hide a sandbox from the reaper.
func (l Lease) mended() Lease {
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
