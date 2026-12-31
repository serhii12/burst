package engine

import (
	"fmt"
	"time"

	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
)

// runStage is where the controller of one lease stands. A fresh run and a collect after a crash
// go through the same stages. A run never goes back.
type runStage uint8

const (
	stageCreating runStage = iota
	stagePreparing
	stageStarting // from here on the job may have run
	stageFollowing
	stageStopping // from here on a cancel has nothing left to stop
	stageCollecting
	stageDeleting
	stageReviewing
	stageDone
)

// cancelable reports whether a cancel marker stops the next request. After the job it must
// not, because the cleanup would stop too.
func (s runStage) cancelable() bool { return s < stageStopping }

// tries is how often one command is sent. The loop around a running job repeats by itself, and
// looks for a cancel in between.
func (s runStage) tries() int {
	if s == stageFollowing {
		return 1
	}
	return execTries
}

type stageKey struct{ from, to runStage }

// leads lists each step of a run that works. Any stage may also break off, and then the
// deletion, the review and the end still come in this order.
func (s runStage) leads(to runStage) bool {
	switch (stageKey{s, to}) {
	case stageKey{stageCreating, stagePreparing},
		stageKey{stagePreparing, stageStarting},
		stageKey{stageStarting, stageFollowing},
		stageKey{stageStarting, stageStopping},
		stageKey{stageFollowing, stageStopping},
		stageKey{stageStarting, stageCollecting},
		stageKey{stageFollowing, stageCollecting},
		stageKey{stageStopping, stageCollecting}:
		return true
	}
	return to >= stageDeleting && to > s
}

// runState is what the controller knows about the work of its lease.
type runState struct {
	stage   runStage
	started bool // the job may have run
	work    lease.Work
	// redo says that good work was refused only because its review broke. Until the next review
	// has ended, work keeps the refusal, and so does the disk.
	redo bool
}

// resumed is the state of a controller that takes over a lease from a dead one.
func resumed(l lease.Lease) runState {
	s := runState{stage: stageReviewing, work: lease.Work{Outcome: l.Outcome, Exit: l.Exit, Detail: l.Detail}, redo: l.Unreviewed}
	switch l.Phase {
	case lease.Reserved, lease.Creating:
		s.stage = stageCreating
	case lease.Running: // the start may never have happened, and starting twice is safe
		s.stage, s.started = stageStarting, true
	case lease.Collecting:
		s.stage, s.started = stageCollecting, true
	case lease.Ready, lease.Deleting:
		s.stage = stageDeleting
	}
	return s
}

// stoppedAt says where the controller before this one has stopped, if no job can have run.
func stoppedAt(p lease.Phase) string {
	switch p {
	case lease.Reserved:
		return "the controller stopped before the create request"
	case lease.Creating:
		return "the controller stopped during the create request"
	case lease.Ready:
		return "the controller stopped before the job started"
	}
	return ""
}

// enter moves on to a stage. A step that isn't in the list changes nothing.
func (s runState) enter(to runStage) runState {
	if s.stage.leads(to) {
		s.stage = to
		s.started = s.started || to == stageStarting
	}
	return s
}

// ended stores how the work went. The first failure stays, because all that comes after it
// is only a consequence.
func (s runState) ended(w lease.Work) runState {
	if w.Exit != nil {
		s.work.Exit = w.Exit
	}
	if s.work.Outcome == lease.OutcomeNone || s.work.Outcome == lease.OutcomeOK {
		s.work.Outcome, s.work.Detail = w.Outcome, w.Detail
	}
	return s
}

// repeated forgets what the lease said about a job that will be followed again.
func (s runState) repeated() runState {
	if s.stage == stageStarting {
		s.work = lease.Work{}
	}
	return s
}

// reviewed adds the verdict on the patch, and returns what the lease must hold. Without a
// verdict the review broke, and a later one can still turn good work back to ok.
func (s runState) reviewed(verdict string) (runState, lease.ReviewEnds) {
	if s.redo {
		s.work.Outcome, s.work.Detail = lease.OutcomeOK, ""
	}
	s.redo = verdict == "" && s.work.Outcome == lease.OutcomeOK
	if verdict == "" || verdict == patch.Reject {
		s = s.ended(lease.Work{Outcome: lease.OutcomePatchRejected, Detail: "the patch didn't pass the review"})
	}
	return s, lease.ReviewEnds{Verdict: verdict, Outcome: s.work.Outcome, Detail: s.work.Detail, Unreviewed: s.redo}
}

// collects reports whether there is anything to bring home.
func (s runState) collects() bool { return s.started && s.work.Outcome != lease.OutcomeLost }

// retryClass says who may ask for another try of a task.
type retryClass uint8

const (
	retryNever  retryClass = iota
	retryFree              // the job has surely not run
	retryWanted            // it may have run, so only the user can want it
)

// retry is decided once, at the end of a run. While the sandbox may exist, there is none.
func (s runState) retry(err error, canceled, debt bool) retryClass {
	switch {
	case debt:
	case s.started:
		if s.work.Outcome == lease.OutcomeLost || s.work.Outcome == lease.OutcomeInfraFailed {
			return retryWanted // an exit code is a result
		}
	case err != nil && !canceled:
		switch provider.AsFault(err).Kind {
		case provider.FaultTerminal, provider.FaultGone, provider.FaultInactive:
		default: // it can go better on this account later, or on another profile now
			return retryFree
		}
	}
	return retryNever
}

// followAction is the next thing to do about a running job.
type followAction uint8

const (
	followPoll  followAction = iota
	followWait               // the cloud wants no call yet
	followMore               // more of the log is waiting
	followPause              // nothing new
	followStop               // end the job now
	followEnded              // it has an exit code
	followLost               // its wrapper is gone
)

const overflow = "the log went over its limit, the rest was cut"

// watch is what the clock and the user say about a running job.
type watch struct {
	halted  bool
	left    time.Duration // until the sandbox expires
	overdue bool          // its wrapper should have ended it by now
	quiet   time.Duration // that the cloud still wants
}

func (w watch) next() (followAction, lease.Work) {
	switch {
	case w.halted:
		return followStop, lease.Work{Outcome: lease.OutcomeCanceled, Detail: "canceled"}
	case w.left < workMargin:
		return followStop, lease.Work{Outcome: lease.OutcomeExpired, Detail: "the job used up its ttl"}
	case w.overdue:
		return followStop, lease.Work{Outcome: lease.OutcomeInfraFailed, Detail: "the job wrapper ignored its own timeout"}
	case w.quiet > 0:
		return followWait, lease.Work{}
	}
	return followPoll, lease.Work{}
}

// heard reads one answer of the wrapper, when offset bytes of the log are here.
func heard(res guest.PollResult, offset int64) (followAction, lease.Work) {
	switch {
	case res.Lost:
		return followLost, lease.Work{}
	case offset < res.Size:
		return followMore, lease.Work{}
	case res.Done:
		return followEnded, workOf(res)
	case res.Dropped > 0:
		return followStop, lease.Work{Outcome: lease.OutcomeLogOverflow, Detail: overflow}
	}
	return followPause, lease.Work{}
}

// workOf reads the end of a job.
func workOf(res guest.PollResult) lease.Work {
	switch {
	case res.Dropped > 0:
		return lease.Work{Outcome: lease.OutcomeLogOverflow, Exit: &res.Exit, Detail: fmt.Sprintf("%s (%d bytes)", overflow, res.Dropped)}
	case res.Exit != 0:
		return lease.Work{Outcome: lease.OutcomeJobFailed, Exit: &res.Exit, Detail: fmt.Sprintf("exit %d", res.Exit)}
	}
	return lease.Work{Outcome: lease.OutcomeOK, Exit: &res.Exit}
}
