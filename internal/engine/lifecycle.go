package engine

import (
	"fmt"
	"time"

	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
)

type runStage uint8

const (
	stageCreating runStage = iota
	stagePreparing
	stageStarting
	stageFollowing
	stageStopping
	stageCollecting
	stageDeleting
	stageReviewing
	stageDone
)

// cancelable reports whether a cancel marker stops the next request. After the job it must
// not, because the cleanup would stop too.
func (s runStage) cancelable() bool { return s < stageStopping }

func (s runStage) tries() int {
	if s == stageFollowing {
		return 1
	}
	return execTries
}

type stageKey struct{ from, to runStage }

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

type runState struct {
	stage   runStage
	started bool
	work    lease.Work
}

func resumed(l lease.Lease) runState {
	s := runState{stage: stageReviewing, work: l.Work()}
	switch l.Phase {
	case lease.Reserved, lease.Creating:
		s.stage = stageCreating
	case lease.Running:
		s.stage, s.started = stageStarting, true
	case lease.Collecting:
		s.stage, s.started = stageCollecting, true
	case lease.Ready, lease.Deleting:
		s.stage = stageDeleting
	}
	return s
}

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

func (s runState) enter(to runStage) runState {
	if s.stage.leads(to) {
		s.stage = to
		s.started = s.started || to == stageStarting
	}
	return s
}

func (s runState) ended(w lease.Work) runState {
	if w.Exit != nil {
		s.work.Exit = w.Exit
	}
	waits := s.work.Unreviewed && w.Outcome != lease.OutcomeOK
	if s.work.Outcome == lease.OutcomeNone || s.work.Outcome == lease.OutcomeOK || waits {
		s.work.Outcome, s.work.Detail, s.work.Unreviewed = w.Outcome, w.Detail, w.Unreviewed
	}
	return s
}

// distrusted drops what an earlier process wrote down, because nobody may look into the sandbox again.
func (s runState) distrusted(w lease.Work) runState {
	s.work = w
	return s
}

func (s runState) repeated() runState {
	if s.stage == stageStarting {
		s.work = lease.Work{}
	}
	return s
}

// barren keeps everything in the sandbox: no job ran there, or nobody may trust its work.
func (s runState) barren() runState {
	s.started = false
	return s
}

func (s runState) reviewed(verdict string) (runState, lease.ReviewEnds) {
	if s.work.Unreviewed {
		s.work.Outcome, s.work.Detail, s.work.Unreviewed = lease.OutcomeOK, "", false
	}
	if verdict == "" || verdict == patch.Reject {
		s = s.ended(lease.Work{Outcome: lease.OutcomePatchRejected, Detail: "the patch didn't pass the review", Unreviewed: verdict == ""})
	}
	return s, lease.ReviewEnds{Verdict: verdict, Outcome: s.work.Outcome, Detail: s.work.Detail, Unreviewed: s.work.Unreviewed}
}

func (s runState) collects() bool { return s.started && s.work.Outcome != lease.OutcomeLost }

type retryClass uint8

const (
	retryNever retryClass = iota
	retryFree
	retryWanted
)

func (s runState) retry(err error, canceled, debt bool) retryClass {
	switch {
	case debt:
	case s.started:
		if s.work.Outcome == lease.OutcomeLost || s.work.Outcome == lease.OutcomeInfraFailed {
			return retryWanted
		}
	case err != nil && !canceled:
		switch provider.AsFault(err).Kind {
		case provider.FaultTerminal, provider.FaultGone, provider.FaultInactive:
		default:
			return retryFree
		}
	}
	return retryNever
}

type followAction uint8

const (
	followPoll followAction = iota
	followWait
	followMore
	followPause
	followStop
	followEnded
	followLost
	followAbsent
	followUnproven
)

const overflow = "the log went over its limit, the rest was cut"

type watch struct {
	halted   bool
	left     time.Duration
	unproven bool // no sign of the job in the time that its start gets
	overdue  bool // after a look that found the job still busy, so a job that ended in time stays good
	quiet    time.Duration
}

func (w watch) next() (followAction, lease.Work) {
	switch {
	case w.halted:
		return followStop, lease.Work{Outcome: lease.OutcomeCanceled, Detail: "canceled"}
	case w.left < workMargin:
		return followStop, lease.Work{Outcome: lease.OutcomeExpired, Detail: "the job used up its ttl"}
	case w.unproven:
		return followUnproven, lease.Work{}
	case w.overdue:
		return followStop, lease.Work{Outcome: lease.OutcomeInfraFailed, Detail: "the job wrapper ignored its own timeout"}
	case w.quiet > 0:
		return followWait, lease.Work{}
	}
	return followPoll, lease.Work{}
}

func heard(res guest.PollResult, offset int64) (followAction, lease.Work) {
	switch {
	case res.Lost:
		return followLost, lease.Work{}
	case res.Absent:
		return followAbsent, lease.Work{}
	case offset < res.Size:
		return followMore, lease.Work{}
	case res.Done:
		return followEnded, workOf(res)
	case res.Dropped > 0:
		return followStop, lease.Work{Outcome: lease.OutcomeLogOverflow, Detail: overflow}
	}
	return followPause, lease.Work{}
}

func workOf(res guest.PollResult) lease.Work {
	switch {
	case res.Dropped > 0:
		return lease.Work{Outcome: lease.OutcomeLogOverflow, Exit: &res.Exit, Detail: fmt.Sprintf("%s (%d bytes)", overflow, res.Dropped)}
	case res.Exit != 0:
		return lease.Work{Outcome: lease.OutcomeJobFailed, Exit: &res.Exit, Detail: fmt.Sprintf("exit %d", res.Exit)}
	}
	return lease.Work{Outcome: lease.OutcomeOK, Exit: &res.Exit}
}
