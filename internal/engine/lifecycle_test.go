package engine

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

// TestARunNeverGoesBack goes through every pair of stages.
func TestARunNeverGoesBack(t *testing.T) {
	want := map[runStage][]runStage{
		stageCreating:   {stagePreparing, stageDeleting, stageReviewing, stageDone},
		stagePreparing:  {stageStarting, stageDeleting, stageReviewing, stageDone},
		stageStarting:   {stageFollowing, stageStopping, stageCollecting, stageDeleting, stageReviewing, stageDone},
		stageFollowing:  {stageStopping, stageCollecting, stageDeleting, stageReviewing, stageDone},
		stageStopping:   {stageCollecting, stageDeleting, stageReviewing, stageDone},
		stageCollecting: {stageDeleting, stageReviewing, stageDone},
		stageDeleting:   {stageReviewing, stageDone},
		stageReviewing:  {stageDone},
	}
	for from := stageCreating; from <= stageDone; from++ {
		legal := map[runStage]bool{}
		for _, to := range want[from] {
			legal[to] = true
		}
		for to := stageCreating; to <= stageDone; to++ {
			next := runState{stage: from}.enter(to)
			if moved := next.stage == to && to != from; moved != legal[to] || !moved && next.stage != from || next.started != (to == stageStarting && moved) {
				t.Errorf("%d to %d: %+v", from, to, next)
			}
		}
		if late := from >= stageStopping; from.cancelable() == late {
			t.Errorf("a cancel in stage %d: %v", from, !late)
		}
		if one := from.tries() == 1; one != (from == stageFollowing) {
			t.Errorf("%d tries in stage %d", from.tries(), from)
		}
	}
}

func TestACollectBeginsWhereTheRunStopped(t *testing.T) {
	one := 1
	for phase, want := range map[lease.Phase]runState{
		lease.Reserved: {stage: stageCreating}, lease.Creating: {stage: stageCreating}, lease.Ready: {stage: stageDeleting},
		lease.Running: {stage: stageStarting, started: true}, lease.Collecting: {stage: stageCollecting, started: true},
		lease.Deleting: {stage: stageDeleting}, lease.Deleted: {stage: stageReviewing}, lease.Abandoned: {stage: stageReviewing},
	} {
		want.work = lease.Work{Outcome: lease.OutcomeJobFailed, Exit: &one, Detail: "exit 1"}
		got := resumed(lease.Lease{Phase: phase, Outcome: lease.OutcomeJobFailed, Exit: &one, Detail: "exit 1"})
		if got != want {
			t.Errorf("%s: %+v, want %+v", phase, got, want)
		}
		if again := got.repeated(); (again.work == lease.Work{}) != (phase == lease.Running) {
			t.Errorf("%s, once more: %+v", phase, again)
		}
		if unrun := stoppedAt(phase) != ""; unrun != (phase == lease.Reserved || phase == lease.Creating || phase == lease.Ready) {
			t.Errorf("%s: %q", phase, stoppedAt(phase))
		}
	}
}

func TestTheFirstFailureStays(t *testing.T) {
	three := 3
	s := runState{}.ended(lease.Work{Outcome: lease.OutcomeOK, Exit: &three})
	if s = s.ended(lease.Work{Outcome: lease.OutcomePatchRejected, Detail: "no"}); s.work.Outcome != lease.OutcomePatchRejected || s.work.Detail != "no" || s.work.Exit != &three {
		t.Errorf("%+v", s.work)
	}
	for _, o := range []lease.Outcome{lease.OutcomeOK, lease.OutcomeInfraFailed, lease.OutcomeCanceled} {
		if s = s.ended(lease.Work{Outcome: o, Detail: "later"}); s.work.Outcome != lease.OutcomePatchRejected || s.work.Detail != "no" {
			t.Errorf("%s: %+v", o, s.work)
		}
	}
	if !(runState{started: true}).collects() || (runState{}).collects() || (runState{started: true, work: lease.Work{Outcome: lease.OutcomeLost}}).collects() {
		t.Error("what is worth a collection")
	}
}

func TestAPostureThatChangedLeavesNoOldOutcome(t *testing.T) {
	one := 1
	for _, o := range []lease.Outcome{"", lease.OutcomeOK, lease.OutcomeJobFailed, lease.OutcomePatchRejected} {
		s := runState{stage: stageCollecting, started: true, work: lease.Work{Outcome: o, Exit: &one, Detail: "before", Unreviewed: true}}
		if s = s.distrusted(lease.Work{Outcome: lease.OutcomeInfraFailed, Detail: "now"}); s.work != (lease.Work{Outcome: lease.OutcomeInfraFailed, Detail: "now"}) {
			t.Errorf("%q: %+v", o, s.work)
		}
	}
}

func TestOnlyAReviewTurnsGoodWorkBack(t *testing.T) {
	const ok, rejected, canceled = lease.OutcomeOK, lease.OutcomePatchRejected, lease.OutcomeCanceled
	for _, tt := range []struct {
		before  lease.Outcome
		redo    bool
		verdict string
		after   lease.Outcome
		still   bool
	}{
		{ok, false, patch.Clean, ok, false}, {ok, false, patch.Warn, ok, false}, {ok, false, patch.Reject, rejected, false}, {ok, false, "", rejected, true},
		{canceled, false, patch.Clean, canceled, false}, {canceled, false, patch.Reject, canceled, false}, {canceled, false, "", canceled, false},
		{rejected, false, patch.Clean, rejected, false}, {rejected, false, "", rejected, false},
		{rejected, true, patch.Clean, ok, false}, {rejected, true, patch.Warn, ok, false}, {rejected, true, patch.Reject, rejected, false}, {rejected, true, "", rejected, true},
	} {
		s := runState{work: lease.Work{Outcome: tt.before, Detail: "before", Unreviewed: tt.redo}}
		next, end := s.reviewed(tt.verdict)
		if end.Outcome != tt.after || end.Unreviewed != tt.still || end.Verdict != tt.verdict || next.work.Outcome != tt.after || next.work.Unreviewed != tt.still || s.work.Outcome != tt.before {
			t.Errorf("%s, redo %v, verdict %q: %+v", tt.before, tt.redo, tt.verdict, end)
		}
	}
}

func TestWhoMayAskForAnotherTry(t *testing.T) {
	soon, never := &provider.Fault{Kind: provider.FaultCapacity}, &provider.Fault{Kind: provider.FaultTerminal}
	with := func(o lease.Outcome) runState { return runState{started: true, work: lease.Work{Outcome: o}} }
	for name, tt := range map[string]struct {
		s              runState
		err            error
		canceled, debt bool
		want           retryClass
	}{
		"refused":              {runState{}, soon, false, false, retryFree},
		"an unknown error":     {runState{}, errors.New("x"), false, false, retryNever},
		"refused for good":     {runState{}, never, false, false, retryNever},
		"refused and canceled": {runState{}, soon, true, false, retryNever},
		"refused with a debt":  {runState{}, soon, false, true, retryNever},
		"no error":             {runState{}, nil, false, false, retryNever},
		"lost":                 {with(lease.OutcomeLost), never, false, false, retryWanted},
		"broken":               {with(lease.OutcomeInfraFailed), nil, false, false, retryWanted},
		"lost with a debt":     {with(lease.OutcomeLost), never, false, true, retryNever},
		"an exit code":         {with(lease.OutcomeJobFailed), nil, false, false, retryNever},
		"canceled":             {with(lease.OutcomeCanceled), soon, true, false, retryNever},
	} {
		if got := tt.s.retry(tt.err, tt.canceled, tt.debt); got != tt.want {
			t.Errorf("%s: %d, want %d", name, got, tt.want)
		}
	}
}

func TestWhatToDoAboutARunningJob(t *testing.T) {
	for name, tt := range map[string]struct {
		w    watch
		want followAction
		end  lease.Outcome
	}{
		"nothing special":        {watch{left: time.Hour}, followPoll, ""},
		"canceled":               {watch{halted: true, overdue: true, quiet: time.Hour}, followStop, lease.OutcomeCanceled},
		"no time left":           {watch{left: workMargin - 1, overdue: true}, followStop, lease.OutcomeExpired},
		"just enough time left":  {watch{left: workMargin}, followPoll, ""},
		"overdue":                {watch{left: time.Hour, overdue: true, quiet: time.Hour}, followStop, lease.OutcomeInfraFailed},
		"no sign of a start":     {watch{left: time.Hour, unproven: true, overdue: true, quiet: time.Hour}, followUnproven, ""},
		"canceled, no start":     {watch{halted: true, left: time.Hour, unproven: true}, followStop, lease.OutcomeCanceled},
		"the cloud wants a rest": {watch{left: time.Hour, quiet: 1}, followWait, ""},
	} {
		if next, work := tt.w.next(); next != tt.want || work.Outcome != tt.end {
			t.Errorf("%s: %d %+v", name, next, work)
		}
	}
	for name, tt := range map[string]struct {
		res  guest.PollResult
		want followAction
		end  lease.Outcome
	}{
		"nothing new":               {guest.PollResult{Size: 5}, followPause, ""},
		"more is waiting":           {guest.PollResult{Size: 6, Done: true, Exit: 3}, followMore, ""},
		"lost":                      {guest.PollResult{Size: 6, Lost: true}, followLost, ""},
		"good":                      {guest.PollResult{Size: 5, Done: true}, followEnded, lease.OutcomeOK},
		"failed":                    {guest.PollResult{Size: 5, Done: true, Exit: 3}, followEnded, lease.OutcomeJobFailed},
		"too much, and it ended":    {guest.PollResult{Size: 5, Done: true, Dropped: 1, Exit: 3}, followEnded, lease.OutcomeLogOverflow},
		"too much, and it still is": {guest.PollResult{Size: 5, Dropped: 1}, followStop, lease.OutcomeLogOverflow},
	} {
		next, work := heard(tt.res, 5)
		if next != tt.want || work.Outcome != tt.end || (next == followEnded) != (work.Exit != nil) || work.Exit != nil && *work.Exit != tt.res.Exit {
			t.Errorf("%s: %d %+v", name, next, work)
		}
	}
}

// TestALateCancelKeepsTheExitCode: the job had ended when its controller died, and nobody had
// stored how. A cancel marker can't stop that job any more, so it must not hide its end.
func TestALateCancelKeepsTheExitCode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Exit = 7 })
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		held, _, err := l.store.TryAcquire(dead.ID)
		if err != nil {
			t.Fatal(err)
		}
		held.Release(t.Context())
		file := l.store.Path(dead.ID, "lease.json") // no event leaves such a lease, only an older version did
		raw, err := l.store.Disk().ReadFile(file)
		if err := errors.Join(err, l.store.Disk().WriteAtomic(file, []byte(strings.Replace(string(raw), `"phase": "running"`, `"phase": "collecting"`, 1)), 0o600, false)); err != nil {
			t.Fatal(err)
		}
		l.store.RequestCancel(dead.ID)
		res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
		if ls := res.Lease; err != nil || ls.Outcome != lease.OutcomeJobFailed || ls.Exit == nil || *ls.Exit != 7 || ls.Phase != lease.Deleted {
			t.Errorf("%+v %v", ls, err)
		}
	})
}

// TestABrokenReviewIsRepairedAlsoAfterAnOpenDeletion: the review of good work broke, and so did
// the delete. One collect does both, and the disk calls the patch ok only after its review.
func TestABrokenReviewIsRepairedAlsoAfterAnOpenDeletion(t *testing.T) {
	f := providertest.NewFake("a")
	l := newDiskLab(t, profile("one", f))
	l.realSource()
	held, _, err := l.engine.gate.place(t.Context(), l.engine.profiles, lease.Lease{Pool: l.pool, Wave: l.src.Wave}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	id, sum := held.Lease().ID, fmt.Sprintf("%x", sha256.Sum256(nil))
	os.WriteFile(l.store.Path(id, sum+".patch"), nil, 0o600)
	l.received(held, sum, lease.Work{Outcome: lease.OutcomeOK})
	if err := held.Apply(lease.DeletionBegins{}); err != nil {
		t.Fatal(err)
	}
	held.Release(t.Context())
	looks := 0
	l.engine.events = func(e Event) {
		if e.Kind == "deleting" {
			looks++
			if ls := l.stored(id); ls.Outcome != lease.OutcomePatchRejected || !ls.Unreviewed {
				t.Errorf("before the review: %+v", ls)
			}
		}
	}
	res, err := l.engine.Collect(t.Context(), nil, id, l.src, false)
	if ls := res.Lease; err != nil || looks != 1 || ls.Phase != lease.Deleted || ls.Outcome != lease.OutcomeOK || ls.Verdict != patch.Clean || ls.Unreviewed {
		t.Errorf("%d looks, %+v %v", looks, ls, err)
	}
}

// collected runs a job until its patch is here. Then the controller dies, before it could delete
// the sandbox or review the patch. It returns the lease as the disk has it.
func (l *lab) collected(tk Task) lease.Lease {
	l.t.Helper()
	e, ctx := l.engine, l.t.Context()
	held, p, err := e.gate.place(ctx, e.profiles, lease.Lease{Wave: l.src.Wave, Pool: l.pool, Name: "t", NeedPatch: tk.NeedPatch}, 45*time.Minute)
	if err != nil {
		l.t.Fatal(err)
	}
	r := newRun(e, held, p, l.src)
	r.turns.upload = make(chan struct{}, 1)
	if err = r.create(ctx, provider.SizeSmall, 45*time.Minute, 1); err == nil {
		r.enter(stagePreparing)
		err = r.prepare(ctx, tk)
	}
	if err == nil {
		err = r.launch(ctx, tk)
	}
	if err != nil {
		l.t.Fatal(err)
	}
	r.collect(ctx)
	held.Release(ctx)
	return l.stored(held.Lease().ID)
}

// TestAPatchIsNeverOkBeforeItsReview: the controller dies right after the patch came home, and the
// reaper ends the lease. The disk must not call the patch ok until a collect has reviewed it.
func TestAPatchIsNeverOkBeforeItsReview(t *testing.T) {
	for cmd, want := range map[string]lease.Outcome{
		"echo two >> a.txt": lease.OutcomeOK,
		"mkdir -p .github/workflows; echo x > .github/workflows/x.yml": lease.OutcomePatchRejected,
	} {
		t.Run(string(want), func(t *testing.T) {
			t.Parallel()
			f := shellFake(t)
			l := newDiskLab(t, profile("one", f))
			l.realSource()
			dead := l.collected(task(cmd))
			if dead.PatchSHA == "" || dead.Outcome != lease.OutcomePatchRejected || !dead.Unreviewed || dead.Exit == nil {
				t.Errorf("after the crash: %+v", dead)
			}
			l.restart(profile("one", f))
			o := reapOptions()
			o.OrphanGrace = 0
			rep, err := l.engine.Reap(t.Context(), o)
			if ls := l.stored(dead.ID); err != nil || rep.ExitCode() != ExitOK || ls.Phase != lease.Deleted || ls.Outcome != lease.OutcomePatchRejected || !ls.Unreviewed {
				t.Errorf("after the reaper: exit %d, %+v %v", rep.ExitCode(), ls, err)
			}
			res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
			if ls := res.Lease; err != nil || ls.Outcome != want || ls.Unreviewed || ls.Verdict == "" {
				t.Errorf("after the review: %+v %v", ls, err)
			}
		})
	}
}

// TestAReviewHidesNoNewFailure: a patch is here, and its review broke. The next collect fails to
// bring the work home, and the old patch is clean. The failure must stay, also after a crash.
func TestAReviewHidesNoNewFailure(t *testing.T) {
	for want, spoil := range map[lease.Outcome]func(f *providertest.Fake, g *providertest.ShellGuest) error{
		lease.OutcomePatchRejected: func(_ *providertest.Fake, g *providertest.ShellGuest) error { // the patch is empty now, but required
			return os.WriteFile(filepath.Join(g.WorkDir(), "src", "a.txt"), []byte("one\n"), 0o600)
		},
		lease.OutcomeInfraFailed: func(f *providertest.Fake, _ *providertest.ShellGuest) error {
			f.Fail = func(op string, _ int) error {
				if op == "exec" {
					return fault(provider.FaultTerminal, provider.EffectRejected)
				}
				return nil
			}
			return nil
		},
	} {
		t.Run(string(want), func(t *testing.T) {
			t.Parallel()
			f, g := providertest.NewFake("a"), providertest.NewShellGuest(t)
			f.NewGuest = func(string) providertest.Guest { return g }
			l := newDiskLab(t, profile("one", f))
			l.realSource()
			tk := task("echo two >> a.txt")
			tk.NeedPatch = true
			dead := l.collected(tk)
			held, _, err := l.store.TryAcquire(dead.ID)
			if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(held.Apply(lease.ReviewEnds{Outcome: lease.OutcomePatchRejected, Detail: "broken", Unreviewed: true}), held.Release(t.Context()), spoil(f, g)); err != nil {
				t.Fatal(err)
			}
			l.restart(profile("one", f))
			looks, commands := 0, f.Calls("exec")
			f.OnCall = func(op string, _ provider.Ref) {
				if (op == "inspect" || op == "delete") && f.Calls("exec") > commands { // a crash now must not forget the failure
					looks++
					if ls := l.stored(dead.ID); ls.Outcome != want || ls.Unreviewed {
						t.Errorf("before the %s: %+v", op, ls)
					}
				}
			}
			for range 2 { // the second one finds a finished lease
				res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
				if ls := res.Lease; err != nil || ls.Phase != lease.Deleted || ls.Outcome != want || ls.Unreviewed || ls.Detail == "" || ls.PatchSHA != dead.PatchSHA || len(f.IDs()) != 0 {
					t.Errorf("%+v %v", ls, err)
				}
			}
			if looks < 2 {
				t.Errorf("%d looks", looks)
			}
		})
	}
}
