package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

// TestEachDeletionEventHasItsPlace goes through every pair of a state and an event. A pair
// without an entry must change nothing and must write nothing.
func TestEachDeletionEventHasItsPlace(t *testing.T) {
	gone := func(proof lease.Evidence) deletionStep {
		return deletionStep{delGone, noteGone, proof}
	}
	running := map[deletionEvent]deletionStep{
		evLookGone:    gone(lease.EvidenceOperation),
		evLookRunning: {next: delRunning}, evLookSilent: {next: delRunning}, evLookAwake: {next: delAwake},
		evLookFailed: {next: delGivenUp, note: noteForget}, evLookRefused: {next: delBlocked, note: noteStalled},
		evForeign: {next: delDisputed, note: noteStalled}, evTimeUp: {next: delPending},
	}
	awake := map[deletionEvent]deletionStep{evTimeUp: {next: delIgnored, note: noteForget}}
	for ev, at := range running {
		if ev != evTimeUp {
			awake[ev] = at
		}
	}
	want := map[deletionState]map[deletionEvent]deletionStep{
		delHidden: {
			evProven: {next: delDue}, evLookGone: gone(lease.EvidenceNotFound), evLookRunning: {next: delObserved}, evLookSilent: {next: delPending},
			evLookRefused: {next: delBlocked}, evLookFailed: {next: delBlocked}, evForeign: {next: delDisputed}, evTimeUp: {next: delUntried},
		},
		delDue: {
			evLookGone: gone(lease.EvidenceNotFound), evAskGone: gone(lease.EvidenceProvider), evAskTaken: {next: delRunning, note: noteRuns},
			evAskFailed: {next: delFailing}, evForeign: {next: delDisputed, note: noteRefused}, evTimeUp: {next: delUntried},
		},
		delFailing: {
			evAskGone: gone(lease.EvidenceProvider), evAskTaken: {next: delRunning, note: noteRuns}, evAskFailed: {next: delFailing},
			evForeign: {next: delDisputed, note: noteRefused}, evTimeUp: {next: delRefused, note: noteRefused},
		},
		delRunning: running,
		delAwake:   awake,
		delObserved: {
			evLookGone: gone(lease.EvidenceNotFound), evLookRefused: {next: delBlocked}, evLookFailed: {next: delBlocked},
			evForeign: {next: delDisputed}, evTimeUp: {next: delPending},
		},
	}
	for s := delHidden; s <= delUntried; s++ {
		for ev := evProven; ev <= evTimeUp; ev++ {
			expected, listed := want[s][ev]
			if !listed {
				expected = deletionStep{next: s}
			}
			at := s.after(ev)
			if at != expected {
				t.Errorf("state %d, event %d: %+v, want %+v", s, ev, at, expected)
			}
			if (at.next == delGone && !s.ended()) != (at.proof != "") {
				t.Errorf("state %d, event %d ends without a proof: %+v", s, ev, at)
			}
			if ev == evTimeUp && !at.next.ended() {
				t.Errorf("state %d has no end when the time is up", s)
			}
		}
	}
}

// TestARemovalByOthersIsNeverOurs: the cloud already removes a hidden sandbox. Without a request
// of ours there is nothing to write down before the end, and the end is no work of ours.
func TestARemovalByOthersIsNeverOurs(t *testing.T) {
	seen := delHidden.after(evLookRunning)
	if seen.note != noteNothing || seen.next.ended() {
		t.Fatalf("%+v", seen)
	}
	for _, ev := range []deletionEvent{evLookRunning, evLookAwake, evLookSilent, evLookFailed, evLookRefused, evForeign, evTimeUp} {
		if at := seen.next.after(ev); at.note != noteNothing || at.next == delGone {
			t.Errorf("event %d: %+v", ev, at)
		}
	}
	if at := seen.next.after(evLookGone); at.next != delGone || at.proof != lease.EvidenceNotFound {
		t.Errorf("the end: %+v", at)
	}
	if at := seen.next.after(evLookAwake).next.after(evTimeUp); at.note != noteNothing || at.next != delPending {
		t.Errorf("it came back: %+v", at)
	}
}

// TestAFailedOperationIsNoTimeout: both forget the operation, but only one of them is an answer
// of the cloud. The state alone has to tell which one it was.
func TestAFailedOperationIsNoTimeout(t *testing.T) {
	failed, late := delRunning.after(evLookFailed), delRunning.after(evLookAwake).next.after(evTimeUp)
	if failed.next == late.next || !failed.next.ended() || !late.next.ended() || failed.note != noteForget || late.note != noteForget {
		t.Errorf("%+v and %+v", failed, late)
	}
}

func TestAnswersAboutADeletion(t *testing.T) {
	away := &provider.Fault{Kind: provider.FaultRetryable}
	blocked := &provider.Fault{Effect: provider.EffectAccepted, Code: "deletion_blocked"}
	at := func(p provider.Phase) provider.Observation { return provider.Observation{Phase: p} }
	for name, tt := range map[string]struct {
		obs  provider.Observation
		err  error
		late bool
		want deletionEvent
	}{
		"gone":                         {at(provider.PhaseGone), nil, false, evLookGone},
		"an error that calls it gone":  {at(provider.PhaseGone), blocked, false, evLookRefused},
		"still removing":               {at(provider.PhaseRemoving), nil, false, evLookRunning},
		"no phase":                     {at(provider.PhaseUnknown), nil, false, evLookRunning},
		"ready":                        {at(provider.PhaseReady), nil, false, evLookAwake},
		"asleep":                       {at(provider.PhaseInactive), nil, false, evLookAwake},
		"failed, but the sandbox did":  {at(provider.PhaseFailed), nil, false, evLookAwake},
		"the operation failed":         {at(provider.PhaseFailed), blocked, false, evLookFailed},
		"blocked":                      {at(provider.PhaseUnknown), blocked, false, evLookRefused},
		"away":                         {at(provider.PhaseUnknown), away, false, evLookSilent},
		"no answer in time":            {at(provider.PhaseUnknown), blocked, true, evLookSilent},
		"about another one":            {at(provider.PhaseUnknown), errForeign, true, evForeign},
		"about another one, it's gone": {at(provider.PhaseUnknown), fmt.Errorf("x: %w", errForeign), false, evForeign},
	} {
		if got := lookEvent(tt.obs, tt.err, tt.late); got != tt.want {
			t.Errorf("a look, %s: %d, want %d", name, got, tt.want)
		}
	}
	for name, tt := range map[string]struct {
		obs  provider.Observation
		err  error
		want deletionEvent
	}{
		"gone":              {at(provider.PhaseGone), nil, evAskGone},
		"no such sandbox":   {at(provider.PhaseUnknown), &provider.Fault{Kind: provider.FaultGone}, evAskGone},
		"taken":             {at(provider.PhaseRemoving), nil, evAskTaken},
		"away":              {at(provider.PhaseUnknown), away, evAskFailed},
		"refused":           {at(provider.PhaseGone), blocked, evAskFailed},
		"about another one": {at(provider.PhaseGone), errForeign, evForeign},
	} {
		if got := askEvent(tt.obs, tt.err); got != tt.want {
			t.Errorf("a request, %s: %d, want %d", name, got, tt.want)
		}
	}
}

// TestCollectGivesUpADeletionThatDoesNothing: the lease names an operation, but the cloud
// shows the sandbox alive. One pass waits for it, and the next one must ask again.
func TestCollectGivesUpADeletionThatDoesNothing(t *testing.T) {
	for _, phase := range []provider.Phase{provider.PhaseReady, provider.PhaseFailed, provider.PhaseInactive} {
		t.Run(phase.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				l := newLab(t, profile("one", f))
				dead := l.halt(lease.Deleting)
				held, _, err := l.store.TryAcquire(dead.ID)
				if err != nil {
					t.Fatal(err)
				}
				if err := held.Apply(lease.DeletionRuns{Op: "op1"}); err != nil {
					t.Fatal(err)
				}
				held.Release(t.Context())
				f.Edit(dead.RemoteID, func(sb *provider.Sandbox) { sb.Phase = phase })
				collect := func() lease.Lease {
					t.Helper()
					res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
					if err != nil {
						t.Fatal(err)
					}
					return res.Lease
				}
				if ls := collect(); !ls.Debt() || f.Calls("delete") != 0 || ls.DeleteOp != "" || ls.Cleanup != lease.CleanupBlocked {
					t.Errorf("the first pass: %d requests, %+v", f.Calls("delete"), ls)
				}
				if ls := collect(); ls.Phase != lease.Deleted || f.Calls("delete") != 1 || len(f.IDs()) != 0 {
					t.Errorf("the second pass: %d requests, %+v", f.Calls("delete"), ls)
				}
			})
		})
	}
}

// TestAForgottenOperationStaysForgotten: a lease and a receipt know the same operation, and
// the cloud has given it up. If only one of them forgets it, no request ever leaves.
func TestAForgottenOperationStaysForgotten(t *testing.T) {
	for _, denies := range []bool{true, false} {
		for _, at := range []lease.Phase{lease.Running, lease.Deleting} {
			t.Run(fmt.Sprintf("denies=%v/%s", denies, at), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := &amnesiac{Fake: providertest.NewFake("a"), denies: denies, cured: true}
					l := newLab(t, profile("one", f))
					dead := l.halt(at)
					l.keep(f.Key, dead.RemoteID, dead.ID, "op0")
					time.Sleep(48 * time.Minute)
					if rep := l.sweep(f, false); rep.ExitCode() != ExitDebt || f.asked != 0 {
						t.Errorf("the first sweep: exit %d, %d requests, %+v", rep.ExitCode(), f.asked, rep.Accounts)
					}
					rep := l.sweep(f, false)
					if open, err := l.store.Receipts(); err != nil || rep.ExitCode() != ExitOK || f.asked != 1 || len(open) != 0 || l.only().Phase != lease.Deleted {
						t.Errorf("the second sweep: exit %d, %d requests, open %v, lease %s, %+v %v", rep.ExitCode(), f.asked, open, l.only().Phase, rep.Accounts, err)
					}
				})
			})
		}
	}
}

// TestConfirmTellsHowItEnded: an operation that failed, a cloud that says no, and an answer
// about another sandbox end the wait at once.
func TestConfirmTellsHowItEnded(t *testing.T) {
	failed, blocked := errors.New("given up"), &provider.Fault{Effect: provider.EffectAccepted, Code: "deletion_blocked"}
	for name, tt := range map[string]struct {
		obs  provider.Observation
		err  error
		want deletionState
		took time.Duration
	}{
		"failed":        {provider.Observation{Ref: provider.Ref{ID: "vm"}, Phase: provider.PhaseFailed}, failed, delGivenUp, 250 * time.Millisecond},
		"blocked":       {provider.Observation{Ref: provider.Ref{ID: "vm"}}, blocked, delBlocked, 250 * time.Millisecond},
		"another one":   {provider.Observation{Ref: provider.Ref{ID: "vm-2"}, Phase: provider.PhaseGone}, nil, delDisputed, 250 * time.Millisecond},
		"alive":         {provider.Observation{Ref: provider.Ref{ID: "vm"}, Phase: provider.PhaseReady}, nil, delIgnored, time.Minute},
		"still running": {provider.Observation{Ref: provider.Ref{ID: "vm"}, Phase: provider.PhaseRemoving}, nil, delPending, time.Minute},
	} {
		synctest.Test(t, func(t *testing.T) {
			f := &says{providertest.NewFake("a"), tt.obs, tt.err}
			start := time.Now()
			at, err := confirm(t.Context(), f, provider.Ref{ID: "vm", DeleteOp: "op"}, time.Minute)
			if at.next != tt.want || err == nil || time.Since(start) != tt.took || (tt.took == time.Minute) != errors.Is(err, errRemoving) {
				t.Errorf("%s: %+v %v after %s", name, at, err, time.Since(start))
			}
		})
	}
}

// says gives the same answer to each question.
type says struct {
	*providertest.Fake
	obs provider.Observation
	err error
}

func (s *says) Inspect(context.Context, provider.Ref) (provider.Observation, error) {
	return s.obs, s.err
}

// TestAFailedLookAtAHiddenSandboxIsAFailure and no silent wait: the cloud gives a clear error,
// and a phase that belongs to an operation nobody has asked about.
func TestAFailedLookAtAHiddenSandboxIsAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &vague{foggy: newFoggy(), answers: []func(provider.Ref) (provider.Observation, error){nil}}
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		f.hidden[dead.RemoteID] = true
		f.answers = []func(provider.Ref) (provider.Observation, error){func(ref provider.Ref) (provider.Observation, error) {
			return provider.Observation{Ref: ref, Phase: provider.PhaseFailed}, &provider.Fault{Effect: provider.EffectAccepted, Code: "operation_failed"}
		}}
		rep := l.sweep(f, false)
		if a := rep.Accounts[0]; a.Failed != 1 || a.Pending != 0 || rep.ExitCode() != ExitDebt || len(f.asks) != 0 || l.only().Phase != lease.Running {
			t.Errorf("exit %d, requests %v, %+v", rep.ExitCode(), f.asks, a)
		}
	})
}
