package engine

import (
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func refusal(kind provider.FaultKind, wait time.Duration) error {
	return &provider.Fault{Kind: kind, Effect: provider.EffectRejected, RetryAfter: wait}
}

// TestEachEventMovesALane lists the next state for every state and every event.
func TestEachEventMovesALane(t *testing.T) {
	now := time.Now()
	lanes := map[laneState]lane{
		laneUnchecked: {},
		laneOpen:      {state: laneOpen},
		laneCooldown:  {state: laneCooldown, err: refusal(provider.FaultCapacity, time.Minute), again: now.Add(time.Minute), refusals: 1},
		laneReask:     {state: laneReask, again: now.Add(time.Minute)},
		laneDead:      {state: laneDead, err: errStuck},
	}
	for name, tt := range map[string]struct {
		ev   gateEvent
		want map[laneState]laneState // the others stay as they are
	}{
		"passed":           {gateEvent{kind: preflightPassed}, map[laneState]laneState{laneUnchecked: laneOpen, laneCooldown: laneOpen, laneReask: laneOpen}},
		"refused for now":  {gateEvent{kind: preflightRefused, err: refusal(provider.FaultRetryable, 0)}, map[laneState]laneState{laneUnchecked: laneCooldown, laneOpen: laneCooldown, laneReask: laneCooldown}},
		"refused for good": {gateEvent{kind: preflightRefused, err: refusal(provider.FaultConfig, 0)}, map[laneState]laneState{laneUnchecked: laneDead, laneOpen: laneDead, laneCooldown: laneDead, laneReask: laneDead}},
		"refused oddly":    {gateEvent{kind: preflightRefused, err: errors.New("disk full")}, map[laneState]laneState{laneUnchecked: laneDead, laneOpen: laneDead, laneCooldown: laneDead, laneReask: laneDead}},
		"a good call":      {gateEvent{kind: callPassed}, nil},
		"a full cloud":     {gateEvent{kind: callFailed, err: refusal(provider.FaultCapacity, 0)}, nil},
		"a wrong profile":  {gateEvent{kind: callFailed, err: refusal(provider.FaultConfig, 0)}, map[laneState]laneState{laneUnchecked: laneDead, laneOpen: laneDead, laneCooldown: laneDead, laneReask: laneDead}},
		"no isolation":     {gateEvent{kind: callFailed, err: refusal(provider.FaultIsolation, 0)}, map[laneState]laneState{laneUnchecked: laneDead, laneOpen: laneDead, laneCooldown: laneDead, laneReask: laneDead}},
		"a full window":    {gateEvent{kind: windowFilled, again: now.Add(time.Hour)}, map[laneState]laneState{laneOpen: laneReask}},
		"a debt":           {gateEvent{kind: debtStays}, nil}, // one refusal is not enough
	} {
		for from, before := range lanes {
			tt.ev.now = now
			after, want := before.after(tt.ev), from
			if to, moves := tt.want[from]; moves {
				want = to
			}
			if after.state != want || (after.state == laneCooldown || after.state == laneReask) != !after.again.IsZero() || (after.state == laneDead) && after.err == nil {
				t.Errorf("%s in state %d: %+v, want %d", name, from, after, want)
			}
			if from == laneDead && after.err != before.err {
				t.Errorf("%s: a dead lane has a new cause: %v", name, after.err)
			}
		}
	}
}

func TestALaneCountsItsRefusals(t *testing.T) {
	now := time.Now()
	refuse := func(l lane, kinds ...error) lane {
		for _, err := range kinds {
			l = l.after(gateEvent{kind: preflightRefused, now: now, err: err})
		}
		return l
	}
	timed := []error{refusal(provider.FaultRateLimited, time.Minute), refusal(provider.FaultCapacity, time.Minute), refusal(provider.FaultRetryable, time.Minute), refusal(provider.FaultRateLimited, time.Minute)}
	debt := lease.Backlog{Debt: true}
	l := refuse(lane{state: laneOpen}, timed...)
	if l.state != laneCooldown || l.hopeless(debt) || l.after(gateEvent{kind: debtStays}).state != laneCooldown {
		t.Errorf("after four refusals: %+v", l)
	}
	if !l.hopeless(lease.Backlog{Debt: true, Blocked: true}) {
		t.Error("no refusal is needed when old sandboxes hold every slot")
	}
	l = refuse(l, timed[0]) // of whatever kind, or a cloud that mixes them would keep the wave for ever
	if l.state != laneCooldown || !l.hopeless(debt) || l.hopeless(lease.Backlog{}) {
		t.Errorf("after five refusals: %+v", l)
	}
	given := l.after(gateEvent{kind: debtStays})
	if given.state != laneDead || !errors.Is(given.err, errStuck) || !crowded(given.err) {
		t.Errorf("%+v", given)
	}
	if again := l.after(gateEvent{kind: preflightPassed}); again.refusals != 0 || again.silent != 0 {
		t.Errorf("a yes doesn't clear the count: %+v", again)
	}
	silent := refusal(provider.FaultRetryable, 0)
	if l = refuse(lane{}, silent, silent, silent, silent); l.state != laneCooldown || l.again.Sub(now) != 16*time.Second {
		t.Errorf("%+v", l)
	}
	if l = refuse(l, silent); l.state != laneDead {
		t.Errorf("after five refusals without a reason: %+v", l)
	}
}

func TestALaneIsDueByItsStateNotByItsClock(t *testing.T) {
	now := time.Now()
	reask := lane{state: laneOpen}.after(gateEvent{kind: windowFilled}) // even without a time
	if reask.state != laneReask || !reask.hopeless(lease.Backlog{Debt: true, Blocked: true}) || reask.hopeless(lease.Backlog{Debt: true}) {
		t.Errorf("it passes for a lane that was never asked: %+v", reask)
	}
	for name, tt := range map[string]struct {
		l    lane
		want bool
	}{
		"unchecked": {lane{}, true}, "open": {lane{state: laneOpen}, false}, "dead": {lane{state: laneDead}, false},
		"cooling": {lane{state: laneCooldown, again: now.Add(1)}, false}, "cooled": {lane{state: laneCooldown, again: now}, true},
		"to ask later": {lane{state: laneReask, again: now.Add(1)}, false}, "to ask": {lane{state: laneReask, again: now}, true},
	} {
		if tt.l.due(now) != tt.want {
			t.Errorf("%s: due = %v", name, !tt.want)
		}
	}
	if (lane{}).hopeless(lease.Backlog{Debt: true, Blocked: true}) {
		t.Error("hopeless before the first preflight")
	}
}

// TestADeadAccountHasNoOpenLane whatever its lanes were, and whatever comes after it.
func TestADeadAccountHasNoOpenLane(t *testing.T) {
	now := time.Now()
	info := &provider.AccountInfo{MemoryLimitMiB: 9000}
	open := tenancy{}
	for _, p := range []string{"one", "two"} {
		open, _ = open.after(p, gateEvent{kind: preflightPassed, info: info})
	}
	for _, kind := range []gateEventKind{callFailed, preflightRefused} {
		for _, reason := range []provider.FaultKind{provider.FaultAuth, provider.FaultFunds} {
			why := refusal(reason, 0)
			dead, cool := open.after("one", gateEvent{kind: kind, now: now, err: why})
			if open.lane("one").state != laneOpen || open.state != accountAlive {
				t.Fatal("the account changed under its reader")
			}
			for _, late := range []gateEvent{{kind: preflightPassed, info: info}, {kind: callPassed}, {kind: windowFilled}, {kind: callFailed, err: refusal(provider.FaultFunds, 0)}, {kind: callFailed, err: refusal(provider.FaultConfig, 0)}} {
				after, _ := dead.after("two", late)
				for _, p := range []string{"one", "two", "never seen"} {
					if l := after.lane(p); l.state != laneDead || l.err != why || after.state != accountDead || len(after.lanes) != 0 {
						t.Errorf("%s after event %d: %+v", p, late.kind, l)
					}
				}
			}
			if !cool.IsZero() || dead.info.MemoryLimitMiB != info.MemoryLimitMiB { // the limits still tell whether a debt blocks it
				t.Errorf("%s %+v", cool, dead)
			}
		}
	}
	other, _ := open.after("one", gateEvent{kind: callFailed, err: refusal(provider.FaultConfig, 0)})
	if other.lane("one").state != laneDead || other.lane("two").state != laneOpen || other.state != accountAlive {
		t.Errorf("a wrong profile must not stop its sibling: %+v", other)
	}
}

func TestAccountBackoff(t *testing.T) {
	now, full := time.Now(), refusal(provider.FaultCapacity, 0)
	a := tenancy{}
	for i, want := range []time.Duration{1, 2, 4, 8, 16, 32, 64, 64} {
		var cool time.Time
		if a, cool = a.after("one", gateEvent{kind: callFailed, now: now, err: full, jitter: time.Millisecond}); cool.Sub(now) != want*time.Second+time.Millisecond {
			t.Errorf("strike %d: %s", i+1, cool.Sub(now))
		}
	}
	a, cool := a.after("one", gateEvent{kind: callPassed, now: now})
	if !cool.IsZero() || a.strikes != 0 {
		t.Errorf("%s %+v", cool, a)
	}
	if _, cool = a.after("one", gateEvent{kind: preflightRefused, now: now, err: refusal(provider.FaultRateLimited, time.Hour)}); cool.Sub(now) != time.Hour {
		t.Errorf("the cloud wanted an hour: %s", cool.Sub(now))
	}
}

// TestAnImpossibleMachineIsRefusedAtOnce: the cloud says yes, but the machine can never fit.
// The gate hears both as one refusal, so there is no open lane in between.
func TestAnImpossibleMachineIsRefusedAtOnce(t *testing.T) {
	f := providertest.NewFake("a")
	f.T.AwakeMiB = 32 << 10
	p := profile("one", f)
	g := newLab(t, p).engine.gate
	err := g.learn(t.Context(), p, provider.AccountInfo{MemoryLimitMiB: 32 << 10}, nil)
	if l := g.lane(p); provider.AsFault(err).Kind != provider.FaultConfig || l.state != laneDead || l.err != err {
		t.Errorf("%+v %v", l, err)
	}
	if lim := g.limits(p); lim.MemoryMiB != 30<<10 { // it still tells whether a debt blocks the profile
		t.Errorf("%+v", lim)
	}
}

// TestAGivenUpLaneKeepsItsDebt: old sandboxes have closed the lane for good. A later reason
// must not hide them, because the exit code tells that a machine may still exist.
func TestAGivenUpLaneKeepsItsDebt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		p := profile("one", f)
		l := newLab(t, p)
		l.halt(lease.Deleting)
		l.restart(p)
		g := l.engine.gate
		place := func() error {
			h, _, err := g.place(t.Context(), l.engine.profiles, lease.Lease{Pool: l.pool}, time.Hour)
			if h != nil {
				h.Release(t.Context())
			}
			return err
		}
		for range maxRechecks {
			g.refuse(t.Context(), p, refusal(provider.FaultCapacity, time.Minute))
		}
		if err := place(); !errors.Is(err, errStuck) {
			t.Fatalf("%v", err)
		}
		for _, kind := range []provider.FaultKind{provider.FaultConfig, provider.FaultIsolation} {
			g.report(t.Context(), p, refusal(kind, 0))
			if err := place(); !errors.Is(err, errStuck) {
				t.Errorf("after %s: %v", fmt.Sprint(kind), err)
			}
		}
	})
}

// TestADeadAccountKeepsTheDebtOfALane: old sandboxes have closed one profile for good. Then
// the cloud refuses the key of its sibling, which must not hide them from the exit code.
func TestADeadAccountKeepsTheDebtOfALane(t *testing.T) {
	for _, kind := range []provider.FaultKind{provider.FaultAuth, provider.FaultFunds} {
		for _, looked := range []bool{true, false} { // the gate has seen the debt before the key is refused
			t.Run(fmt.Sprintf("%s/looked=%v", kind, looked), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := providertest.NewFake("a")
					one, two := profile("one", f), profile("two", f)
					l := newLab(t, one, two)
					l.halt(lease.Deleting)
					l.restart(one, two)
					g := l.engine.gate
					for range maxRechecks {
						g.refuse(t.Context(), one, refusal(provider.FaultCapacity, time.Minute))
					}
					if looked {
						if _, _, err := g.place(t.Context(), []Profile{one}, lease.Lease{Pool: l.pool}, time.Hour); !errors.Is(err, errStuck) {
							t.Fatalf("%v", err)
						}
					}
					g.report(t.Context(), two, refusal(kind, 0))
					if res := l.wave(t.Context(), 1, nil); ExitCode(res, false) != ExitDebt || !errors.Is(res[0].Err, errStuck) || f.Calls("create") != 1 {
						t.Errorf("exit %d: %v", ExitCode(res, false), res[0].Err)
					}
					if _, _, err := g.place(t.Context(), []Profile{two}, lease.Lease{Pool: l.pool}, time.Hour); err == nil || errors.Is(err, errStuck) || provider.AsFault(err).Kind != kind {
						t.Errorf("no debt has closed the sibling: %v", err)
					}
				})
			})
		}
	}
}

// TestOnlyADebtOutlivesTheAccount: the cloud is full for a while, and then it refuses the key. No
// old sandbox explains the first refusals, so the last one is why the wave ends.
func TestOnlyADebtOutlivesTheAccount(t *testing.T) {
	for _, kind := range []provider.FaultKind{provider.FaultAuth, provider.FaultFunds} {
		t.Run(kind.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				f.Fail = func(op string, n int) error {
					switch {
					case op != "preflight":
						return nil
					case n <= maxRechecks:
						return refusal(provider.FaultCapacity, time.Minute)
					}
					return refusal(kind, 0)
				}
				l := newLab(t, profile("one", f))
				res := l.wave(t.Context(), 1, nil)
				if got := provider.AsFault(res[0].Err).Kind; got != kind || crowded(res[0].Err) || errors.Is(res[0].Err, errStuck) || ExitCode(res, false) != ExitInfra {
					t.Errorf("exit %d, %s: %v", ExitCode(res, false), got, res[0].Err)
				}
				if f.Calls("preflight") != maxRechecks+1 || f.Calls("create") != 0 {
					t.Errorf("%d preflights, %d creates", f.Calls("preflight"), f.Calls("create"))
				}
			})
		})
	}
}
