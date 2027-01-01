package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestGateWakesOnRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := profile("one", providertest.NewFake("a"))
		p.Account = Account{MaxLive: 1}
		l := newLab(t, p)
		g := l.engine.gate
		first, _, err := g.place(t.Context(), l.engine.profiles, lease.Lease{Pool: l.pool}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		placed := make(chan time.Time)
		go func() {
			h, _, err := g.place(t.Context(), l.engine.profiles, lease.Lease{Pool: l.pool}, time.Hour)
			if err != nil {
				t.Error(err)
			}
			placed <- time.Now()
			h.Release(t.Context())
		}()
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()
		first.Apply(lease.NothingCreated{})
		at := time.Now()
		g.release(t.Context(), first)
		if got := (<-placed).Sub(at); got != 0 {
			t.Errorf("the waiter slept %s after the release", got)
		}
	})
}

func TestGateCooldownsAndDeadLanes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fa, fb := providertest.NewFake("a"), providertest.NewFake("b")
		a1, a2, b := profile("a1", fa), profile("a2", fa), profile("b", fb)
		l := newLab(t, a1, a2, b)
		g := l.engine.gate
		place := func(ps ...Profile) (string, time.Duration, error) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
			defer cancel()
			start := time.Now()
			h, p, err := g.place(ctx, ps, lease.Lease{Pool: l.pool}, 2*time.Hour)
			if err != nil {
				return "", 0, err
			}
			h.Apply(lease.NothingCreated{})
			h.Release(t.Context())
			return p.Name, time.Since(start), nil
		}
		// A 429 cools the whole account, so its sibling profile waits too.
		g.report(t.Context(), a1, &provider.Fault{Kind: provider.FaultRateLimited, RetryAfter: 30 * time.Second})
		if name, d, err := place(a1, a2, b); name != "b" || d != 0 || err != nil {
			t.Errorf("failover: %s %s %v", name, d, err)
		}
		if name, d, err := place(a1, a2); name != "a1" || d < 29*time.Second || d > 32*time.Second || err != nil {
			t.Errorf("cooldown: %s %s %v", name, d, err)
		}
		// Another process sees the cooldown, because it is on disk.
		g.report(t.Context(), a1, &provider.Fault{Kind: provider.FaultCapacity, RetryAt: time.Now().Add(time.Minute)})
		other := newGate(l.store, func(lease.Lease, time.Time) {})
		h, _, _ := other.place(t.Context(), []Profile{a2}, lease.Lease{Pool: l.pool}, time.Hour)
		if d := time.Until(h.Lease().Created.Add(-59 * time.Second)); d < -time.Minute {
			t.Errorf("the other process waited less than the cooldown")
		}
		h.Release(t.Context())

		g.report(t.Context(), a1, &provider.Fault{Kind: provider.FaultConfig})
		if name, _, _ := place(a1, a2); name != "a2" {
			t.Errorf("a config fault must only stop its profile, got %q", name)
		}
		g.report(t.Context(), a2, &provider.Fault{Kind: provider.FaultAuth})
		if _, _, err := place(a1, a2); err == nil {
			t.Error("placed on a dead account")
		}
		if name, _, _ := place(a2, b); name != "b" {
			t.Errorf("got %q", name)
		}
	})
}

// TestGateAsksBeforeTheFirstLease goes around Wave. A profile that nobody has
// checked yet must be asked, and a refusal must keep it from getting a lease.
func TestGateAsksBeforeTheFirstLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.Fail = refusePreflight(provider.FaultConfig)
		l := newLab(t, profile("one", f))
		if h, _, err := l.engine.gate.place(t.Context(), l.engine.profiles, lease.Lease{Pool: l.pool}, time.Hour); err == nil || h != nil || f.Calls("preflight") != 1 {
			t.Errorf("a lease after %d preflights (%v)", f.Calls("preflight"), err)
		}
		if leases, err := l.store.List(); err != nil || len(leases) != 0 {
			t.Errorf("%d leases (%v)", len(leases), err)
		}
	})
}

// TestOldDebtEndsTheWait puts an abandoned deletion into the only slot. Neither
// the end of a cooldown nor another preflight can bring that slot back.
func TestOldDebtEndsTheWait(t *testing.T) {
	refused := func(f *providertest.Fake) {
		f.Fail = func(op string, _ int) error {
			if op == "preflight" {
				return &provider.Fault{Kind: provider.FaultCapacity, Effect: provider.EffectRejected, Op: op, RetryAfter: time.Minute}
			}
			return nil
		}
	}
	for name, tt := range map[string]struct {
		live       int
		setup      func(l *lab, f *providertest.Fake)
		preflights int
		within     time.Duration
	}{
		"the preflight is refused": {1, func(_ *lab, f *providertest.Fake) { refused(f) }, 1, time.Second},
		"the account cools down": {1, func(l *lab, f *providertest.Fake) {
			l.store.Cool(t.Context(), f.Key, lease.AccountLane, time.Now().Add(time.Hour))
		}, 1, time.Second},
		"only the cloud knows the limit": {0, func(_ *lab, f *providertest.Fake) { refused(f) }, maxRechecks, maxRechecks * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				p := profile("one", f)
				p.Account.MaxLive = tt.live
				l := newLab(t, p)
				l.halt(lease.Deleting)
				tt.setup(l, f)
				l.restart(p)
				asked, creates, start := f.Calls("preflight"), f.Calls("create"), time.Now()
				res := l.wave(t.Context(), 3, nil)
				if ExitCode(res, false) != ExitDebt || !errors.Is(res[2].Err, errStuck) || time.Since(start) > tt.within || f.Calls("preflight")-asked != tt.preflights || f.Calls("create") != creates {
					t.Errorf("exit %d after %s and %d preflights: %v", ExitCode(res, false), time.Since(start), f.Calls("preflight")-asked, res[0].Err)
				}
			})
		})
	}
}

// TestDebtBoundsEveryRefusal: one old deletion and two slots. While the refusals
// name a time, nothing but the debt can end the wait.
func TestDebtBoundsEveryRefusal(t *testing.T) {
	for kind, waits := range map[provider.FaultKind][]time.Duration{
		provider.FaultRateLimited: {time.Minute, 0}, provider.FaultCapacity: {time.Minute, 0},
		provider.FaultRetryable: {time.Minute}, // without a time, a cloud that is away says nothing about a debt
	} {
		for _, retry := range waits {
			t.Run(fmt.Sprintf("%s/%s", kind, retry), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := providertest.NewFake("a")
					p := profile("one", f)
					p.Account.MaxLive = 2
					l := newLab(t, p)
					l.halt(lease.Deleting)
					f.Fail = func(op string, _ int) error {
						if op == "preflight" {
							return &provider.Fault{Kind: kind, Effect: provider.EffectRejected, Op: op, RetryAfter: retry}
						}
						return nil
					}
					l.restart(p)
					asked, creates, start := f.Calls("preflight"), f.Calls("create"), time.Now()
					res := l.wave(t.Context(), 2, nil)
					if n := f.Calls("preflight") - asked; ExitCode(res, false) != ExitDebt || n != maxRechecks || time.Since(start) > maxRechecks*time.Minute || f.Calls("create") != creates {
						t.Errorf("exit %d after %s and %d preflights: %v", ExitCode(res, false), time.Since(start), n, res[0].Err)
					}
				})
			})
		}
	}
}

// TestDebtBeatsAuthAndFunds: the only slot holds an old deletion, and the account
// refuses as well. The sandbox that may exist decides the exit code.
func TestDebtBeatsAuthAndFunds(t *testing.T) {
	for _, kind := range []provider.FaultKind{provider.FaultAuth, provider.FaultFunds, provider.FaultConfig} {
		for slots, want := range map[int]int{1: ExitDebt, 2: ExitInfra} {
			t.Run(fmt.Sprintf("%s/%d", kind, slots), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := providertest.NewFake("a")
					p := profile("one", f)
					p.Account.MaxLive = slots
					l := newLab(t, p)
					l.halt(lease.Deleting)
					f.Fail = refusePreflight(kind)
					l.restart(p)
					start := time.Now()
					res := l.wave(t.Context(), 2, nil)
					if ExitCode(res, false) != want || time.Since(start) > time.Second || !strings.Contains(res[0].Err.Error(), kind.String()) {
						t.Errorf("exit %d after %s: %v", ExitCode(res, false), time.Since(start), res[0].Err)
					}
				})
			})
		}
	}
}

// TestDebtBeatsARefusedCreate: the preflight knows nothing of the limit, only the
// create does. Without the old sandbox the same refusal is no debt.
func TestDebtBeatsARefusedCreate(t *testing.T) {
	for old, want := range map[bool]int{true: ExitDebt, false: ExitInfra} {
		synctest.Test(t, func(t *testing.T) {
			f := providertest.NewFake("a")
			l := newLab(t, profile("one", f))
			if old {
				l.halt(lease.Deleting)
			}
			f.Fail = func(op string, _ int) error {
				if op == "create" {
					return &provider.Fault{Kind: provider.FaultCapacity, Effect: provider.EffectRejected, Op: op, Status: 429, RetryAfter: time.Minute}
				}
				return nil
			}
			l.restart(profile("one", f))
			creates, start := f.Calls("create"), time.Now()
			res := l.wave(t.Context(), 3, nil)
			if ExitCode(res, false) != want || f.Calls("create")-creates > 6 || time.Since(start) > 10*time.Minute {
				t.Errorf("old %v: exit %d after %s and %d creates: %v", old, ExitCode(res, false), time.Since(start), f.Calls("create")-creates, res[0].Err)
			}
		})
	}
}

// TestALiveWorkerIsWorthTheWait is the other side: the holder of the slot lives,
// so a refused preflight must not end the wait.
func TestALiveWorkerIsWorthTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		p := profile("one", f)
		p.Account.MaxLive = 1
		l := newLab(t, p)
		first, _, err := l.engine.gate.place(t.Context(), l.engine.profiles, lease.Lease{Pool: l.pool}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		l.engine.gate.refuse(t.Context(), p, &provider.Fault{Kind: provider.FaultCapacity, RetryAfter: time.Minute})
		time.AfterFunc(20*time.Minute, func() {
			first.Apply(lease.NothingCreated{})
			l.engine.gate.release(t.Context(), first)
		})
		start := time.Now()
		h, _, err := l.engine.gate.place(t.Context(), l.engine.profiles, lease.Lease{Pool: l.pool}, time.Hour)
		if err != nil || time.Since(start) < 20*time.Minute {
			t.Fatalf("%v after %s", err, time.Since(start))
		}
		h.Release(t.Context())
	})
}

// TestStartsLeftAreNotExceeded: other hosts used 11 of 12 starts. The second
// create must wait, because the cloud would sell it as an extra.
func TestStartsLeftAreNotExceeded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.Info.Starts = provider.StartLimits{PerMinute: 12, UsedMinute: 11}
		var at []time.Duration
		start := time.Now()
		f.OnCall = func(op string, _ provider.Ref) {
			if op == "create" {
				at = append(at, time.Since(start))
			}
			if op == "preflight" && time.Since(start) > time.Second {
				f.Info.Starts.UsedMinute = 0 // the window has moved on
			}
		}
		l := newLab(t, profile("one", f))
		res := l.wave(t.Context(), 3, nil)
		if ExitCode(res, false) != ExitOK || len(at) != 3 || at[0] > time.Second || at[1] < time.Minute || at[2] > 2*time.Minute || f.Calls("preflight") != 2 {
			t.Errorf("exit %d, creates at %v, %d preflights", ExitCode(res, false), at, f.Calls("preflight"))
		}
	})
}

// TestAHopelessLaneIsAskedNoMore: two accounts are full of old sandboxes. The one that
// wants a call each second must not go on while the slow one takes its minutes.
func TestAHopelessLaneIsAskedNoMore(t *testing.T) {
	for _, slots := range []int{0, 1} { // only the cloud knows the limit, or the config does too
		t.Run(fmt.Sprintf("slots=%d", slots), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				quick, slow := providertest.NewFake("quick"), providertest.NewFake("slow")
				p, q := profile("quick", quick), profile("slow", slow)
				l := newLab(t, p)
				l.halt(lease.Deleting)
				l.restart(q)
				l.halt(lease.Deleting)
				p.Account.MaxLive, q.Account.MaxLive = slots, 0
				refuse := func(f *providertest.Fake, wait time.Duration) {
					f.Fail = func(op string, _ int) error {
						if op == "preflight" {
							return &provider.Fault{Kind: provider.FaultCapacity, Effect: provider.EffectRejected, Op: op, RetryAfter: wait}
						}
						return nil
					}
				}
				refuse(quick, time.Second)
				refuse(slow, time.Minute)
				l.restart(p, q)
				before, start := [2]int{quick.Calls("preflight"), slow.Calls("preflight")}, time.Now()
				res := l.wave(t.Context(), 3, nil)
				a, b := quick.Calls("preflight")-before[0], slow.Calls("preflight")-before[1]
				if a > maxRechecks || b > maxRechecks || a == 0 || b == 0 || ExitCode(res, false) != ExitDebt || time.Since(start) > maxRechecks*time.Minute {
					t.Errorf("%d and %d preflights in %s, exit %d: %v", a, b, time.Since(start), ExitCode(res, false), res[0].Err)
				}
				for _, r := range res {
					if !errors.Is(r.Err, errStuck) {
						t.Errorf("%v", r.Err)
					}
				}
			})
		})
	}
}

// TestADeadLaneLeavesTheOthersOpen: one account is hopeless, the other one only slow. The
// wave gets its machines there in the end.
func TestADeadLaneLeavesTheOthersOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		quick, slow := providertest.NewFake("quick"), providertest.NewFake("slow")
		p, q := profile("quick", quick), profile("slow", slow)
		l := newLab(t, p)
		l.halt(lease.Deleting)
		quick.Fail = refusePreflight(provider.FaultCapacity)
		opens := time.Now().Add(10 * time.Minute)
		slow.Fail = func(op string, _ int) error {
			if op == "preflight" && time.Now().Before(opens) {
				return &provider.Fault{Kind: provider.FaultRateLimited, Effect: provider.EffectRejected, Op: op, RetryAfter: time.Minute}
			}
			return nil
		}
		l.restart(p, q)
		asked := quick.Calls("preflight")
		if res := l.wave(t.Context(), 2, nil); ExitCode(res, false) != ExitOK || quick.Calls("preflight")-asked > maxRechecks || quick.Calls("create") != 1 {
			t.Errorf("exit %d, %d preflights: %v", ExitCode(res, false), quick.Calls("preflight")-asked, res[0].Err)
		}
	})
}

// counting is a cloud with a real rolling window. Its creates take a while, and count
// when they end.
type counting struct {
	*providertest.Fake
	limit int
	slow  time.Duration
	mu    sync.Mutex
	at    []time.Time
}

func (c *counting) used(now time.Time) int {
	n := 0
	for _, t := range c.at {
		if t.After(now.Add(-time.Minute)) {
			n++
		}
	}
	return n
}

func (c *counting) Preflight(ctx context.Context) (provider.AccountInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	info, err := c.Fake.Preflight(ctx)
	info.Starts = provider.StartLimits{PerMinute: c.limit, UsedMinute: c.used(time.Now())}
	return info, err
}

func (c *counting) Create(ctx context.Context, s provider.Spec) (provider.Observation, error) {
	c.mu.Lock()
	slow := c.slow
	c.mu.Unlock()
	time.Sleep(slow)
	c.mu.Lock()
	c.at = append(c.at, time.Now())
	c.mu.Unlock()
	return c.Fake.Create(ctx, s)
}

// TestNoMinuteHoldsTooManyStarts: one process reserves at +2s and is admitted at +10s.
// Other hosts start eleven at +4s, and a second process asks for the limits at +5s.
func TestNoMinuteHoldsTooManyStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 12
		f := &counting{Fake: providertest.NewFake("a"), limit: limit, slow: 8 * time.Second}
		l := newLab(t, profile("one", f))
		began := time.Now()
		at := func(d time.Duration, do func()) { time.Sleep(time.Until(began.Add(d))); do() }
		var wg sync.WaitGroup
		at(2*time.Second, func() { wg.Go(func() { l.wave(t.Context(), 1, nil) }) })
		at(4*time.Second, func() {
			f.mu.Lock()
			defer f.mu.Unlock()
			for range limit - 1 {
				f.at = append(f.at, time.Now())
			}
		})
		at(5*time.Second, func() {
			other := New(Options{Store: l.store, Keys: providertest.TestKeyring(t), Pool: l.pool, Profiles: []Profile{profile("one", f)}, Policy: l.engine.policy})
			other.Preflight(t.Context(), nil)
			at(10500*time.Millisecond, func() { f.mu.Lock(); f.slow = 0; f.mu.Unlock() })
			at(62125*time.Millisecond, func() {
				w := WaveSpec{Source: l.src, Size: provider.SizeSmall, TTL: 45 * time.Minute, Parallel: 20, MaxAttempts: 1}
				for range 2 * limit {
					k := task("true")
					k.NoPatch = true
					w.Tasks = append(w.Tasks, k)
				}
				if res, err := other.Wave(t.Context(), w); err != nil || ExitCode(res, false) != ExitOK {
					t.Errorf("exit %d %v", ExitCode(res, false), err)
				}
			})
		})
		wg.Wait()
		if len(f.at) != limit-1+1+2*limit {
			t.Fatalf("%d starts", len(f.at))
		}
		for _, end := range f.at {
			if n := f.used(end) - countAfter(f.at, end); n > limit {
				t.Errorf("%d starts in the minute until +%s", n, end.Sub(began))
			}
		}
	})
}

func countAfter(at []time.Time, end time.Time) (n int) {
	for _, t := range at {
		if t.After(end) {
			n++
		}
	}
	return n
}

// TestAFullWindowIsAnEvent: a wave that stands still says why, once for each job. A wait for a sandbox
// of the wave itself needs no word.
func TestAFullWindowIsAnEvent(t *testing.T) {
	for name, tt := range map[string]struct {
		account Account
		starts  provider.StartLimits
		want    []string
	}{
		"the limit of the config": {Account{PerMinute: 1}, provider.StartLimits{}, []string{"t1", "t2"}},
		"the limit of the cloud":  {Account{}, provider.StartLimits{PerMinute: 1, UsedMinute: 1}, []string{"t0", "t1", "t2"}},
		"only the slots are full": {Account{MaxLive: 1}, provider.StartLimits{}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				f.Info.Starts = tt.starts
				start := time.Now()
				f.OnCall = func(op string, _ provider.Ref) {
					if op == "preflight" && time.Since(start) > time.Second {
						f.Info.Starts.UsedMinute = 0 // the window has moved on
					}
				}
				p := profile("one", f)
				p.Account = tt.account
				l := newLab(t, p)
				res := l.wave(t.Context(), 3, func(w *WaveSpec) { w.Parallel = 1 })
				var got []string
				for _, e := range l.log("waiting") {
					got = append(got, e.Task)
					if _, at, _ := strings.Cut(e.Text, "free at "); at <= e.Time.Format(time.RFC3339) || e.Lease != "" {
						t.Errorf("%+v", e)
					}
				}
				if slices.Sort(got); ExitCode(res, false) != ExitOK || !slices.Equal(got, tt.want) {
					t.Errorf("exit %d, %v waited", ExitCode(res, false), got)
				}
			})
		})
	}
}
