package engine

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

// session makes one without burst up, and leaves it as its process would.
func (l *lab) session(p Profile, ttl time.Duration, opened bool) lease.Lease {
	l.t.Helper()
	ctx := l.t.Context()
	p = l.engine.profiles[slices.IndexFunc(l.engine.profiles, func(o Profile) bool { return o.Name == p.Name })]
	held, _, err := l.engine.gate.place(ctx, []Profile{p}, lease.Lease{Kind: lease.KindSession, Pool: l.pool}, ttl)
	if err != nil {
		l.t.Fatal(err)
	}
	r := newRun(l.engine, held, p, Source{})
	if err := r.create(ctx, provider.SizeSmall, ttl, 1); err != nil {
		l.t.Fatal(err)
	}
	if opened {
		if err := held.Apply(lease.SessionOpened{At: time.Now().UTC()}); err != nil {
			l.t.Fatal(err)
		}
	}
	if err := held.Release(ctx); err != nil {
		l.t.Fatal(err)
	}
	return held.Lease()
}

// unlisted is a cloud whose list forgets every sandbox. Inspect still knows them.
type unlisted struct{ *providertest.Fake }

func (*unlisted) List(context.Context, string) iter.Seq2[provider.Sandbox, error] {
	return func(func(provider.Sandbox, error) bool) {}
}

func TestTheFateOfASession(t *testing.T) {
	for _, tt := range []struct {
		phase                 lease.Phase
		expired, idle, opened bool
		want                  string
	}{
		{lease.Ready, false, false, true, ""},
		{lease.Ready, false, true, true, ""},
		{lease.Ready, true, false, true, "expired"},
		{lease.Ready, false, false, false, "unfinished_session"},
		{lease.Ready, true, false, false, "expired"},
		{lease.Creating, false, false, false, "abandoned_create"},
		{lease.Reserved, false, false, false, "abandoned_create"},
		{lease.Deleting, false, false, true, "finish_delete"},
		{lease.Deleted, false, false, true, "finish_delete"},
	} {
		if got := fate(tt.phase, tt.expired, tt.idle, lease.KindSession, tt.opened); got != tt.want {
			t.Errorf("%+v: %q", tt, got)
		}
		f := rowFacts{view: leaseTaken, phase: tt.phase, expired: tt.expired, idle: tt.idle, kind: lease.KindSession, opened: tt.opened}
		if action, reason := f.verdict(); tt.want == "" && (action != actKeep || reason != "open_session") || tt.want != "" && (action != actDelete || reason != tt.want) {
			t.Errorf("%+v: %s %s", tt, action, reason)
		}
	}
}

// TestAnOpenSessionLivesUntilItsExpiry: cron sweeps every minute, and no process holds the session.
func TestAnOpenSessionLivesUntilItsExpiry(t *testing.T) {
	const ttl = 12 * time.Hour
	for name, tt := range map[string]struct{ hidden, held bool }{"listed": {}, "listed, with a live holder": {held: true}, "off the list": {hidden: true}, "off the list, with a live holder": {hidden: true, held: true}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				var cloud provider.Provider = f
				if tt.hidden {
					cloud = &unlisted{f}
				}
				p := profile("one", cloud)
				l := newLab(t, p)
				ls := l.session(p, ttl, true)
				for start := time.Now(); time.Since(start) < 11*time.Hour; time.Sleep(time.Minute) {
					rep, err := l.engine.Reap(t.Context(), reapOptions())
					if err != nil || rep.ExitCode() != ExitOK || !slices.Equal(reasons(rep), []string{"keep:open_session"}) {
						t.Fatalf("after %s: %v %+v", time.Since(start), err, rep.Accounts)
					}
				}
				if f.Calls("delete") != 0 || !l.only().Managed(time.Now()) {
					t.Fatalf("%d deletes, %+v", f.Calls("delete"), l.only())
				}
				if tt.held {
					if _, ok, err := l.store.TryAcquire(ls.ID); !ok || err != nil {
						t.Fatal(ok, err)
					}
				}
				time.Sleep(time.Until(ls.Expires.Add(reapOptions().Skew - time.Second)))
				if rep, _ := l.engine.Reap(t.Context(), reapOptions()); f.Calls("delete") != 0 {
					t.Errorf("inside the skew: %+v", rep.Accounts)
				}
				time.Sleep(time.Until(ls.Expires.Add(reapOptions().Skew + time.Second)))
				rep, err := l.engine.Reap(t.Context(), reapOptions())
				if err != nil || !slices.Equal(reasons(rep), []string{"delete:expired"}) || len(f.IDs()) != 0 {
					t.Errorf("after the expiry: %v %+v, left %v", err, rep.Accounts, f.IDs())
				}
				if open, err := l.store.Receipts(); len(open) != 0 || err != nil {
					t.Errorf("open receipts %v %v", open, err)
				}
				if got := l.only(); !tt.held && (got.Phase != lease.Deleted || got.Outcome != lease.OutcomeExpired) {
					t.Errorf("%+v", got)
				}
			})
		})
	}
}

func TestOnlyTheExpiryBeatsALiveHolder(t *testing.T) {
	for _, tt := range []struct {
		facts localFacts
		want  localVerdict
	}{
		{localFacts{phase: lease.Ready, named: true, busy: true}, localSkip},
		{localFacts{phase: lease.Ready, named: true, busy: true, expired: true}, localQueue},
		{localFacts{phase: lease.Creating, busy: true, expired: true}, localSkip},
		{localFacts{phase: lease.Reserved, busy: true, expired: true}, localSkip},
		{localFacts{phase: lease.Deleted, named: true, busy: true, expired: true}, localSkip},
		{localFacts{phase: lease.Ready, named: true, busy: true, expired: true, dry: true}, localSkip},
		{localFacts{phase: lease.Ready, named: true, busy: true, expired: true, elsewhere: true}, localAstray},
		{localFacts{phase: lease.Ready, named: true, busy: true, elsewhere: true}, localSkip},
	} {
		if got := tt.facts.verdict(); got != tt.want {
			t.Errorf("%+v: %d, want %d", tt.facts, got, tt.want)
		}
	}
}

// TestALiveHolderOffTheList: its expiry is over, but only the labels of its own sandbox allow a deletion, and
// that is on the disk before the cloud hears of it.
func TestALiveHolderOffTheList(t *testing.T) {
	refuse := func(op string) func(*lab, *providertest.Fake, lease.Lease) {
		return func(_ *lab, f *providertest.Fake, _ lease.Lease) {
			f.Fail = func(got string, _ int) error {
				if got == op {
					return fault(provider.FaultTerminal, provider.EffectRejected)
				}
				return nil
			}
		}
	}
	for name, tt := range map[string]struct {
		job      bool
		setup    func(l *lab, f *providertest.Fake, ls lease.Lease)
		want     []string
		deletes  int
		receipts int
	}{
		"ours":                        {false, nil, []string{"delete:expired"}, 1, 0},
		"a job":                       {true, nil, []string{"delete:expired"}, 1, 0},
		"the labels of another lease": {false, func(l *lab, f *providertest.Fake, ls lease.Lease) { relabel(f, ls.RemoteID, l.stranger(l.pool)) }, []string{"alert:other_lease"}, 0, 0},
		"the labels of another pool": {false, func(l *lab, f *providertest.Fake, ls lease.Lease) {
			relabel(f, ls.RemoteID, l.stranger("pfedcba9876543210"))
		}, []string{"alert:unverified"}, 0, 0},
		"another expiry": {false, func(l *lab, f *providertest.Fake, ls lease.Lease) {
			o, _ := providertest.TestKeyring(l.t).Sign(provider.Owner{Provider: "fake", AccountID: "a", Pool: l.pool, Lease: ls.ID, Expires: ls.Expires.Add(time.Hour)})
			relabel(f, ls.RemoteID, o)
		}, []string{"alert:unverified"}, 0, 0},
		"gone already":      {false, func(_ *lab, f *providertest.Fake, ls lease.Lease) { f.Delete(context.Background(), ls.Ref(), "x") }, nil, 1, 0},
		"no answer":         {false, refuse("inspect"), []string{"failed:expired"}, 0, 0},
		"the cloud refuses": {false, refuse("delete"), []string{"failed:expired"}, 3, 1},
		"a slow deletion":   {false, func(_ *lab, f *providertest.Fake, _ lease.Lease) { f.DeletePolls = 1 << 20 }, []string{"pending:expired"}, 1, 1},
		"a full disk": {false, func(l *lab, _ *providertest.Fake, _ lease.Lease) {
			l.store.Disk().Spoil("/state/deletions", errors.New("disk full"))
		}, []string{"failed:expired"}, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				cloud := &unlisted{f}
				l := newLab(t, profile("one", cloud))
				var ls lease.Lease
				if tt.job {
					ls = l.halt(lease.Running)
				} else {
					ls = l.session(profile("one", cloud), 4*time.Hour, true)
				}
				if _, ok, err := l.store.TryAcquire(ls.ID); !ok || err != nil {
					t.Fatal(ok, err)
				}
				if tt.setup != nil {
					tt.setup(l, f, ls)
				}
				written := false
				f.OnCall = func(op string, ref provider.Ref) {
					if open, _ := l.store.Receipts(); op == "delete" {
						written = len(open) == 1 && open[0].RemoteID == ref.ID && open[0].Lease == ls.ID
					}
				}
				time.Sleep(time.Until(ls.Expires.Add(reapOptions().Skew + time.Second)))
				rep := l.sweep(cloud, false)
				open, _ := l.store.Receipts()
				if !slices.Equal(reasons(rep), tt.want) || f.Calls("delete") != tt.deletes || len(open) != tt.receipts || tt.want != nil && tt.deletes > 0 && !written {
					t.Errorf("%+v, %d deletes, receipts %v, written first: %v", rep.Accounts, f.Calls("delete"), open, written)
				}
				if name == "a slow deletion" {
					if again := l.sweep(cloud, false); !slices.Equal(reasons(again), []string{"pending:finish_delete"}) || f.Calls("delete") != 1 {
						t.Errorf("the next sweep: %+v, %d deletes", again.Accounts, f.Calls("delete"))
					}
				}
				if clean := tt.want == nil || tt.want[0] == "delete:expired"; clean != (rep.ExitCode() == ExitOK) {
					t.Errorf("exit %d", rep.ExitCode())
				}
			})
		})
	}
}

// TestARefusedDeletionProvesItsLeaseAgain: the receipt of the first request is no proof for the second one.
func TestARefusedDeletionProvesItsLeaseAgain(t *testing.T) {
	for name, tt := range map[string]struct {
		meanwhile func(l *lab, f *providertest.Fake, ls lease.Lease)
		want      []string
		deletes   int
		left      int
		receipts  int
	}{
		"ours": {nil, []string{"delete:finish_delete"}, 1, 0, 0},
		"another expiry": {func(l *lab, f *providertest.Fake, ls lease.Lease) {
			o, err := providertest.TestKeyring(l.t).Sign(provider.Owner{Provider: "fake", AccountID: "a", Pool: l.pool, Lease: ls.ID, Expires: time.Now().Add(time.Hour).UTC().Truncate(time.Second)})
			if err != nil {
				l.t.Fatal(err)
			}
			relabel(f, ls.RemoteID, o)
		}, []string{"alert:unverified"}, 0, 1, 1},
		"gone meanwhile": {func(_ *lab, f *providertest.Fake, ls lease.Lease) { f.Vanish(ls.RemoteID) }, []string{"delete:finish_delete"}, 0, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				cloud := &unlisted{f}
				l := newLab(t, profile("one", cloud))
				ls := l.session(profile("one", cloud), 4*time.Hour, true)
				if _, ok, err := l.store.TryAcquire(ls.ID); !ok || err != nil {
					t.Fatal(ok, err)
				}
				time.Sleep(time.Until(ls.Expires.Add(reapOptions().Skew + time.Second)))
				f.Fail = func(op string, _ int) error {
					if op == "delete" {
						return fault(provider.FaultTerminal, provider.EffectRejected)
					}
					return nil
				}
				rep := l.sweep(cloud, false)
				if open, err := l.store.Receipts(); !slices.Equal(reasons(rep), []string{"failed:expired"}) || len(open) != 1 || err != nil {
					t.Fatalf("%+v, receipts %v %v", rep.Accounts, open, err)
				}
				f.Fail = nil
				if tt.meanwhile != nil {
					tt.meanwhile(l, f, ls)
				}
				asked := f.Calls("delete")
				time.Sleep(time.Minute)
				rep = l.sweep(cloud, false)
				open, _ := l.store.Receipts()
				if n := f.Calls("delete") - asked; !slices.Equal(reasons(rep), tt.want) || n != tt.deletes || len(f.IDs()) != tt.left || len(open) != tt.receipts || rep.Accounts[0].Debt != tt.left {
					t.Errorf("%+v, %d deletes, left %v, receipts %v", rep.Accounts, n, f.IDs(), open)
				}
			})
		})
	}
}

// TestALiveHolderStarvesNobody: each sweep has the time for one look, and the older lease stays held.
func TestALiveHolderStarvesNobody(t *testing.T) {
	for name, tt := range map[string]struct {
		foreign, both bool
		first         string
		left          int
	}{
		"ours":                   {false, false, "delete:expired", 0},
		"without a proof":        {true, false, "alert:unverified", 1},
		"ours, both held":        {false, true, "delete:expired", 0},
		"no proof and both held": {true, true, "alert:unverified", 1},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				cloud := &unlisted{f}
				l := newLab(t, profile("one", cloud))
				older := l.session(profile("one", cloud), 4*time.Hour, true)
				time.Sleep(time.Minute)
				younger := l.session(profile("one", cloud), 4*time.Hour, true)
				if _, ok, err := l.store.TryAcquire(older.ID); !ok || err != nil {
					t.Fatal(ok, err)
				}
				if tt.both {
					if _, ok, err := l.store.TryAcquire(younger.ID); !ok || err != nil {
						t.Fatal(ok, err)
					}
				}
				if tt.foreign {
					relabel(f, older.RemoteID, l.stranger("pfedcba9876543210"))
				}
				before := l.stored(older.ID)
				time.Sleep(time.Until(older.Expires.Add(time.Second)))
				l.sweep(cloud, false) // the younger one is open and gets a look after the expiry of the older one
				time.Sleep(time.Until(younger.Expires.Add(reapOptions().Skew + time.Second)))
				for i, want := range [][]string{{tt.first, "pending:out_of_time"}, {"delete:expired", "pending:out_of_time"}} {
					l.restart(profile("one", cloud))
					o := reapOptions()
					o.PerAccount = 5 * time.Second
					rep, err := l.engine.Reap(t.Context(), o)
					got := reasons(rep)
					slices.Sort(got)
					if open, openErr := l.store.Receipts(); !slices.Equal(got, want) || len(open) != 0 || errors.Join(err, openErr) != nil {
						t.Errorf("sweep %d: %+v, receipts %v, %v", i+1, rep.Accounts, open, errors.Join(err, openErr))
					}
					time.Sleep(time.Minute)
				}
				if left := f.IDs(); len(left) != tt.left || slices.Contains(left, younger.RemoteID) {
					t.Errorf("left %v", left)
				}
				if after := l.stored(older.ID); !after.Updated.Equal(before.Updated) || !after.Looked.Equal(before.Looked) {
					t.Errorf("the lease of a live holder changed: %+v", after)
				}
			})
		})
	}
}

func TestAnotherHostKeepsAnOpenSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		p := profile("one", f)
		l := newLab(t, p)
		ls, sick := l.session(p, 4*time.Hour, true), l.session(p, 4*time.Hour, true)
		hub := newLab(t, p) // an empty state directory
		hub.pool = l.pool
		sweep := func(want ...string) {
			t.Helper()
			if rep := hub.sweep(f, true); !slices.Equal(reasons(rep), want) {
				t.Errorf("%+v, want %v", rep.Accounts, want)
			}
		}
		sweep("keep:active_foreign", "keep:active_foreign")
		f.Edit(sick.RemoteID, func(sb *provider.Sandbox) { sb.Unhealthy = true })
		sweep("delete:unhealthy", "keep:active_foreign")
		time.Sleep(time.Until(ls.Expires.Add(reapOptions().Skew - time.Second)))
		sweep("keep:active_foreign")
		written := false
		f.OnCall = func(op string, ref provider.Ref) {
			if open, _ := hub.store.Receipts(); op == "delete" {
				written = len(open) == 1 && open[0].RemoteID == ref.ID
			}
		}
		time.Sleep(2 * time.Second)
		sweep("delete:expired")
		if !written || len(f.IDs()) != 0 {
			t.Errorf("a receipt before the request: %v, left %v", written, f.IDs())
		}
	})
}

func TestACrashedStartIsReapedAtOnce(t *testing.T) {
	for name, hidden := range map[string]bool{"listed": false, "off the list": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				var cloud provider.Provider = f
				if hidden {
					cloud = &unlisted{f}
				}
				p := profile("one", cloud)
				l := newLab(t, p)
				ls := l.session(p, 4*time.Hour, false)
				held, _, err := l.store.TryAcquire(ls.ID)
				if err != nil {
					t.Fatal(err)
				}
				if l.sweep(cloud, false); f.Calls("delete") != 0 {
					t.Error("a start that goes on lost its sandbox")
				}
				held.Release(t.Context())
				if rep := l.sweep(cloud, false); !slices.Equal(reasons(rep), []string{"delete:unfinished_session"}) || len(f.IDs()) != 0 || l.only().Phase != lease.Deleted {
					t.Errorf("%+v, left %v, %+v", rep.Accounts, f.IDs(), l.only())
				}
			})
		})
	}
}

// TestALostCreateOfASessionStaysADebt: no sandbox is known, and only a scan after the expiry proves that
// there is none.
func TestALostCreateOfASessionStaysADebt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		p := profile("one", f)
		l := newLab(t, p)
		held, _, err := l.engine.gate.place(t.Context(), []Profile{p}, lease.Lease{Kind: lease.KindSession, Pool: l.pool}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(held.Apply(lease.CreateBegins{Attempt: 1, Key: "k"}), held.Release(t.Context())); err != nil {
			t.Fatal(err)
		}
		o := reapOptions()
		time.Sleep(time.Hour + o.Skew + o.CreateGrace - time.Second)
		if l.sweep(f, false); l.only().Phase != lease.Creating || !l.only().CleanupDebt(time.Now()) {
			t.Errorf("too early: %+v", l.only())
		}
		time.Sleep(2 * time.Second)
		if l.sweep(f, false); l.only().Phase != lease.Abandoned {
			t.Errorf("%+v", l.only())
		}
	})
}

// TestOpenSessionsAreNoReasonToReap: they fill every slot, so a job goes to another lane or gives up at
// once. Nothing there is a debt, until one is.
func TestOpenSessionsAreNoReasonToReap(t *testing.T) {
	type limit func(*Profile)
	for name, set := range map[string]limit{
		"max_live":         func(p *Profile) { p.Account.MaxLive = 2 },
		"profile_max_live": func(p *Profile) { p.MaxLive = 2 },
		"awake_ram":        func(*Profile) {},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, other := providertest.NewFake("a"), providertest.NewFake("b")
				if name == "awake_ram" {
					f.Info.MemoryLimitMiB = 2*4096 + memoryMarginMiB
				}
				p := profile("one", f)
				set(&p)
				l := newLab(t, p)
				l.engine.Preflight(t.Context(), nil)
				first := l.session(p, 4*time.Hour, true)
				l.session(p, 4*time.Hour, true)
				creates := f.Calls("create")
				wave := func(want int, stuck bool, ps ...Profile) {
					t.Helper()
					l.restart(ps...)
					start := time.Now()
					res := l.wave(t.Context(), 3, nil)
					if code := ExitCode(res, false); code != want || time.Since(start) > time.Minute {
						t.Errorf("exit %d after %s, want %d: %v", code, time.Since(start), want, res[0].Err)
					}
					for _, r := range res {
						if want == ExitOK {
							continue
						}
						if errors.Is(r.Err, errStuck) != stuck || r.Occupied() == stuck || !stuck && !strings.Contains(fmt.Sprint(r.Err), "burst ls") {
							t.Errorf("%v", r.Err)
						}
					}
				}
				wave(ExitInfra, false, p)
				wave(ExitOK, false, p, profile("two", other))
				if f.Calls("create") != creates || other.Calls("create") != 3 {
					t.Errorf("%d and %d creates", f.Calls("create")-creates, other.Calls("create"))
				}
				down := providertest.NewFake("c")
				down.Fail = refusePreflight(provider.FaultAuth)
				wave(ExitInfra, false, p, profile("three", down))
				time.Sleep(time.Until(first.Expires)) // now the first of the two is a debt
				wave(ExitDebt, true, p)
			})
		})
	}
}

// TestACooldownOpensNoSlotOfASession: the cloud refuses as well and names a time, but no wait ends a session.
func TestACooldownOpensNoSlotOfASession(t *testing.T) {
	for name, tt := range map[string]struct {
		debt bool
		want int
	}{"only sessions": {false, ExitInfra}, "a session and a debt": {true, ExitDebt}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				p := profile("one", f)
				p.Account.MaxLive = 1
				if tt.debt {
					p.Account.MaxLive = 2
				}
				l := newLab(t, p)
				l.session(p, 4*time.Hour, true)
				if tt.debt {
					l.session(p, 4*time.Hour, false)
				}
				f.Fail = func(op string, _ int) error {
					if op == "preflight" {
						return &provider.Fault{Kind: provider.FaultCapacity, Effect: provider.EffectRejected, Op: op, RetryAfter: time.Minute}
					}
					return nil
				}
				l.restart(p)
				asked, creates, start := f.Calls("preflight"), f.Calls("create"), time.Now()
				res := l.wave(t.Context(), 3, nil)
				if n := f.Calls("preflight") - asked; ExitCode(res, false) != tt.want || n != 1 || time.Since(start) > time.Second || f.Calls("create") != creates {
					t.Errorf("exit %d after %s and %d preflights: %v", ExitCode(res, false), time.Since(start), n, res[0].Err)
				}
				for _, r := range res {
					if r.Occupied() == tt.debt || errors.Is(r.Err, errStuck) != tt.debt {
						t.Errorf("%v", r.Err)
					}
				}
				if up := l.engine.Up(t.Context(), spec(nil)); up.Occupied() == tt.debt || up.ExitCode(false) != tt.want {
					t.Errorf("up: %+v", up)
				}
			})
		})
	}
}

// TestAFullWindowOpensNoSlotOfASession: the lane waits for the next start of this hour, and meanwhile a session
// takes the last slot.
func TestAFullWindowOpensNoSlotOfASession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		p := profile("one", f)
		p.Account.MaxLive = 1
		l := newLab(t, p)
		l.engine.Preflight(t.Context(), nil)
		l.session(p, 4*time.Hour, true)
		l.engine.gate.apply(p, gateEvent{kind: windowFilled, again: time.Now().Add(time.Hour)})
		start := time.Now()
		if _, _, err := l.engine.gate.place(t.Context(), l.engine.profiles, lease.Lease{Pool: l.pool}, time.Hour); !errors.Is(err, errOccupied) || errors.Is(err, errStuck) || time.Since(start) > time.Second {
			t.Errorf("%v after %s", err, time.Since(start))
		}
	})
}

func TestAWorkerNextToASessionIsWorthTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Duration = 5 * time.Minute })
		p := profile("one", f)
		p.Account.MaxLive = 2
		l := newLab(t, p)
		l.session(p, 4*time.Hour, true)
		if res := l.wave(t.Context(), 3, nil); ExitCode(res, false) != ExitOK {
			t.Errorf("exit %d: %v", ExitCode(res, false), res[0].Err)
		}
	})
}

func spec(change func(*SessionSpec)) SessionSpec {
	s := SessionSpec{Name: "dev", Profile: "one", Size: provider.SizeSmall, TTL: 4 * time.Hour}
	if change != nil {
		change(&s)
	}
	return s
}

func withHook(s *SessionSpec) { s.Hook = &guest.Hook{Command: "true", Timeout: 45 * time.Second} }

func TestUpHandsOverAnOpenSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.BootPolls = 2
		p := profile("one", f)
		p.Account.MaxLive = 1
		l := newLab(t, p)
		got := l.engine.Up(t.Context(), spec(nil))
		ls := l.only()
		if got.Err != nil || got.ExitCode(false) != ExitOK || !ls.Managed(time.Now()) || ls.Version != 2 || ls.Name != "dev" || ls.RemoteID == "" || len(f.IDs()) != 1 || f.Calls("put") != 0 || f.Calls("delete") != 0 {
			t.Fatalf("%+v, %+v, %d uploads, %d deletes", got, ls, f.Calls("put"), f.Calls("delete"))
		}
		held, free, err := l.store.TryAcquire(ls.ID)
		if !free || err != nil {
			t.Fatal("the lease is still locked", err)
		}
		held.Release(t.Context())
		if again := l.engine.Up(t.Context(), spec(func(s *SessionSpec) { s.Name = "other" })); !again.Occupied() || again.ExitCode(false) != ExitInfra || again.Lease.ID != "" {
			t.Errorf("the slot isn't held: %+v", again)
		}
		if again := l.engine.Up(t.Context(), spec(nil)); !errors.Is(again.Err, lease.ErrNameTaken) {
			t.Errorf("the name isn't held: %+v", again)
		}
		if _, err := l.engine.Collect(t.Context(), nil, ls.ID, Source{}, true); !errors.Is(err, ErrSession) || f.Calls("delete") != 0 {
			t.Errorf("collect: %v", err)
		}
	})
}

// TestUpRefusesAnEndlessSession: none of these reaches the cloud.
func TestUpRefusesAnEndlessSession(t *testing.T) {
	strict, agent := func(*provider.Traits) {}, func(t *provider.Traits) { t.Posture = provider.PostureAgentProxy }
	for name, tt := range map[string]struct {
		ttl    time.Duration
		traits func(*provider.Traits)
		native bool
		ok     bool
	}{
		"no ttl":                            {0, strict, false, false},
		"a negative ttl":                    {-time.Hour, strict, false, false},
		"4m":                                {4 * time.Minute, strict, false, false},
		"5m":                                {5 * time.Minute, strict, false, true},
		"24h":                               {24 * time.Hour, strict, false, true},
		"25h":                               {25 * time.Hour, func(t *provider.Traits) { t.MaxTTL = 100 * time.Hour }, false, false},
		"more than the cloud gives":         {2 * time.Hour, func(t *provider.Traits) { t.MaxTTL = time.Hour }, false, false},
		"an agent for 12h":                  {12 * time.Hour, agent, false, true},
		"an agent for 13h":                  {13 * time.Hour, agent, false, false},
		"a login for 13h":                   {13 * time.Hour, func(t *provider.Traits) { t.Posture = provider.PostureAgentLogin }, false, false},
		"no backstop":                       {time.Hour, func(t *provider.Traits) { t.Backstop = provider.BackstopNone }, false, false},
		"only an idle one":                  {time.Hour, func(t *provider.Traits) { t.Backstop = provider.BackstopIdleOnly }, false, false},
		"a stop":                            {time.Hour, func(t *provider.Traits) { t.Backstop = provider.BackstopHardStop }, false, true},
		"a stop, but the policy wants more": {time.Hour, func(t *provider.Traits) { t.Backstop = provider.BackstopHardStop }, true, false},
		"a delete, as the policy wants":     {time.Hour, strict, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				tt.traits(&f.T)
				p := profile("one", f)
				p.NativeDelete = tt.native
				l := newLab(t, p)
				_, err := l.engine.CheckSession("one", tt.ttl, 0)
				got := l.engine.Up(t.Context(), spec(func(s *SessionSpec) { s.TTL = tt.ttl }))
				if (err == nil) != tt.ok || (got.Err == nil) != tt.ok {
					t.Errorf("%v, %v", err, got.Err)
				}
				if leases, _ := l.store.List(); !tt.ok && (f.Calls("preflight") != 0 || f.Calls("create") != 0 || len(leases) != 0) {
					t.Errorf("the cloud was asked: %d preflights, %d creates, %d leases", f.Calls("preflight"), f.Calls("create"), len(leases))
				}
			})
		})
	}
}

// TestUpBelievesOnlyTheSandboxItself: a cloud that sets no end, or a wrong one, gets no command.
func TestUpBelievesOnlyTheSandboxItself(t *testing.T) {
	after := func(d time.Duration) func(provider.Owner) time.Time {
		return func(o provider.Owner) time.Time { return o.Expires.Add(d) }
	}
	for name, tt := range map[string]struct {
		cutoff func(provider.Owner) time.Time
		code   string
	}{
		"none":       {func(provider.Owner) time.Time { return time.Time{} }, "no_cutoff"},
		"too early":  {after(-time.Second), "wrong_cutoff"},
		"exact":      {after(0), ""},
		"the latest": {after(cutoffSlack), ""},
		"too late":   {after(cutoffSlack + time.Second), "wrong_cutoff"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				f.Cutoff = tt.cutoff
				l := newLab(t, profile("one", f))
				got := l.engine.Up(t.Context(), spec(withHook))
				if tt.code == "" {
					if got.Err != nil {
						t.Error(got.Err)
					}
					return
				}
				if got.ExitCode(false) != ExitInfra || provider.AsFault(got.Err).Code != tt.code || f.Calls("exec") != 0 || f.Calls("put") != 0 || len(f.IDs()) != 0 || l.only().Phase != lease.Deleted {
					t.Errorf("exit %d, %v, %d commands, left %v, %+v", got.ExitCode(false), got.Err, f.Calls("exec"), f.IDs(), l.only())
				}
			})
		})
	}
}

// TestUpLooksAgainBeforeTheHandoff: the sandbox changes while its hook runs.
func TestUpLooksAgainBeforeTheHandoff(t *testing.T) {
	for name, change := range map[string]func(l *lab, f *providertest.Fake, id string){
		"unhealthy": func(_ *lab, f *providertest.Fake, id string) {
			f.Edit(id, func(sb *provider.Sandbox) { sb.Unhealthy = true })
		},
		"stopped": func(_ *lab, f *providertest.Fake, id string) {
			f.Edit(id, func(sb *provider.Sandbox) { sb.Phase = provider.PhaseInactive })
		},
		"no cutoff": func(_ *lab, f *providertest.Fake, _ string) {
			f.Cutoff = func(provider.Owner) time.Time { return time.Time{} }
		},
		"no time": func(l *lab, _ *providertest.Fake, _ string) {
			time.Sleep(time.Until(l.only().Expires.Add(-handoffMargin)))
		},
		"a canceling": func(l *lab, _ *providertest.Fake, _ string) { l.store.RequestCancel(l.only().ID) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				l := newLab(t, profile("one", f))
				f.NewGuest = scripted(func(id string, g *providertest.ScriptedGuest) {
					g.Steps = func(step string) error {
						if step == "hook" {
							change(l, f, id)
						}
						return nil
					}
				})
				got := l.engine.Up(t.Context(), spec(withHook))
				if ls := l.only(); got.ExitCode(false) != ExitInfra || len(f.IDs()) != 0 || ls.Phase != lease.Deleted || !ls.OpenedAt.IsZero() {
					t.Errorf("exit %d, %v, left %v, %+v", got.ExitCode(false), got.Err, f.IDs(), ls)
				}
			})
		})
	}
}

func TestUpStopsAnywhereWithoutALeftover(t *testing.T) {
	for _, op := range []string{"preflight", "create", "inspect", "exec", "put"} {
		for name, refuse := range map[string]bool{"and the cloud deletes": false, "and the cloud deletes nothing": true} {
			t.Run(op+" "+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := providertest.NewFake("a")
					l := newLab(t, profile("one", f))
					ctx, stop := context.WithCancel(t.Context())
					defer stop()
					f.OnCall = func(got string, _ provider.Ref) {
						if got == op {
							stop()
						}
					}
					f.Fail = func(got string, _ int) error {
						if got == "delete" && refuse {
							return fault(provider.FaultTerminal, provider.EffectRejected)
						}
						return nil
					}
					got := l.engine.Up(ctx, spec(withHook))
					want := ExitInterrupted
					if refuse && len(f.IDs()) > 0 || op == "create" { // nobody knows what a create without a reply made
						want = ExitDebt
					}
					if code := got.ExitCode(ctx.Err() != nil); code != want || !refuse && len(f.IDs()) != 0 {
						t.Errorf("exit %d, want %d: %v, left %v", code, want, got.Err, f.IDs())
					}
				})
			})
		}
	}
}

// TestUpDeletesWhatItCannotHandOver: the disk refuses the handoff, and later takes the deletion or not.
func TestUpDeletesWhatItCannotHandOver(t *testing.T) {
	for name, heals := range map[string]bool{"the disk recovers": true, "the disk stays full": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, full := providertest.NewFake("a"), errors.New("disk full")
				l := newLab(t, profile("one", f))
				inspects := 0
				f.OnCall = func(op string, _ provider.Ref) {
					leases, _ := l.store.List()
					if len(leases) == 0 {
						return
					}
					dir := l.store.Path(leases[0].ID)
					if op == "inspect" {
						inspects++
					}
					switch {
					case op == "inspect" && inspects == 3: // the last one before the handoff
						l.store.Disk().Spoil(dir, full)
					case op == "inspect" && inspects == 4 && heals:
						l.store.Disk().Spoil(dir, nil)
					case op == "delete" && leases[0].Phase != lease.Deleting:
						t.Error("the cloud hears of a deletion before the disk does")
					}
				}
				got := l.engine.Up(t.Context(), spec(nil))
				if !errors.Is(got.Err, full) || !got.Lease.OpenedAt.IsZero() {
					t.Errorf("%+v", got)
				}
				if heals && (got.ExitCode(false) != ExitInfra || len(f.IDs()) != 0) || !heals && (got.ExitCode(false) != ExitDebt || f.Calls("delete") != 0) {
					t.Errorf("exit %d after %d deletes, left %v", got.ExitCode(false), f.Calls("delete"), f.IDs())
				}
				if heals {
					return
				}
				l.store.Disk().Spoil(l.store.Path(l.only().ID), nil)
				if rep := l.sweep(f, false); !slices.Equal(reasons(rep), []string{"delete:unfinished_session"}) || len(f.IDs()) != 0 {
					t.Errorf("the next sweep: %+v", rep.Accounts)
				}
			})
		})
	}
}

// TestAHookRunsAtMostOnce: whatever goes wrong, nobody sends it again, and none of its words leave.
func TestAHookRunsAtMostOnce(t *testing.T) {
	const loud = "sk-very-secret-words"
	for name, tt := range map[string]struct {
		reply string
		err   error
		code  string
		exit  int
	}{
		"good":                 {"H1 ok\n", nil, "", ExitOK},
		"a failure":            {"H0 exit_3\n", nil, guest.HookFailed, ExitJobFailed},
		"too slow":             {"H0 timed_out\n", nil, guest.HookTimedOut, ExitInfra},
		"it ran before":        {"H0 ran_before\n", nil, guest.HookUnconfirmed, ExitInfra},
		"no reply":             {"\n", nil, guest.HookUnconfirmed, ExitInfra},
		"more than the reply":  {"H1 ok\n" + loud, nil, guest.HookUnconfirmed, ExitInfra},
		"words for a reply":    {"H0 exit_" + loud, nil, guest.HookUnconfirmed, ExitInfra},
		"the connection broke": {"", &provider.Fault{Kind: provider.FaultRetryable, Op: "exec", Err: errors.New(loud)}, guest.HookUnconfirmed, ExitInfra},
		"a rate limit":         {"", &provider.Fault{Kind: provider.FaultRateLimited, Op: "exec", RetryAfter: time.Second, Err: errors.New(loud)}, guest.HookUnconfirmed, ExitInfra},
		"no fault at all":      {"", errors.New(loud), guest.HookUnconfirmed, ExitInfra},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, hooks := providertest.NewFake("a"), 0
				var vm *providertest.ScriptedGuest
				f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) {
					vm, g.Hook = g, tt.reply
					g.Steps = func(step string) error {
						if step != "hook" {
							return nil
						}
						hooks++
						return tt.err
					}
				})
				l := newLab(t, profile("one", f))
				got := l.engine.Up(t.Context(), spec(func(s *SessionSpec) {
					s.Hook = &guest.Hook{Command: "start me", Env: []guest.EnvVar{{Key: "BURST_HOOK_PORT", Value: "a'b"}}, Timeout: 45 * time.Second}
				}))
				if hooks != 1 || got.ExitCode(false) != tt.exit || tt.code != "" && (provider.AsFault(got.Err).Code != tt.code || len(f.IDs()) != 0) {
					t.Errorf("%d calls, exit %d, %v, left %v", hooks, got.ExitCode(false), got.Err, f.IDs())
				}
				if string(vm.File(guest.ScriptFile)) != "start me\n" || string(vm.File(guest.EnvFile)) != "export BURST_HOOK_PORT='a'\\''b'\n" || vm.File(guest.SourceFile) != nil {
					t.Errorf("%q %q", vm.File(guest.ScriptFile), vm.File(guest.EnvFile))
				}
				raw, _ := l.store.Disk().ReadFile(l.store.Path(l.only().ID, "lease.json"))
				if all := fmt.Sprintf("%v %s %+v", got.Err, raw, l.events); strings.Contains(all, loud) {
					t.Errorf("the words of the hook are in %s", all)
				}
			})
		})
	}
}

func TestUpScansAnAgentBeforeItsHook(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.T.Posture = provider.PostureAgentLogin
		f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Login = ".npmrc" })
		l := newLab(t, profile("one", f))
		got := l.engine.Up(t.Context(), spec(withHook))
		if provider.AsFault(got.Err).Kind != provider.FaultIsolation || f.Calls("put") != 0 || len(f.IDs()) != 0 {
			t.Errorf("%v, %d uploads, left %v", got.Err, f.Calls("put"), f.IDs())
		}
	})
}

func TestUpSendsTheSourceOnlyOnRequest(t *testing.T) {
	t.Parallel()
	f := shellFake(t)
	if bin := providertest.HookTimeoutBin(t); bin != "" {
		f.NewGuest = func(string) providertest.Guest {
			g := providertest.NewShellGuest(t)
			g.Bin = bin
			return g
		}
	}
	l := newDiskLab(t, profile("one", f))
	l.realSource()
	got := l.engine.Up(t.Context(), spec(func(s *SessionSpec) {
		s.Source = &l.src
		s.Hook = &guest.Hook{Command: `[ "$(cat a.txt)" = one ]`, Timeout: 30 * time.Second}
	}))
	if got.Err != nil || got.Lease.Wave != "" || f.Calls("put") != 2 {
		t.Errorf("%+v, %d uploads", got, f.Calls("put"))
	}
}

func TestCloseEndsASession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.DeletePolls = 2
		p := profile("one", f)
		p.Account.MaxLive = 1
		l := newLab(t, p)
		ls := l.session(p, 4*time.Hour, true)
		if _, err := l.engine.Close(t.Context(), nil, ls.ID, "other"); !errors.Is(err, lease.ErrNotFound) || f.Calls("delete") != 0 {
			t.Errorf("another name: %v", err)
		}
		l.restart(profile("reap-main", f)) // the profile of the session has left the config
		f.OnCall = func(op string, _ provider.Ref) {
			if op == "delete" && l.only().Phase != lease.Deleting {
				t.Error("the cloud hears of it before the disk does")
			}
		}
		got, err := l.engine.Close(t.Context(), nil, ls.ID, "")
		if err != nil || got.Phase != lease.Deleted || got.Outcome != lease.OutcomeCanceled || len(f.IDs()) != 0 {
			t.Errorf("%+v %v", got, err)
		}
		calls := f.Calls("inspect") + f.Calls("list") + f.Calls("delete")
		if _, err := l.engine.Close(t.Context(), nil, ls.ID, ""); err != nil || f.Calls("inspect")+f.Calls("list")+f.Calls("delete") != calls {
			t.Errorf("once more: %v", err)
		}
		l.restart(p)
		if again := l.session(p, time.Hour, true); again.ID == "" {
			t.Error("the slot isn't free")
		}
	})
}

func TestCloseTouchesNothingInDoubt(t *testing.T) {
	full := errors.New("disk full")
	refuse := func(op string) func(*lab, *providertest.Fake, lease.Lease) {
		return func(_ *lab, f *providertest.Fake, _ lease.Lease) {
			f.Fail = func(got string, _ int) error {
				if got == op {
					return fault(provider.FaultTerminal, provider.EffectRejected)
				}
				return nil
			}
		}
	}
	for name, tt := range map[string]struct {
		setup   func(l *lab, f *providertest.Fake, ls lease.Lease)
		deletes int
		foreign bool
	}{
		"the disk is full": {func(l *lab, _ *providertest.Fake, ls lease.Lease) { l.store.Disk().Spoil(l.store.Path(ls.ID), full) }, 0, false},
		"forged labels": {func(_ *lab, f *providertest.Fake, ls lease.Lease) {
			f.Edit(ls.RemoteID, func(sb *provider.Sandbox) {
				sb.RawLabels[provider.LabelExpires] = "1000000000"
				sb.Owner = provider.OwnerFromLabels(f.Key, sb.RawLabels)
			})
		}, 0, true},
		"the labels of another lease": {func(l *lab, f *providertest.Fake, ls lease.Lease) { relabel(f, ls.RemoteID, l.stranger(l.pool)) }, 0, true},
		"a copy": {func(_ *lab, f *providertest.Fake, ls lease.Lease) {
			var twin provider.Sandbox
			f.Edit(ls.RemoteID, func(sb *provider.Sandbox) { twin = *sb })
			twin.ID = "copy"
			f.Add(twin)
		}, 0, true},
		"a broken list":        {refuse("list"), 0, false},
		"no answer":            {refuse("inspect"), 0, true},
		"the cloud refuses":    {refuse("delete"), 3, false},
		"the deletion is slow": {func(_ *lab, f *providertest.Fake, _ lease.Lease) { f.DeletePolls = 1 << 20 }, 1, false},
		"the config guards it": {func(l *lab, f *providertest.Fake, ls lease.Lease) {
			l.restart(profile("one", provider.Protect(f, []string{ls.RemoteID})))
		}, 0, true},
		"the config guards one with a region": {func(l *lab, f *providertest.Fake, ls lease.Lease) {
			l.rewrite(ls.ID, func(ls *lease.Lease) { ls.RemoteID = "fra/vm_1" })
			l.restart(profile("one", provider.Protect(f, []string{"fra/vm_1"})))
		}, 0, true},
		"no key for its cloud": {func(l *lab, _ *providertest.Fake, _ lease.Lease) {
			l.restart(profile("one", providertest.NewFake("b")))
		}, 0, false},
		"another reap holds it": {func(l *lab, _ *providertest.Fake, ls lease.Lease) { l.store.TryAcquire(ls.ID) }, 0, false},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				p := profile("one", f)
				l := newLab(t, p)
				ls := l.session(p, 4*time.Hour, true)
				tt.setup(l, f, ls)
				calls := f.Calls("inspect") + f.Calls("list")
				got, err := l.engine.Close(t.Context(), nil, ls.ID, "")
				if err == nil || !got.Debt() || f.Calls("delete") != tt.deletes || errors.Is(err, errForeign) != tt.foreign || (len(l.log("alert")) == 1) != tt.foreign {
					t.Errorf("%v, %d deletes, %+v, alerts %v", err, f.Calls("delete"), got, l.log("alert"))
				}
				if strings.HasPrefix(name, "the config guards") && f.Calls("inspect")+f.Calls("list") != calls {
					t.Error("the cloud was asked about a protected sandbox")
				}
			})
		})
	}
}

// TestCloseLooksAgainUnderTheLock: between the first look and the lock another process may have written the lease.
func TestCloseLooksAgainUnderTheLock(t *testing.T) {
	for name, tt := range map[string]struct {
		change func(*lease.Lease)
		name   string
		want   error
	}{
		"a job":        {func(ls *lease.Lease) { ls.Version, ls.Kind, ls.OpenedAt = 1, lease.KindJob, time.Time{} }, "", ErrNoSession},
		"another pool": {func(ls *lease.Lease) { ls.Pool = "pfedcba9876543210" }, "", lease.ErrNotFound},
		"another name": {func(ls *lease.Lease) { ls.Name = "other" }, "dev", lease.ErrNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				p := profile("one", f)
				l := newLab(t, p)
				ls := l.session(p, 4*time.Hour, true)
				l.rewrite(ls.ID, tt.change)
				held, ok, err := l.store.TryAcquire(ls.ID)
				if !ok || err != nil {
					t.Fatal(ok, err)
				}
				calls := f.Calls("inspect") + f.Calls("list")
				got, err := l.engine.closeHeld(t.Context(), nil, held, tt.name)
				if !errors.Is(err, tt.want) || got.Phase != lease.Ready || l.only().Phase != lease.Ready || f.Calls("delete") != 0 || f.Calls("inspect")+f.Calls("list") != calls {
					t.Errorf("%v, %d deletes, %+v", err, f.Calls("delete"), l.only())
				}
			})
		})
	}
}

func TestCloseAfterACrashedStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		p := profile("one", f)
		l := newLab(t, p)
		ls := l.session(p, 4*time.Hour, false)
		held, _, _ := l.store.TryAcquire(ls.ID)
		start := time.Now()
		if _, err := l.engine.Close(t.Context(), nil, ls.ID, ""); !errors.Is(err, ErrBooting) || time.Since(start) > time.Second || f.Calls("delete") != 0 {
			t.Errorf("while it starts: %v", err)
		}
		held.Release(t.Context())
		if got, err := l.engine.Close(t.Context(), nil, ls.ID, ""); err != nil || got.Phase != lease.Deleted || len(f.IDs()) != 0 {
			t.Errorf("%+v %v", got, err)
		}
		lost := l.session(p, 4*time.Hour, false)
		l.rewrite(lost.ID, func(ls *lease.Lease) { ls.Phase, ls.RemoteID, ls.WorkDir = lease.Creating, "", "" })
		if got, err := l.engine.Close(t.Context(), nil, lost.ID, ""); err != nil || got.Phase != lease.Deleted || len(f.IDs()) != 0 {
			t.Errorf("a create without its reply: %+v %v", got, err)
		}
		job := l.halt(lease.Running)
		if _, err := l.engine.Close(t.Context(), nil, job.ID, ""); !errors.Is(err, ErrNoSession) || len(f.IDs()) != 1 {
			t.Errorf("a job: %v", err)
		}
	})
}
