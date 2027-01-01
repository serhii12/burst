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
	for name, tt := range map[string]struct{ hidden, held bool }{"listed": {}, "listed, with a live holder": {held: true}, "off the list": {hidden: true}} {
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
				if got := l.only(); !tt.held && (got.Phase != lease.Deleted || got.Outcome != lease.OutcomeExpired) {
					t.Errorf("%+v", got)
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
