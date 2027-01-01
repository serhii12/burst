package engine

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/guest"
	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
	"github.com/serhii12/burst/internal/source"
)

func reapOptions() ReapOptions {
	return ReapOptions{Skew: 2 * time.Minute, OrphanGrace: 15 * time.Minute, CreateGrace: 10 * time.Minute, PerAccount: 40 * time.Second}
}

// halt starts one job and stops the controller at a phase, as SIGKILL would:
// the kernel lock goes away and nothing else happens.
func (l *lab) halt(at lease.Phase) lease.Lease {
	l.t.Helper()
	e, ctx := l.engine, l.t.Context()
	tk := task("echo two >> a.txt; echo hi")
	draft := lease.Lease{Wave: l.src.Wave, Pool: l.pool, Name: "t", NoPatch: l.repo == ""}
	held, p, err := e.gate.place(ctx, e.profiles, draft, 45*time.Minute)
	if err != nil {
		l.t.Fatal(err)
	}
	defer held.Release(ctx)
	r := newRun(e, held, p, l.src)
	r.turns.upload = make(chan struct{}, 1)
	step := func(err error) {
		l.t.Helper()
		if err != nil {
			l.t.Fatal(err)
		}
	}
	if at == lease.Reserved {
		return held.Lease()
	}
	step(r.create(ctx, provider.SizeSmall, 45*time.Minute, 1))
	if at == lease.Creating {
		// Go back to the moment before the ID was stored.
		file := l.store.Path(held.Lease().ID, "lease.json")
		raw, _ := l.store.Disk().ReadFile(file)
		s := strings.Replace(string(raw), `"phase": "ready"`, `"phase": "creating"`, 1)
		s = strings.Replace(s, `"remote_id": "`+held.Lease().RemoteID+`"`, `"remote_id": ""`, 1)
		l.store.Disk().WriteAtomic(file, []byte(s), 0o600, false)
		got, _ := l.store.Get(held.Lease().ID)
		return got
	}
	if at == lease.Ready {
		return held.Lease()
	}
	step(r.prepare(ctx, tk))
	step(held.Apply(lease.JobBegins{MaxLog: 1 << 20}))
	step(r.guest.Start(ctx))
	if at == lease.Collecting {
		one := 1
		step(held.Apply(lease.JobEnds{Work: lease.Work{Outcome: lease.OutcomeJobFailed, Exit: &one, Detail: "exit 1"}}))
	}
	if at == lease.Deleting {
		step(held.Apply(lease.DeletionBegins{}))
	}
	return held.Lease()
}

// received takes a fresh lease to the moment at which its patch is here.
func (l *lab) received(held *lease.Held, sum string, work lease.Work) {
	l.t.Helper()
	for _, ev := range []lease.Event{
		lease.CreateBegins{Attempt: 1}, lease.RemoteNamed{ID: "vm"}, lease.BootEnds{WorkDir: "/w"}, lease.JobBegins{}, lease.JobEnds{Work: work}, lease.PatchReceived{SHA256: sum, Work: work},
	} {
		if err := held.Apply(ev); err != nil {
			l.t.Fatal(err)
		}
	}
}

func reasons(rep ReapReport) []string {
	var out []string
	for _, a := range rep.Accounts {
		for _, i := range a.Items {
			out = append(out, i.Action+":"+i.Reason)
		}
	}
	slices.Sort(out)
	return out
}

func TestReapMatrix(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		setup func(l *lab, f *providertest.Fake) (after time.Duration, o func(*ReapOptions))
		want  []string
		left  int
		code  int
	}{
		{"empty account", func(*lab, *providertest.Fake) (time.Duration, func(*ReapOptions)) { return 0, nil }, nil, 0, 0},
		{"fresh orphan waits for collect", func(l *lab, _ *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Running)
			return time.Minute, nil
		}, []string{"keep:collect_grace"}, 1, 0},
		{"old orphan", func(l *lab, _ *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Running)
			return 16 * time.Minute, nil
		}, []string{"delete:orphaned"}, 0, 0},
		{"dead during create", func(l *lab, _ *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Creating)
			return 0, nil
		}, []string{"delete:abandoned_create"}, 0, 0},
		{"dead during delete", func(l *lab, _ *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Deleting)
			return 0, nil
		}, []string{"delete:finish_delete"}, 0, 0},
		{"expired", func(l *lab, _ *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Running)
			return 48 * time.Minute, nil
		}, []string{"delete:expired"}, 0, 0},
		{"inside the clock tolerance", func(l *lab, _ *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Running)
			return 46 * time.Minute, func(o *ReapOptions) { o.Stateless = true }
		}, []string{"keep:active_foreign"}, 1, 0},
		{"hub deletes for a closed laptop", func(l *lab, _ *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Running)
			return 48 * time.Minute, func(o *ReapOptions) { o.Stateless = true }
		}, []string{"delete:expired"}, 0, 0},
		{"unhealthy", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			f.Edit(l.halt(lease.Running).RemoteID, func(sb *provider.Sandbox) { sb.Unhealthy = true })
			return 0, func(o *ReapOptions) { o.Stateless = true }
		}, []string{"delete:unhealthy"}, 0, 0},
		{"another host", func(l *lab, _ *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.store.Disk().RemoveAll(l.store.Path(l.halt(lease.Running).ID))
			return 0, nil
		}, []string{"keep:other_host"}, 1, 0},
		{"live holder", func(l *lab, _ *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.store.TryAcquire(l.halt(lease.Running).ID) // a sleeping laptop keeps this lock
			return 20 * time.Minute, nil
		}, []string{"keep:live_holder"}, 1, 0},
		{"expiry beats a live holder", func(l *lab, _ *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.store.TryAcquire(l.halt(lease.Running).ID)
			return 48 * time.Minute, nil
		}, []string{"delete:expired"}, 0, 0},
		{"forged proof", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			f.Edit(l.halt(lease.Running).RemoteID, func(sb *provider.Sandbox) {
				sb.RawLabels[provider.LabelExpires] = "1000000000"
				sb.Owner = provider.OwnerFromLabels(f.Key, sb.RawLabels)
			})
			return 48 * time.Minute, nil
		}, []string{"alert:unverified"}, 1, 1},
		{"malformed labels", func(_ *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			f.Add(provider.Sandbox{ID: "x", RawLabels: map[string]string{}})
			return 0, nil
		}, nil, 1, 0},
		{"no lease label", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			f.Add(provider.Sandbox{ID: "x", RawLabels: map[string]string{provider.LabelPool: l.pool}})
			return 100 * time.Hour, nil
		}, []string{"alert:unverified"}, 1, 1},
		{"no lease label on the sandbox of a dead lease", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			f.Edit(l.halt(lease.Running).RemoteID, func(sb *provider.Sandbox) {
				sb.RawLabels, sb.Owner = map[string]string{provider.LabelPool: l.pool}, provider.Owner{}
			})
			return 48 * time.Minute, nil
		}, []string{"alert:unverified"}, 1, 1},
		{"another lease label on the sandbox of a dead lease", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			f.Edit(l.halt(lease.Deleting).RemoteID, func(sb *provider.Sandbox) {
				sb.RawLabels[provider.LabelLease] = provider.NewLeaseID()
				sb.Owner = provider.OwnerFromLabels(f.Key, sb.RawLabels)
			})
			return 48 * time.Minute, nil
		}, []string{"alert:unverified"}, 1, 1},
		{"copied sandbox", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			ls := l.halt(lease.Running)
			var copied provider.Sandbox
			f.Edit(ls.RemoteID, func(sb *provider.Sandbox) { copied = *sb })
			copied.ID = "copy"
			f.Add(copied)
			return 48 * time.Minute, nil
		}, []string{"alert:duplicate_lease", "alert:duplicate_lease"}, 2, 1},
		{"vanished", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			f.Vanish(l.halt(lease.Running).RemoteID)
			return 0, nil
		}, []string{"close:gone"}, 0, 0},
		{"create that never was, too early", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Creating)
			f.Vanish("vm0001")
			return 20 * time.Minute, nil
		}, nil, 0, 0},
		{"create that never was, expired but too early", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Creating)
			f.Vanish("vm0001")
			return 56 * time.Minute, nil
		}, nil, 0, 0},
		{"create that never was, after expiry", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Creating)
			f.Vanish("vm0001")
			return 58 * time.Minute, nil
		}, []string{"close:never_created"}, 0, 0},
		{"dead before create", func(l *lab, _ *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Reserved)
			return 11 * time.Minute, nil
		}, []string{"close:never_created"}, 0, 0},
		{"delete fails", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Deleting)
			f.Fail = func(op string, _ int) error {
				if op == "delete" {
					return fault(provider.FaultTerminal, provider.EffectRejected)
				}
				return nil
			}
			return 0, nil
		}, []string{"failed:finish_delete"}, 1, 3},
		{"list fails", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			f.Vanish(l.halt(lease.Running).RemoteID)
			f.Fail = func(op string, _ int) error {
				if op == "list" {
					return fault(provider.FaultRetryable, provider.EffectUncertain)
				}
				return nil
			}
			return 48 * time.Minute, nil
		}, nil, 0, 3},
		{"list breaks after the first page", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Running)
			f.ListBreaksAfter = 1 // the missing page could hold a duplicate
			return 48 * time.Minute, nil
		}, nil, 1, 3},
		{"deletion in progress", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			f.Edit(l.halt(lease.Running).RemoteID, func(sb *provider.Sandbox) { sb.Phase = provider.PhaseRemoving })
			return 48 * time.Minute, nil
		}, []string{"pending:removing"}, 1, 3},
		{"deletion takes hours", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Running)
			f.DeletePolls = 1 << 20
			return 48 * time.Minute, nil
		}, []string{"pending:expired"}, 1, 3},
		{"deletion takes hours, no lease here", func(l *lab, f *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Running)
			f.DeletePolls = 1 << 20
			return 48 * time.Minute, func(o *ReapOptions) { o.Stateless = true }
		}, []string{"pending:expired"}, 1, 3},
		{"dry run", func(l *lab, _ *providertest.Fake) (time.Duration, func(*ReapOptions)) {
			l.halt(lease.Running)
			return 48 * time.Minute, func(o *ReapOptions) { o.DryRun = true }
		}, []string{"would_delete:expired"}, 1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				l := newLab(t, profile("one", f), profile("two", f)) // two profiles, one account
				after, change := tt.setup(l, f)
				time.Sleep(after)
				o := reapOptions()
				if change != nil {
					change(&o)
				}
				lists := f.Calls("list")
				rep, err := l.engine.Reap(t.Context(), o)
				if err != nil || !slices.Equal(reasons(rep), tt.want) || len(f.IDs()) != tt.left || rep.ExitCode() != tt.code {
					t.Errorf("got %v left %v exit %d (%v)", reasons(rep), f.IDs(), rep.ExitCode(), err)
				}
				if f.Calls("list")-lists != 1 || len(rep.Accounts) != 1 {
					t.Errorf("%d list calls for one account", f.Calls("list")-lists)
				}
				leases, _ := l.store.List()
				if tt.left == 0 && tt.code == 0 && len(leases) == 1 && !o.Stateless && !strings.HasSuffix(tt.name, "too early") && tt.name != "expiry beats a live holder" {
					if !leases[0].Phase.Terminal() || leases[0].Outcome == lease.OutcomeNone {
						t.Errorf("lease is still %s with outcome %q", leases[0].Phase, leases[0].Outcome)
					}
					l.store.UpdateAccount(t.Context(), f.Key, func(a *lease.Account) error {
						if len(a.Live) != 0 {
							t.Error("the slot is still in use")
						}
						return nil
					})
				}
			})
		})
	}
}

func TestReapStatusAndBusy(t *testing.T) {
	t.Parallel()
	f := providertest.NewFake("a")
	l := newLab(t, profile("one", f))
	l.halt(lease.Deleting)
	if _, err := l.engine.Reap(t.Context(), reapOptions()); err != nil {
		t.Fatal(err)
	}
	st, err := ReadReapStatus(l.store)
	if err != nil || len(st.Accounts) != 1 || st.Accounts[0].Deleted != 1 || time.Since(st.Time) > time.Minute {
		t.Errorf("%+v %v", st, err)
	}
	log, _ := l.store.Disk().ReadFile(filepath.Join(l.store.Dir(), "reap.log"))
	if !strings.Contains(string(log), "delete finish_delete id=vm0001") {
		t.Errorf("log %q", log)
	}
	l.store.Disk().WriteAtomic(filepath.Join(l.store.Dir(), "reap.log"), []byte(strings.Repeat("old line\n", maxReapLog/8)), 0o600, false)
	l.halt(lease.Deleting)
	l.engine.Reap(t.Context(), reapOptions())
	if log, _ = l.store.Disk().ReadFile(filepath.Join(l.store.Dir(), "reap.log")); len(log) > maxReapLog || !strings.HasPrefix(string(log), "old line\n") {
		t.Errorf("log has %d bytes", len(log))
	}
}

func TestSlowCloudDoesNotBlockTheOthers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		slow, good := providertest.NewFake("slow"), providertest.NewFake("good")
		l := newLab(t, profile("good", good), profile("slow", slow))
		l.halt(lease.Deleting)
		slow.Fail = func(string, int) error { time.Sleep(time.Hour); return nil }
		done := make(chan struct{})
		go func() { l.engine.Reap(t.Context(), reapOptions()); close(done) }()
		time.Sleep(10 * time.Second)
		if len(good.IDs()) != 0 {
			t.Error("the good account had to wait")
		}
		<-done
	})
}

func TestCollectAfterACrash(t *testing.T) {
	for _, at := range []lease.Phase{lease.Reserved, lease.Creating, lease.Ready, lease.Running, lease.Deleting} {
		t.Run(string(at), func(t *testing.T) {
			t.Parallel()
			f := shellFake(t)
			l := newDiskLab(t, profile("one", f))
			l.realSource()
			dead := l.halt(at)
			l.restart(profile("one", f)) // a new process
			res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
			if err != nil {
				t.Fatal(err)
			}
			ls := res.Lease
			if !ls.Phase.Terminal() || len(f.IDs()) != 0 {
				t.Fatalf("%+v left %v", ls, f.IDs())
			}
			if at != lease.Running {
				return
			}
			log, _ := os.ReadFile(l.store.Path(ls.ID, "out.log"))
			patch, _ := os.ReadFile(l.store.Path(ls.ID, ls.PatchSHA+".patch"))
			if ls.Outcome != lease.OutcomeOK || string(log) != "hi\n" || strings.Count(string(patch), "+two") != 1 {
				t.Errorf("%+v log %q patch %q", ls, log, patch)
			}
			// Collecting a finished lease only repeats the review.
			if res, err = l.engine.Collect(t.Context(), nil, dead.ID, l.src, false); err != nil || res.Lease.Outcome != lease.OutcomeOK {
				t.Errorf("second collect: %+v %v", res.Lease, err)
			}
		})
	}
}

func TestCollectNeedsTheLock(t *testing.T) {
	f := providertest.NewFake("a")
	l := newLab(t, profile("one", f))
	dead := l.halt(lease.Running)
	held, _, _ := l.store.TryAcquire(dead.ID)
	if _, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false); err != lease.ErrBusy {
		t.Fatalf("err = %v", err)
	}
	time.AfterFunc(300*time.Millisecond, func() { held.Release(t.Context()) })
	if res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, true); err != nil || res.Lease.Outcome != lease.OutcomeOK {
		t.Fatalf("%+v %v", res.Lease, err)
	}
	if _, err := l.engine.Collect(t.Context(), nil, provider.NewLeaseID(), l.src, false); err == nil {
		t.Error("collected an unknown lease")
	}
}

func TestCallIDsNeverRepeat(t *testing.T) {
	f := providertest.NewFake("a")
	l := newLab(t, profile("one", f))
	held, p, _ := l.engine.gate.place(t.Context(), l.engine.profiles, lease.Lease{Pool: l.pool}, time.Hour)
	defer held.Release(t.Context())
	r := newRun(l.engine, held, p, l.src)
	if err := r.create(t.Context(), provider.SizeSmall, time.Hour, 1); err != nil {
		t.Fatal(err)
	}
	g := guest.New(r.exec, "/work/burst", "")
	g.Start(t.Context())
	first := r.seq
	g.Poll(t.Context(), 0)
	g.Poll(t.Context(), 0)
	if r.seq != first+2 {
		t.Errorf("two equal polls used %d call IDs", r.seq-first)
	}
}

// TestReapStaysInItsTime gives an account more work than its time allows. The
// sweep must end on time, start nothing after it, and report the rest as open.
func TestReapStaysInItsTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		l := newLab(t, profile("one", f))
		for range 20 {
			l.halt(lease.Running)
		}
		time.Sleep(48 * time.Minute)
		start := time.Now()
		f.Fail = func(op string, _ int) error {
			if since := time.Since(start); since > 40*time.Second {
				t.Errorf("%s %s after the start", op, since)
			}
			if op == "delete" {
				time.Sleep(3 * time.Second)
			}
			return nil
		}
		rep, err := l.engine.Reap(t.Context(), reapOptions())
		a := rep.Accounts[0]
		if took := time.Since(start); err != nil || took > 45*time.Second {
			t.Errorf("took %s (%v)", took, err)
		}
		if a.Deleted == 0 || a.Pending == 0 || a.Deleted+a.Pending != 20 || a.Deleted != 20-len(f.IDs()) || rep.ExitCode() != ExitDebt {
			t.Errorf("%d deleted, %d pending, %d left, exit %d", a.Deleted, a.Pending, len(f.IDs()), rep.ExitCode())
		}
		f.Fail = nil
		if rep, err = l.engine.Reap(t.Context(), reapOptions()); err != nil || rep.ExitCode() != ExitOK || len(f.IDs()) != 0 {
			t.Errorf("the next sweep: %+v %v", rep.Accounts, err)
		}
	})
}

func TestPendingDeletionKeepsItsEvidence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &hiding{Fake: providertest.NewFake("a")}
		l := newLab(t, profile("one", f))
		l.halt(lease.Running)
		time.Sleep(48 * time.Minute)
		f.DeletePolls = 20
		rep, _ := l.engine.Reap(t.Context(), reapOptions())
		if ls := l.only(); rep.ExitCode() != ExitDebt || ls.DeleteOp == "" || ls.Cleanup != lease.CleanupRemoving || ls.Phase != lease.Deleting {
			t.Fatalf("exit %d %+v", rep.ExitCode(), ls)
		}
		for i := 0; rep.ExitCode() == ExitDebt && i < 10; i++ { // pass B asks the same operation again
			rep, _ = l.engine.Reap(t.Context(), reapOptions())
		}
		if ls := l.only(); ls.Phase != lease.Deleted || ls.Evidence != lease.EvidenceOperation || f.Calls("delete") != 1 {
			t.Errorf("%d deletes, %+v", f.Calls("delete"), ls)
		}
	})
}

// TestStatelessReapFollowsADeletion: the cloud hides the sandbox at once, but
// needs longer than one sweep. Each sweep until the end must report the debt.
func TestStatelessReapFollowsADeletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &hiding{Fake: providertest.NewFake("a")}
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		time.Sleep(48 * time.Minute)
		f.DeletePolls = 8
		o := reapOptions()
		o.Stateless = true
		sweep := func(want int, reason string) {
			t.Helper()
			l.restart(profile("one", f)) // each run of the cron job is a new process
			rep, err := l.engine.Reap(t.Context(), o)
			if err != nil || rep.ExitCode() != want || !slices.Equal(reasons(rep), []string{reason}) {
				t.Fatalf("exit %d, want %d: %+v %v", rep.ExitCode(), want, rep.Accounts, err)
			}
		}
		sweep(ExitDebt, "pending:expired")
		if len(f.IDs()) != 1 {
			t.Fatal("the deletion was too fast for this test")
		}
		sweep(ExitDebt, "pending:finish_delete")
		o.DryRun = true
		sweep(ExitDebt, "pending:finish_delete")
		o.DryRun = false
		f.DeletePolls = 0
		sweep(ExitOK, "delete:finish_delete")
		if open, err := l.store.Receipts(); err != nil || len(open) != 0 || f.Calls("delete") != 1 || len(f.IDs()) != 0 {
			t.Errorf("open %v (%v), %d deletes of %s, left %v", open, err, f.Calls("delete"), dead.RemoteID, f.IDs())
		}
		if rep, err := l.engine.Reap(t.Context(), o); err != nil || rep.ExitCode() != ExitOK || len(rep.Accounts[0].Items) != 0 {
			t.Errorf("%+v %v", rep, err)
		}
	})
}

// TestDeletionIsNotAskedTwice: the sandbox stays in the list while its deletion
// runs. The second sweep must follow the first request, not send another one.
func TestDeletionIsNotAskedTwice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		l := newLab(t, profile("one", f))
		l.halt(lease.Running)
		time.Sleep(48 * time.Minute)
		f.DeletePolls = 8
		o := reapOptions()
		o.Stateless = true
		for i, want := range []int{ExitDebt, ExitOK} {
			if rep, err := l.engine.Reap(t.Context(), o); err != nil || rep.ExitCode() != want || len(rep.Accounts[0].Items) != 1 {
				t.Errorf("sweep %d: exit %d %+v %v", i+1, rep.ExitCode(), rep.Accounts, err)
			}
		}
		if open, _ := l.store.Receipts(); f.Calls("delete") != 1 || len(open) != 0 {
			t.Errorf("%d deletes, open %v", f.Calls("delete"), open)
		}
	})
}

// TestFailedDeletionIsAskedAgain: the cloud gives an operation up. The receipt
// must go, or no sweep would ever send a new request.
func TestFailedDeletionIsAskedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &givingUp{Fake: providertest.NewFake("a")}
		l := newLab(t, profile("one", f))
		l.halt(lease.Running)
		time.Sleep(48 * time.Minute)
		f.DeletePolls = 1
		o := reapOptions()
		o.Stateless = true
		for i, want := range []int{ExitDebt, ExitOK} {
			if rep, err := l.engine.Reap(t.Context(), o); err != nil || rep.ExitCode() != want {
				t.Errorf("sweep %d: exit %d %+v %v", i+1, rep.ExitCode(), rep.Accounts, err)
			}
		}
		if f.Calls("delete") != 2 || len(f.IDs()) != 0 {
			t.Errorf("%d deletes, left %v", f.Calls("delete"), f.IDs())
		}
	})
}

// givingUp fails the first deletion for good.
type givingUp struct{ *providertest.Fake }

func (g *givingUp) Inspect(ctx context.Context, ref provider.Ref) (provider.Observation, error) {
	if ref.DeleteOp != "" && g.Calls("delete") == 1 {
		return provider.Observation{Ref: ref, Phase: provider.PhaseFailed}, &provider.Fault{Effect: provider.EffectAccepted, Op: "delete", Code: "operation_forgotten"}
	}
	return g.Fake.Inspect(ctx, ref)
}

// TestNoRequestWithoutAReceipt: when the intent can't be written down, a lost reply
// would make the sandbox invisible. So nothing leaves, and the sweep fails.
func TestNoRequestWithoutAReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &hiding{Fake: providertest.NewFake("a")}
		l := newLab(t, profile("one", f))
		l.halt(lease.Running)
		time.Sleep(48 * time.Minute)
		f.DeletePolls = 1 << 20
		l.store.Disk().Spoil(filepath.Join(l.store.Dir(), "deletions"), errors.New("disk full"))
		o := reapOptions()
		o.Stateless = true
		rep, err := l.engine.Reap(t.Context(), o)
		if a := rep.Accounts[0]; err != nil || rep.ExitCode() != ExitDebt || f.Calls("delete") != 0 || len(a.Errors) != 1 || !strings.Contains(a.Errors[0], "vm0001") || !strings.Contains(a.Errors[0], "disk full") {
			t.Errorf("%d deletes, %+v %v", f.Calls("delete"), a, err)
		}
		f.DeletePolls = 0
		l.store.Disk().Spoil(filepath.Join(l.store.Dir(), "deletions"), nil)
		if rep, err = l.engine.Reap(t.Context(), o); err != nil || rep.ExitCode() != ExitOK || len(f.IDs()) != 0 {
			t.Errorf("with a working disk: %+v %v", rep.Accounts, err)
		}
	})
}

// TestReapDoesNotWaitForABlockedAccount: another process holds the lock of the
// account for ever. The sandboxes must still go, and the sweep must end in time.
func TestReapDoesNotWaitForABlockedAccount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		l := newLab(t, profile("one", f))
		for range 5 {
			l.halt(lease.Running)
		}
		time.Sleep(48 * time.Minute)
		held, free := make(chan struct{}), make(chan struct{})
		go l.store.UpdateAccount(t.Context(), f.Key, func(*lease.Account) error {
			close(held)
			<-free
			return nil
		})
		<-held
		start := time.Now()
		rep, err := l.engine.Reap(t.Context(), reapOptions())
		if a := rep.Accounts[0]; err != nil || time.Since(start) > 40*time.Second || rep.ExitCode() != ExitDebt || a.Deleted != 5 || a.Pending != 5 || len(f.IDs()) != 0 {
			t.Errorf("exit %d after %s, left %v: %+v %v", rep.ExitCode(), time.Since(start), f.IDs(), a, err)
		}
		close(free)
		synctest.Wait()
		if rep, err := l.engine.Reap(t.Context(), reapOptions()); err != nil || rep.ExitCode() != ExitOK {
			t.Errorf("%+v %v", rep, err)
		}
	})
}

// hiding leaves a sandbox out of the list as soon as its deletion has begun.
type hiding struct{ *providertest.Fake }

func (h *hiding) List(ctx context.Context, pool string) iter.Seq2[provider.Sandbox, error] {
	if h.Calls("delete") == 0 {
		return h.Fake.List(ctx, pool)
	}
	return func(func(provider.Sandbox, error) bool) {}
}

// TestCollectRemembersTheOutcome kills the controller after the job has ended.
// The guest would now tell another story, so the lease must be believed.
func TestCollectRemembersTheOutcome(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a") // its scripted job says exit 0
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Collecting)
		res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
		if ls := res.Lease; err != nil || ls.Outcome != lease.OutcomeJobFailed || ls.Exit == nil || *ls.Exit != 1 || ls.Detail != "exit 1" || ls.Phase != lease.Deleted {
			t.Errorf("%+v %v", ls, err)
		}
	})
}

func TestCollectingStoresTheOutcome(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Exit = 7 })
		l := newLab(t, profile("one", f))
		seen := false
		f.OnCall = func(op string, _ provider.Ref) {
			leases, _ := l.store.List()
			if op == "exec" && len(leases) == 1 && leases[0].Phase == lease.Collecting {
				seen = true
				if ls := leases[0]; ls.Outcome != lease.OutcomeJobFailed || ls.Exit == nil || *ls.Exit != 7 || ls.Detail != "exit 7" {
					t.Errorf("a crash now would lose the outcome: %+v", ls)
				}
			}
		}
		l.wave(t.Context(), 1, func(w *WaveSpec) { w.Tasks[0].NoPatch = false })
		if !seen {
			t.Error("nothing was collected")
		}
	})
}

// TestCollectWithoutItsWave: the manifest is gone. No patch can be made, but the
// machine must still be deleted.
func TestCollectWithoutItsWave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		l := newLab(t, profile("one", f))
		l.repo = "x" // so the job wants a patch
		dead := l.halt(lease.Running)
		res, err := l.engine.Collect(t.Context(), nil, dead.ID, Source{Wave: l.src.Wave, Dir: l.src.Dir}, false)
		if ls := res.Lease; err != nil || ls.Phase != lease.Deleted || len(f.IDs()) != 0 || ls.Outcome != lease.OutcomeInfraFailed || !strings.Contains(ls.Detail, "manifest") || ls.Exit == nil {
			t.Errorf("left %v %+v %v", f.IDs(), ls, err)
		}
	})
}

func TestCollectOfACanceledLeaseStartsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		var steps []string
		f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) {
			g.Duration = time.Hour
			g.Steps = func(step string) error { steps = append(steps, step); return nil }
		})
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		l.store.RequestCancel(dead.ID)
		steps = nil
		res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
		if err != nil || res.Lease.Outcome != lease.OutcomeCanceled || len(f.IDs()) != 0 || slices.Contains(steps, "start") || !slices.Contains(steps, "stop") {
			t.Errorf("%v %+v %v", steps, res.Lease, err)
		}
	})
}

// TestReviewRetryKeepsABadOutcome repeats a review that broke. Only work that
// went well may become ok by it.
func TestReviewRetryKeepsABadOutcome(t *testing.T) {
	for _, tt := range []struct {
		unreviewed bool
		before     lease.Outcome
		after      lease.Outcome
	}{{true, lease.OutcomePatchRejected, lease.OutcomeOK}, {false, lease.OutcomePatchRejected, lease.OutcomePatchRejected}} {
		t.Run(fmt.Sprintf("%s/%v", tt.before, tt.unreviewed), func(t *testing.T) {
			f := providertest.NewFake("a")
			l := newDiskLab(t, profile("one", f))
			l.realSource()
			sum := fmt.Sprintf("%x", sha256.Sum256(nil))
			held, _, err := l.engine.gate.place(t.Context(), l.engine.profiles, lease.Lease{Pool: l.pool, Wave: l.src.Wave}, time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			id, zero := held.Lease().ID, 0
			os.WriteFile(l.store.Path(id, sum+".patch"), nil, 0o600)
			work := lease.Work{Outcome: tt.before, Exit: &zero}
			if tt.unreviewed {
				work.Outcome = lease.OutcomeOK
			}
			l.received(held, sum, work)
			if err := errors.Join(held.Apply(lease.DeletionBegins{}), held.Apply(lease.DeletionProven{Evidence: lease.EvidenceProvider})); err != nil {
				t.Fatal(err)
			}
			if ls := held.Lease(); ls.Outcome != tt.before || ls.Unreviewed != tt.unreviewed {
				t.Fatalf("%+v", ls)
			}
			held.Release(t.Context())
			res, err := l.engine.Collect(t.Context(), nil, id, l.src, false)
			if err != nil || res.Lease.Outcome != tt.after || res.Lease.Verdict != patch.Clean || res.Lease.Unreviewed {
				t.Errorf("%+v %v", res.Lease, err)
			}
		})
	}
}

// TestBrokenReviewIsMarked breaks the review of good work, then repairs it.
func TestBrokenReviewIsMarked(t *testing.T) {
	f := shellFake(t)
	l := newDiskLab(t, profile("one", f))
	l.realSource()
	good := l.src
	l.src.Manifest.ObjectFormat = "sha1"
	f.OnCall = func(op string, _ provider.Ref) {
		if op == "delete" { // after the work, before the review
			os.Rename(source.ObjectsPath(good.Dir), source.ObjectsPath(good.Dir)+".away")
		}
	}
	res := l.wave(t.Context(), 0, func(w *WaveSpec) { w.Tasks = []Task{task("echo two >> a.txt")} })[0]
	os.Rename(source.ObjectsPath(good.Dir)+".away", source.ObjectsPath(good.Dir))
	if ls := res.Lease; ls.Outcome != lease.OutcomePatchRejected || !ls.Unreviewed || ls.Verdict != "" || ls.Phase != lease.Deleted {
		t.Fatalf("%+v", ls)
	}
	again, err := l.engine.Collect(t.Context(), nil, res.Lease.ID, good, false)
	if err != nil || again.Lease.Outcome != lease.OutcomeOK || again.Lease.Verdict != patch.Clean || again.Lease.Unreviewed {
		t.Errorf("%+v %v", again.Lease, err)
	}
}

// TestARetriedReviewIsNeverOkBeforeItsEnd looks at the disk while the review of a finished
// lease runs, and breaks. A kill at that moment must not leave an accepted patch behind.
func TestARetriedReviewIsNeverOkBeforeItsEnd(t *testing.T) {
	f := providertest.NewFake("a")
	l := newDiskLab(t, profile("one", f))
	l.realSource()
	held, _, err := l.engine.gate.place(t.Context(), l.engine.profiles, lease.Lease{Pool: l.pool, Wave: l.src.Wave}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	id := held.Lease().ID
	l.received(held, strings.Repeat("0", 64), lease.Work{Outcome: lease.OutcomeOK}) // there is no such file
	if err := errors.Join(held.Apply(lease.DeletionBegins{}), held.Apply(lease.DeletionProven{Evidence: lease.EvidenceProvider})); err != nil {
		t.Fatal(err)
	}
	held.Release(t.Context())
	looks := 0
	l.engine.events = func(e Event) {
		if e.Kind == "warning" {
			looks++
			if ls := l.stored(id); ls.Outcome != lease.OutcomePatchRejected || !ls.Unreviewed {
				t.Errorf("during the review: %+v", ls)
			}
		}
	}
	res, err := l.engine.Collect(t.Context(), nil, id, l.src, false)
	if err != nil || looks != 1 || res.Lease.Outcome != lease.OutcomePatchRejected || !res.Lease.Unreviewed || res.Lease.Verdict != "" {
		t.Errorf("%d looks, %+v %v", looks, res.Lease, err)
	}
}

// TestAColdCollectNeverStartsTheJob: nobody can tell whether the first start still arrives, so a
// second one could run the job twice.
func TestAColdCollectNeverStartsTheJob(t *testing.T) {
	for name, tt := range map[string]struct {
		arrives time.Duration // of the first start, after the controller died. Zero is never
		change  func(*lease.Lease)
		outcome lease.Outcome
		detail  string
		took    time.Duration // at most
		exports int
	}{
		"the start never left":       {0, nil, lease.OutcomeInfraFailed, "start_unconfirmed", 15 * time.Second, 0},
		"the start arrives late":     {5 * time.Second, nil, lease.OutcomeOK, "", 4 * time.Minute, 1},
		"a confirmed start vanished": {0, func(l *lease.Lease) { l.StartAck = true }, lease.OutcomeInfraFailed, "wrapper_lost", 5 * time.Second, 1},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				var g *providertest.ScriptedGuest
				var mu sync.Mutex
				var steps []string
				f.NewGuest = scripted(func(_ string, made *providertest.ScriptedGuest) {
					g = made
					g.Duration = 3 * time.Minute
					g.Steps = func(step string) error { mu.Lock(); defer mu.Unlock(); steps = append(steps, step); return nil }
				})
				l := newLab(t, profile("one", f))
				dead := l.halt(lease.Ready)
				l.rewrite(dead.ID, func(ls *lease.Lease) {
					ls.Phase, ls.RunUntil, ls.Reports = lease.Running, time.Now().Add(10*time.Minute), []string{"out"}
					if tt.change != nil {
						tt.change(ls)
					}
				})
				if tt.arrives > 0 {
					time.AfterFunc(tt.arrives, func() {
						g.Exec(context.WithoutCancel(t.Context()), provider.Command{Script: "# burst:start\n"})
					})
				}
				l.restart(profile("one", f))
				start, late := time.Now(), 0
				if tt.arrives > 0 {
					late = 1 // the one of the dead controller
				}
				res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
				ls := res.Lease
				if err != nil || ls.Outcome != tt.outcome || !strings.Contains(ls.Detail, tt.detail) || ls.Phase != lease.Deleted || len(f.IDs()) != 0 || time.Since(start) > tt.took {
					t.Errorf("after %s: %+v %v", time.Since(start), ls, err)
				}
				mu.Lock()
				defer mu.Unlock()
				count := func(want string) (n int) {
					for _, step := range steps {
						if step == want {
							n++
						}
					}
					return n
				}
				if count("start") != late || count("poll") == 0 || count("export") != tt.exports || (late == 1) != (ls.StartAck && tt.change == nil) {
					t.Errorf("%v, %+v", steps, ls)
				}
			})
		})
	}
}

// TestAColdCollectKeepsTheDeadlineOfTheJob: the job had ten minutes, and its sandbox lives for much
// longer. One that ended in time stays good, however late somebody asks.
func TestAColdCollectKeepsTheDeadlineOfTheJob(t *testing.T) {
	for name, tt := range map[string]struct {
		takes, asleep, took time.Duration
		log, read           int
		outcome             lease.Outcome
	}{
		"a wrapper that hangs":         {5 * time.Hour, 0, 10*time.Minute + 5*time.Second, 0, 0, lease.OutcomeInfraFailed},
		"ended in the last seconds":    {10*time.Minute - 2*time.Second, 0, 10*time.Minute + 5*time.Second, 0, 0, lease.OutcomeOK},
		"ended in time, asked in time": {time.Minute, 0, 2 * time.Minute, 0, 0, lease.OutcomeOK},
		"ended in time, asked late":    {time.Minute, 20 * time.Minute, time.Minute, 0, 0, lease.OutcomeOK},
		"asked late, with a long log":  {time.Minute, 20 * time.Minute, time.Minute, 5 << 20, 5 << 20, lease.OutcomeOK},
		"hangs, and asked late":        {5 * time.Hour, 20 * time.Minute, 5 * time.Second, 0, 0, lease.OutcomeInfraFailed},
		"hangs, and writes a lot":      {5 * time.Hour, 20 * time.Minute, 5 * time.Second, 5 << 20, guest.PollChunk, lease.OutcomeInfraFailed},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) {
					g.Duration, g.Log = tt.takes, strings.Repeat("x", tt.log)
				})
				l := newLab(t, profile("one", f))
				dead := l.halt(lease.Running)
				l.rewrite(dead.ID, func(ls *lease.Lease) { ls.StartAck, ls.RunUntil = true, time.Now().Add(10*time.Minute) })
				time.Sleep(tt.asleep)
				start := time.Now()
				res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
				if err != nil || res.Lease.Outcome != tt.outcome || res.Lease.Phase != lease.Deleted || time.Since(start) > tt.took || res.Lease.LogOffset != int64(tt.read) {
					t.Errorf("after %s: %+v %v", time.Since(start), res.Lease, err)
				}
			})
		})
	}
}

// TestACollectGoesOnInARedactedLog: the file is shorter than the log in the sandbox, so its length says
// nothing about where the dead controller stopped.
func TestACollectGoesOnInARedactedLog(t *testing.T) {
	const raw, want = "one\nexport ASCII_TOKEN=" + "\"boat_tok_synthetic_123456\"\ntwo A", "one\nexport ASCII_TOKEN=\"[redacted]\"\ntwo A"
	for kept := range len(want) + 1 {
		synctest.Test(t, func(t *testing.T) {
			f := providertest.NewFake("a")
			f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Duration, g.Log = time.Minute, raw })
			l := newLab(t, profile("one", f))
			dead := l.halt(lease.Running)
			path := l.store.Path(dead.ID, "out.log")
			log, _, err := l.store.Disk().Append(path)
			if err != nil {
				t.Fatal(err)
			}
			log.Write([]byte(want[:kept]))
			res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
			got, _ := l.store.Disk().ReadFile(path)
			live := ""
			for _, e := range l.log("log") {
				live += e.Text
			}
			if err != nil || res.Lease.Outcome != lease.OutcomeOK || string(got) != want || live != want[kept:] || res.Lease.LogOffset != int64(len(raw)) {
				t.Errorf("after %q: log %q, live %q, %+v %v", want[:kept], got, live, res.Lease, err)
			}
		})
	}
}

// deafPolls is a cloud that never answers a poll.
type deafPolls struct{ *providertest.Fake }

func (d *deafPolls) Exec(ctx context.Context, ref provider.Ref, c provider.Command) (provider.ExecResult, error) {
	if strings.HasPrefix(c.Script, "# burst:poll\n") {
		<-ctx.Done()
		return provider.ExecResult{}, provider.AsFault(ctx.Err())
	}
	return d.Fake.Exec(ctx, ref, c)
}

// TestAnOutageGivesAColdCollectNoMoreTime: no poll gets an answer. That must not extend the grace of a
// start that nobody confirmed, or the deadline of the job.
func TestAnOutageGivesAColdCollectNoMoreTime(t *testing.T) {
	for name, tt := range map[string]struct {
		ack     bool
		left    time.Duration // until the deadline of the job
		took    time.Duration // at most
		detail  string
		exports int
	}{
		"nobody confirmed the start":    {false, 10 * time.Minute, 15 * time.Second, "start_unconfirmed", 0},
		"nobody did, and it is overdue": {false, -time.Minute, 15 * time.Second, "start_unconfirmed", 0},
		"the deadline comes":            {true, 2 * time.Minute, 2*time.Minute + 20*time.Second, "its own timeout", 1},
		"the deadline is over":          {true, -time.Minute, 25 * time.Second, "its own timeout", 1},
	} {
		for _, hangs := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/hangs=%v", name, hangs), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := providertest.NewFake("a")
					exports := 0
					f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) {
						g.Duration = 5 * time.Hour
						g.Steps = func(step string) error {
							if step == "export" {
								exports++
							}
							if step == "poll" {
								return &provider.Fault{Kind: provider.FaultRetryable, Op: "exec", Status: 503}
							}
							return nil
						}
					})
					l := newLab(t, profile("one", f))
					dead := l.halt(lease.Running)
					l.rewrite(dead.ID, func(ls *lease.Lease) {
						ls.StartAck, ls.RunUntil, ls.Reports = tt.ack, time.Now().Add(tt.left), []string{"out"}
					})
					if hangs {
						l.restart(profile("one", &deafPolls{f}))
					}
					start := time.Now()
					res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
					if ls := res.Lease; err != nil || ls.Outcome != lease.OutcomeInfraFailed || !strings.Contains(ls.Detail, tt.detail) || ls.Phase != lease.Deleted || len(f.IDs()) != 0 || exports != tt.exports || time.Since(start) > tt.took {
						t.Errorf("after %s, %d exports: %+v %v", time.Since(start), exports, ls, err)
					}
				})
			})
		}
	}
}

// slowPolls is a cloud that needs a while for each poll, and looks at the job at the end of it.
type slowPolls struct {
	*providertest.Fake
	takes time.Duration
	polls int
}

func (s *slowPolls) Exec(ctx context.Context, ref provider.Ref, c provider.Command) (provider.ExecResult, error) {
	if strings.HasPrefix(c.Script, "# burst:poll\n") {
		s.polls++
		if err := sleep(ctx, s.takes); err != nil {
			return provider.ExecResult{}, provider.AsFault(err)
		}
	}
	return s.Fake.Exec(ctx, ref, c)
}

// TestASlowPollGivesAColdCollectNoMoreTime: a poll begins before the deadline of the job and finds it
// busy after the deadline. One more poll would find a job that took too long and call it good.
func TestASlowPollGivesAColdCollectNoMoreTime(t *testing.T) {
	for _, ack := range []bool{true, false} {
		t.Run(fmt.Sprintf("confirmed=%v", ack), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := providertest.NewFake("a")
				f.NewGuest = scripted(func(_ string, g *providertest.ScriptedGuest) { g.Duration = 8 * time.Second })
				l := newLab(t, profile("one", f))
				dead := l.halt(lease.Running)
				l.rewrite(dead.ID, func(ls *lease.Lease) { ls.StartAck, ls.RunUntil = ack, time.Now().Add(5*time.Second) })
				slow := &slowPolls{Fake: f, takes: 6 * time.Second}
				l.restart(profile("one", slow))
				start := time.Now()
				res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
				if ls := res.Lease; err != nil || ls.Outcome != lease.OutcomeInfraFailed || !strings.Contains(ls.Detail, "its own timeout") || ls.Phase != lease.Deleted || len(f.IDs()) != 0 || slow.polls != 1 || time.Since(start) >= 8*time.Second {
					t.Errorf("after %s and %d polls: %+v %v", time.Since(start), slow.polls, ls, err)
				}
			})
		})
	}
}

// TestCollectNeverCrossesPostures: the profile got another posture since the sandbox was made. No
// command may run there, but the sandbox still has to go.
func TestCollectNeverCrossesPostures(t *testing.T) {
	for _, now := range []provider.Posture{provider.PostureStrict, provider.PostureAgentProxy, provider.PostureAgentLogin} {
		for _, then := range []provider.Posture{provider.PostureStrict, provider.PostureAgentProxy} {
			for _, at := range []lease.Phase{lease.Running, lease.Collecting} {
				t.Run(fmt.Sprintf("%q to %q/%s", then, now, at), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						f := providertest.NewFake("a")
						f.T.Posture = then
						l := newLab(t, profile("one", f))
						dead := l.halt(at)
						if dead.Posture != then {
							t.Fatalf("%+v", dead)
						}
						l.rewrite(dead.ID, func(ls *lease.Lease) { ls.Reports = []string{"out"} })
						f.T.Posture = now
						commands := f.Calls("exec") + f.Calls("put") + f.Calls("get")
						res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
						sent := f.Calls("exec") + f.Calls("put") + f.Calls("get") - commands
						if err != nil || res.Lease.Phase != lease.Deleted || len(f.IDs()) != 0 || (sent == 0) != (now != then) {
							t.Errorf("%d commands, left %v, %+v %v", sent, f.IDs(), res.Lease, err)
						}
						want := map[lease.Phase]lease.Outcome{lease.Running: lease.OutcomeOK, lease.Collecting: lease.OutcomeJobFailed}[at]
						if now != then {
							want = lease.OutcomeInfraFailed // whatever the lease said before
						}
						if ls := res.Lease; ls.Outcome != want || now != then && (ls.Exit != nil || !strings.Contains(ls.Detail, "posture")) {
							t.Errorf("%+v", ls)
						}
					})
				})
			}
		}
	}
}

func TestACollectScansAnAgentSandboxFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := providertest.NewFake("a")
		f.T.Posture = provider.PostureAgentProxy
		var g *providertest.ScriptedGuest
		var steps []string
		f.NewGuest = scripted(func(_ string, made *providertest.ScriptedGuest) { g = made })
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		g.Login, g.Steps = "raw_agent_secret", func(step string) error { steps = append(steps, step); return nil }
		res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
		if err != nil || res.Lease.Outcome != lease.OutcomeInfraFailed || !strings.Contains(res.Lease.Detail, "raw_agent_secret") || !slices.Equal(steps, []string{"agent-scan"}) || len(f.IDs()) != 0 {
			t.Errorf("%v, left %v, %+v %v", steps, f.IDs(), res.Lease, err)
		}
	})
}

func TestACollectWantsEachDeclaredSecret(t *testing.T) {
	f := agentFake(t)
	l := newDiskLab(t, profile("one", f))
	l.realSource()
	dead := l.halt(lease.Running)
	f.T.Secrets = []string{"ANTHROPIC_API_KEY", "GH_TOKEN"}
	res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false)
	if err != nil || res.Lease.Outcome != lease.OutcomeInfraFailed || !strings.Contains(res.Lease.Detail, "agent_auth_missing") || len(f.IDs()) != 0 {
		t.Errorf("left %v, %+v %v", f.IDs(), res.Lease, err)
	}
}

// TestAProtectedSandboxOutlivesEveryReaper: a golden template carries the labels of a lease, by an
// accident or by an attack. Both kinds of reaper report it, and nothing touches it.
func TestAProtectedSandboxOutlivesEveryReaper(t *testing.T) {
	for _, stateless := range []bool{false, true} {
		for _, known := range []bool{false, true} { // whether a lease and a receipt here name it too
			t.Run(fmt.Sprintf("stateless=%v/known=%v", stateless, known), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := providertest.NewFake("a")
					guarded := profile("one", provider.Protect(f, []string{"other", "vm0001"}))
					l := newLab(t, profile("one", f))
					dead := l.halt(lease.Running)
					if known {
						if err := l.store.KeepReceipt(lease.Receipt{Account: f.Key, RemoteID: dead.RemoteID, Lease: dead.ID, Asked: time.Now().UTC()}); err != nil {
							t.Fatal(err)
						}
					} else {
						l.store.Disk().RemoveAll(l.store.Path(dead.ID))
					}
					l.restart(guarded)
					time.Sleep(3 * time.Hour)
					o, before := reapOptions(), f.Calls("inspect")
					o.Stateless = stateless
					rep, err := l.engine.Reap(t.Context(), o)
					if err != nil || rep.ExitCode() == ExitOK || !slices.Contains(reasons(rep), "alert:unverified") || f.Calls("delete") != 0 || f.Calls("inspect") != before || len(f.IDs()) != 1 {
						t.Errorf("exit %d, %v, %d deletes, left %v, %v", rep.ExitCode(), reasons(rep), f.Calls("delete"), f.IDs(), err)
					}
				})
			})
		}
	}
	synctest.Test(t, func(t *testing.T) { // the same for a collect
		f := providertest.NewFake("a")
		l := newLab(t, profile("one", f))
		dead := l.halt(lease.Running)
		l.restart(profile("one", provider.Protect(f, []string{dead.RemoteID})))
		commands := f.Calls("exec")
		if res, err := l.engine.Collect(t.Context(), nil, dead.ID, l.src, false); err == nil || !res.Lease.Debt() || f.Calls("delete") != 0 || f.Calls("exec") != commands || len(f.IDs()) != 1 {
			t.Errorf("%+v %v", res.Lease, err)
		}
	})
}
