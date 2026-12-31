package lease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

// block holds the lock of the test account until the returned function runs.
func block(t *testing.T, s *Store) (free func()) {
	t.Helper()
	held, done := make(chan struct{}), make(chan struct{})
	go s.UpdateAccount(t.Context(), newLease("").Account, func(*Account) error {
		close(held)
		<-done
		return nil
	})
	<-held
	return func() { close(done) }
}

func TestHeldAccountLockEndsWithTheDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openMem(t)
		h := reserve(t, s)
		h.Advance(Abandoned, nil)
		free := block(t, s)
		ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
		defer cancel()
		start := time.Now()
		if err := h.Release(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 40*time.Second {
			t.Errorf("%v after %s", err, time.Since(start))
		}
		if _, ok, err := s.TryAcquire(h.Lease().ID); !ok || err != nil {
			t.Errorf("the lease is still locked (%v)", err)
		}
		if _, _, err := s.Reserve(ctx, newLease(provider.NewLeaseID()), Limits{}); err == nil {
			t.Error("reserved after the deadline")
		}
		free()
		synctest.Wait()
		if _, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{MaxLive: 1}); d != nil || err != nil {
			t.Errorf("the slot is lost: %+v %v", d, err)
		}
	})
}

func TestSlotIsGivenBackOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openMem(t)
		h := reserve(t, s)
		h.Advance(Abandoned, nil)
		if err := h.FreeSlot(t.Context()); err != nil {
			t.Fatal(err)
		}
		free := block(t, s)
		defer free()
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if err := h.Release(ctx); err != nil || time.Since(start) != 0 {
			t.Errorf("the release went to the account again: %v after %s", err, time.Since(start))
		}
	})
}

// TestJobsDontGrowTheAccount runs 2400 jobs. The last ones must cost as much
// memory as the first ones, so the total is linear.
func TestJobsDontGrowTheAccount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openMem(t)
		measure := func(jobs int) uint64 {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range jobs {
				h, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{PerDay: 1 << 20})
				if err != nil || d != nil {
					t.Fatal(d, err)
				}
				h.Advance(Abandoned, nil)
				if err := h.Release(t.Context()); err != nil {
					t.Fatal(err)
				}
				time.Sleep(100 * time.Millisecond)
			}
			runtime.ReadMemStats(&after)
			return after.TotalAlloc - before.TotalAlloc
		}
		measure(800) // fills the seconds of the last minute
		first, last := measure(800), measure(800)
		t.Logf("800 jobs allocate %d KiB, 800 more %d KiB", first>>10, last>>10)
		if last > first*3/2 || last > 100<<20 {
			t.Errorf("800 jobs allocate %d KiB, then %d KiB", first>>10, last>>10)
		}
	})
}

func TestDayOfStartsHasAFixedSize(t *testing.T) {
	a, start, total := Account{Live: map[string]Reservation{}}, time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC), 0
	const jobs = 50000
	now := start
	for i := range jobs {
		now = start.Add(day * time.Duration(i) / jobs)
		if i%50 == 0 {
			a.compact(now)
		}
		a.count(now, now)
	}
	a.compact(now)
	for _, x := range a.Starts {
		total += x.N
	}
	raw, _ := json.Marshal(a)
	if total != jobs || len(a.Starts) > 1502 || len(raw) > 100<<10 {
		t.Errorf("%d of %d starts in %d entries and %d bytes", total, jobs, len(a.Starts), len(raw))
	}
	for _, w := range []struct {
		span  time.Duration
		limit int
		open  bool
	}{{time.Minute, 40, true}, {time.Minute, 30, false}, {day, jobs, false}, {day, jobs + 1, true}} {
		if open := !a.opens(w.span, w.limit, now).After(now); open != w.open {
			t.Errorf("limit %d in %s: open = %v", w.limit, w.span, open)
		}
	}
	if a.compact(now.Add(day + time.Second)); len(a.Starts) != 0 {
		t.Errorf("%d entries outlive the day", len(a.Starts))
	}
}

func TestOldStateIsStillRead(t *testing.T) {
	s := openMem(t)
	h := reserve(t, s)
	h.Advance(Abandoned, nil)
	h.Release(t.Context())
	dirs, _ := s.disk.Entries(filepath.Join(s.dir, "accounts"))
	at := time.Now().UTC().Format(time.RFC3339Nano)
	old := `{"key":{"provider":"fake","account_id":"a"},"starts":[{"lease":"l1","at":"` + at + `"},{"lease":"l2","at":"` + at + `"}],"cooldowns":{},"live":{}}`
	s.disk.WriteAtomic(filepath.Join(s.dir, "accounts", dirs[0].Name, "state.json"), []byte(old), 0o600, false)
	if _, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{PerHour: 2}); err != nil || d == nil || d.Reason != "starts_per_hour" {
		t.Errorf("%+v %v", d, err)
	}
}

func TestStartsOfOtherHostsTakeRoom(t *testing.T) {
	try := func(t *testing.T, s *Store) (*Held, *Denied) {
		t.Helper()
		h, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{PerMinute: 12, PerHour: 60})
		if err != nil {
			t.Fatal(err)
		}
		return h, d
	}
	see := func(t *testing.T, s *Store, l provider.StartLimits) {
		t.Helper()
		if err := s.SeeStarts(t.Context(), newLease("").Account, l, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	run := func(name string, f func(t *testing.T, s *Store)) {
		t.Run(name, func(t *testing.T) { synctest.Test(t, func(t *testing.T) { f(t, openMem(t)) }) })
	}
	run("one left", func(t *testing.T, s *Store) {
		see(t, s, provider.StartLimits{PerMinute: 12, UsedMinute: 11})
		if _, d := try(t, s); d != nil {
			t.Fatal(d)
		}
		if _, d := try(t, s); d == nil || !d.Ask || time.Until(d.RetryAt) != time.Minute {
			t.Errorf("a second start: %+v", d)
		}
	})
	run("a long window is looked at early", func(t *testing.T, s *Store) {
		see(t, s, provider.StartLimits{PerHour: 60, UsedHour: 59})
		try(t, s)
		if _, d := try(t, s); d == nil || !d.Ask || d.Reason != "starts_per_hour" || time.Until(d.RetryAt) != 5*time.Minute {
			t.Errorf("%+v", d)
		}
	})
	run("own starts count once", func(t *testing.T, s *Store) {
		for range 3 {
			h, _ := try(t, s)
			h.Advance(Creating, nil)
			h.Note(true, func(l *Lease) { l.RemoteID = "vm" })
		}
		time.Sleep(2 * time.Second)
		see(t, s, provider.StartLimits{PerMinute: 12, UsedMinute: 3})
		for i := range 9 {
			if _, d := try(t, s); d != nil {
				t.Fatalf("start %d of 9: %+v", i+1, d)
			}
		}
		if _, d := try(t, s); d == nil || d.Ask {
			t.Errorf("%+v", d)
		}
	})
	run("own starts that the cloud may not know yet", func(t *testing.T, s *Store) {
		try(t, s) // its request still waits here
		refused, _ := try(t, s)
		refused.Advance(Abandoned, nil)
		refused.Release(t.Context())
		time.Sleep(2 * time.Second)
		see(t, s, provider.StartLimits{PerMinute: 12, UsedMinute: 9}) // all by others
		if h, d := try(t, s); d != nil {
			t.Error(h, d)
		}
		if _, d := try(t, s); d == nil || !d.Ask {
			t.Errorf("more than the cloud has left: %+v", d)
		}
	})
}

// TestOnlyTheNewestAnswerCounts lets the answers of several preflights come in any
// order. What was asked first may never loosen what was asked later.
func TestOnlyTheNewestAnswerCounts(t *testing.T) {
	run := func(name string, f func(t *testing.T, s *Store, see func(used int, asked time.Time), room func() int)) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := openMem(t)
				see := func(used int, asked time.Time) {
					t.Helper()
					if err := s.SeeStarts(t.Context(), newLease("").Account, provider.StartLimits{PerMinute: 12, UsedMinute: used}, asked); err != nil {
						t.Fatal(err)
					}
				}
				room := func() (n int) { // how many starts are still let through
					t.Helper()
					for {
						_, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{})
						if err != nil {
							t.Fatal(err)
						}
						if d != nil {
							return n
						}
						n++
					}
				}
				f(t, s, see, room)
			})
		})
	}
	create := func(t *testing.T, s *Store) *Held {
		t.Helper()
		h, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{})
		if err != nil || d != nil {
			t.Fatal(d, err)
		}
		h.Advance(Creating, nil)
		return h
	}
	named := func(h *Held) { h.Note(true, func(l *Lease) { l.RemoteID = "vm" }) }
	run("older after newer", func(t *testing.T, _ *Store, see func(int, time.Time), room func() int) {
		old := time.Now()
		time.Sleep(time.Second)
		see(11, time.Now())
		time.Sleep(time.Second)
		see(0, old)
		if n := room(); n != 1 {
			t.Errorf("%d starts instead of one", n)
		}
	})
	run("newer after older", func(t *testing.T, _ *Store, see func(int, time.Time), room func() int) {
		see(0, time.Now())
		time.Sleep(time.Second)
		see(11, time.Now())
		if n := room(); n != 1 {
			t.Errorf("%d starts instead of one", n)
		}
	})
	run("the last one first, then the others in order", func(t *testing.T, _ *Store, see func(int, time.Time), room func() int) {
		first := time.Now()
		time.Sleep(10 * time.Second)
		see(11, time.Now())
		see(0, first)
		see(5, first.Add(5*time.Second)) // newer than the one before it, but not the newest
		if n := room(); n != 1 {
			t.Errorf("%d starts instead of one", n)
		}
	})
	for _, order := range [][]int{{0, 11}, {11, 0}} {
		run(fmt.Sprintf("the same moment, %v", order), func(t *testing.T, _ *Store, see func(int, time.Time), room func() int) {
			now := time.Now()
			for _, used := range order {
				see(used, now)
			}
			if n := room(); n != 1 {
				t.Errorf("%d starts instead of one", n)
			}
		})
	}
	run("the same moment, one answer without limits", func(t *testing.T, s *Store, see func(int, time.Time), room func() int) {
		now := time.Now()
		see(11, now)
		if err := s.SeeStarts(t.Context(), newLease("").Account, provider.StartLimits{}, now); err != nil {
			t.Fatal(err)
		}
		if n := room(); n != 1 {
			t.Errorf("%d starts instead of one", n)
		}
	})
	run("a clock that went back", func(t *testing.T, _ *Store, see func(int, time.Time), room func() int) {
		see(11, time.Now().Add(time.Hour))
		see(3, time.Now()) // it must not wait an hour for a newer one, nor loosen anything
		if n := room(); n != 1 {
			t.Errorf("%d starts instead of one", n)
		}
	})
	run("a start after the question", func(t *testing.T, s *Store, see func(int, time.Time), room func() int) {
		asked := time.Now()
		time.Sleep(3 * time.Second)
		named(create(t, s))
		time.Sleep(3 * time.Second)
		see(10, asked)
		if n := room(); n != 1 {
			t.Errorf("%d starts next to the one that the answer doesn't know", n)
		}
	})
	run("a start on its way during the question", func(t *testing.T, s *Store, see func(int, time.Time), room func() int) {
		h := create(t, s)
		time.Sleep(3 * time.Second)
		asked := time.Now() // others made all ten that the cloud sees now
		time.Sleep(time.Second)
		named(h)
		time.Sleep(time.Second)
		see(10, asked)
		if n := room(); n != 1 {
			t.Errorf("%d starts, the name came after the question", n)
		}
	})
	run("a start that even ended before the answer came", func(t *testing.T, s *Store, see func(int, time.Time), room func() int) {
		h := create(t, s)
		time.Sleep(3 * time.Second)
		asked := time.Now()
		time.Sleep(time.Second)
		named(h)
		h.Advance(Deleting, nil)
		h.Advance(Deleted, nil)
		if err := h.Release(t.Context()); err != nil {
			t.Fatal(err)
		}
		see(10, asked)
		if n := room(); n != 1 {
			t.Errorf("%d starts, the name came after the question", n)
		}
	})
	run("a start that the cloud knew", func(t *testing.T, s *Store, see func(int, time.Time), room func() int) {
		h := create(t, s)
		named(h)
		h.Advance(Deleting, nil)
		h.Advance(Deleted, nil)
		h.Release(t.Context())
		time.Sleep(3 * time.Second)
		see(10, time.Now())
		if n := room(); n != 2 {
			t.Errorf("%d starts instead of the two that are left", n)
		}
	})
}

// TestManyProcessesShareOneAnswer: old and new answers race with the starts. All
// together may start no more than the newest answer has left.
func TestManyProcessesShareOneAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openMem(t)
		old := time.Now()
		time.Sleep(time.Second)
		if err := s.SeeStarts(t.Context(), newLease("").Account, provider.StartLimits{PerMinute: 12, UsedMinute: 9}, time.Now()); err != nil {
			t.Fatal(err)
		}
		var started atomic.Int32
		var wg sync.WaitGroup
		for i := range 40 {
			wg.Go(func() {
				time.Sleep(time.Duration(i%7) * time.Millisecond)
				if i%4 == 0 {
					s.SeeStarts(t.Context(), newLease("").Account, provider.StartLimits{PerMinute: 12}, old)
				}
				if h, _, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{}); err != nil {
					t.Error(err)
				} else if h != nil {
					started.Add(1)
				}
			})
		}
		wg.Wait()
		if n := started.Load(); n != 3 {
			t.Errorf("%d starts instead of three", n)
		}
	})
}

func TestForgottenStartIsForgottenOnce(t *testing.T) {
	s := openMem(t)
	a, b := reserve(t, s), reserve(t, s)
	for range 2 {
		if err := s.ForgetStart(t.Context(), a.Lease()); err != nil {
			t.Fatal(err)
		}
	}
	a.Advance(Abandoned, nil)
	a.Release(t.Context())
	defer b.Release(t.Context())
	s.UpdateAccount(t.Context(), a.Lease().Account, func(x *Account) error {
		n := 0
		for _, y := range x.Starts {
			n += y.N - y.Void
		}
		if n != 1 {
			t.Errorf("%d starts are left of one", n)
		}
		return nil
	})
}

func TestReceipts(t *testing.T) {
	s, k := open(t), newLease("").Account
	one := Receipt{Account: k, RemoteID: "vm1", DeleteOp: "op1", Asked: time.Now().UTC().Round(0)}
	two := Receipt{Account: k, RemoteID: "vm2", DeleteOp: "op2", Asked: one.Asked.Add(time.Second)}
	early := one
	early.DeleteOp = "" // one sandbox has one receipt, and the newest word counts
	for _, r := range []Receipt{two, early, one} {
		if err := s.KeepReceipt(r); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := s.Receipts(); err != nil || len(got) != 2 || got[0] != one || got[1] != two {
		t.Errorf("%+v %v", got, err)
	}
	s.disk.WriteAtomic(filepath.Join(s.receiptDir(), "x.json"), []byte("{"), 0o600, false)
	if err := errors.Join(s.DropReceipt(one), s.DropReceipt(one)); err != nil {
		t.Error(err)
	}
	if got, err := s.Receipts(); err == nil || len(got) != 1 || got[0] != two {
		t.Errorf("a damaged file: %+v %v", got, err)
	}
	s.disk.RemoveAll(filepath.Join(s.receiptDir(), "x.json"))
	for name, ok := range map[string]bool{"0123": false, "x.json.bak": false, ".x.json.ab.tmp": true} {
		s.disk.WriteAtomic(filepath.Join(s.receiptDir(), name), []byte("{"), 0o600, false)
		if got, err := s.Receipts(); (err == nil) != ok || len(got) != 1 {
			t.Errorf("%s: %+v %v", name, got, err)
		}
		s.disk.RemoveAll(filepath.Join(s.receiptDir(), name))
	}
}

// TestAStartAgesFromItsAdmission: the request of the first start waits for eight
// seconds. The other hosts made their eleven starts in between, with a limit of 12.
func TestAStartAgesFromItsAdmission(t *testing.T) {
	const early = 2 * time.Second
	for name, tt := range map[string]struct {
		named bool          // the first create got its sandbox
		until time.Duration // when a second start may leave
	}{
		"admitted late":    {true, 65 * time.Second},
		"still on its way": {false, 65 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, began := openMem(t), time.Now()
				at := func(d time.Duration) { time.Sleep(time.Until(began.Add(d))) }
				try := func() (*Held, *Denied) {
					t.Helper()
					h, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{PerMinute: 12})
					if err != nil {
						t.Fatal(err)
					}
					return h, d
				}
				at(early)
				first, d := try()
				if d != nil {
					t.Fatal(d)
				}
				first.Advance(Creating, nil)
				at(5 * time.Second) // the eleven of the others came one second ago
				if err := s.SeeStarts(t.Context(), first.Lease().Account, provider.StartLimits{PerMinute: 12, UsedMinute: 11}, time.Now()); err != nil {
					t.Fatal(err)
				}
				at(10 * time.Second)
				if tt.named {
					first.Note(true, func(l *Lease) { l.RemoteID = "vm" })
				}
				for _, now := range []time.Duration{62125 * time.Millisecond, 63 * time.Second, tt.until - time.Millisecond} {
					at(now)
					if _, d := try(); d == nil || !d.RetryAt.After(time.Now()) {
						t.Fatalf("a 13th start in one minute, %s after the first one was reserved: %+v", now-early, d)
					}
				}
				at(tt.until + time.Second)
				if _, d := try(); d != nil {
					t.Errorf("the starts of the others are over: %+v", d)
				}
			})
		})
	}
}

// TestOwnStartsAgeFromTheirAdmission without any other host. A request on its way may
// arrive now, however long ago its place was reserved.
func TestOwnStartsAgeFromTheirAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openMem(t)
		try := func() (*Held, *Denied) {
			t.Helper()
			h, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{PerMinute: 1})
			if err != nil {
				t.Fatal(err)
			}
			return h, d
		}
		h, _ := try()
		h.Advance(Creating, nil)
		time.Sleep(3 * time.Minute)
		if _, d := try(); d == nil {
			t.Fatal("the first request may leave at any moment")
		}
		h.Note(true, func(l *Lease) { l.RemoteID = "vm" })
		h.Advance(Deleting, nil)
		time.Sleep(50 * time.Second)
		h.Advance(Deleted, nil)
		h.Release(t.Context())
		if _, d := try(); d == nil || time.Until(d.RetryAt) != 10*time.Second {
			t.Fatalf("the cloud counted it 50 seconds ago: %+v", d)
		}
		time.Sleep(10 * time.Second)
		if _, d := try(); d != nil {
			t.Error(d)
		}
	})
}

// TestADeadProcessSendsNoRequest: nobody knows whether the create left. Once its
// process is gone it can't leave any more, so it ages from then on.
func TestADeadProcessSendsNoRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openMem(t)
		h := reserve(t, s)
		h.Advance(Creating, nil)
		h.Release(t.Context()) // the lease stays open, like after a crash
		time.Sleep(5 * time.Minute)
		try := func() *Denied {
			t.Helper()
			_, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{PerMinute: 1})
			if err != nil {
				t.Fatal(err)
			}
			return d
		}
		if d := try(); d == nil || time.Until(d.RetryAt) != time.Minute {
			t.Fatalf("%+v", d)
		}
		time.Sleep(time.Minute)
		if d := try(); d != nil {
			t.Errorf("a dead process blocks the window for ever: %+v", d)
		}
	})
}

// TestTheAnswerOfAPreflightIsAsYoungAsItsArrival: the cloud counts at some moment
// between the question and the answer, so only a window after the answer is safe.
func TestTheAnswerOfAPreflightIsAsYoungAsItsArrival(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, asked := openMem(t), time.Now()
		time.Sleep(20 * time.Second)
		if err := s.SeeStarts(t.Context(), newLease("").Account, provider.StartLimits{PerMinute: 12, UsedMinute: 12}, asked); err != nil {
			t.Fatal(err)
		}
		time.Sleep(59 * time.Second)
		if _, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{}); err != nil || d == nil || time.Until(d.RetryAt) != time.Second {
			t.Errorf("%+v %v", d, err)
		}
	})
}

// TestReservationsOfAnOlderVersion: a file from before knows only when a place was
// reserved. The lease still tells when the cloud had the start.
func TestReservationsOfAnOlderVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openMem(t)
		h := reserve(t, s)
		h.Advance(Creating, nil)
		since := time.Now().UTC().Round(0)
		time.Sleep(40 * time.Second)
		h.Note(true, func(l *Lease) { l.RemoteID = "vm" })
		dirs, err := s.disk.Entries(filepath.Join(s.dir, "accounts"))
		if err != nil {
			t.Fatal(err)
		}
		stamp := since.Format(time.RFC3339Nano)
		old := `{"key":{"provider":"fake","account_id":"a"},"starts":[{"at":"` + stamp + `","n":1}],"cooldowns":{},"live":{"` + h.Lease().ID + `":{"profile":"one","since":"` + stamp + `"}}}`
		s.disk.WriteAtomic(filepath.Join(s.dir, "accounts", dirs[0].Name, "state.json"), []byte(old), 0o600, false)
		time.Sleep(30 * time.Second)
		if _, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{PerMinute: 1}); err != nil || d == nil || time.Until(d.RetryAt) != 30*time.Second {
			t.Errorf("%+v %v", d, err)
		}
		time.Sleep(30 * time.Second)
		if _, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{PerMinute: 1}); err != nil || d != nil {
			t.Errorf("counted twice: %+v %v", d, err)
		}
	})
}

// TestATamperedReceiptIsDamaged changes one byte at a time in the fields that name the
// sandbox. The file is still good JSON, but no longer the receipt of its name.
func TestATamperedReceiptIsDamaged(t *testing.T) {
	s := open(t)
	r := Receipt{Account: provider.AccountKey{Provider: "fake", AccountID: "acct"}, RemoteID: "vm-0001", DeleteOp: "op1", Lease: provider.NewLeaseID(), Asked: time.Now().UTC().Round(0)}
	if err := s.KeepReceipt(r); err != nil {
		t.Fatal(err)
	}
	file := s.receiptFile(r)
	raw, err := s.disk.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{r.Account.Provider, r.Account.AccountID, r.RemoteID} {
		for i := range len(field) {
			changed := []byte(field)
			changed[i] ^= 1
			next := strings.Replace(string(raw), `"`+field+`"`, `"`+string(changed)+`"`, 1)
			if next == string(raw) {
				t.Fatalf("%s is not in %s", field, raw)
			}
			s.disk.WriteAtomic(file, []byte(next), 0o600, false)
			if got, err := s.Receipts(); err == nil || len(got) != 0 || !strings.Contains(err.Error(), filepath.Base(file)) {
				t.Errorf("%s: %+v %v", changed, got, err)
			}
		}
	}
	// A copy under another name is no receipt either, the original still is.
	s.disk.WriteAtomic(file, raw, 0o600, false)
	s.disk.WriteAtomic(filepath.Join(s.receiptDir(), strings.Repeat("0", 32)+".json"), raw, 0o600, false)
	if got, err := s.Receipts(); err == nil || len(got) != 1 || got[0] != r {
		t.Errorf("%+v %v", got, err)
	}
}

// TestOldReceiptsAreStillRead loads a file that an earlier version wrote.
func TestOldReceiptsAreStillRead(t *testing.T) {
	s := open(t)
	const name, raw = "fa4f563b282af6e437a021fefc18c2c7.json", `{"account":{"provider":"boat","account_id":"team_1"},"remote_id":"bx_1","delete_op":"bdop_1","lease":"l0123456789abcdef0123","asked":"2026-12-30T10:00:00Z"}`
	if err := s.disk.WriteAtomic(filepath.Join(s.receiptDir(), name), []byte(raw+"\n"), 0o600, true); err != nil {
		t.Fatal(err)
	}
	got, err := s.Receipts()
	if err != nil || len(got) != 1 || got[0].RemoteID != "bx_1" || got[0].DeleteOp != "bdop_1" || !got[0].Looked.IsZero() {
		t.Fatalf("%+v %v", got, err)
	}
	if err := s.DropReceipt(got[0]); err != nil || s.disk.Exists(filepath.Join(s.receiptDir(), name)) {
		t.Errorf("the old file is still there (%v)", err)
	}
}

// TestAnExpiredStartEarnsNoRoom: the cloud counts between the question and the answer. By
// then the start of this machine may be over, and one of another host has its place.
func TestAnExpiredStartEarnsNoRoom(t *testing.T) {
	const others = 60500 * time.Millisecond // when another host starts one
	for name, tt := range map[string]struct {
		named time.Duration // when this machine heard the name of its own sandbox
		late  bool          // the first look comes only after that start has aged here too
	}{"named at once": {0, false}, "named late": {5 * time.Second, false}, "named late, looked at late": {5 * time.Second, true}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, began := openMem(t), time.Now()
				at := func(d time.Duration) { time.Sleep(time.Until(began.Add(d))) }
				h := reserve(t, s)
				h.Advance(Creating, nil)
				at(tt.named)
				h.Note(true, func(l *Lease) { l.RemoteID = "vm" })
				at(59 * time.Second)
				asked := time.Now()
				at(61 * time.Second)
				if err := s.SeeStarts(t.Context(), h.Lease().Account, provider.StartLimits{PerMinute: 2, UsedMinute: 1}, asked); err != nil {
					t.Fatal(err)
				}
				if tt.late {
					at(70 * time.Second)
				}
				starts := 0
				for time.Since(began) < others+time.Minute-time.Second {
					for {
						_, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{PerMinute: 2})
						if err != nil {
							t.Fatal(err)
						}
						if d != nil {
							break
						}
						starts++
					}
					time.Sleep(time.Second)
				}
				if starts != 1 {
					t.Errorf("%d more starts next to the one of the other host, with a limit of 2", starts)
				}
			})
		})
	}
}

// TestAJoinedMinuteEarnsNoRoom: two starts of one minute share an entry. The first one is
// an hour old when the answer comes, so the entry can't stand for two of the cloud's.
func TestAJoinedMinuteEarnsNoRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, began := openMem(t), time.Now()
		at := func(d time.Duration) { time.Sleep(time.Until(began.Add(d))) }
		for _, d := range []time.Duration{5 * time.Second, 55 * time.Second} {
			at(d)
			h := reserve(t, s)
			h.Advance(Creating, nil)
			h.Note(true, func(l *Lease) { l.RemoteID = "vm" })
			h.Advance(Deleting, nil)
			h.Advance(Deleted, nil)
			h.Release(t.Context())
		}
		at(time.Hour + 30*time.Second) // the cloud sees the second one, and one of another host
		if err := s.SeeStarts(t.Context(), newLease("").Account, provider.StartLimits{PerHour: 3, UsedHour: 2}, time.Now()); err != nil {
			t.Fatal(err)
		}
		at(time.Hour + 56*time.Second)
		for i := range 3 {
			_, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{PerHour: 3})
			if err != nil || i == 2 && d == nil {
				t.Errorf("start %d next to the one of the other host: %+v %v", i+1, d, err)
			}
		}
	})
}

// TestStartsOfAnOlderVersionEarnNoRoom: a file from before doesn't say when the first start of
// an entry was admitted, and it may have waited for long. No age of the entry is a safe guess.
func TestStartsOfAnOlderVersionEarnNoRoom(t *testing.T) {
	for age, room := range map[time.Duration]int{20 * time.Minute: 1, 59*time.Minute + 30*time.Second: 1} { // of a limit of 3, with 2 in use
		t.Run(age.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := openMem(t)
				h := reserve(t, s)
				h.Advance(Abandoned, nil)
				h.Release(t.Context())
				time.Sleep(3 * time.Hour)
				dirs, err := s.disk.Entries(filepath.Join(s.dir, "accounts"))
				if err != nil {
					t.Fatal(err)
				}
				file := filepath.Join(s.dir, "accounts", dirs[0].Name, "state.json")
				stamp := time.Now().Truncate(time.Minute).Add(50 * time.Second).UTC().Format(time.RFC3339)
				old := `{"key":{"provider":"fake","account_id":"a"},"starts":[{"at":"` + stamp + `","n":1,"known":"` + stamp + `"}],"cooldowns":{},"live":{}}`
				s.disk.WriteAtomic(file, []byte(old), 0o600, false)
				time.Sleep(50*time.Second + age)
				if err := s.SeeStarts(t.Context(), h.Lease().Account, provider.StartLimits{PerHour: 3, UsedHour: 2}, time.Now()); err != nil {
					t.Fatal(err)
				}
				raw, err := s.disk.ReadFile(file)
				var a Account
				if err := errors.Join(err, json.Unmarshal(raw, &a)); err != nil || a.Rooms["starts_per_hour"].Starts != room {
					t.Errorf("%+v %v, want room for %d", a.Rooms, err, room)
				}
			})
		})
	}
}

// TestAStartOfAnOlderVersionEarnsNoRoom: admitted at 55 seconds and named at 65, by a version
// that wrote only the later time. The cloud had it long before, and it was over by its count.
func TestAStartOfAnOlderVersionEarnsNoRoom(t *testing.T) {
	for _, lead := range []string{"", `,"lead":10`} {
		for _, live := range []bool{false, true} {
			t.Run(fmt.Sprintf("%q/live=%v", lead, live), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					s, began := openMem(t), time.Now()
					at := func(d time.Duration) { time.Sleep(time.Until(began.Add(d))) }
					at(55 * time.Second)
					h := reserve(t, s)
					h.Advance(Creating, nil)
					at(65 * time.Second)
					h.Note(true, func(l *Lease) { l.RemoteID = "vm" })
					stamp := time.Now().UTC().Format(time.RFC3339)
					slot := `"` + h.Lease().ID + `":{"profile":"one","since":"` + stamp + `","started":true}`
					if !live {
						h.Advance(Deleting, nil)
						h.Advance(Deleted, nil)
						h.Release(t.Context())
						slot = ""
					}
					dirs, err := s.disk.Entries(filepath.Join(s.dir, "accounts"))
					if err != nil {
						t.Fatal(err)
					}
					old := `{"key":{"provider":"fake","account_id":"a"},"starts":[{"at":"` + stamp + `","n":1,"known":"` + stamp + `"` + lead + `}],"cooldowns":{},"live":{` + slot + `}}`
					s.disk.WriteAtomic(filepath.Join(s.dir, "accounts", dirs[0].Name, "state.json"), []byte(old), 0o600, false)
					at(114 * time.Second)
					asked := time.Now()
					at(116 * time.Second)
					if err := s.SeeStarts(t.Context(), h.Lease().Account, provider.StartLimits{PerMinute: 2, UsedMinute: 1}, asked); err != nil {
						t.Fatal(err)
					}
					at(126 * time.Second)
					starts := 0
					for range 3 {
						_, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{PerMinute: 2})
						if err != nil {
							t.Fatal(err)
						}
						if d == nil {
							starts++
						}
					}
					if starts != 1 {
						t.Errorf("%d starts next to the one of the other host, with a limit of 2", starts)
					}
				})
			})
		}
	}
}

// TestTwoLeasesClaimOneSandbox: its labels changed, so a second lease asks for its deletion.
// The receipt of the first one stays until its own lease is done with it.
func TestTwoLeasesClaimOneSandbox(t *testing.T) {
	s, k := open(t), newLease("").Account
	one := Receipt{Account: k, RemoteID: "vm1", DeleteOp: "op1", Lease: provider.NewLeaseID(), Asked: time.Now().UTC().Round(0)}
	two := one
	two.Lease, two.DeleteOp, two.Asked = provider.NewLeaseID(), "", one.Asked.Add(time.Second)
	want := func(when string, rs ...Receipt) {
		t.Helper()
		if got, err := s.Receipts(); err != nil || !slices.Equal(got, rs) {
			t.Errorf("%s: %+v %v", when, got, err)
		}
	}
	if err := errors.Join(s.KeepReceipt(one), s.KeepReceipt(two)); err != nil {
		t.Fatal(err)
	}
	want("both", one, two)
	two.DeleteOp = "op2"
	if err := s.KeepReceipt(two); err != nil {
		t.Fatal(err)
	}
	want("a new word of the second", one, two)
	if err := s.DropReceipt(one); err != nil {
		t.Fatal(err)
	}
	want("the first is done", two)
	two.DeleteOp = "op3"
	if err := s.KeepReceipt(two); err != nil {
		t.Fatal(err)
	}
	want("the second goes on alone", two)
	if err := errors.Join(s.KeepReceipt(one), s.DropReceipt(two)); err != nil {
		t.Fatal(err)
	}
	want("the second is done", one)
	if err := s.DropReceipt(one); err != nil {
		t.Fatal(err)
	}
	want("nobody is left")
}

// TestTwoFilesOfOneDeletionAreOneReceipt: an older version could leave both. The last word
// counts, the end removes both, and the receipt of another lease stays.
func TestTwoFilesOfOneDeletionAreOneReceipt(t *testing.T) {
	for name, tt := range map[string]struct{ first, second string }{
		"the same lease": {"l1", "l1"}, "the first without a lease": {"", "l1"},
	} {
		s := open(t)
		old := Receipt{Account: newLease("").Account, RemoteID: "vm", DeleteOp: "op1", Lease: tt.first, Asked: time.Now().UTC().Round(0)}
		last, other := old, old
		last.Lease, last.DeleteOp, last.Asked = tt.second, "", old.Asked.Add(time.Second)
		other.Lease, other.Asked = "l2", old.Asked.Add(time.Minute)
		write := func(file string, r Receipt) {
			t.Helper()
			raw, err := json.Marshal(r)
			if err := errors.Join(err, s.disk.WriteAtomic(file, raw, 0o600, false)); err != nil {
				t.Fatal(err)
			}
		}
		write(s.receiptFile(old), old)
		write(s.rivalFile(last), last)
		if got, err := s.Receipts(); err != nil || !slices.Equal(got, []Receipt{last}) {
			t.Errorf("%s: %+v %v", name, got, err)
		}
		if err := s.KeepReceipt(other); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Receipts(); err != nil || !slices.Equal(got, []Receipt{last, other}) {
			t.Errorf("%s, next to another lease: %+v %v", name, got, err)
		}
		if err := s.DropReceipt(last); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Receipts(); err != nil || !slices.Equal(got, []Receipt{other}) {
			t.Errorf("%s, after the end: %+v %v", name, got, err)
		}
	}
}
