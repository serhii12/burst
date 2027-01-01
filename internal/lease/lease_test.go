package lease

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/provider"
	"github.com/serhii12/burst/internal/provider/providertest"
)

func TestMain(m *testing.M) {
	// The child half of TestSIGKILLFreesTheLease.
	if dir := os.Getenv("BURST_TEST_LEASE_DIR"); dir != "" {
		s, err := Open(dir)
		if err != nil {
			fmt.Println(err)
			os.Exit(1)
		}
		h, _, err := s.Reserve(context.Background(), newLease(os.Getenv("BURST_TEST_LEASE_ID")), Limits{})
		if err != nil || h.Apply(CreateBegins{}) != nil {
			fmt.Println(err)
			os.Exit(1)
		}
		fmt.Println("held")
		io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}
	providertest.Main(m)
}

func newLease(id string) Lease {
	return Lease{ID: id, Pool: "p0123456789abcdef", Account: provider.AccountKey{Provider: "fake", AccountID: "a"}, Profile: "one", Expires: time.Now().Add(time.Hour).UTC().Round(0)}
}

func open(t *testing.T) *Store {
	s, err := Open(filepath.Join(t.TempDir(), "state"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// openMem keeps the state in memory, for tests in virtual time.
func openMem(t *testing.T) *Store {
	t.Helper()
	s, err := OpenOn(fsx.NewMemDisk(), "/state")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func reserve(t *testing.T, s *Store) *Held {
	t.Helper()
	h, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{})
	if err != nil || d != nil {
		t.Fatal(d, err)
	}
	return h
}

func TestNextAllowsOnlyTheMachine(t *testing.T) {
	all := []Phase{"", Reserved, Creating, Ready, Running, Collecting, Deleting, Deleted, Abandoned}
	legal := map[[2]Phase]bool{
		{Reserved, Creating}: true, {Reserved, Abandoned}: true, {Creating, Ready}: true, {Creating, Abandoned}: true,
		{Creating, Deleting}: true, {Ready, Running}: true, {Ready, Deleting}: true, {Running, Collecting}: true,
		{Running, Deleting}: true, {Collecting, Deleting}: true, {Deleting, Deleted}: true,
	}
	for _, a := range all {
		for _, b := range all {
			if err := Next(a, b); (err == nil) != legal[[2]Phase{a, b}] || err != nil && !errors.Is(err, ErrTransition) {
				t.Errorf("%q to %q: %v", a, b, err)
			}
		}
	}
}

func TestLifecycleOnDisk(t *testing.T) {
	s := open(t)
	h := reserve(t, s)
	id := h.Lease().ID
	if err := h.Apply(JobBegins{}); !errors.Is(err, ErrTransition) {
		t.Fatal("skipped a phase")
	}
	if err := h.Apply(CreateBegins{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	if err := h.Apply(RemoteNamed{ID: "vm"}); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(id)
	if err != nil || got.RemoteID != "vm" || got.Phase != Creating || got.Cleanup != CleanupPending || !got.Debt() {
		t.Fatalf("%+v %v", got, err)
	}
	if _, ok, _ := s.TryAcquire(id); ok {
		t.Fatal("second holder")
	}
	if s.CancelRequested(id) || s.RequestCancel(id) != nil || s.RequestCancel(id) != nil || !s.CancelRequested(id) {
		t.Error("cancel must be idempotent")
	}
	h.Release(t.Context())
	h2, ok, err := s.TryAcquire(id)
	if !ok || err != nil {
		t.Fatal(ok, err)
	}
	h2.Apply(DeletionBegins{})
	if n, err := s.Prune(t.Context(), 0); n.Leases != 0 || err != nil {
		t.Fatalf("pruned an open lease: %+v %v", n, err)
	}
	h2.Apply(DeletionProven{Evidence: EvidenceProvider})
	h2.Release(t.Context())
	s.UpdateAccount(t.Context(), got.Account, func(a *Account) error {
		if len(a.Live) != 0 || len(a.Starts) != 1 {
			t.Errorf("account %+v", a)
		}
		return nil
	})
	if _, err := s.Get("../../etc"); !errors.Is(err, ErrNotFound) {
		t.Errorf("bad ID: %v", err)
	}
}

func TestReserveRace(t *testing.T) {
	s := open(t)
	var wg sync.WaitGroup
	var admitted, denied atomic.Int32
	for range 50 {
		wg.Go(func() {
			h, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{MaxLive: 7})
			switch {
			case err != nil:
				t.Error(err)
			case d != nil:
				if d.Reason != "max_live" {
					t.Error(d.Reason)
				}
				denied.Add(1)
			default:
				admitted.Add(1)
				h.lock.Unlock()
			}
		})
	}
	wg.Wait()
	if admitted.Load() != 7 || denied.Load() != 43 {
		t.Fatalf("admitted %d denied %d", admitted.Load(), denied.Load())
	}
}

func TestAdmissionLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openMem(t)
		lim := Limits{PerMinute: 2, PerHour: 3, PerDay: 4}
		try := func(profile string, mib int64, lim Limits) (*Held, *Denied) {
			l := newLease(provider.NewLeaseID())
			l.Profile, l.AwakeMiB = profile, mib
			h, d, err := s.Reserve(t.Context(), l, lim)
			if err != nil {
				t.Fatal(err)
			}
			return h, d
		}
		finish := func(h *Held) {
			h.Apply(NothingCreated{})
			h.Release(t.Context())
		}
		want := func(d *Denied, reason string, in time.Duration) {
			t.Helper()
			if d == nil || d.Reason != reason || in > 0 && time.Until(d.RetryAt).Round(time.Second) != in {
				t.Fatalf("denied = %+v, want %s in %s", d, reason, in)
			}
		}
		for range 2 {
			h, d := try("one", 0, lim)
			if d != nil {
				t.Fatal(d)
			}
			finish(h)
		}
		_, d := try("two", 0, lim) // a sibling profile shares the window
		want(d, "starts_per_min", time.Minute)
		time.Sleep(time.Minute)
		h, _ := try("one", 0, lim)
		finish(h)
		_, d = try("one", 0, lim)
		want(d, "starts_per_hour", 59*time.Minute)
		time.Sleep(time.Hour)
		h, _ = try("one", 0, lim)
		_, d = try("one", 0, lim)
		want(d, "starts_per_day", 24*time.Hour-61*time.Minute)
		if err := s.ForgetStart(t.Context(), h.Lease()); err != nil {
			t.Fatal(err)
		}
		finish(h)

		a, _ := try("one", 6000, Limits{MemoryMiB: 10000, ProfileMaxLive: 1})
		_, d = try("two", 6000, Limits{MemoryMiB: 10000})
		want(d, "awake_ram", 0)
		_, d = try("one", 1, Limits{MemoryMiB: 10000, ProfileMaxLive: 1})
		want(d, "profile_max_live", 0)
		finish(a)

		key := a.Lease().Account
		s.Cool(t.Context(), key, ProfileLane("one"), time.Now().Add(time.Minute))
		s.Cool(t.Context(), key, ProfileLane("one"), time.Now().Add(time.Second)) // never shortens
		_, d = try("one", 0, Limits{})
		want(d, "cooldown", time.Minute)
		if h, d := try("two", 0, Limits{}); d != nil {
			t.Fatal("profile lane blocked a sibling")
		} else {
			finish(h)
		}
	})
}

func TestSIGKILLFreesTheLease(t *testing.T) {
	s := open(t)
	id := provider.NewLeaseID()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "BURST_TEST_LEASE_DIR="+s.dir, "BURST_TEST_LEASE_ID="+id)
	in, _ := cmd.StdinPipe()
	defer in.Close()
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line := make([]byte, 5)
	if _, err := io.ReadFull(out, line); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.TryAcquire(id); ok || err != nil {
		t.Fatalf("took a live lease (%v)", err)
	}
	cmd.Process.Kill()
	cmd.Wait()
	h, ok, err := s.TryAcquire(id)
	if !ok || err != nil || h.Lease().Phase != Creating {
		t.Fatalf("after SIGKILL: %v %v", ok, err)
	}
	h.Release(t.Context())
}

func TestPruneCollectsWaves(t *testing.T) {
	s := open(t)
	mk := func(wave string) *Held {
		l := newLease(provider.NewLeaseID())
		l.Wave = wave
		lock, err := s.NewWave(t.Context(), wave)
		if err != nil {
			t.Fatal(err)
		}
		lock.Unlock()
		h, _, err := s.Reserve(t.Context(), l, Limits{})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	done, open := mk("done"), mk("open")
	done.Apply(NothingCreated{})
	done.Release(t.Context())
	open.Apply(CreateBegins{})
	open.Release(t.Context())
	busy, _ := s.NewWave(t.Context(), "busy") // exported, but no lease yet
	defer busy.Unlock()
	n, err := s.Prune(t.Context(), 0)
	if err != nil || n != (Pruned{Leases: 1, Waves: 1}) {
		t.Fatalf("%+v %v", n, err)
	}
	for wave, want := range map[string]bool{"done": false, "open": true, "busy": true} {
		if _, err := os.Stat(s.WaveDir(wave)); (err == nil) != want {
			t.Errorf("wave %s exists = %v", wave, err == nil)
		}
	}
	if n, _ := s.Prune(t.Context(), time.Hour); n.Leases != 0 {
		t.Error("age ignored")
	}
	halfOld, halfNew := s.Path(provider.NewLeaseID()), s.Path(provider.NewLeaseID())
	os.Mkdir(halfOld, 0o700)
	os.Mkdir(halfNew, 0o700)
	os.Chtimes(halfOld, time.Now().Add(-2*time.Hour), time.Now().Add(-2*time.Hour))
	s.Prune(t.Context(), time.Hour)
	if _, err := os.Stat(halfOld); err == nil {
		t.Error("an old empty lease directory is left")
	}
	if _, err := os.Stat(halfNew); err != nil {
		t.Error("a lease in the making was removed")
	}
	// A damaged lease blocks wave cleanup but not the listing of the others.
	os.WriteFile(s.Path(open.Lease().ID, "lease.json"), []byte("{"), 0o600)
	if _, err := s.List(); err == nil {
		t.Error("damage hidden")
	}
	s.Prune(t.Context(), 0)
	if _, err := os.Stat(s.WaveDir("open")); err != nil {
		t.Error("wave of a damaged lease removed")
	}
}

func quota(t *testing.T, s *Store) (live, starts int) {
	t.Helper()
	err := s.UpdateAccount(t.Context(), newLease("").Account, func(a *Account) error {
		live, starts = len(a.Live), len(a.Starts)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return live, starts
}

func TestBrokenReserveGivesItsSlotBack(t *testing.T) {
	s, full := openMem(t), errors.New("disk full")
	l := newLease(provider.NewLeaseID())
	// The slot is booked and the directory exists, then the first write fails.
	s.disk.Spoil(s.Path(l.ID), full)
	if _, _, err := s.Reserve(t.Context(), l, Limits{MaxLive: 1}); !errors.Is(err, full) {
		t.Fatalf("err = %v", err)
	}
	if live, starts := quota(t, s); live != 0 || starts != 0 || s.disk.Exists(s.Path(l.ID)) {
		t.Errorf("%d slots and %d starts are lost", live, starts)
	}
	if h, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{MaxLive: 1}); h == nil || d != nil || err != nil {
		t.Errorf("the only slot is gone: %+v %v", d, err)
	}
	// The directory of a lease that already exists is not ours to remove.
	taken := reserve(t, s)
	if _, _, err := s.Reserve(t.Context(), newLease(taken.Lease().ID), Limits{}); err == nil {
		t.Error("the same lease twice")
	}
	if _, err := s.Get(taken.Lease().ID); err != nil {
		t.Errorf("the first lease was removed: %v", err)
	}
}

func TestDeniedSaysWhenWaitingIsUseless(t *testing.T) {
	s := openMem(t)
	try := func() *Denied {
		_, d, err := s.Reserve(t.Context(), newLease(provider.NewLeaseID()), Limits{MaxLive: 2})
		if err != nil || d == nil {
			t.Fatalf("%+v %v", d, err)
		}
		return d
	}
	a, b := reserve(t, s), reserve(t, s)
	if try().Stuck {
		t.Error("two living holders count as stuck")
	}
	for _, h := range []*Held{a, b} {
		h.Apply(CreateBegins{})
		h.Release(t.Context()) // the process gave up, the sandbox may still exist
	}
	if d := try(); !d.Stuck || d.Reason != "max_live" {
		t.Errorf("%+v", d)
	}
	if h, ok, err := s.TryAcquire(a.Lease().ID); !ok || err != nil {
		t.Error("the check kept a lock")
	} else {
		if try().Stuck {
			t.Error("a new holder can still free its slot")
		}
		h.Release(t.Context())
	}
	s.Cool(t.Context(), a.Lease().Account, AccountLane, time.Now().Add(time.Hour))
	if d := try(); !d.Stuck || d.RetryAt.IsZero() {
		t.Errorf("the end of a cooldown brings no slot back: %+v", d)
	}
}

func TestPruneKeepsTheLockAndSkipsStrayFiles(t *testing.T) {
	s := open(t)
	h := reserve(t, s)
	h.Apply(NothingCreated{})
	listed := h.Lease()
	h.Release(t.Context())
	os.WriteFile(filepath.Join(s.dir, "waves", ".DS_Store"), nil, 0o600)
	os.WriteFile(filepath.Join(s.dir, "waves", "notes"), nil, 0o600)
	// Another process changed the lease after Prune had listed it.
	h, _, _ = s.TryAcquire(listed.ID)
	h.Apply(OutcomeKnown{Work: Work{Outcome: OutcomeLost, Detail: "new"}})
	h.Release(t.Context())
	if gone, err := s.pruneLease(t.Context(), listed, listed.Updated); gone || err != nil {
		t.Errorf("removed a lease that was just used (%v)", err)
	}
	if h, ok, _ := s.TryAcquire(listed.ID); !ok {
		t.Error("prune kept the lock")
	} else if _, err := s.Prune(t.Context(), 0); err != nil {
		t.Error(err)
	} else if _, err := s.Get(listed.ID); err != nil {
		t.Error("prune removed a lease that is in use")
	} else {
		h.Release(t.Context())
	}
	if n, err := s.Prune(t.Context(), 0); n.Leases != 1 || err != nil {
		t.Errorf("%+v %v", n, err)
	}
	if _, err := os.Stat(filepath.Join(s.dir, "waves", "notes")); err != nil {
		t.Error("prune removed a file that isn't a wave")
	}
}

func TestALookLeavesTheLeaseAlone(t *testing.T) {
	s := open(t)
	h := reserve(t, s)
	id, file := h.Lease().ID, s.Path(h.Lease().ID, "looked")
	before, _ := os.ReadFile(s.Path(id, "lease.json"))
	if at := s.LookedAt(id); !at.IsZero() {
		t.Errorf("nobody has looked, but %s", at)
	}
	now := time.Now()
	if err := s.MarkLooked(id, now); err != nil {
		t.Fatal(err)
	}
	other, err := Open(s.Dir())
	if err != nil || !other.LookedAt(id).Equal(now) {
		t.Errorf("another process reads %s, want %s: %v", other.LookedAt(id), now, err)
	}
	info, err := os.Stat(file)
	after, _ := os.ReadFile(s.Path(id, "lease.json"))
	if err != nil || info.Mode().Perm() != 0o600 || !bytes.Equal(before, after) {
		t.Errorf("%v %v, lease.json changed: %v", info, err, !bytes.Equal(before, after))
	}
	if ls, err := s.List(); len(ls) != 1 || err != nil {
		t.Errorf("%v %v", ls, err)
	}
	if ids, err := s.Index(t.Context()); len(ids) != 1 || err != nil {
		t.Errorf("%v %v", ids, err)
	}
	if open, err := s.Receipts(); len(open) != 0 || err != nil {
		t.Errorf("%v %v", open, err)
	}
	os.WriteFile(file, []byte("{"), 0o600)
	if at := s.LookedAt(id); !at.IsZero() {
		t.Errorf("a damaged file says %s", at)
	}
	if err := errors.Join(h.Apply(NothingCreated{}), h.Release(t.Context())); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Prune(t.Context(), 0); n.Leases != 1 || err != nil || s.disk.Exists(s.Path(id)) {
		t.Errorf("%+v %v", n, err)
	}
	if err := s.MarkLooked(id, now); err == nil || s.disk.Exists(s.Path(id)) {
		t.Errorf("a late look brings the lease back: %v", err)
	}

	lost := provider.NewLeaseID()
	if err := errors.Join(s.disk.AddDir(s.Path(lost)), s.MarkLooked(lost, now), os.Chtimes(s.Path(lost), now, now.Add(-2*time.Hour))); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Prune(t.Context(), 0); err != nil || s.disk.Exists(s.Path(lost)) {
		t.Errorf("a directory with nothing but a look stays: %v", err)
	}
}

func TestWaveCancel(t *testing.T) {
	s := openMem(t)
	if err := s.CancelWave("w1"); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown wave: %v", err)
	}
	for _, bad := range []string{"", ".", "..", "../leases", "a/b"} {
		if err := s.CancelWave(bad); !errors.Is(err, ErrNotFound) {
			t.Errorf("%q: %v", bad, err)
		}
	}
	lock, err := s.NewWave(t.Context(), "w1")
	if err != nil {
		t.Fatal(err)
	}
	old, _ := s.NewWave(t.Context(), "old")
	old.Unlock()
	if live, err := s.LiveWaves(); err != nil || len(live) != 1 || live[0] != "w1" {
		t.Errorf("%v %v", live, err)
	}
	if s.WaveCanceled("w1") || s.CancelWave("w1") != nil || s.CancelWave("w1") != nil || !s.WaveCanceled("w1") || s.WaveCanceled("old") {
		t.Error("the marker")
	}
	lock.Unlock()
}
