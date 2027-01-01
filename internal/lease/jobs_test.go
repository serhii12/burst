package lease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/provider"
)

func newWaveID() string { return "w" + provider.NewLeaseID()[1:] }

func beginWave(t *testing.T, s *Store, id string) *fsx.FileLock {
	t.Helper()
	lock, err := s.NewWave(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return lock
}

func rosterFor(wave string, names ...string) Roster {
	r := Roster{Wave: wave, Parallel: 2, Profiles: []string{"one"}, Posture: provider.PostureAgentProxy}
	for i, name := range names {
		r.Jobs = append(r.Jobs, Job{Index: i, Name: name, TimeoutNS: int64(time.Minute)})
	}
	return r
}

func TestRosterRoundTrip(t *testing.T) {
	s, id := open(t), newWaveID()
	defer beginWave(t, s, id).Unlock()
	in := rosterFor(id, "a", strings.Repeat("é", 70))
	if err := s.PostJobs(in); err != nil {
		t.Fatal(err)
	}
	got, err := s.Jobs(id)
	if err != nil || len(got.Jobs) != 2 || got.Jobs[0] != in.Jobs[0] || got.Posture != in.Posture || got.Created.IsZero() {
		t.Fatalf("%+v %v", got, err)
	}
	if name := got.Jobs[1].Name; len(name) != maxJobName || !utf8.ValidString(name) {
		t.Errorf("a long name became %d bytes: %q", len(name), name)
	}
	if len(in.Jobs[1].Name) != 140 {
		t.Error("the jobs of the caller changed")
	}
	info, err := os.Stat(filepath.Join(s.WaveDir(id), rosterFile))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("%v %v", info, err)
	}
	if err := s.PostJobs(in); !errors.Is(err, fs.ErrExist) {
		t.Errorf("written twice: %v", err)
	}
	most := rosterFor(newWaveID(), slices.Repeat([]string{strings.Repeat("\"", 200)}, maxJobs)...)
	defer beginWave(t, s, most.Wave).Unlock()
	if err := s.PostJobs(most); err != nil {
		t.Errorf("the largest wave: %v", err)
	}
	if got, err := s.Jobs(most.Wave); err != nil || len(got.Jobs) != maxJobs {
		t.Errorf("%d jobs, %v", len(got.Jobs), err)
	}
}

func TestADamagedRosterIsNone(t *testing.T) {
	s, id := open(t), newWaveID()
	defer beginWave(t, s, id).Unlock()
	path := filepath.Join(s.WaveDir(id), rosterFile)
	good, err := json.Marshal(Roster{Version: 1, Wave: id, Jobs: []Job{{Index: 0}, {Index: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	swap := func(old, new string) string { return strings.Replace(string(good), old, new, 1) }
	for name, text := range map[string]string{
		"empty": "", "null": "null", "broken": "{", "another wave": swap(id, newWaveID()), "a later version": swap(`"version":1`, `"version":2`),
		"a gap": swap(`"index":1`, `"index":2`), "no job": swap(`[{"index":0},{"index":1}]`, `[]`), "a long name": swap(`"index":1`, `"index":1,"name":"`+strings.Repeat("x", 200)+`"`),
		"5 MiB": string(good) + strings.Repeat(" ", 5<<20),
	} {
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		if r, err := s.Jobs(id); err == nil || len(r.Jobs) != 0 {
			t.Errorf("%s: %+v", name, r)
		}
	}
	os.Remove(path)
	outside := filepath.Join(t.TempDir(), "x")
	os.WriteFile(outside, good, 0o600)
	os.Symlink(outside, path)
	if _, err := s.Jobs(id); err == nil {
		t.Error("followed a link")
	}
	os.Remove(path)
	os.WriteFile(path, good, 0o600)
	if _, err := s.Jobs(id); err != nil {
		t.Error(err)
	}
	for _, bad := range []string{"", "..", "../" + id, ".x"} {
		if _, err := s.Jobs(bad); !errors.Is(err, ErrNotFound) {
			t.Errorf("%q: %v", bad, err)
		}
	}
}

func TestABadWaveIDTouchesNothing(t *testing.T) {
	s := open(t)
	for _, id := range []string{"", ".", "..", "../x", "/", "a/b", ".x"} {
		if err := s.PostJobs(rosterFor(id, "a")); err == nil {
			t.Errorf("%q passes", id)
		}
		r := rosterFor(id, "a")
		if r.Version = 1; r.check(id) == nil {
			t.Errorf("%q passes the check", id)
		}
		if _, err := s.JobsStamp(t.Context(), id); !errors.Is(err, ErrNotFound) {
			t.Errorf("%q: %v", id, err)
		}
	}
	filepath.WalkDir(filepath.Dir(s.dir), func(path string, e fs.DirEntry, _ error) error {
		if e != nil && !e.IsDir() {
			t.Errorf("wrote %s", path)
		}
		return nil
	})
}

func TestTheNewestWaveIsTheOnePublishedLast(t *testing.T) {
	s := open(t)
	now := time.Now().UTC().Round(0)
	add := func(created, locked time.Time) string {
		t.Helper()
		id := newWaveID()
		beginWave(t, s, id).Unlock()
		if !created.IsZero() {
			r := rosterFor(id, "a")
			r.Version, r.Created = 1, created
			raw, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			os.WriteFile(filepath.Join(s.WaveDir(id), rosterFile), raw, 0o600)
		}
		os.Chtimes(filepath.Join(s.WaveDir(id), "lock"), locked, locked)
		return id
	}
	order := func() (ids []string) {
		t.Helper()
		waves, err := s.Waves(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, w := range waves {
			ids = append(ids, w.ID)
		}
		return ids
	}
	empty, older := add(time.Time{}, now.Add(time.Hour)), add(time.Time{}, now.Add(-time.Hour))
	legacy := add(time.Time{}, now.Add(-2*time.Hour))
	l := newLease(provider.NewLeaseID())
	l.Wave = legacy
	h, _, err := s.Reserve(t.Context(), l, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	h.Release(t.Context())
	if got := order(); !slices.Equal(got, []string{legacy, empty, older}) {
		t.Errorf("without a list: %v", got)
	}
	first := add(now.Add(-time.Minute), now.Add(time.Minute))
	twins := []string{add(now, now.Add(-time.Minute)), add(now, now.Add(-time.Minute))}
	slices.Sort(twins)
	if got := order(); !slices.Equal(got[:3], append(twins, first)) {
		t.Errorf("%v, want %v and then %s", got, twins, first)
	}
	touched := now.Add(2 * time.Hour)
	if err := os.Chtimes(filepath.Join(s.WaveDir(twins[1]), "lock"), touched, touched); err != nil {
		t.Fatal(err)
	}
	if got := order(); !slices.Equal(got[:3], append(twins, first)) {
		t.Errorf("after a touch of the lock of %s: %v, want %v and then %s", twins[1], got, twins, first)
	}
}

func TestTheOrderOfWavesIsStrict(t *testing.T) {
	now := time.Now()
	waves := []Wave{{ID: "a"}, {ID: "b"}, {ID: "b", Born: now}, {ID: "a", Created: now}, {ID: "a", Published: true}, {ID: "b", Published: true, Created: now}}
	waves = append(waves, Wave{ID: "c", Published: true, Created: now, Born: now}, Wave{ID: "d", Published: true, Created: now, Born: now.Add(-time.Hour)})
	for i, a := range waves {
		for j, b := range waves {
			if c := newestFirst(a, b); (c == 0) != (i == j) || c != -newestFirst(b, a) {
				t.Errorf("%+v and %+v gave %d", a, b, c)
			}
			for _, c := range waves {
				if newestFirst(a, b) < 0 && newestFirst(b, c) < 0 && newestFirst(a, c) >= 0 {
					t.Errorf("%+v, %+v and %+v have no order", a, b, c)
				}
			}
		}
	}
}

func TestAListingIsWholeOrFails(t *testing.T) {
	s := open(t)
	var ids []string
	for range 3 {
		ids = append(ids, reserve(t, s).Lease().ID)
	}
	slices.Sort(ids)
	all, err := os.ReadDir(filepath.Join(s.dir, "leases"))
	if err != nil {
		t.Fatal(err)
	}
	type step struct {
		batch []fs.DirEntry
		err   error
	}
	for name, tt := range map[string]struct {
		steps []step
		want  error
	}{
		"an end of its own":        {[]step{{all, nil}, {nil, io.EOF}}, nil},
		"the end with the last":    {[]step{{all[:1], nil}, {all[1:], io.EOF}}, nil},
		"an error without a batch": {[]step{{all[:2], nil}, {nil, syscall.EIO}}, syscall.EIO},
		"an error with a batch":    {[]step{{all, syscall.EIO}}, syscall.EIO},
	} {
		next := func(int) ([]fs.DirEntry, error) {
			now := tt.steps[0]
			tt.steps = tt.steps[1:]
			return now.batch, now.err
		}
		got, err := leaseIDs(t.Context(), next)
		if !errors.Is(err, tt.want) || tt.want == nil && !slices.Equal(got, ids) || tt.want != nil && got != nil {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
}

func FuzzReadRoster(f *testing.F) {
	const wave = "w0123456789abcdef0123"
	f.Add([]byte(`{"version":1,"wave":"` + wave + `","jobs":[{"index":0,"name":"a"}]}`))
	f.Add([]byte(`{"jobs":[{"index":-1}]}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		r, err := readRoster(raw, wave)
		if err == nil && (len(r.Jobs) == 0 || r.Wave != wave || r.Jobs[len(r.Jobs)-1].Index != len(r.Jobs)-1) {
			t.Errorf("%q gave %+v", raw, r)
		}
	})
}

// TestNewWaveKeepsPruneOut: between its directory and its lock a new wave looked like an old one.
func TestNewWaveKeepsPruneOut(t *testing.T) {
	s := open(t)
	guard, err := s.disk.Lock(t.Context(), filepath.Join(s.dir, "store.lock"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	id := newWaveID()
	if lock, err := s.NewWave(ctx, id); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a wave began while the store was locked: %v", err)
		lock.Unlock()
	}
	if s.disk.Exists(s.WaveDir(id)) {
		t.Error("its directory is there already")
	}
	guard.Unlock()

	var wg sync.WaitGroup
	done := make(chan struct{})
	wg.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
			}
			if _, err := s.Prune(t.Context(), 0); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for range 50 {
		id := newWaveID()
		lock, err := s.NewWave(t.Context(), id)
		if err != nil {
			t.Error(err)
			break
		}
		if err := s.PostJobs(rosterFor(id, "a")); err != nil {
			t.Errorf("the wave was pruned at birth: %v", err)
		}
		lock.Unlock()
	}
	close(done)
	wg.Wait()
}

func TestPruneTakesTheRosterAlong(t *testing.T) {
	s, id := open(t), newWaveID()
	lock := beginWave(t, s, id)
	if err := s.PostJobs(rosterFor(id, "a")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Prune(t.Context(), 0); err != nil || !s.disk.Exists(s.WaveDir(id)) {
		t.Fatalf("a live wave is gone: %v", err)
	}
	lock.Unlock()
	if n, err := s.Prune(t.Context(), 0); err != nil || n.Waves != 1 || s.disk.Exists(s.WaveDir(id)) {
		t.Errorf("%+v %v", n, err)
	}
}

func TestTheIndexOfALeaseIsOptional(t *testing.T) {
	s := open(t)
	l := newLease(provider.NewLeaseID())
	l.Index = new(0)
	h, _, err := s.Reserve(t.Context(), l, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	h.Release(t.Context())
	path := s.Path(l.ID, "lease.json")
	if got, err := s.Get(l.ID); err != nil || got.Index == nil || *got.Index != 0 {
		t.Fatalf("%+v %v", got, err)
	}
	raw, _ := os.ReadFile(path)
	old := strings.Replace(string(raw), "  \"index\": 0,\n", "", 1)
	if old == string(raw) {
		t.Fatal("the file has no index")
	}
	os.WriteFile(path, []byte(old), 0o600)
	if got, err := s.Get(l.ID); err != nil || got.Index != nil {
		t.Errorf("a lease of an older version: %+v %v", got, err)
	}
}

func TestOnlyLooking(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	if _, err := OpenReadOnly(t.Context(), dir); !errors.Is(err, ErrNotFound) {
		t.Errorf("without a state: %v", err)
	}
	if _, err := os.Stat(dir); err == nil {
		t.Error("the look made a directory")
	}
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	old, live := newWaveID(), newWaveID()
	beginWave(t, s, old).Unlock()
	before := time.Now().Add(-time.Minute)
	os.Chtimes(filepath.Join(s.WaveDir(old), "lock"), before, before)
	lock := beginWave(t, s, live)
	os.Mkdir(s.WaveDir(newWaveID()), 0o700)
	look, err := OpenReadOnly(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	waves, err := look.Waves(t.Context())
	if err != nil || len(waves) != 2 || waves[0].ID != live || !waves[0].Live || waves[1].ID != old || waves[1].Live {
		t.Fatalf("%+v %v", waves, err)
	}
	lock.Unlock()
	// Two viewers at once: neither may take the other one for the owner.
	f, err := os.Open(filepath.Join(s.WaveDir(live), "lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH); err != nil {
		t.Fatal(err)
	}
	if w, err := look.Wave(t.Context(), live); err != nil || w.Live {
		t.Errorf("%+v %v", w, err)
	}
	for _, id := range []string{"", "w1", "../x", newWaveID(), strings.ToUpper(live)} {
		if _, err := look.Wave(t.Context(), id); !errors.Is(err, ErrNotFound) {
			t.Errorf("%q: %v", id, err)
		}
	}
}

func TestIndexReadsTheDirectoryOnlyWhenItChanged(t *testing.T) {
	s := open(t)
	first := reserve(t, s)
	dir := filepath.Join(s.dir, "leases")
	past := time.Now().Add(-time.Minute)
	os.WriteFile(filepath.Join(dir, "stray"), nil, 0o600)
	os.Chtimes(dir, past, past)
	got, err := s.Index(t.Context())
	if err != nil || !slices.Equal(got, []string{first.Lease().ID}) {
		t.Fatalf("%v %v", got, err)
	}
	second := reserve(t, s)
	os.Chtimes(dir, past, past)
	if got, _ := s.Index(t.Context()); len(got) != 1 {
		t.Errorf("read again without a change: %v", got)
	}
	now := time.Now()
	os.Chtimes(dir, now, now)
	if got, _ := s.Index(t.Context()); len(got) != 2 || !slices.Contains(got, second.Lease().ID) {
		t.Errorf("missed a lease: %v", got)
	}
	third := reserve(t, s)
	os.Chtimes(dir, now, now) // as on a disk with a coarse clock
	if got, _ := s.Index(t.Context()); !slices.Contains(got, third.Lease().ID) {
		t.Errorf("trusted a time stamp that was too fresh: %v", got)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Index(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("went on after the end: %v", err)
	}
}

func TestOpenLogTakesOnlyAPlainPrivateFile(t *testing.T) {
	s := open(t)
	id := reserve(t, s).Lease().ID
	path := s.Path(id, LogFile)
	outside := filepath.Join(t.TempDir(), "secret")
	os.WriteFile(outside, []byte("secret\n"), 0o600)
	tries := func(name, id string, good bool) {
		t.Helper()
		ended := make(chan error, 1)
		go func() {
			f, _, err := s.OpenLog(t.Context(), id)
			if err == nil {
				f.Close()
			}
			ended <- err
		}()
		select {
		case err := <-ended:
			if (err == nil) != good {
				t.Errorf("%s: %v", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: it hangs", name)
		}
	}
	tries("no log", id, false)
	for name, make := range map[string]func() error{
		"a link":      func() error { return os.Symlink(outside, path) },
		"a near link": func() error { return os.Symlink("lease.json", path) },
		"a hard link": func() error { return os.Link(s.Path(id, "lease.json"), path) },
		"a pipe":      func() error { return syscall.Mkfifo(path, 0o600) },
		"a directory": func() error { return os.Mkdir(path, 0o700) },
		"open to all": func() error { return errors.Join(os.WriteFile(path, nil, 0o600), os.Chmod(path, 0o644)) },
	} {
		if err := make(); err != nil {
			t.Fatal(name, err)
		}
		tries(name, id, false)
		os.Remove(path)
	}
	os.WriteFile(path, []byte("x\n"), 0o600)
	tries("a log", id, true)
	for _, bad := range []string{"", "..", "../" + id, id + "/../" + id, id[:20], id + "\x00"} {
		tries(fmt.Sprintf("%q", bad), bad, false)
	}
	moved := s.Path(provider.NewLeaseID())
	if err := errors.Join(os.Rename(s.Path(id), moved), os.Symlink(moved, s.Path(id))); err != nil {
		t.Fatal(err)
	}
	tries("a link in place of the lease", id, false)
}
