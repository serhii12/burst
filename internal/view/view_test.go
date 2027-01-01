package view

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/provider"
)

const hidden = "TOPSECRET"

// scrub stands in for the one of the command, which has its own tests.
func scrub(text string) string {
	var b strings.Builder
	for l := range strings.Lines(text) {
		if strings.Contains(l, hidden) {
			l = "[redacted]\n"
		}
		b.WriteString(strings.ReplaceAll(l, "\x1b", ""))
	}
	return b.String()
}

type stage struct {
	t     testing.TB
	store *lease.Store
	wave  string
	free  func()
}

func newStage(t testing.TB, names ...string) *stage {
	t.Helper()
	s, err := lease.Open(filepath.Join(t.TempDir(), "state"))
	if err != nil {
		t.Fatal(err)
	}
	st := &stage{t: t, store: s, wave: "w" + provider.NewLeaseID()[1:]}
	lock, err := s.NewWave(t.Context(), st.wave)
	if err != nil {
		t.Fatal(err)
	}
	st.free = func() { lock.Unlock() }
	t.Cleanup(st.free)
	if len(names) > 0 {
		r := lease.Roster{Wave: st.wave, Parallel: 2, Profiles: []string{"one"}}
		for i, name := range names {
			r.Jobs = append(r.Jobs, lease.Job{Index: i, Name: name})
		}
		if err := s.PostJobs(r); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

// put writes a lease as another process would. An index below 0 stands for none.
func (s *stage) put(index int, phase lease.Phase, change func(*lease.Lease)) lease.Lease {
	s.t.Helper()
	now := time.Now().UTC().Round(0)
	l := lease.Lease{Version: 1, ID: provider.NewLeaseID(), Wave: s.wave, Name: fmt.Sprintf("job-%d", index), Pool: "p0123456789abcdef", Profile: "one",
		Account: provider.AccountKey{Provider: "fake", AccountID: "acct-7"}, Phase: phase, Created: now, Updated: now, Expires: now.Add(30 * time.Minute), Attempt: 1}
	if index >= 0 {
		l.Index = &index
	}
	switch phase {
	case lease.Reserved:
		l.Cleanup = lease.CleanupNone
	case lease.Deleted:
		l.Cleanup, l.Evidence, l.RemoteID, l.Outcome = lease.CleanupConfirmed, lease.EvidenceProvider, "vm", lease.OutcomeOK
	case lease.Abandoned:
		l.Cleanup = lease.CleanupConfirmed
	default:
		l.Cleanup, l.RemoteID = lease.CleanupPending, "vm"
	}
	if change != nil {
		change(&l)
	}
	s.write(l)
	return l
}

func (s *stage) write(l lease.Lease) {
	s.t.Helper()
	raw, err := json.Marshal(l)
	if err != nil {
		s.t.Fatal(err)
	}
	if err := errors.Join(os.MkdirAll(s.store.Path(l.ID), 0o700), s.store.Disk().WriteAtomic(s.store.Path(l.ID, "lease.json"), raw, 0o600, false)); err != nil {
		s.t.Fatal(err)
	}
}

func (s *stage) log(id, text string) {
	s.t.Helper()
	if err := os.WriteFile(s.store.Path(id, "out.log"), []byte(text), 0o600); err != nil {
		s.t.Fatal(err)
	}
}

func look(t *testing.T, r *Reader, wave string, now time.Time) Snapshot {
	t.Helper()
	s, err := r.Snapshot(t.Context(), wave, now, Window{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func states(s Snapshot) string {
	var out []string
	for _, r := range s.Rows {
		out = append(out, string(r.State))
	}
	return strings.Join(out, " ")
}

func TestRowsOfAWave(t *testing.T) {
	st := newStage(t, "a", "b "+hidden, "c", "d", "e")
	r := NewReader(st.store, scrub)
	if s := look(t, r, st.wave, time.Now()); states(s) != "queued queued queued queued queued" || !s.Live || s.Partial || s.Settled() || s.Rows[1].Name != "[redacted]" {
		t.Fatalf("%+v", s)
	}
	first := st.put(0, lease.Deleted, func(l *lease.Lease) { l.Outcome, l.Created = lease.OutcomeInfraFailed, l.Created.Add(-time.Minute) })
	again := st.put(0, lease.Running, func(l *lease.Lease) { l.Attempt = 2 })
	st.log(again.ID, "one\n\x1b]52;c;x\x07two\n"+"half")
	ready := st.put(1, lease.Ready, nil)
	done := st.put(2, lease.Deleted, func(l *lease.Lease) {
		l.PatchSHA, l.PatchBytes, l.Verdict = strings.Repeat("a", 64), 9, "warn"
	})
	os.WriteFile(st.store.Path(done.ID, "verdict.json"), []byte(`{"version":1,"level":"warn","files":[{},{}],"findings":[{"rule":"ci"},{"rule":"ci"},{"rule":"x `+hidden+`"}]}`), 0o600)
	st.put(-1, lease.Reserved, func(l *lease.Lease) { l.Wave = "w" + provider.NewLeaseID()[1:] })
	s := look(t, r, st.wave, time.Now())
	if states(s) != "running ready ok queued queued" || s.Total != 5 || s.Counts[Queued] != 2 {
		t.Fatalf("%s %+v", states(s), s.Counts)
	}
	if got := s.Rows[0]; got.Lease != again.ID || got.Attempt != 2 || got.Last != "]52;c;x\atwo" || !got.Active {
		t.Errorf("%+v, want the newer of %s and %s", got, first.ID, again.ID)
	}
	if got := s.Rows[2]; got.Files != 2 || !slices.Equal(got.Rules, []string{"ci", "[redacted]"}) || !got.Patch || got.Verdict != "warn" {
		t.Errorf("%+v", got)
	}
	st.free()
	if s = look(t, r, st.wave, time.Now()); states(s) != "stalled stalled ok unplaced unplaced" || s.Live || s.Settled() {
		t.Errorf("after a crash: %s", states(s))
	}
	if err := st.store.CancelWave(st.wave); err != nil {
		t.Fatal(err)
	}
	for _, l := range []lease.Lease{again, ready} {
		l.Phase, l.Cleanup, l.Evidence, l.Outcome = lease.Deleted, lease.CleanupConfirmed, lease.EvidenceProvider, lease.OutcomeCanceled
		st.write(l)
	}
	if s = look(t, r, st.wave, time.Now()); states(s) != "canceled canceled ok canceled canceled" || !s.Settled() {
		t.Errorf("after the cleanup: %s", states(s))
	}
	os.RemoveAll(st.store.Path(done.ID))
	if s = look(t, r, st.wave, time.Now().Add(time.Hour)); s.Rows[2].Lease != "" {
		t.Errorf("a pruned lease stays: %+v", s.Rows[2])
	}
	os.RemoveAll(st.store.WaveDir(st.wave))
	if _, err := r.Snapshot(t.Context(), st.wave, time.Now(), Window{}); !errors.Is(err, lease.ErrNotFound) {
		t.Errorf("a wave that is gone: %v", err)
	}
}

func TestAWaveWithoutItsListShowsItsLeases(t *testing.T) {
	st := newStage(t)
	r := NewReader(st.store, scrub)
	if s := look(t, r, st.wave, time.Now()); !s.Partial || s.Total != 0 || Summary(s) != "no job yet" {
		t.Errorf("%+v", s)
	}
	st.put(-1, lease.Running, nil)
	st.put(3, lease.Creating, nil)
	if s := look(t, r, st.wave, time.Now()); states(s) != "creating running" || s.Rows[0].Index != 3 || s.Rows[1].Index != -1 || !strings.Contains(title(s), "unknown") {
		t.Errorf("%+v", s)
	}
	os.WriteFile(st.store.Path(st.put(4, lease.Running, nil).ID, "lease.json"), []byte("{"), 0o600)
	if s := look(t, r, st.wave, time.Now()); s.Unreadable != 1 || s.Damaged != 0 || s.Total != 2 || !strings.Contains(Summary(s), "1 unreadable") {
		t.Errorf("%+v", s)
	}
}

func TestOldLeasesCostNothing(t *testing.T) {
	st := newStage(t, "a", "b")
	past := time.Now().Add(-2 * time.Hour)
	old := st.put(-1, lease.Deleted, func(l *lease.Lease) { l.Wave = "other" })
	done := st.put(0, lease.Deleted, nil)
	os.WriteFile(st.store.Path(old.ID, "lease.json"), []byte("{"), 0o600) // whoever reads it says so
	os.Chtimes(st.store.Path(old.ID), past, past)
	r := NewReader(st.store, scrub)
	now := time.Now().Add(time.Minute)
	if s := look(t, r, st.wave, now); s.Unreadable != 0 || states(s) != "ok queued" {
		t.Fatalf("%+v", s)
	}
	kept := r.members[done.ID]
	at, err := st.store.Changed(t.Context(), done.ID)
	if err != nil {
		t.Fatal(err)
	}
	look(t, r, st.wave, now.Add(recheck+time.Second))
	if r.members[done.ID] != kept {
		t.Error("read a finished lease again without a change")
	}
	done.Outcome = lease.OutcomeJobFailed
	st.write(done)
	os.Chtimes(st.store.Path(done.ID), at.Add(time.Second), at.Add(time.Second))
	if s := look(t, r, st.wave, now.Add(3*recheck)); states(s) != "job_failed queued" {
		t.Errorf("missed a change: %s", states(s))
	}
}

// TestNoChunkCutsALine asks from every kind of offset, as a hostile client could.
func TestNoChunkCutsALine(t *testing.T) {
	st := newStage(t, "a")
	l := st.put(0, lease.Running, nil)
	r := NewReader(st.store, func(text string) string { return text })
	rng := rand.New(rand.NewPCG(1, 2))
	var text strings.Builder
	whole := map[string]bool{"": true}
	for i := range 400 {
		size := rng.IntN(300)
		if i%90 == 50 {
			size = MaxChunk - 2 + i%7
		}
		if i == 200 {
			size = 300 << 10
		}
		line := fmt.Sprintf("%d:%s", i, strings.Repeat("x", size))
		whole[line] = true
		text.WriteString(line + "\n")
	}
	st.log(l.ID, text.String()+"the end is still op")
	size := int64(text.Len())
	check := func(c Chunk) {
		t.Helper()
		for line := range strings.Lines(c.Text) {
			if line = strings.TrimSuffix(line, "\n"); !whole[line] && !strings.HasPrefix(line, "[a line of more than") {
				t.Fatalf("from %d came a part of a line: %.60q", c.From, line)
			}
		}
		if len(c.Text) > MaxChunk {
			t.Fatalf("%d bytes at once", len(c.Text))
		}
	}
	for range 2000 {
		c, err := r.Log(t.Context(), st.wave, l.ID, rng.Int64N(size+20), 0, "")
		if err != nil {
			t.Fatal(err)
		}
		check(c)
		if c, err = r.Log(t.Context(), st.wave, l.ID, -1, rng.Int64N(MaxChunk)+1, ""); err != nil {
			t.Fatal(err)
		}
		check(c)
	}
	seen, at, rounds := 0, int64(0), 0
	for at < size {
		c, err := r.Log(t.Context(), st.wave, l.ID, at, 0, "")
		if err != nil || c.Next <= at || c.Reset {
			t.Fatalf("stuck at %d: %+v %v", at, c.Next, err)
		}
		check(c)
		at, rounds, seen = c.Next, rounds+1, seen+strings.Count(c.Text, "\n")
	}
	if at != size || rounds > 40 || seen != 400 {
		t.Errorf("%d lines in %d rounds, ended at %d of %d", seen, rounds, at, size)
	}
	if c, err := r.Log(t.Context(), st.wave, l.ID, -1, 4096, ""); err != nil || c.Next != size || !strings.HasSuffix(c.Text, "\n") {
		t.Errorf("the tail: %+v %v", c, err)
	}
	l.Phase, l.Cleanup, l.Evidence = lease.Deleted, lease.CleanupConfirmed, lease.EvidenceProvider
	st.write(l)
	if c, err := r.Log(t.Context(), st.wave, l.ID, size, 0, ""); err != nil || c.Text != "the end is still op" {
		t.Errorf("the last line without an end: %+v %v", c, err)
	}
	st.log(l.ID, "new\n")
	if c, err := r.Log(t.Context(), st.wave, l.ID, size, 100, ""); err != nil || !c.Reset || c.Text != "new\n" || c.Next != 4 {
		t.Errorf("a log that got shorter: %+v %v", c, err)
	}
	st.log(l.ID, strings.Repeat("y", 200)+"\n")
	if c, err := r.Log(t.Context(), st.wave, l.ID, -1, 10, ""); err != nil || !strings.HasPrefix(c.Text, "[a line of more than") || c.Next != 201 {
		t.Errorf("a tail inside of one line: %+v %v", c, err)
	}
}

func TestALogBelongsToItsWave(t *testing.T) {
	st := newStage(t, "a")
	other := st.put(0, lease.Running, func(l *lease.Lease) { l.Wave = "w" + provider.NewLeaseID()[1:] })
	st.log(other.ID, "x\n")
	mine := st.put(0, lease.Running, nil)
	r := NewReader(st.store, scrub)
	if _, err := r.Log(t.Context(), st.wave, other.ID, -1, 10, ""); !errors.Is(err, lease.ErrNotFound) {
		t.Errorf("the log of another wave: %v", err)
	}
	if c, err := r.Log(t.Context(), st.wave, mine.ID, -1, 10, ""); err != nil || c.Text != "" || c.Size != 0 {
		t.Errorf("before the first line: %+v %v", c, err)
	}
	os.Symlink(st.store.Path(other.ID, "out.log"), st.store.Path(mine.ID, "out.log"))
	if c, err := r.Log(t.Context(), st.wave, mine.ID, -1, 10, ""); err == nil {
		t.Errorf("followed a link: %+v", c)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.Snapshot(ctx, st.wave, time.Now(), Window{}); !errors.Is(err, context.Canceled) {
		t.Errorf("went on after the end: %v", err)
	}
}

func TestScreens(t *testing.T) {
	now := time.Now()
	old := Snapshot{Wave: "w1", Live: true, Profiles: []string{"one"}, Total: 3, Counts: map[State]int{Queued: 2, "running": 1}, Rows: []Row{
		{Index: 0, Name: "a", State: Queued}, {Index: 1, Name: strings.Repeat("é", 40), State: "running", Active: true, Expires: now.Add(12*time.Minute + time.Second), Last: "hi"}, {Index: 2, State: Queued},
	}}
	frame := string(Frame(old, now))
	if strings.Contains(frame, "\n") || strings.Count(frame, "\x1b[2K") != 6 || !strings.Contains(frame, "3 jobs: 2 queued, 1 running. Stop it: burst cancel --wave w1\x1b[J") {
		t.Errorf("%q", frame)
	}
	if a, b := strings.Index(frame, "éé"), strings.Index(frame, "queued"); a < 0 || a > b || !strings.Contains(frame, "12m") || !strings.Contains(frame, strings.Repeat("é", 23)+"…") {
		t.Errorf("the running job isn't first: %q", frame)
	}
	if got := Changes(Snapshot{}, old); len(got) != 2 || !strings.HasPrefix(got[0], "wave w1 on one: 3 jobs") || !strings.HasSuffix(got[1], " running") {
		t.Errorf("%q", got)
	}
	next := old
	next.Rows = slices.Clone(old.Rows)
	next.Rows[1].State, next.Rows[2].State = "collecting", "creating"
	if got := Changes(old, next); len(got) != 2 || !strings.HasSuffix(got[0], "running -> collecting") || got[1] != "job 3 queued -> creating" {
		t.Errorf("%q", got)
	}
	if got := Changes(next, next); len(got) != 0 {
		t.Errorf("%q", got)
	}
	next.Rows = slices.Repeat(next.Rows, 200)
	if got := Table(next, now); strings.Contains(got, "\x1b") || !strings.Contains(got, "400 more jobs") || strings.Count(got, "\n") != maxTable+4 {
		t.Errorf("%s", got)
	}
	if got := len(Frame(next, now)); got > maxFrame*200 {
		t.Errorf("a frame of %d bytes", got)
	}
	for d, want := range map[time.Duration]string{-1: "over", 59 * time.Second: "59s", 90 * time.Minute: "90m", 3 * time.Hour: "3h"} {
		if got := countdown(d); got != want {
			t.Errorf("%s: %q", d, got)
		}
	}
}

func TestLinesOfAnythingEnds(t *testing.T) {
	for _, text := range []string{"", "\n", "a", "a\n", "\n\n", "ab\ncd"} {
		for start := range int64(len(text) + 1) {
			for _, ended := range []bool{false, true} {
				got, begin, next, err := lines(t.Context(), bytes.NewReader([]byte(text)), start, int64(len(text)), 3, ended)
				if err != nil || begin < start || next < begin || next > int64(len(text)) {
					t.Errorf("%q from %d: %q %d %d %v", text, start, got, begin, next, err)
				}
			}
		}
	}
}

func TestARetryWinsOverTheClock(t *testing.T) {
	st := newStage(t, "a", "b", "c")
	back := func(d time.Duration, attempt int) func(*lease.Lease) {
		return func(l *lease.Lease) { l.Created, l.Attempt = l.Created.Add(-d), attempt }
	}
	failed := func(l *lease.Lease) { l.Outcome = lease.OutcomeInfraFailed }
	st.put(0, lease.Deleted, failed)
	second := st.put(0, lease.Running, back(time.Second, 2))
	st.put(1, lease.Deleted, failed)
	reserved := st.put(1, lease.Reserved, back(time.Second, 0))
	st.put(2, lease.Abandoned, back(time.Second, 0))
	newer := st.put(2, lease.Abandoned, back(0, 0))
	st.free()
	s := look(t, NewReader(st.store, scrub), st.wave, time.Now())
	if s.Rows[0].Lease != second.ID || s.Rows[1].Lease != reserved.ID || s.Rows[2].Lease != newer.ID || s.Settled() {
		t.Errorf("%+v, want %s, %s and %s", s.Rows, second.ID, reserved.ID, newer.ID)
	}
}

func TestAStrangeDamagedLeaseStopsNoWave(t *testing.T) {
	st := newStage(t, "a")
	l := st.put(0, lease.Deleted, nil)
	strange := st.put(-1, lease.Running, func(l *lease.Lease) { l.Wave = "other" })
	os.WriteFile(st.store.Path(strange.ID, "lease.json"), []byte("{"), 0o600)
	st.free()
	r := NewReader(st.store, scrub)
	if s := look(t, r, st.wave, time.Now()); !s.Settled() || s.Unreadable != 1 || s.Damaged != 0 || Summary(s) != "1 jobs: 1 ok, 1 unreadable leases of unknown waves" {
		t.Errorf("%+v", s)
	}
	os.WriteFile(st.store.Path(l.ID, "lease.json"), []byte("{"), 0o600)
	later := time.Now().Add(time.Hour)
	os.Chtimes(st.store.Path(l.ID), later, later)
	if s := look(t, r, st.wave, later); s.Settled() || s.Unreadable != 1 || s.Damaged != 1 {
		t.Errorf("a lease that was known to be of this wave: %+v", s)
	}
}

func TestOneLookReadsFewLeases(t *testing.T) {
	const many, budget = 300, 256
	st := newStage(t, make([]string, many)...)
	at := map[string]int{}
	var leases []lease.Lease
	for i := range many {
		l := st.put(i, lease.Running, nil)
		leases, at[l.ID] = append(leases, l), i
	}
	r := NewReader(st.store, scrub)
	get, last, reads, tick := r.get, map[int]int{}, 0, 0
	r.get = func(ctx context.Context, id string) (lease.Lease, error) {
		reads++
		last[at[id]] = tick
		return get(ctx, id)
	}
	next := func(shown Window) Snapshot {
		t.Helper()
		reads, tick = 0, tick+1
		s, err := r.Snapshot(t.Context(), st.wave, time.Now(), shown)
		if err != nil || reads > budget {
			t.Fatalf("look %d read %d leases: %v", tick, reads, err)
		}
		return s
	}
	if s := next(Window{}); s.Pending != many-budget || s.Counts["running"] != budget {
		t.Errorf("%d pending, %v", s.Pending, s.Counts)
	}
	if s := next(Window{}); s.Pending != 0 || s.Counts["running"] != many {
		t.Errorf("%d pending, %v", s.Pending, s.Counts)
	}
	for range 6 {
		next(Window{From: 200, Size: 100})
		for i := range many {
			if age := tick - last[i]; i >= 200 && age != 0 || age > 2 {
				t.Fatalf("look %d: job %d was read %d looks ago", tick, i, age)
			}
		}
	}
	for _, l := range leases {
		l.Phase, l.Cleanup, l.Evidence, l.Outcome = lease.Deleted, lease.CleanupConfirmed, lease.EvidenceProvider, lease.OutcomeOK
		st.write(l)
	}
	st.free()
	if s := next(Window{}); s.Settled() || s.Pending == 0 || s.Counts[Stalled]+s.Counts[Unplaced] != 0 {
		t.Errorf("before all are read: %d pending, %v", s.Pending, s.Counts)
	}
	if s := next(Window{}); !s.Settled() || s.Counts["ok"] != many {
		t.Errorf("%d pending, %v", s.Pending, s.Counts)
	}
}

func TestACanceledLookKeepsNothing(t *testing.T) {
	st := newStage(t, "a")
	l := st.put(0, lease.Deleted, func(l *lease.Lease) {
		l.PatchSHA, l.PatchBytes, l.Verdict = strings.Repeat("a", 64), 9, "warn"
	})
	verdict := st.store.Path(l.ID, "verdict.json")
	os.WriteFile(verdict, []byte(`{"version":1,"level":"warn","files":[{},{}],"findings":[{"rule":"ci"}]}`), 0o600)
	past := time.Now().Add(-time.Minute)
	os.Chtimes(st.store.Path(l.ID), past, past)
	r := NewReader(st.store, scrub)
	get := r.get
	ctx, cancel := context.WithCancel(t.Context())
	r.get = func(ctx context.Context, id string) (lease.Lease, error) {
		defer cancel()
		return get(ctx, id)
	}
	if _, err := r.Snapshot(ctx, st.wave, time.Now(), Window{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	r.get = get
	if got := look(t, r, st.wave, time.Now()).Rows[0]; got.Files != 2 || !slices.Equal(got.Rules, []string{"ci"}) {
		t.Errorf("a canceled look stays: %+v", got)
	}
	for text, want := range map[string]string{"{": "unreadable review", "": ""} {
		os.Remove(verdict)
		if text != "" {
			os.WriteFile(verdict, []byte(text), 0o600)
		}
		os.Chtimes(st.store.Path(l.ID), past, past)
		if got := look(t, NewReader(st.store, scrub), st.wave, time.Now()).Rows[0]; strings.Join(got.Rules, " ") != want || got.Files != 0 {
			t.Errorf("verdict %q: %+v", text, got)
		}
	}
}

func TestADamagedListIsReadOnce(t *testing.T) {
	st := newStage(t)
	path := filepath.Join(st.store.WaveDir(st.wave), "jobs.json")
	os.WriteFile(path, []byte("{"), 0o600)
	r := NewReader(st.store, scrub)
	reads, jobs := 0, r.jobs
	r.jobs = func(wave string) (lease.Roster, error) { reads++; return jobs(wave) }
	for range 5 {
		if s := look(t, r, st.wave, time.Now()); !s.Partial || !strings.Contains(s.Problem, "damaged") || !strings.Contains(title(s), s.Problem) {
			t.Fatalf("%+v", s)
		}
	}
	if reads != 1 {
		t.Errorf("read it %d times", reads)
	}
	os.Remove(path)
	os.Symlink("lock", path)
	if s := look(t, r, st.wave, time.Now()); s.Problem != "open jobs.json: it is a symlink" {
		t.Errorf("%q", s.Problem)
	}
	os.Remove(path)
	if s := look(t, r, st.wave, time.Now()); s.Problem != "" || !s.Partial {
		t.Errorf("%+v", s)
	}
	if err := st.store.PostJobs(lease.Roster{Wave: st.wave, Jobs: []lease.Job{{Name: "a"}}}); err != nil {
		t.Fatal(err)
	}
	if s := look(t, r, st.wave, time.Now()); s.Partial || s.Problem != "" || states(s) != "queued" {
		t.Errorf("%+v", s)
	}
}

func TestAReplacedLogStartsAgain(t *testing.T) {
	st := newStage(t, "a")
	l := st.put(0, lease.Running, nil)
	r := NewReader(st.store, scrub)
	path := st.store.Path(l.ID, "out.log")
	ask := func(from int64, gen string) Chunk {
		t.Helper()
		c, err := r.Log(t.Context(), st.wave, l.ID, from, 100, gen)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	long := strings.Repeat("a line\n", 2000)
	for name, replace := range map[string]func(string){
		"another file": func(text string) {
			if err := errors.Join(os.WriteFile(path+".new", []byte(text), 0o600), os.Rename(path+".new", path)); err != nil {
				t.Fatal(err)
			}
		},
		"the same file": func(text string) { st.log(l.ID, text) },
	} {
		for _, texts := range [][2]string{{"old\n", "new\nmore\n"}, {"old\n", "new\n"}, {"old\nmore\n", "new\n"}, {long, long[:len(long)-2] + "X\nmore\n"}} {
			replace(texts[0])
			first := ask(0, "")
			if first.Reset || first.Text != texts[0] || first.Gen == "" {
				t.Fatalf("%+v", first)
			}
			if c := ask(first.Next, first.Gen); c.Reset || c.Text != "" {
				t.Errorf("without a change: %+v", c)
			}
			st.log(l.ID, texts[0]+"next\n")
			grown := ask(first.Next, first.Gen)
			if grown.Reset || grown.Text != "next\n" {
				t.Errorf("a log that grew: %+v", grown)
			}
			replace(texts[1])
			c := ask(first.Next, first.Gen)
			if !c.Reset || c.From != 0 || c.Text != texts[1] || c.Gen == first.Gen {
				t.Errorf("%s: %d bytes from %d, reset %v", name, len(c.Text), c.From, c.Reset)
			}
			if again := ask(c.Next, c.Gen); again.Reset || again.Text != "" {
				t.Errorf("%s: it starts again for ever: %+v", name, again)
			}
		}
	}
}

// TestOpenSessionsStandNextToTheWave: they are no rows, and each look takes them as they are now.
func TestOpenSessionsStandNextToTheWave(t *testing.T) {
	st := newStage(t, "a")
	session := func(name string, change func(*lease.Lease)) lease.Lease {
		return st.put(-1, lease.Ready, func(l *lease.Lease) {
			l.Version, l.Kind, l.Wave, l.Name, l.WorkDir, l.OpenedAt = 2, lease.KindSession, "", name, "/w", l.Created
			if change != nil {
				change(l)
			}
		})
	}
	dev := session("dev", nil)
	session("new "+hidden, func(l *lease.Lease) { l.OpenedAt, l.Expires = time.Time{}, l.Expires.Add(time.Minute) })
	session("gone", func(l *lease.Lease) {
		l.Phase, l.Cleanup, l.Evidence = lease.Deleted, lease.CleanupConfirmed, lease.EvidenceProvider
	})
	long := session("long", func(l *lease.Lease) { l.Expires = l.Expires.Add(20 * time.Hour) })
	past := time.Now().Add(-3 * time.Hour) // it was there before the wave
	if err := os.Chtimes(st.store.Path(long.ID), past, past); err != nil {
		t.Fatal(err)
	}
	r := NewReader(st.store, scrub)
	shown := func(at time.Time) string {
		t.Helper()
		s := look(t, r, st.wave, at)
		if s.Total != 1 || s.Pending != 0 || s.Damaged+s.Unreadable != 0 {
			t.Errorf("a session is in the wave: %+v", s)
		}
		var out []string
		for _, x := range s.Sessions {
			out = append(out, x.Name+" "+x.State)
		}
		return strings.Join(out, ", ")
	}
	now := time.Now()
	if got := shown(now); got != "dev open, [redacted] preparing, long open" {
		t.Errorf("%s", got)
	}
	if got := shown(now.Add(40 * time.Minute)); got != "dev overdue, [redacted] overdue, long open" {
		t.Errorf("%s", got)
	}
	s := look(t, r, st.wave, now)
	for name, text := range map[string]string{"the table": Table(s, now), "the screen": string(Frame(s, now))} {
		if !strings.Contains(text, dev.ID) || !strings.Contains(text, "burst down LEASE") || !strings.Contains(text, "20h") {
			t.Errorf("%s: %q", name, text)
		}
	}
	dev.Phase, dev.Updated = lease.Deleting, dev.Updated.Add(time.Second)
	st.write(dev)
	if got := shown(now); !strings.HasPrefix(got, "dev deleting, ") {
		t.Errorf("%s", got)
	}
	if err := os.RemoveAll(st.store.Path(dev.ID)); err != nil {
		t.Fatal(err)
	}
	if got := shown(now); got != "[redacted] preparing, long open" {
		t.Errorf("%s", got)
	}
	if text := Table(Snapshot{}, now); strings.Contains(text, "session") {
		t.Errorf("without a session: %q", text)
	}
}

// TestAnOldSessionIsNeverLost: a look that ends early, or can't read a file for a moment, leaves the rest to
// the next one.
func TestAnOldSessionIsNeverLost(t *testing.T) {
	const many = maxLooks + 3
	st := newStage(t, "a")
	past := time.Now().Add(-3 * time.Hour)
	old := func(name string) string {
		l := st.put(-1, lease.Ready, func(l *lease.Lease) {
			l.Version, l.Kind, l.Wave, l.Name, l.WorkDir, l.OpenedAt = 2, lease.KindSession, "", name, "/w", l.Created
		})
		if err := os.Chtimes(st.store.Path(l.ID), past, past); err != nil {
			t.Fatal(err)
		}
		return l.ID
	}
	ids := map[string]bool{}
	for i := range many {
		ids[old(fmt.Sprintf("s%d", i))] = true
	}
	damaged := old("damaged")
	if err := os.WriteFile(st.store.Path(damaged, "lease.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	os.Chtimes(st.store.Path(damaged), past, past)
	r := NewReader(st.store, scrub)
	get := r.get
	ctx, cancel := context.WithCancel(t.Context())
	reads := 0
	r.get = func(ctx context.Context, id string) (lease.Lease, error) {
		if reads++; reads == 3 {
			cancel()
		}
		return get(ctx, id)
	}
	if _, err := r.Snapshot(ctx, st.wave, time.Now(), Window{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	failed := map[string]bool{}
	r.get = func(ctx context.Context, id string) (lease.Lease, error) {
		if ids[id] && len(failed) < 5 && !failed[id] {
			failed[id] = true
			return lease.Lease{}, fmt.Errorf("read lease: %w", syscall.EMFILE)
		}
		return get(ctx, id)
	}
	for range 3 {
		look(t, r, st.wave, time.Now())
	}
	if len(r.sessions) != many || r.older != nil {
		t.Errorf("%d of %d sessions, still to read %d", len(r.sessions), many, len(r.older))
	}
	reads = 0
	r.get = func(ctx context.Context, id string) (lease.Lease, error) { reads++; return get(ctx, id) }
	if s := look(t, r, st.wave, time.Now()); reads != 0 || len(s.Sessions) != maxSessions {
		t.Errorf("%d reads, %d sessions shown", reads, len(s.Sessions))
	}
}

func BenchmarkSnapshot(b *testing.B) {
	for _, old := range []int{0, 10_000} {
		b.Run(fmt.Sprintf("old=%d", old), func(b *testing.B) {
			names := make([]string, 50)
			st := newStage(b, names...)
			past := time.Now().Add(-2 * time.Hour)
			for range old {
				id := provider.NewLeaseID()
				if err := errors.Join(os.Mkdir(st.store.Path(id), 0o700), os.Chtimes(st.store.Path(id), past, past)); err != nil {
					b.Fatal(err)
				}
			}
			for i := range names {
				st.log(st.put(i, lease.Running, nil).ID, strings.Repeat("a line of a log\n", 1000))
			}
			os.Chtimes(filepath.Join(st.store.Dir(), "leases"), past, past)
			r := NewReader(st.store, scrub)
			if _, err := r.Snapshot(b.Context(), st.wave, time.Now(), Window{}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if s, err := r.Snapshot(b.Context(), st.wave, time.Now(), Window{}); err != nil || s.Total != 50 {
					b.Fatal(s.Total, err)
				}
			}
		})
	}
}
