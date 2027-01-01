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
	s, err := r.Snapshot(t.Context(), wave, now)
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
	if _, err := r.Snapshot(t.Context(), st.wave, time.Now()); !errors.Is(err, lease.ErrNotFound) {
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
	if s := look(t, r, st.wave, time.Now()); s.Damaged != 1 || s.Total != 2 || !strings.Contains(Summary(s), "1 unreadable") {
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
	if s := look(t, r, st.wave, now); s.Damaged != 0 || states(s) != "ok queued" {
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
		c, err := r.Log(t.Context(), st.wave, l.ID, rng.Int64N(size+20), 0)
		if err != nil {
			t.Fatal(err)
		}
		check(c)
		if c, err = r.Log(t.Context(), st.wave, l.ID, -1, rng.Int64N(MaxChunk)+1); err != nil {
			t.Fatal(err)
		}
		check(c)
	}
	seen, at, rounds := 0, int64(0), 0
	for at < size {
		c, err := r.Log(t.Context(), st.wave, l.ID, at, 0)
		if err != nil || c.Next <= at || c.Reset {
			t.Fatalf("stuck at %d: %+v %v", at, c.Next, err)
		}
		check(c)
		at, rounds, seen = c.Next, rounds+1, seen+strings.Count(c.Text, "\n")
	}
	if at != size || rounds > 40 || seen != 400 {
		t.Errorf("%d lines in %d rounds, ended at %d of %d", seen, rounds, at, size)
	}
	if c, err := r.Log(t.Context(), st.wave, l.ID, -1, 4096); err != nil || c.Next != size || !strings.HasSuffix(c.Text, "\n") {
		t.Errorf("the tail: %+v %v", c, err)
	}
	l.Phase, l.Cleanup, l.Evidence = lease.Deleted, lease.CleanupConfirmed, lease.EvidenceProvider
	st.write(l)
	if c, err := r.Log(t.Context(), st.wave, l.ID, size, 0); err != nil || c.Text != "the end is still op" {
		t.Errorf("the last line without an end: %+v %v", c, err)
	}
	st.log(l.ID, "new\n")
	if c, err := r.Log(t.Context(), st.wave, l.ID, size, 100); err != nil || !c.Reset || c.Text != "new\n" || c.Next != 4 {
		t.Errorf("a log that got shorter: %+v %v", c, err)
	}
	st.log(l.ID, strings.Repeat("y", 200)+"\n")
	if c, err := r.Log(t.Context(), st.wave, l.ID, -1, 10); err != nil || !strings.HasPrefix(c.Text, "[a line of more than") || c.Next != 201 {
		t.Errorf("a tail inside of one line: %+v %v", c, err)
	}
}

func TestALogBelongsToItsWave(t *testing.T) {
	st := newStage(t, "a")
	other := st.put(0, lease.Running, func(l *lease.Lease) { l.Wave = "w" + provider.NewLeaseID()[1:] })
	st.log(other.ID, "x\n")
	mine := st.put(0, lease.Running, nil)
	r := NewReader(st.store, scrub)
	if _, err := r.Log(t.Context(), st.wave, other.ID, -1, 10); !errors.Is(err, lease.ErrNotFound) {
		t.Errorf("the log of another wave: %v", err)
	}
	if c, err := r.Log(t.Context(), st.wave, mine.ID, -1, 10); err != nil || c.Text != "" || c.Size != 0 {
		t.Errorf("before the first line: %+v %v", c, err)
	}
	os.Symlink(st.store.Path(other.ID, "out.log"), st.store.Path(mine.ID, "out.log"))
	if c, err := r.Log(t.Context(), st.wave, mine.ID, -1, 10); err == nil {
		t.Errorf("followed a link: %+v", c)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.Snapshot(ctx, st.wave, time.Now()); !errors.Is(err, context.Canceled) {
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
			if _, err := r.Snapshot(b.Context(), st.wave, time.Now()); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if s, err := r.Snapshot(b.Context(), st.wave, time.Now()); err != nil || s.Total != 50 {
					b.Fatal(s.Total, err)
				}
			}
		})
	}
}
