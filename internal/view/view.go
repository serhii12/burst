package view

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
)

const (
	MaxChunk = 64 << 10

	lastWindow = 512
	leadWindow = 16 << 10
	maxCell    = 96
	maxRules   = 5
	// recheck is how often a finished lease is looked at again. Only collect and apply change one.
	recheck = 10 * time.Second
	// oldBy allows for a clock that was set back after the wave began.
	oldBy = time.Hour
)

type State string

const (
	Queued   State = "queued"
	Unplaced State = "unplaced"
	Canceled State = "canceled"
	Stalled  State = "stalled"
)

type Snapshot struct {
	Wave     string           `json:"wave"`
	Born     time.Time        `json:"born"`
	Live     bool             `json:"live"`
	Partial  bool             `json:"partial"` // the list of jobs is missing, so queued ones are unknown
	Damaged  int              `json:"damaged"`
	Parallel int              `json:"parallel"`
	Profiles []string         `json:"profiles"`
	Posture  provider.Posture `json:"posture"`
	Counts   map[State]int    `json:"counts"`
	Total    int              `json:"total"`
	Rows     []Row            `json:"rows"`
}

type Row struct {
	Index   int           `json:"index"` // -1 if unknown
	Name    string        `json:"name"`
	Profile string        `json:"profile"`
	State   State         `json:"state"`
	Active  bool          `json:"active"`
	Lease   string        `json:"lease"`
	Attempt int           `json:"attempt"`
	Timeout time.Duration `json:"timeout_ns"`
	Expires time.Time     `json:"expires,omitzero"`
	Exit    *int          `json:"exit,omitempty"`
	Verdict string        `json:"verdict"`
	Files   int           `json:"files"`
	Rules   []string      `json:"rules"`
	Cleanup string        `json:"cleanup"`
	Patch   bool          `json:"patch"`
	Last    string        `json:"last"`
}

// Settled reports whether each job has an end, so that nobody has to clean up after the wave.
func (s Snapshot) Settled() bool {
	return !s.Live && len(s.Rows) > 0 && s.Damaged == 0 && s.Counts[Stalled] == 0 && s.Counts[Unplaced] == 0
}

type Chunk struct {
	From  int64  `json:"from"`
	Next  int64  `json:"next"`
	Size  int64  `json:"size"`
	Reset bool   `json:"reset"` // the log got shorter, so what was shown is void
	Text  string `json:"text"`
}

// Reader only reads. Each text that it gives out went through scrub, which takes whole lines and keeps
// their number.
type Reader struct {
	store *lease.Store
	scrub func(string) string

	mu      sync.Mutex
	wave    string
	live    bool
	roster  *lease.Roster
	members map[string]*member // nil for a lease of another wave, which never joins this one
}

type member struct {
	l       lease.Lease
	changed time.Time
	read    time.Time
	checked time.Time
	files   int
	rules   []string
}

func NewReader(s *lease.Store, scrub func(string) string) *Reader {
	return &Reader{store: s, scrub: scrub, members: map[string]*member{}}
}

func (r *Reader) Snapshot(ctx context.Context, wave string, now time.Time) (Snapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.wave != wave {
		r.wave, r.live, r.roster = wave, false, nil
		clear(r.members)
	}
	// The lock comes first: once it is free, no lease changes any more without somebody asking.
	w, err := r.store.Wave(ctx, wave)
	if err != nil {
		return Snapshot{}, err
	}
	if r.roster == nil {
		if jobs, err := r.store.Jobs(wave); err == nil {
			r.roster = &jobs
		}
	}
	damaged, err := r.refresh(ctx, w, now)
	if err != nil {
		return Snapshot{}, err
	}
	r.live = w.Live
	s := Snapshot{Wave: wave, Born: w.Born, Live: w.Live, Damaged: damaged, Partial: r.roster == nil, Profiles: []string{}, Counts: map[State]int{}, Rows: []Row{}}
	r.fill(ctx, &s, r.store.WaveCanceled(wave))
	return s, ctx.Err()
}

func (r *Reader) refresh(ctx context.Context, w lease.Wave, now time.Time) (damaged int, err error) {
	ids, err := r.store.Index(ctx)
	if err != nil {
		return 0, err
	}
	stays := 0
	for _, id := range ids {
		m, known := r.members[id]
		if known {
			stays++
		}
		if known && (m == nil || m.l.Phase.Terminal() && now.Sub(m.checked) < recheck && r.live == w.Live) {
			continue
		}
		changed, err := r.store.Changed(ctx, id)
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		switch {
		case err != nil:
			continue // it was pruned a moment ago
		case !known && changed.Before(w.Born.Add(-oldBy)):
			r.members[id] = nil
			stays++
			continue
		case known && m.l.Phase.Terminal() && changed.Equal(m.changed) && m.read.Sub(changed) > lease.Settled:
			m.checked = now
			continue
		}
		l, err := r.store.Get(id)
		if errors.Is(err, lease.ErrNotFound) {
			continue // it is being made
		}
		if err != nil {
			damaged++
			continue
		}
		if !known {
			stays++
		}
		if l.Wave != w.ID {
			r.members[id] = nil
			continue
		}
		next := &member{l: l, changed: changed, read: now}
		if next.read.Sub(changed) > lease.Settled {
			next.checked = now
		}
		if l.Verdict != "" {
			next.files, next.rules = r.verdict(ctx, id)
		}
		r.members[id] = next
	}
	if len(r.members) > stays {
		r.forget(ids)
	}
	return damaged, nil
}

// forget needs the sorted IDs of all leases.
func (r *Reader) forget(ids []string) {
	for id := range r.members {
		if _, there := slices.BinarySearch(ids, id); !there {
			delete(r.members, id)
		}
	}
}

func (r *Reader) verdict(ctx context.Context, id string) (files int, rules []string) {
	v, err := patch.LoadVerdict(ctx, r.store.Path(id, "verdict.json"))
	if err != nil {
		return 0, nil
	}
	for _, f := range v.Findings {
		if rule := r.cell(f.Rule); len(rules) < maxRules && !slices.Contains(rules, rule) {
			rules = append(rules, rule)
		}
	}
	return len(v.Files), rules
}

func (r *Reader) fill(ctx context.Context, s *Snapshot, canceled bool) {
	newest, loose := map[int]*member{}, []*member{}
	for _, m := range r.members {
		switch {
		case m == nil:
		case m.l.Index == nil || *m.l.Index < 0 || r.roster != nil && *m.l.Index >= len(r.roster.Jobs):
			loose = append(loose, m)
		case newest[*m.l.Index] == nil || older(newest[*m.l.Index], m) < 0:
			newest[*m.l.Index] = m
		}
	}
	add := func(row Row) {
		s.Rows = append(s.Rows, row)
		s.Counts[row.State]++
	}
	if r.roster != nil {
		s.Parallel, s.Posture = r.roster.Parallel, r.roster.Posture
		for _, p := range r.roster.Profiles {
			s.Profiles = append(s.Profiles, r.cell(p))
		}
		for _, j := range r.roster.Jobs {
			row := Row{Index: j.Index, Name: r.cell(j.Name), State: waiting(s.Live, canceled), Timeout: time.Duration(j.TimeoutNS), Rules: []string{}}
			if m := newest[j.Index]; m != nil {
				row = r.row(ctx, m, j.Index, s.Live)
			}
			add(row)
		}
	} else {
		for i, m := range newest {
			add(r.row(ctx, m, i, s.Live))
		}
		slices.SortFunc(s.Rows, func(a, b Row) int { return a.Index - b.Index })
	}
	slices.SortFunc(loose, older)
	for _, m := range loose {
		add(r.row(ctx, m, -1, s.Live))
	}
	s.Total = len(s.Rows)
}

func older(a, b *member) int {
	return cmp.Or(a.l.Created.Compare(b.l.Created), strings.Compare(a.l.ID, b.l.ID))
}

func waiting(live, canceled bool) State {
	switch {
	case live:
		return Queued
	case canceled:
		return Canceled
	}
	return Unplaced
}

func stateOf(l lease.Lease, live bool) State {
	switch {
	case l.Phase.Terminal():
		return State(cmp.Or(string(l.Outcome), string(l.Phase)))
	case !live:
		return Stalled
	}
	return State(l.Phase)
}

func (r *Reader) row(ctx context.Context, m *member, index int, live bool) Row {
	l := m.l
	row := Row{
		Index: index, Name: r.cell(l.Name), Profile: r.cell(l.Profile), State: State(r.cell(string(stateOf(l, live)))), Lease: l.ID, Attempt: l.Attempt,
		Active: live && !l.Phase.Terminal(), Timeout: time.Duration(l.TimeoutNS), Expires: l.Expires, Exit: l.Exit,
		Verdict: r.cell(l.Verdict), Files: m.files, Rules: append([]string{}, m.rules...), Cleanup: r.cell(string(l.Cleanup)), Patch: l.PatchBytes > 0,
	}
	if row.Active && (l.Phase == lease.Running || l.Phase == lease.Collecting) {
		row.Last = r.last(ctx, l.ID)
	}
	return row
}

// cell makes one short line. It is cut last, so that no part of a key can get past scrub.
func (r *Reader) cell(text string) string {
	return lease.Clip(strings.Join(strings.Fields(r.scrub(text)), " "), maxCell)
}

func (r *Reader) last(ctx context.Context, id string) string {
	f, size, err := r.store.OpenLog(ctx, id)
	if err != nil {
		return ""
	}
	defer f.Close()
	text, begin, _, err := lines(ctx, f, max(0, size-lastWindow), size, lastWindow, false)
	if err != nil {
		return ""
	}
	if text, err = r.clean(ctx, f, begin, text); err != nil {
		return ""
	}
	text = strings.TrimSpace(text)
	return r.cell(text[strings.LastIndexByte(text, '\n')+1:])
}

// Log returns whole lines of a job of this wave: what follows from, or the end of the log if from is
// negative.
func (r *Reader) Log(ctx context.Context, wave, id string, from, tail int64) (Chunk, error) {
	l, err := r.store.Get(id)
	if err != nil {
		return Chunk{}, err
	}
	if l.Wave != wave {
		return Chunk{}, fmt.Errorf("%w: it belongs to another wave", lease.ErrNotFound)
	}
	f, size, err := r.store.OpenLog(ctx, id)
	if errors.Is(err, fs.ErrNotExist) {
		return Chunk{Reset: from > 0}, nil
	}
	if err != nil {
		return Chunk{}, err
	}
	defer f.Close()
	c := Chunk{Size: size, Reset: from > size}
	start := from
	if from < 0 || from > size {
		start = max(0, size-min(max(tail, 1), MaxChunk))
	}
	text, begin, next, err := lines(ctx, f, start, size, MaxChunk, l.Phase.Terminal())
	if err != nil {
		return Chunk{}, err
	}
	if text == "" && start > 0 && next == size && start != from {
		text = tooLong(size - start)
	}
	c.From, c.Next = begin, next
	c.Text, err = r.clean(ctx, f, begin, text)
	return c, err
}

// clean shows scrub the lines before text too, because a private key has many lines and only its
// first one tells what the others are.
func (r *Reader) clean(ctx context.Context, f io.ReaderAt, begin int64, text string) (string, error) {
	if text == "" {
		return "", nil
	}
	lead, _, _, err := lines(ctx, f, max(0, begin-leadWindow), begin, leadWindow, false)
	if err != nil {
		return "", err
	}
	shown := r.scrub(lead + text)
	for range strings.Count(lead, "\n") {
		_, rest, ok := strings.Cut(shown, "\n")
		if !ok {
			return "", errors.New("read log: a line got lost")
		}
		shown = rest
	}
	return shown, nil
}

func tooLong(size int64) string {
	return fmt.Sprintf("[a line of more than %d bytes is left out]\n", size)
}

// lines gives out no part of a line, because scrub would miss a key that is cut in two. So a start
// inside a line skips to the next one, and a line longer than the window leaves only a note.
func lines(ctx context.Context, f io.ReaderAt, start, size, window int64, ended bool) (text string, begin, next int64, err error) {
	if err := ctx.Err(); err != nil {
		return "", 0, 0, err
	}
	at := max(start-1, 0)
	buf := make([]byte, max(min(window+start-at, size-at), 0))
	n, err := f.ReadAt(buf, at)
	if err != nil && !errors.Is(err, io.EOF) {
		return "", 0, 0, fmt.Errorf("read log: %w", err)
	}
	buf = buf[:n]
	end := at + int64(n)
	begin = start
	if start > 0 {
		i := bytes.IndexByte(buf, '\n')
		if i < 0 {
			return "", max(end, start), max(end, start), nil
		}
		buf, begin = buf[i+1:], at+int64(i)+1
	}
	cut := bytes.LastIndexByte(buf, '\n') + 1
	switch {
	case ended && end >= size:
		cut = len(buf)
	case cut == 0 && end < size && begin == start:
		return tooLong(int64(len(buf))), begin, end, nil
	}
	return string(buf[:cut]), begin, begin + int64(cut), nil
}
