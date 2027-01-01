package view

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"io/fs"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/serhii12/burst/internal/lease"
	"github.com/serhii12/burst/internal/patch"
	"github.com/serhii12/burst/internal/provider"
)

const (
	MaxChunk = 64 << 10

	lastWindow = 512
	leadWindow = 16 << 10
	markWindow = 4 << 10
	maxCell    = 96
	maxRules   = 5
	maxReads   = 256 // of leases, in one look
	// recheck is how often a finished lease is looked at again. Only collect and apply change one.
	recheck = 10 * time.Second
	// oldBy allows for a clock that was set back after the wave began.
	oldBy = time.Hour
	// No session lives longer than this, so an older lease isn't worth a read.
	sessionLife = 25 * time.Hour
	maxLooks    = 64 // at leases of that time, in one look
	maxSessions = 50
)

type State string

const (
	Queued   State = "queued"
	Unplaced State = "unplaced"
	Canceled State = "canceled"
	Stalled  State = "stalled"
)

type Snapshot struct {
	Wave    string    `json:"wave"`
	Born    time.Time `json:"born"`
	Live    bool      `json:"live"`
	Partial bool      `json:"partial"` // the list of jobs is missing, so queued ones are unknown
	Problem string    `json:"problem"` // why the list of jobs can't be read, if it is there
	Damaged int       `json:"damaged"`
	// Unreadable leases name no wave, so they prove nothing about this one.
	Unreadable int              `json:"unreadable"`
	Pending    int              `json:"pending"` // leases that a later look will read
	Parallel   int              `json:"parallel"`
	Profiles   []string         `json:"profiles"`
	Posture    provider.Posture `json:"posture"`
	Counts     map[State]int    `json:"counts"`
	Total      int              `json:"total"`
	Rows       []Row            `json:"rows"`
	Sessions   []Session        `json:"sessions"` // of this machine. They belong to no wave
}

type Session struct {
	Lease   string    `json:"lease"`
	Name    string    `json:"name"`
	Profile string    `json:"profile"`
	State   string    `json:"state"`
	Expires time.Time `json:"expires"`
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
	return !s.Live && s.Pending == 0 && len(s.Rows) > 0 && s.Damaged == 0 && s.Counts[Stalled] == 0 && s.Counts[Unplaced] == 0
}

// Window is the part of the rows that somebody looks at.
type Window struct{ From, Size int }

type Chunk struct {
	From  int64  `json:"from"`
	Next  int64  `json:"next"`
	Size  int64  `json:"size"`
	Reset bool   `json:"reset"` // it is another log now, so what was shown is void
	Gen   string `json:"gen"`   // names the log up to Next, for the next call
	Text  string `json:"text"`
}

// Reader only reads. Each text that it gives out went through scrub, which takes whole lines and keeps
// their number.
type Reader struct {
	store *lease.Store
	scrub func(string) string
	get   func(context.Context, string) (lease.Lease, error)
	jobs  func(string) (lease.Roster, error)
	seed  maphash.Seed

	mu      sync.Mutex
	wave    string
	live    bool
	epoch   int // moves when the wave begins or ends, and then each lease counts as unread
	tick    int
	list    rosterCache
	order   []string           // the leases of the rows, as they were shown last
	members map[string]*member // nil for a lease of another wave, which never joins this one

	sessions map[string]*member
	older    []string // leases from before the wave, among which a session may be
}

type rosterCache struct {
	roster  *lease.Roster
	stamp   lease.Stamp
	problem string
}

type member struct {
	l       lease.Lease // without an ID if it could never be read
	bad     bool
	tick    int
	epoch   int
	changed time.Time
	read    time.Time
	checked time.Time
	files   int
	rules   []string
	last    string
}

func (m *member) rests() bool {
	if m.bad {
		return m.l.ID == ""
	}
	return m.l.Phase.Terminal()
}

func NewReader(s *lease.Store, scrub func(string) string) *Reader {
	get := func(ctx context.Context, id string) (lease.Lease, error) {
		if err := ctx.Err(); err != nil {
			return lease.Lease{}, err
		}
		return s.Get(id)
	}
	return &Reader{store: s, scrub: scrub, get: get, jobs: s.Jobs, seed: maphash.MakeSeed(), members: map[string]*member{}, sessions: map[string]*member{}}
}

func (r *Reader) Snapshot(ctx context.Context, wave string, now time.Time, shown Window) (Snapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.wave != wave {
		r.wave, r.live, r.epoch, r.order, r.list = wave, false, 0, nil, rosterCache{}
		clear(r.members)
		clear(r.sessions)
		r.older = nil
	}
	// The lock comes first: once it is free, no lease changes any more without somebody asking.
	w, err := r.store.Wave(ctx, wave)
	if err != nil {
		return Snapshot{}, err
	}
	if r.live != w.Live {
		r.live = w.Live
		r.epoch++
	}
	if err := r.loadJobs(ctx); err != nil {
		return Snapshot{}, err
	}
	pending, err := r.refresh(ctx, w, now, shown)
	if err != nil {
		return Snapshot{}, err
	}
	s := Snapshot{
		Wave: wave, Born: w.Born, Live: w.Live, Pending: pending, Partial: r.list.roster == nil, Problem: r.list.problem,
		Profiles: []string{}, Counts: map[State]int{}, Rows: []Row{},
	}
	if s.Sessions, err = r.open(ctx, now); err != nil {
		return Snapshot{}, err
	}
	r.fill(&s, r.store.WaveCanceled(wave))
	r.order = r.order[:0]
	for _, row := range s.Rows {
		r.order = append(r.order, row.Lease)
	}
	return s, ctx.Err()
}

func (r *Reader) loadJobs(ctx context.Context) error {
	if r.list.roster != nil {
		return nil // it is written once
	}
	stamp, err := r.store.JobsStamp(ctx, r.wave)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, fs.ErrNotExist) {
		r.list = rosterCache{}
		return nil
	}
	if err == nil && r.list.problem != "" && r.list.stamp == stamp {
		return nil
	}
	var jobs lease.Roster
	if err == nil {
		jobs, err = r.jobs(r.wave)
	}
	if err == nil {
		r.list = rosterCache{roster: &jobs}
		return nil
	}
	if _, system := errors.AsType[syscall.Errno](err); system {
		stamp = lease.Stamp{} // such as too many open files, which can pass
	}
	hide := strings.NewReplacer(r.store.WaveDir(r.wave)+"/", "", r.store.Dir(), "state")
	r.list = rosterCache{stamp: stamp, problem: r.cell(hide.Replace(err.Error()))}
	return nil
}

type want struct {
	id      string
	changed time.Time
	m       *member // nil if nobody has read it yet
	shown   bool
}

func (w want) tick() int {
	if w.m == nil {
		return 0
	}
	return w.m.tick
}

// refresh reads the shown leases first, and of the others those that wait longest. It returns how many
// leases can still change the picture of this wave.
func (r *Reader) refresh(ctx context.Context, w lease.Wave, now time.Time, shown Window) (pending int, err error) {
	ids, err := r.store.Index(ctx)
	if err != nil {
		return 0, err
	}
	r.tick++
	inView := map[string]bool{}
	from := min(max(shown.From, 0), len(r.order))
	for _, id := range r.order[from:min(from+max(shown.Size, 0), len(r.order))] {
		inView[id] = true
	}
	var wants []want
	stays := 0
	for _, id := range ids {
		m, known := r.members[id]
		if known {
			stays++
		}
		if known && (m == nil || m.rests() && m.epoch == r.epoch && now.Sub(m.checked) < recheck) {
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
			if now.Sub(changed) < sessionLife {
				r.older = append(r.older, id)
			}
			continue
		case known && !m.bad && m.l.Phase.Terminal() && changed.Equal(m.changed) && m.read.Sub(changed) > lease.Settled:
			m.checked, m.epoch = now, r.epoch
			continue
		}
		wants = append(wants, want{id, changed, m, inView[id]})
	}
	if len(r.members) > stays {
		r.forget(ids)
	}
	slices.SortFunc(wants, func(a, b want) int {
		if a.shown != b.shown {
			if a.shown {
				return -1
			}
			return 1
		}
		return cmp.Or(a.tick()-b.tick(), strings.Compare(a.id, b.id))
	})
	reads := min(len(wants), maxReads)
	for _, next := range wants[:reads] {
		if err := r.read(ctx, next, w, now); err != nil {
			return 0, err
		}
	}
	for _, left := range wants[reads:] {
		if left.m == nil || !w.Live && left.m.epoch != r.epoch {
			pending++
		}
	}
	return pending, nil
}

// read keeps nothing once ctx is over, because a finished lease is hardly ever read again.
func (r *Reader) read(ctx context.Context, from want, w lease.Wave, now time.Time) error {
	l, err := r.get(ctx, from.id)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		next := member{changed: from.changed}
		if from.m != nil {
			next = *from.m
		}
		next.bad = !errors.Is(err, lease.ErrNotFound) // without a file it is being made, or pruned
		next.checked, next.tick, next.epoch = now, r.tick, r.epoch
		r.members[from.id] = &next
		return nil
	}
	if l.Wave != w.ID {
		r.members[from.id] = nil
		r.note(l, from.changed)
		return nil
	}
	next := &member{l: l, changed: from.changed, read: now, tick: r.tick, epoch: r.epoch}
	if next.read.Sub(from.changed) > lease.Settled {
		next.checked = now
	}
	if l.Verdict != "" {
		if err := r.verdict(ctx, next); err != nil {
			next.changed, next.rules = time.Time{}, []string{"unreadable review"} // look again
		}
	}
	if w.Live && (l.Phase == lease.Running || l.Phase == lease.Collecting) {
		next.last = r.last(ctx, l.ID)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.members[from.id] = next
	return nil
}

func (r *Reader) note(l lease.Lease, changed time.Time) {
	if l.Kind == lease.KindSession && !l.Phase.Terminal() {
		r.sessions[l.ID] = &member{l: l, changed: changed}
	} else {
		delete(r.sessions, l.ID)
	}
}

// open reads a session again only after a write to it, so an idle one costs one stat.
func (r *Reader) open(ctx context.Context, now time.Time) ([]Session, error) {
	looks := min(len(r.older), maxLooks)
	var again []string
	for i, id := range slices.Concat(r.older[:looks], slices.Collect(maps.Keys(r.sessions))) {
		changed, err := r.store.Changed(ctx, id)
		if known := r.sessions[id]; err == nil && known != nil && changed.Equal(known.changed) && now.Sub(changed) > lease.Settled {
			continue
		}
		l, err := r.get(ctx, id)
		if ctx.Err() != nil {
			r.older = slices.Concat(r.older[min(i, looks):], again)
			return nil, ctx.Err()
		}
		_, damaged := errors.AsType[*lease.Damaged](err)
		switch {
		case err == nil:
			r.note(l, changed)
		case errors.Is(err, lease.ErrNotFound):
			delete(r.sessions, id)
		case i < looks && !damaged: // such as too many open files, which can pass
			again = append(again, id)
		}
	}
	r.older = slices.Concat(r.older[looks:], again) // nil at the end, and never a part of the old array
	out := []Session{}
	for _, m := range r.sessions {
		out = append(out, Session{Lease: m.l.ID, Name: r.cell(m.l.Name), Profile: r.cell(m.l.Profile), State: sessionState(m.l, now), Expires: m.l.Expires})
	}
	slices.SortFunc(out, func(a, b Session) int { return cmp.Or(a.Expires.Compare(b.Expires), strings.Compare(a.Lease, b.Lease)) })
	return out[:min(len(out), maxSessions)], nil
}

func sessionState(l lease.Lease, now time.Time) string {
	switch {
	case l.Managed(now):
		return "open"
	case !now.Before(l.Expires):
		return "overdue"
	case l.Phase == lease.Ready:
		return "preparing"
	}
	return string(l.Phase)
}

// forget needs the sorted IDs of all leases.
func (r *Reader) forget(ids []string) {
	for id := range r.members {
		if _, there := slices.BinarySearch(ids, id); !there {
			delete(r.members, id)
		}
	}
}

func (r *Reader) verdict(ctx context.Context, m *member) error {
	v, err := patch.LoadVerdict(ctx, r.store.Path(m.l.ID, "verdict.json"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, f := range v.Findings {
		if rule := r.cell(f.Rule); len(m.rules) < maxRules && !slices.Contains(m.rules, rule) {
			m.rules = append(m.rules, rule)
		}
	}
	m.files = len(v.Files)
	return nil
}

func (r *Reader) fill(s *Snapshot, canceled bool) {
	roster := r.list.roster
	newest, loose := map[int]*member{}, []*member{}
	for _, m := range r.members {
		if m != nil && m.bad && m.l.ID == "" {
			s.Unreadable++
		} else if m != nil && m.bad {
			s.Damaged++
		}
		switch {
		case m == nil || m.l.ID == "":
		case m.l.Index == nil || *m.l.Index < 0 || roster != nil && *m.l.Index >= len(roster.Jobs):
			loose = append(loose, m)
		case newest[*m.l.Index] == nil || retries(newest[*m.l.Index], m) < 0:
			newest[*m.l.Index] = m
		}
	}
	add := func(row Row) {
		s.Rows = append(s.Rows, row)
		s.Counts[row.State]++
	}
	if roster != nil {
		s.Parallel, s.Posture = roster.Parallel, roster.Posture
		for _, p := range roster.Profiles {
			s.Profiles = append(s.Profiles, r.cell(p))
		}
		for _, j := range roster.Jobs {
			row := Row{Index: j.Index, Name: r.cell(j.Name), State: waiting(s.Live || s.Pending > 0, canceled), Timeout: time.Duration(j.TimeoutNS), Rules: []string{}}
			if m := newest[j.Index]; m != nil {
				row = r.row(m, j.Index, s.Live)
			}
			add(row)
		}
	} else {
		for i, m := range newest {
			add(r.row(m, i, s.Live))
		}
		slices.SortFunc(s.Rows, func(a, b Row) int { return a.Index - b.Index })
	}
	slices.SortFunc(loose, older)
	for _, m := range loose {
		add(r.row(m, -1, s.Live))
	}
	s.Total = len(s.Rows)
}

// retries orders the leases of one job. A clock can go back, so the time only decides between equals.
func retries(a, b *member) int {
	return cmp.Or(cmp.Compare(ordinal(a.l), ordinal(b.l)), older(a, b))
}

// A reserved lease has no number yet. It is the last one, because a retry waits for the end of the others.
func ordinal(l lease.Lease) int {
	if l.Phase == lease.Reserved {
		return math.MaxInt
	}
	return l.Attempt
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

func (r *Reader) row(m *member, index int, live bool) Row {
	l := m.l
	live = live || m.epoch != r.epoch // whether it got stuck is not known before the next read
	row := Row{
		Index: index, Name: r.cell(l.Name), Profile: r.cell(l.Profile), State: State(r.cell(string(stateOf(l, live)))), Lease: l.ID, Attempt: l.Attempt,
		Active: live && !l.Phase.Terminal(), Timeout: time.Duration(l.TimeoutNS), Expires: l.Expires, Exit: l.Exit,
		Verdict: r.cell(l.Verdict), Files: m.files, Rules: append([]string{}, m.rules...), Cleanup: r.cell(string(l.Cleanup)), Patch: l.PatchBytes > 0,
	}
	if row.Active {
		row.Last = m.last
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
// negative. With the Gen of the chunk that ended at from, it notices that the log was replaced.
func (r *Reader) Log(ctx context.Context, wave, id string, from, tail int64, gen string) (Chunk, error) {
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
	if gen != "" && from >= 0 && !c.Reset {
		now, err := r.mark(ctx, f, from)
		if err != nil {
			return Chunk{}, err
		}
		c.Reset = now != gen
	}
	start := from
	switch {
	case c.Reset:
		start = 0
	case from < 0:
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
	if c.Text, err = r.clean(ctx, f, begin, text); err != nil {
		return Chunk{}, err
	}
	c.Gen, err = r.mark(ctx, f, next)
	return c, err
}

// mark covers the file and both ends of what lies before end, because a log can also be written anew
// in place. Nobody without the seed can guess a secret line from it.
func (r *Reader) mark(ctx context.Context, f *os.File, end int64) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("read log: %w", err)
	}
	var h maphash.Hash
	h.SetSeed(r.seed)
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		fmt.Fprintf(&h, "%d %d %d\n", st.Dev, st.Ino, end)
	}
	for _, at := range []int64{0, max(0, end-markWindow)} {
		buf := make([]byte, min(markWindow, end))
		n, err := f.ReadAt(buf, at)
		if err != nil && !errors.Is(err, io.EOF) {
			return "", fmt.Errorf("read log: %w", err)
		}
		h.Write(buf[:n])
	}
	return fmt.Sprintf("%016x", h.Sum64()), nil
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
