package lease

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"time"

	"github.com/serhii12/burst/internal/provider"
)

const day = 24 * time.Hour

type Limits struct {
	MaxLive        int
	ProfileMaxLive int
	PerMinute      int
	PerHour        int
	PerDay         int
	MemoryMiB      int64
}

type Account struct {
	Key    provider.AccountKey `json:"key"`
	Starts []Tally             `json:"starts"`
	Rooms  map[string]Room     `json:"rooms,omitempty"`
	// StartsObservedAt is when the cloud was asked for the answer behind Rooms. One
	// that was asked for earlier but comes later must not replace it.
	StartsObservedAt time.Time              `json:"starts_observed_at,omitzero"`
	Cooldowns        map[string]time.Time   `json:"cooldowns"`
	Live             map[string]Reservation `json:"live"`
}

type Tally struct {
	At    time.Time `json:"at"`
	N     int       `json:"n"`
	Void  int       `json:"void,omitempty"`
	Known time.Time `json:"known,omitzero"`
	// Lead is how many seconds before At the first one of them was admitted, at least one.
	// Zero comes from an older version, which didn't write it down, and nobody can tell now.
	Lead int64 `json:"lead,omitempty"`
}

func (t Tally) first() time.Time { return t.At.Add(-time.Duration(t.Lead) * time.Second) }

func (t Tally) after(from time.Time) bool { return t.Lead > 0 && t.first().After(from) }

func (t Tally) led(at time.Time) Tally {
	t.Lead = max(int64((t.At.Sub(at)+time.Second-1)/time.Second), 1)
	return t
}

// The later one gives the time from which both age. An unknown Lead stays unknown.
func (t Tally) with(o Tally) Tally {
	sum := Tally{At: later(t.At, o.At), N: t.N + o.N, Void: t.Void + o.Void, Known: later(t.Known, o.Known)}
	if t.Lead <= 0 || o.Lead <= 0 {
		return sum
	}
	first := t.first()
	if o.first().Before(first) {
		first = o.first()
	}
	return sum.led(first)
}

// Nobody knows when the starts of other hosts were, so this holds for a whole window.
type Room struct {
	Starts int       `json:"starts"`
	Seen   time.Time `json:"seen"`
}

type Reservation struct {
	Profile   string    `json:"profile"`
	AwakeMiB  int64     `json:"awake_mib,omitempty"`
	Since     time.Time `json:"since"`
	Started   bool      `json:"started,omitempty"`
	Forgotten bool      `json:"forgotten,omitempty"`
}

const AccountLane = "account"

func ProfileLane(name string) string { return "profile:" + name }

// The other reasons with a RetryAt name a full window of starts.
const ReasonCooldown = "cooldown"

type Denied struct {
	Reason  string
	RetryAt time.Time
	Stuck   bool
	// Occupied says that open sessions alone fill the limit, and only their user can end them.
	Occupied bool
	Ask      bool
}

type window struct {
	name        string
	span, again time.Duration
	limit, used int
}

func windows(l provider.StartLimits) []window {
	return []window{
		{"starts_per_min", time.Minute, time.Minute, l.PerMinute, l.UsedMinute},
		{"starts_per_hour", time.Hour, 5 * time.Minute, l.PerHour, l.UsedHour},
		{"starts_per_day", day, 15 * time.Minute, l.PerDay, l.UsedDay},
	}
}

func (a *Account) admit(l Lease, lim Limits, now time.Time) *Denied {
	a.compact(now)
	maps.DeleteFunc(a.Cooldowns, func(_ string, t time.Time) bool { return !t.After(now) })
	for _, lane := range []string{AccountLane, ProfileLane(l.Profile)} {
		if t, ok := a.Cooldowns[lane]; ok {
			return &Denied{Reason: ReasonCooldown, RetryAt: t}
		}
	}
	if reason := a.full(l, lim); reason != "" {
		return &Denied{Reason: reason}
	}
	for _, w := range windows(provider.StartLimits{PerMinute: lim.PerMinute, PerHour: lim.PerHour, PerDay: lim.PerDay}) {
		if d := a.closed(w, now); d != nil {
			return d
		}
	}
	at := now
	if n := len(a.Starts); n > 0 {
		at = later(now, a.Starts[n-1].At) // the clock may have gone back
	}
	a.count(at, now)
	a.Live[l.ID] = Reservation{Profile: l.Profile, AwakeMiB: l.AwakeMiB, Since: now}
	return nil
}

func (a *Account) full(l Lease, lim Limits) string {
	inProfile, awake := 0, int64(0)
	for _, r := range a.Live {
		if r.Profile == l.Profile {
			inProfile++
		}
		awake += r.AwakeMiB
	}
	switch {
	case lim.MaxLive > 0 && len(a.Live) >= lim.MaxLive:
		return "max_live"
	case lim.ProfileMaxLive > 0 && inProfile >= lim.ProfileMaxLive:
		return "profile_max_live"
	case lim.MemoryMiB > 0 && awake+l.AwakeMiB > lim.MemoryMiB:
		return "awake_ram"
	}
	return ""
}

func (a *Account) closed(w window, now time.Time) *Denied {
	if w.limit > 0 {
		if t := a.opens(w.span, w.limit, now); t.After(now) {
			return &Denied{Reason: w.name, RetryAt: t}
		}
	}
	room, told := a.Rooms[w.name]
	until := room.Seen.Add(w.span)
	if !told || !until.After(now) {
		return nil
	}
	t := a.opens(w.span, room.Starts, now)
	if !t.After(now) {
		return nil
	}
	for _, sooner := range []time.Time{until, room.Seen.Add(w.again)} {
		if sooner.Before(t) {
			t = sooner
		}
	}
	return &Denied{Reason: w.name, RetryAt: t, Ask: true}
}

func (a *Account) opens(span time.Duration, limit int, now time.Time) time.Time {
	if limit <= 0 {
		return now.Add(span)
	}
	waiting, n := a.waiting()
	if n >= limit {
		return now.Add(span)
	}
	for i, t := range slices.Backward(a.Starts) {
		end := t.At.Add(span)
		if !end.After(now) {
			break
		}
		if n += t.N - waiting[i]; n >= limit {
			return end
		}
	}
	return now
}

// Each of these starts may still reach the cloud right now, so none of them ages.
func (a *Account) waiting() (byTally map[int]int, total int) {
	byTally = map[int]int{}
	for _, r := range a.Live {
		if r.Started || r.Forgotten {
			continue
		}
		total++
		if i := a.tally(r.Since); i >= 0 {
			byTally[i]++
		}
	}
	return byTally, total
}

func tick(t time.Time) time.Time { return t.Add(time.Second - 1).Truncate(time.Second) }

func (a *Account) compact(now time.Time) {
	out := a.Starts[:0]
	for _, t := range a.Starts {
		t.N = max(t.N, 1)
		age, last := now.Sub(t.At), len(out)-1
		switch {
		case age >= day:
		case age >= time.Minute && last >= 0 && out[last].At.Truncate(time.Minute).Equal(t.At.Truncate(time.Minute)):
			out[last] = out[last].with(t)
		default:
			out = append(out, t)
		}
	}
	a.Starts = out
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// The cloud may have counted the start at any time since it was admitted.
func (a *Account) count(at, admitted time.Time) {
	one := Tally{At: tick(at), N: 1}.led(admitted)
	i, known := slices.BinarySearchFunc(a.Starts, one.At, func(t Tally, at time.Time) int { return t.At.Compare(at) })
	if known {
		a.Starts[i] = a.Starts[i].with(one)
		return
	}
	a.Starts = slices.Insert(a.Starts, i, one)
}

// This happens once, and never makes a start older than it was.
func (a *Account) begin(id string, at time.Time) {
	r, ok := a.Live[id]
	if !ok || r.Started || r.Forgotten {
		return
	}
	i := a.tally(r.Since)
	if i < 0 || tick(at).After(a.Starts[i].At) {
		a.drop(i)
		a.count(at, r.Since)
		r.Since = at
	}
	r.Started = true
	a.Live[id] = r
}

func (a *Account) drop(i int) {
	if i < 0 {
		return
	}
	if a.Starts[i].N--; a.Starts[i].N <= 0 {
		a.Starts = slices.Delete(a.Starts, i, i+1)
	}
}

func (a *Account) tally(since time.Time) int {
	if time.Since(since) >= day {
		return -1
	}
	return slices.IndexFunc(a.Starts, func(t Tally) bool { return !t.At.Before(tick(since)) })
}

func (a *Account) forget(id string) {
	r, ok := a.Live[id]
	if !ok || r.Forgotten {
		return
	}
	r.Forgotten = true
	a.Live[id] = r
	a.drop(a.tally(r.Since))
}

// The start of a lease that never got a sandbox stays, but the cloud didn't count it.
func (a *Account) free(l Lease) {
	if l.Named.IsZero() {
		a.begin(l.ID, l.Updated)
	} else {
		a.begin(l.ID, l.Named)
	}
	r, ok := a.Live[l.ID]
	if !ok {
		return
	}
	if i := a.tally(r.Since); i >= 0 && !r.Forgotten {
		t := &a.Starts[i]
		if l.Phase == Abandoned {
			t.Void = min(t.Void+1, t.N)
		}
		t.Known = later(t.Known, l.Named)
	}
	delete(a.Live, l.ID)
}

func (s *Store) SeeStarts(ctx context.Context, k provider.AccountKey, got provider.StartLimits, asked time.Time) error {
	asked, heard := asked.UTC().Round(0), time.Now().UTC().Round(0)
	return s.UpdateAccount(ctx, k, func(a *Account) error {
		// A stored time in the future only says that the clock went back.
		if asked.Before(a.StartsObservedAt) && !a.StartsObservedAt.After(time.Now()) {
			return nil
		}
		s.settle(a, heard)
		a.compact(asked)
		sure := s.counted(a, asked)
		rooms := map[string]Room{}
		for _, w := range windows(got) {
			if w.limit <= 0 {
				continue
			}
			// The cloud counted at some moment until the answer. A start that was over by then
			// is none of those it saw, and another host may have its place.
			own, from := 0, heard.Add(-w.span)
			for i, t := range a.Starts {
				if t.after(from) && !t.At.After(asked) {
					own += sure[i]
				}
			}
			rooms[w.name] = Room{Starts: max(w.limit-w.used+min(own, w.used), 0), Seen: heard}
		}
		if !asked.After(a.StartsObservedAt) { // two answers of one moment: the careful one wins
			for name, old := range a.Rooms {
				if room, ok := rooms[name]; !ok || old.Starts < room.Starts {
					rooms[name] = Room{Starts: old.Starts, Seen: heard}
				}
			}
		}
		a.Rooms, a.StartsObservedAt = rooms, asked
		return nil
	})
}

// A request that was still on its way at asked is none of them.
func (s *Store) counted(a *Account, asked time.Time) []int {
	sure, open := make([]int, len(a.Starts)), make([]int, len(a.Starts))
	for id, r := range a.Live {
		i := a.tally(r.Since)
		if i < 0 || r.Forgotten {
			continue
		}
		open[i]++
		if l, err := s.Get(id); err == nil && l.RemoteID != "" && l.Named.Before(asked) {
			sure[i]++
		}
	}
	for i, t := range a.Starts {
		if t.Known.Before(asked) {
			sure[i] += max(t.N-t.Void-open[i], 0)
		}
	}
	return sure
}

type Backlog struct {
	Debt     bool
	Blocked  bool
	Occupied bool // as in Denied
}

func (s *Store) Backlog(ctx context.Context, l Lease, lim Limits) (Backlog, error) {
	var b Backlog
	err := s.UpdateAccount(ctx, l.Account, func(a *Account) error {
		now := time.Now()
		s.settle(a, now)
		held, managed, stuck := s.slotHealth(a, now)
		full := a.full(l, lim) != ""
		b.Debt = stuck && !held
		b.Blocked = b.Debt && full
		b.Occupied = managed && !stuck && !held && full
		return nil
	})
	return b, err
}

func (s *Store) UpdateAccount(ctx context.Context, k provider.AccountKey, change func(*Account) error) error {
	sum := sha256.Sum256([]byte(k.Provider + "|" + k.AccountID))
	dir := filepath.Join(s.dir, "accounts", hex.EncodeToString(sum[:8]))
	if !s.disk.Exists(dir) {
		if err := s.disk.AddDir(dir); err != nil && !errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("account state: %w", err)
		}
	}
	lock, err := s.disk.Lock(ctx, filepath.Join(dir, "lock"))
	if err != nil {
		return err
	}
	defer lock.Unlock()
	path := filepath.Join(dir, "state.json")
	a := Account{Key: k}
	raw, err := s.disk.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return fmt.Errorf("account state: %w", err)
	default:
		if err := json.Unmarshal(raw, &a); err != nil {
			return fmt.Errorf("account state %s is damaged: %w", path, err)
		}
		if a.Key != k {
			return fmt.Errorf("account state %s is damaged: it belongs to another account", path)
		}
	}
	if a.Cooldowns == nil {
		a.Cooldowns = map[string]time.Time{}
	}
	if a.Live == nil {
		a.Live = map[string]Reservation{}
	}
	if err := change(&a); err != nil {
		return err
	}
	next, err := json.Marshal(a)
	if err != nil {
		return fmt.Errorf("account state: %w", err)
	}
	if string(next) == string(raw) {
		return nil
	}
	return s.disk.WriteAtomic(path, next, 0o600, true)
}

func (s *Store) ForgetStart(ctx context.Context, l Lease) error {
	return s.UpdateAccount(ctx, l.Account, func(a *Account) error {
		a.forget(l.ID)
		return nil
	})
}

func (s *Store) Cool(ctx context.Context, k provider.AccountKey, lane string, t time.Time) error {
	return s.UpdateAccount(ctx, k, func(a *Account) error {
		if t = t.UTC().Round(0); t.After(a.Cooldowns[lane]) {
			a.Cooldowns[lane] = t
		}
		return nil
	})
}
