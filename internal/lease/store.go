package lease

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/provider"
)

const undoLimit = 5 * time.Second

type Store struct {
	dir    string
	disk   fsx.Disk
	listed listing
}

func Open(dir string) (*Store, error) { return OpenOn(fsx.Disk{}, dir) }

func OpenOn(disk fsx.Disk, dir string) (*Store, error) {
	for _, d := range []string{dir, filepath.Join(dir, "accounts"), filepath.Join(dir, "waves"), filepath.Join(dir, "leases"), filepath.Join(dir, "deletions")} {
		if err := disk.MakePrivateDir(d); err != nil {
			return nil, err
		}
	}
	return &Store{dir: dir, disk: disk}, nil
}

func (s *Store) Disk() fsx.Disk { return s.disk }

func (s *Store) Dir() string { return s.dir }

func (s *Store) Path(id string, elem ...string) string {
	return filepath.Join(append([]string{s.dir, "leases", id}, elem...)...)
}

func (s *Store) WaveDir(wave string) string { return filepath.Join(s.dir, "waves", wave) }

// The lock keeps Prune away until no more leases will join. Until it is taken, the lock of the store
// does that.
func (s *Store) NewWave(ctx context.Context, wave string) (*fsx.FileLock, error) {
	guard, err := s.disk.Lock(ctx, filepath.Join(s.dir, "store.lock"))
	if err != nil {
		return nil, fmt.Errorf("new wave: %w", err)
	}
	defer guard.Unlock()
	if err := s.disk.AddDir(s.WaveDir(wave)); err != nil {
		return nil, fmt.Errorf("new wave: %w", err)
	}
	return s.disk.Lock(ctx, filepath.Join(s.WaveDir(wave), "lock"))
}

func (s *Store) waveMark(wave string) string { return filepath.Join(s.WaveDir(wave), "cancel") }

func validWave(wave string) bool {
	return wave != "" && filepath.Base(wave) == wave && !strings.HasPrefix(wave, ".") && wave != "/"
}

func (s *Store) CancelWave(wave string) error {
	if !validWave(wave) || isScratch(wave) || !s.disk.Exists(s.WaveDir(wave)) {
		return fmt.Errorf("%w: there is no such wave", ErrNotFound) // it may be a key in the wrong place
	}
	return s.mark(s.waveMark(wave))
}

func (s *Store) WaveCanceled(wave string) bool {
	return validWave(wave) && s.disk.Exists(s.waveMark(wave))
}

// ScratchID names a directory for the source of one session. No viewer and no cancel knows it as a wave.
func ScratchID() string { return "u" + provider.NewLeaseID()[1:] }

func isScratch(id string) bool {
	rest, ok := strings.CutPrefix(id, "u")
	return ok && provider.ValidLease("l"+rest)
}

func (s *Store) LiveWaves() ([]string, error) {
	entries, err := s.disk.Entries(filepath.Join(s.dir, "waves"))
	var out []string
	for _, e := range entries {
		if !e.Dir || !validWave(e.Name) || isScratch(e.Name) {
			continue
		}
		lock, free, tryErr := s.disk.TryLock(filepath.Join(s.WaveDir(e.Name), "lock"))
		if tryErr != nil || !free {
			out = append(out, e.Name) // in doubt it lives
		}
		err = errors.Join(err, lock.Unlock())
	}
	return out, err
}

func (s *Store) mark(path string) error {
	stamp := time.Now().UTC().Format(time.RFC3339)
	return s.disk.WriteAtomic(path, []byte(stamp+"\n"), 0o600, true)
}

type Held struct {
	s     *Store
	l     Lease
	lock  *fsx.FileLock
	freed bool
}

// One lock covers the check and the write, so parallel processes can't pass a limit.
func (s *Store) Reserve(ctx context.Context, l Lease, lim Limits) (*Held, *Denied, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if !provider.ValidLease(l.ID) {
		return nil, nil, fmt.Errorf("lease ID %q is not valid", l.ID)
	}
	guard, err := s.disk.Lock(ctx, filepath.Join(s.dir, "store.lock"))
	if err != nil {
		return nil, nil, err
	}
	defer guard.Unlock()
	if l.Kind == KindSession {
		if err := s.NameFree(l.Pool, l.Name); err != nil {
			return nil, nil, err
		}
	}
	now := time.Now().UTC().Round(0)
	l.Version, l.Phase, l.Cleanup, l.Created = 1, Reserved, CleanupNone, now
	if l.Kind == KindSession {
		l.Version = 2
	}
	if err := l.Validate(); err != nil {
		return nil, nil, err
	}
	var denied *Denied
	made := false
	err = s.UpdateAccount(ctx, l.Account, func(a *Account) error {
		s.settle(a, now)
		if denied = a.admit(l, lim, now); denied != nil {
			if a.full(l, lim) != "" {
				held, managed, stuck := s.slotHealth(a, now)
				denied.Stuck, denied.Occupied = stuck && !held, managed && !stuck && !held
			}
			return nil
		}
		err := s.disk.AddDir(s.Path(l.ID))
		made = err == nil
		return err
	})
	if denied != nil {
		return nil, denied, err
	}
	h := &Held{s: s, l: l}
	if err == nil {
		h.lock, err = s.disk.Lock(ctx, s.Path(l.ID, "lock"))
	}
	if err == nil {
		err = h.write(true)
	}
	if err != nil {
		return nil, nil, errors.Join(err, s.undo(ctx, h, made))
	}
	return h, nil, nil
}

func (s *Store) undo(ctx context.Context, h *Held, made bool) error {
	err := h.lock.Unlock()
	if !made {
		return err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoLimit)
	defer cancel()
	return errors.Join(err, s.disk.RemoveAll(s.Path(h.l.ID)), s.UpdateAccount(ctx, h.l.Account, func(a *Account) error {
		a.forget(h.l.ID)
		delete(a.Live, h.l.ID)
		return nil
	}))
}

// NameFree holds only as long as store.lock. A lease that nobody can read may have the name, so it refuses too.
func (s *Store) NameFree(pool, name string) error {
	if name == "" {
		return nil
	}
	leases, err := s.List()
	if err != nil {
		return fmt.Errorf("is the name free: %w", err)
	}
	for _, other := range leases {
		if other.Kind == KindSession && other.Pool == pool && other.Name == name && !other.Phase.Terminal() {
			return fmt.Errorf("%w: lease %s", ErrNameTaken, other.ID)
		}
	}
	return nil
}

func (s *Store) slotHealth(a *Account, now time.Time) (held, managed, stuck bool) {
	for id := range a.Live {
		l, err := s.Get(id)
		switch {
		case errors.Is(err, ErrNotFound) || s.running(id):
			held = true
		case err == nil && l.Managed(now):
			managed = true
		default:
			stuck = true
		}
	}
	return held, managed, stuck
}

func (s *Store) running(id string) bool {
	lock, free, err := s.disk.TryLock(s.Path(id, "lock"))
	_ = lock.Unlock()
	return err == nil && !free
}

func (s *Store) settle(a *Account, now time.Time) {
	for id, r := range a.Live {
		l, err := s.Get(id)
		switch {
		case errors.Is(err, ErrNotFound) && now.Sub(r.Since) > time.Minute:
			a.free(Lease{ID: id, Phase: Abandoned})
		case err == nil && l.Phase.Terminal():
			a.free(l)
		case err == nil && !l.Named.IsZero():
			a.begin(id, l.Named)
		case !r.Started && now.Sub(r.Since) >= time.Minute && !s.running(id):
			a.begin(id, now) // nobody is left who could still send the request
		}
	}
}

func (s *Store) TryAcquire(id string) (*Held, bool, error) {
	if _, err := s.Get(id); err != nil {
		return nil, false, err
	}
	lock, ok, err := s.disk.TryLock(s.Path(id, "lock"))
	if err != nil || !ok {
		return nil, false, err
	}
	l, err := s.Get(id) // read again under the lock
	if err != nil {
		lock.Unlock()
		return nil, false, err
	}
	return &Held{s: s, l: l, lock: lock}, true, nil
}

func (s *Store) Get(id string) (Lease, error) {
	var l Lease
	if !provider.ValidLease(id) {
		return l, fmt.Errorf("%w: that is no lease ID", ErrNotFound) // it may be a key in the wrong place
	}
	raw, err := s.disk.ReadFile(s.Path(id, "lease.json"))
	if errors.Is(err, fs.ErrNotExist) {
		return l, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	if err != nil {
		return l, fmt.Errorf("read lease: %w", err)
	}
	if l, err = decode(raw); err != nil {
		return Lease{}, &Damaged{id, err}
	}
	if l.ID != id {
		return Lease{}, &Damaged{id, errors.New("it names another lease")}
	}
	l = l.mended()
	if err := l.readable(); err != nil {
		return Lease{}, &Damaged{id, err}
	}
	return l, nil
}

// Damaged keeps the ID apart from the cause, because the cause can quote the file.
type Damaged struct {
	ID  string
	Err error
}

func (d *Damaged) Error() string { return "lease " + d.ID + " is damaged: " + d.Err.Error() }

func (d *Damaged) Unwrap() error { return d.Err }

const maxNesting = 64

// Two names fold to the same text exactly when strings.EqualFold holds for them.
func fold(name string) string {
	return strings.Map(func(r rune) rune {
		least := r
		for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
			least = min(least, next)
		}
		return least
	}, name)
}

// Package json ignores the case of a name and takes the last of two without a word.
func unambiguous(dec *json.Decoder, depth int) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	open, nested := tok.(json.Delim)
	if !nested {
		return nil
	}
	if depth == maxNesting {
		return errors.New("it is nested too deeply")
	}
	names := map[string]struct{}{}
	for dec.More() {
		if open == '{' {
			key, err := dec.Token()
			if err != nil {
				return err
			}
			name, _ := key.(string)
			name = fold(name)
			if _, twice := names[name]; twice {
				return errors.New("an object has the same name twice")
			}
			names[name] = struct{}{}
		}
		if err := unambiguous(dec, depth+1); err != nil {
			return err
		}
	}
	_, err = dec.Token()
	return err
}

func decode(raw []byte) (Lease, error) {
	var file struct {
		Lease
		Version json.RawMessage `json:"version"`
		Kind    json.RawMessage `json:"kind"`
	}
	if err := unambiguous(json.NewDecoder(bytes.NewReader(raw)), 0); err != nil {
		return Lease{}, err
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		return Lease{}, err
	}
	l := file.Lease
	switch {
	case string(file.Version) == "1" && file.Kind == nil:
		l.Version, l.Kind = 1, KindJob
	case string(file.Version) == "2" && string(file.Kind) == `"session"`:
		l.Version, l.Kind = 2, KindSession
	default:
		return Lease{}, errors.New("it has a version or a kind that this burst doesn't read, so look for a newer burst")
	}
	return l, nil
}

// A damaged lease is an error next to the good ones, so that one bad file can't hide the others.
func (s *Store) List() ([]Lease, error) {
	entries, err := s.disk.Entries(filepath.Join(s.dir, "leases"))
	if err != nil {
		return nil, fmt.Errorf("list leases: %w", err)
	}
	var out []Lease
	var errs []error
	for _, e := range entries {
		l, err := s.Get(e.Name)
		switch {
		case errors.Is(err, ErrNotFound):
		case err != nil:
			errs = append(errs, err)
		default:
			out = append(out, l)
		}
	}
	slices.SortStableFunc(out, func(a, b Lease) int { return a.Created.Compare(b.Created) })
	return out, errors.Join(errs...)
}

func (s *Store) RequestCancel(id string) error {
	if _, err := s.Get(id); err != nil {
		return err
	}
	return s.mark(s.Path(id, "cancel"))
}

func (s *Store) CancelRequested(id string) bool {
	return s.disk.Exists(s.Path(id, "cancel"))
}

// A live holder owns lease.json, so a look at its sandbox has a file of its own.
func (s *Store) MarkLooked(id string, at time.Time) error {
	return s.disk.WriteAtomic(s.Path(id, "looked"), []byte(at.UTC().Format(time.RFC3339Nano)+"\n"), 0o600, false)
}

func (s *Store) LookedAt(id string) time.Time {
	raw, _ := s.disk.ReadFile(s.Path(id, "looked"))
	at, _ := time.Parse(time.RFC3339Nano, strings.TrimSpace(string(raw)))
	return at // without a readable file it is zero, so the sandbox only gets its turn sooner
}

func (h *Held) Lease() Lease { return h.l }

// The change is durable before it returns, so call it before the side effect that it announces.
func (h *Held) Apply(ev Event) error {
	next, err := Step(h.l, ev)
	if err != nil {
		return err
	}
	return h.commit(next, true)
}

func (h *Held) Looked(at time.Time) error {
	h.l.Looked = at.UTC().Round(0)
	return h.save(true)
}

func (h *Held) Probed(workDir, user string) error {
	next := h.l
	next.WorkDir, next.GuestUser = workDir, user
	return h.commit(next, true)
}

func (h *Held) Logged(offset int64) error {
	next := h.l
	next.LogOffset = offset
	return h.commit(next, false)
}

func (h *Held) LeftOut(paths []string) error {
	next := h.l
	next.Skipped = paths
	return h.commit(next, true)
}

func (h *Held) Reported() error {
	next := h.l
	next.Report = true
	return h.commit(next, true)
}

// After a disk error a new phase or a handoff is taken back, but facts stay in memory: a remote ID
// that can't be written must still reach the delete.
func (h *Held) commit(next Lease, durable bool) error {
	old := h.l
	h.l = next
	err := h.write(durable)
	if err != nil && (next.Phase != old.Phase || !next.OpenedAt.Equal(old.OpenedAt)) {
		h.l = old
	}
	return err
}

func (h *Held) write(durable bool) error {
	h.l.Updated = time.Now().UTC().Round(0)
	if h.l.RemoteID != "" && h.l.Named.IsZero() {
		h.l.Named = h.l.Updated
	}
	return h.save(durable)
}

func (h *Held) save(durable bool) error {
	raw, err := json.MarshalIndent(h.l, "", "  ")
	if err != nil {
		return fmt.Errorf("encode lease: %w", err)
	}
	return h.s.disk.WriteAtomic(h.s.Path(h.l.ID, "lease.json"), append(raw, '\n'), 0o600, durable)
}

// An open lease keeps its slot, because its sandbox may still exist.
func (h *Held) FreeSlot(ctx context.Context) error {
	if h.freed || !h.l.Phase.Terminal() {
		return nil
	}
	err := h.s.UpdateAccount(ctx, h.l.Account, func(a *Account) error {
		a.free(h.l)
		return nil
	})
	h.freed = err == nil
	return err
}

// When ctx ends first, the next Reserve takes the slot back.
func (h *Held) Release(ctx context.Context) error {
	if h.lock == nil {
		return nil
	}
	err := errors.Join(h.FreeSlot(ctx), h.lock.Unlock())
	h.lock = nil
	return err
}

func (s *Store) dropEmpty() error {
	entries, err := s.disk.Entries(filepath.Join(s.dir, "leases"))
	errs := []error{err}
	for _, e := range entries {
		if _, err := s.Get(e.Name); e.Dir && errors.Is(err, ErrNotFound) && provider.ValidLease(e.Name) && time.Since(e.Changed) > time.Hour {
			errs = append(errs, s.disk.RemoveAll(s.Path(e.Name)))
		}
	}
	return errors.Join(errs...)
}

type Pruned struct{ Leases, Waves int }

func (s *Store) Prune(ctx context.Context, age time.Duration) (Pruned, error) {
	var n Pruned
	guard, err := s.disk.Lock(ctx, filepath.Join(s.dir, "store.lock"))
	if err != nil {
		return n, err
	}
	defer guard.Unlock()
	leases, listErr := s.List()
	used := map[string]bool{}
	errs := []error{listErr, s.dropEmpty()}
	cutoff := time.Now().Add(-age)
	for _, l := range leases {
		gone, err := s.pruneLease(ctx, l, cutoff)
		errs = append(errs, err)
		if gone {
			n.Leases++
		} else {
			used[l.Wave] = true
		}
	}
	if listErr != nil {
		return n, errors.Join(errs...) // a damaged lease may still need its wave
	}
	waves, err := s.disk.Entries(filepath.Join(s.dir, "waves"))
	errs = append(errs, err)
	for _, w := range waves {
		if !w.Dir || used[w.Name] || strings.HasPrefix(w.Name, ".") {
			continue
		}
		lock, ok, err := s.disk.TryLock(filepath.Join(s.WaveDir(w.Name), "lock"))
		if err != nil || !ok {
			errs = append(errs, err)
			continue
		}
		err = errors.Join(s.disk.RemoveAll(s.WaveDir(w.Name)), lock.Unlock())
		if errs = append(errs, err); err == nil {
			n.Waves++
		}
	}
	return n, errors.Join(errs...)
}

// The lock stays until the files are gone, so that no other process can pick the lease up halfway.
func (s *Store) pruneLease(ctx context.Context, l Lease, cutoff time.Time) (gone bool, err error) {
	old := func(l Lease) bool { return l.Phase.Terminal() && !l.Updated.After(cutoff) }
	if !old(l) {
		return false, nil
	}
	h, ok, err := s.TryAcquire(l.ID)
	if err != nil || !ok {
		return false, err
	}
	if !old(h.Lease()) { // a collect may have touched it since the listing
		return false, h.Release(ctx)
	}
	if err := s.disk.RemoveAll(s.Path(l.ID)); err != nil {
		return false, errors.Join(err, h.Release(ctx))
	}
	return true, h.Release(ctx)
}
