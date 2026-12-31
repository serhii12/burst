package lease

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/provider"
)

const undoLimit = 5 * time.Second

// Store is the state directory. It is safe for many processes at once.
type Store struct {
	dir  string
	disk fsx.Disk
}

// Open creates the state directory if needed and checks that it is private.
func Open(dir string) (*Store, error) { return OpenOn(fsx.Disk{}, dir) }

// OpenOn opens a state directory on another Disk.
func OpenOn(disk fsx.Disk, dir string) (*Store, error) {
	for _, d := range []string{dir, filepath.Join(dir, "accounts"), filepath.Join(dir, "waves"), filepath.Join(dir, "leases"), filepath.Join(dir, "deletions")} {
		if err := disk.MakePrivateDir(d); err != nil {
			return nil, err
		}
	}
	return &Store{dir: dir, disk: disk}, nil
}

// Disk returns the Disk that holds the state directory.
func (s *Store) Disk() fsx.Disk { return s.disk }

// Dir returns the state directory.
func (s *Store) Dir() string { return s.dir }

// Path returns a file inside the directory of one lease.
func (s *Store) Path(id string, elem ...string) string {
	return filepath.Join(append([]string{s.dir, "leases", id}, elem...)...)
}

// WaveDir returns the artifact directory of one wave.
func (s *Store) WaveDir(wave string) string { return filepath.Join(s.dir, "waves", wave) }

// NewWave creates the directory of a wave and locks it against Prune. The
// caller unlocks it when no more leases will join.
func (s *Store) NewWave(ctx context.Context, wave string) (*fsx.FileLock, error) {
	if err := s.disk.AddDir(s.WaveDir(wave)); err != nil {
		return nil, fmt.Errorf("new wave: %w", err)
	}
	return s.disk.Lock(ctx, filepath.Join(s.WaveDir(wave), "lock"))
}

func (s *Store) waveMark(wave string) string { return filepath.Join(s.WaveDir(wave), "cancel") }

// validWave keeps a name from the command line inside the waves directory.
func validWave(wave string) bool {
	return wave != "" && filepath.Base(wave) == wave && !strings.HasPrefix(wave, ".")
}

// CancelWave leaves a marker that also stops the jobs of the wave that have no
// lease yet.
func (s *Store) CancelWave(wave string) error {
	if !validWave(wave) || !s.disk.Exists(s.WaveDir(wave)) {
		return fmt.Errorf("%w: there is no such wave", ErrNotFound) // it may be a key in the wrong place
	}
	return s.mark(s.waveMark(wave))
}

// WaveCanceled reports whether the marker of the wave is there.
func (s *Store) WaveCanceled(wave string) bool {
	return validWave(wave) && s.disk.Exists(s.waveMark(wave))
}

// LiveWaves returns the waves that a running process still feeds.
func (s *Store) LiveWaves() ([]string, error) {
	entries, err := s.disk.Entries(filepath.Join(s.dir, "waves"))
	var out []string
	for _, e := range entries {
		if !e.Dir || !validWave(e.Name) {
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

// Held is a lease whose kernel lock this process owns.
type Held struct {
	s     *Store
	l     Lease
	lock  *fsx.FileLock
	freed bool // the slot is back already
}

// Reserve admits one lease against the account limits and writes it, or returns
// a Denied. One lock covers both, so parallel processes can't pass a limit.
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
	now := time.Now().UTC().Round(0)
	l.Version, l.Phase, l.Cleanup, l.Created = 1, Reserved, CleanupNone, now
	var denied *Denied
	made := false
	err = s.UpdateAccount(ctx, l.Account, func(a *Account) error {
		s.settle(a, now)
		if denied = a.admit(l, lim, now); denied != nil {
			denied.Stuck = a.full(l, lim) != "" && !s.anyHolder(a)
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

// undo takes back a Reserve that broke halfway. Nothing was created for it, so
// neither its slot nor its start may count.
func (s *Store) undo(ctx context.Context, h *Held, made bool) error {
	err := h.lock.Unlock()
	if !made {
		return err // the account is as it was
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoLimit)
	defer cancel()
	return errors.Join(err, s.disk.RemoveAll(s.Path(h.l.ID)), s.UpdateAccount(ctx, h.l.Account, func(a *Account) error {
		a.forget(h.l.ID)
		delete(a.Live, h.l.ID)
		return nil
	}))
}

// anyHolder reports whether a living process holds one of the slots, so that
// waiting makes sense. A lease that can't be read has no holder.
func (s *Store) anyHolder(a *Account) bool {
	for id := range a.Live {
		if _, err := s.Get(id); errors.Is(err, ErrNotFound) {
			return true // settle frees it soon
		}
		if s.running(id) {
			return true
		}
	}
	return false
}

// running reports whether a living process holds the lease.
func (s *Store) running(id string) bool {
	lock, free, err := s.disk.TryLock(s.Path(id, "lock"))
	_ = lock.Unlock() // nothing was changed under it
	return err == nil && !free
}

// settle brings the slots up to date with their leases. It frees the finished ones
// and lets each start age from the moment at which the cloud surely had it.
func (s *Store) settle(a *Account, now time.Time) {
	for id, r := range a.Live {
		l, err := s.Get(id)
		switch {
		case errors.Is(err, ErrNotFound) && now.Sub(r.Since) > time.Minute:
			a.free(Lease{ID: id, Phase: Abandoned}) // no request ever left for it
		case err == nil && l.Phase.Terminal():
			a.free(l)
		case err == nil && !l.Named.IsZero():
			a.begin(id, l.Named)
		case !r.Started && now.Sub(r.Since) >= time.Minute && !s.running(id):
			a.begin(id, now) // nobody is left who could still send the request
		}
	}
}

// TryAcquire takes the lock of an existing lease. It reports false while
// another process holds it.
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

// Get reads one lease without its lock.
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
	if err := json.Unmarshal(raw, &l); err != nil || l.ID != id || l.Version != 1 {
		return Lease{}, fmt.Errorf("lease %s is damaged: %v", id, err)
	}
	l = l.mended()
	if err := l.readable(); err != nil {
		return Lease{}, fmt.Errorf("lease %s is damaged: %w", id, err)
	}
	return l, nil
}

// List returns every readable lease, oldest first. A damaged lease is an error
// next to the good ones, so that one bad file can't hide the others.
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

// RequestCancel leaves a cancel marker. Doing it twice is fine.
func (s *Store) RequestCancel(id string) error {
	if _, err := s.Get(id); err != nil {
		return err
	}
	return s.mark(s.Path(id, "cancel"))
}

// CancelRequested reports whether the marker is there.
func (s *Store) CancelRequested(id string) bool {
	return s.disk.Exists(s.Path(id, "cancel"))
}

// Lease returns the current value.
func (h *Held) Lease() Lease { return h.l }

// Apply moves the lease on by one event. Nothing else can change a field that Validate knows.
// The change is durable before it returns, so call it before the side effect that it announces.
func (h *Held) Apply(ev Event) error {
	next, err := Step(h.l, ev)
	if err != nil {
		return err
	}
	return h.commit(next, true)
}

// Looked notes that a reaper is about to ask for the sandbox. It is no progress, so
// the time of the last change stays.
func (h *Held) Looked(at time.Time) error {
	h.l.Looked = at.UTC().Round(0)
	return h.save(true)
}

// Probed notes where the job lives inside the sandbox, and as which user.
func (h *Held) Probed(workDir, user string) error {
	next := h.l
	next.WorkDir, next.GuestUser = workDir, user
	return h.commit(next, true)
}

// Logged notes how much of the log is here. A power cut may take it back, because the log file
// itself is the truth.
func (h *Held) Logged(offset int64) error {
	next := h.l
	next.LogOffset = offset
	return h.commit(next, false)
}

// LeftOut notes the paths that the export has skipped.
func (h *Held) LeftOut(paths []string) error {
	next := h.l
	next.Skipped = paths
	return h.commit(next, true)
}

// Reported notes that the report files are here.
func (h *Held) Reported() error {
	next := h.l
	next.Report = true
	return h.commit(next, true)
}

// commit makes next the value of the lease. After a disk error a new phase is taken back, but
// facts stay in memory: a remote ID that can't be written must still reach the delete.
func (h *Held) commit(next Lease, durable bool) error {
	old := h.l
	h.l = next
	err := h.write(durable)
	if err != nil && next.Phase != old.Phase {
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

// FreeSlot gives the account slot of a finished lease back. An open lease keeps
// its slot, because its sandbox may still exist.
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

// Release drops the lock in any case. A finished lease also gives its slot back,
// unless ctx ends first. Then the next Reserve finds the slot.
func (h *Held) Release(ctx context.Context) error {
	if h.lock == nil {
		return nil
	}
	err := errors.Join(h.FreeSlot(ctx), h.lock.Unlock())
	h.lock = nil
	return err
}

// dropEmpty removes directories of a Reserve that died before its first write.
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

// Pruned counts what Prune removed.
type Pruned struct{ Leases, Waves int }

// Prune removes finished leases that are older than age, and every wave that no
// lease uses. It never removes a lease that may still own a sandbox.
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

// pruneLease removes one lease and keeps its lock until the files are gone, so
// that no other process can pick it up halfway.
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
