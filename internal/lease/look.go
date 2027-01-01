package lease

import (
	"cmp"
	"context"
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
	"time"

	"github.com/serhii12/burst/internal/fsx"
	"github.com/serhii12/burst/internal/provider"
)

const (
	LogFile = "out.log"

	// Settled is how long a change must be over until its time stamp proves that nothing came
	// after it. Some disks count time in steps of a whole second.
	Settled = 2 * time.Second

	listBatch = 1024
	maxListed = 1_000_000
)

type listing struct {
	mu      sync.Mutex
	ids     []string
	changed time.Time
	read    time.Time
}

// OpenReadOnly is for a command that only looks. It makes no directory and no lock file.
func OpenReadOnly(ctx context.Context, dir string) (*Store, error) {
	for _, d := range []string{dir, filepath.Join(dir, "waves"), filepath.Join(dir, "leases")} {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := fsx.CheckPrivateDir(d); errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: no job has run here yet", ErrNotFound)
		} else if err != nil {
			return nil, err
		}
	}
	return &Store{dir: dir}, nil
}

// Index lists the lease IDs. It reads the directory again only after a lease came or went, so the
// usual cost is one stat, however many old leases there are. The caller may not change the result.
func (s *Store) Index(ctx context.Context) ([]string, error) {
	s.listed.mu.Lock()
	defer s.listed.mu.Unlock()
	dir := filepath.Join(s.dir, "leases")
	info, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("list leases: %w", err)
	}
	if c := &s.listed; info.ModTime().Equal(c.changed) && c.read.Sub(c.changed) > Settled {
		return c.ids, nil
	}
	now := time.Now()
	d, err := os.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("list leases: %w", err)
	}
	defer d.Close()
	ids, err := leaseIDs(ctx, d.ReadDir)
	if err != nil {
		return nil, err
	}
	s.listed.ids, s.listed.changed, s.listed.read = ids, info.ModTime(), now
	return ids, nil
}

func leaseIDs(ctx context.Context, next func(int) ([]fs.DirEntry, error)) ([]string, error) {
	var ids []string
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		batch, err := next(listBatch)
		for _, e := range batch {
			if e.IsDir() && provider.ValidLease(e.Name()) {
				ids = append(ids, e.Name())
			}
		}
		if len(ids) > maxListed {
			return nil, fmt.Errorf("more than %d leases, run: burst prune", maxListed)
		}
		if errors.Is(err, io.EOF) {
			slices.Sort(ids)
			return ids, nil
		}
		if err != nil {
			return nil, fmt.Errorf("list leases: %w", err)
		}
	}
}

// Changed moves with each write of the lease, but not with its log.
func (s *Store) Changed(ctx context.Context, id string) (time.Time, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	info, err := os.Lstat(s.Path(id))
	if err != nil {
		return time.Time{}, err
	}
	return info.ModTime(), nil
}

type Wave struct {
	ID        string
	Born      time.Time
	Live      bool
	Published bool      // its list of jobs is there
	Created   time.Time // of that list, or without any list of the newest lease
}

// Wave never makes the lock file, and a shared lock can't pass for the owner of the wave.
func (s *Store) Wave(ctx context.Context, id string) (Wave, error) {
	w := Wave{ID: id}
	if !ValidWave(id) {
		return w, fmt.Errorf("%w: that is no wave ID", ErrNotFound)
	}
	if err := ctx.Err(); err != nil {
		return w, err
	}
	f, err := os.OpenFile(filepath.Join(s.WaveDir(id), "lock"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return w, fmt.Errorf("%w: there is no such wave", ErrNotFound)
	}
	if err != nil {
		return w, fmt.Errorf("look at the wave: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return w, fmt.Errorf("look at the wave: %w", err)
	}
	w.Born = info.ModTime() // nothing writes to a lock file
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	switch {
	case errors.Is(err, syscall.EWOULDBLOCK):
		w.Live = true
	case err != nil:
		return w, fmt.Errorf("look at the wave: %w", err)
	default:
		// A child process that another goroutine starts right now would keep it until its exec.
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	}
	return w, nil
}

// Waves returns the newest first. The time of a lock file proves little, so it only orders waves that
// have neither a list of jobs nor a lease.
func (s *Store) Waves(ctx context.Context) ([]Wave, error) {
	entries, err := s.disk.Entries(filepath.Join(s.dir, "waves"))
	if err != nil {
		return nil, fmt.Errorf("list waves: %w", err)
	}
	var out []Wave
	for _, e := range entries {
		if !e.Dir || !ValidWave(e.Name) {
			continue
		}
		w, err := s.Wave(ctx, e.Name)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if r, err := s.Jobs(w.ID); err == nil {
			w.Published, w.Created = true, r.Created
		}
		out = append(out, w)
	}
	if len(out) > 1 && !slices.ContainsFunc(out, func(w Wave) bool { return w.Published }) {
		s.dateByLeases(out)
	}
	slices.SortFunc(out, newestFirst)
	return out, ctx.Err()
}

func (s *Store) dateByLeases(waves []Wave) {
	leases, _ := s.List() // a damaged lease may not hide the waves of the others
	newest := map[string]time.Time{}
	for _, l := range leases {
		if l.Created.After(newest[l.Wave]) {
			newest[l.Wave] = l.Created
		}
	}
	for i := range waves {
		waves[i].Created = newest[waves[i].ID]
	}
}

func newestFirst(a, b Wave) int {
	if a.Published != b.Published {
		if a.Published {
			return -1
		}
		return 1
	}
	born := 0
	if !a.Published {
		born = b.Born.Compare(a.Born)
	}
	return cmp.Or(b.Created.Compare(a.Created), born, strings.Compare(a.ID, b.ID))
}

// OpenLog opens only a plain private file. A link or a pipe in its place could show another file or
// never return.
func (s *Store) OpenLog(ctx context.Context, id string) (*os.File, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if !provider.ValidLease(id) {
		return nil, 0, fmt.Errorf("%w: that is no lease ID", ErrNotFound)
	}
	if err := fsx.CheckPrivateDir(s.Path(id)); err != nil {
		return nil, 0, err
	}
	root, err := os.OpenRoot(s.Path(id))
	if err != nil {
		return nil, 0, fmt.Errorf("open log: %w", err)
	}
	defer root.Close()
	entry, err := root.Lstat(LogFile)
	if err != nil {
		return nil, 0, fmt.Errorf("open log: %w", err)
	}
	st, ok := entry.Sys().(*syscall.Stat_t)
	if !ok || !entry.Mode().IsRegular() || entry.Mode().Perm()&0o077 != 0 || st.Nlink != 1 || int(st.Uid) != os.Geteuid() {
		return nil, 0, errors.New("open log: it is not a private file")
	}
	f, err := root.OpenFile(LogFile, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, 0, fmt.Errorf("open log: %w", err)
	}
	opened, err := f.Stat()
	if err != nil || !os.SameFile(entry, opened) {
		return nil, 0, errors.Join(errors.New("open log: it changed while it was opened"), f.Close())
	}
	return f, opened.Size(), nil
}
