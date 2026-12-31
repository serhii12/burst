// Package fsx is the Module that owns every trusted local file operation.
//
// Its Interface is small (write atomically, open exclusively, check a private
// path, read a secret, lock, extract a tar, and the Disk that holds the state).
// Its Implementation hides the platform rules: F_FULLFSYNC on Darwin, fsync on
// Linux, ACL checks, symlink refusal and kernel flock. Keeping them here gives
// the callers Leverage and keeps the rules in one place (Locality).
package fsx

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	mrand "math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const redacted = "[redacted]"

// Secret is a value that never prints itself. Only Reveal returns it.
type Secret struct{ v string }

// NewSecret wraps v.
func NewSecret(v string) Secret { return Secret{v: v} }

// Reveal returns the raw value.
func (s Secret) Reveal() string { return s.v }

// Empty reports whether no value is held.
func (s Secret) Empty() bool { return s.v == "" }

// String implements fmt.Stringer.
func (Secret) String() string { return redacted }

// GoString implements fmt.GoStringer.
func (Secret) GoString() string { return redacted }

// MarshalJSON implements json.Marshaler.
func (Secret) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

// LogValue implements slog.LogValuer.
func (Secret) LogValue() slog.Value { return slog.StringValue(redacted) }

// WriteAtomic replaces path with data through a temporary sibling and a rename.
// With durable set, the bytes and the rename survive a power cut.
func WriteAtomic(path string, data []byte, perm fs.FileMode, durable bool) error {
	return WriteAtomicFrom(path, bytes.NewReader(data), perm, durable)
}

// WriteAtomicFrom is WriteAtomic for content of any size. It holds only a small
// part of r in memory.
func WriteAtomicFrom(path string, r io.Reader, perm fs.FileMode, durable bool) (err error) {
	dir := filepath.Dir(path)
	tmp := filepath.Join(dir, "."+filepath.Base(path)+"."+randomHex(8)+".tmp")
	f, err := CreateExclusive(tmp, perm)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			f.Close()
			os.Remove(tmp)
		}
	}()
	if _, err = io.Copy(f, r); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	if durable {
		if err = SyncFile(f); err != nil {
			return fmt.Errorf("sync %s: %w", path, err)
		}
	}
	if err = f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", path, err)
	}
	if err = os.Rename(tmp, path); err != nil {
		return fmt.Errorf("replace %s: %w", path, err)
	}
	if durable {
		return SyncDir(dir)
	}
	return nil
}

// Stoppable returns a reader of r that fails once ctx has ended, so that the copy
// of a large file stops early.
func Stoppable(ctx context.Context, r io.Reader) io.Reader {
	return readFunc(func(p []byte) (int, error) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return r.Read(p)
	})
}

type readFunc func(p []byte) (int, error)

// Read implements io.Reader.
func (f readFunc) Read(p []byte) (int, error) { return f(p) }

// CreateExclusive creates path and fails if anything is already there.
func CreateExclusive(path string, perm fs.FileMode) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, perm)
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", path, err)
	}
	// The umask may have removed bits. Set the exact mode on the open file.
	if err := f.Chmod(perm); err != nil {
		f.Close()
		os.Remove(path)
		return nil, fmt.Errorf("chmod %s: %w", path, err)
	}
	return f, nil
}

// SyncDir makes a rename inside dir durable.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open %s: %w", dir, err)
	}
	defer d.Close()
	if err := SyncFile(d); err != nil {
		return fmt.Errorf("sync %s: %w", dir, err)
	}
	return nil
}

// FlushesDrive reports whether a durable write into dir survives a power cut.
// Without a full flush the bytes can still sit in the cache of the drive.
func FlushesDrive(dir string) (bool, error) {
	d, err := os.Open(dir)
	if err != nil {
		return false, fmt.Errorf("open %s: %w", dir, err)
	}
	defer d.Close()
	return flush(d)
}

// MakePrivateDir creates path (and parents) with mode 0700 and checks it.
func MakePrivateDir(path string) error {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	return CheckPrivateDir(path)
}

// CheckPrivateDir accepts path only when it is a real directory of the current
// user with no group or other bits, no ACL, and no unsafe ancestor.
func CheckPrivateDir(path string) error {
	real, err := checkAncestors(path)
	if err != nil {
		return err
	}
	d, err := os.OpenFile(real, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		return fmt.Errorf("open private dir %s: %w", path, err)
	}
	defer d.Close()
	return checkPrivate(d, path, true)
}

// ReadPrivate reads rootDir/relPath, at most max bytes. The file must be
// private, regular and not hard linked, and so must its directory be private.
func ReadPrivate(rootDir, relPath string, max int64) ([]byte, error) {
	if err := CheckPrivateDir(rootDir); err != nil {
		return nil, err
	}
	name := filepath.Join(rootDir, relPath)
	if sub := filepath.Dir(name); sub != filepath.Clean(rootDir) {
		if err := CheckPrivateDir(sub); err != nil {
			return nil, err
		}
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return nil, fmt.Errorf("open private dir: %w", err)
	}
	defer root.Close()
	// os.Root follows a symlink that stays inside the root, even with
	// O_NOFOLLOW. So look at the entry first and compare after the open.
	entry, err := root.Lstat(relPath)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", name, err)
	}
	if entry.Mode()&fs.ModeSymlink != 0 {
		return nil, fmt.Errorf("open %s: it is a symlink", name)
	}
	f, err := root.OpenFile(relPath, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", name, err)
	}
	defer f.Close()
	if opened, err := f.Stat(); err != nil || !os.SameFile(entry, opened) {
		return nil, fmt.Errorf("open %s: it changed while it was opened", name)
	}
	if err := checkPrivate(f, name, false); err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(f, max+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", name, err)
	}
	if int64(len(raw)) > max {
		return nil, fmt.Errorf("%s is larger than %d bytes", name, max)
	}
	return raw, nil
}

// ReadSecret reads one line of 1 to 4096 printable ASCII bytes from the private
// file rootDir/relPath.
func ReadSecret(rootDir, relPath string) (Secret, error) {
	raw, err := ReadPrivate(rootDir, relPath, 8192)
	if err != nil {
		return Secret{}, err
	}
	name := filepath.Join(rootDir, relPath)
	line := strings.TrimSuffix(strings.TrimSuffix(string(raw), "\n"), "\r")
	if len(line) == 0 || len(line) > 4096 {
		return Secret{}, fmt.Errorf("secret %s: want 1 to 4096 bytes on one line", name)
	}
	for i := range len(line) {
		if line[i] < 0x21 || line[i] > 0x7e {
			return Secret{}, fmt.Errorf("secret %s: want one line of printable ASCII without spaces", name)
		}
	}
	return Secret{v: line}, nil
}

// checkPrivate verifies owner, mode, type, link count and ACL on an open file.
func checkPrivate(f *os.File, name string, dir bool) error {
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat %s: %w", name, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("stat %s: no owner information", name)
	}
	switch {
	case dir && !info.IsDir():
		return fmt.Errorf("%s is not a directory", name)
	case !dir && !info.Mode().IsRegular():
		return fmt.Errorf("%s is not a regular file", name)
	case int(st.Uid) != os.Geteuid():
		return fmt.Errorf("%s belongs to uid %d, not to you", name, st.Uid)
	case info.Mode().Perm()&0o077 != 0:
		return fmt.Errorf("%s has mode %04o, remove the group and other bits", name, info.Mode().Perm())
	case !dir && st.Nlink != 1:
		return fmt.Errorf("%s has %d hard links, want 1", name, st.Nlink)
	}
	return checkACL(f, name)
}

// checkAncestors resolves path from / down. Only a symlink of root may pass
// (macOS /var), and only a sticky directory of root may be open to others.
func checkAncestors(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve %s: %w", path, err)
	}
	pending := strings.Split(strings.TrimPrefix(abs, "/"), "/")
	cur, hops := "/", 0
	for len(pending) > 0 {
		part := pending[0]
		pending = pending[1:]
		if part == "" || part == "." {
			continue
		}
		if part == ".." {
			cur = filepath.Dir(cur)
			continue
		}
		next := filepath.Join(cur, part)
		info, err := os.Lstat(next)
		if err != nil {
			return "", fmt.Errorf("check %s: %w", next, err)
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return "", fmt.Errorf("check %s: no owner information", next)
		}
		if info.Mode()&fs.ModeSymlink != 0 {
			if hops++; st.Uid != 0 || hops > 16 {
				return "", fmt.Errorf("%s is a symlink, use the real path", next)
			}
			target, err := os.Readlink(next)
			if err != nil {
				return "", fmt.Errorf("read link %s: %w", next, err)
			}
			if filepath.IsAbs(target) {
				cur = "/"
			}
			pending = append(strings.Split(strings.TrimPrefix(target, "/"), "/"), pending...)
			continue
		}
		cur = next
		if len(pending) == 0 {
			break // the leaf has its own, stricter check
		}
		if st.Uid != 0 && int(st.Uid) != os.Geteuid() {
			return "", fmt.Errorf("%s belongs to uid %d, not to you or root", next, st.Uid)
		}
		if info.Mode().Perm()&0o022 != 0 && (info.Mode()&fs.ModeSticky == 0 || st.Uid != 0) {
			return "", fmt.Errorf("%s can be written by other users", next)
		}
	}
	return cur, nil
}

// FileLock is a held kernel flock. The kernel drops it when the process dies,
// and keeps it while a laptop sleeps.
type FileLock struct{ release func() error }

const maxLockPause = 20 * time.Millisecond // between two tries

// Lock takes an exclusive lock on path and waits for it until ctx ends. An ended
// ctx still gets one try, so a cleanup can always take a free lock.
func Lock(ctx context.Context, path string) (*FileLock, error) {
	f, err := openLock(path)
	if err != nil {
		return nil, err
	}
	// A kernel wait can't be stopped by ctx, so ask again and again instead.
	for pause := time.Millisecond; ; pause = min(2*pause, maxLockPause) {
		ok, err := grab(f)
		if err == nil && ok {
			return heldLock(f), nil
		}
		if err == nil {
			err = waitFor(ctx, pause/2+mrand.N(pause))
		}
		if err != nil {
			f.Close()
			return nil, fmt.Errorf("lock %s: %w", path, err)
		}
	}
}

// TryLock takes an exclusive lock on path, or reports false if it is held.
func TryLock(path string) (*FileLock, bool, error) {
	f, err := openLock(path)
	if err != nil {
		return nil, false, err
	}
	ok, err := grab(f)
	if err != nil || !ok {
		f.Close()
		if err != nil {
			err = fmt.Errorf("lock %s: %w", path, err)
		}
		return nil, false, err
	}
	return heldLock(f), true, nil
}

func waitFor(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func openLock(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open lock %s: %w", path, err)
	}
	return f, nil
}

// grab reports whether it got the kernel lock. It never waits.
func grab(f *os.File) (bool, error) {
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		switch {
		case err == nil:
			return true, nil
		case errors.Is(err, syscall.EINTR):
		case errors.Is(err, syscall.EWOULDBLOCK):
			return false, nil
		default:
			return false, err
		}
	}
}

func heldLock(f *os.File) *FileLock {
	return &FileLock{release: func() error {
		// Closing alone is not enough. A child process that another goroutine
		// is starting right now shares the lock until its exec.
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		return errors.Join(err, f.Close())
	}}
}

// Unlock releases the lock. It is safe to call twice.
func (l *FileLock) Unlock() error {
	if l == nil || l.release == nil {
		return nil
	}
	release := l.release
	l.release = nil
	return release()
}

func randomHex(n int) string {
	b := make([]byte, n)
	rand.Read(b) // never fails since Go 1.24
	return hex.EncodeToString(b)
}
