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

type Secret struct{ v string }

func NewSecret(v string) Secret { return Secret{v: v} }

func (s Secret) Reveal() string { return s.v }

func (s Secret) Empty() bool { return s.v == "" }

func (Secret) String() string { return redacted }

func (Secret) GoString() string { return redacted }

func (Secret) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

func (Secret) LogValue() slog.Value { return slog.StringValue(redacted) }

func WriteAtomic(path string, data []byte, perm fs.FileMode, durable bool) error {
	return WriteAtomicFrom(path, bytes.NewReader(data), perm, durable)
}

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

func Stoppable(ctx context.Context, r io.Reader) io.Reader {
	return readFunc(func(p []byte) (int, error) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return r.Read(p)
	})
}

type readFunc func(p []byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }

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

// Without a full flush the bytes can still sit in the cache of the drive.
func FlushesDrive(dir string) (bool, error) {
	d, err := os.Open(dir)
	if err != nil {
		return false, fmt.Errorf("open %s: %w", dir, err)
	}
	defer d.Close()
	return flush(d)
}

func MakePrivateDir(path string) error {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	return CheckPrivateDir(path)
}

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

// Only a symlink of root may pass (macOS /var), and only a sticky directory of root may be open to
// others.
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
			break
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

const maxLockPause = 20 * time.Millisecond

// An ended ctx still gets one try, so a cleanup can always take a free lock.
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
	rand.Read(b)
	return hex.EncodeToString(b)
}
