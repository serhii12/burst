package fsx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

// Error is a reason that a caller can compare with errors.Is.
type Error string

// Error implements error.
func (e Error) Error() string { return string(e) }

// ErrBusy means that another process is replacing the same executable.
const ErrBusy = Error("another process is replacing this file")

const (
	executableName = "burst"
	mayWrite       = 2 // W_OK of access(2)
)

// Executable is one file that this user can replace safely. It stays open until Close, because
// the kernel could give the inode number of a deleted file to another one.
type Executable struct {
	Path string // absolute, and free of symlinks
	file *os.File
	was  fs.FileInfo
}

// OpenExecutable accepts path only when nobody else could change what a replacement does:
// its directory, its owner, its links and its file system all have to fit.
func OpenExecutable(path string) (*Executable, error) {
	f, real, err := openTarget(path)
	if err != nil {
		return nil, err
	}
	was, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("stat %s: %w", real, err)
	}
	return &Executable{Path: real, file: f, was: was}, nil
}

// Close forgets the file. It changes nothing on the disk.
func (e *Executable) Close() error { return e.file.Close() }

func openTarget(path string) (*os.File, string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, "", fmt.Errorf("resolve %s: %w", path, err)
	}
	if filepath.Base(abs) != executableName {
		return nil, "", fmt.Errorf("%s is not named %s", abs, executableName)
	}
	dir, err := checkAncestors(filepath.Dir(abs))
	if err != nil {
		return nil, "", err
	}
	if err := checkProgramDir(dir); err != nil {
		return nil, "", err
	}
	real := filepath.Join(dir, executableName)
	f, err := os.OpenFile(real, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, syscall.ELOOP) {
		return nil, "", fmt.Errorf("%s is a symlink, replace the real file instead", real)
	}
	if err != nil {
		return nil, "", fmt.Errorf("open %s: %w", real, err)
	}
	if err := checkProgram(f, real); err != nil {
		f.Close()
		return nil, "", err
	}
	return f, real, nil
}

// checkProgramDir allows others to read the directory, unlike CheckPrivateDir.
func checkProgramDir(dir string) error {
	d, err := os.OpenFile(dir, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w", dir, err)
	}
	defer d.Close()
	info, st, err := owner(d, dir)
	switch {
	case err != nil:
		return err
	case st.Uid != 0 && int(st.Uid) != os.Geteuid():
		return fmt.Errorf("%s belongs to uid %d, not to you or root", dir, st.Uid)
	case info.Mode().Perm()&0o022 != 0:
		return fmt.Errorf("%s can be written by other users", dir)
	}
	if err := checkACL(d, dir); err != nil {
		return err
	}
	if kind, local, err := FileSystem(dir); err != nil {
		return err
	} else if !local {
		return fmt.Errorf("%s is on %s, want a local disk", dir, kind)
	}
	if err := syscall.Access(dir, mayWrite); err != nil {
		return fmt.Errorf("you can't write to %s: %w", dir, err)
	}
	return nil
}

func checkProgram(f *os.File, name string) error {
	info, st, err := owner(f, name)
	switch {
	case err != nil:
		return err
	case !info.Mode().IsRegular():
		return fmt.Errorf("%s is not a regular file", name)
	case int(st.Uid) != os.Geteuid():
		return fmt.Errorf("%s belongs to uid %d, so only that user can replace it", name, st.Uid)
	case st.Nlink != 1:
		return fmt.Errorf("%s has %d hard links, want 1", name, st.Nlink)
	case info.Mode()&(fs.ModeSetuid|fs.ModeSetgid) != 0:
		return fmt.Errorf("%s is setuid or setgid", name)
	}
	return checkACL(f, name)
}

func owner(f *os.File, name string) (fs.FileInfo, *syscall.Stat_t, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, nil, fmt.Errorf("stat %s: %w", name, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil, nil, fmt.Errorf("stat %s: no owner information", name)
	}
	return info, st, nil
}

// Replace puts exactly wantBytes from r in the place of the file that was opened, never of another.
// Before the rename every error changes nothing. After it, committed is true and only durabilityErr can be set.
func (e *Executable) Replace(ctx context.Context, r io.Reader, wantBytes int64) (committed bool, durabilityErr, err error) {
	old, real, err := openTarget(e.Path)
	if err != nil {
		return false, nil, err
	}
	// The lock sits on the old file itself, so no lock file stays behind in a bin directory.
	if ok, err := grab(old); err != nil || !ok {
		old.Close()
		if err != nil {
			return false, nil, fmt.Errorf("lock %s: %w", real, err)
		}
		return false, nil, ErrBusy
	}
	defer heldLock(old).Unlock()
	if now, err := old.Stat(); err != nil {
		return false, nil, fmt.Errorf("stat %s: %w", real, err)
	} else if !os.SameFile(e.was, now) {
		return false, nil, replacedMeanwhile(real)
	}
	dir := filepath.Dir(real)
	tmp := filepath.Join(dir, "."+executableName+"."+randomHex(8)+".tmp")
	if err := stageProgram(ctx, tmp, r, wantBytes); err != nil {
		return false, nil, err
	}
	if err := swap(ctx, tmp, real, e.was); err != nil {
		os.Remove(tmp)
		return false, nil, err
	}
	return true, SyncDir(dir), nil
}

// stageProgram writes a complete and flushed executable to tmp, or leaves nothing.
func stageProgram(ctx context.Context, tmp string, r io.Reader, wantBytes int64) (err error) {
	f, err := CreateExclusive(tmp, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			f.Close()
			os.Remove(tmp)
		}
	}()
	n, err := io.Copy(f, io.LimitReader(Stoppable(ctx, r), wantBytes+1))
	if err != nil {
		return fmt.Errorf("write %s: %w", tmp, err)
	}
	if n != wantBytes {
		return fmt.Errorf("write %s: got %d bytes or more, want %d", tmp, n, wantBytes)
	}
	if err = f.Chmod(0o755); err != nil {
		return fmt.Errorf("chmod %s: %w", tmp, err)
	}
	if err = SyncFile(f); err != nil {
		return fmt.Errorf("sync %s: %w", tmp, err)
	}
	if err = f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", tmp, err)
	}
	return nil
}

// swap is one rename in one directory, and only while real is still the file that was opened.
func swap(ctx context.Context, tmp, real string, was fs.FileInfo) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now, err := os.Lstat(real)
	if err != nil {
		return fmt.Errorf("check %s: %w", real, err)
	}
	if !os.SameFile(was, now) {
		return replacedMeanwhile(real)
	}
	if err := os.Rename(tmp, real); err != nil {
		return fmt.Errorf("replace %s: %w", real, err)
	}
	return nil
}

func replacedMeanwhile(real string) error {
	return fmt.Errorf("%s was replaced by somebody else in the meantime", real)
}
