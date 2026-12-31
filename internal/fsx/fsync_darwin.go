package fsx

import (
	"errors"
	"os"
	"syscall"
)

// SyncFile flushes f through the drive cache. Plain fsync on Darwin stops at
// the drive, so a power cut could still lose the bytes.
func SyncFile(f *os.File) error {
	_, err := flush(f)
	return err
}

// flush reports whether the full flush worked. A file system without one gets
// a plain fsync, its best offer, and FlushesDrive tells the user about it.
func flush(f *os.File) (full bool, err error) {
	for {
		_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), syscall.F_FULLFSYNC, 0)
		switch errno {
		case 0:
			return true, nil
		case syscall.EINTR:
			continue
		case syscall.ENOTSUP, syscall.ENOTTY, syscall.EINVAL:
			return false, plainSync(f)
		default:
			return false, errno
		}
	}
}

func plainSync(f *os.File) error {
	for {
		if err := syscall.Fsync(int(f.Fd())); !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}
