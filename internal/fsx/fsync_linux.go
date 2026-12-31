package fsx

import (
	"errors"
	"os"
	"syscall"
)

// SyncFile flushes f to stable storage.
func SyncFile(f *os.File) error {
	_, err := flush(f)
	return err
}

// flush needs no second kind of call here: fsync on Linux reaches the drive.
func flush(f *os.File) (full bool, err error) {
	for {
		if err := syscall.Fsync(int(f.Fd())); !errors.Is(err, syscall.EINTR) {
			return err == nil, err
		}
	}
}
