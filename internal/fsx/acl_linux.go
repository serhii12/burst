package fsx

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"runtime"
	"syscall"
	"unsafe"
)

// checkACL refuses f when it carries a POSIX ACL.
func checkACL(f *os.File, name string) error {
	buf := make([]byte, 64<<10)
	// SAFETY: buf outlives the call, and the kernel writes at most len(buf) bytes.
	n, _, errno := syscall.Syscall(syscall.SYS_FLISTXATTR, f.Fd(), uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
	runtime.KeepAlive(f)
	if errno != 0 {
		if errors.Is(errno, syscall.ENOTSUP) {
			return nil // the file system has no extended attributes, so no ACL
		}
		return fmt.Errorf("read ACL of %s: %w", name, errno)
	}
	for attr := range bytes.SplitSeq(buf[:n], []byte{0}) {
		switch string(attr) {
		case "system.posix_acl_access", "system.posix_acl_default":
			return fmt.Errorf("%s has an ACL, remove it with: setfacl -b %s", name, name)
		}
	}
	return nil
}

// FileSystem returns the file system name of path and whether it is local.
func FileSystem(path string) (string, bool, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return "", false, fmt.Errorf("statfs %s: %w", path, err)
	}
	switch uint32(st.Type) {
	case 0x6969:
		return "nfs", false, nil
	case 0xff534d42, 0xfe534d42, 0x517b:
		return "smb", false, nil
	case 0x65735546:
		return "fuse", false, nil
	case 0x01021997:
		return "9p", false, nil
	case 0xef53:
		return "ext4", true, nil
	}
	return fmt.Sprintf("0x%x", uint32(st.Type)), true, nil
}
