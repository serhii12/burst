package fsx

import (
	"encoding/binary"
	"fmt"
	"os"
	"runtime"
	"syscall"
	"unsafe"
)

// attrList mirrors struct attrlist from <sys/attr.h>.
type attrList struct {
	bitmapCount uint16
	_           uint16
	common      uint32
	vol         uint32
	dir         uint32
	file        uint32
	fork        uint32
}

const (
	attrBitMapCount      = 5
	attrExtendedSecurity = 0x00400000 // ATTR_CMN_EXTENDED_SECURITY
	filesecEntryOffset   = 4 + 16 + 16
	filesecNoACL         = 0xffffffff
)

// checkACL refuses f when it carries an access control entry. It fails closed:
// an answer it can't read counts as an ACL.
func checkACL(f *os.File, name string) error {
	list := attrList{bitmapCount: attrBitMapCount, common: attrExtendedSecurity}
	buf := make([]byte, 16<<10)
	// SAFETY: list and buf outlive the call, and the kernel writes at most len(buf).
	_, _, errno := syscall.Syscall6(syscall.SYS_FGETATTRLIST, f.Fd(),
		uintptr(unsafe.Pointer(&list)), uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)), 0, 0)
	runtime.KeepAlive(f)
	if errno != 0 {
		return fmt.Errorf("read ACL of %s: %w", name, errno)
	}
	// Reply: u32 total length, then an attrreference {i32 offset, u32 length}
	// whose offset counts from the reference itself.
	total := binary.LittleEndian.Uint32(buf[0:4])
	if total < 12 || int(total) > len(buf) {
		return fmt.Errorf("read ACL of %s: unexpected reply", name)
	}
	off := int(int32(binary.LittleEndian.Uint32(buf[4:8]))) + 4
	size := int(binary.LittleEndian.Uint32(buf[8:12]))
	if size == 0 {
		return nil
	}
	if off < 12 || size < filesecEntryOffset+4 || off+filesecEntryOffset+4 > len(buf) {
		return fmt.Errorf("read ACL of %s: unexpected reply", name)
	}
	entries := binary.LittleEndian.Uint32(buf[off+filesecEntryOffset:])
	if entries != 0 && entries != filesecNoACL {
		return fmt.Errorf("%s has an ACL, remove it with: chmod -N %s", name, name)
	}
	return nil
}

// FileSystem returns the file system name of path and whether it is local.
func FileSystem(path string) (string, bool, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return "", false, fmt.Errorf("statfs %s: %w", path, err)
	}
	var name []byte
	for _, c := range st.Fstypename {
		if c == 0 {
			break
		}
		name = append(name, byte(c))
	}
	const mntLocal = 0x1000
	return string(name), st.Flags&mntLocal != 0, nil
}
