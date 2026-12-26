package nfs

import (
	"os"
	"runtime"
	"syscall"
	"unsafe"
)

const (
	fPunchHole = 99 // F_PUNCHHOLE of <sys/fcntl.h>
	seekHole   = 3  // SEEK_HOLE and SEEK_DATA of <sys/unistd.h>: not the numbers of Linux
	seekData   = 4
)

// fpunchhole is fpunchhole_t of <sys/fcntl.h>.
type fpunchhole struct {
	flags    uint32
	reserved uint32
	offset   int64
	length   int64
}

// punchHoleOS frees blocks. Measured on APFS: 256 MiB freed gives 256 MiB of disk back,
// the length of the file stays, and the range reads as zeros without an error.
func punchHoleOS(f *os.File, off, length int64) error {
	arg := fpunchhole{offset: off, length: length}
	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), fPunchHole, uintptr(unsafe.Pointer(&arg)))
	runtime.KeepAlive(f)
	if errno != 0 {
		return errno
	}
	return nil
}
