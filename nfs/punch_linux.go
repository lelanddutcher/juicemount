package nfs

import (
	"os"

	"golang.org/x/sys/unix"
)

const seekData, seekHole = unix.SEEK_DATA, unix.SEEK_HOLE

// punchHoleOS refuses a part of a block, as APFS does. Linux would fill it with zeros.
func punchHoleOS(f *os.File, off, length int64) error {
	if off%punchBlockSize != 0 || length%punchBlockSize != 0 {
		return unix.EINVAL
	}
	return unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, off, length)
}
