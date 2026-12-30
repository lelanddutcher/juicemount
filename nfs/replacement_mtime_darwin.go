//go:build darwin

package nfs

import (
	"golang.org/x/sys/unix"
	"unsafe"
)

// fsetattrlist preserves nanoseconds on the retained descriptor. Futimes
// truncates to microseconds; a pathname timestamp update could hit a substitute.
func replacementFDSetMtime(fd int, ns int64) error {
	attrs := struct {
		BitmapCount                           uint16
		Reserved                              uint16
		Common, Volume, Directory, File, Fork uint32
	}{BitmapCount: 5, Common: unix.ATTR_CMN_MODTIME}
	stamp := unix.NsecToTimespec(ns)
	_, _, err := unix.Syscall6(unix.SYS_FSETATTRLIST, uintptr(fd), uintptr(unsafe.Pointer(&attrs)), uintptr(unsafe.Pointer(&stamp)), unsafe.Sizeof(stamp), 0, 0)
	if err != 0 {
		return err
	}
	return nil
}

// dirFDSetMtimeDefault sets mtime on an open directory descriptor using
// FD-pinned POSIX utimensat(fd, ".") rather than SYS_FSETATTRLIST, which can
// silently no-op on macFUSE directory descriptors.
func dirFDSetMtimeDefault(fd int, ns int64) error {
	stamp := unix.NsecToTimespec(ns)
	return unix.UtimesNanoAt(fd, ".", []unix.Timespec{stamp, stamp}, 0)
}

// dirFDSetMtimeFutimesDefault sets mtime on an open directory descriptor via
// futimes(2), truncating nanoseconds down to microseconds rather than using
// unix.NsecToTimeval (which adds +999 ns and rounds up, disagreeing with
// dirDateApplied and mishandling .999999001 rollover and negative timestamps).
func dirFDSetMtimeFutimesDefault(fd int, ns int64) error {
	ts := unix.NsecToTimespec(ns)
	tv := unix.Timeval{Sec: ts.Sec, Usec: int32(ts.Nsec / 1000)}
	return unix.Futimes(fd, []unix.Timeval{tv, tv})
}
