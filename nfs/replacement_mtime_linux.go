//go:build linux

package nfs

import "golang.org/x/sys/unix"

func replacementFDSetMtime(fd int, ns int64) error {
	stamp := unix.NsecToTimespec(ns)
	return unix.UtimesNanoAt(fd, "", []unix.Timespec{stamp, stamp}, unix.AT_EMPTY_PATH)
}

// dirFDSetMtimeDefault sets mtime on an open directory descriptor via
// FD-pinned utimensat(fd, "", AT_EMPTY_PATH).
func dirFDSetMtimeDefault(fd int, ns int64) error {
	stamp := unix.NsecToTimespec(ns)
	return unix.UtimesNanoAt(fd, "", []unix.Timespec{stamp, stamp}, unix.AT_EMPTY_PATH)
}

// dirFDSetMtimeFutimesDefault sets mtime on an open directory descriptor via
// futimes(2), truncating nanoseconds down to microseconds rather than using
// unix.NsecToTimeval (which adds +999 ns and rounds up, disagreeing with
// dirDateApplied and mishandling .999999001 rollover and negative timestamps).
func dirFDSetMtimeFutimesDefault(fd int, ns int64) error {
	ts := unix.NsecToTimespec(ns)
	tv := unix.Timeval{Sec: ts.Sec, Usec: ts.Nsec / 1000}
	return unix.Futimes(fd, []unix.Timeval{tv, tv})
}
