package servicecontrol

import (
	"testing"

	"golang.org/x/sys/unix"
)

// A child process that is just starting holds a copy of the lock's descriptor.
// Close must free the lock all the same, or the next service cannot start.
func TestLifetimeLockIsFreeAfterClose(t *testing.T) {
	path := testPath(t)
	s, err := Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	child, err := unix.FcntlInt(s.lock.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(child)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := Listen(path)
	if err != nil {
		t.Fatalf("the next service cannot start: %v", err)
	}
	_ = next.Close()
}
