//go:build darwin && cgo

package nfscustody

import (
	"errors"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

// Only the unmount for a dead server is forced: a forced one drops the writes
// that the Mac still holds.
func TestOnlyTheDeadServersUnmountIsForced(t *testing.T) {
	f, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r := &nativeRoot{fd: int(f.Fd())}
	if err := unix.Fstatfs(r.fd, &r.before); err != nil {
		t.Fatal(err)
	}
	old, calls := funmount, []bool{}
	defer func() { funmount = old }()
	refusal := errors.New("refused")
	funmount = func(fd int, force bool) error {
		if fd != r.fd {
			t.Errorf("unmount of descriptor %d", fd)
		}
		calls = append(calls, force)
		return refusal
	}
	if err := r.Detach(); !errors.Is(err, refusal) {
		t.Error(err)
	}
	if err := r.DetachDead(); !errors.Is(err, refusal) {
		t.Error(err)
	}
	if len(calls) != 2 || calls[0] || !calls[1] {
		t.Fatalf("forced: %v, want [false true]", calls)
	}
	r.before.Fsid.Val[0]++ // another mount is under the descriptor
	if r.DetachDead() == nil || len(calls) != 2 {
		t.Fatal("another mount was forced off")
	}
}
