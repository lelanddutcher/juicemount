package derivatives

import (
	"os"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// A signal during a call into the mount made JuiceFS cancel the farm's remove,
// and the plain delete that followed left the file in the trash.
func TestQuietKeepsSignalsAway(t *testing.T) {
	err := quiet(func() error {
		tid := unix.Gettid()
		go func() {
			for range 10 {
				time.Sleep(5 * time.Millisecond)
				_ = unix.Tgkill(os.Getpid(), tid, unix.SIGURG)
			}
		}()
		return unix.Nanosleep(&unix.Timespec{Nsec: 100e6}, nil)
	})
	if err != nil {
		t.Fatalf("the call was interrupted: %v", err)
	}
	var now unix.Sigset_t
	if err := unix.PthreadSigmask(unix.SIG_BLOCK, nil, &now); err != nil || now.Val[0]&(1<<(unix.SIGURG-1)) != 0 {
		t.Fatalf("signals are still blocked afterwards: %v %x", err, now.Val[0])
	}
}
