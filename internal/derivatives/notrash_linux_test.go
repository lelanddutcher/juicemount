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

// A file named ".control" at the top of another file system is not JuiceFS's.
func TestPlantedControlFileIsNotUsed(t *testing.T) {
	const top = "/dev/shm" // a tmpfs: its top has inode number 1, as a volume's
	var st unix.Stat_t
	if unix.Stat(top, &st) != nil || st.Ino != 1 {
		t.Skip("no tmpfs at " + top)
	}
	f, err := os.OpenFile(top+"/.control", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Skip(err)
	}
	defer os.Remove(f.Name())
	f.Close()
	dir, err := os.MkdirTemp(top, "jm-control-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	d, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if ctl := findControl(int(d.Fd()), st.Dev); ctl != "" {
		t.Errorf("used %s", ctl)
	}
	// Also when the path was remembered, for example from another mount.
	if err := jfsRemove(f.Name(), int(d.Fd()), "x"); err != errNotControl {
		t.Errorf("got %v", err)
	}
	if b, _ := os.ReadFile(f.Name()); len(b) != 0 {
		t.Errorf("a request went into it: %q", b)
	}
}
