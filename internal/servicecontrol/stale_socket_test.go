package servicecontrol

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// leftover makes the socket of a process that has ended, and its lock file.
func leftover(t *testing.T, lock string) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "sc") // a socket path must stay short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	if dir, err = filepath.EvalSymlinks(dir); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "o.sock")
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	l.SetUnlinkOnClose(false)
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	l.Close()
	if err := os.WriteFile(path+".lock", []byte(lock), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func slowDial(t *testing.T, limit time.Duration, answers ...error) *int {
	t.Helper()
	asked := 0
	oldDial, oldLimit := dialStale, staleAskLimit
	t.Cleanup(func() { dialStale, staleAskLimit = oldDial, oldLimit })
	staleAskLimit = limit
	dialStale = func(string, time.Duration) (net.Conn, error) {
		asked++
		err := answers[min(asked, len(answers))-1]
		if err == nil {
			a, b := net.Pipe()
			b.Close()
			return a, nil
		}
		return nil, &net.OpError{Op: "dial", Net: "unix", Err: err}
	}
	return &asked
}

// After a restart of the Mac the socket of the last session is still there, and
// a question to it can take longer than its limit.
func TestAStaleSocketOnASlowMac(t *testing.T) {
	late := os.ErrDeadlineExceeded
	for name, tc := range map[string]struct {
		answers []error
		asked   int
		wrong   string
	}{
		"refused at once":            {[]error{syscall.ECONNREFUSED}, 1, ""},
		"refused after some seconds": {[]error{late, late, late, syscall.ECONNREFUSED}, 4, ""},
		"somebody listens":           {[]error{late, late, nil}, 3, "still responsive"},
		"never an answer":            {[]error{late}, 0, "occupancy unknown"},
		"another error":              {[]error{syscall.EACCES}, 1, "occupancy unknown"},
	} {
		t.Run(name, func(t *testing.T) {
			path := leftover(t, "")
			asked := slowDial(t, 400*time.Millisecond, tc.answers...)
			s, err := Listen(path)
			if err == nil {
				defer s.Close()
			}
			if (err == nil) != (tc.wrong == "") || err != nil && !strings.Contains(err.Error(), tc.wrong) {
				t.Fatalf("err=%v", err)
			}
			if tc.asked != 0 && *asked != tc.asked || tc.asked == 0 && *asked < 3 {
				t.Fatalf("asked %d times", *asked)
			}
			if _, statErr := os.Lstat(path); statErr != nil {
				t.Fatal("no socket: ", statErr)
			}
		})
	}
}

// A socket of an earlier boot has no listener, also when the one question to it
// gets no answer in time. Only the lock file's own word counts: a lock file that
// was lost, or that an older version wrote, says nothing.
func TestASocketOfAnEarlierBootIsStale(t *testing.T) {
	old := bootID
	t.Cleanup(func() { bootID = old })
	now := "boot-2"
	bootID = func() string { return now }
	for name, tc := range map[string]struct {
		lock, boot string
		stale      bool
	}{
		"an earlier boot":  {"boot-1\n", "boot-2", true},
		"this boot":        {"boot-2\n", "boot-2", false},
		"an older version": {"", "boot-2", false},
		"an unknown boot":  {"boot-1\n", "", false},
	} {
		t.Run(name, func(t *testing.T) {
			now = tc.boot
			path := leftover(t, tc.lock)
			asked := slowDial(t, 0, os.ErrDeadlineExceeded)
			s, err := Listen(path)
			if err == nil {
				defer s.Close()
			}
			if (err == nil) != tc.stale || *asked != 1 {
				t.Fatalf("err=%v asked=%d", err, *asked)
			}
			if b, _ := os.ReadFile(path + ".lock"); tc.stale && string(b) != tc.boot+"\n" || !tc.stale && string(b) != tc.lock {
				t.Fatalf("the lock file says %q", b)
			}
		})
	}
	if old() == "" {
		t.Fatal("the boot of this computer is not known")
	}
}

// Somebody restores the folder from a backup while JuiceMount runs. The lock file
// is another one now, and names an earlier boot. The socket is still the living one.
func TestALivingListenerKeepsItsSocketBesideAnOlderLockFile(t *testing.T) {
	path := leftover(t, "")
	first, err := Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	go first.Serve(func(Request) Response { return Response{Version: ProtocolVersion, Text: "first"} })
	for name, text := range map[string]string{"empty": "", "an earlier boot": "boot-1\n"} {
		if err := os.WriteFile(path+".new", []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".new", path+".lock"); err != nil {
			t.Fatal(err)
		}
		if second, err := Listen(path); err == nil {
			second.Close()
			t.Fatalf("%s: two listeners", name)
		} else if !errors.Is(err, errResponsive) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if r, err := Call(ctx, path, Request{Version: ProtocolVersion, Method: "x"}); err != nil || r.Text != "first" {
		t.Fatalf("the first listener: %+v %v", r, err)
	}
}
