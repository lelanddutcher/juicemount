package enginehost

import (
	"bufio"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Each launch of a direct helper asks for the settings of that moment and
// starts the helper with them, a restart after a crash too. The hook that makes
// the cache policy known runs once per helper that answered.
func TestDirectRestartGetsNewSettings(t *testing.T) {
	argv := filepath.Join(t.TempDir(), "argv")
	rec := &recorder{}
	cfg := fakeConfig("direct-rw", rec.add)
	cfg.Env = append(cfg.Env, "JM_ENGINEHOST_ARGV="+argv)
	cfg.SocketBase = shortTestSocketBase(t)
	prepared, admitted := make(chan int, 8), make(chan int, 8)
	n := 0 // only the start and then the run loop call Prepare, one after the other
	cfg.Prepare = func(c *Config) (func(), error) {
		n++
		me := n
		c.CacheSizeMB = 100 * me
		prepared <- me
		return func() { admitted <- me }, nil
	}
	s, err := StartDirect(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Stop() })
	next := func(what string, ch chan int, want int) {
		t.Helper()
		select {
		case got := <-ch:
			if got != want {
				t.Fatalf("%s %d, want %d", what, got, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("no %s %d", what, want)
		}
	}
	for i := 1; i <= 2; i++ {
		next("settings step", prepared, i)
		next("helper-answered step", admitted, i)
		rec.waitFor(t, EventReady, i, 10*time.Second)
		if i == 1 {
			_ = syscall.Kill(s.Status().PID, syscall.SIGKILL)
		}
	}
	b, err := os.ReadFile(argv)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], "--cache-size 100") || !strings.Contains(lines[1], "--cache-size 200") {
		t.Fatalf("the helpers were started with:\n%s", b)
	}
	if len(prepared) != 0 || len(admitted) != 0 {
		t.Fatalf("%d more settings steps, %d more helper-answered steps", len(prepared), len(admitted))
	}
}

// Settings that no helper accepts end the start with the reason.
func TestStartDirectReturnsSettingsError(t *testing.T) {
	for name, prepare := range map[string]func(*Config) (func(), error){
		"in [0, 1)":          func(c *Config) (func(), error) { c.FreeSpaceRatio = "1.592579"; return nil, nil },
		"no size for a test": func(*Config) (func(), error) { return nil, errors.New("no size for a test") },
	} {
		rec := &recorder{}
		cfg := fakeConfig("direct-rw", rec.add)
		cfg.SocketBase, cfg.Prepare = shortTestSocketBase(t), prepare
		s, err := StartDirect(cfg)
		if s != nil {
			s.Stop()
		}
		if err == nil || !strings.Contains(err.Error(), name) || rec.count(EventLaunch) != 0 {
			t.Errorf("StartDirect = %v, %v with %d launches; want an error with %q and none", s, err, rec.count(EventLaunch), name)
		}
	}
}

// The app is killed and starts again at once. Its old helper still sends the
// writes it holds; a new helper that served in that time would confirm saves
// that the old one then overwrites. So the new helper starts after the old one
// is gone.
func TestDirectHelperWaitsForHelperOfKilledApp(t *testing.T) {
	base := shortTestSocketBase(t)
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = []string{"JM_ENGINEHOST_APP=1", "JM_ENGINEHOST_APPDIRECT=1", "JM_ENGINEHOST_SOCKBASE=" + base, "PATH=" + os.Getenv("PATH")}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	old := 0
	for sc := bufio.NewScanner(out); old == 0 && sc.Scan(); { // log lines come first
		old, _ = strconv.Atoi(strings.TrimSpace(sc.Text()))
	}
	if old == 0 || !alive(old) {
		t.Fatalf("helper pid %d", old)
	}

	// A helper whose app lives is not replaced, and the reason is named.
	impatient := fakeConfig("direct-rw", nil)
	impatient.SocketBase, impatient.PredecessorWait = base, 100*time.Millisecond
	first, err := StartDirect(impatient)
	if err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(10 * time.Second); !strings.Contains(first.Status().LastError, "earlier engine helper"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("a second helper beside a living one: %+v", first.Status())
		}
	}
	first.Stop()

	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	rec, aliveAtLaunch := &recorder{}, make(chan bool, 1)
	cfg := fakeConfig("direct-rw", func(e Event) {
		if e.Kind == EventLaunch {
			select {
			case aliveAtLaunch <- alive(old):
			default:
			}
		}
		rec.add(e)
	})
	cfg.SocketBase = base
	s, err := StartDirect(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Stop() })
	waitReady(t, s, 20*time.Second)
	if <-aliveAtLaunch {
		t.Fatal("the new helper started while the old one lived")
	}
	if rec.count(EventPredecessor) != 1 {
		t.Fatalf("%d predecessor events, want 1", rec.count(EventPredecessor))
	}
}

// A stop does not wait for the helper of a killed app.
func TestStopEndsWaitForPredecessor(t *testing.T) {
	base := shortTestSocketBase(t)
	f, err := os.OpenFile(filepath.Join(base, helperLockName), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	cfg := fakeConfig("direct-rw", rec.add)
	cfg.SocketBase = base
	s, err := StartDirect(cfg)
	if err != nil {
		t.Fatal(err)
	}
	rec.waitFor(t, EventPredecessor, 1, 10*time.Second)
	if _, took := s.Stop(); took > 2*time.Second {
		t.Fatalf("the stop took %s", took)
	}
	if _, err := s.WaitReady(context.Background()); !errors.Is(err, ErrStopped) || rec.count(EventLaunch) != 0 {
		t.Fatalf("after the stop: %v, %d launches", err, rec.count(EventLaunch))
	}
}
