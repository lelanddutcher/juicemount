package health

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

type fakeEjection struct {
	held, ejected bool
	why           string
}

func (f *fakeEjection) Held() bool       { return f.held }
func (f *fakeEjection) Ejected() bool    { return f.ejected }
func (f *fakeEjection) Eject(why string) { f.ejected, f.why = true, why }

// ejectMonitor is a monitor over simulated looks. mounts counts the mounts that
// the monitor started by itself, by either path.
type ejectMonitor struct {
	*HealthMonitor
	wish   *fakeEjection
	mounts chan struct{}
	slept  time.Duration
}

func newEjectMonitor(t *testing.T) *ejectMonitor {
	t.Helper()
	m := &ejectMonitor{HealthMonitor: New(Config{NFSMountPoint: "/Volumes/x", FUSEPath: "/fuse"}), wish: &fakeEjection{held: true}, mounts: make(chan struct{}, 100)}
	oldAlive, oldUp, oldSlept := isJuiceFSProcessAliveFn, nfsServerUpFn, sleptSoFar
	isJuiceFSProcessAliveFn = func(string) bool { return true }
	nfsServerUpFn = func(string) bool { return true }
	sleptSoFar = func() time.Duration { return m.slept }
	t.Cleanup(func() { isJuiceFSProcessAliveFn, nfsServerUpFn, sleptSoFar = oldAlive, oldUp, oldSlept })
	m.SetNFSServerAddr("127.0.0.1:1")
	m.SetNFSEjection(m.wish)
	mount := func() error { m.mounts <- struct{}{}; return nil }
	m.EnableNFSRemount(mount)
	m.EnableNFSAbsentRemount(mount)
	return m
}

func (m *ejectMonitor) well()  { m.look(ComponentStatus{Healthy: true}) }
func (m *ejectMonitor) stuck() { m.look(ComponentStatus{Message: "unresponsive (stat timeout)"}) }
func (m *ejectMonitor) gone()  { m.look(ComponentStatus{Message: nfsMsgNotMounted}) }
func (m *ejectMonitor) look(st ComponentStatus) {
	m.routeNFSRecovery(st, true)
}

// mountsAgain: did the volume come back by itself within many looks? The legacy
// path has its own limit of 18 looks.
func (m *ejectMonitor) mountsAgain() bool {
	for range 2 * NFSStaleHardRemountThreshold {
		m.gone()
	}
	select {
	case <-m.mounts:
		return true
	case <-time.After(50 * time.Millisecond):
		return false
	}
}

// Every way the volume can go away while the service runs.
func TestAnEjectIsRespectedAndADroppedMountComesBack(t *testing.T) {
	for _, tc := range []struct {
		name  string
		steps func(*ejectMonitor)
		eject bool
	}{
		{"Finder's eject", func(m *ejectMonitor) { m.well(); m.NoteNFSGoodbye() }, true},
		{"Finder's eject, seen while the mount still leaves", func(m *ejectMonitor) { m.well(); m.NoteNFSGoodbye(); m.well(); m.slept += time.Hour }, true},
		{"a forced eject of a healthy volume", func(m *ejectMonitor) { m.well() }, true},
		{"an eject right after the mount", func(m *ejectMonitor) { m.NoteNFSMounted() }, true},
		{"an eject right after a mount that replaced a dropped one", func(m *ejectMonitor) { m.stuck(); m.NoteNFSMounted() }, true},
		{"an eject, then the Mac sleeps", func(m *ejectMonitor) { m.well(); m.NoteNFSGoodbye(); m.slept += time.Hour }, true},
		{"an eject of a slow volume", func(m *ejectMonitor) { m.stuck(); m.NoteNFSGoodbye() }, true},
		{"a long sleep before, healthy since", func(m *ejectMonitor) { m.well(); m.slept += time.Hour; m.well() }, true},
		{"stuck before, healthy since", func(m *ejectMonitor) { m.stuck(); m.well() }, true},
		{"an unreadable list of mounts in between", func(m *ejectMonitor) {
			m.well()
			m.look(ComponentStatus{Message: "stale: mount table unreadable", nfsObserverUnavailable: true})
		}, true},

		{"macOS dropped it at the wake-up", func(m *ejectMonitor) { m.well(); m.slept += time.Minute }, false},
		{"it stopped answering, then macOS dropped it", func(m *ejectMonitor) { m.well(); m.stuck() }, false},
		{"a wake-up, then no answer", func(m *ejectMonitor) { m.well(); m.slept += time.Hour; m.stuck() }, false},
		{"the mount at the start failed", func(m *ejectMonitor) {}, false},
		{"JuiceMount's own step", func(m *ejectMonitor) { m.well(); m.wish.held = false }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newEjectMonitor(t)
			tc.steps(m)
			again := m.mountsAgain()
			if m.wish.ejected != tc.eject || again == tc.eject {
				t.Fatalf("ejected=%v (%s), mounted by itself=%v; want an eject: %v", m.wish.ejected, m.wish.why, again, tc.eject)
			}
			if tc.eject && m.RecoverAbsentNFSNow() == false {
				t.Fatal("the recovery after a storage fault may mount an ejected volume")
			}
		})
	}
}

type logLines struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logLines) with(text string) (out []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range strings.Split(l.b.String(), "\n") {
		if strings.Contains(line, text) {
			out = append(out, line)
		}
	}
	return out
}

// macOS may drop the mount some time after the wake-up. That counts as an eject,
// so one line must tell the two apart afterwards: how long after the wake-up,
// and whether the Mac's client said goodbye.
func TestTheLogTellsALateDropFromAnEject(t *testing.T) {
	for _, tc := range []struct {
		name  string
		steps func(*ejectMonitor)
		want  []string
	}{
		{"gone 40 s after the wake-up", func(m *ejectMonitor) {
			m.well()
			m.slept += time.Hour
			m.well()
			m.wake.noted = m.wake.noted.Add(-40 * time.Second)
			m.well()
		}, []string{"was ejected", `"goodbye":"no"`, `"since_wake":"40s"`, `"last_sleep":"1h0m0s"`, `"answered_before":true`}},
		{"Finder's eject after the wake-up", func(m *ejectMonitor) { m.well(); m.slept += time.Hour; m.well(); m.NoteNFSGoodbye() },
			[]string{"was ejected", `"goodbye":"0s ago"`, `"since_wake":"0s"`}},
		{"a forced eject, no sleep", func(m *ejectMonitor) { m.slept = time.Hour; m.well() },
			[]string{"was ejected", `"goodbye":"no"`, `"since_wake":"no sleep seen"`}},
		{"dropped at the wake-up", func(m *ejectMonitor) { m.well(); m.slept += time.Minute },
			[]string{"nobody ejected it", `"goodbye":"no"`, `"since_wake":"0s"`, `"last_sleep":"1m0s"`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var log logLines
			if err := jmlog.Init(jmlog.Config{Stderr: &log}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = jmlog.Init(jmlog.Config{}) })
			m := newEjectMonitor(t)
			tc.steps(m)
			m.mountsAgain()
			lines := log.with("ejected")
			if len(lines) != 1 {
				t.Fatalf("%d lines: %q", len(lines), lines)
			}
			for _, want := range tc.want {
				if !strings.Contains(lines[0], want) {
					t.Errorf("no %s in %s", want, lines[0])
				}
			}
		})
	}
}

// The service restarted after a crash and left an ejected volume away.
func TestARestoredEjectHolds(t *testing.T) {
	m := newEjectMonitor(t)
	m.wish.ejected, m.wish.held = true, false
	if m.mountsAgain() {
		t.Fatal("the volume came back")
	}
}

// An old goodbye belongs to an old mount.
func TestAnOldGoodbyeIsNoEject(t *testing.T) {
	m := newEjectMonitor(t)
	m.NoteNFSGoodbye()
	m.presence.goodbye = m.presence.goodbye.Add(-ejectNoticeAge)
	m.well()
	m.slept += time.Hour
	if !m.mountsAgain() || m.wish.ejected {
		t.Fatalf("ejected=%v (%s)", m.wish.ejected, m.wish.why)
	}
}

// The storage process died, the helper ends the dead mount, and the first new
// mount fails. The volume must still come back.
func TestTheEndOfADeadMountIsNoEject(t *testing.T) {
	m := newEjectMonitor(t)
	m.SetJuiceFSLiveness(func() (bool, bool) { return false, true })
	m.SetStaleMountRetirer(&countingRetirer{})
	m.well()
	m.NoteNFSGoodbye() // the helper's ordinary unmount
	for range NFSStaleThreshold {
		m.stuck()
	}
	<-m.mounts // it tried
	m.SetJuiceFSLiveness(func() (bool, bool) { return true, true })
	if !m.mountsAgain() || m.wish.ejected {
		t.Fatalf("ejected=%v (%s)", m.wish.ejected, m.wish.why)
	}
	m.well() // the new mount
	if m.presence.ownDetach {
		t.Fatal("an eject of the new mount would not count")
	}
}
