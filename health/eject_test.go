package health

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

type fakeEjection struct {
	held, ejected           bool
	leaving, silent, writes atomic.Bool
	listed                  []bool
	why                     string
}

func (f *fakeEjection) Held() bool    { return f.held }
func (f *fakeEjection) Ejected() bool { return f.ejected }
func (f *fakeEjection) Kernel() (known, silent bool) {
	return f.leaving.Load(), f.silent.Load()
}
func (f *fakeEjection) Waits() bool       { return f.writes.Load() }
func (f *fakeEjection) Listed(there bool) { f.listed = append(f.listed, there) }
func (f *fakeEjection) Eject(why string)  { f.ejected, f.why = true, why }

// ejectMonitor is a monitor over simulated looks. mounts counts the mounts that
// the monitor started by itself, by either path.
type ejectMonitor struct {
	*HealthMonitor
	wish   *fakeEjection
	mounts chan struct{}
	slept  time.Duration
	awake  time.Duration // each look is 10 s after the one before
}

func newEjectMonitor(t *testing.T) *ejectMonitor {
	t.Helper()
	m := &ejectMonitor{HealthMonitor: New(Config{NFSMountPoint: "/Volumes/x", FUSEPath: "/fuse"}), wish: &fakeEjection{held: true}, mounts: make(chan struct{}, 100)}
	oldAlive, oldUp, oldSlept := isJuiceFSProcessAliveFn, nfsServerUpFn, sleptSoFar
	oldAwake, oldWait := awakeSoFar, goodbyeWait
	m.awake, goodbyeWait = time.Hour, 0
	awakeSoFar = func() time.Duration { return m.awake }
	isJuiceFSProcessAliveFn = func(string) bool { return true }
	nfsServerUpFn = func(string) bool { return true }
	sleptSoFar = func() time.Duration { return m.slept }
	t.Cleanup(func() {
		isJuiceFSProcessAliveFn, nfsServerUpFn, sleptSoFar = oldAlive, oldUp, oldSlept
		awakeSoFar, goodbyeWait = oldAwake, oldWait
	})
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

// standStill: this process does not run, and the Mac does not sleep.
func (m *ejectMonitor) standStill(d time.Duration) { m.awake += d }

func (m *ejectMonitor) look(st ComponentStatus) {
	m.awake += 10 * time.Second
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

		{"a slow look, then a forced eject", func(m *ejectMonitor) { m.well(); m.standStill(15 * time.Second) }, true},
		{"Finder's eject while the service stood still", func(m *ejectMonitor) { m.well(); m.standStill(330 * time.Second); m.NoteNFSGoodbye() }, true},
		{"the service stood still, healthy since", func(m *ejectMonitor) { m.well(); m.standStill(330 * time.Second); m.well() }, true},
		{"a mount after a long wait for the password", func(m *ejectMonitor) { m.stuck(); m.standStill(3 * time.Minute); m.NoteNFSMounted() }, true},
		{"a long list of looks that could not see", func(m *ejectMonitor) {
			m.well()
			for range 6 {
				m.look(ComponentStatus{Message: "stale: mount table unreadable", nfsObserverUnavailable: true})
			}
		}, true},

		{"Finder's eject of a volume that does not answer", func(m *ejectMonitor) { m.well(); m.stuck(); m.NoteNFSEjectAsked(); m.stuck() }, true},
		{"Finder's eject, then the kernel gives the volume up", func(m *ejectMonitor) {
			m.stuck()
			m.NoteNFSEjectAsked()
			m.wish.leaving.Store(true)
			m.gone()
			m.standStill(330 * time.Second)
			m.wish.leaving.Store(false)
		}, true},
		{"Finder's eject of a stuck volume was refused, and macOS drops it later", func(m *ejectMonitor) {
			m.NoteNFSEjectAsked()
			m.presence.asked = time.Now().Add(-ejectNoticeAge)
			m.stuck()
		}, false},

		{"umount of a volume whose server is silent", func(m *ejectMonitor) { m.wish.silent.Store(true); m.well(); m.NoteNFSGoodbye() }, true},
		{"the server was silent, healthy since", func(m *ejectMonitor) {
			m.wish.silent.Store(true)
			m.well()
			m.wish.silent.Store(false)
			m.well()
		}, true},
		{"umount of a volume while a WRITE waits, seen during a stat", func(m *ejectMonitor) {
			m.well()
			m.wish.leaving.Store(true)
			m.look(ComponentStatus{Message: nfsMsgNotMounted, nfsWentSilent: true})
			m.wish.leaving.Store(false)
		}, true},
		{"Finder's eject, over during a stat", func(m *ejectMonitor) {
			m.well()
			m.NoteNFSEjectAsked()
			m.look(ComponentStatus{Message: nfsMsgNotMounted, nfsWentSilent: true})
		}, true},
		{"the server was silent, macOS answered from its cache, then dropped it", func(m *ejectMonitor) {
			m.well()
			m.wish.silent.Store(true)
			m.well()
		}, false},
		{"macOS gives it up during the first stat without an answer", func(m *ejectMonitor) {
			m.well()
			m.look(ComponentStatus{Message: nfsMsgNotMounted, nfsWentSilent: true})
		}, false},

		{"the service stood still", func(m *ejectMonitor) { m.well(); m.standStill(330 * time.Second) }, false},
		{"the service stood still, then an unreadable list of mounts", func(m *ejectMonitor) {
			m.well()
			m.standStill(330 * time.Second)
			m.look(ComponentStatus{Message: "stale: mount table unreadable", nfsObserverUnavailable: true})
		}, false},
		{"the service stood still inside a look that had seen the volume", func(m *ejectMonitor) {
			m.well()
			began := m.awake + 10*time.Second
			m.standStill(330 * time.Second)
			m.look(ComponentStatus{Healthy: true, began: began})
		}, false},
		{"the service stood still inside the look that finds no volume", func(m *ejectMonitor) {
			m.well()
			began := m.awake + 10*time.Second
			m.standStill(330 * time.Second)
			m.look(ComponentStatus{Message: nfsMsgNotMounted, began: began})
		}, false},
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

// The service goes on, and looks before it has read the goodbye in its socket.
func TestTheFirstLookAfterAStandstillWaitsForTheGoodbye(t *testing.T) {
	m := newEjectMonitor(t)
	goodbyeWait = 300 * time.Millisecond
	m.well()
	m.standStill(330 * time.Second)
	time.AfterFunc(50*time.Millisecond, m.NoteNFSGoodbye)
	if m.mountsAgain() || !m.wish.ejected {
		t.Fatalf("an eject was undone: ejected=%v", m.wish.ejected)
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
		{"the service stood still", func(m *ejectMonitor) { m.well(); m.standStill(330 * time.Second) },
			[]string{"nobody ejected it", "service stood still", `"stood_still":"5m40s"`, `"goodbye":"no"`}},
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

// Each look tells whether the mount is in the list: a WRITE that waits for room
// holds the unmount that has just taken it out. Without a mount of ours, or in a
// look that could not see the list, nothing is said.
func TestTheEjectionHearsWhetherTheMountIsListed(t *testing.T) {
	m := newEjectMonitor(t)
	m.well()
	m.gone()
	m.stuck()
	m.look(ComponentStatus{nfsObserverUnavailable: true})
	m.wish.held, m.wish.ejected = false, false
	m.gone()
	if want := []bool{true, false, true}; !slices.Equal(m.wish.listed, want) {
		t.Fatalf("heard %v, want %v", m.wish.listed, want)
	}
}

// The unmount runs and can still be refused: no decision, and no mount over it.
func TestAnUnmountThatRunsIsNoEjectYet(t *testing.T) {
	m := newEjectMonitor(t)
	m.well()
	m.wish.leaving.Store(true)
	if m.mountsAgain() || m.wish.ejected {
		t.Fatalf("ejected=%v, or mounted over the unmount", m.wish.ejected)
	}
	if want := []bool{true, false}; !slices.Equal(m.wish.listed[:2], want) {
		t.Fatalf("a WRITE holds the unmount: %v", m.wish.listed)
	}
	m.wish.leaving.Store(false)
	m.well() // macOS has refused it
	if m.wish.ejected || !m.wish.listed[len(m.wish.listed)-1] {
		t.Fatalf("after the refusal: ejected=%v %v", m.wish.ejected, m.wish.listed)
	}
}

// Between macOS's question and the unmount the mount is still in the list. A look in
// that time must not let WRITEs wait again.
func TestALookAfterTheQuestionLetsNoWriteWait(t *testing.T) {
	m := newEjectMonitor(t)
	m.well()
	m.NoteNFSEjectAsked()
	m.well()
	if want := []bool{true}; !slices.Equal(m.wish.listed, want) {
		t.Fatalf("%v, want %v", m.wish.listed, want)
	}
	m.presence.asked = time.Now().Add(-ejectNoticeAge) // another program objected
	m.well()
	if want := []bool{true, true}; !slices.Equal(m.wish.listed, want) {
		t.Fatalf("%v, want %v", m.wish.listed, want)
	}
}

// umount(8) asks nobody. While a WRITE waits, the list is looked at more often.
func TestAnUnmountThatAskedNobodyIsSeenSoon(t *testing.T) {
	m := newEjectMonitor(t)
	oldLooks, oldListed := unmountLooks, nfsListed
	t.Cleanup(func() { unmountLooks, nfsListed = oldLooks, oldListed })
	unmountLooks = time.Millisecond
	var looks atomic.Int32
	var there atomic.Bool
	there.Store(true)
	nfsListed = func(string, time.Duration) (bool, error) { looks.Add(1); return there.Load(), nil }
	heard := make(chan bool, 100)
	m.SetNFSEjection(tellingEjection{m.wish, heard})
	run := func(until func() bool) {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { m.watchForUnmount(ctx); close(done) }()
		for end := time.Now().Add(10 * time.Second); !until() && time.Now().Before(end); {
			time.Sleep(time.Millisecond)
		}
		cancel()
		<-done
		if !until() {
			t.Fatal("not seen")
		}
	}
	begin := time.Now()
	run(func() bool { return time.Since(begin) > 30*time.Millisecond })
	if looks.Load() != 0 {
		t.Fatal("it looks although no WRITE waits")
	}
	m.wish.writes.Store(true)
	run(func() bool { return looks.Load() > 3 })
	if len(heard) != 0 {
		t.Fatal("the WRITEs of a volume that is there were ended")
	}
	there.Store(false)
	run(func() bool { return len(heard) > 0 })
	if <-heard {
		t.Fatal("listed")
	}
}

type tellingEjection struct {
	*fakeEjection
	heard chan bool
}

func (f tellingEjection) Listed(there bool) {
	select {
	case f.heard <- there:
	default:
	}
}

// A second mount of the export says goodbye too. When ours is found alive after it, nobody
// has ejected ours, and a goodbye that comes later counts again.
func TestAGoodbyeOfAnotherMountIsForgotten(t *testing.T) {
	m := newEjectMonitor(t)
	m.NoteNFSMounted()
	m.well()
	m.NoteNFSGoodbye()
	heard := time.Now()
	m.ForgetNFSGoodbye(heard)
	if m.NFSSaidGoodbye() {
		t.Error("it still counts")
	}
	m.NoteNFSGoodbye()
	m.ForgetNFSGoodbye(heard)
	if !m.NFSSaidGoodbye() {
		t.Error("the later one was forgotten too")
	}
}

// The goodbye is of the mount that is there, or was last.
func TestTheGoodbyeEndsWithTheNextMount(t *testing.T) {
	m := newEjectMonitor(t)
	if m.NFSSaidGoodbye() {
		t.Error("before any")
	}
	m.well()
	m.NoteNFSGoodbye()
	if !m.NFSSaidGoodbye() {
		t.Error("not heard")
	}
	m.NoteNFSMounted()
	if m.NFSSaidGoodbye() {
		t.Error("it outlives the next mount")
	}
}
