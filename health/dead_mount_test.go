package health

import (
	"context"
	"errors"
	"testing"
	"time"
)

// deadVolume is what the kernel says, and what the bridge does.
type deadVolume struct {
	id       string
	dead     bool
	err      error // the kernel cannot be asked
	refuses  error // the replacement fails
	asked    int
	replaced []string
}

func (d *deadVolume) Dead(context.Context) (string, bool, error) {
	d.asked++
	return d.id, d.dead, d.err
}
func (d *deadVolume) Replace(_ context.Context, id string) error {
	d.replaced = append(d.replaced, id)
	return d.refuses
}

func newDeadMonitor(t *testing.T) (*ejectMonitor, *deadVolume) {
	m := newEjectMonitor(t)
	d := &deadVolume{id: "first", dead: true}
	m.SetDeadNFSMount(d)
	return m, d
}

func (m *ejectMonitor) enxio() { m.look(ComponentStatus{Message: "stale: device not configured"}) }

// The run of 2026-12-24: the service stood still for 13 minutes, macOS gave the
// volume up and left it in the list. The storage engine is alive.
func TestAVolumeThatMacOSGaveUpIsReplaced(t *testing.T) {
	for name, look := range map[string]func(*ejectMonitor){"error": (*ejectMonitor).enxio, "no answer": (*ejectMonitor).stuck} {
		t.Run(name, func(t *testing.T) {
			m, d := newDeadMonitor(t)
			m.well()
			m.standStill(13 * time.Minute)
			look(m)
			if len(d.replaced) != 0 {
				t.Fatal("one look must not be enough")
			}
			if got := overlayNFSRecovery(ComponentStatus{Message: "stale: x"}, m.nfsRecovery).Message; got != NFSGivenUpMessage {
				t.Fatalf("the menu gets %q", got)
			}
			look(m)
			if len(d.replaced) != 1 || d.replaced[0] != "first" || m.nfsRecovery != NFSRecoveryNone {
				t.Fatalf("after two looks: %v, state %q", d.replaced, m.nfsRecovery)
			}
			if m.wish.ejected {
				t.Fatal("it counts as an eject")
			}
		})
	}
}

// Everything that must leave the volume alone. The error is the same as that of a
// dead mount: our own server gives it for a file that is not here offline.
func TestAnErrorAloneNeverTakesTheVolumeDown(t *testing.T) {
	for name, steps := range map[string]func(*ejectMonitor, *deadVolume){
		"the kernel calls it alive":  func(m *ejectMonitor, d *deadVolume) { d.dead = false },
		"the kernel cannot be asked": func(m *ejectMonitor, d *deadVolume) { d.err = errors.New("timeout") },
		"no identity":                func(m *ejectMonitor, d *deadVolume) { d.id = "" },
		"a Stop is under way":        func(m *ejectMonitor, d *deadVolume) { m.PauseNFSRemounts() },
	} {
		t.Run(name, func(t *testing.T) {
			m, d := newDeadMonitor(t)
			m.well()
			steps(m, d)
			for range 2 * NFSStaleHardRemountThreshold {
				m.enxio()
			}
			if len(d.replaced) != 0 {
				t.Fatalf("replaced %v", d.replaced)
			}
			select {
			case <-m.mounts:
				t.Fatal("mounted over a volume that is there")
			default:
			}
		})
	}
}

// Two looks in a row, at the same mount.
func TestTwoLooksInARowMustFindTheSameMountDead(t *testing.T) {
	for name, between := range map[string]func(*ejectMonitor, *deadVolume){
		"it answered":        func(m *ejectMonitor, d *deadVolume) { m.well() },
		"it was gone":        func(m *ejectMonitor, d *deadVolume) { m.wish.held = false; m.gone() },
		"alive in between":   func(m *ejectMonitor, d *deadVolume) { d.dead = false; m.enxio(); d.dead = true },
		"unknown in between": func(m *ejectMonitor, d *deadVolume) { d.err = errors.New("x"); m.enxio(); d.err = nil },
		"another mount":      func(m *ejectMonitor, d *deadVolume) { d.id = "second" },
	} {
		t.Run(name, func(t *testing.T) {
			m, d := newDeadMonitor(t)
			m.enxio()
			between(m, d)
			m.enxio()
			if len(d.replaced) != 0 {
				t.Fatalf("replaced %v after one look at it", d.replaced)
			}
			m.enxio()
			if len(d.replaced) != 1 || d.replaced[0] != d.id {
				t.Fatalf("replaced %v", d.replaced)
			}
		})
	}
}

// A healthy volume costs no question at all.
func TestAHealthyVolumeAsksTheKernelNothing(t *testing.T) {
	m, d := newDeadMonitor(t)
	for range 5 {
		m.well()
	}
	m.look(ComponentStatus{Message: "stale: mount table unreadable", nfsObserverUnavailable: true})
	if d.asked != 0 {
		t.Fatalf("asked %d times", d.asked)
	}
}

// A replacement that fails is tried again, not at every look. The next mount can
// die right after it, and does not wait for the first one's pause.
func TestADeadVolumeIsTriedAgainAndTheNextOneAtOnce(t *testing.T) {
	m, d := newDeadMonitor(t)
	d.refuses = errors.New("the helper refused")
	for range 5 {
		m.enxio()
	}
	if len(d.replaced) != 1 || m.nfsRecovery != NFSRecoveryGivenUp {
		t.Fatalf("%v, state %q", d.replaced, m.nfsRecovery)
	}
	m.dead.tried = m.dead.tried.Add(-NFSRemountCooldown)
	d.refuses = nil
	m.enxio()
	if len(d.replaced) != 2 {
		t.Fatalf("not tried again: %v", d.replaced)
	}
	d.id = "second"
	m.enxio()
	m.enxio()
	if len(d.replaced) != 3 || d.replaced[2] != "second" {
		t.Fatalf("the second dead volume in a row: %v", d.replaced)
	}
}

// The old mount is away and the new one failed: that is no eject.
func TestADeadVolumeWhoseNewMountFailsComesBack(t *testing.T) {
	m, d := newDeadMonitor(t)
	d.refuses = errors.New("mount_nfs failed")
	m.well()
	m.standStill(13 * time.Minute)
	m.enxio()
	m.enxio()
	m.presence.answered = true // and nothing else would excuse it
	m.presence.stood = 0
	if !m.mountsAgain() || m.wish.ejected {
		t.Fatalf("ejected=%v (%s)", m.wish.ejected, m.wish.why)
	}
}

// Somebody ejects the dead volume first. macOS sends no goodbye for a dead mount,
// so this looks like a drop: it comes back once, and its next eject holds.
func TestAnEjectOfADeadVolume(t *testing.T) {
	m, d := newDeadMonitor(t)
	m.well()
	m.enxio()
	back := false
	for look := 0; look < 2*NFSStaleHardRemountThreshold && !back; look++ {
		m.gone() // not once more after it is back: that would start another mount
		select {
		case <-m.mounts:
			back = true
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !back || m.wish.ejected || len(d.replaced) != 0 {
		t.Fatalf("back=%v ejected=%v replaced=%v", back, m.wish.ejected, d.replaced)
	}
	m.well()
	m.NoteNFSGoodbye()
	if m.mountsAgain() || !m.wish.ejected {
		t.Fatal("the second eject did not hold")
	}
}

// JuiceFS has ended as well, so the older recovery for a stale mount could act
// too. A dead mount goes to one recovery only.
func TestADeadVolumeGoesToOneRecoveryOnly(t *testing.T) {
	m, d := newDeadMonitor(t)
	old := &countingRetirer{}
	m.SetStaleMountRetirer(old)
	m.SetJuiceFSLiveness(func() (bool, bool) { return false, true })
	d.refuses = errors.New("the helper refused")
	for range 2 * NFSStaleHardRemountThreshold {
		m.enxio()
	}
	if len(d.replaced) == 0 || old.calls.Load() != 0 || len(m.mounts) != 0 {
		t.Fatalf("replaced %d times, the older recovery ran %d times, %d other mounts", len(d.replaced), old.calls.Load(), len(m.mounts))
	}
	d.dead = false // the kernel takes nothing back, but another cause is the older one's
	for range NFSStaleThreshold {
		m.enxio()
	}
	if old.calls.Load() == 0 {
		t.Fatal("this test would not notice the older recovery")
	}
}
