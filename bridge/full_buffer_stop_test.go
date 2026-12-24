//go:build !serviceclient

package main

import (
	"errors"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// fullMac is a simulated Mac with the volume on, the server away, and no room in
// the local buffer.
type fullMac struct {
	*stuckMac
	spool *jmnfs.SpoolStore
	entry *jmnfs.SpoolEntry
}

func newFullMac(t *testing.T) *fullMac {
	t.Helper()
	shortStopLimits(t, 2*time.Second)
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(false) })
	m := newSimMac(t)
	if got := m.launch(); got != "started" || !m.mounted() {
		t.Fatalf("launch: %q", got)
	}
	globalMu.Lock()
	store := globalStore
	globalMu.Unlock()
	spool, err := jmnfs.NewSpoolStore(t.TempDir(), 1, metadata.NewSpoolStore(store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	entry, err := spool.OpenWrite("/big.mov")
	if err != nil {
		t.Fatal(err)
	}
	globalMu.Lock()
	globalSpool = spool
	globalMu.Unlock()
	t.Cleanup(func() {
		spool.Stop()
		globalMu.Lock()
		globalSpool = nil
		globalMu.Unlock()
	})
	return &fullMac{stuckMac: &stuckMac{simMac: m}, spool: spool, entry: entry}
}

// write sends a WRITE that finds no room, and waits until it waits.
func (m *fullMac) write() chan error {
	m.t.Helper()
	answer := make(chan error, 1)
	go func() { _, err := m.entry.WriteAt(make([]byte, 10), 0); answer <- err }()
	for end := time.Now().Add(10 * time.Second); m.spool.StallWaiters() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			m.t.Fatal("the WRITE does not wait")
		}
	}
	return answer
}

// macOS ends the unmount only when the WRITE has its answer.
func TestAStopWithAFullBufferEndsAtTheFirstPress(t *testing.T) {
	for method, ints := range map[string][]int{"shutdown-forced": nil, "quit": {1}, "stop-mount": nil} {
		t.Run(method, func(t *testing.T) {
			m := newFullMac(t)
			answer := m.write()
			held := false
			m.duringStop = func() {
				select {
				case err := <-answer:
					if !errors.Is(err, jmnfs.ErrVolumeEnds) {
						t.Errorf("the program gets %v", err)
					}
				case <-time.After(10 * time.Second):
					held = true
				}
			}
			began := time.Now()
			if r := m.call(method, ints...); r.Int != 1 || held || m.mounted() {
				t.Fatalf("%+v, the WRITE held the unmount: %v", r, held)
			}
			if took := time.Since(began); took > 5*time.Second {
				t.Fatalf("took %v", took)
			}
		})
	}
}

// macOS refuses the unmount. The volume goes on, and WRITEs wait for room again.
func TestAWriteWaitsAgainAfterARefusedStop(t *testing.T) {
	m := newFullMac(t)
	m.fileOpen = true
	if r := m.call("shutdown-forced"); r.Int != 0 || lastShutdownOutcome().Reason != shutdownReasonVolumeKept {
		t.Fatalf("%+v %+v", r, lastShutdownOutcome())
	}
	answer := m.write()
	select {
	case err := <-answer:
		t.Fatalf("the WRITE does not wait: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
}

// An eject in Finder has no Stop. The health monitor sees that the mount has left
// the list. A mount that is there again lets WRITEs wait again, but not during a Stop.
func TestAnEjectEndsTheWaitForRoom(t *testing.T) {
	m := newFullMac(t)
	answer := m.write()
	e := volumeEjection{flights: globalMountFlights}
	e.Listed(false)
	select {
	case err := <-answer:
		if !errors.Is(err, jmnfs.ErrVolumeEnds) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the WRITE holds the eject")
	}
	e.Listed(true)
	answer = m.write()
	m.spool.EndWaits(jmnfs.WaitsEndedByStop)
	<-answer
	e.Listed(true)
	go func() { _, err := m.entry.WriteAt(make([]byte, 10), 0); answer <- err }()
	select {
	case err := <-answer:
		if !errors.Is(err, jmnfs.ErrVolumeEnds) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a look of the monitor during a Stop lets WRITEs wait")
	}
	// Mount Now after it: the volume is wanted again.
	m.unmount()
	globalMu.Lock()
	globalNFSController, globalMountPath = nil, ""
	globalMu.Unlock()
	if err := m.mountNow(); err != nil {
		t.Fatal(err)
	}
	m.write()
}

// The mount has left the list, but the unmount call has not come back: the Stop is
// not complete, and the server goes on answering. The service finishes the Stop.
// When macOS refuses the unmount after all, the volume is on as before.
func TestAStopIsNotCompleteWhileTheUnmountRuns(t *testing.T) {
	for name, refused := range map[string]bool{"it ends": false, "macOS refuses it at last": true} {
		t.Run(name, func(t *testing.T) {
			m := newFullMac(t)
			before, err := readServingDesired()
			if err != nil {
				t.Fatal(err)
			}
			row := append([]mounttable.MountEntry{}, m.mounts...)
			m.unmountRuns = true
			if r := m.call("shutdown-forced"); r.Int != 0 || lastShutdownOutcome().Complete || !stopUnderWay() {
				t.Fatalf("%+v %+v under way=%v", r, lastShutdownOutcome(), stopUnderWay())
			}
			globalMu.Lock()
			serves := globalServer != nil && !globalStopPending
			globalMu.Unlock()
			if !serves {
				t.Fatal("the server has ended below an unmount that needs it")
			}
			if m.call("shutdown-forced").Int != 0 {
				t.Fatal("the second press says complete")
			}
			globalLifecycleMu.Lock()
			m.unmountRuns, m.fileOpen = false, refused
			if refused {
				m.mounts = row
			}
			globalLifecycleMu.Unlock()
			m.service()
			if !refused {
				m.finished()
				return
			}
			for end := time.Now().Add(10 * time.Second); stopUnderWay() || unfinishedStop.Load(); time.Sleep(5 * time.Millisecond) {
				if time.Now().After(end) {
					t.Fatal("the stop goes on for ever")
				}
			}
			m.whole()
			if now, err := readServingDesired(); err != nil || now.Desired != "running" || now.Revision != before.Revision {
				t.Fatalf("%v, the record says %q", err, now.Desired)
			}
		})
	}
}
