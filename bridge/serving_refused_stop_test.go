//go:build !serviceclient

package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/appisolation"
)

func servingFiles(t *testing.T, scope appisolation.Scope) (record, note string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(scope.Root, servingDesiredLeaf))
	if err != nil {
		t.Fatal(err)
	}
	reason, err := os.ReadFile(filepath.Join(scope.Root, servingStopLeaf))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return string(data), string(reason)
}

// A file is open, and macOS refuses the unmount. Every way to stop must leave
// everything as it was: the wish, its note, both remounts of the health monitor,
// the listener's restart, Mount Now and the write check.
func TestRefusedStopLeavesTheVolumeAsItWas(t *testing.T) {
	for _, stop := range []struct {
		method string
		ints   []int
	}{{"shutdown", nil}, {"shutdown-forced", nil}, {"quit", []int{1}}, {"stop-mount", nil}} {
		t.Run(stop.method, func(t *testing.T) {
			m := newSimMac(t)
			m.launch()
			scope, _, err := selectedOwnerControlScope()
			if err != nil {
				t.Fatal(err)
			}
			mon := health.New(health.Config{NFSMountPoint: m.cfg.MountPoint})
			mon.EnableNFSRemount(func() error { return nil })
			mon.EnableNFSAbsentRemount(func() error { return nil })
			globalMu.Lock()
			oldMonitor := globalMonitor
			globalMonitor = mon
			server, flights := globalServer, globalMountFlights
			globalMu.Unlock()
			oldArmed := globalNFSWriteVerifyArmed.Load()
			t.Cleanup(func() {
				disarmNFSWriteVerifier("test over", time.Second)
				globalNFSWriteVerifyArmed.Store(oldArmed)
				globalMu.Lock()
				globalMonitor = oldMonitor
				globalMu.Unlock()
			})
			if !globalNFSWriteProbeProcesses.enable(true) {
				t.Fatal("write check unavailable")
			}
			globalNFSWriteVerifyArmed.Store(true)
			record, note := servingFiles(t, scope)
			revision := boundServingNFSRevision()
			m.duringStop = func() {
				if !flights.isRetired() || globalNFSWriteVerifyArmed.Load() || mon.PauseNFSRemounts() != nil {
					t.Error("something can mount the volume while the stop unmounts it")
				}
				if !stoppedServingRevision(boundRecordRevision(t, scope)) {
					t.Error("a service that dies now would bring the volume back")
				}
			}
			for range 2 { // the second refusal must restore the same state
				m.refused(stop.method, stop.ints...)
				if r, n := servingFiles(t, scope); r != record || n != note {
					t.Fatalf("the wish changed:\n%s\n%s\nwas\n%s\n%s", r, n, record, note)
				}
				if got := boundServingNFSRevision(); got != revision {
					t.Fatalf("a remount would run under revision %d, want %d", got, revision)
				}
				if flights.isRetired() || !globalNFSWriteVerifyArmed.Load() {
					t.Fatalf("Mount Now refused=%v write check=%v", flights.isRetired(), globalNFSWriteVerifyArmed.Load())
				}
				resume := mon.PauseNFSRemounts()
				if resume == nil {
					t.Fatal("the health monitor no longer mounts a volume that macOS drops")
				}
				resume()
			}
			if err := server.Stop(); err != nil {
				t.Fatal(err)
			}
			if err := server.Start(); err != nil {
				t.Fatalf("the listener cannot start again: %v", err)
			}
			// The file is closed: the same stop now completes and lasts.
			m.duringStop = nil
			globalMu.Lock()
			globalMonitor = nil // it never ran, so its end cannot be awaited
			globalMu.Unlock()
			if r := m.call(stop.method, stop.ints...); r.Int != 1 || m.mounted() {
				t.Fatalf("after the file closed: %+v %+v mounted=%v", r, lastShutdownOutcome(), m.mounted())
			}
			if !lastShutdownOutcome().Complete {
				t.Fatalf("outcome: %+v", lastShutdownOutcome())
			}
			m.launch()
			if want := stop.method == "quit"; m.mounted() != want {
				t.Fatalf("next launch: mounted=%v want %v", m.mounted(), want)
			}
		})
	}
}

func boundRecordRevision(t *testing.T, scope appisolation.Scope) uint64 {
	t.Helper()
	r, err := readServingDesiredRecord(scope, servingDesiredLeaf)
	if err != nil {
		t.Fatal(err)
	}
	return r.Revision
}

// The administrator prompt is open, so the mount attempt does not end. The stop
// gives up, and the attempt still finishes under its own number.
func TestStopRefusedByAMountAttemptLeavesItAdmitted(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	globalMu.Lock()
	flights := globalMountFlights
	globalMu.Unlock()
	m.unmount()
	scope, _, _ := selectedOwnerControlScope()
	record, _ := servingFiles(t, scope)
	if !flights.begin() {
		t.Fatal("no attempt")
	}
	_, wish, err := recordServingStop(stopByUser)
	if err != nil {
		t.Fatal(err)
	}
	attempt := newStopAttempt(wish)
	if attempt.flights.retire(10 * time.Millisecond) {
		t.Fatal("the attempt ended")
	}
	if !attempt.refused() || flights.isRetired() {
		t.Fatal("the attempt lost its admission")
	}
	flights.end()
	if r, _ := servingFiles(t, scope); r != record {
		t.Fatalf("the wish changed: %s", r)
	}
}

// The volume is gone, but the end of the mount is not confirmed. The person
// wanted it off: nothing brings it back.
func TestIncompleteStopOfAGoneVolumeStaysStopped(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	globalMu.Lock()
	real := globalNFSController
	globalNFSController = &fakeNFSCustody{path: m.cfg.MountPoint, stop: func() error { m.unmount(); return os.ErrDeadlineExceeded }}
	globalMu.Unlock()
	if r := m.call("shutdown-forced"); r.Int != 0 || lastShutdownOutcome().Reason != shutdownReasonIncomplete {
		t.Fatalf("%+v %+v", r, lastShutdownOutcome())
	}
	scope, _, _ := selectedOwnerControlScope()
	if !stoppedServingRevision(boundRecordRevision(t, scope)) {
		t.Fatal("a volume that is off is wanted again")
	}
	globalMu.Lock()
	globalNFSController = real
	globalMu.Unlock()
	m.stop()
}

// A stop over an earlier stop: the earlier reason is there again.
func TestRefusedStopKeepsTheEarlierReason(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	scope, _, _ := selectedOwnerControlScope()
	if _, _, err := recordServingStop(stopByQuit); err != nil {
		t.Fatal(err)
	}
	record, note := servingFiles(t, scope)
	_, wish, err := recordServingStop(stopByUser)
	if err != nil {
		t.Fatal(err)
	}
	if err := wish.putBack(); err != nil {
		t.Fatal(err)
	}
	if r, n := servingFiles(t, scope); r != record || n != note {
		t.Fatalf("%s %s, was %s %s", r, n, record, note)
	}
	if err := wish.putBack(); err == nil {
		t.Fatal("put back over a record that is not this stop's")
	}
}

// A soft stop refuses a mounted volume before it changes anything.
func TestRefusedSoftStopLeavesTheWish(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	scope, _, _ := selectedOwnerControlScope()
	record, note := servingFiles(t, scope)
	if r := m.call("stop"); r.Int != 0 || !m.mounted() {
		t.Fatalf("%+v mounted=%v", r, m.mounted())
	}
	if r, n := servingFiles(t, scope); r != record || n != note {
		t.Fatalf("the wish changed: %s %s", r, n)
	}
	m.crash()
}

// The write check's own helper hangs on the volume, so the stop is refused. The
// check comes back when that helper has ended.
func TestWriteCheckComesBackAfterItsHelperEnds(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	globalMu.Lock()
	flights := globalMountFlights
	globalMu.Unlock()
	old, oldArmed := writeCheckRetry, globalNFSWriteVerifyArmed.Load()
	writeCheckRetry = 5 * time.Millisecond
	t.Cleanup(func() {
		disarmNFSWriteVerifier("test over", time.Second)
		globalNFSWriteVerifyArmed.Store(oldArmed)
		writeCheckRetry = old
	})
	p := globalNFSWriteProbeProcesses
	p.mu.Lock()
	stuck := &exec.Cmd{} // a helper that cannot be reaped yet
	p.active[stuck] = struct{}{}
	p.mu.Unlock()
	flights.retire(0)
	globalNFSWriteVerifyArmed.Store(false)
	globalLifecycleMu.Lock()
	readmitMounted(flights, m.cfg.MountPoint, true)
	globalLifecycleMu.Unlock()
	time.Sleep(20 * time.Millisecond)
	if globalNFSWriteVerifyArmed.Load() {
		t.Fatal("armed while its helper still runs")
	}
	p.mu.Lock()
	delete(p.active, stuck)
	p.mu.Unlock()
	for range 200 {
		if globalNFSWriteVerifyArmed.Load() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the write check did not come back")
}
