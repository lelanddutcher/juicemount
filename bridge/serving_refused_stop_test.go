//go:build !serviceclient

package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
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
				// One mounts a volume that is gone, the other one that hangs.
				for _, remount := range []string{"absentRemountFn", "remountFn"} {
					if reflect.ValueOf(mon).Elem().FieldByName(remount).IsNil() {
						t.Fatalf("the health monitor lost its %s", remount)
					}
				}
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

// blindAfter makes the list of mounts unreadable for a number of looks, once
// macOS has been asked to unmount.
func blindAfter(t *testing.T, m *simMac, looks int) {
	good, pause := observeOwnedNFS, stopLookPause
	stopLookPause = 0
	t.Cleanup(func() { observeOwnedNFS, stopLookPause = good, pause })
	m.duringStop = func() {
		observeOwnedNFS = func(ctx context.Context) (mounttable.Snapshot, error) {
			if looks--; looks >= 0 {
				return mounttable.Snapshot{}, errors.New("mount probe: time limit")
			}
			return good(ctx)
		}
	}
}

// macOS unmounted the volume, but the looks that confirm it fail. The person
// wanted it off: it does not come back, and the menu does not say that it is on.
func TestStopThatNobodyCouldSeeStaysStopped(t *testing.T) {
	for _, tc := range []struct {
		name   string
		looks  int
		reason string
	}{{"never", 1000, shutdownReasonVolumeUnknown}, {"the third look sees it", 3, shutdownReasonIncomplete}} {
		t.Run(tc.name, func(t *testing.T) {
			m := newSimMac(t)
			m.launch()
			scope, _, _ := selectedOwnerControlScope()
			good := observeOwnedNFS
			blindAfter(t, m, tc.looks)
			r := m.call("shutdown-forced")
			observeOwnedNFS, m.duringStop = good, nil
			if r.Int != 0 || lastShutdownOutcome().Reason != tc.reason || m.mounted() {
				t.Fatalf("%+v %+v mounted=%v", r, lastShutdownOutcome(), m.mounted())
			}
			if !stoppedServingRevision(boundRecordRevision(t, scope)) {
				t.Fatal("a volume that is off is wanted again")
			}
			m.dropEngine()
			m.serviceStart()
			if m.mounted() {
				t.Fatal("the stopped volume came back after a crash of the service")
			}
		})
	}
}

// The volume is on, but only a later look can see it.
func TestRefusedStopLooksAgain(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	scope, _, _ := selectedOwnerControlScope()
	record, note := servingFiles(t, scope)
	blindAfter(t, m, 2)
	m.refused("shutdown-forced")
	if r, n := servingFiles(t, scope); r != record || n != note {
		t.Fatalf("the wish changed: %s %s", r, n)
	}
}

// Nobody could see that the first stop was refused. The second one shows it, and
// then everything is as it was before the first.
func TestStopAfterAnUnseenRefusalPutsEverythingBack(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	scope, _, _ := selectedOwnerControlScope()
	mon := health.New(health.Config{NFSMountPoint: m.cfg.MountPoint})
	mon.EnableNFSRemount(func() error { return nil })
	globalMu.Lock()
	oldMonitor := globalMonitor
	globalMonitor = mon
	globalMu.Unlock()
	t.Cleanup(func() {
		globalMu.Lock()
		globalMonitor = oldMonitor
		globalMu.Unlock()
	})
	record, note := servingFiles(t, scope)
	good := observeOwnedNFS
	blindAfter(t, m, 1000)
	m.fileOpen = true
	for range 2 {
		m.call("shutdown-forced")
		observeOwnedNFS = good
		if got := lastShutdownOutcome().Reason; got != shutdownReasonVolumeUnknown || !m.mounted() {
			t.Fatalf("%s mounted=%v", got, m.mounted())
		}
	}
	m.duringStop = nil
	m.refused("shutdown-forced")
	if r, n := servingFiles(t, scope); r != record || n != note {
		t.Fatalf("the wish changed: %s %s", r, n)
	}
	if mon.PauseNFSRemounts() == nil {
		t.Fatal("the health monitor no longer mounts a volume that it lost")
	}
}

// A stop has begun to take the server down and gave up. Then another volume is
// mounted at the same path, and the control port asks for a soft stop: there is
// nothing left of this volume that could go on.
func TestRefusedStopAfterTheTeardownBeganPutsNothingBack(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	scope, _, _ := selectedOwnerControlScope()
	_, wish, err := recordServingStop(stopByUser)
	if err != nil {
		t.Fatal(err)
	}
	attempt := newStopAttempt(wish)
	attempt.flights.retire(0)
	setPending := func(on bool) {
		globalMu.Lock()
		globalStopPending = on
		globalMu.Unlock()
	}
	setPending(true)
	t.Cleanup(func() { setPending(false) })
	if attempt.refused() || !attempt.flights.isRetired() || !stoppedServingRevision(boundRecordRevision(t, scope)) {
		t.Fatal("a half closed server serves on")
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
