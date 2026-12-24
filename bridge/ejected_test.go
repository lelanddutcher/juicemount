//go:build !serviceclient

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lelanddutcher/juicemount/health"
)

var _ health.NFSEjection = volumeEjection{}

// Only a mount that JuiceMount still counts on can be ejected by somebody else.
func TestOurOwnStepsAreNoEject(t *testing.T) {
	m := newSimMac(t)
	if (volumeEjection{}).Held() {
		t.Fatal("a volume without a service")
	}
	m.launch()
	e := volumeEjection{globalMountFlights}
	if !e.Held() {
		t.Fatal("a mounted volume is not held")
	}
	e.flights.begin()
	if e.Held() {
		t.Error("an eject while a mount attempt runs")
	}
	e.flights.end()
	retired := newNFSMountFlights()
	retired.retire(0) // the first step of Stop, Quit and the hand-over
	if (volumeEjection{retired}).Held() {
		t.Error("an eject while JuiceMount unmounts")
	}
	globalMu.Lock()
	globalStopPending = true
	globalMu.Unlock()
	if e.Held() {
		t.Error("an eject while a Stop is pending")
	}
	globalMu.Lock()
	globalStopPending = false
	globalMu.Unlock()
	m.quit()
	if e.Held() {
		t.Error("an eject after Quit")
	}
}

// The note ends with its mount, its intent and its login. An old or strange
// note must not keep the volume away.
func TestTheNoteOfAnEjectHasAnEnd(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		t.Fatal(err)
	}
	note := filepath.Join(scope.Root, ejectedLeaf)
	m.eject()
	if !ejectedNoteHolds() {
		t.Fatal("no note")
	}
	m.login++
	if ejectedNoteHolds() {
		t.Error("the note outlives the login")
	}
	m.login--
	if got := m.start(); got != "mounted" || volumeEjected.Load() {
		t.Fatalf("Mount Now: %s ejected=%v", got, volumeEjected.Load())
	}
	if _, err := os.Stat(note); !os.IsNotExist(err) {
		t.Errorf("the note outlives the next mount: %v", err)
	}
	m.eject()
	data, err := os.ReadFile(note)
	if err != nil {
		t.Fatal(err)
	}
	m.quit()
	m.launch()
	if !m.mounted() {
		t.Fatal("the next start of the app does not mount")
	}
	if err := os.WriteFile(note, data, 0600); err != nil { // of the earlier intent
		t.Fatal(err)
	}
	if ejectedNoteHolds() {
		t.Error("a note of an earlier intent holds")
	}
	if err := os.WriteFile(note, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if ejectedNoteHolds() {
		t.Error("a broken note holds")
	}
}

// The app is opened while the service, restarted after a crash, runs the volume
// without its mount: whichever way the app asks first, the volume comes back.
func TestTheNextStartOfTheAppBringsAnEjectedVolumeBack(t *testing.T) {
	for _, method := range []string{"app-launched", "start-automatic"} {
		m := newSimMac(t)
		m.launch()
		m.eject()
		m.dropEngine()
		m.newProcess()
		m.serviceStart()
		m.awayAfterEject()
		for _, ask := range []string{"ready", "is-running", "auto-start-eligible"} { // a running app that joins
			m.call(ask)
		}
		m.settled()
		m.awayAfterEject()
		m.call(method)
		m.settled()
		if !m.mounted() || volumeEjected.Load() {
			t.Errorf("%s: mounted=%v ejected=%v", method, m.mounted(), volumeEjected.Load())
		}
		m.stop()
	}
}
