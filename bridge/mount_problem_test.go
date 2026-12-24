//go:build !serviceclient

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/nfscustody"
)

func askWarmup(t *testing.T) warmupResponse {
	t.Helper()
	rec := httptest.NewRecorder()
	handleWarmupHTTP(rec, httptest.NewRequest(http.MethodGet, "/warmup", nil))
	var got warmupResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	return got
}

// After a Cancel in the password window nothing starts up any more. The app
// hears what is missing, until the volume is there or the service stops.
func TestCancelledPromptIsAProblemWithAWayOut(t *testing.T) {
	m := newSimMac(t)
	warmupReset()
	m.folderGone, m.declinePrompt = true, true
	m.call("ready") // the app is open, so the prompt may show
	m.launch()
	problem := askMountStatus(t).Problem
	if m.mounted() || m.prompts != 1 || problem == nil || problem.Kind != mountProblemPassword || !strings.Contains(problem.Text, "needs your password once") {
		t.Fatalf("mounted=%v prompts=%d problem=%+v", m.mounted(), m.prompts, problem)
	}
	if w := askWarmup(t); w.Phase != "steady" || w.Serving || w.Hint != problem.Text {
		t.Fatalf("still starting up: %+v", w)
	}
	globalMu.Lock()
	flights := globalMountFlights
	globalMu.Unlock()
	flights.begin() // Mount Now shows the window again
	if p := askMountStatus(t).Problem; p != nil {
		t.Fatalf("a problem while an attempt is under way: %+v", p)
	}
	if w := askWarmup(t); w.Phase != "starting" {
		t.Fatalf("an attempt under way: %+v", w)
	}
	flights.end()
	m.declinePrompt = false
	if got := m.start(); got != "mounted" || lastMountProblem.Load() != nil {
		t.Fatalf("Mount Now: %s %+v", got, lastMountProblem.Load())
	}
	m.quit()
	noteMountResult(errors.New("late"))
	if p := askMountStatus(t).Problem; p != nil {
		t.Fatalf("a problem without a service: %+v", p)
	}
}

// An ejected volume is not a fault and not a start under way: the menu says why
// it is away. A Mount Now that then fails says its own reason.
func TestEjectedVolumeIsNamed(t *testing.T) {
	m := newSimMac(t)
	warmupReset()
	m.launch()
	if p := askMountStatus(t).Problem; p != nil {
		t.Fatalf("a mounted volume: %+v", p)
	}
	m.eject()
	p := askMountStatus(t).Problem
	if p == nil || p.Kind != mountProblemEjected || !strings.Contains(p.Text, "Mount Now") {
		t.Fatalf("ejected: %+v", p)
	}
	noteMountResult(errors.New("mount_nfs: failed"))
	if p := askMountStatus(t).Problem; p == nil || p.Kind != mountProblemOther {
		t.Fatalf("a failed Mount Now after an eject: %+v", p)
	}
	if m.start(); !m.mounted() || askMountStatus(t).Problem != nil {
		t.Fatalf("mounted=%v problem=%+v", m.mounted(), askMountStatus(t).Problem)
	}
	// The Start button of a service that runs is a wish for the volume too.
	m.eject()
	m.call("start")
	if m.settled(); !m.mounted() || askMountStatus(t).Problem != nil {
		t.Fatalf("Start: mounted=%v problem=%+v", m.mounted(), askMountStatus(t).Problem)
	}
}

func TestMountProblemNamesTheCause(t *testing.T) {
	occupied := &nfscustody.OccupiedError{Path: "/Volumes/X", Names: []string{"cut.mov"}, Cause: errors.New("denied")}
	for _, tc := range []struct {
		err        error
		kind, text string
	}{
		{fmt.Errorf("start: %w", occupied), mountProblemFiles, "cut.mov"},
		{&nfscustody.PromptDeclinedError{Path: "/Volumes/X", Mode: "create"}, mountProblemPassword, "password"},
		{fmt.Errorf("folder: %w", nfscustody.ErrNeedsAdministrator), mountProblemPassword, "password"},
		{fmt.Errorf("%w: %w", nfscustody.ErrNeedsAdministrator, &nfscustody.ForeignFolderError{Path: "/Volumes/X", Owner: "anna"}), mountProblemPassword, "/Volumes/X belongs to the account anna"},
		{&nfscustody.ForeignFolderError{Path: "/Volumes/X", Owner: "anna", Refused: true}, mountProblemOther, "belongs to the account anna"},
		{errors.New("mount_nfs: busy"), mountProblemOther, "busy"},
	} {
		if p := mountProblemOf(tc.err); p.Kind != tc.kind || !strings.Contains(p.Text, tc.text) || !strings.HasPrefix(p.Text, "The volume is not mounted.") {
			t.Errorf("%v: %+v", tc.err, p)
		}
	}
}

// At direct the volume owner mounts nothing. Health asks the engine helper, not
// the owner, and a helper that is not ready never counts as a proven death.
func TestDirectHealthAsksTheHelperBesideAnOwner(t *testing.T) {
	sup := idleDirectHelper(t, ServerConfig{RedisURL: "redis://127.0.0.1:6379/1"})
	owner := &ownerFacade{}
	if e := juiceFSHealthProbe(sup, owner, nil)(); !e.ChildProven || !strings.Contains(e.Problem, "helper") {
		t.Fatalf("direct: the owner was asked: %+v", e)
	}
	if e := juiceFSHealthProbe(nil, owner, nil)(); e != (health.FUSESteadyEvidence{}) {
		t.Fatalf("fuse: the owner must be asked: %+v", e)
	}
	if juiceFSHealthProbe(nil, nil, nil) != nil {
		t.Fatal("a probe without anybody to ask")
	}
	dead := &heldSteadyOwnerManager{evidence: func() health.FUSESteadyEvidence {
		return health.FUSESteadyEvidence{ChildProven: true} // its mount never existed
	}}
	_, facade := selectedHealthOwner(t, dead)
	globalMu.Lock()
	oldFUSE, oldOwner := globalFUSE, globalOwner
	globalFUSE, globalOwner = nil, facade
	globalMu.Unlock()
	t.Cleanup(func() {
		globalMu.Lock()
		globalFUSE, globalOwner = oldFUSE, oldOwner
		globalMu.Unlock()
	})
	if alive, proven := exactJuiceFSLiveness(); alive || proven {
		t.Fatalf("a helper that is not ready: alive=%v proven=%v", alive, proven)
	}
}

// The service came back by itself after a crash. The app that asks for a start
// gets the running volume, at every level; other settings are refused.
func TestStartJoinsTheVolumeThatCameBack(t *testing.T) {
	for _, level := range []string{"", "direct"} {
		for _, method := range []string{"start", "start-automatic"} {
			t.Run(level+"/"+method, func(t *testing.T) {
				m := newSimMac(t)
				m.cfg.EngineLevel = level
				m.launch()
				for range 2 { // two quick kills
					m.dropEngine()
					m.serviceStart()
				}
				if !m.mounted() {
					t.Fatalf("not back: %s", recoveryStatus())
				}
				globalMu.Lock()
				addr := globalServer.Addr()
				globalMu.Unlock()
				if got := m.call(method).Text; got != addr {
					t.Fatalf("%s = %q, want the running volume at %s", method, got, addr)
				}
				m.cfg.CacheSize = "4096"
				if got := m.call(method).Text; got == addr {
					t.Fatalf("%s with other settings joined: %q", method, got)
				}
			})
		}
	}
}

// A volume that waits for its last connection after a crash says so, and is
// back without a click once that connection has ended.
func TestHeldRecoveryIsAProblemWithAWayOut(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	m.dropEngine()
	m.helperRefuses = true
	m.serviceStart()
	p := askMountStatus(t).Problem
	if p == nil || p.Kind != mountProblemEarlier || !strings.Contains(p.Text, "goes on trying") || !strings.Contains(p.Text, "Start JuiceMount") {
		t.Fatalf("status=%s problem=%+v", recoveryStatus(), p)
	}
	m.unmount()
	m.serviceStart()
	if p := askMountStatus(t).Problem; p != nil || !m.mounted() {
		t.Fatalf("mounted=%v problem=%+v", m.mounted(), p)
	}
	m.stop()
	if p := askMountStatus(t).Problem; p != nil {
		t.Fatalf("a problem after the user's Stop: %+v", p)
	}
	for status, kind := range map[string]string{
		recoveryHeldByUnknown: mountProblemEarlier, recoveryHeldByOwner + ": x": mountProblemEarlier,
		recoveryHeldByAdmission: mountProblemRestart, recoveryHeldByEnding + ": x": mountProblemRestart, "waiting-nfs-retirement": "", "resumed": "", "held-no-confirmed-intent": "",
	} {
		got := ""
		if p := heldRecoveryProblem(status); p != nil {
			got = p.Kind
		}
		if got != kind {
			t.Errorf("%s: %q, want %q", status, got, kind)
		}
	}
}
