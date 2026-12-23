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

func TestMountProblemNamesTheCause(t *testing.T) {
	occupied := &nfscustody.OccupiedError{Path: "/Volumes/X", Names: []string{"cut.mov"}, Cause: errors.New("denied")}
	for _, tc := range []struct {
		err        error
		kind, text string
	}{
		{fmt.Errorf("start: %w", occupied), mountProblemFiles, "cut.mov"},
		{&nfscustody.PromptDeclinedError{Path: "/Volumes/X", Mode: "create"}, mountProblemPassword, "password"},
		{fmt.Errorf("folder: %w", nfscustody.ErrNeedsAdministrator), mountProblemPassword, "password"},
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
