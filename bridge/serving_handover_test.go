//go:build !serviceclient

package main

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
)

func askHandOver(t *testing.T, build string, stop int) handOverReply {
	t.Helper()
	req := servicecontrol.Request{Version: 1, Build: build, Method: handOverMethod, Ints: []int{stop}}
	resp := dispatchServingRequest(req)
	var reply handOverReply
	if resp.Error != "" || json.Unmarshal([]byte(resp.Text), &reply) != nil {
		t.Fatalf("hand-over answer: %+v", resp)
	}
	leaveAfterHandOver(req, resp, nil)
	return reply
}

// allowExit records exitServingProcess and undoes the retained lifecycle lock.
func allowExit(t *testing.T) *atomic.Int32 {
	t.Helper()
	var exits atomic.Int32
	old := exitServingProcess
	exitServingProcess = func(int) { exits.Add(1) }
	t.Cleanup(func() {
		exitServingProcess = old
		if servingLeaving.Swap(false) {
			globalLifecycleMu.Unlock()
		}
	})
	return &exits
}

// After an update the old service gives way by itself: at once when idle, and
// only after a clean unmount when it still holds the volume.
func TestHandOverOldServiceLeavesOnlyWithoutAVolume(t *testing.T) {
	for _, mounted := range []bool{false, true} {
		t.Run(map[bool]string{false: "idle", true: "mounted"}[mounted], func(t *testing.T) {
			m := newSimMac(t)
			exits := allowExit(t)
			m.launch()
			if !mounted {
				m.quit()
			}
			if got := askHandOver(t, version.Commit, 1); got.State != handOverSameBuild || exits.Load() != 0 {
				t.Fatalf("own build: %+v", got)
			}
			if mounted {
				if got := askHandOver(t, "new-build", 0); got.State != handOverWaiting || got.WaitingFor != "volume" || !m.mounted() || exits.Load() != 0 {
					t.Fatalf("a mounted volume was not respected: %+v mounted=%v", got, m.mounted())
				}
			}
			if got := askHandOver(t, "new-build", 1); got.State != handOverLeaving || m.mounted() || exits.Load() != 1 {
				t.Fatalf("hand-over: %+v mounted=%v exits=%d", got, m.mounted(), exits.Load())
			}
			if globalLifecycleMu.TryLock() {
				globalLifecycleMu.Unlock()
				t.Fatal("a Start could enter the leaving service")
			}
			// The new build's service starts, and the new app's launch mounts.
			servingLeaving.Store(false)
			globalLifecycleMu.Unlock()
			m.dropEngine()
			version.Commit += "-next"
			m.serviceStart()
			if got := m.launch(); !m.mounted() {
				t.Fatalf("the volume did not come back after the update: %s", got)
			}
		})
	}
}

func TestHandOverWaitsForABusyServiceOrFile(t *testing.T) {
	m := newSimMac(t)
	exits := allowExit(t)
	m.launch()
	globalLifecycleMu.Lock()
	if got := askHandOver(t, "new-build", 1); got.WaitingFor != "busy" {
		t.Fatalf("during a Start: %+v", got)
	}
	globalLifecycleMu.Unlock()
	globalMu.Lock()
	globalNFSController = &fakeNFSCustody{path: m.cfg.MountPoint, stop: func() error { return errors.New("resource busy") }}
	globalMu.Unlock()
	if got := askHandOver(t, "new-build", 1); got.State != handOverWaiting || got.WaitingFor != "files" || !m.mounted() || exits.Load() != 0 {
		t.Fatalf("busy file: %+v mounted=%v exits=%d", got, m.mounted(), exits.Load())
	}
}

// A service from before the hand-over method refuses everything that does not
// carry its own build name.
func TestHandOverToServiceWithoutTheMethod(t *testing.T) {
	for _, tc := range []struct {
		name          string
		running, stop int
		stops         bool // the old service completes its shutdown
		want          handOverReply
		asked         int
	}{
		{"idle", 0, 0, true, handOverReply{State: handOverReplace}, 1},
		{"mounted, not cleared yet", 1, 0, true, handOverReply{State: handOverWaiting, WaitingFor: "volume"}, 0},
		{"mounted, cleared", 1, 1, true, handOverReply{State: handOverReplace}, 1},
		{"mounted, busy", 1, 1, false, handOverReply{State: handOverWaiting, WaitingFor: "files"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			servingDesiredFixture(t)
			if _, err := stopServingDesired(); err != nil {
				t.Fatal(err)
			}
			rewriteDesiredBuild(t, "old-build")
			asked := 0
			fakeService(t, func(req servicecontrol.Request) (servicecontrol.Response, error) {
				if req.Build != "old-build" {
					return servicecontrol.Response{Version: 1, Error: servingErrBuildDiffers}, nil
				}
				switch req.Method {
				case "is-running":
					return servicecontrol.Response{Version: 1, Int: tc.running}, nil
				case "shutdown-forced":
					asked++
					if tc.stops {
						return servicecontrol.Response{Version: 1, Int: 1}, nil
					}
				}
				return servicecontrol.Response{Version: 1}, nil
			})
			if got := requestHandOver(tc.stop != 0); got != tc.want || asked != tc.asked {
				t.Fatalf("got %+v (stops asked %d), want %+v (%d)", got, asked, tc.want, tc.asked)
			}
		})
	}
}

func fakeService(t *testing.T, call func(servicecontrol.Request) (servicecontrol.Response, error)) {
	t.Helper()
	old := callServingProcess
	callServingProcess = func(_ context.Context, _ string, req servicecontrol.Request) (servicecontrol.Response, error) {
		return call(req)
	}
	t.Cleanup(func() { callServingProcess = old })
}

func TestHandOverUnknownServiceNeedsOutsideProof(t *testing.T) {
	base := servingDesiredFixture(t)
	fakeService(t, func(servicecontrol.Request) (servicecontrol.Response, error) {
		return servicecontrol.Response{Version: 1, Error: servingErrBuildDiffers}, nil
	})
	oldObserve := observeOwnedNFS
	t.Cleanup(func() { observeOwnedNFS = oldObserve })
	table := mounttable.Snapshot{Version: 1, BootID: "boot", Entries: []mounttable.MountEntry{}}
	observeOwnedNFS = func(context.Context) (mounttable.Snapshot, error) { return table, nil }
	if got := requestHandOver(true); got.State != handOverReplace {
		t.Fatalf("a service that never served: %+v", got)
	}
	table.Entries = []mounttable.MountEntry{{Path: filepath.Join(base, "v"), Source: "127.0.0.1:/jm-0123456789abcdef0123456789abcdef", Type: "nfs"}}
	if got := requestHandOver(true); got.State != handOverUnknown {
		t.Fatalf("a mounted volume was given up: %+v", got)
	}
	table.Entries = []mounttable.MountEntry{}
	scope, _, err := selectedOwnerScope()
	if err != nil {
		t.Fatal(err)
	}
	l, err := acquireOwnerLifetime(scope)
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	if got := requestHandOver(true); got.State != handOverUnknown {
		t.Fatalf("a live owner process was given up: %+v", got)
	}
}

func TestHandOverTransportOutcomes(t *testing.T) {
	servingDesiredFixture(t)
	for _, tc := range []struct {
		err  error
		want string
	}{
		{errors.Join(servicecontrol.ErrNotSent, syscall.ECONNREFUSED), handOverLeaving},
		{errors.New("reply lost"), handOverUnknown},
	} {
		fakeService(t, func(servicecontrol.Request) (servicecontrol.Response, error) {
			return servicecontrol.Response{}, tc.err
		})
		if got := requestHandOver(true); got.State != tc.want {
			t.Errorf("%v: %+v want %s", tc.err, got, tc.want)
		}
	}
}

// Quit asks about uploads only while a copy can be under way.
func TestQuitStateIsKnownWhileTheVolumeIsStopped(t *testing.T) {
	m := newSimMac(t)
	state := func() int { return m.call("quit-state").Int }
	if got := state(); got != quitStateStopped {
		t.Fatalf("never started: %d", got)
	}
	m.launch()
	if got := state(); got != quitStateActive {
		t.Fatalf("mounted: %d", got)
	}
	globalLifecycleMu.Lock()
	got := state()
	globalLifecycleMu.Unlock()
	if got != quitStateBusy {
		t.Fatalf("during a Start or Stop: %d", got)
	}
	m.stop()
	if got := state(); got != quitStateStopped {
		t.Fatalf("stopped: %d", got)
	}
}
