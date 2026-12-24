//go:build !serviceclient

package main

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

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

// An update does not cut an upload that runs. The volume and everything else stay
// as they are; when the upload has ended, the old service goes.
func TestHandOverWaitsForARunningUpload(t *testing.T) {
	m := newSimMac(t)
	exits := allowExit(t)
	m.launch()
	_, drainer := shutdownTestDrainer(t)
	old := globalDrainerAtomic.Swap(drainer)
	t.Cleanup(func() { globalDrainerAtomic.Store(old) })
	drainer.Metrics().InFlight.Store(1)
	for _, stop := range []int{0, 1} {
		if got := askHandOver(t, "new-build", stop); got.State != handOverWaiting || got.WaitingFor != "uploads" || got.Count != 1 || !m.mounted() || exits.Load() != 0 {
			t.Fatalf("stop=%d: %+v mounted=%v exits=%d", stop, got, m.mounted(), exits.Load())
		}
	}
	drainer.Metrics().InFlight.Store(0)
	if got := askHandOver(t, "new-build", 1); got.State != handOverLeaving || m.mounted() || exits.Load() != 1 {
		t.Fatalf("after the upload: %+v mounted=%v exits=%d", got, m.mounted(), exits.Load())
	}
}

// Only an open file is called an open file. The new app must hear every other
// reason, for example that the new eject helper refuses this old service.
func TestHandOverNamesWhyTheVolumeStays(t *testing.T) {
	for waitingFor, cause := range map[string]string{"files": "resource busy", "unmount": "unmountd client: peer is not trusted"} {
		t.Run(waitingFor, func(t *testing.T) {
			m := newSimMac(t)
			exits := allowExit(t)
			m.launch()
			globalMu.Lock()
			globalNFSController = &fakeNFSCustody{path: m.cfg.MountPoint, stop: func() error { return errors.New(cause) }}
			globalMu.Unlock()
			got := askHandOver(t, "new-build", 1)
			if got.State != handOverWaiting || got.WaitingFor != waitingFor || !strings.Contains(got.Reason, cause) || !m.mounted() || exits.Load() != 0 {
				t.Errorf("%s: %+v mounted=%v exits=%d", cause, got, m.mounted(), exits.Load())
			}
		})
	}
}

// macOS refuses the unmount while a file is open. Nothing else may have
// changed: the volume is still wanted, and every way to remount it still works.
func TestRefusedHandOverLeavesTheVolumeAsItWas(t *testing.T) {
	m := newSimMac(t)
	exits := allowExit(t)
	m.launch()
	scope, _, _ := selectedOwnerControlScope()
	before, err := readServingDesiredRecord(scope, servingDesiredLeaf)
	if err != nil {
		t.Fatal(err)
	}
	globalMu.Lock()
	real, flights := globalNFSController, globalMountFlights
	globalNFSController = &fakeNFSCustody{path: m.cfg.MountPoint, stop: func() error { return errors.New("resource busy") }}
	globalMu.Unlock()
	oldArmed := globalNFSWriteVerifyArmed.Load()
	t.Cleanup(func() { disarmNFSWriteVerifier("test over", time.Second); globalNFSWriteVerifyArmed.Store(oldArmed) })
	if !globalNFSWriteProbeProcesses.enable(true) {
		t.Fatal("write check unavailable")
	}
	globalNFSWriteVerifyArmed.Store(true)
	for range 3 {
		if got := askHandOver(t, "new-build", 1); got.WaitingFor != "files" {
			t.Fatalf("busy file: %+v", got)
		}
	}
	after, err := readServingDesiredRecord(scope, servingDesiredLeaf)
	if err != nil || after.Desired != "running" || after.Revision != before.Revision {
		t.Errorf("the intent changed: %+v %v", after, err)
	}
	admitted := flights.begin()
	if admitted {
		flights.end()
	}
	if !admitted || !globalNFSWriteVerifyArmed.Load() || !m.mounted() || exits.Load() != 0 {
		t.Errorf("Mount Now=%v write check=%v mounted=%v exits=%d", admitted, globalNFSWriteVerifyArmed.Load(), m.mounted(), exits.Load())
	}
	// The file is closed: the same request now completes.
	globalMu.Lock()
	globalNFSController = real
	globalMu.Unlock()
	if got := askHandOver(t, "new-build", 1); got.State != handOverLeaving || m.mounted() || exits.Load() != 1 {
		t.Fatalf("after the file closed: %+v mounted=%v exits=%d", got, m.mounted(), exits.Load())
	}
}

// The volume is unmounted, but its cache filesystem does not close yet. The
// answer must not send the user to files on a volume that is gone.
func TestHandOverNamesTheCacheAfterTheUnmount(t *testing.T) {
	m := newSimMac(t)
	exits := allowExit(t)
	m.launch()
	old := stopSelectedOwner
	t.Cleanup(func() { stopSelectedOwner = old })
	stopSelectedOwner = func(*ownerFacade, string) (volumeOwnerReceipt, error) {
		return volumeOwnerReceipt{OperationState: "error", StopResult: "unmount_incomplete: busy"}, errors.New("cache busy")
	}
	if got := askHandOver(t, "new-build", 1); got.WaitingFor != "cache" || m.mounted() || exits.Load() != 0 {
		t.Fatalf("cache busy: %+v mounted=%v exits=%d", got, m.mounted(), exits.Load())
	}
	stopSelectedOwner = old
	if got := askHandOver(t, "new-build", 1); got.State != handOverLeaving || exits.Load() != 1 {
		t.Fatalf("cache closed: %+v exits=%d", got, exits.Load())
	}
}

// The app repeats its question every few seconds. A busy volume sees at most
// one release attempt per minute, from a service of any version.
func TestRefusedHandOverIsNotRepeatedAtOnce(t *testing.T) {
	for _, refusal := range []string{"files", "unmount", "check", "old"} {
		old, want := refusal == "old", refusal
		if old {
			want = "files"
		}
		servingDesiredFixture(t)
		if _, err := stopServingDesired(); err != nil {
			t.Fatal(err)
		}
		rewriteDesiredBuild(t, "old-build")
		attempts := 0
		fakeService(t, func(req servicecontrol.Request) (servicecontrol.Response, error) {
			switch {
			case !old && req.Method == handOverMethod:
				reply := `{"state":"waiting","waiting_for":"volume"}`
				if req.Ints[0] != 0 {
					attempts++
					reply = `{"state":"waiting","waiting_for":"` + refusal + `"}`
				}
				return servicecontrol.Response{Version: 1, Text: reply}, nil
			case req.Build != "old-build":
				return servicecontrol.Response{Version: 1, Error: servingErrBuildDiffers}, nil
			case req.Method == "is-running":
				return servicecontrol.Response{Version: 1, Int: 1}, nil
			case req.Method == "shutdown-forced":
				attempts++
			}
			return servicecontrol.Response{Version: 1}, nil
		})
		handOverRefused.at = time.Time{}
		now := time.Unix(1000, 0)
		handOverNow = func() time.Time { return now }
		for second := 0; second < 180; second += 3 {
			if got := requestHandOver(false); got.WaitingFor != "volume" {
				t.Fatalf("%s: the question without a release: %+v", refusal, got)
			}
			if got := requestHandOver(true); got.WaitingFor != want {
				t.Fatalf("%s: %+v", refusal, got)
			}
			now = now.Add(3 * time.Second)
		}
		if attempts != 3 {
			t.Errorf("%s: %d release attempts in three minutes, want 3", refusal, attempts)
		}
	}
}

// Without a file server, an older service can still refuse: its cache
// filesystem is busy. That question is not repeated at once either.
func TestRefusedIdleHandOverIsNotRepeatedAtOnce(t *testing.T) {
	servingDesiredFixture(t)
	if _, err := stopServingDesired(); err != nil {
		t.Fatal(err)
	}
	rewriteDesiredBuild(t, "old-build")
	attempts := 0
	fakeService(t, func(req servicecontrol.Request) (servicecontrol.Response, error) {
		if req.Build != "old-build" {
			return servicecontrol.Response{Version: 1, Error: servingErrBuildDiffers}, nil
		}
		if req.Method == "shutdown-forced" {
			attempts++
		}
		return servicecontrol.Response{Version: 1}, nil
	})
	now := time.Unix(1000, 0)
	handOverNow = func() time.Time { return now }
	for second := 0; second < 180; second += 3 {
		if got := requestHandOver(false); got.WaitingFor != "files" {
			t.Fatalf("%+v", got)
		}
		now = now.Add(3 * time.Second)
	}
	if attempts != 3 {
		t.Errorf("%d attempts in three minutes, want 3", attempts)
	}
}

// A service from before the hand-over method refuses everything that does not
// carry its own build name.
func TestHandOverToServiceWithoutTheMethod(t *testing.T) {
	for _, tc := range []struct {
		name          string
		running, stop int
		stops         bool // the old service completes its shutdown
		reason        string
		want          handOverReply
		asked         int
	}{
		{"idle", 0, 0, true, "", handOverReply{State: handOverReplace}, 1},
		{"mounted, not cleared yet", 1, 0, true, "", handOverReply{State: handOverWaiting, WaitingFor: "volume"}, 0},
		{"mounted, cleared", 1, 1, true, "", handOverReply{State: handOverReplace}, 1},
		{"mounted, busy", 1, 1, false, "incomplete", handOverReply{State: handOverWaiting, WaitingFor: "files"}, 1},
		{"unmounted, cache busy", 1, 1, false, "fuse_or_link_retained", handOverReply{State: handOverWaiting, WaitingFor: "cache"}, 1},
		{"busy, reason unknown", 1, 1, false, "", handOverReply{State: handOverWaiting, WaitingFor: "files"}, 1},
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
				case "shutdown-outcome":
					if tc.reason != "" {
						return servicecontrol.Response{Version: 1, Text: `{"complete":false,"reason":"` + tc.reason + `"}`}, nil
					}
					return servicecontrol.Response{Version: 1, Error: "unknown operation"}, nil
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
	reset := func() { handOverNow, handOverRefused.at, handOverRefused.idle = time.Now, time.Time{}, false }
	reset()
	t.Cleanup(reset)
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
	const export = ":/jm-0123456789abcdef0123456789abcdef"
	for source, ours := range map[string]bool{"127.0.0.1" + export: true, "127.0.0.2" + export: true, "[::1]" + export + "/Media": true,
		"nas.example:/volume1/jm-photos": false} {
		table.Entries = []mounttable.MountEntry{{Path: filepath.Join(base, "v"), Source: source, Type: "nfs"}}
		if got := requestHandOver(true); (got.State == handOverUnknown) != ours {
			t.Errorf("volume from %s: %+v", source, got)
		}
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
