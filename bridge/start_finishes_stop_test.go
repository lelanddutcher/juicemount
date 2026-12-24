package main

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/metadata"
)

// JuiceFS did not end, so the Quit failed with the volume off. The next Start, of
// any kind, finishes that Quit itself.
func TestAStartFinishesTheStopThatFailed(t *testing.T) {
	serverAnswers(t)
	store, err := metadata.Open(filepath.Join(t.TempDir(), "metadata.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	globalMu.Lock()
	if globalFUSE != nil || globalStore != nil || globalServer != nil || globalStopPending {
		globalMu.Unlock()
		t.Fatal("test requires an idle bridge")
	}
	oldPath := globalFUSEPath
	globalStore = store
	globalFUSE = health.NewFUSEManager(health.FUSEConfig{MountPoint: t.TempDir(), JuiceFSBin: "/unused-fixture-binary"})
	globalMu.Unlock()
	oldStop, stops, stays := stopManagedFUSE, 0, true
	stopManagedFUSE = func(*health.FUSEManager) health.FUSEStopResult {
		stops++
		if stays {
			return health.FUSEStopResult{State: health.FUSEPresent, Detail: "test"}
		}
		return health.FUSEStopResult{State: health.FUSEStopped}
	}
	t.Cleanup(func() {
		stopManagedFUSE = oldStop
		globalMu.Lock()
		globalStore, globalFUSE, globalFUSEPath, globalStopPending = nil, nil, oldPath, false
		globalMu.Unlock()
	})
	// A configuration that no Start gets past, so the test needs no server.
	start := func() string {
		globalLifecycleMu.Lock()
		defer globalLifecycleMu.Unlock()
		return startServingRecoverySerialized(servingDesiredRecord{Config: ServerConfig{EngineLevel: "none"}}).Error()
	}
	if got := start(); !strings.Contains(got, "engine level") || stops != 0 {
		t.Fatalf("nothing was under way: %q, %d stops", got, stops)
	}
	if shutdownServer(true) != 0 || !stopUnderWay() {
		t.Fatal("the Quit must fail, and be known as failed")
	}
	if got := start(); got != stopNotFinished || stops != 2 || !stopUnderWay() {
		t.Fatalf("JuiceFS is still there: %q, %d stops", got, stops)
	}
	stays = false
	if got := start(); !strings.Contains(got, "engine level") || stops != 3 || stopUnderWay() {
		t.Fatalf("the Start did not finish the Quit: %q, %d stops", got, stops)
	}
	if start(); stops != 3 {
		t.Fatal("a finished stop ran again")
	}
}
