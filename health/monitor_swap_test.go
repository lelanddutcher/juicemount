package health

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestHealthMonitorSwapNFSRemountRestoresBothWatchers(t *testing.T) {
	t.Setenv("JM_NFS_AUTOREMOUNT", "1")
	t.Setenv("JM_NFS_AUTOREMOUNT_TICKS", "1")

	origThreshold := NFSStaleThreshold
	origCooldown := NFSRemountCooldown
	origAlive := isJuiceFSProcessAliveFn
	origServerUp := nfsServerUpFn
	NFSStaleThreshold = 1
	NFSRemountCooldown = 0
	isJuiceFSProcessAliveFn = func(string) bool { return false }
	nfsServerUpFn = func(string) bool { return true }
	t.Cleanup(func() {
		NFSStaleThreshold = origThreshold
		NFSRemountCooldown = origCooldown
		isJuiceFSProcessAliveFn = origAlive
		nfsServerUpFn = origServerUp
	})

	m := New(Config{
		FUSEPath:      "/tmp/fuse",
		NFSMountPoint: "/Volumes/TestSwap",
	})
	m.SetNFSServerAddr("127.0.0.1:11049")
	m.SetOwnedFUSEProbe(func() FUSESteadyEvidence {
		return FUSESteadyEvidence{Ready: true, ChildProven: true, ChildAlive: true}
	})
	m.SetJuiceFSLiveness(func() (bool, bool) { return true, true })

	var legacyCalls atomic.Int32
	absentDone := make(chan struct{}, 2)
	m.EnableNFSRemount(func() error {
		legacyCalls.Add(1)
		return nil
	})
	m.EnableNFSAbsentRemount(func() error {
		absentDone <- struct{}{}
		return nil
	})

	// Disarm both watchers via Swap (as Stop does before unmount).
	prevLegacy := m.SwapNFSRemount(nil)
	prevAbsent := m.SwapNFSAbsentRemount(nil)
	if prevLegacy == nil || prevAbsent == nil {
		t.Fatal("Swap did not return previously registered remount callbacks")
	}

	// While disarmed, neither path fires.
	m.handleNFSAutoRemount(false, true)
	if legacyCalls.Load() != 0 {
		t.Fatalf("legacy remount fired while disarmed: %d", legacyCalls.Load())
	}
	if m.handleNFSAbsentRecovery(ComponentStatus{Healthy: false, Message: nfsMsgNotMounted}, true) {
		t.Fatal("absent remount claimed tick while disarmed")
	}

	// Restore both callbacks (as Stop does after a refused unmount).
	m.EnableNFSRemount(prevLegacy)
	m.EnableNFSAbsentRemount(prevAbsent)

	// Legacy absent remount fires again once JuiceFS liveness is false.
	m.SetJuiceFSLiveness(func() (bool, bool) { return false, true })
	m.handleNFSAutoRemount(false, true)
	if legacyCalls.Load() != 1 {
		t.Fatalf("restored legacy remount calls = %d, want 1", legacyCalls.Load())
	}

	// Absent-mount recovery fires again when JuiceFS is alive and server is up.
	m.SetJuiceFSLiveness(func() (bool, bool) { return true, true })
	if !m.handleNFSAbsentRecovery(ComponentStatus{Healthy: false, Message: nfsMsgNotMounted}, true) {
		t.Fatal("restored absent remount did not claim absent tick")
	}
	select {
	case <-absentDone:
	case <-time.After(2 * time.Second):
		t.Fatal("restored absent remount callback did not run")
	}
}
