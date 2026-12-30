package health

import (
	"context"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

// TestLIFE30OfflineFUSEStopUsesShortGraceAfterHelperRetire verifies that when
// stopping offline or with SetEndNow(true), FUSEManager uses the bounded
// offline post-retirement child grace instead of waiting the full 30 s online
// grace after the unmount helper retires the mount.
func TestLIFE30OfflineFUSEStopUsesShortGraceAfterHelperRetire(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*FUSEManager)
	}{
		{
			name: "end_now",
			setup: func(fm *FUSEManager) {
				fm.SetEndNow(true)
			},
		},
		{
			name: "pin_offline",
			setup: func(fm *FUSEManager) {
				pin.SetOffline(true)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pin.SetOffline(false)
			pin.SetAutoOffline(false, "")
			t.Cleanup(func() {
				pin.SetOffline(false)
				pin.SetAutoOffline(false, "")
			})

			denied := &permissionCustodian{denied: true, joined: true}
			fake := &fakeFUSEUnmountd{}
			f, _ := helperStopFixture(t, denied, fake)
			forbidCustodianStartAllowDenied(t)
			f.fm.observeMount = func(context.Context) (mounttable.Snapshot, error) {
				entries := []mounttable.MountEntry{}
				if f.present() {
					entries = append(entries, mounttable.MountEntry{Path: f.path, Type: "macfuse", Source: f.source, FSID: f.fsid})
				}
				return mounttable.Snapshot{Version: 1, BootID: "test-boot", Entries: entries}, nil
			}

			oldOnlineGrace := FUSEChildKillAfterRetire
			oldOfflineGrace := FUSEChildKillAfterRetireOffline
			FUSEChildKillAfterRetire = 30 * time.Second
			FUSEChildKillAfterRetireOffline = 40 * time.Millisecond
			t.Cleanup(func() {
				FUSEChildKillAfterRetire = oldOnlineGrace
				FUSEChildKillAfterRetireOffline = oldOfflineGrace
			})

			now := time.Now()
			oldNow := fuseNow
			fuseNow = func() time.Time { return now }
			t.Cleanup(func() { fuseNow = oldNow })

			tc.setup(f.fm)

			// First stop retires the mount via the helper and waits inside the
			// short offline grace.
			got := f.fm.stopWithBounds(20*time.Millisecond, 50*time.Millisecond)
			if got.State != FUSEInFlight || !strings.Contains(got.Detail, "waiting for the exact JuiceFS child") {
				t.Fatalf("expected child grace wait on first pass: %+v", got)
			}

			// Advancing past the 40 ms offline grace (far short of the 30 s online
			// grace) must SIGKILL the stuck child and finish Stop cleanly.
			now = now.Add(FUSEChildKillAfterRetireOffline + 10*time.Millisecond)
			got = f.fm.stopWithBounds(2*time.Second, time.Second)
			if !got.Complete() {
				t.Fatalf("offline Stop did not complete after short grace: %+v", got)
			}
			ws, ok := f.receipt.exitErrState()
			if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
				t.Fatalf("stuck child not ended by SIGKILL after offline grace: %+v", ws)
			}
		})
	}
}

type busyAbandonableCustodian struct {
	abandonableCustodian
}

func (c *busyAbandonableCustodian) Detach(time.Duration) error { return syscall.EBUSY }

// TestLIFE30OfflineFUSEStopAvoidsDoubleJoinWait verifies that offline FUSE
// teardown with a wedged child and an already-admitted custodian finishes well
// below a single joinWait (rather than burning 2*joinWait across
// awaitChildAfterRetireGrace and settleCustodianAfterRetire).
func TestLIFE30OfflineFUSEStopAvoidsDoubleJoinWait(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop func(*FUSEManager) FUSEStopResult
	}{
		{
			name: "stopWithBounds",
			stop: func(fm *FUSEManager) FUSEStopResult {
				return fm.stopWithBounds(500*time.Millisecond, 500*time.Millisecond)
			},
		},
		{
			name: "StopWithin",
			stop: func(fm *FUSEManager) FUSEStopResult {
				return fm.StopWithin(600 * time.Millisecond)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pin.SetOffline(false)
			pin.SetAutoOffline(false, "")
			t.Cleanup(func() {
				pin.SetOffline(false)
				pin.SetAutoOffline(false, "")
			})

			keeper := &busyAbandonableCustodian{
				abandonableCustodian: abandonableCustodian{
					permissionCustodian: permissionCustodian{
						ready: true,
						uuid:  permissionTestUUID,
						fsid:  [2]int32{7, 9},
					},
				},
			}
			fake := &fakeFUSEUnmountd{}
			f, _ := helperStopFixture(t, keeper, fake)
			// Keep the exact child alive until SIGKILL to model a wedged offline
			// JuiceFS process after helper retirement.
			f.fm.observeMount = func(context.Context) (mounttable.Snapshot, error) {
				entries := []mounttable.MountEntry{}
				if f.present() {
					entries = append(entries, mounttable.MountEntry{
						Path:   f.path,
						Type:   "macfuse",
						Source: f.source,
						FSID:   f.fsid,
					})
				}
				return mounttable.Snapshot{Version: 1, BootID: "test-boot", Entries: entries}, nil
			}

			oldOnlineGrace := FUSEChildKillAfterRetire
			oldOfflineGrace := FUSEChildKillAfterRetireOffline
			oldOfflineDetach := FUSEDetachWaitOffline
			FUSEChildKillAfterRetire = 30 * time.Second
			FUSEChildKillAfterRetireOffline = 50 * time.Millisecond
			FUSEDetachWaitOffline = 50 * time.Millisecond
			t.Cleanup(func() {
				FUSEChildKillAfterRetire = oldOnlineGrace
				FUSEChildKillAfterRetireOffline = oldOfflineGrace
				FUSEDetachWaitOffline = oldOfflineDetach
			})

			f.fm.SetEndNow(true)
			start := time.Now()
			got := tc.stop(f.fm)
			elapsed := time.Since(start)
			if !got.Complete() {
				t.Fatalf("offline FUSE stop did not complete: %+v (elapsed=%v)", got, elapsed)
			}
			if !keeper.abandoned {
				t.Fatal("admitted custodian was not abandoned after helper retirement")
			}
			ws, ok := f.receipt.exitErrState()
			if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
				t.Fatalf("wedged child not ended by SIGKILL: %+v", ws)
			}
			// Before the fix this burned >= 2*joinWait (~1.02s). With grace
			// clamping + immediate admitted-custodian Abandon it completes near
			// the 50 ms offline grace.
			if elapsed >= 450*time.Millisecond {
				t.Fatalf("offline FUSE stop took %v, want < 450ms (avoiding 2*joinWait)", elapsed)
			}
		})
	}
}
