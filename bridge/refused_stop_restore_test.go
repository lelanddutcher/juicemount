//go:build !serviceclient

package main

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/nfscustody"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/unmountd/client"
	"github.com/lelanddutcher/juicemount/internal/version"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
	"github.com/redis/go-redis/v9"
)

type refusedStopFixture struct {
	base             string
	mountPath        string
	cfg              ServerConfig
	owner            volumeOwnerIntent
	initialRevision  uint64
	nfsRecord        *mountbroker.Record
	mountRow         mounttable.MountEntry
	controller       *fakeNFSCustody
	server           *jmnfs.Server
	store            *metadata.Store
	monitor          *health.HealthMonitor
	flights          *nfsMountFlights
	legacyRemounts   atomic.Int32
	absentRemounts   atomic.Int32
	absentRemountCh  chan error
	remountCheckFunc func() error
}

func newRefusedStopFixture(t *testing.T, stopErr error) *refusedStopFixture {
	t.Helper()
	t.Setenv("JM_NFS_AUTOREMOUNT_TICKS", "1")
	t.Setenv("JM_NFS_AUTOREMOUNT", "1")

	base := servingDesiredFixture(t)
	mountPath := filepath.Join(base, "volume")
	dbPath := filepath.Join(base, "metadata.db")
	cfg := ServerConfig{
		DBPath:     dbPath,
		MountPoint: mountPath,
	}

	// Ensure offline gates do not suppress HealthMonitor absent-mount recovery.
	pin.SetOffline(false)
	pin.SetAutoOffline(false, "")
	t.Cleanup(func() {
		pin.SetOffline(false)
		pin.SetAutoOffline(false, "")
	})

	store, err := metadata.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}

	srv := jmnfs.NewServer(jmnfs.Config{
		ListenAddr: "127.0.0.1:0",
		FUSEPath:   filepath.Join(base, "fuse"),
		MountPoint: mountPath,
	}, store)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Stop() })

	source := "127.0.0.1:" + srv.ExportPath()
	row := mounttable.MountEntry{
		Path:   mountPath,
		Source: source,
		Type:   "nfs",
		FSID:   [2]int32{42, 7},
	}
	rec := &mountbroker.Record{
		Version:     1,
		OperationID: "0123456789abcdef0123456789abcdef",
		BootID:      "boot-refused-stop",
		State:       mountbroker.Observed,
		Spec: mountbroker.Spec{
			MountPath:    mountPath,
			Source:       source,
			Endpoint:     srv.Addr(),
			ExportPath:   srv.ExportPath(),
			MetadataPath: dbPath,
		},
		Mount: &row,
	}

	rev, err := beginServingDesired(cfg)
	if err != nil {
		t.Fatal(err)
	}
	scope, _, err := selectedOwnerScope()
	if err != nil {
		t.Fatal(err)
	}
	owner, created, err := createOwnerIntentUnfenced(scope, cfg)
	if err != nil || !created {
		t.Fatalf("createOwnerIntentUnfenced: %+v %v", owner, err)
	}
	if err := updateServingDesired(rev, func(r *servingDesiredRecord) error {
		r.Owner = owner
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := markServingNFSPending(rev); err != nil {
		t.Fatal(err)
	}
	if err := markServingNFSBound(rev, rec); err != nil {
		t.Fatal(err)
	}
	if err := confirmServingDesired(rev); err != nil {
		t.Fatal(err)
	}

	flights := newNFSMountFlights()
	mon := health.New(health.Config{
		RedisURL:      "127.0.0.1:1",
		RedisOptions:  &redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1},
		NFSMountPoint: mountPath,
	})
	mon.SetOwnedFUSEProbe(func() health.FUSESteadyEvidence {
		return health.FUSESteadyEvidence{Ready: true, ChildProven: true, ChildAlive: true}
	})
	mon.SetJuiceFSLiveness(func() (bool, bool) { return true, true })
	mon.SetNFSServerAddr(srv.Addr())

	fx := &refusedStopFixture{
		base:            base,
		mountPath:       mountPath,
		cfg:             cfg,
		owner:           owner,
		initialRevision: rev,
		nfsRecord:       rec,
		mountRow:        row,
		server:          srv,
		store:           store,
		monitor:         mon,
		flights:         flights,
		absentRemountCh: make(chan error, 4),
	}

	mon.EnableNFSRemount(func() error {
		if !flights.begin() {
			return errors.New("NFS mount is stopping")
		}
		defer flights.end()
		fx.legacyRemounts.Add(1)
		return nil
	})
	mon.EnableNFSAbsentRemount(func() error {
		if !flights.begin() {
			err := errors.New("NFS mount is stopping")
			fx.absentRemountCh <- err
			return err
		}
		defer flights.end()
		fx.absentRemounts.Add(1)
		var remountErr error
		if fx.remountCheckFunc != nil {
			remountErr = fx.remountCheckFunc()
		}
		fx.absentRemountCh <- remountErr
		return remountErr
	})

	ctrl := &fakeNFSCustody{
		path:   mountPath,
		record: rec,
		active: true,
		clean:  stopErr == nil,
		stop: func() error {
			return stopErr
		},
	}
	fx.controller = ctrl

	// Save & install bridge globals.
	oldObserve := observeOwnedNFS
	oldOutcome := lastShutdownOutcome()
	oldArmed := globalNFSWriteVerifyArmed.Load()
	oldReadiness := nfsWriteReadinessSnapshot()
	oldGen := globalNFSWriteGeneration.Load()

	globalMu.Lock()
	oldController := globalNFSController
	oldMountPath := globalMountPath
	oldServer := globalServer
	oldStore := globalStore
	oldMonitor := globalMonitor
	oldFlights := globalMountFlights
	oldStopPending := globalStopPending
	oldOwner := globalOwner
	oldFUSE := globalFUSE

	globalNFSController = ctrl
	globalMountPath = mountPath
	globalServer = srv
	globalStore = store
	globalMonitor = mon
	globalMountFlights = flights
	globalStopPending = false
	globalOwner = &ownerFacade{intent: owner}
	globalFUSE = nil
	globalMu.Unlock()

	if !globalNFSWriteProbeProcesses.enable(true) {
		t.Fatal("could not enable write probe process tracker")
	}
	globalNFSWriteVerifyArmed.Store(true)
	gen := resetNFSWriteReadiness(true, "waiting")
	publishNFSWriteReadiness(gen, true, "verified")

	observeOwnedNFS = func(context.Context) (mounttable.Snapshot, error) {
		return mounttable.Snapshot{
			Version: 1,
			BootID:  rec.BootID,
			Entries: []mounttable.MountEntry{row},
		}, nil
	}

	t.Cleanup(func() {
		observeOwnedNFS = oldObserve
		recordShutdownOutcome(oldOutcome)
		globalNFSWriteVerifyArmed.Store(oldArmed)
		globalNFSWriteGeneration.Store(oldGen)
		globalNFSWriteReadiness.Store(&oldReadiness)
		_, _ = globalNFSWriteProbeProcesses.stopAndWait(time.Now().Add(time.Second))

		globalMu.Lock()
		globalNFSController = oldController
		globalMountPath = oldMountPath
		globalServer = oldServer
		globalStore = oldStore
		globalMonitor = oldMonitor
		globalMountFlights = oldFlights
		globalStopPending = oldStopPending
		globalOwner = oldOwner
		globalFUSE = oldFUSE
		globalMu.Unlock()
	})

	return fx
}

func TestRefusedStopRestoresDesiredStateAndSafetyNet(t *testing.T) {
	modes := []struct {
		name string
		call func() int
	}{
		{name: "shutdown", call: func() int { return int(shutdownServer(false)) }},
		{name: "shutdown-forced", call: func() int { return int(shutdownServer(true)) }},
		{name: "stop-mount", call: func() int { return int(NFSServerStopMount()) }},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			busyErr := &nfscustody.UnmountRefusedError{
				DetachErr: errors.New("NFS custody detach retained for retry"),
				HelperErr: client.ErrPending,
				State:     "BACKOFF",
				Holders: []client.Holder{
					{PID: 42, Name: "Premiere Pro", Files: 2},
					{PID: 43, Name: "Premiere Pro", Files: 1},
					{PID: 99, Name: "Finder", Files: 1},
				},
				Busy: true,
			}
			fx := newRefusedStopFixture(t, busyErr)

			if got := tc.call(); got != 0 {
				t.Fatalf("%s returned %d on busy unmount, want 0", tc.name, got)
			}

			// 1. Desired state restored to "running" with strictly higher revision
			// and preserved config/owner/NFS authority.
			desired, err := readServingDesired()
			if err != nil {
				t.Fatalf("readServingDesired: %v", err)
			}
			if desired.Desired != "running" {
				t.Fatalf("desired state = %q, want %q", desired.Desired, "running")
			}
			if desired.Revision != fx.initialRevision+2 {
				t.Fatalf("desired revision = %d, want %d (stop=+1, restore=+2)", desired.Revision, fx.initialRevision+2)
			}
			if desired.Config != fx.cfg || desired.Owner != fx.owner || desired.NFSPhase != "bound" || !reflect.DeepEqual(desired.NFSRecord, fx.nfsRecord) {
				t.Fatalf("restored desired identity drifted: %+v", desired)
			}
			if gotRev := boundServingNFSRevision(); gotRev != desired.Revision {
				t.Fatalf("boundServingNFSRevision = %d, want %d", gotRev, desired.Revision)
			}

			// 2. Server restart switch re-enabled (FUSE recovery can call Start again).
			if fx.server.RestartDisabled() {
				t.Fatal("server.RestartDisabled() remained true after refused Stop")
			}
			if err := fx.server.Start(); err != nil {
				t.Fatalf("server.Start() refused after refused Stop: %v", err)
			}

			// 3. Mount flights re-opened so auto-remount and /mount-now can run.
			if fx.flights.isRetired() {
				t.Fatal("globalMountFlights remained retired after refused Stop")
			}
			if !fx.flights.begin() {
				t.Fatal("globalMountFlights.begin() failed after refused Stop")
			}
			fx.flights.end()

			// 4. Both auto-remount callbacks on HealthMonitor restored.
			legacyFn := fx.monitor.SwapNFSRemount(nil)
			if legacyFn == nil {
				t.Fatal("legacy NFS auto-remount callback was not restored")
			}
			fx.monitor.EnableNFSRemount(legacyFn)
			if err := legacyFn(); err != nil {
				t.Fatalf("restored legacy remount callback failed: %v", err)
			}
			if fx.legacyRemounts.Load() != 1 {
				t.Fatalf("legacy remount count = %d, want 1", fx.legacyRemounts.Load())
			}

			absentFn := fx.monitor.SwapNFSAbsentRemount(nil)
			if absentFn == nil {
				t.Fatal("absent-mount recovery callback was not restored")
			}
			fx.monitor.EnableNFSAbsentRemount(absentFn)

			// 5. Write verifier & readiness restored (not stuck on "server shutting down").
			if !globalNFSWriteVerifyArmed.Load() {
				t.Fatal("globalNFSWriteVerifyArmed was not restored")
			}
			snap := nfsWriteReadinessSnapshot()
			if !snap.Ready || snap.Reason != "verified" {
				t.Fatalf("write readiness not restored: %+v", snap)
			}

			// 6. Shutdown outcome carries busy reason + deduplicated blocker names
			// and is forwarded over the service control dispatcher.
			outcome := lastShutdownOutcome()
			if outcome.Complete || outcome.Reason != shutdownReasonVolumeBusy {
				t.Fatalf("lastShutdownOutcome = %+v, want incomplete volume_busy", outcome)
			}
			wantBlockers := []string{"Premiere Pro", "Finder"}
			if !reflect.DeepEqual(outcome.Blockers, wantBlockers) {
				t.Fatalf("outcome.Blockers = %v, want %v", outcome.Blockers, wantBlockers)
			}
			if !strings.Contains(outcome.Detail, "Premiere Pro") || !strings.Contains(outcome.Detail, "Finder") {
				t.Fatalf("outcome.Detail = %q, want blocker names", outcome.Detail)
			}
			if count := strings.Count(outcome.Detail, "open files in Premiere Pro, Finder"); count != 1 {
				t.Fatalf("outcome.Detail duplicated holder list (%d times): %q", count, outcome.Detail)
			}
			resp := dispatchServingRequest(servicecontrol.Request{
				Version: servicecontrol.ProtocolVersion,
				Build:   version.Commit,
				Method:  "shutdown-outcome",
			})
			if resp.Error != "" {
				t.Fatalf("shutdown-outcome dispatch failed: %s", resp.Error)
			}
			var decoded shutdownOutcome
			if err := json.Unmarshal([]byte(resp.Text), &decoded); err != nil {
				t.Fatalf("decode shutdown-outcome JSON %q: %v", resp.Text, err)
			}
			if !reflect.DeepEqual(decoded, outcome) {
				t.Fatalf("dispatched outcome = %+v, want %+v", decoded, outcome)
			}
		})
	}
}

func TestRefusedStopFollowedBySimulatedCrashRecoversWithoutHold(t *testing.T) {
	fx := newRefusedStopFixture(t, syscall.EBUSY)

	if got := shutdownServer(false); got != 0 {
		t.Fatalf("busy shutdown returned %d, want 0", got)
	}
	restored, err := readServingDesired()
	if err != nil || restored.Desired != "running" {
		t.Fatalf("desired state after refused stop = %+v, err=%v", restored, err)
	}

	// Simulate service crash and restart: in-memory globals are gone, only the
	// durable serving-desired.json remains on disk.
	servingDesiredMu.Lock()
	servingDesiredActiveRevision = 0
	servingDesiredMu.Unlock()

	oldObserve := observePriorServingNFS
	oldInspect := inspectRecoveryOwner
	oldStart := startRecoveryEngine
	t.Cleanup(func() {
		observePriorServingNFS = oldObserve
		inspectRecoveryOwner = oldInspect
		startRecoveryEngine = oldStart
	})

	var startedRecord servingDesiredRecord
	var starts int
	observePriorServingNFS = func(context.Context, servingDesiredRecord) (bool, error) {
		return true, nil
	}
	inspectRecoveryOwner = func(got ServerConfig) (volumeOwnerIntent, error) {
		if got != fx.cfg {
			t.Errorf("recovery config = %+v, want %+v", got, fx.cfg)
		}
		return fx.owner, nil
	}
	startRecoveryEngine = func(got servingDesiredRecord) error {
		starts++
		startedRecord = got
		return confirmServingDesired(got.Revision)
	}

	resumeConfirmedServingOnce(context.Background())

	if status := recoveryStatus(); status != "resumed" {
		t.Fatalf("recoveryStatus = %q, want %q (must not hold with held-no-confirmed-intent)", status, "resumed")
	}
	if starts != 1 {
		t.Fatalf("startRecoveryEngine calls = %d, want 1", starts)
	}
	if startedRecord.Revision != restored.Revision || startedRecord.Desired != "recovering" || startedRecord.Owner != fx.owner || !reflect.DeepEqual(startedRecord.NFSRecord, fx.nfsRecord) {
		t.Fatalf("recovery admitted unexpected record: %+v", startedRecord)
	}
	finalDesired, err := readServingDesired()
	if err != nil || finalDesired.Desired != "running" || finalDesired.Revision != restored.Revision {
		t.Fatalf("final desired after crash recovery = %+v, err=%v", finalDesired, err)
	}
}

func TestRefusedStopFollowedByOutsideUnmountTriggersAutoRemount(t *testing.T) {
	fx := newRefusedStopFixture(t, &nfscustody.UnmountRefusedError{
		DetachErr: errors.New("NFS custody detach retained for retry"),
		HelperErr: client.ErrPending,
		State:     "BACKOFF",
		Holders:   []client.Holder{{PID: 77, Name: "Final Cut Pro", Files: 1}},
		Busy:      true,
	})

	// When the outside umount triggers absent-mount recovery, verify that the
	// serving desired revision is also live (markServingNFSPending succeeds).
	var pendingCheckErr error
	var pendingMu sync.Mutex
	fx.remountCheckFunc = func() error {
		err := markServingNFSPending(boundServingNFSRevision())
		pendingMu.Lock()
		pendingCheckErr = err
		pendingMu.Unlock()
		return err
	}

	if got := shutdownServer(false); got != 0 {
		t.Fatalf("busy shutdown returned %d, want 0", got)
	}

	// Simulate an outside umount: mountPath does not exist in the mount table,
	// so RecoverAbsentNFSNow observes "not mounted" while FUSE and the NFS
	// listener are still alive, and fires the restored absent-mount callback.
	claimed := fx.monitor.RecoverAbsentNFSNow()
	if !claimed {
		t.Fatal("RecoverAbsentNFSNow did not claim absent mount after refused Stop")
	}
	select {
	case err := <-fx.absentRemountCh:
		if err != nil {
			t.Fatalf("absent-mount auto-remount callback failed after refused Stop: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("absent-mount auto-remount callback did not fire after outside umount")
	}
	if fx.absentRemounts.Load() != 1 {
		t.Fatalf("absent remount count = %d, want 1", fx.absentRemounts.Load())
	}
	pendingMu.Lock()
	err := pendingCheckErr
	pendingMu.Unlock()
	if err != nil {
		t.Fatalf("markServingNFSPending failed during post-refusal auto-remount: %v", err)
	}
}

func TestCleanStopStaysStoppedAndDoesNotRestoreRunning(t *testing.T) {
	modes := []struct {
		name string
		call func() int
	}{
		{name: "shutdown", call: func() int { return int(shutdownServer(false)) }},
		{name: "shutdown-forced", call: func() int { return int(shutdownServer(true)) }},
		{name: "stop-mount", call: func() int { return int(NFSServerStopMount()) }},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			fx := newRefusedStopFixture(t, nil)
			// Publish owner retirement receipt so shutdown's owner teardown
			// settles cleanly without spawning an external owner socket.
			scope, _, err := selectedOwnerScope()
			if err != nil {
				t.Fatal(err)
			}
			lifetime, err := acquireOwnerLifetime(scope)
			if err != nil {
				t.Fatal(err)
			}
			if err := lifetime.publishRetired(fx.owner, ownerShutdownID(fx.owner)); err != nil {
				lifetime.close()
				t.Fatal(err)
			}
			lifetime.close()
			// Clean Stop: observeOwnedNFS reports the mount is now absent.
			observeOwnedNFS = func(context.Context) (mounttable.Snapshot, error) {
				return mounttable.Snapshot{
					Version: 1,
					BootID:  fx.nfsRecord.BootID,
					Entries: []mounttable.MountEntry{},
				}, nil
			}
			// Disable absent auto-remount during initial monitor.Start tick so
			// the test controls shutdown cleanly.
			t.Setenv("JM_NFS_AUTOREMOUNT", "0")
			fx.monitor.Start()

			if got := tc.call(); got != 1 {
				t.Fatalf("clean %s returned %d, want 1", tc.name, got)
			}

			desired, err := readServingDesired()
			if err != nil {
				t.Fatalf("readServingDesired: %v", err)
			}
			if desired.Desired != "stopped" {
				t.Fatalf("clean %s restored desired state to %q, want %q", tc.name, desired.Desired, "stopped")
			}
			if desired.Revision != fx.initialRevision+1 {
				t.Fatalf("clean %s revision = %d, want %d", tc.name, desired.Revision, fx.initialRevision+1)
			}
			if gotRev := boundServingNFSRevision(); gotRev != 0 {
				t.Fatalf("boundServingNFSRevision = %d, want 0 after clean %s", gotRev, tc.name)
			}
			outcome := lastShutdownOutcome()
			if !outcome.Complete || outcome.Reason != shutdownReasonComplete {
				t.Fatalf("lastShutdownOutcome after clean %s = %+v, want complete", tc.name, outcome)
			}

			// Recovery worker after clean Stop must hold with held-no-confirmed-intent.
			oldStart := startRecoveryEngine
			startRecoveryEngine = func(servingDesiredRecord) error {
				t.Error("recovery started engine after clean Stop")
				return nil
			}
			t.Cleanup(func() { startRecoveryEngine = oldStart })
			resumeConfirmedServingOnce(context.Background())
			if status := recoveryStatus(); status != "held-no-confirmed-intent" {
				t.Fatalf("recoveryStatus after clean %s = %q, want held-no-confirmed-intent", tc.name, status)
			}
		})
	}
}

func TestRefusedStopFailsClosedWhenMountDisappearsOrStateInvalid(t *testing.T) {
	t.Run("mount-disappeared-after-refusal", func(t *testing.T) {
		fx := newRefusedStopFixture(t, syscall.EBUSY)
		// Unmount returned EBUSY, but by the time we check mount presence it is gone.
		observeOwnedNFS = func(context.Context) (mounttable.Snapshot, error) {
			return mounttable.Snapshot{
				Version: 1,
				BootID:  fx.nfsRecord.BootID,
				Entries: []mounttable.MountEntry{},
			}, nil
		}

		if got := shutdownServer(false); got != 0 {
			t.Fatalf("shutdown returned %d, want 0", got)
		}
		desired, err := readServingDesired()
		if err != nil || desired.Desired != "stopped" {
			t.Fatalf("desired state = %+v (err=%v), want stopped when mount disappeared", desired, err)
		}
		if !fx.server.RestartDisabled() {
			t.Fatal("server restart re-enabled when mount disappeared")
		}
		if !fx.flights.isRetired() {
			t.Fatal("mount flights re-opened when mount disappeared")
		}
		if fx.monitor.SwapNFSRemount(nil) != nil || fx.monitor.SwapNFSAbsentRemount(nil) != nil {
			t.Fatal("auto-remount re-enabled when mount disappeared")
		}
		if globalNFSWriteVerifyArmed.Load() {
			t.Fatal("write verifier re-armed when mount disappeared")
		}
	})

	t.Run("observer-unavailable", func(t *testing.T) {
		fx := newRefusedStopFixture(t, syscall.EBUSY)
		observeOwnedNFS = func(context.Context) (mounttable.Snapshot, error) {
			return mounttable.Snapshot{}, errors.New("mount probe unavailable")
		}

		if got := shutdownServer(false); got != 0 {
			t.Fatalf("shutdown returned %d, want 0", got)
		}
		desired, err := readServingDesired()
		if err != nil || desired.Desired != "stopped" {
			t.Fatalf("desired state = %+v (err=%v), want stopped on unknown observation", desired, err)
		}
		if !fx.server.RestartDisabled() || !fx.flights.isRetired() {
			t.Fatal("switches re-enabled on unknown mount observation")
		}
	})

	t.Run("desired-restore-fails-no-split-brain", func(t *testing.T) {
		fx := newRefusedStopFixture(t, syscall.EBUSY)
		// Corrupt/tamper the desired file inside Stop() right after stopServingDesired
		// wrote "stopped", simulating a failed/superseded restore.
		fx.controller.stop = func() error {
			scope, _, err := selectedOwnerControlScope()
			if err != nil {
				t.Fatal(err)
			}
			// Advance revision so restoreServingDesired sees "superseded".
			if _, err := stopServingDesired(); err != nil {
				t.Fatal(err)
			}
			_ = scope
			return syscall.EBUSY
		}

		if got := shutdownServer(false); got != 0 {
			t.Fatalf("shutdown returned %d, want 0", got)
		}
		desired, err := readServingDesired()
		if err != nil || desired.Desired != "stopped" {
			t.Fatalf("desired state = %+v (err=%v), want intact stopped record", desired, err)
		}
		if boundServingNFSRevision() != 0 {
			t.Fatal("boundServingNFSRevision non-zero after failed restore")
		}
		if !fx.server.RestartDisabled() || !fx.flights.isRetired() || globalNFSWriteVerifyArmed.Load() {
			t.Fatal("in-memory switches re-enabled despite failed desired-state restore")
		}
	})

	t.Run("unmount-succeeded-but-later-fuse-stop-failed", func(t *testing.T) {
		fx := newRefusedStopFixture(t, nil)
		// Unmount succeeds (mount is gone), then FUSE stop fails.
		observeOwnedNFS = func(context.Context) (mounttable.Snapshot, error) {
			return mounttable.Snapshot{
				Version: 1,
				BootID:  fx.nfsRecord.BootID,
				Entries: []mounttable.MountEntry{},
			}, nil
		}
		oldStopFUSE := stopManagedFUSE
		stopManagedFUSE = func(*health.FUSEManager) health.FUSEStopResult {
			return health.FUSEStopResult{State: health.FUSEPresent, Detail: "still busy"}
		}
		t.Cleanup(func() { stopManagedFUSE = oldStopFUSE })

		globalMu.Lock()
		globalFUSE = &health.FUSEManager{}
		globalMu.Unlock()

		if got := shutdownServer(false); got != 0 {
			t.Fatalf("shutdown returned %d, want 0 when FUSE retained", got)
		}
		desired, err := readServingDesired()
		if err != nil || desired.Desired != "stopped" {
			t.Fatalf("desired state = %+v (err=%v), want stopped after NFS unmount succeeded", desired, err)
		}
		if outcome := lastShutdownOutcome(); outcome.Reason != shutdownReasonFUSERetained {
			t.Fatalf("lastShutdownOutcome = %+v, want fuse_or_link_retained", outcome)
		}
	})

	t.Run("listener-stopped-before-restore", func(t *testing.T) {
		fx := newRefusedStopFixture(t, syscall.EBUSY)
		fx.controller.stop = func() error {
			// Listener exits during the failed unmount attempt.
			_ = fx.server.Stop()
			return syscall.EBUSY
		}

		if got := shutdownServer(false); got != 0 {
			t.Fatalf("shutdown returned %d, want 0", got)
		}
		desired, err := readServingDesired()
		if err != nil || desired.Desired != "stopped" {
			t.Fatalf("desired state = %+v (err=%v), want stopped when listener stopped", desired, err)
		}
		if !fx.server.RestartDisabled() || !fx.flights.isRetired() {
			t.Fatal("switches re-enabled after listener stopped")
		}
	})
}

type retirableFakeNFSCustody struct {
	*fakeNFSCustody
	retired bool
}

func (c *retirableFakeNFSCustody) Retired() bool { return c.retired }

// Regression for review Finding 1: if Stop begins while an async mount flight
// is in-flight at NFSPhase="pending", markServingNFSBound fails with "desired
// revision superseded" when the mount completes. When unmount is then refused,
// restoreAfterRefusedUnmount must promote NFSPhase to "bound" using the live
// controller's proven Observed record so post-crash recovery resumes cleanly
// instead of holding permanently in held-nfs-admission-uncertain.
func TestRefusedStopDuringInFlightMountPromotesPendingToBoundAndRecovers(t *testing.T) {
	modes := []struct {
		name string
		call func() int
	}{
		{name: "shutdown", call: func() int { return int(shutdownServer(false)) }},
		{name: "stop-mount", call: func() int { return int(NFSServerStopMount()) }},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			fx := newRefusedStopFixture(t, syscall.EBUSY)

			// Put desired state back into the in-flight mount window:
			// Desired="running", NFSPhase="pending", NFSRecord=nil, and hold an
			// active mount flight while Stop begins.
			if err := markServingNFSPending(fx.initialRevision); err != nil {
				t.Fatalf("markServingNFSPending: %v", err)
			}
			globalMu.Lock()
			globalNFSController = nil
			globalMountPath = ""
			globalMu.Unlock()

			if !fx.flights.begin() {
				t.Fatal("failed to start in-flight mount")
			}
			var bindErr atomic.Value
			mountDone := make(chan struct{})
			go func() {
				defer close(mountDone)
				defer fx.flights.end()
				// Wait until Stop has written "stopped" and retired flights.
				deadline := time.Now().Add(3 * time.Second)
				for time.Now().Before(deadline) {
					if fx.flights.isRetired() {
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
				// The mount completes and publishes the live controller, then
				// markServingNFSBound loses the race against Stop's "stopped".
				globalMu.Lock()
				globalNFSController = fx.controller
				globalMountPath = fx.mountPath
				globalMu.Unlock()
				if err := markServingNFSBound(fx.initialRevision, fx.nfsRecord); err != nil {
					bindErr.Store(err)
				}
			}()

			if got := tc.call(); got != 0 {
				t.Fatalf("%s returned %d on busy unmount, want 0", tc.name, got)
			}
			<-mountDone
			if err, _ := bindErr.Load().(error); err == nil {
				t.Fatal("expected markServingNFSBound to fail against Stop's stopped revision")
			}

			restored, err := readServingDesired()
			if err != nil {
				t.Fatalf("readServingDesired: %v", err)
			}
			if restored.Desired != "running" {
				t.Fatalf("desired = %q, want running", restored.Desired)
			}
			if restored.NFSPhase != "bound" {
				t.Fatalf("NFSPhase = %q, want bound (must not restore stale pending)", restored.NFSPhase)
			}
			if !reflect.DeepEqual(restored.NFSRecord, fx.nfsRecord) {
				t.Fatalf("NFSRecord = %+v, want %+v", restored.NFSRecord, fx.nfsRecord)
			}
			if gotRev := boundServingNFSRevision(); gotRev != restored.Revision {
				t.Fatalf("boundServingNFSRevision = %d, want %d", gotRev, restored.Revision)
			}

			// Simulate a service crash and verify recovery resumes cleanly
			// instead of holding with held-nfs-admission-uncertain.
			servingDesiredMu.Lock()
			servingDesiredActiveRevision = 0
			servingDesiredMu.Unlock()

			oldObserve := observePriorServingNFS
			oldInspect := inspectRecoveryOwner
			oldStart := startRecoveryEngine
			t.Cleanup(func() {
				observePriorServingNFS = oldObserve
				inspectRecoveryOwner = oldInspect
				startRecoveryEngine = oldStart
			})
			observePriorServingNFS = func(context.Context, servingDesiredRecord) (bool, error) { return true, nil }
			inspectRecoveryOwner = func(ServerConfig) (volumeOwnerIntent, error) { return fx.owner, nil }
			starts := 0
			startRecoveryEngine = func(got servingDesiredRecord) error {
				starts++
				return confirmServingDesired(got.Revision)
			}
			resumeConfirmedServingOnce(context.Background())
			if status := recoveryStatus(); status != "resumed" || starts != 1 {
				t.Fatalf("post-crash recovery status=%q starts=%d, want resumed/1", status, starts)
			}
		})
	}

	t.Run("restoreServingDesired-refuses-pending-without-live-record", func(t *testing.T) {
		fx := newRefusedStopFixture(t, syscall.EBUSY)
		if err := markServingNFSPending(fx.initialRevision); err != nil {
			t.Fatal(err)
		}
		saved, err := stopServingDesiredWithSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		if err := restoreServingDesired(saved, nil); err == nil {
			t.Fatal("restoreServingDesired restored running with NFSPhase=pending and nil live record")
		}
		got, err := readServingDesired()
		if err != nil || got.Desired != "stopped" {
			t.Fatalf("desired after refused pending restore = %+v (err=%v), want stopped", got, err)
		}
	})
}

// Regression for review Finding 2: provenOwnedNFSMount must reject empty BootID
// snapshots/records, non-Observed (e.g. Retired) records, empty OperationID,
// and controllers that report Retired()==true.
func TestProvenOwnedNFSMountRejectsEmptyBootIDAndRetiredRecords(t *testing.T) {
	t.Run("empty-bootid-both-sides", func(t *testing.T) {
		fx := newRefusedStopFixture(t, syscall.EBUSY)
		fx.nfsRecord.BootID = ""
		observeOwnedNFS = func(context.Context) (mounttable.Snapshot, error) {
			return mounttable.Snapshot{
				Version: 1,
				BootID:  "",
				Entries: []mounttable.MountEntry{fx.mountRow},
			}, nil
		}
		if rec, ok := provenOwnedNFSMount(fx.mountPath); ok || rec != nil {
			t.Fatalf("provenOwnedNFSMount accepted empty BootID: rec=%+v ok=%v", rec, ok)
		}
		if got := shutdownServer(false); got != 0 {
			t.Fatalf("shutdown returned %d, want 0", got)
		}
		if desired, err := readServingDesired(); err != nil || desired.Desired != "stopped" {
			t.Fatalf("desired = %+v (err=%v), want stopped for empty BootID", desired, err)
		}
	})

	t.Run("retired-record-state", func(t *testing.T) {
		fx := newRefusedStopFixture(t, syscall.EBUSY)
		fx.nfsRecord.State = mountbroker.Retired
		if rec, ok := provenOwnedNFSMount(fx.mountPath); ok || rec != nil {
			t.Fatalf("provenOwnedNFSMount accepted Retired record: rec=%+v ok=%v", rec, ok)
		}
		if got := shutdownServer(false); got != 0 {
			t.Fatalf("shutdown returned %d, want 0", got)
		}
		if desired, err := readServingDesired(); err != nil || desired.Desired != "stopped" {
			t.Fatalf("desired = %+v (err=%v), want stopped for Retired record", desired, err)
		}
	})

	t.Run("empty-operation-id", func(t *testing.T) {
		fx := newRefusedStopFixture(t, syscall.EBUSY)
		fx.nfsRecord.OperationID = ""
		if rec, ok := provenOwnedNFSMount(fx.mountPath); ok || rec != nil {
			t.Fatalf("provenOwnedNFSMount accepted empty OperationID: rec=%+v ok=%v", rec, ok)
		}
	})

	t.Run("retired-controller", func(t *testing.T) {
		fx := newRefusedStopFixture(t, syscall.EBUSY)
		globalMu.Lock()
		globalNFSController = &retirableFakeNFSCustody{fakeNFSCustody: fx.controller, retired: true}
		globalMu.Unlock()
		if rec, ok := provenOwnedNFSMount(fx.mountPath); ok || rec != nil {
			t.Fatalf("provenOwnedNFSMount accepted retired controller: rec=%+v ok=%v", rec, ok)
		}
		if got := shutdownServer(false); got != 0 {
			t.Fatalf("shutdown returned %d, want 0", got)
		}
		if desired, err := readServingDesired(); err != nil || desired.Desired != "stopped" {
			t.Fatalf("desired = %+v (err=%v), want stopped for retired controller", desired, err)
		}
	})
}

// Regression for review Finding 3: disarmNFSWriteVerifier unconditionally
// overwrites globalNFSWriteReadiness with "server shutting down" / "server
// stopping". Even when globalNFSWriteVerifyArmed was false before Stop,
// restoreAfterRefusedUnmount must restore the prior readiness snapshot so
// /health is not left poisoned.
func TestRefusedStopRestoresWriteReadinessWhenVerifierDisarmed(t *testing.T) {
	cases := []struct {
		name      string
		call      func() int
		priorSnap nfsWriteReadiness
	}{
		{
			name: "shutdown-prior-ready-verified",
			call: func() int { return int(shutdownServer(false)) },
			priorSnap: nfsWriteReadiness{
				Ready:     true,
				Required:  true,
				Reason:    "verified",
				CheckedAt: "2026-12-30T05:00:00Z",
			},
		},
		{
			name: "stop-mount-prior-not-required",
			call: func() int { return int(NFSServerStopMount()) },
			priorSnap: nfsWriteReadiness{
				Ready:     true,
				Required:  false,
				Reason:    "not required (no user-visible NFS mount configured)",
				CheckedAt: "",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := newRefusedStopFixture(t, syscall.EBUSY)
			globalNFSWriteVerifyArmed.Store(false)
			prior := tc.priorSnap
			globalNFSWriteReadiness.Store(&prior)

			if got := tc.call(); got != 0 {
				t.Fatalf("%s returned %d, want 0", tc.name, got)
			}
			if globalNFSWriteVerifyArmed.Load() {
				t.Fatal("globalNFSWriteVerifyArmed became true when it was false before Stop")
			}
			gotSnap := nfsWriteReadinessSnapshot()
			if gotSnap != tc.priorSnap {
				t.Fatalf("write readiness after refused stop (prevWriteArmed=false) = %+v, want %+v", gotSnap, tc.priorSnap)
			}
			if desired, err := readServingDesired(); err != nil || desired.Desired != "running" {
				t.Fatalf("desired = %+v (err=%v), want running", desired, err)
			}
			_ = fx
		})
	}
}
