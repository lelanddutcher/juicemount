//go:build !serviceclient

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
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
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

type life30NFSController struct {
	mu          sync.Mutex
	path        string
	record      *mountbroker.Record
	mounted     bool
	stopErr     error
	stopCalls   int
	hadDeadline bool
	lastTimeout time.Duration
	onStop      func(ctx context.Context, timeout time.Duration) error
}

func (c *life30NFSController) Path() string                { return c.path }
func (c *life30NFSController) Record() *mountbroker.Record { return c.record }
func (c *life30NFSController) LeftCleanly() bool           { return true }
func (c *life30NFSController) Active() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mounted
}
func (c *life30NFSController) Start(context.Context) error { return nil }
func (c *life30NFSController) Stop(ctx context.Context, timeout time.Duration) error {
	c.mu.Lock()
	c.stopCalls++
	_, c.hadDeadline = ctx.Deadline()
	c.lastTimeout = timeout
	hook := c.onStop
	stopErr := c.stopErr
	c.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, timeout); err != nil {
			return err
		}
	}
	if stopErr != nil {
		return stopErr
	}
	c.mu.Lock()
	c.mounted = false
	c.mu.Unlock()
	return nil
}

func (c *life30NFSController) snapshot() mounttable.Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	entries := []mounttable.MountEntry{}
	if c.mounted {
		entries = append(entries, mounttable.MountEntry{
			Path:   c.path,
			Type:   "nfs",
			Source: "127.0.0.1:/jm-life30",
			FSID:   [2]int32{30, 1},
		})
	}
	return mounttable.Snapshot{Version: 1, BootID: "life30-boot", Entries: entries}
}

func (c *life30NFSController) stats() (calls int, hadDeadline bool, timeout time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stopCalls, c.hadDeadline, c.lastTimeout
}

type life30BridgeEnv struct {
	dbPath    string
	spoolDir  string
	fuseDir   string
	nfsPath   string
	store     *metadata.Store
	spool     *jmnfs.SpoolStore
	drainer   *jmnfs.Drainer
	server    *jmnfs.Server
	nfsCtrl   *life30NFSController
	fuseMgr   *health.FUSEManager
	fuseCalls atomic.Int32
	fuseEnd   atomic.Bool
}

func newLife30BridgeEnv(t *testing.T, startServer bool) *life30BridgeEnv {
	t.Helper()
	resetGates := func() {
		pin.SetOffline(false)
		pin.SetAutoOffline(false, "")
		pin.ResetFUSEIdentityForTest()
	}
	resetGates()
	t.Cleanup(resetGates)

	root := t.TempDir()
	dbPath := filepath.Join(root, "metadata.db")
	spoolDir := filepath.Join(root, "spool")
	fuseDir := filepath.Join(root, "fuse-mount")
	nfsPath := filepath.Join(root, "volume")
	if err := os.MkdirAll(fuseDir, 0o755); err != nil {
		t.Fatal(err)
	}

	store, err := metadata.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	spool, err := jmnfs.NewSpoolStore(spoolDir, 0, metadata.NewSpoolStore(store.DB()))
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	drainer, err := jmnfs.NewDrainer(spool, jmnfs.DrainerConfig{
		FuseRoot:     fuseDir,
		PollFallback: 10 * time.Millisecond,
	})
	if err != nil {
		spool.Stop()
		_ = store.Close()
		t.Fatal(err)
	}
	store.SetSpoolStore(spool.Meta())
	drainer.SetOnDrainCommit(store.DrainComplete)

	srv := jmnfs.NewServer(jmnfs.Config{
		ListenAddr: "127.0.0.1:0",
		FUSEPath:   fuseDir,
		MountPoint: nfsPath,
	}, store)
	srv.Handler().SetSpool(spool, drainer)
	if startServer {
		if err := srv.Start(); err != nil {
			_ = drainer.Stop(time.Second)
			spool.Stop()
			_ = store.Close()
			t.Fatal(err)
		}
	}

	nfsCtrl := &life30NFSController{
		path:    nfsPath,
		mounted: true,
		record: &mountbroker.Record{
			OperationID: "life30-nfs-op",
			BootID:      "life30-boot",
			Spec:        mountbroker.Spec{MountPath: nfsPath, Source: "127.0.0.1:/jm-life30"},
			Mount:       &mounttable.MountEntry{Path: nfsPath, Type: "nfs", Source: "127.0.0.1:/jm-life30", FSID: [2]int32{30, 1}},
		},
	}
	fuseMgr := health.NewFUSEManager(health.FUSEConfig{
		MountPoint: fuseDir,
		JuiceFSBin: "/unused-life30-juicefs",
	})

	env := &life30BridgeEnv{
		dbPath:   dbPath,
		spoolDir: spoolDir,
		fuseDir:  fuseDir,
		nfsPath:  nfsPath,
		store:    store,
		spool:    spool,
		drainer:  drainer,
		server:   srv,
		nfsCtrl:  nfsCtrl,
		fuseMgr:  fuseMgr,
	}

	oldObserve := observeOwnedNFS
	oldStopFUSE := stopManagedFUSE
	oldServingMode := servingProcessMode.Load()
	oldOutcome := lastShutdownOutcome()
	oldOnlineBudget := shutdownOnlineBudget
	oldOfflineBudget := shutdownOfflineBudget
	oldCutWait := shutdownOfflineCutWait

	globalMu.Lock()
	if globalServer != nil || globalStore != nil || globalSpool != nil || globalDrainer != nil ||
		globalFUSE != nil || globalOwner != nil || globalNFSController != nil ||
		globalMountPath != "" || globalStopPending {
		globalMu.Unlock()
		t.Fatal("life30 fixture requires idle bridge globals")
	}
	oldFUSEPath := globalFUSEPath
	globalStore = store
	globalSpool = spool
	globalDrainer = drainer
	globalDrainerAtomic.Store(drainer)
	globalServer = srv
	globalMountPath = nfsPath
	globalNFSController = nfsCtrl
	globalFUSE = fuseMgr
	globalFUSEPath = fuseDir
	globalMu.Unlock()

	servingProcessMode.Store(false)
	observeOwnedNFS = func(context.Context) (mounttable.Snapshot, error) {
		return nfsCtrl.snapshot(), nil
	}
	stopManagedFUSE = func(got *health.FUSEManager) health.FUSEStopResult {
		env.fuseCalls.Add(1)
		env.fuseEnd.Store(got.EndNow())
		return health.FUSEStopResult{State: health.FUSEStopped}
	}

	t.Cleanup(func() {
		observeOwnedNFS = oldObserve
		stopManagedFUSE = oldStopFUSE
		servingProcessMode.Store(oldServingMode)
		shutdownOnlineBudget = oldOnlineBudget
		shutdownOfflineBudget = oldOfflineBudget
		shutdownOfflineCutWait = oldCutWait
		recordShutdownOutcome(oldOutcome)

		globalMu.Lock()
		globalStore = nil
		globalSpool = nil
		globalDrainer = nil
		globalDrainerAtomic.Store(nil)
		globalServer = nil
		globalMountPath = ""
		globalNFSController = nil
		globalFUSE = nil
		globalFUSEPath = oldFUSEPath
		globalOwner = nil
		globalOwnerStopID = ""
		globalStopPending = false
		globalMu.Unlock()

		_ = srv.DisableStart()
		_ = drainer.Stop(time.Second)
		spool.Stop()
		_ = store.Close()
	})
	return env
}

// TestLIFE30OfflineShutdownWithUnfinishedSmallSave reproduces both the x31s
// "writing" refusal and Laptop "1 unfinished small save" offline stop cases:
//  1. Ordinary "shutdown" (allowPending=false) refuses promptly without
//     unmounting, returning Int=0 with JSON Text naming uploads_pending and
//     both remaining mounts (never bare {"version":1}).
//  2. Forced "shutdown-forced" (allowPending=true) completes cleanly in
//     bounded time, unmounts both NFS and FUSE, and preserves the unfinished
//     small save intact in SQLite and on disk for the next launch.
func TestLIFE30OfflineShutdownWithUnfinishedSmallSave(t *testing.T) {
	for _, state := range []string{"writing", "ready"} {
		t.Run(state, func(t *testing.T) {
			env := newLife30BridgeEnv(t, true)
			payload := []byte("small offline project save bytes 1234567890")
			const relPath = "/project/save.txt"

			entry, err := env.spool.OpenWrite(relPath)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := entry.WriteAt(payload, 0); err != nil {
				t.Fatal(err)
			}
			if state == "ready" {
				if err := entry.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				// Leave handle open in DrainWriting state until cleanup or
				// shutdown's finalizeQuiescent seals it safely on disk.
				t.Cleanup(func() { _ = entry.Close() })
			}

			pin.SetOffline(true)

			// 1. Ordinary shutdown refuses BEFORE unmounting, returning structured
			// JSON outcome in Response.Text with remaining_mounts populated.
			start := time.Now()
			resp := dispatchServingRequest(servicecontrol.Request{
				Version: 1,
				Build:   version.Commit,
				Method:  "shutdown",
			})
			if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
				t.Fatalf("ordinary offline shutdown took %v, want fast refusal", elapsed)
			}
			if resp.Error != "" || resp.Int != 0 {
				t.Fatalf("ordinary shutdown = %+v, want Int=0 Error=''", resp)
			}
			wire, err := json.Marshal(resp)
			if err != nil {
				t.Fatal(err)
			}
			if string(wire) == `{"version":1}` || resp.Text == "" {
				t.Fatalf("shutdown returned silent bare response: %s", wire)
			}
			var outcome shutdownOutcome
			if err := json.Unmarshal([]byte(resp.Text), &outcome); err != nil {
				t.Fatalf("shutdown response Text is not JSON %q: %v", resp.Text, err)
			}
			wantMounts := []string{env.nfsPath, env.fuseDir}
			if outcome.Complete || outcome.Reason != shutdownReasonUploadsPending ||
				!reflect.DeepEqual(outcome.RemainingMounts, wantMounts) {
				t.Fatalf("ordinary shutdown outcome = %+v, want reason=%q mounts=%v",
					outcome, shutdownReasonUploadsPending, wantMounts)
			}
			if !strings.Contains(outcome.Detail, env.nfsPath) || !strings.Contains(outcome.Detail, env.fuseDir) {
				t.Fatalf("outcome detail did not report remaining mounts: %q", outcome.Detail)
			}
			nfsCalls, _, _ := env.nfsCtrl.stats()
			if nfsCalls != 0 || env.fuseCalls.Load() != 0 || !env.server.IsRunning() {
				t.Fatalf("ordinary refusal mutated mounts/server: nfsCalls=%d fuseCalls=%d running=%v",
					nfsCalls, env.fuseCalls.Load(), env.server.IsRunning())
			}

			// 2. Forced shutdown finishes in bounded time, unmounts both NFS and
			// FUSE, and preserves the unfinished save durably on disk.
			start = time.Now()
			forced := dispatchServingRequest(servicecontrol.Request{
				Version: 1,
				Build:   version.Commit,
				Method:  "shutdown-forced",
			})
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Fatalf("forced offline shutdown took %v, want bounded stop", elapsed)
			}
			if forced.Error != "" || forced.Int != 1 {
				t.Fatalf("forced offline shutdown = %+v (outcome=%+v), want Int=1", forced, lastShutdownOutcome())
			}
			finalOut := lastShutdownOutcome()
			if !finalOut.Complete || finalOut.Reason != shutdownReasonComplete || len(finalOut.RemainingMounts) != 0 {
				t.Fatalf("final shutdown outcome = %+v, want complete with no remaining mounts", finalOut)
			}
			if rem := remainingOwnedMounts(); len(rem) != 0 {
				t.Fatalf("owned mounts remained after forced shutdown: %v", rem)
			}
			nfsCalls, hadDeadline, _ := env.nfsCtrl.stats()
			if nfsCalls != 1 || !hadDeadline || env.fuseCalls.Load() != 1 || !env.fuseEnd.Load() {
				t.Fatalf("expected bounded NFS unmount + fast FUSE stop: nfsCalls=%d deadline=%v fuseCalls=%d endNow=%v",
					nfsCalls, hadDeadline, env.fuseCalls.Load(), env.fuseEnd.Load())
			}

			// 3. Reopen the metadata DB from disk to prove the unfinished save
			// and its spool file bytes survived shutdown intact.
			reopened, err := metadata.Open(env.dbPath)
			if err != nil {
				t.Fatalf("reopen metadata DB: %v", err)
			}
			defer func() { _ = reopened.Close() }()
			rows, err := metadata.NewSpoolStore(reopened.DB()).ListForStatus(time.Now())
			if err != nil {
				t.Fatalf("ListForStatus after shutdown: %v", err)
			}
			if len(rows) != 1 || rows[0].NFSPath != relPath || rows[0].DrainState == metadata.DrainDone {
				t.Fatalf("preserved spool rows = %+v, want 1 unfinished row for %q", rows, relPath)
			}
			if state == "ready" && (rows[0].DrainState != metadata.DrainReady || rows[0].Size != int64(len(payload))) {
				t.Fatalf("ready spool row = %+v, want state=ready size=%d", *rows[0], len(payload))
			}
			gotBytes, err := os.ReadFile(rows[0].SpoolFile)
			if err != nil || string(gotBytes) != string(payload) {
				t.Fatalf("preserved spool file bytes = %q (%v), want %q", gotBytes, err, payload)
			}
		})
	}
}

// TestLIFE30OfflineShutdownWithActiveAndFailedWriteInPlace reproduces both
// offline write-in-place shutdown failure modes:
//  1. Failed in-place write leaving a durable online_mutations row and active
//     settling namespace operation (real-Mac a7r-app-log.gz repro).
//  2. Stalled offline backend drain/work unblocked by cutting the offline
//     FUSE/engine after shutdownOfflineCutWait.
func TestLIFE30OfflineShutdownWithActiveAndFailedWriteInPlace(t *testing.T) {
	t.Run("failed_in_place_write_with_durable_journal", func(t *testing.T) {
		env := newLife30BridgeEnv(t, true)

		// Seed an existing file in fuseDir and metadata.Store so OpenFile takes
		// the in-place write path.
		fullPath := filepath.Join(env.fuseDir, "w7.bin")
		initial := make([]byte, 8192)
		for i := range initial {
			initial[i] = byte(i % 251)
		}
		if err := os.WriteFile(fullPath, initial, 0o644); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Stat(fullPath)
		if err != nil {
			t.Fatal(err)
		}
		st, ok := fi.Sys().(*syscall.Stat_t)
		if !ok {
			t.Fatal("missing syscall.Stat_t for seeded file")
		}
		if err := env.store.Insert(metadata.MakeEntry("w7.bin", false, fi.Size(), fi.ModTime(), st.Ino)); err != nil {
			t.Fatal(err)
		}

		// Force the in-place write's publication and immediate settlement to
		// fail, leaving a durable online_mutations row and active settling op.
		if _, err := env.store.DB().Exec(`
			CREATE TRIGGER fail_w7_size BEFORE UPDATE OF size ON entries BEGIN SELECT RAISE(FAIL, 'offline publish failure'); END;
			CREATE TRIGGER fail_w7_settle BEFORE DELETE ON online_mutations BEGIN SELECT RAISE(FAIL, 'offline settle failure'); END
		`); err != nil {
			t.Fatal(err)
		}

		status, fs, _ := env.server.Handler().Mount(context.Background(), nil, nfslib.MountRequest{
			Dirpath: []byte(env.server.Handler().ExportPath()),
		})
		if status != nfslib.MountStatusOk || fs == nil {
			t.Fatalf("Mount = (%v, %v)", status, fs)
		}
		f, err := fs.OpenFile("w7.bin", os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenFile(w7.bin): %v", err)
		}
		_, writeErr := f.(io.WriterAt).WriteAt([]byte("cut-mid-write"), 0)
		closeErr := f.Close()
		if writeErr == nil && closeErr == nil {
			t.Fatal("expected in-place write to fail publication")
		}

		pin.SetOffline(true)
		shutdownOfflineBudget = 2 * time.Second
		shutdownOfflineCutWait = 80 * time.Millisecond

		start := time.Now()
		if got := shutdownServer(true); got != 1 {
			t.Fatalf("offline shutdown with failed in-place write = %d (outcome=%+v), want 1",
				got, lastShutdownOutcome())
		}
		if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
			t.Fatalf("offline shutdown took %v, want fast bounded stop", elapsed)
		}
		if rem := remainingOwnedMounts(); len(rem) != 0 {
			t.Fatalf("mounts remained after shutdown: %v", rem)
		}

		// Confirm the durable online_mutations row survived intact on disk.
		reopened, err := metadata.Open(env.dbPath)
		if err != nil {
			t.Fatalf("reopen metadata DB: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		var mutCount int
		if err := reopened.DB().QueryRow(`SELECT count(*) FROM online_mutations WHERE path = 'w7.bin'`).Scan(&mutCount); err != nil || mutCount == 0 {
			t.Fatalf("online_mutations row lost during shutdown: count=%d err=%v", mutCount, err)
		}
	})

	t.Run("stalled_offline_backend_work_cut_through", func(t *testing.T) {
		env := newLife30BridgeEnv(t, true)
		payload := []byte("queued upload stalled on offline engine")
		entry, err := env.spool.OpenWrite("/stalled-upload.bin")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entry.WriteAt(payload, 0); err != nil {
			t.Fatal(err)
		}
		if err := entry.Close(); err != nil {
			t.Fatal(err)
		}

		entered := make(chan struct{})
		backendCut := make(chan struct{})
		var cutOnce sync.Once
		t.Cleanup(func() { cutOnce.Do(func() { close(backendCut) }) })

		env.drainer.SetOnDrainCommit(func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
			close(entered)
			<-backendCut
			return metadata.DrainCommitResult{SpoolID: item.SpoolID, Done: false}, errors.New("offline backend ended")
		})
		env.drainer.Start()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("drainer worker did not reach stalled backend call")
		}

		// Cutting offline FUSE/engine unblocks the stalled backend call.
		stopManagedFUSE = func(got *health.FUSEManager) health.FUSEStopResult {
			env.fuseCalls.Add(1)
			env.fuseEnd.Store(got.EndNow())
			cutOnce.Do(func() { close(backendCut) })
			return health.FUSEStopResult{State: health.FUSEStopped}
		}

		pin.SetOffline(true)
		shutdownOfflineCutWait = 40 * time.Millisecond
		shutdownOfflineBudget = 2 * time.Second

		start := time.Now()
		if got := shutdownServer(true); got != 1 {
			t.Fatalf("offline shutdown with stalled backend = %d (outcome=%+v), want 1",
				got, lastShutdownOutcome())
		}
		if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
			t.Fatalf("offline shutdown took %v, want bounded cut-through", elapsed)
		}
		if env.fuseCalls.Load() != 1 || !env.fuseEnd.Load() {
			t.Fatalf("expected offline cut-through to stop FUSE with EndNow=true: calls=%d endNow=%v",
				env.fuseCalls.Load(), env.fuseEnd.Load())
		}
		if rem := remainingOwnedMounts(); len(rem) != 0 {
			t.Fatalf("mounts remained after cut-through shutdown: %v", rem)
		}

		// Verify the uncommitted upload row and spool bytes stayed intact.
		reopened, err := metadata.Open(env.dbPath)
		if err != nil {
			t.Fatalf("reopen metadata DB: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		rows, err := metadata.NewSpoolStore(reopened.DB()).ListForStatus(time.Now())
		if err != nil || len(rows) != 1 || rows[0].NFSPath != "/stalled-upload.bin" {
			t.Fatalf("uncommitted upload row lost: rows=%+v err=%v", rows, err)
		}
		gotBytes, err := os.ReadFile(rows[0].SpoolFile)
		if err != nil || string(gotBytes) != string(payload) {
			t.Fatalf("uncommitted upload bytes = %q (%v), want %q", gotBytes, err, payload)
		}
	})
}

// TestLIFE30ShutdownNeverSilentlyReportsCompleteWithRemainingMounts proves
// that shutdown never returns success (1) or a silent bare response while any
// owned NFS or FUSE mount remains mounted, and accurately reports only the
// mounts that actually remain.
func TestLIFE30ShutdownNeverSilentlyReportsCompleteWithRemainingMounts(t *testing.T) {
	t.Run("nfs_unmount_fails_retains_both_mounts", func(t *testing.T) {
		env := newLife30BridgeEnv(t, true)
		env.nfsCtrl.stopErr = errors.New("unmount failed: resource busy")
		pin.SetOffline(true)
		shutdownOfflineBudget = 2 * time.Second

		resp := dispatchServingRequest(servicecontrol.Request{
			Version: 1,
			Build:   version.Commit,
			Method:  "shutdown-forced",
		})
		if resp.Error != "" || resp.Int != 0 {
			t.Fatalf("shutdown with busy NFS = %+v, want Int=0 Error=''", resp)
		}
		if resp.Text == "" {
			t.Fatal("shutdown with busy NFS returned empty Text")
		}
		var out shutdownOutcome
		if err := json.Unmarshal([]byte(resp.Text), &out); err != nil {
			t.Fatalf("decode outcome JSON %q: %v", resp.Text, err)
		}
		wantMounts := []string{env.nfsPath, env.fuseDir}
		if out.Complete || out.Reason != shutdownReasonNFSMountRetained ||
			!reflect.DeepEqual(out.RemainingMounts, wantMounts) {
			t.Fatalf("outcome = %+v, want reason=%q mounts=%v",
				out, shutdownReasonNFSMountRetained, wantMounts)
		}
		if !strings.Contains(out.Detail, "resource busy") ||
			!strings.Contains(out.Detail, env.nfsPath) ||
			!strings.Contains(out.Detail, env.fuseDir) {
			t.Fatalf("detail missing error or mount paths: %q", out.Detail)
		}
		if env.fuseCalls.Load() != 0 {
			t.Fatalf("FUSE stop ran despite failed NFS unmount: calls=%d", env.fuseCalls.Load())
		}
	})

	t.Run("nfs_unmounts_but_fuse_remains", func(t *testing.T) {
		env := newLife30BridgeEnv(t, true)
		stopManagedFUSE = func(got *health.FUSEManager) health.FUSEStopResult {
			env.fuseCalls.Add(1)
			return health.FUSEStopResult{State: health.FUSEPresent, Detail: "fuse still mounted"}
		}
		pin.SetOffline(true)
		shutdownOfflineBudget = 2 * time.Second

		resp := dispatchServingRequest(servicecontrol.Request{
			Version: 1,
			Build:   version.Commit,
			Method:  "shutdown-forced",
		})
		if resp.Error != "" || resp.Int != 0 {
			t.Fatalf("shutdown with retained FUSE = %+v, want Int=0 Error=''", resp)
		}
		var out shutdownOutcome
		if err := json.Unmarshal([]byte(resp.Text), &out); err != nil {
			t.Fatalf("decode outcome JSON %q: %v", resp.Text, err)
		}
		wantMounts := []string{env.fuseDir}
		if out.Complete || out.Reason != shutdownReasonFUSERetained ||
			!reflect.DeepEqual(out.RemainingMounts, wantMounts) {
			t.Fatalf("outcome = %+v, want reason=%q mounts=%v",
				out, shutdownReasonFUSERetained, wantMounts)
		}
		if strings.Contains(out.Detail, env.nfsPath) || !strings.Contains(out.Detail, env.fuseDir) {
			t.Fatalf("detail should report only retained FUSE mount: %q", out.Detail)
		}
	})

	t.Run("cut_through_clears_stopped_fuse_before_quiesce_timeout", func(t *testing.T) {
		env := newLife30BridgeEnv(t, false)
		entry, err := env.spool.OpenWrite("/stuck-forever.bin")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entry.WriteAt([]byte("bytes"), 0); err != nil {
			t.Fatal(err)
		}
		if err := entry.Close(); err != nil {
			t.Fatal(err)
		}

		entered := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

		env.drainer.SetOnDrainCommit(func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
			close(entered)
			<-release
			return metadata.DrainCommitResult{SpoolID: item.SpoolID, Done: false}, nil
		})
		env.drainer.Start()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("worker did not enter blocked commit")
		}

		pin.SetOffline(true)
		shutdownOfflineCutWait = 30 * time.Millisecond
		shutdownOfflineBudget = 120 * time.Millisecond

		start := time.Now()
		if got := shutdownServer(true); got != 0 {
			t.Fatalf("shutdown with permanently blocked worker = %d, want 0", got)
		}
		if elapsed := time.Since(start); elapsed > 1*time.Second {
			t.Fatalf("bounded timeout took %v, want <= 1s", elapsed)
		}
		out := lastShutdownOutcome()
		if out.Complete || len(out.RemainingMounts) != 0 {
			t.Fatalf("outcome = %+v, want Complete=false and zero remaining mounts after NFS+FUSE stopped", out)
		}
		releaseOnce.Do(func() { close(release) })
	})
}

// TestLIFE30StickyEndNowResetOnOnlineRetry verifies that a failed offline
// shutdown never leaves FUSEManager.EndNow sticky when a later healthy online
// shutdown retries on the same retained FUSEManager.
func TestLIFE30StickyEndNowResetOnOnlineRetry(t *testing.T) {
	_ = newLife30BridgeEnv(t, true)
	var (
		mu         sync.Mutex
		seenEndNow []bool
	)
	stopManagedFUSE = func(got *health.FUSEManager) health.FUSEStopResult {
		mu.Lock()
		seenEndNow = append(seenEndNow, got.EndNow())
		attempt := len(seenEndNow)
		mu.Unlock()
		if attempt == 1 {
			return health.FUSEStopResult{State: health.FUSEPresent, Detail: "busy offline"}
		}
		return health.FUSEStopResult{State: health.FUSEStopped}
	}

	// Attempt 1: offline stop fails to stop FUSE with EndNow=true.
	pin.SetOffline(true)
	if got := shutdownServer(true); got != 0 {
		t.Fatalf("first offline stop = %d, want 0", got)
	}

	// Attempt 2: back online; retry must reset EndNow=false before stopping FUSE.
	pin.SetOffline(false)
	if got := shutdownServer(true); got != 1 {
		t.Fatalf("online retry = %d (outcome=%+v), want 1", got, lastShutdownOutcome())
	}

	mu.Lock()
	gotFlags := append([]bool(nil), seenEndNow...)
	mu.Unlock()
	wantFlags := []bool{true, false}
	if !reflect.DeepEqual(gotFlags, wantFlags) {
		t.Fatalf("FUSEManager.EndNow across offline fail -> online retry = %v, want %v", gotFlags, wantFlags)
	}
}

// TestLIFE30TOCTOUSaveDuringUnmountRefusesOrdinaryShutdown verifies that a
// write or SQLite verification error occurring between the pre-unmount check
// and NFS unmount never silently returns complete=1 on allowPending=false.
func TestLIFE30TOCTOUSaveDuringUnmountRefusesOrdinaryShutdown(t *testing.T) {
	t.Run("late_save_during_unmount", func(t *testing.T) {
		env := newLife30BridgeEnv(t, true)
		payload := []byte("arrived mid-unmount")
		const relPath = "/toctou-late-save.txt"

		env.nfsCtrl.onStop = func(context.Context, time.Duration) error {
			entry, err := env.spool.OpenWrite(relPath)
			if err != nil {
				return err
			}
			if _, err := entry.WriteAt(payload, 0); err != nil {
				_ = entry.Close()
				return err
			}
			return entry.Close()
		}

		// Ordinary shutdown must refuse with uploads_pending and report the
		// still-mounted FUSE path (NFS is already unmounted).
		if got := shutdownServer(false); got != 0 {
			t.Fatalf("ordinary shutdown with TOCTOU save = %d, want 0", got)
		}
		out := lastShutdownOutcome()
		if out.Complete || out.Reason != shutdownReasonUploadsPending ||
			!reflect.DeepEqual(out.RemainingMounts, []string{env.fuseDir}) {
			t.Fatalf("TOCTOU shutdown outcome = %+v, want reason=%q mounts=[%s]",
				out, shutdownReasonUploadsPending, env.fuseDir)
		}

		// Forced retry completes cleanly and preserves the late save on disk.
		if got := shutdownServer(true); got != 1 {
			t.Fatalf("forced retry after TOCTOU = %d (outcome=%+v), want 1", got, lastShutdownOutcome())
		}
		reopened, err := metadata.Open(env.dbPath)
		if err != nil {
			t.Fatalf("reopen metadata DB: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		rows, err := metadata.NewSpoolStore(reopened.DB()).ListForStatus(time.Now())
		if err != nil || len(rows) != 1 || rows[0].NFSPath != relPath {
			t.Fatalf("TOCTOU save lost: rows=%+v err=%v", rows, err)
		}
		gotBytes, err := os.ReadFile(rows[0].SpoolFile)
		if err != nil || string(gotBytes) != string(payload) {
			t.Fatalf("TOCTOU bytes = %q (%v), want %q", gotBytes, err, payload)
		}
	})

	t.Run("sqlite_error_during_unmount", func(t *testing.T) {
		env := newLife30BridgeEnv(t, true)
		env.nfsCtrl.onStop = func(context.Context, time.Duration) error {
			_, err := env.store.DB().Exec(`DROP TABLE spool_entries`)
			return err
		}
		if got := shutdownServer(false); got != 0 {
			t.Fatalf("ordinary shutdown with post-unmount SQLite error = %d, want 0", got)
		}
		out := lastShutdownOutcome()
		if out.Complete || out.Reason != shutdownReasonUploadsPending {
			t.Fatalf("outcome = %+v, want uploads_pending refusal", out)
		}
	})
}

type boundedOwnerManager struct {
	mu          sync.Mutex
	endNowCalls []bool
	budgets     []time.Duration
	failFirst   bool
	stops       int
}

func (m *boundedOwnerManager) OwnerSnapshot() health.FUSEOwnerSnapshot {
	return health.FUSEOwnerSnapshot{}
}
func (m *boundedOwnerManager) Mount() error  { return errors.New("not used") }
func (m *boundedOwnerManager) StartMonitor() {}
func (m *boundedOwnerManager) SetEndNow(on bool) {
	m.mu.Lock()
	m.endNowCalls = append(m.endNowCalls, on)
	m.mu.Unlock()
}
func (m *boundedOwnerManager) StopWithin(budget time.Duration) health.FUSEStopResult {
	m.mu.Lock()
	m.budgets = append(m.budgets, budget)
	m.stops++
	fail := m.failFirst && m.stops == 1
	m.mu.Unlock()
	if fail {
		return health.FUSEStopResult{State: health.FUSEPresent, Detail: "fixture busy"}
	}
	return health.FUSEStopResult{State: health.FUSEStopped}
}
func (m *boundedOwnerManager) Stop() health.FUSEStopResult {
	return m.StopWithin(0)
}

// TestLIFE30VolumeOwnerStopPropagatesFastAndBudget verifies that ownerFacade.stop
// forwards the offline fast flag and remaining budget to --volume-owner's
// "stop" RPC, and resets SetEndNow(false) on a subsequent online retry.
func TestLIFE30VolumeOwnerStopPropagatesFastAndBudget(t *testing.T) {
	pin.SetOffline(false)
	pin.SetAutoOffline(false, "")
	t.Cleanup(func() {
		pin.SetOffline(false)
		pin.SetAutoOffline(false, "")
	})

	o, err := newVolumeOwner(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	o.config = "selected-config"
	mgr := &boundedOwnerManager{failFirst: true}
	o.manager, o.status = mgr, mgr

	sockDir, err := os.MkdirTemp(os.TempDir(), "vo-life30-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "o.sock")
	srv, err := servicecontrol.Listen(sockPath)
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(o.dispatch) }()
	t.Cleanup(func() {
		_ = srv.Close()
		select {
		case <-served:
		case <-time.After(time.Second):
			t.Error("owner listener not joined")
		}
	})

	intent := volumeOwnerIntent{Instance: o.instance, Root: o.root, ConfigDigest: o.config}
	facade := &ownerFacade{
		intent: intent,
		client: &volumeOwnerClient{path: sockPath, instance: o.instance, digest: o.config, root: o.root},
	}

	// 1. Offline fast stop with 4 s timeout fails once: verify fast=true and
	// budget passed inside the 4 s timeout.
	facade.setStopOptions(true, 4*time.Second)
	if _, err := facade.stop("00112233445566778899aabbccddeef1"); err == nil {
		t.Fatal("first offline owner stop unexpectedly succeeded")
	}

	// 2. Subsequent online retry with a fresh stop ID resets SetEndNow(false).
	facade.setStopOptions(false, 0)
	if _, err := facade.stop("00112233445566778899aabbccddeef2"); err != nil {
		t.Fatalf("second online owner stop failed: %v", err)
	}

	mgr.mu.Lock()
	endNow := append([]bool(nil), mgr.endNowCalls...)
	budgets := append([]time.Duration(nil), mgr.budgets...)
	mgr.mu.Unlock()
	if !reflect.DeepEqual(endNow, []bool{true, false}) {
		t.Fatalf("volumeOwner SetEndNow sequence = %v, want [true false]", endNow)
	}
	if len(budgets) != 2 || budgets[0] <= 0 || budgets[0] >= 4*time.Second || budgets[1] != 0 {
		t.Fatalf("volumeOwner StopWithin budgets = %v, want [(0, 4s), 0]", budgets)
	}
}

// TestLIFE30FinalInvariantCatchesRetainedMountBeforeClosingStores verifies that
// the final retained-mount invariant runs before stores are closed or mount
// globals are cleared, refusing complete=1 if any mount path remains.
func TestLIFE30FinalInvariantCatchesRetainedMountBeforeClosingStores(t *testing.T) {
	store, err := metadata.Open(filepath.Join(t.TempDir(), "metadata.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}

	oldServing := servingProcessMode.Load()
	oldOutcome := lastShutdownOutcome()
	globalMu.Lock()
	if globalStore != nil || globalFUSE != nil || globalOwner != nil || globalServer != nil ||
		globalNFSController != nil || globalMountPath != "" || globalStopPending {
		globalMu.Unlock()
		t.Fatal("fixture requires idle bridge globals")
	}
	oldFUSEPath := globalFUSEPath
	globalStore = store
	globalFUSEPath = "/stale/unowned-fuse-mount"
	globalMu.Unlock()
	servingProcessMode.Store(false)
	t.Cleanup(func() {
		servingProcessMode.Store(oldServing)
		recordShutdownOutcome(oldOutcome)
		globalMu.Lock()
		globalStore = nil
		globalFUSEPath = oldFUSEPath
		globalStopPending = false
		globalMu.Unlock()
	})

	if got := shutdownServer(true); got != 0 {
		t.Fatalf("shutdown with lingering globalFUSEPath = %d, want 0", got)
	}
	out := lastShutdownOutcome()
	if out.Complete || !reflect.DeepEqual(out.RemainingMounts, []string{"/stale/unowned-fuse-mount"}) {
		t.Fatalf("outcome = %+v, want RemainingMounts=[/stale/unowned-fuse-mount]", out)
	}
	if err := store.DB().Ping(); err != nil {
		t.Fatalf("store was closed despite lingering mount invariant failure: %v", err)
	}
}
