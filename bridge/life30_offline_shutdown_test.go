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
