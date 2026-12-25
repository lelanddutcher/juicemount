package nfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// newTestDrainer wires up a SpoolStore + Drainer with a temp dir
// playing the role of the FUSE root. drainOne's "copy to FUSE" lands
// in that temp dir.

// drainPassDeadline is every DrainOnceForTest pass's context: a hang detector,
// not a latency budget. A drain makes fsynced file and SQLite commits and,
// with leases wired, round trips to the lease server whose own timeout is 2 s;
// on the race lane a single spool commit has taken over 600 ms. Budgets of
// 1 to 5 s ran out there with every drain still progressing, and the panic
// took the rest of the package with it. A test that needs a drain to finish
// within some bound must measure that bound itself.
const drainPassDeadline = time.Minute

func newTestDrainer(t *testing.T, cfg DrainerConfig) (*SpoolStore, *Drainer) {
	t.Helper()
	store, err := metadata.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	meta := metadata.NewSpoolStore(store.DB())
	spool, err := NewSpoolStore(t.TempDir(), 0, meta)
	if err != nil {
		t.Fatal(err)
	}
	spool.capCeiling.Store(int64(1) << 50)
	spool.diskAvailAt.Store(time.Now().UnixNano())
	store.SetSpoolStore(meta)
	fuseRoot := t.TempDir()
	cfg.FuseRoot = fuseRoot
	// Fast backoff for tests.
	if cfg.BackoffBase == 0 {
		cfg.BackoffBase = 5 * time.Millisecond
	}
	if cfg.PollFallback == 0 {
		cfg.PollFallback = 100 * time.Millisecond
	}
	d, err := NewDrainer(spool, cfg)
	if err != nil {
		t.Fatalf("new drainer: %v", err)
	}
	// These copy/lifecycle unit tests write directly to the spool without an
	// NFS CREATE. Supply its missing fixture mirror before exercising the real
	// transaction. Cancellation/ownership tests use production-wired handlers
	// and never this fixture publisher.
	d.SetOnDrainCommit(func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
		if store.LookupByPath(item.NFSPath) == nil {
			if err := store.Insert(metadata.MakeEntry(item.NFSPath, false, 0, time.Now(), uint64(item.SpoolID))); err != nil {
				return metadata.DrainCommitResult{}, err
			}
		}
		return store.DrainComplete(item)
	})
	return spool, d
}

func writeSpoolEntry(t *testing.T, s *SpoolStore, nfsPath string, payload []byte) *SpoolEntry {
	t.Helper()
	e, err := s.OpenWrite(nfsPath)
	if err != nil {
		t.Fatalf("open write %s: %v", nfsPath, err)
	}
	if _, err := e.WriteAt(payload, 0); err != nil {
		t.Fatalf("write %s: %v", nfsPath, err)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("close %s: %v", nfsPath, err)
	}
	return e
}

func TestDrainerHappyPath(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})

	payload := []byte("a sample file's worth of bytes")
	e := writeSpoolEntry(t, spool, "/Films/clip.mov", payload)

	ctx, cancel := context.WithTimeout(context.Background(), drainPassDeadline)
	defer cancel()
	n := d.DrainOnceForTest(ctx)
	if n != 1 {
		t.Fatalf("expected 1 row processed, got %d", n)
	}

	// File should exist at FuseRoot/Films/clip.mov.
	dest := filepath.Join(d.fuseRoot, "Films/clip.mov")
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Errorf("dest content mismatch: got %q, want %q", got, payload)
	}

	// SQL row should be done.
	row, _ := spool.Meta().Get(e.ID())
	if row.DrainState != metadata.DrainDone {
		t.Errorf("state=%q, want done", row.DrainState)
	}

	// Spool file should be removed.
	if _, err := os.Stat(e.SpoolFilePath()); !os.IsNotExist(err) {
		t.Errorf("spool file should be deleted: stat err=%v", err)
	}

	// Capacity should be released.
	used, _ := spool.Capacity()
	if used != 0 {
		t.Errorf("used=%d, want 0", used)
	}

	// Index entry should be gone.
	if _, ok := spool.LookupActive("/Films/clip.mov"); ok {
		t.Errorf("index entry should be removed after drain")
	}

	// Metrics.
	if d.Metrics().DrainsSucceeded.Load() != 1 {
		t.Errorf("succeeded=%d, want 1", d.Metrics().DrainsSucceeded.Load())
	}
	if d.Metrics().BytesDrained.Load() != int64(len(payload)) {
		t.Errorf("bytes=%d, want %d", d.Metrics().BytesDrained.Load(), len(payload))
	}
}

// TestDrainerReplacesReadOnlyRegularDestination was removed with
// retryCreateAfterPermission (H-8): replacing a read-only destination required
// deleting it first. See TestDrainPermissionCaseNeverRemovesReadOnlyDestination.

// The former permission retry removed and recreated dest; os.Create also
// wrote THROUGH a symlink at dest into its target. The stage install replaces
// the directory entry and never opens dest, so a symlink target is untouched.
func TestDrainNeverWritesThroughDestinationSymlink(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})
	target := filepath.Join(t.TempDir(), "target")
	if err := os.WriteFile(target, []byte("keep-me"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(d.fuseRoot, "destination")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	writeSpoolEntry(t, spool, "/destination", []byte("drained-bytes"))
	ctx, cancel := context.WithTimeout(context.Background(), drainPassDeadline)
	defer cancel()
	if n := d.DrainOnceForTest(ctx); n != 1 {
		t.Fatalf("processed=%d, want 1", n)
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != "keep-me" {
		t.Fatalf("symlink target changed: %q err=%v", got, err)
	}
}

// TestDrainerLastDrainSuccessStamp is the fix-(a) producer-side gate (task #66
// salvage): the drainer must stamp LastDrainSuccess ONLY on a COMPLETED drain
// (a real MinIO PUT landed and the row was marked done) — never before. The
// reachability monitor reads this to suppress a probe-dial false-failure during
// uplink saturation; stamping on anything but a genuine success would make the
// override mask a REAL outage, so the "zero before any success" half of this
// test is as load-bearing as the "fresh after success" half.
func TestDrainerLastDrainSuccessStamp(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})

	// Before any drain: zero (the override hook must treat this as "never").
	if !d.LastDrainSuccess().IsZero() {
		t.Fatalf("LastDrainSuccess must be zero before any drain, got %v", d.LastDrainSuccess())
	}

	writeSpoolEntry(t, spool, "/Films/clip.mov", []byte("a sample file's worth of bytes"))

	before := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), drainPassDeadline)
	defer cancel()
	if n := d.DrainOnceForTest(ctx); n != 1 {
		t.Fatalf("expected 1 row processed, got %d", n)
	}
	after := time.Now()

	if d.Metrics().DrainsSucceeded.Load() != 1 {
		t.Fatalf("precondition: succeeded=%d, want 1", d.Metrics().DrainsSucceeded.Load())
	}
	last := d.LastDrainSuccess()
	if last.IsZero() {
		t.Fatal("LastDrainSuccess still zero after a completed drain — stamp missing")
	}
	// The stamp must fall within the drain window (proves it was set at the
	// success site, not at construction or some unrelated time).
	if last.Before(before.Add(-time.Second)) || last.After(after.Add(time.Second)) {
		t.Errorf("LastDrainSuccess=%v outside the drain window [%v, %v]", last, before, after)
	}
}

func TestDrainerWorkerPoolBounded(t *testing.T) {
	// SmallWorkers: -1 disables the small-row lane, so this keeps testing what
	// it always tested: the MEDIA lane honours Workers. Without it the 1-byte
	// entries below would take the small lane and peak at Workers+SmallWorkers,
	// which is the new bound and is asserted separately in
	// TestDrainerTotalConcurrencyIsMediaPlusSmall.
	spool, d := newTestDrainer(t, DrainerConfig{Workers: 2, SmallWorkers: -1})

	// 8 entries, but only 2 workers should be active concurrently.
	for i := 0; i < 8; i++ {
		writeSpoolEntry(t, spool, "/file"+strconv.Itoa(i), []byte("x"))
	}

	// Watch InFlight metric while DrainOnceForTest runs.
	peak := int64(0)
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			cur := d.Metrics().InFlight.Load()
			if cur > peak {
				peak = cur
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), drainPassDeadline)
	defer cancel()
	_ = d.DrainOnceForTest(ctx)
	close(stop)

	// Peak InFlight should never have exceeded the worker cap.
	if peak > 2 {
		t.Errorf("InFlight peaked at %d, expected <= 2 (worker cap)", peak)
	}
}

func TestDrainerTransientFailureRetries(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{
		MaxAttempts: 3,
		BackoffBase: 2 * time.Millisecond,
	})

	// Create a ready entry, then make the destination parent read-only
	// so the first drain attempts fail.
	payload := []byte("retry-me")
	e := writeSpoolEntry(t, spool, "/sub/retry.bin", payload)

	// Make the fuse root dir non-writable so MkdirAll for the parent
	// directory fails the FIRST time. We restore writability after
	// one round so the second attempt succeeds.
	if err := os.Chmod(d.fuseRoot, 0o500); err != nil {
		t.Fatalf("chmod: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), drainPassDeadline)
	defer cancel()
	_ = d.DrainOnceForTest(ctx)

	// First attempt should have failed and the row should be back to
	// ready with attempts bumped.
	row, _ := spool.Meta().Get(e.ID())
	if row.DrainAttempts < 1 {
		t.Errorf("attempts=%d, want >= 1", row.DrainAttempts)
	}
	if row.DrainState != metadata.DrainReady {
		t.Errorf("after transient fail, state=%q, want ready", row.DrainState)
	}
	if row.LastError == "" {
		t.Errorf("last_error should be populated")
	}

	// Restore writability and drain again.
	if err := os.Chmod(d.fuseRoot, 0o755); err != nil {
		t.Fatalf("chmod restore: %v", err)
	}
	_ = d.DrainOnceForTest(ctx)
	row, _ = spool.Meta().Get(e.ID())
	if row.DrainState != metadata.DrainDone {
		t.Errorf("after recovery, state=%q, want done", row.DrainState)
	}
}

func TestDrainerExhaustsRetries(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{
		MaxAttempts: 2,
		BackoffBase: 1 * time.Millisecond,
	})

	payload := []byte("doomed")
	e := writeSpoolEntry(t, spool, "/doomed.bin", payload)

	// Permanently break the fuse root.
	if err := os.Chmod(d.fuseRoot, 0o500); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(d.fuseRoot, 0o755) })

	ctx, cancel := context.WithTimeout(context.Background(), drainPassDeadline)
	defer cancel()
	// Drain twice — first attempt retries, second hits MaxAttempts.
	_ = d.DrainOnceForTest(ctx)
	_ = d.DrainOnceForTest(ctx)

	row, _ := spool.Meta().Get(e.ID())
	if row.DrainState != metadata.DrainFailed {
		t.Errorf("state=%q, want failed after exhausting retries", row.DrainState)
	}
	if d.Metrics().DrainsFailed.Load() == 0 {
		t.Errorf("DrainsFailed counter should be > 0")
	}
}

// TestDrainerInfraUnavailableDoesNotExhaustAttempts proves a FUSE-mount
// outage (ENXIO "device not configured", ENODEV, ENOTCONN) never spends the
// per-file retry budget. Even at the attempt ceiling — where a normal
// transient error would go permanent — an infra-unavailable failTransient must
// requeue the row to `ready` and NOT mark it failed. Losing a photo to a
// transient unmount window is exactly the loss this guards against.
func TestDrainerInfraUnavailableDoesNotExhaustAttempts(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{MaxAttempts: 2, BackoffBase: 1 * time.Millisecond})
	e := writeSpoolEntry(t, spool, "/DCIM/100CANON/IMG_0003.CR3", []byte("intact photo bytes"))

	// Claim it (draining), as a real drain attempt would, then drive it to the
	// attempt ceiling so a NORMAL transient failure would go permanent.
	if _, err := spool.Meta().MarkDraining(e.ID()); err != nil {
		t.Fatalf("mark draining: %v", err)
	}
	row, err := spool.Meta().Get(e.ID())
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	row.DrainAttempts = d.maxAttempts // one more bump on the normal path = permanent

	// Wrap an ENXIO PathError exactly as os.MkdirAll on a dead FUSE mount would,
	// then through the same fmt.Errorf("%w") the drain uses.
	enxio := &os.PathError{Op: "mkdir", Path: d.fuseRoot, Err: syscall.ENXIO}
	d.failTransient(row, fmt.Errorf("mkdir parent: %w", enxio))

	got, _ := spool.Meta().Get(e.ID())
	if got.DrainState != metadata.DrainReady {
		t.Errorf("state=%q, want ready (infra outage must requeue, not fail the photo)", got.DrainState)
	}
	if d.Metrics().DrainsFailed.Load() != 0 {
		t.Errorf("DrainsFailed=%d, want 0 (no permanent failure on a FUSE outage)", d.Metrics().DrainsFailed.Load())
	}
	// The spool file — the only durable copy — must still be intact.
	if _, err := os.Stat(e.SpoolFilePath()); err != nil {
		t.Errorf("spool file must survive an infra outage: %v", err)
	}
}

// TestIsInfraUnavailable table-checks the FUSE-outage error classifier across
// the wrapped *os.PathError → syscall.Errno chain the drain produces.
func TestIsInfraUnavailable(t *testing.T) {
	wrap := func(e syscall.Errno) error {
		return fmt.Errorf("mkdir parent: %w", &os.PathError{Op: "mkdir", Path: "/x", Err: e})
	}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"enxio-device-not-configured", wrap(syscall.ENXIO), true},
		{"enodev", wrap(syscall.ENODEV), true},
		{"enotconn", wrap(syscall.ENOTCONN), true},
		{"enospc-not-infra", wrap(syscall.ENOSPC), false},
		{"eacces-not-infra", wrap(syscall.EACCES), false},
		{"plain-error", fmt.Errorf("size mismatch: expected 10 got 5"), false},
		{"nil", nil, false},
	}
	for _, c := range cases {
		if got := isInfraUnavailable(c.err); got != c.want {
			t.Errorf("%s: isInfraUnavailable=%v, want %v", c.name, got, c.want)
		}
	}
}

func TestDrainerMissingSpoolFileMarksFailed(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})

	e := writeSpoolEntry(t, spool, "/gone.bin", []byte("about to disappear"))

	// Delete the spool file out from under the drainer.
	if err := os.Remove(e.SpoolFilePath()); err != nil {
		t.Fatalf("rm: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), drainPassDeadline)
	defer cancel()
	_ = d.DrainOnceForTest(ctx)

	row, _ := spool.Meta().Get(e.ID())
	if row.DrainState != metadata.DrainFailed {
		t.Errorf("state=%q, want failed (spool file missing)", row.DrainState)
	}
	if row.LastError == "" {
		t.Errorf("last_error should be set")
	}
}

func TestDrainerSHAMismatchQuarantines(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})

	payload := []byte("genuine content")
	e := writeSpoolEntry(t, spool, "/corrupt.bin", payload)

	// Verify the streaming SHA was set (this was a sequential write).
	if e.SHA256() == nil {
		t.Fatal("expected streaming SHA to be set")
	}

	// Corrupt the spool file on disk so drain's re-read SHA mismatches
	// the stored streaming SHA.
	if err := os.WriteFile(e.SpoolFilePath(), []byte("CORRUPTED!!!!!!"), 0o600); err != nil {
		t.Fatalf("corrupt: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), drainPassDeadline)
	defer cancel()
	_ = d.DrainOnceForTest(ctx)

	row, _ := spool.Meta().Get(e.ID())
	if row.DrainState != metadata.DrainFailed {
		t.Errorf("state=%q, want failed (sha mismatch)", row.DrainState)
	}
	if d.Metrics().Quarantined.Load() != 1 {
		t.Errorf("Quarantined=%d, want 1", d.Metrics().Quarantined.Load())
	}

	// Spool file should be moved to quarantine/, not deleted.
	quarantineFile := filepath.Join(spool.Root(), "quarantine", filepath.Base(e.SpoolFilePath()))
	if _, err := os.Stat(quarantineFile); err != nil {
		t.Errorf("quarantined file not at %s: %v", quarantineFile, err)
	}
	// Destination FUSE file should be removed (the bad bytes we wrote).
	dest := filepath.Join(d.fuseRoot, "corrupt.bin")
	if _, err := os.Stat(dest); !os.IsNotExist(err) {
		t.Errorf("corrupt fuse write should have been removed: stat err=%v", err)
	}
}

func TestDrainerOutOfOrderWritesVerifiedViaDiskSHA(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})

	// Write out of order so the STREAMING SHA is invalidated.
	e, _ := spool.OpenWrite("/sparse.bin")
	if _, err := e.WriteAt([]byte("part2"), 5); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := e.WriteAt([]byte("FIRST"), 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if e.SHA256() != nil {
		t.Fatal("expected STREAMING SHA to be nil due to out-of-order writes")
	}
	// DATA-INTEGRITY FIX: finalize derives a reference SHA from the on-disk file
	// when the streaming hash was invalidated, so the row carries a sha and the
	// drainer VERIFIES the out-of-order file (it previously drained unverified).
	row, _ := spool.Meta().Get(e.ID())
	if row.SHA256 == nil {
		t.Fatal("SQL sha should be the disk-derived reference for out-of-order writes (drainer must verify)")
	}

	ctx, cancel := context.WithTimeout(context.Background(), drainPassDeadline)
	defer cancel()
	_ = d.DrainOnceForTest(ctx)

	// With the disk-derived SHA, the drain verifies (spool-disk + FUSE at-rest
	// both match) and succeeds — the content is intact.
	row, _ = spool.Meta().Get(e.ID())
	if row.DrainState != metadata.DrainDone {
		t.Errorf("state=%q, want done (verified out-of-order drain)", row.DrainState)
	}

	// Verify the actual destination file has the right content.
	dest := filepath.Join(d.fuseRoot, "sparse.bin")
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	want := []byte("FIRSTpart2")
	if !bytes.Equal(got, want) {
		t.Errorf("dest=%q, want %q", got, want)
	}
}

func TestDrainerStopWaitsForInFlight(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{Workers: 2})

	// Pre-populate a few entries.
	for i := 0; i < 4; i++ {
		writeSpoolEntry(t, spool, "/stop"+strconv.Itoa(i), make([]byte, 4096))
	}

	d.Start()
	// Wait until the dispatcher has claimed work. A fixed 50ms sleep flaked
	// under -race at base (2/40) when no drain had started before Stop.
	deadline := time.Now().Add(5 * time.Second)
	for d.Metrics().DrainsAttempted.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	if !d.Stop(2 * time.Second) {
		t.Errorf("Stop should have completed within deadline")
	}

	// All metrics should add up.
	succeeded := d.Metrics().DrainsSucceeded.Load()
	if succeeded == 0 {
		t.Errorf("expected some drains to succeed, got 0")
	}
}

func TestDrainerStopIdempotent(t *testing.T) {
	_, d := newTestDrainer(t, DrainerConfig{})
	d.Start()
	if !d.Stop(1 * time.Second) {
		t.Errorf("first Stop should return true")
	}
	if !d.Stop(1 * time.Second) {
		t.Errorf("second Stop should also return true (no-op)")
	}
}

func TestDrainerStopDeadlineIncludesBlockedDispatcher(t *testing.T) {
	t.Setenv("JM_DRAIN_BATCH_INSERT", "1")
	_, d := newTestDrainer(t, DrainerConfig{})
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	// A pending batch without a timer makes the dispatcher the only possible
	// caller of this flush. No worker needs to be running for Stop to block.
	d.batch.pending = []pendingDrain{{row: &metadata.SpoolRow{ID: 1}}}
	d.SetOnBatchDrainComplete(func([]metadata.DrainCommitItem) ([]metadata.DrainCommitResult, error) {
		close(entered)
		<-release
		return []metadata.DrainCommitResult{{SpoolID: 1, Done: false}}, nil
	})
	d.Start()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("dispatcher did not enter batch flush")
	}
	start := time.Now()
	if d.Stop(30 * time.Millisecond) {
		t.Fatal("Stop claimed success while dispatcher was blocked")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("Stop exceeded dispatcher deadline: %s", elapsed)
	}
	if d.Stop(0) {
		t.Fatal("repeated Stop claimed success while dispatcher was blocked")
	}
	releaseOnce.Do(func() { close(release) })
	if !d.Stop(time.Second) {
		t.Fatal("Stop did not observe dispatcher completion after release")
	}
}

// blockedWorkerWait bounds the drain work around the blocked size publish in
// TestDrainerStopDeadlineIncludesBlockedWorker: the dispatch, claim, copy
// and drain commit before it (several SQLite statements and commits, plus
// fsyncs) and the completion after it. It measures how fast SQLite and the
// disk run, not the Stop contract: under -race on a loaded lane one run
// spent 0.74 s on the test's own setup (Open and one spool write) and then
// missed a 1 s bound for the dispatch. A drainer that never reaches the
// hook, or a Stop that never sees the worker finish, still fails here.
const blockedWorkerWait = 30 * time.Second

func TestDrainerStopDeadlineIncludesBlockedWorker(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})
	writeSpoolEntry(t, spool, "/blocked-worker.bin", []byte("durable bytes"))
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	d.SetOnSizeReady(func(string, int64, time.Time) {
		close(entered)
		<-release
	})
	d.Start()
	select {
	case <-entered:
	case <-time.After(blockedWorkerWait):
		t.Fatal("worker did not enter size publish")
	}
	if d.Stop(30 * time.Millisecond) {
		t.Fatal("Stop claimed success while worker was blocked")
	}
	if d.Stop(0) {
		t.Fatal("repeated Stop claimed success while worker was blocked")
	}
	releaseOnce.Do(func() { close(release) })
	if !d.Stop(blockedWorkerWait) {
		t.Fatal("Stop did not observe worker completion after release")
	}
}

// TestDrainerHashSpoolFileMatchesStreaming verifies the spool_sha.go
// helper agrees with the streaming hasher on sequential writes.
func TestDrainerHashSpoolFileMatchesStreaming(t *testing.T) {
	spool := newTestSpoolStore(t, 0)
	payload := []byte("the quick brown fox jumps over the lazy juicemount")
	e := writeSpoolEntry(t, spool, "/agree.bin", payload)

	streamingSHA := e.SHA256()
	if streamingSHA == nil {
		t.Fatal("streaming SHA should be set for sequential write")
	}

	diskSHA, n, err := hashSpoolFile(e.SpoolFilePath())
	if err != nil {
		t.Fatalf("hash from disk: %v", err)
	}
	if n != int64(len(payload)) {
		t.Errorf("hashed bytes=%d, want %d", n, len(payload))
	}
	if !bytes.Equal(streamingSHA, diskSHA) {
		t.Errorf("streaming SHA disagrees with disk SHA")
	}

	// And sanity-check against crypto/sha256 directly.
	expect := sha256.Sum256(payload)
	if !bytes.Equal(diskSHA, expect[:]) {
		t.Errorf("disk SHA disagrees with crypto/sha256 of source")
	}
}

func TestDrainerNewDrainerValidation(t *testing.T) {
	spool := newTestSpoolStore(t, 0)
	if _, err := NewDrainer(nil, DrainerConfig{FuseRoot: "/x"}); err == nil {
		t.Errorf("expected nil-spool error")
	}
	if _, err := NewDrainer(spool, DrainerConfig{}); err == nil {
		t.Errorf("expected missing-FuseRoot error")
	}
}

// A stop ends JuiceFS under an upload. The error is ours: it must not cost the
// save one of its attempts, or some quits in a row would give it up.
func TestDrainerFailureWhileTheVolumeEndsCostsNoAttempt(t *testing.T) {
	defer pin.ResetFUSEIdentityForTest()
	for _, ending := range []bool{false, true} {
		pin.ResetFUSEIdentityForTest()
		spool, d := newTestDrainer(t, DrainerConfig{MaxAttempts: 3})
		e := writeSpoolEntry(t, spool, "/ends.bin", []byte("frames"))
		row, err := spool.Meta().Get(e.ID())
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := spool.Meta().MarkDraining(row.ID); err != nil || !ok {
			t.Fatal(ok, err)
		}
		if ending {
			pin.EndFUSEIdentity()
		}
		d.failTransient(row, fmt.Errorf("copy to fuse: %w", syscall.EIO))
		got, err := spool.Meta().Get(e.ID())
		if err != nil || got.DrainState != metadata.DrainReady || (got.DrainAttempts == 0) != ending {
			t.Fatalf("ending=%v: %+v %v", ending, got, err)
		}
	}
}
