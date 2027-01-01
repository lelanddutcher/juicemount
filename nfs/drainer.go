package nfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

// Drainer copies ready spool entries into the JuiceFS FUSE mount.
//
// Design:
//   - A single dispatcher goroutine pulls batches of ready rows from
//     metadata.SpoolStore.ListReady. For each row it atomically claims
//     (metadata.MarkDraining) and hands off to a worker goroutine.
//   - Worker concurrency is bounded by a semaphore (default 4).
//   - On worker failure: bump drain_attempts via SpoolStore.MarkDrainRetry
//     and back off exponentially. After MaxAttempts the row is marked
//     `failed` and stays there until manual recovery.
//   - On SHA mismatch the row is quarantined immediately — bit flips
//     do not benefit from retry.
//   - On Stop: dispatcher exits, in-flight drains are waited on with a
//     30 s deadline. Claimed-but-unstarted rows are reset to ready so
//     they're not stranded.
//
// The drainer never touches read-path code paths (cachedFile,
// cache.Reader, readahead.Manager, memBuf, pin.Store). Per the slice
// plan guardrails, it interacts only with the spool and the FUSE mount.
type Drainer struct {
	spool        *SpoolStore
	fuseRoot     string
	engine       Engine
	workers      int
	maxAttempts  int
	backoffBase  time.Duration
	pollFallback time.Duration
	// syncIntervalBytes overrides the adaptive durable-checkpoint interval when
	// positive. Zero selects the live link-class policy for every drain.
	syncIntervalBytes int64

	// namesLooked is when this Mac last looked for lost names, in nanoseconds (aside_names.go).
	namesLooked atomic.Int64
	// movesTold is when the log last said which names wait (dispatch loop only).
	movesTold time.Time

	lost lostStages // stages that may be on the server without an upload

	sem chan struct{}

	// smallSem is a SEPARATE admission lane for tiny rows (<= smallBytes).
	//
	// WHY A SECOND LANE RATHER THAN A BIGGER FIRST ONE. `sem` counts FILES, but
	// the incident it exists to prevent is about BYTES: on 2026-06-14 sixteen
	// concurrent ~66 MB Finder copies piled that many in-flight whole-file
	// writes into juicefs's --buffer-size, the mount went readdir-unresponsive,
	// and the watchdog SIGKILLed and remounted it. Counting files gets that
	// wrong in one specific, measured way: a 4 KiB `._` AppleDouble sidecar
	// takes a whole slot and blocks on a real MinIO PUT exactly like a camera
	// master. Sidecars are 50% of all write operations (CREATE/WRITE/COMMIT are
	// 2.00 per real file, measured 2026-08-16) and 0.0054% of the bytes beside a
	// 72 MiB master — so half the media lane serves a rounding error.
	//
	// The obvious alternative — just raise Workers — is MEASURED HARMFUL and was
	// tried: 4 -> 16 took small-file throughput from 46.0 to 40.4 files/s and p99
	// from 328-364 ms to 372-715 ms. Widening the media lane is not the fix; it
	// re-exposes the 2026-06-14 byte envelope for no gain.
	//
	// So the media lane keeps its width of 4 and its byte envelope untouched,
	// and tiny rows stop competing for it. This is a fairness fix, not a
	// throughput fix — F2 established that the ~50 files/s ceiling is serialized
	// per-file work in the WRITE path, not drain width, so do not expect a large
	// files/sec change from this.
	smallSem   chan struct{}
	smallBytes int64
	// slowGate serializes MEDIA-LANE drains on slow/metered links (cap 1).
	// [cellular drain saturation 2026-07-10] 4 concurrent whole-file copies + blocking
	// Sync saturated a cellular tunnel's uplink: FUSE fsyncs stretched past
	// 120s, the macFUSE session degraded (EBADF), and the mount died while
	// "draining normally" — on every boot, killing both a new deploy AND its
	// rollback. One in-flight drain keeps FUSE responsive; the spool absorbs
	// the backlog. Class is read per-dispatch (a LAN↔cellular flip adapts
	// live, no restart). JM_DRAIN_CLASS_GATE=0 disables.
	slowGate     chan struct{}
	notify       chan struct{}
	stop         chan struct{}
	done         chan struct{}
	shutdownDone chan struct{}

	// Every Stop waits on the same completion, including after a timeout.
	lifecycleMu sync.Mutex
	started     bool
	stopping    bool
	// Dormant bound predecessor-FD phases share Stop's lifecycle barrier.
	boundPhases *boundFDPhaseRegistry

	inFlight            sync.WaitGroup
	replacementWorkers  replacementWorkers
	replacementDispatch *replacementDispatch

	// H-8 publication state (drainer_publish.go).
	instanceOnce      sync.Once
	instance          string
	instancePersisted bool
	installedMu       sync.Mutex
	writers           fileWriters
	refusedEnds       refusedEnds // uploaded_file.go
	installed         map[int64]installedIdentity
	lateWriters       lateWriterWatch // post-rename late-writer rescue (late_writer_rescue.go)

	// H-8B project leases (drain_refusal.go). nil = no lease client. Atomic:
	// the spool's base probe reads it from NFS RPC goroutines.
	leasesPtr atomic.Pointer[ProjectLeaseClient]

	metrics DrainerMetrics

	// onDrainComplete, if set, is invoked after a row successfully drains to
	// FUSE (post-MarkDrainComplete). Set once via SetOnDrainComplete BEFORE
	// Start; the handler uses it to sync the drained file's real size into
	// the metadata cache. Worker goroutines read it after Start, so
	// set-before-Start provides the happens-before (no lock needed).
	onDrainComplete func(nfsPath string, size int64, mtime time.Time)

	// lastDrainSuccessNanos is the wall-clock UnixNano of the most recent
	// COMPLETED drain — a real MinIO PUT that landed and was marked done (the
	// DrainsSucceeded.Add(1) site). It is positive proof the backend is
	// reachable over whatever link this Mac is on RIGHT NOW. The reachability
	// monitor's drain-liveness override (health.WithLivenessHook) reads it via
	// LastDrainSuccess() to suppress a probe-dial FALSE-failure when a cold SYN
	// merely queued behind the drainer's own bulk PUT traffic on a saturated
	// uplink (slow-link false-flap, NFSv3 sprint / task #66 salvage). Stamped
	// ONLY on a genuine success — never on an attempted/in-flight drain — so a
	// real outage (drains stop landing) lets the override lapse within seconds
	// and the normal 2-failure flip proceeds. Atomic: written by worker
	// goroutines, read by the probe-loop goroutine.
	lastDrainSuccessNanos atomic.Int64

	// onSizeReady is a legacy post-commit hook. It never runs for rejected or
	// uncertain rows. Production size publication belongs to onDrainCommit;
	// legacy successful callbacks still require a separate ownership audit.
	onSizeReady func(nfsPath string, size int64, mtime time.Time)

	// onDrainCommit qualifies the exact spool row and commits its size and
	// done state atomically. Missing wiring fails closed. Set before Start.
	onDrainCommit func(metadata.DrainCommitItem) (metadata.DrainCommitResult, error)
	// Production-only exact-generation effects. Admission is acquired before
	// completion SQL and retained until descriptor effects and cleanup settle.
	onDrainAdmission          func(string) *namespaceOperation
	onDirAdmission            func(string) *namespaceOperation // shallow; spooled folders
	dirCreate                 dirCreateLocks
	dirRetry                  dirRetryBackoff
	ownChanges                ownChanges
	dirAmbiguous              sync.Map // pending row id -> error of an ambiguous reserved-inode create
	idPause                   identityPause
	onPendingDirNameTaken     func(string) (string, error) // spooled_mkdir.go
	mediaGateWaiters          atomic.Int32                 // media-lane drains waiting for a gate slot
	mediaGateHeld             atomic.Int32                 // media-lane drains holding a gate slot
	places                    folderPlaces                 // where renamed folders are (folder_follow.go)
	besideNext                sync.Map                     // row id -> the claimed row of the conflict copy that its save became
	onAssertionMerged         atomic.Pointer[func(string, string, []byte)]
	smallReserveHeld          atomic.Int32 // small-lane drains holding a reserved slot
	onDrainEffects            func(metadata.DrainCommitItem, metadata.DrainCommitResult, *os.File, []byte) error
	onDrainSucceeded          func(string)
	onBatchDrainCompleteExact func([]metadata.DrainCommitItem) ([]metadata.DrainCommitResult, error)

	// onDrainMetadataReady captures a bounded Finder-metadata spool image after
	// its authoritative size and backend mtime are published but before spool
	// cleanup removes the local file. It is set once before Start.
	onDrainMetadataReady func(nfsPath string, size int64, mtime time.Time)

	// onSymlinkMaterialized, if set, is invoked after a deferred offline
	// symlink is os.Symlink'd onto FUSE at reconnect. Set once via
	// SetOnSymlinkMaterialized BEFORE Start; the handler uses it to
	// ClearLocalOnly on the link's cache entry (the link is now on the
	// backend, no longer local-only). The dispatcher goroutine reads it on
	// the reconnect edge, so set-before-Start provides the happens-before.
	onSymlinkMaterialized func(linkPath string)

	// Spooled MKDIR (spooled_mkdir.go). dirInodes is nil when it is off.
	// onDirMaterialized is set once before Start. symlinkWake asks the
	// dispatcher to retry pending symlinks (one made in a pending folder).
	dirInodes         *dirInodePool
	dirInodesReleased chan struct{} // closed once unused reserved dir inodes release finishes
	// direct publishes small new files whole (drain_direct.go); nil when off.
	direct            *directPublisher
	onDirMaterialized func(dirPath string, inode uint64)
	// ns routes the drainer's folder and deferred-link creation over the
	// handler's write engine (engine_writepath.go); nil: the mount.
	ns          *JuiceMountHandler
	symlinkWake atomic.Bool
	// Rights and dates that wait (waiting_attrs.go).
	settlingAttrs   atomic.Bool
	attrsNotBefore  atomic.Int64
	attrsRetry      dirRetryBackoff
	makingFolders   atomic.Bool // spooled_mkdir.go
	oneFolder       sync.Mutex  // see mkdirReserved
	pinnedRootReg   bool
	pinnedUnregOnce sync.Once

	// onSidecarSkip is retained for compatibility with diagnostic fixtures.
	// Completion never invokes the former unqualified elision hook.
	onSidecarSkip func(nfsPath string) bool

	// skipEmptySidecars retains the legacy diagnostic setting; no drain
	// bypass is enabled by it.
	skipEmptySidecars bool

	// atRestVerify gates the post-copy at-rest SHA re-read (re-opening the
	// just-written file through JuiceFS and re-hashing it). Default OFF: with
	// --writeback disabled (a86eaf6) dst.Sync() already blocks until the
	// durable MinIO PUT, and the spool-side SHA check already proved we sent
	// the right bytes, so the re-read is redundant — AND under a heavy offload
	// it re-reads not-yet-fully-served bytes back through JuiceFS, which
	// deadlocks the FUSE mount (read-after-write on a saturated writeback
	// buffer). Opt back in with JM_DRAIN_ATREST_VERIFY=1 only on a fast/idle
	// backend where the extra read pass is affordable.
	atRestVerify bool

	// batchInsert gates the drain metadata write-coalescer (Lever 1,
	// JM_DRAIN_BATCH_INSERT). Default OFF: behavior is byte-identical to the
	// per-file (onSizeReady → MarkDrainComplete) path. When ON, a
	// successfully-copied+verified drain is enqueued into the coalescer instead
	// of committing its (UpdateSize + MarkDone) pair inline; the coalescer
	// flushes N ops or T ms — whichever first — in ONE cross-table SQLite
	// transaction (metadata.Store.BatchDrainComplete), collapsing N fsync/
	// syscall cascades into 1 under a many-file write storm. Task #65's
	// size-publish-before-eviction ordering is preserved by construction: the
	// per-file UpdateSize and MarkDone land in the same committed tx, and the
	// batch's post-commit eviction cleanup runs only after that commit. See
	// drainer_batch.go.
	batchInsert bool

	// batch is the write-coalescer; non-nil only when batchInsert is true. Set
	// in NewDrainer. See drainBatcher.
	batch *drainBatcher

	// onBatchDrainComplete commits a batch of drained-file metadata writes in
	// one transaction and returns per-item done results. Wired (before Start)
	// to metadata.Store.BatchDrainComplete via SetOnBatchDrainComplete. Read
	// by the coalescer flusher goroutine; set-before-Start provides the
	// happens-before. nil ⇒ the batcher falls back to per-file completion
	// (defensive; production always wires it when the flag is on).
	onBatchDrainComplete func([]metadata.DrainCommitItem) ([]metadata.DrainCommitResult, error)

	// Uploads whose last step failed (spool_set_aside.go).
	heldOnce  sync.Once
	sweep     stageSweep // stages of earlier processes (stage_sweep.go)
	showNames sideJob    // names of set-aside saves (held_names.go)

	heldMu sync.Mutex
	held   map[int64]*heldCompletion
}

// DrainerConfig controls drainer behavior. Zero values fall back to
// production-sensible defaults documented per field.
type DrainerConfig struct {
	Engine Engine
	// ReplacementRecovery opts into the reviewed queue path. Default false.
	ReplacementRecovery bool

	// FuseRoot is the absolute path to the JuiceFS FUSE mount root.
	// Drained files land at FuseRoot/<nfs_path>.
	FuseRoot string

	// SmallWorkers caps the SEPARATE small-row lane (see Drainer.smallSem).
	// 0 → the default of 4; NEGATIVE disables the lane so every row uses the
	// media semaphore, which is byte-for-byte the pre-lane behaviour.
	//
	// Total concurrent drains is therefore Workers + SmallWorkers, bounded in
	// BYTES by (Workers x whatever media sizes) + (SmallWorkers x smallBytes) —
	// the second term is at most 4 MiB by default and is why the lane does not
	// re-open the 2026-06-14 buffer-saturation envelope.
	SmallWorkers int

	// Workers caps concurrent in-flight drains. 0 → 4.
	Workers int

	// MaxAttempts is the per-row retry ceiling. 0 → 5.
	MaxAttempts int

	// BackoffBase is the base delay for exponential backoff between
	// retries (delay = BackoffBase * 2^(attempts-1)). 0 → 1 second.
	BackoffBase time.Duration

	// PollFallback is the maximum idle time before the dispatcher
	// re-scans even without a wake signal. Protects against missed
	// signals after process restart. 0 → 30 seconds.
	PollFallback time.Duration

	// SyncIntervalBytes bounds how many destination bytes may remain dirty
	// between durable JuiceFS flushes. Zero selects the adaptive production
	// policy (see durableSyncInterval). A positive value is a field override
	// clamped to drainSyncMinBytes..drainSyncMaxBytes so it cannot recreate the
	// whole-file Fsync. JM_DRAIN_SYNC_BYTES takes precedence.
	SyncIntervalBytes int64
}

// DrainerMetrics exposes counters useful for the manager UI + tests.
// All fields are atomic-safe to read concurrently with worker activity.
type DrainerMetrics struct {
	DrainsAttempted atomic.Int64
	DrainsSucceeded atomic.Int64
	DrainsFailed    atomic.Int64
	DrainsRetried   atomic.Int64
	// DrainsDirect counts files published whole through JMCreateFiles
	// (drain_direct.go) instead of a stage.
	DrainsDirect atomic.Int64
	// Uncompared counts conflict copies that were made because JuiceFS did not
	// drop the cached bytes of the server's file, so nothing could be compared.
	Uncompared atomic.Int64
	// DirectOpenWaits counts published files whose first open answered a
	// stale ENOENT (the kernel's negative entry) and was waited out.
	DirectOpenWaits atomic.Int64
	Quarantined     atomic.Int64
	BytesDrained    atomic.Int64
	InFlight        atomic.Int64
	// SidecarsSkipped counts `._` rows completed WITHOUT a backend file
	// because their AppleDouble body carried no metadata. See
	// appleDoubleIsDefaultEmpty in sidecar.go.
	SidecarsSkipped atomic.Int64
	// LateWritersRescued counts replaced inodes that a teammate wrote into
	// after an upload moved them to trash and that were rescued as conflict copies.
	LateWritersRescued atomic.Int64
}

// NewDrainer constructs but does not start the drainer. Call Start to
// begin processing.
func NewDrainer(spool *SpoolStore, cfg DrainerConfig) (*Drainer, error) {
	if spool == nil {
		return nil, errors.New("drainer: spool is required")
	}
	if _, isFUSE := cfg.Engine.(*FUSEEngine); cfg.FuseRoot == "" && (cfg.Engine == nil || isFUSE) {
		return nil, errors.New("drainer: FuseRoot is required")
	}
	if cfg.Workers <= 0 {
		// 4 concurrent drains. Each worker copies a whole file into JuiceFS and
		// (writeback now OFF, see fix a86eaf6) dst.Sync() BLOCKS until the real
		// MinIO PUT lands. Too many concurrent workers pile that many in-flight
		// 66 MB writes into JuiceFS's --buffer-size buffer; on a real
		// ~40 GB+ offload the buffer saturates, JuiceFS goes readdir-
		// unresponsive (wedge), the health watchdog then SIGKILLs+remounts it,
		// and the whole copy stalls (observed 2026-06-14 under a 16-way Finder
		// copy). 4 keeps JuiceFS healthy while still overlapping uploads; the
		// spool absorbs the burst and capacity backpressure paces ingest to
		// drain speed. Tune via JM_DRAIN_WORKERS for faster/slower uplinks.
		cfg.Workers = 4
		if v := os.Getenv("JM_DRAIN_WORKERS"); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				cfg.Workers = n
			}
		}
	}
	// Small-file lane. 8 concurrent tiny rows adds negligible byte pressure
	// (8 x 1 MiB worst case = 8 MiB, against a media lane of 4 x 66 MB = 264 MB
	// that the 2026-06-14 envelope already tolerated) while keeping ._ sidecars
	// out of the media lane entirely. JM_DRAIN_SMALL_WORKERS=0 disables the lane
	// and routes everything back through `sem` — byte-for-byte the old behaviour.
	// Width 4, the SAME as the media lane, not wider. F2 measured that widening
	// drain concurrency hurts: 4 -> 16 took small-file throughput from 46.0 to
	// 40.4 files/s and p99 from 328-364 ms to 372-715 ms. So the small lane is
	// not a speed-up, and sizing it above the width already proven good would be
	// re-running an experiment that already failed. It exists so that a workload
	// of media + sidecars stops spending half the media lane on 4 KiB files; a
	// PURE small-file workload sees the same width of 4 it always had.
	//
	// cfg.SmallWorkers overrides: 0 means "use this default", negative disables
	// the lane entirely (everything back through sem, byte-for-byte the old
	// behaviour). JM_DRAIN_SMALL_WORKERS=0 also disables, for the field.
	smallWorkers := 4
	if cfg.SmallWorkers != 0 {
		smallWorkers = cfg.SmallWorkers
	}
	if v := os.Getenv("JM_DRAIN_SMALL_WORKERS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			smallWorkers = n
		}
	}
	smallBytes := int64(1 << 20)
	if v := os.Getenv("JM_DRAIN_SMALL_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			smallBytes = n
		}
	}

	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.BackoffBase <= 0 {
		cfg.BackoffBase = 1 * time.Second
	}
	if cfg.PollFallback <= 0 {
		cfg.PollFallback = 30 * time.Second
	}
	syncIntervalBytes := cfg.SyncIntervalBytes
	if v := os.Getenv("JM_DRAIN_SYNC_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			syncIntervalBytes = n
		}
	}
	d := &Drainer{
		spool:               spool,
		replacementDispatch: &replacementDispatch{enabled: cfg.ReplacementRecovery, notify: make(chan struct{}, 1), localNotify: make(chan struct{}, 1)},
		fuseRoot:            cfg.FuseRoot,
		engine:              cfg.Engine,
		workers:             cfg.Workers,
		maxAttempts:         cfg.MaxAttempts,
		backoffBase:         cfg.BackoffBase,
		pollFallback:        cfg.PollFallback,
		syncIntervalBytes:   syncIntervalBytes,
		atRestVerify:        os.Getenv("JM_DRAIN_ATREST_VERIFY") == "1",
		batchInsert:         os.Getenv("JM_DRAIN_BATCH_INSERT") == "1",
		skipEmptySidecars:   drainSkipEmptySidecarsEnabled(),
		sem:                 make(chan struct{}, cfg.Workers),
		smallSem: func() chan struct{} {
			if smallWorkers <= 0 {
				return nil // lane disabled; everything uses sem
			}
			return make(chan struct{}, smallWorkers)
		}(),
		smallBytes:   smallBytes,
		slowGate:     make(chan struct{}, 1),
		notify:       make(chan struct{}, 1),
		stop:         make(chan struct{}),
		done:         make(chan struct{}),
		shutdownDone: make(chan struct{}),
		boundPhases:  newBoundFDPhaseRegistry(),
		sweep:        stageSweep{started: time.Now()},
	}
	if d.batchInsert {
		d.batch = newDrainBatcher(d, drainBatchMaxOps, drainBatchMaxDelay)
	}
	// One control client per mount (sharedJFSControl): macOS juicefs keeps
	// one control handle per process, so messages must not interleave. The
	// direct publisher sends each file with a number from the same pool.
	d.attachEngine(cfg.Engine)
	probe := spoolBaseProbe(d.probeBase)
	spool.baseProbe.Store(&probe)
	if err := d.bindSpoolInstance(); err != nil {
		return nil, err
	}
	spool.fronts.dirty.Store(true) // of an earlier process
	spool.fronts.drainer.Store(d)
	if d.fuseRoot != "" {
		registerPinnedRoot(d.fuseRoot)
		d.pinnedRootReg = true
	}
	return d, nil
}

// attachEngine gives the drain's control clients the handler's engine. Any
// engine but the plain FUSE one is attached whatever its caps are now: a door
// that connects later then routes the messages without a re-wire. The shared
// FUSE control client is never given an engine (HybridEngine falls back to it).
func (d *Drainer) attachEngine(eng Engine) {
	d.lifecycleMu.Lock()
	defer d.lifecycleMu.Unlock()
	if d.started || d.stopping {
		return
	}
	if _, isFUSE := eng.(*FUSEEngine); eng != nil && !isFUSE {
		d.engine = eng
	}
	if (spooledMkdirEnabled() || drainDirectEnabled()) && (d.fuseRoot != "" || d.engine != nil) {
		ctl := sharedJFSControl(d.fuseRoot)
		if d.engine != nil {
			ctl = newEngineJFSControl(d.fuseRoot, d.engine)
		}
		d.dirInodes = newDirInodePool(ctl)
		if drainDirectEnabled() {
			d.direct = newDirectPublisher(ctl)
		}
	}
}

// Start launches the dispatcher goroutine and registers the wake
// callback with SpoolStore. Safe to call only once.
//
// Sends an initial wake so any rows that landed in `ready` state
// before Start (e.g. recovered from a previous boot, or written
// during the brief window between SpoolStore construction and
// Drainer.Start) are picked up immediately rather than waiting for
// the first pollFallback tick.
func (d *Drainer) Start() {
	d.lifecycleMu.Lock()
	defer d.lifecycleMu.Unlock()
	if d.started || d.stopping {
		return
	}
	d.started = true
	d.spool.SetDrainerWake(d.wakeNonBlocking)
	// H-8B: without a lease client nothing would ever release a row parked in
	// waiting_project (a previous run had a client; this one does not). Clear
	// the waits so those changes drain the pre-lease way.
	d.releaseHoldsWithoutLeases()
	// H-8: the dispatcher sweeps the stages that an earlier process left
	// (stage_sweep.go). Keep the constructor's cutoff so any stage created
	// between NewDrainer and Start is never treated as a pre-startup orphan.
	if d.sweep.started.IsZero() {
		d.sweep.started = time.Now()
	}
	d.noteLeft()
	d.inFlight.Add(1)
	go func() {
		defer d.inFlight.Done()
		d.spool.checkUnread(d.stop)
	}()
	d.inFlight.Add(1)
	go func() {
		defer d.inFlight.Done()
		d.moveFronts()
	}()
	d.startReplacementDispatch()
	d.wakeNonBlocking()
	go d.dispatchLoop()
}

// Stop signals shutdown and waits for in-flight drains to complete
// within the deadline. Returns true if all drains drained cleanly,
// false if the deadline was hit (some drains will resume on next boot
// via the slice-F scrubber).
//
// Repeated calls wait on the same shutdown and report its actual state.
func (d *Drainer) Stop(deadline time.Duration) bool {
	end := time.Now().Add(deadline)
	d.lifecycleMu.Lock()
	firstStop := !d.stopping
	if !d.stopping {
		d.stopping = true
		if q := d.replacementDispatch; q != nil && q.cancel != nil {
			q.cancel()
		}
		if d.boundPhases != nil {
			d.boundPhases.stopAccepting()
		}
		d.lateWriters.stopAccepting()
		close(d.stop)
		if d.started {
			go d.awaitShutdown()
		} else {
			if d.replacementWorkers.isEmpty() && (d.boundPhases == nil || d.boundPhases.isEmpty()) && d.lateWriters.isEmpty() {
				close(d.shutdownDone)
			} else {
				go func() {
					d.inFlight.Wait()
					if d.boundPhases != nil {
						d.boundPhases.waitAll()
					}
					d.lateWriters.waitAll()
					close(d.shutdownDone)
				}()
			}
		}
	}
	if firstStop && d.dirInodes != nil {
		// Give unused reserved folder inodes back, so restarts of this app
		// do not fill juicefs's cap. Skip when offline (no server to answer)
		// and run asynchronously so Stop(0) never blocks.
		d.dirInodes.close()
		if !pin.IsOffline() {
			rt := d.nsRoute()
			if ok, _ := rt.canDrain(); ok {
				released := make(chan struct{})
				d.dirInodesReleased = released
				go func() {
					defer close(released)
					_, _, _ = d.dirInodes.releaseAll(2 * time.Second)
				}()
			}
		}
	}
	released := d.dirInodesReleased
	d.lifecycleMu.Unlock()

	if released != nil && deadline > 0 {
		wait := min(2*time.Second, max(time.Until(end), 0))
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-released:
				timer.Stop()
			case <-timer.C:
				jmlog.Info("stop: juicefs did not answer; unused reserved folder inodes stay held until it restarts")
			}
		}
	}

	select {
	case <-d.shutdownDone:
		d.unregisterPinnedRoot()
		return true
	default:
	}
	rem := time.Until(end)
	if deadline <= 0 || rem <= 0 {
		return false
	}
	timer := time.NewTimer(rem)
	defer timer.Stop()
	select {
	case <-d.shutdownDone:
		d.unregisterPinnedRoot()
		return true
	case <-timer.C:
		return false
	}
}

func (d *Drainer) unregisterPinnedRoot() {
	if !d.pinnedRootReg {
		return
	}
	d.pinnedUnregOnce.Do(func() { unregisterPinnedRoot(d.fuseRoot) })
}

func (d *Drainer) awaitShutdown() {
	// Stop seals replacement admission under lifecycleMu. The dispatcher
	// owns ordinary worker additions; join it before waiting so no claimed
	// worker can start after Wait observes zero.
	<-d.done
	if q := d.replacementDispatch; q != nil && q.done != nil {
		<-q.done
		<-q.localDone
	}
	d.inFlight.Wait()
	// Workers can enqueue into the coalescer until Wait completes. Final flush
	// is part of shutdown, and may itself be blocked on a storage operation.
	d.flushBatch()
	if d.boundPhases != nil {
		d.boundPhases.waitAll()
	}
	d.lateWriters.waitAll()
	close(d.shutdownDone)
}

// Metrics returns the live counter struct. Caller may read fields
// concurrently with worker activity.
func (d *Drainer) Metrics() *DrainerMetrics { return &d.metrics }

// LastDrainSuccess returns the wall-clock time of the most recent COMPLETED
// drain (a MinIO PUT that landed and was marked done). Returns the zero Time
// if no drain has succeeded yet. Used by the reachability monitor's
// drain-liveness override: a recent success is positive proof the backend is
// reachable over the current link, so a probe-dial timeout that merely queued
// behind the drainer's bulk PUT traffic is suppressed rather than counted as a
// failure. Concurrent-safe (atomic load).
func (d *Drainer) LastDrainSuccess() time.Time {
	ns := d.lastDrainSuccessNanos.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

// SetOnDrainComplete registers a callback invoked once per successful drain,
// after the row is marked done. Must be called BEFORE Start.
func (d *Drainer) SetOnDrainComplete(fn func(nfsPath string, size int64, mtime time.Time)) {
	d.onDrainComplete = fn
}

// SetOnSizeReady registers a legacy post-commit, pre-eviction hook.
// Production metadata publication must use SetOnDrainCommit. Call before Start.
func (d *Drainer) SetOnSizeReady(fn func(nfsPath string, size int64, mtime time.Time)) {
	d.onSizeReady = fn
}

// SetOnDrainCommit registers the exact-size one-item transaction. It must
// qualify the spool tuple before publishing metadata; call before Start.
func (d *Drainer) SetOnDrainCommit(fn func(metadata.DrainCommitItem) (metadata.DrainCommitResult, error)) {
	d.onDrainCommit = fn
}

// SetOnDrainAdmission installs the drain namespace admission callback; call
// before Start. Callers must pass a coordinator admission that tags drain
// atomically under namespaceCoordinator.mu (beginDrain).
func (d *Drainer) SetOnDrainAdmission(fn func(string) *namespaceOperation) {
	d.onDrainAdmission = fn
}

// drainPauseVisibleAfter is how long the mount check may keep the drainer
// parked before the pause is reported to the user (GET /spool drain_paused).
const drainPauseVisibleAfter = 2 * time.Minute

type identityPause struct {
	mu     sync.Mutex
	since  time.Time
	reason string
	warned bool
}

func (d *Drainer) noteIdentityPause(reason string) {
	p := &d.idPause
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.since.IsZero() {
		p.since = time.Now()
	}
	p.reason = reason
	if !p.warned && time.Since(p.since) >= drainPauseVisibleAfter {
		p.warned = true
		jmlog.Warn("drain paused: the mount check is not answering; saved files stay on this Mac until it does",
			"for", time.Since(p.since).Round(time.Second).String(), "reason", reason)
	}
}

func (d *Drainer) clearIdentityPause() {
	p := &d.idPause
	p.mu.Lock()
	if !p.since.IsZero() && p.warned {
		jmlog.Info("drain resumed: the mount check answers again", "paused_for", time.Since(p.since).Round(time.Second).String())
	}
	p.since, p.reason, p.warned = time.Time{}, "", false
	p.mu.Unlock()
}

// DrainPausedReason is non-empty while the mount check has kept the drainer
// parked for longer than drainPauseVisibleAfter.
func (d *Drainer) DrainPausedReason() string {
	if d == nil {
		return ""
	}
	p := &d.idPause
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.since.IsZero() || time.Since(p.since) < drainPauseVisibleAfter {
		return ""
	}
	return "mount check not answering for " + time.Since(p.since).Round(time.Minute).String() + ": " + p.reason
}

// SetOnDirAdmission installs the shallow admission used to create a spooled
// folder on the volume; call before Start. Callers must pass a coordinator
// admission that tags drain atomically under namespaceCoordinator.mu
// (beginDrainShallow).
func (d *Drainer) SetOnDirAdmission(fn func(string) *namespaceOperation) {
	d.onDirAdmission = fn
}

func (d *Drainer) SetOnDrainEffects(fn func(metadata.DrainCommitItem, metadata.DrainCommitResult, *os.File, []byte) error) {
	d.onDrainEffects = fn
}

func (d *Drainer) SetOnDrainSucceeded(fn func(string)) { d.onDrainSucceeded = fn }

func (d *Drainer) SetOnBatchDrainCompleteExact(fn func([]metadata.DrainCommitItem) ([]metadata.DrainCommitResult, error)) {
	d.onBatchDrainCompleteExact = fn
}

// SetOnDrainMetadataReady registers the pre-cleanup Finder-metadata snapshot
// hook with the authoritative backend mtime. Call once before Start.
func (d *Drainer) SetOnDrainMetadataReady(fn func(nfsPath string, size int64, mtime time.Time)) {
	d.onDrainMetadataReady = fn
}

// SetOnBatchDrainComplete registers the batched metadata-commit hook used when
// JM_DRAIN_BATCH_INSERT is on (Lever 1). It must commit every item's size
// publish + spool mark-done in ONE transaction, size-before-done per item, and
// return per-item done results aligned by index (see
// metadata.Store.BatchDrainComplete). Call once BEFORE Start; the coalescer
// flusher reads it after Start (set-before-Start happens-before). A no-op when
// the flag is off.
func (d *Drainer) SetOnBatchDrainComplete(fn func([]metadata.DrainCommitItem) ([]metadata.DrainCommitResult, error)) {
	d.onBatchDrainComplete = fn
}

// SetOnSymlinkMaterialized registers a callback invoked once per deferred
// offline symlink after it is materialized on FUSE at reconnect. Must be
// called BEFORE Start (read by the dispatcher on the reconnect edge).
func (d *Drainer) SetOnSymlinkMaterialized(fn func(linkPath string)) {
	d.onSymlinkMaterialized = fn
}

// SetOnDirMaterialized registers the hook run once a spooled folder exists
// on the volume. Call before Start.
func (d *Drainer) SetOnDirMaterialized(fn func(dirPath string, inode uint64)) {
	d.onDirMaterialized = fn
}

// SetOnSidecarSkip retains the legacy hook for compatibility. It is not invoked.
func (d *Drainer) SetOnSidecarSkip(fn func(nfsPath string) bool) {
	d.onSidecarSkip = fn
}

// flushBatch flushes any pending coalesced drains (Lever 1). No-op when the
// batcher is disabled. Called on the drain-idle edge (ListReady empty), before
// the dispatcher parks (offline / FUSE-identity loss), and on Stop — so a
// partial batch is never stranded and never spans the offline boundary.
func (d *Drainer) flushBatch() {
	if d.batch != nil {
		d.batch.flush()
	}
}

// wakeNonBlocking is the callback handed to SpoolStore.SetDrainerWake.
// Sends on the notify channel without blocking — if the dispatcher is
// already pending a wake, the signal is collapsed (we only need to know
// "there's something to do", not how many things).
func (d *Drainer) wakeNonBlocking() {
	if q := d.replacementDispatch; q != nil {
		select {
		case q.notify <- struct{}{}:
		default:
		}
		select {
		case q.localNotify <- struct{}{}:
		default:
		}
	}
	select {
	case d.notify <- struct{}{}:
	default:
	}
}

// dispatchLoop is the single goroutine that walks ready rows and hands
// them to workers. Sleeps on notify; falls back to pollFallback for
// missed signals.
func (d *Drainer) dispatchLoop() {
	defer close(d.done)
	wasOffline := false
	identityParked := false
	symlinkCheckNeeded := true
	dirsRemaining := false
	unsettled := false
	attrsWait := false
	var nextSymlinkAttempt time.Time
	for {
		// When offline, poll at a tighter cadence than pollFallback so we
		// notice reconnection (manual toggle or auto-recovery) within a few
		// seconds and resume draining promptly. Online, the wake signal drives
		// us and pollFallback is just a missed-signal backstop.
		wait := d.pollFallback
		rt := d.nsRoute()
		if ok, _ := rt.canDrain(); pin.IsOffline() || !ok || symlinkCheckNeeded || dirsRemaining || unsettled || attrsWait {
			wait = drainOfflineRecheck
		}
		select {
		case <-d.stop:
			return
		case <-d.notify:
		case <-time.After(wait):
		}
		rt = d.nsRoute()

		// PAUSE while offline. Draining writes into the JuiceFS FUSE mount,
		// which is backed by the (now-unreachable) object store; attempting it
		// offline just hangs then fails — burning each row's drain_attempts
		// budget toward a spurious permanent `failed` (a `failed` row is the
		// last copy of a photo) and churning row state (ready→draining) that
		// the NFS spool-shadow read path keys on. Park the dispatcher until the
		// backend is reachable again; ingest keeps filling the spool meanwhile
		// (offline-ingest sprint) and we drain it on reconnect.
		if pin.IsOffline() {
			// Lever 1: flush any coalesced drains from the just-ended online
			// window before parking, so a partial batch is committed while the
			// backend is still reachable and never spans the offline boundary.
			// (In-flight stragglers are still backstopped by the batch timer.)
			d.flushBatch()
			d.spool.forgetMoveFails()
			wasOffline = true
			symlinkCheckNeeded = true
			continue
		}
		// PAUSE while the FUSE identity gate fails (V2.3 G0). When the
		// mountpoint is a plain directory (macFUSE kext not loaded / mount
		// absent) or wedged, os.Create against it SUCCEEDS onto the local
		// boot disk and the "drained" bytes never reach the backend — the
		// 2026-07-01 174GB stranded-writes incident. Park exactly like
		// offline: the spool is the durable safe place; drains resume (with
		// the reconnect requeue below) the moment the mount is real again.
		if ok, reason := rt.canDrain(); !ok {
			// Lever 1: flush before parking (see the offline branch).
			d.flushBatch()
			if !identityParked {
				log.Printf("drainer: PARKED — FUSE identity gate failed (%s); writes stay in the spool until the mount is real", reason)
				identityParked = true
			}
			d.noteIdentityPause(reason)
			wasOffline = true
			symlinkCheckNeeded = true
			continue
		}
		if identityParked {
			log.Printf("drainer: FUSE identity restored — resuming drains")
			identityParked = false
		}
		d.clearIdentityPause()
		// RECONNECT edge: any rows that exhausted their retry budget before or
		// during the offline window are stuck in `failed`. Requeue them now
		// that the backend is reachable so no spooled photo is left undrained.
		// RetryFailed is a no-op (returns 0) when nothing is failed.
		if wasOffline {
			wasOffline = false
			symlinkCheckNeeded = true
			// What failed while the link was going says nothing about now.
			d.dirRetry.reset()
			d.attrsRetry.reset()
			if n, err := d.spool.RetryFailedAutomatic(); err != nil {
				log.Printf("drainer: reconnect RetryFailed: %v", err)
			} else if n > 0 {
				log.Printf("drainer: reconnect requeued %d failed spool row(s)", n)
			}
		}
		d.startStageSweep()
		if !d.spool.namesToShow.empty() {
			d.runBeside(&d.showNames, d.showServerNames)
		}
		d.startLostStages(rt)
		unsettled = d.finishHeldWork(rt)
		if d.settleHeldNames() {
			unsettled = true // nothing goes to these names before (hidden_names.go)
			continue
		}
		sentWait := d.settleSentFiles(rt)
		unsettled = unsettled || len(sentWait) > 0
		movesWait := d.settleWaitingMoves(rt, sentWait)
		// The initial online wake must also recover symlinks persisted by a
		// prior process. Only retry while unresolved; busy file-drain wakes
		// must not issue an unbounded SQLite query for an empty link queue.
		// Folders first: a file or link inside a pending folder needs it.
		// The spooled MKDIR row is created before any file in it, and each
		// round creates parents before children (spooled_mkdir.go).
		// This runs beside the uploads: a tree of thousands that was laid out
		// without a link takes minutes on a distant one.
		dirsRemaining = d.makeFolders()
		unsettled = unsettled || movesWait // for a folder, for example
		d.dirInodes.topUp()
		attrsWait = d.settleAttrs(rt)
		if d.symlinkWake.Swap(false) {
			symlinkCheckNeeded = true
			nextSymlinkAttempt = time.Time{}
		}
		if symlinkCheckNeeded && !time.Now().Before(nextSymlinkAttempt) {
			symlinkCheckNeeded = d.materializePendingSymlinks()
			nextSymlinkAttempt = time.Now().Add(drainOfflineRecheck)
		}

		// Drain all currently-ready rows before going back to sleep.
		for {
			select {
			case <-d.stop:
				return
			default:
			}
			// Bail out of the batch if the network dropped mid-drain — or the
			// FUSE identity gate failed (mount unmounted/wedged mid-batch);
			// the outer loop re-evaluates and parks. In-flight workers finish
			// or fail-transient (treated as an offline pause, not a per-file
			// failure — see failTransient).
			rt := d.nsRoute()
			if ok, _ := rt.canDrain(); pin.IsOffline() || !ok {
				break
			}
			rows, err := d.listDispatchable(d.workers * 2)
			if err != nil {
				log.Printf("drainer: list ready: %v", err)
				break
			}
			rows = d.withQueuedMediaRows(rows)
			if len(rows) == 0 {
				break
			}
			if d.ns != nil && d.ns.store.CountWaitingAttrs() > 0 {
				names := make([]string, len(rows))
				for i, row := range rows {
					names[i] = row.NFSPath
				}
				d.foldersReady(rt, names...)
			}
			dispatched := 0
			var laneFull *metadata.SpoolRow
			for _, row := range rows {
				if ok, _ := rt.canDrain(); pin.IsOffline() || !ok {
					break
				}
				// A file waits for its pending folder (created above, or
				// on a later round when a lease or the link blocks it).
				if d.spool.pendingAncestor(row.NFSPath) || sentWait[row.NFSPath] {
					continue
				}
				if len(d.unreadyAbove(row.NFSPath)) > 0 {
					unsettled = true // its folder can be closed on the server still
					continue
				}
				if d.spool.waitsForServer(row.NFSPath) {
					unsettled = true // the names first (waiting_moves_settle.go)
					continue
				}
				if _, unread := d.spool.isUnread(row.ID); unread {
					continue // checkUnread proves the bytes first
				}
				// Skip a row whose lane is full, so a large file is not
				// stuck behind a burst of small ones (and the reverse).
				if lane := d.laneFor(row.Size); len(lane) >= cap(lane) {
					if laneFull == nil {
						laneFull = row
					}
					continue
				}
				if !d.dispatchRowRoute(rt, row) {
					return // stop signal received
				}
				dispatched++
			}
			if dispatched == 0 && laneFull != nil {
				// Every listed row's lane is full: wait for a slot on the
				// oldest, as before.
				if !d.dispatchRowRoute(rt, laneFull) {
					return
				}
				dispatched++
			}
			if dispatched == 0 {
				break
			}
		}
		// Lever 1: the ready queue is drained (or we bailed to re-evaluate).
		// Flush whatever workers have enqueued so far rather than making it wait
		// for the batch timer before its size-publish + shadow eviction land.
		// Workers still finishing the last dispatch cycle enqueue after this and
		// are caught by the batch timer (or the next iteration's flush).
		d.flushBatch()
	}
}

// materializePendingSymlinks creates, on the FUSE mount, every symlink that was
// deferred while offline (juiceFS.Symlink persists (link, target) instead of
// os.Symlink'ing when the backend is unreachable). Called on every verified
// online dispatch, including the initial startup wake.
//
// For each persisted link: os.Symlink(target, fuseRoot/link), then clear the
// link's LocalOnly flag (via onSymlinkMaterialized → store.ClearLocalOnly) and
// drop the pending row. Idempotent and crash-safe:
//   - An os.IsExist link (already materialized, or a concurrent online create
//     beat us) is treated as success — we still clear LocalOnly and delete the
//     row so the persisted intent doesn't linger.
//   - A missing parent dir (ENOENT) means the link's directory hasn't been
//     materialized yet; MkdirAll the parent and retry once. The drainer's file
//     drain os.MkdirAlls parents too, but a symlink may have no sibling files to
//     trigger that, so we do it here.
//   - The row is deleted ONLY after a successful (or already-exists) os.Symlink,
//     so a crash mid-loop re-materializes the rest next reconnect; a genuine
//     error leaves the row for the next attempt and is logged, never fatal
//     (one bad link must not strand the others or the file drain).
//
// Returns true while a query or link still needs another online attempt.
func (d *Drainer) materializePendingSymlinks() bool {
	// V2.3 G0: os.Symlink into a plain-dir mountpoint would strand the links
	// on the local disk exactly like a misdirected file drain. Rows persist,
	// so skipping here just defers to the next reconnect edge.
	rt := d.nsRoute() // once: with the engine no mount is written, so no mount gate
	identity := rt.canDrain
	if ok, reason := identity(); !ok {
		log.Printf("drainer: skipping symlink materialization — FUSE identity gate failed (%s)", reason)
		return true
	}
	pend, err := d.spool.Meta().ListPendingSymlinks()
	if err != nil {
		log.Printf("drainer: reconnect list pending symlinks: %v", err)
		return true
	}
	if len(pend) == 0 {
		return false
	}
	materialized := 0
	remaining := false
	links := make([]string, len(pend))
	for i, p := range pend {
		links[i] = p.LinkPath
	}
	d.foldersReady(rt, links...)
	followStep("listed-links", links[0], "")
	for _, p := range pend {
		// Review fix: re-check the gate PER LINK — an unmount mid-loop would
		// otherwise land the remaining links on the plain dir. Cached (2s
		// TTL) so the per-link cost is a mutex read. Bail without deleting
		// rows: they retry next reconnect (os.IsExist path is idempotent).
		if ok, reason := identity(); !ok {
			log.Printf("drainer: symlink materialization aborted — FUSE identity gate failed (%s); %d row(s) retry next reconnect",
				reason, len(pend)-materialized)
			return true
		}
		mat, rem, abort := d.materializeOneSymlink(rt, identity, p)
		if abort {
			return true
		}
		if mat {
			materialized++
		}
		if rem {
			remaining = true
		}
	}
	if materialized > 0 {
		log.Printf("drainer: reconnect materialized %d deferred symlink(s)", materialized)
		d.wakeNonBlocking() // the date of a folder can wait for its links
	}
	return remaining
}

func (d *Drainer) materializeOneSymlink(rt drainRoute, identity func() (bool, string), scanned metadata.PendingSymlink) (materialized, remaining, abort bool) {
	// Re-read the row by ID so a directory worker that moved or deleted this link
	// after our initial scan never causes a stale duplicate at the old path.
	p, err := d.spool.Meta().GetPendingSymlinkByID(scanned.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, false
	}
	if err != nil {
		log.Printf("drainer: reload pending symlink %d (%q): %v", scanned.ID, scanned.LinkPath, err)
		return false, true, false
	}
	// Its folder is still pending: the folder drain creates it first,
	// with its reserved inode, then sets symlinkWake.
	if d.spool.pendingAncestor(p.LinkPath) || len(d.unreadyAbove(p.LinkPath)) > 0 {
		return false, true, false
	}
	if follows, err := d.linkFollows(rt, p); follows || err != nil {
		if err != nil {
			jmlog.Info("drain: a link waits for its renamed folder", "path", p.LinkPath, "error", err.Error())
		}
		return false, true, false // it is made at its new path in the next round
	}
	var op *namespaceOperation
	if d.onDrainAdmission != nil {
		if op = d.onDrainAdmission(p.LinkPath); op == nil {
			return false, true, false
		}
		defer op.finish(nil)
	}
	// Recheck ID, path, target, and folder identity under the name lease before
	// touching the backend or deleting the row.
	cur, err := d.spool.Meta().GetPendingSymlinkByID(p.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, false
	}
	if err != nil {
		log.Printf("drainer: verify pending symlink %d (%q): %v", p.ID, p.LinkPath, err)
		return false, true, false
	}
	if cur.LinkPath != p.LinkPath || cur.Target != p.Target || cur.Folder != p.Folder || !slices.Equal(cur.Ancestors, p.Ancestors) {
		return false, true, false
	}
	if d.spool.pendingAncestor(p.LinkPath) {
		return false, true, false
	}
	if _, moved, ferr := d.folderOf(rt, p.LinkPath, p.Folder, p.Ancestors); ferr != nil || moved != nil {
		return false, true, false
	}
	done := d.ownChanges.begin(p.LinkPath)
	followStep("before-link-create", p.LinkPath, "")
	dir := path.Dir(p.LinkPath)
	bindParent := p.Folder != 0 && dir != "." && dir != "" && !d.spool.pendingAncestor(p.LinkPath)
	var actualTarget string
	var readErr error
	var serr error
	if bindParent {
		var mismatch bool
		mismatch, actualTarget, serr = d.nsSymlinkInFolder(rt, p.Target, p.LinkPath, p.Folder)
		if mismatch {
			if _, moved, ferr := d.folderOf(rt, p.LinkPath, p.Folder, p.Ancestors); ferr != nil || moved != nil {
				done(ferr)
				return false, true, false
			}
			// Parent was deleted with no rename; fall back to recreating parent.
			bindParent = false
		}
	}
	if !bindParent {
		serr = d.nsSymlink(rt, p.Target, p.LinkPath)
		if serr != nil && os.IsNotExist(serr) {
			// Parent dir not present yet — re-verify it did not move before recreating.
			if _, moved, ferr := d.folderOf(rt, p.LinkPath, p.Folder, p.Ancestors); ferr != nil || moved != nil {
				done(ferr)
				return false, true, false
			}
			if dir != "." && dir != "" {
				if mErr := d.nsMkdirAll(rt, dir, 0o755); mErr == nil {
					serr = d.nsSymlink(rt, p.Target, p.LinkPath)
				}
			}
		}
		if os.IsExist(serr) {
			serr = nil
		}
	}
	done(serr)
	if serr != nil {
		// Transient (e.g. backend flapped back offline mid-materialize):
		// leave the row for the next reconnect, log, keep going.
		log.Printf("drainer: materialize symlink %q -> %q: %v", p.LinkPath, p.Target, serr)
		return false, true, false
	}
	// Review fix: close the write-then-delete gap — if the mount vanished
	// between the Symlink and here, the link landed on the plain dir and
	// the row must NOT be deleted. Bail; the retry is idempotent.
	if ok, reason := identity(); !ok {
		log.Printf("drainer: symlink materialization aborted post-create — FUSE identity gate failed (%s); row %q retries next reconnect",
			reason, p.LinkPath)
		return false, true, true
	}
	if !bindParent {
		actualTarget, readErr = d.nsReadlink(rt, p.LinkPath)
	}
	if readErr != nil || actualTarget != p.Target {
		log.Printf("drainer: pending symlink %q does not match on-FUSE target (got %q, want %q, read error %v); retaining row",
			p.LinkPath, actualTarget, p.Target, readErr)
		return false, true, false
	}
	// On-FUSE now (created, or already existed). Clear LocalOnly so the
	// reconcile prune treats it as a normal backend entry, then drop the
	// persisted intent only if the row still matches ID, path, and target.
	if d.onSymlinkMaterialized != nil {
		d.onSymlinkMaterialized(p.LinkPath)
	}
	if _, dErr := d.spool.Meta().DeletePendingSymlinkByID(p.ID, p.LinkPath, p.Target); dErr != nil {
		log.Printf("drainer: delete pending symlink %q: %v", p.LinkPath, dErr)
		return false, true, false
	}
	return true, false, false
}

// dispatchRow claims a single ready row and hands it to a worker.
// Returns false if stop was signaled (and the claimed row, if any, was
// returned to ready).
//
// Concurrency note (reviewer CRITICAL fix): inFlight.Add MUST happen
// BEFORE the sem channel send, not after. If Add ran inside the spawned
// goroutine, Stop's sequence (close stop → wait dispatcher done →
// inFlight.Wait()) could observe count=0 in the window between the sem
// send unblocking and the goroutine actually executing Add. Stop would
// then return prematurely with workers still mid-drain.
func (d *Drainer) dispatchRow(row *metadata.SpoolRow) bool {
	return d.dispatchRowRoute(d.nsRoute(), row)
}

// claimRow makes a ready row this worker's, and returns it as it is then. nil:
// it is not ready any more.
func (d *Drainer) claimRow(id int64) *metadata.SpoolRow {
	// The inclusive list is valid only while no lease client is wired. Sample
	// the current client again at claim time; a newly installed client keeps
	// the ordinary wait guard. The worker checks the live lease gate again
	// after its lane wait and before the first backend mutation.
	var claimed bool
	var err error
	if d.ProjectLeases() == nil {
		claimed, err = d.spool.Meta().MarkDrainingWithoutProjectLease(id)
	} else {
		claimed, err = d.spool.Meta().MarkDraining(id)
	}
	if err != nil {
		log.Printf("drainer: claim %d: %v", id, err)
		return nil
	}
	if !claimed {
		// Another worker beat us (unlikely with one dispatcher, but
		// defensive — could happen after recovery).
		return nil
	}

	// Re-read the row AFTER the claim and drain from the fresh copy, never
	// the ListReady snapshot (adversarial-review BUG A). The snapshot can be
	// minutes stale under a worker backlog; a rename in that window updates
	// a ready row's nfs_path IN PLACE (id and state unchanged), so a claim
	// keyed only on (id, state=ready) succeeds and a snapshot-path drain
	// would write to the OLD path — silently undoing the rename and leaving
	// a dead index entry shadowing the new path. Post-claim the row is in
	// `draining`, so any later migration takes the DELETE+requeue path and
	// this drain's MarkDone observes done=false and undoes itself (QA-37
	// contract) — making the re-read stable.
	fresh, err := d.spool.Meta().Get(id)
	if errors.Is(err, sql.ErrNoRows) {
		// Row deleted between claim and re-read (CancelForDelete) — nothing
		// to drain; the cancel path owns file + capacity cleanup.
		return nil
	}
	if err != nil {
		// Transient read failure: surrender the claim so the row is retried.
		log.Printf("drainer: post-claim re-read %d: %v — returning to ready", id, err)
		_ = d.spool.Meta().ResetToReady(id)
		return nil
	}
	return fresh
}

func (d *Drainer) dispatchRowRoute(rt drainRoute, row *metadata.SpoolRow) bool {
	if ok, _ := rt.canDrain(); pin.IsOffline() || !ok {
		return true
	}
	row = d.claimRow(row.ID)
	if row == nil {
		return true
	}

	// WaitGroup Add happens BEFORE sem to satisfy Stop's invariant
	// (see fn doc above). The InFlight metric, by contrast, tracks
	// *actively-running* drains and is bumped inside the goroutine
	// AFTER the sem slot is held — so it reflects worker concurrency
	// for the UI, not "claimed but slot-blocked" count.
	d.inFlight.Add(1)

	// Lane selection. Tiny rows (._ sidecars, .prproj saves, LUTs) take the
	// small lane so they never occupy a media slot; everything else keeps the
	// media lane and its measured byte envelope. Chosen from the POST-CLAIM
	// re-read row, so a rename/resize in the dispatch window cannot put a large
	// file in the small lane.
	lane := d.laneFor(row.Size)

	// How long this row waits for a lane slot. Part of its wall clock but not
	// part of drainOne, and untimed until 2026-08-18.
	laneWaitStart := time.Now()
	select {
	case <-d.stop:
		d.inFlight.Done()
		_ = d.spool.Meta().ResetToReady(row.ID)
		return false
	case lane <- struct{}{}:
	}
	laneWait := time.Since(laneWaitStart)

	go func(r *metadata.SpoolRow) {
		defer func() {
			<-lane
			d.inFlight.Done()
		}()
		// Slow/metered link: serialize media rows (see slowGate doc). Tiny
		// rows already have their own byte-bounded lane (4 MiB worst case);
		// serializing them here defeated that lane and turned a 5,000-entry
		// directory's AppleDouble drain into a many-minute backlog. Acquired
		// BEFORE the InFlight metric so the UI shows truly-active drains, not
		// workers parked on the gate. On stop, the parked row resets to Ready.
		if drainClassGateEnabled() && drainLinkIsSlow() && d.slowGateAppliesTo(lane) {
			select {
			case d.slowGate <- struct{}{}:
				defer func() { <-d.slowGate }()
			case <-d.stop:
				_ = d.spool.Meta().ResetToReady(r.ID)
				return
			}
		}
		d.metrics.InFlight.Add(1)
		defer d.metrics.InFlight.Add(-1)
		d.drainOneWithWaitRoute(rt, r, laneWait)
	}(row)
	return true
}

// withQueuedMediaRows adds to rows (the oldest ready rows) the oldest ready
// rows too large for the small lane. Without them a large file written after
// a burst of small files was not listed until the burst had nearly drained:
// in the remote lab (abroad-noloss, 200 small files, then one of 500 MB) it
// sent no byte for the first 390 s while the media lane stood idle.
func (d *Drainer) withQueuedMediaRows(rows []*metadata.SpoolRow) []*metadata.SpoolRow {
	if d.smallSem == nil || len(rows) == 0 {
		return rows
	}
	media, err := d.listDispatchableLarger(d.smallBytes, d.workers)
	if err != nil {
		log.Printf("drainer: list ready media rows: %v", err)
		return rows
	}
	seen := make(map[int64]bool, len(rows))
	for _, r := range rows {
		seen[r.ID] = true
	}
	for _, r := range media {
		if !seen[r.ID] {
			rows = append(rows, r)
		}
	}
	return rows
}

// laneFor picks the admission semaphore for a row of `size` bytes.
//
// A row of size 0 or unknown takes the MEDIA lane. That is deliberate: the
// small lane's whole safety argument is that its members contribute negligible
// bytes, and a row whose size we do not trust cannot make that promise. Erring
// toward the media lane costs a slot; erring the other way would let an
// unbounded file into a lane sized on the assumption that nothing in it is big.
func (d *Drainer) laneFor(size int64) chan struct{} {
	if d.smallSem != nil && size > 0 && size <= d.smallBytes {
		return d.smallSem
	}
	return d.sem
}

// slowGateAppliesTo reports whether a row's selected lane carries media-sized
// work. Small-lane concurrency is already bounded separately by both worker
// count and bytes, so cellular safety does not require serializing it again.
func (d *Drainer) slowGateAppliesTo(lane chan struct{}) bool { return lane == d.sem }

// drainClassGateEnabled: JM_DRAIN_CLASS_GATE=0 disables the slow-link
// serialization (restores unconditional Workers-wide concurrency).
func drainClassGateEnabled() bool { return os.Getenv("JM_DRAIN_CLASS_GATE") != "0" }

// drainLinkIsSlow reports whether the measured link class is slow or metered —
// the classes where concurrent whole-file drains saturate the uplink and
// starve FUSE (see slowGate). Read per-dispatch: class flips apply live.
// drainPhaseLog reports where a drain's wall time actually goes, gated on
// JM_DRAIN_PHASE_LOG=1.
//
// WHY THIS EXISTS. On 2026-08-18 a controlled drain of 120 x 64 KiB files took
// 96.2s — 802 ms of wall per file at concurrency 4, so 3.1 SECONDS of latency
// per 64 KiB file, while the object store answered PUTs in 29 ms. Three
// successive explanations were proposed from reading the code and ALL THREE
// were wrong: the file-count semaphore (a PUT is a juicefs block, not a file),
// the batch coalescer (the worker returns immediately after enqueue and does
// not wait), and the at-rest re-read (JM_DRAIN_ATREST_VERIFY defaults OFF, so
// it never runs). Reading this function is evidently not sufficient to predict
// its cost. Measure it instead.
var drainPhaseLogEnabled = os.Getenv("JM_DRAIN_PHASE_LOG") == "1"

type drainPhases struct {
	t0                                      time.Time
	openSrc, create, identity, copy, sync_  time.Duration
	close_, spoolSHA, atRest, chtimes, mark time.Duration
	// dispatchWait is time the row spent BETWEEN being claimed by the
	// dispatcher and its lane slot being granted. It is not part of drainOne
	// at all, but it is part of the row's wall clock, and leaving it untimed
	// is what left ~495 ms/row unattributed on 2026-08-18.
	dispatchWait time.Duration
	// main belongs to the attempt, not to its timing: the main file of a "._"
	// file, as it was before this attempt (sidecar_restore.go).
	main mainFile
}

func (p *drainPhases) mark_(d *time.Duration) {
	if !drainPhaseLogEnabled {
		return
	}
	now := time.Now()
	*d = now.Sub(p.t0)
	p.t0 = now
}

func (p *drainPhases) report(path string, size int64) {
	if !drainPhaseLogEnabled {
		return
	}
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000.0 }
	// jmlog, NOT the standard library's log. This report went to log.Printf,
	// which writes to the process's stderr — and a GUI app launched by macOS has
	// no stderr to speak of: the lines reached neither the app's own log file
	// (which only receives jmlog) nor the unified log. So JM_DRAIN_PHASE_LOG=1
	// ran the timing code and threw every measurement away, which is how the
	// drain's phase breakdown stayed unmeasurable in a shipped build while the
	// knob looked available. Same shape as the mutex profiler that was routed
	// but never enabled, and RegenerateFresh that was read but never set.
	jmlog.Info("drain-phase",
		"size", size,
		"dispatchwait_ms", ms(p.dispatchWait),
		"open_ms", ms(p.openSrc),
		"create_ms", ms(p.create),
		"ident_ms", ms(p.identity),
		"copy_ms", ms(p.copy),
		"sync_ms", ms(p.sync_),
		"close_ms", ms(p.close_),
		"spoolsha_ms", ms(p.spoolSHA),
		"atrest_ms", ms(p.atRest),
		"chtimes_ms", ms(p.chtimes),
		"mark_ms", ms(p.mark),
		"path", path)
}

func drainLinkIsSlow() bool {
	c := netprofile.Default().Class()
	return c == netprofile.ClassSlow || c == netprofile.ClassMetered
}

const (
	drainSyncMinBytes     = int64(256 << 10)
	drainSyncMeteredBytes = int64(1 << 20)
	drainSyncDefaultBytes = int64(4 << 20)
	// drainSyncSlowBytes is four JuiceFS blocks: the app mounts with
	// --max-uploads 4, and JuiceFS uploads a block when it fills, so four
	// blocks travel in parallel between two checkpoints. At 2 MiB (before
	// 2026-11-11) every checkpoint flushed a half block and waited for it:
	// one upload in flight, and on a lossy 200 ms link one TCP stream
	// carries about 0.7 Mbit/s, so a 500 MB save needed about 90 minutes.
	// A checkpoint waits for at most 16 MiB, about 48 s at four such
	// streams, far inside the 900 s macFUSE daemon timeout.
	drainSyncSlowBytes = int64(16 << 20)
	// drainSyncMaxBytes bounds JM_DRAIN_SYNC_BYTES. A checkpoint must stay
	// far from a whole-file Fsync, which wedged macFUSE on the 1.18 GB
	// Finder copy.
	drainSyncMaxBytes = int64(64 << 20)
)

// durableSyncInterval reads the live class for every row so a LAN↔cellular
// handoff changes the maximum dirty window without an app restart. A bounded
// interval prevents the single whole-file Fsync that wedged macFUSE on the
// 1.18 GB Finder copy.
func (d *Drainer) durableSyncInterval() int64 {
	if d.syncIntervalBytes > 0 {
		if d.syncIntervalBytes < drainSyncMinBytes {
			return drainSyncMinBytes
		}
		if d.syncIntervalBytes > drainSyncMaxBytes {
			return drainSyncMaxBytes
		}
		return d.syncIntervalBytes
	}
	snap := netprofile.Default().Snapshot()
	var interval int64
	switch snap.Class {
	case netprofile.ClassMetered:
		interval = drainSyncMeteredBytes
	case netprofile.ClassSlow:
		interval = drainSyncSlowBytes
	default:
		interval = drainSyncDefaultBytes
	}
	if snap.LowBandwidth {
		interval = lowBandwidthSyncCap(interval, snap.BytesPerSec)
	}
	return interval
}

// drainSyncLowBandwidthBudget is how many seconds of the measured rate one
// checkpoint may hold on a low-bandwidth link.
//
// A far, thin link without a cost flag is ClassSlow (the slow-RTT floor), so
// it would checkpoint every 16 MiB. A capped hotspot throttled to 128 kbit/s
// needs about 1050 s for that: past the 900 s macFUSE daemon timeout, so the
// mount fails and remounts. The profile measures only the DOWNLOAD rate, and
// an uplink is often several times slower, so the budget is 60 s of the
// download rate: the checkpoint still clears 900 s on an uplink 15 times
// slower. Examples: 128 kbit/s -> 1 MiB (the metered floor, about 65 s up at
// that rate); 2 Mbit/s -> 14 MiB.
const drainSyncLowBandwidthBudget = 60

// lowBandwidthSyncCap caps a checkpoint interval at the budget's worth of the
// measured rate, in whole MiB, and never below drainSyncMeteredBytes.
func lowBandwidthSyncCap(interval int64, bytesPerSec float64) int64 {
	if bytesPerSec <= 0 {
		return drainSyncMeteredBytes
	}
	budget := int64(bytesPerSec*drainSyncLowBandwidthBudget) &^ (1<<20 - 1)
	if budget < drainSyncMeteredBytes {
		budget = drainSyncMeteredBytes
	}
	if budget < interval {
		return budget
	}
	return interval
}

// acquireDrainFUSESlot registers a drain as background FUSE data work. It
// waits without occupying the gate so cached foreground reads retain the
// reserve enforced by backgroundFUSEDataWidth. Stop aborts the wait cleanly.
//
// Media first, bounded: while a media-lane drain waits and media drains hold
// fewer than half the background slots, small-lane drains do not take a freed
// slot (smallYieldsToMedia). Without this the small lane (as wide as the background gate
// on a slow link) held every slot while a burst of small files drained, and
// a large file uploaded nothing until the burst ended: in the remote lab
// (abroad-noloss, 200 small files and one 500 MB file) the large file sent
// 0 bytes for the first 390 s.
func (d *Drainer) acquireDrainFUSESlot() (release func(), ok bool) {
	return d.acquireDrainFUSESlotFor(false)
}

// smallYieldsToMedia: a small drain leaves a freed slot to a waiting media
// drain only while media drains hold fewer than half the background slots
// (at least one). Small saves (.prproj, .drp, sidecars) therefore keep at
// least half, and a large file always gets one. While they yield, and whenever
// the shared share is full, small saves also have reserved slots of their
// own (trySmallReserveFUSESlot): with a share of 1, half is nothing.
func (d *Drainer) smallYieldsToMedia() bool {
	if d.mediaGateWaiters.Load() == 0 {
		return false
	}
	share := backgroundFUSEDataWidth() / 2
	if share < 1 {
		share = 1
	}
	return int64(d.mediaGateHeld.Load()) < share
}

// trySmallReserveFUSESlot admits a small-lane drain on a slot reserved for
// the small lane (smallReserveSlots: 2 on a metered link, 1 elsewhere),
// outside the shared background share.
//
// WHY A RESERVE. The background share is half the class width: 4 on a slow
// link, 1 on a metered one. A media drain holds its slot for the whole upload,
// and the media lane is serialized on slow and metered links (slowGate). With
// a background share of 1 that one upload owned the only slot, and every small
// save waited behind it. Measured on the founder's laptop 2026-11-11 (abroad,
// main 47e140a): one 500 MB render held the slot, the small workers spun here,
// and 2 of 201 saved files reached the server in 10 minutes. At 0.9 Mbit/s the
// render needs about 75 minutes, so for that time a .prproj save existed only
// on the laptop.
//
// The reserve is smallReserveSlots slots (1, or 2 on a metered link). It is counted as
// background, so foreground admission (counted apart, acquireFUSEData) never
// sees it, and it is left out of the shared background share
// (fuseReserveInFlight), so it never takes a media drain's or read-ahead's
// slot. It is admitted against the base ceiling (16, the panic-derived limit),
// not the class width: everything in flight stays under that ceiling.
// A small-lane row is at most smallBytes (1 MiB by default), so the reserve
// adds no bulk upload to a metered uplink. Small drains try the shared share
// first and use the reserve only when it is refused, or while they yield the
// shared share to a waiting media drain (smallYieldsToMedia).
//
// A WEDGED small drain holds its reserve slot until its FUSE call returns:
// the macFUSE daemon timeout, or the drain's own copy deadline. Until then the
// small lane has one reserve slot fewer (none, with one slot). That is the
// same bound every gate holder has; the reserve adds no new way to leak.
func (d *Drainer) trySmallReserveFUSESlot() (release func(), ok bool) {
	if !fuseDataGateEnabled {
		return func() {}, true
	}
	limit := smallReserveSlots()
	for {
		held := d.smallReserveHeld.Load()
		if held >= limit {
			return nil, false
		}
		if d.smallReserveHeld.CompareAndSwap(held, held+1) {
			break
		}
	}
	if !admitReserveFUSEData() {
		d.smallReserveHeld.Add(-1)
		return nil, false
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			releaseReserveFUSEData()
			d.smallReserveHeld.Add(-1)
		})
	}, true
}

// smallReserveSlots is how many reserve slots the small lane may hold at
// once. On a metered link the shared background share is 1, which a large
// file's upload holds, so the reserve is all the small lane has: 2 there,
// 1 elsewhere (a slow link's shared share is 4). Small rows are at most
// smallBytes (1 MiB by default), so 2 adds no bulk transfer.
// JM_DRAIN_SMALL_RESERVE sets it (0 turns the reserve off).
func smallReserveSlots() int32 {
	if v := os.Getenv("JM_DRAIN_SMALL_RESERVE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 && n <= 4 {
			return int32(n)
		}
	}
	if netprofile.Default().Class() == netprofile.ClassMetered {
		return 2
	}
	return 1
}

func (d *Drainer) acquireDrainFUSESlotFor(small bool) (release func(), ok bool) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	if !small {
		d.mediaGateWaiters.Add(1)
		defer d.mediaGateWaiters.Add(-1)
	}
	for {
		if small && d.smallYieldsToMedia() {
			// Leave the shared share to the waiting media drain, but keep
			// draining small saves on the reserved slot.
			if release, ok := d.trySmallReserveFUSESlot(); ok {
				return release, true
			}
			select {
			case <-d.stop:
				return func() {}, false
			case <-ticker.C:
			}
			continue
		}
		if release, ok := tryAcquireFUSEDataBackground(); ok {
			if small {
				return release, true
			}
			d.mediaGateHeld.Add(1)
			var once sync.Once
			return func() {
				once.Do(func() {
					d.mediaGateHeld.Add(-1)
					release()
				})
			}, true
		}
		if small {
			if release, ok := d.trySmallReserveFUSESlot(); ok {
				return release, true
			}
		}
		// An operator may deliberately set JM_FUSE_DATA_GATE=1. The normal
		// background policy reserves that sole slot, which is correct for
		// optional warming but would stop required spool durability forever.
		// In that degenerate configuration, contend through the foreground
		// admission path instead; it remains bounded and observable.
		if fuseDataGateEnabled && backgroundFUSEDataWidth() == 0 {
			if release, ok := acquireFUSEData(); ok {
				return release, true
			}
		}
		select {
		case <-d.stop:
			return func() {}, false
		case <-ticker.C:
		}
	}
}

// drainOne copies a single spool file into the FUSE mount, SHA-verifies
// the copy, and dispositions the row.
// drainOneWithWait is drainOne plus the lane-wait it should attribute. Split
// rather than changing drainOne's signature because drainOne is called directly
// from tests and from the recovery path, where there is no lane wait.
func (d *Drainer) drainOneWithWait(row *metadata.SpoolRow, laneWait time.Duration) {
	d.drainOneWithWaitRoute(d.nsRoute(), row, laneWait)
}

func (d *Drainer) drainOneWithWaitRoute(rt drainRoute, row *metadata.SpoolRow, laneWait time.Duration) {
	pendingLaneWait.Store(row.ID, laneWait)
	defer pendingLaneWait.Delete(row.ID)
	d.drainOneRoute(rt, row)
}

// pendingLaneWait carries the lane wait from dispatchRow to drainOne for the
// phase log only. Keyed by row ID, deleted on return.
var pendingLaneWait sync.Map

func (d *Drainer) drainOne(row *metadata.SpoolRow) {
	d.drainOneRoute(d.nsRoute(), row)
}

// drainOneRoute drains row, and then the conflict copy that its save became
// (saveBeside). An upload holds a slot of the data gate, and a metered link has one
// for all: a copy that is sent from inside the upload would wait for it for ever.
func (d *Drainer) drainOneRoute(rt drainRoute, row *metadata.SpoolRow) {
	for row != nil {
		d.drainRow(rt, row)
		next, _ := d.besideNext.LoadAndDelete(row.ID)
		row, _ = next.(*metadata.SpoolRow)
	}
}

func (d *Drainer) drainRow(rt drainRoute, row *metadata.SpoolRow) {
	if d.ns != nil { // the feed's news of a folder is this upload's own (fresh_folder.go)
		d.ns.own.begin()
		defer d.ns.own.end()
	}
	if d.onDrainCommit == nil && (d.batch == nil || d.onBatchDrainComplete == nil) {
		d.holdCompletion(row, errors.New("exact-size completion hook not wired"))
		return
	}
	defer d.ownChanges.begin(row.NFSPath)(nil) // failTransient notes a failure
	uploadStep("begin", row)
	ph := &drainPhases{t0: time.Now()}
	if v, ok := pendingLaneWait.Load(row.ID); ok {
		ph.dispatchWait, _ = v.(time.Duration)
	}
	d.metrics.DrainsAttempted.Add(1)

	if row.DrainAttempts >= d.maxAttempts && row.PauseSince.IsZero() {
		// Exhausted before we even started this attempt. A paused row (it
		// already changed the server copy) is bounded by time instead; see
		// pauseIfServerCopyAtRisk.
		d.failPermanent(row, fmt.Sprintf("retry budget exhausted (%d attempts)", row.DrainAttempts))
		return
	}

	// V2.3 G0: last-line identity guard for a worker that raced the
	// dispatcher's park (mount unmounted between dispatch and here). Writing
	// into a plain-dir mountpoint "succeeds" onto the local disk and strands
	// the bytes — refuse and pause instead (ErrFUSEIdentityGate routes to
	// failTransient's infra-pause branch: requeue, no budget burn).
	if ok, reason := rt.canDrain(); !ok {
		d.failTransient(row, fmt.Errorf("%s: %w", reason, pin.ErrFUSEIdentityGate))
		return
	}

	// H-8B: hold the project's lease before any backend write (the parent
	// MkdirAll included), so a large ingest into a project another Mac holds
	// stays on this Mac instead of being uploaded and refused.
	lease, leaseOK := d.leaseGate(row)
	if !leaseOK {
		return
	}

	// Every sidecar uses acknowledged completion; the former opt-in skip
	// could mutate its mirror before completion was durably qualified.

	// A pending folder is created by the dispatcher with its reserved inode;
	// MkdirAll here would create it with another one.
	if d.spool.pendingAncestor(row.NFSPath) {
		_ = d.spool.Meta().ResetToReady(row.ID)
		d.scheduleDelayedWake(drainOfflineRecheck)
		return
	}
	dest := filepath.Join(d.fuseRoot, row.NFSPath)
	if !d.makeParentOfRow(rt, row) {
		return
	}

	src, err := os.Open(row.SpoolFile)
	if err != nil {
		if os.IsNotExist(err) {
			// Spool file gone — nothing to do. Mark failed permanently
			// since there's no data to retry.
			d.failPermanent(row, "spool file missing on disk")
			return
		}
		d.failTransient(row, fmt.Errorf("open spool: %w", err))
		return
	}
	defer src.Close()

	// Draining is background work on the same FUSE daemon Finder reads through.
	// Count it against the background half of the global data gate for the whole
	// destination lifecycle; foreground reads always retain their reservation.
	releaseFUSE, admitted := d.acquireDrainFUSESlotFor(d.smallSem != nil && d.laneFor(row.Size) == d.smallSem)
	if !admitted {
		_ = d.spool.Meta().ResetToReady(row.ID)
		return
	}
	defer releaseFUSE()

	// #103: capture the spool file's on-disk mtime — the client's last-write
	// time, which is exactly what the in-flight spool served as ModTime while
	// this file was pending. The open/create below would otherwise stamp the backend
	// (JuiceFS) inode with the DRAIN time; once reconcileDir later refreshes
	// this entry from the backend, the served mtime jumps forward and trips
	// "modified since last save" in Premiere (and misleads any mtime-sensitive
	// tool: backups, sync). We restore this mtime after the copy+verify below.
	var spoolMtime time.Time
	if si, statErr := src.Stat(); statErr == nil {
		spoolMtime = si.ModTime()
	}

	// Never let a contribution silently replace another producer's derivative.
	// This sits before the copy so a refused write costs no transfer. See
	// deriv_clobber_guard.go —
	// on 2026-08-11 this was 14 uploads that would each have replaced a
	// full-resolution farm waveform with a 2,000-pixel preview.
	if cerr := d.checkDerivClobberRoute(rt, row.NFSPath, dest, row.SpoolFile, row.Size); cerr != nil {
		if errors.Is(cerr, errOwnerUnknown) {
			d.failTransient(row, cerr)
			return
		}
		d.failPermanent(row, cerr.Error())
		return
	}

	// The guard approved this write. If the blob being replaced belongs to the
	// other producer we must UNLINK it first: an in-place O_TRUNC open needs
	// write permission on the file, which we do not have on a root-owned 0644
	// blob even though we own the directory. The drain then takes the new-name
	// path below.
	if err := d.prepareDerivOverwriteRoute(rt, row.NFSPath, dest); err != nil {
		d.failTransient(row, err)
		return
	}
	// H-8: an existing destination is rewritten in place (inode kept); a new
	// name is copied to a private O_EXCL stage. The decision, the claim
	// recheck and the in-place open run under the namespace lease.
	if main, ok := mainFileOf(row.NFSPath); ok {
		ph.main = d.lookAtMainFile(rt, main)
	}
	defer d.writers.end(row.ID)
	// Before the look whether the save has a hidden file: from here on it gets none, until
	// the bytes are read (front.go).
	bytesRead := d.spool.fronts.whole.add(row.SpoolFile)
	defer bytesRead()
	tgt, ok := d.openDrainTargetRoute(rt, row, dest, lease, spoolMtime)
	if !ok {
		return
	}
	_, accepted := d.rowDrainBase(row)
	tainted := lease.taints(accepted)
	if tgt.adoptIno != 0 {
		// openDrainTarget already set the time, under the lease. The spool
		// bytes are needed only for a sidecar body (small files); an adopted
		// install can be a large file that must not be read into memory.
		var data []byte
		if row.Size <= sidecarMaxFile && row.PunchedEnd == 0 {
			if data, _, ok = d.directReadSpool(row, src); !ok {
				return
			}
		}
		mtime := spoolMtime
		if mtime.IsZero() {
			mtime = time.Now()
		}
		d.finishPublished(rt, row, dest, tgt.adoptIno, tgt.adoptDev, mtime, data, ph)
		return
	}
	if tgt.stage != nil && tgt.stage.parts != nil {
		d.finishFront(rt, row, tgt, dest, spoolMtime, tainted, ph)
		return
	}
	if tgt.direct {
		// A small file under a free name: published whole, no stage.
		if d.drainDirect(rt, row, src, dest, spoolMtime, tainted, ph) {
			return
		}
		instance, _ := d.instanceID()
		stage, err := d.createDrainStageRoute(rt, dest, instance, row.ID)
		if err != nil {
			d.failTransient(row, fmt.Errorf("create drain stage: %w", err))
			return
		}
		tgt = &drainTarget{f: stage.f, path: stage.path, stage: stage}
	}
	dst := tgt.f
	osf, isOS := dst.(*os.File)
	// Review fix (phase-1 adversarial review, HIGH — the TOCTOU that would
	// have reopened the 174GB incident): the path-based identity gate above
	// reads a ≤2s-stale cache, so a mount torn down moments before Create
	// can still pass it and the file lands on the plain dir — where every
	// downstream safeguard (copy, fsync, SHA, at-rest re-read) verifies the
	// same local bytes and "succeeds". The fd's filesystem binding is
	// immutable, so checking the OPEN fd is race-free regardless of what
	// mounts or unmounts afterwards.
	if isOS {
		if err := pin.FUSEIdentityCheckFD(osf.Fd()); err != nil {
			_ = dst.Close()
			tgt.abandon()
			d.failTransient(row, err)
			return
		}
	}
	// Capture where dest actually lives for the pre-completion device check.
	// syscall.Stat_t.Dev is int32 on Darwin and uint64 on Linux. Normalize it
	// here so the same source builds on both the desktop and server targets.
	var destDev, destIno uint64
	destDevValid := false
	var destIdentity string
	if fi, err := dst.Stat(); err == nil {
		if sys, ok := fi.Sys().(*syscall.Stat_t); ok {
			destDev = uint64(sys.Dev)
			destIno = uint64(sys.Ino)
			destDevValid = true
			destIdentity = fmt.Sprintf("%d:%d", uint64(sys.Dev), sys.Ino)
		}
	}

	ph.mark_(&ph.identity)
	buf := make([]byte, 1<<20)
	syncInterval := d.durableSyncInterval()
	// On macOS, os.File.Sync issues fcntl(F_FULLFSYNC). That operation is for
	// forcing a LOCAL physical disk's volatile cache to stable media; it is not
	// the FUSE fsync operation. JuiceFS/macFUSE accepts it but can leave the Go
	// thread in an uninterruptible kernel wait for its full daemon timeout
	// (15-17 minutes observed live), which also starves the embedded control
	// plane. Wrap the destination so Darwin uses fsync(2), which crosses the
	// actual FUSE fsync boundary. With JuiceFS --writeback disabled, successful
	// fsync still means the checkpoint reached the backend; the spool copy is
	// retained until all checkpoints, verification, close, and row commit pass.
	var copyDst durableSyncWriter = dst
	if isOS {
		copyDst = fuseDurableFile{File: osf}
	}
	if tgt.keep > 0 {
		copyDst = &resumeWriter{durableSyncWriter: copyDst, skip: tgt.keep}
	}
	takenBack := func() bool { return d.spool.isTakenBack(row.ID) }
	copyDst = supersededWriter{copyDst, func() bool { uploadStep("send", row); return takenBack() }, func() (bool, error) { return d.drainStillClaimed(row) }, d.spool.roomMoves}
	copyResult, copyErr := copyWithDurableCheckpoints(copyDst, src, syncInterval, buf)
	n := copyResult.Bytes
	uploadStep("sent", row)
	ph.mark_(&ph.copy)
	// copyWithDurableCheckpoints includes every destination Sync. With JuiceFS
	// writeback disabled, each call waits for the corresponding backend PUT;
	// the local spool remains the safety copy until every checkpoint and the
	// final row commit succeed.
	if ph.copy >= copyResult.SyncDuration {
		ph.copy -= copyResult.SyncDuration
	}
	ph.sync_ = copyResult.SyncDuration
	if copyResult.MaxSync >= 10*time.Second {
		jmlog.Warn("drain: durable checkpoint was slow",
			"path", row.NFSPath,
			"max_sync_ms", copyResult.MaxSync.Milliseconds(),
			"sync_calls", copyResult.SyncCalls,
			"interval_bytes", syncInterval,
			"link_class", netprofile.Default().Class().String())
	}
	// Keep a capability for the original destination across Close and both
	// completion modes. The original Close remains a separate qualification.
	var dupFD int
	var dupErr error
	if isOS {
		dupFD, dupErr = syscall.Dup(int(osf.Fd()))
		if dupErr == nil {
			syscall.CloseOnExec(dupFD)
		}
	}
	closeErr := dst.Close()
	var retainedDst *os.File
	if isOS && dupErr == nil {
		retainedDst = os.NewFile(uintptr(dupFD), dest)
		defer func() {
			if retainedDst != nil {
				_ = retainedDst.Close()
			}
		}()
	}
	ph.mark_(&ph.close_)
	if errors.Is(copyErr, errSuperseded) {
		tgt.abandon()
		d.takenBackInPlace(rt, row, tgt, dest, destIno, max(n, tgt.keep))
		jmlog.Info("drain: stopped the upload of a save that a newer one replaced, or that has another name now", "path", row.NFSPath, "sent", n)
		return
	}
	if copyErr != nil {
		tgt.abandon() // never removes dest
		d.failTransient(row, fmt.Errorf("copy to fuse: %w", copyErr))
		return
	}
	if closeErr != nil {
		tgt.abandon()
		d.failTransient(row, fmt.Errorf("close fuse fd: %w", closeErr))
		return
	}
	if isOS && dupErr != nil {
		tgt.abandon()
		d.failTransient(row, fmt.Errorf("retain fuse fd: %w", dupErr))
		return
	}
	if destIdentity == "" {
		tgt.abandon()
		d.failTransient(row, metadata.ErrMirrorConflict)
		return
	}
	if n != row.Size {
		tgt.abandon()
		d.failTransient(row, fmt.Errorf("size mismatch: expected %d, got %d", row.Size, n))
		return
	}

	copyStreamSHA := copyResult.SHA256[:]
	if len(row.SHA256) > 0 && !bytes.Equal(copyStreamSHA, row.SHA256) {
		// The bytes we read out of the spool file disagree with the
		// streaming SHA recorded at spool-write time → bit flip on the
		// spool SSD between write and re-read. Quarantine; retry would
		// just re-detect.
		d.quarantine(row, fmt.Sprintf("sha mismatch (spool): streamed=%x diskread=%x", row.SHA256, copyStreamSHA))
		tgt.abandon()
		return
	}

	bytesRead()

	// HIGH-1 fix (slice B reviewer): re-read the destination through
	// the FUSE mount and re-hash, then compare. The streaming hash
	// above proves "bytes we sent to dst.Write match row.SHA256", but
	// it does NOT prove what landed at-rest in JuiceFS — FUSE-side
	// page cache or JuiceFS writeback could have corrupted the bytes
	// in flight. The disk-readback is one sequential pass per file;
	// negligible on a video-editor machine vs the cost of silently
	// drained corruption.
	//
	// row.SHA256 is now ALWAYS populated: sequential writes carry the streaming
	// hash, and finalizeLocked derives a disk reference for out-of-order writes
	// (so this at-rest check, and the spool-SSD check above, run for EVERY
	// file). The len>0 guard remains only as defense for a finalize-time disk
	// hash that failed to compute.
	if d.atRestVerify && len(row.SHA256) > 0 {
		atRestSHA, _, hashErr := d.nsHashFile(rt, tgt.path)
		if hashErr != nil {
			// Could not re-read what we just wrote. Treat as transient.
			tgt.abandon()
			d.failTransient(row, fmt.Errorf("post-copy reread for SHA verify: %w", hashErr))
			return
		}
		if !bytes.Equal(atRestSHA, row.SHA256) {
			// The FUSE at-rest copy differs from the verified reference, but the
			// spool-side check above PASSED — so the spool file holds GOOD data.
			// This is FUSE/writeback corruption (or a transient coherence blip),
			// NOT lost data: re-draining the preserved spool file fixes it.
			// failTransient retries (a blip clears), and on exhaustion
			// failPermanent KEEPS the spool file in place so RetryFailed can
			// recover the good bytes. We deliberately do NOT quarantine here —
			// quarantine moves the file aside and RetryFailed skips it, which
			// for recoverable, good-on-spool data would be needless loss of a
			// photo. (The spool-side mismatch above DOES quarantine — that one
			// is genuine spool-SSD corruption with no good copy.)
			reason := fmt.Sprintf("sha mismatch (fuse at-rest): fuse=%x want=%x — spool good, re-draining", atRestSHA, row.SHA256)
			tgt.abandon()
			d.failTransient(row, fmt.Errorf("%s", reason))
			return
		}
	}

	// Review fix (phase-1 adversarial review, belt-and-suspenders half of the
	// TOCTOU close): before declaring the drain complete — which deletes the
	// spool copy, the only other copy of these bytes — confirm dest still
	// lives on the SAME device as the CURRENT mountpoint. If a remount landed
	// mid-copy, the bytes went to a dead mount instance (or the plain dir,
	// though the fd check at Create already catches that) and the current
	// mount does not have them: requeue instead of completing. os.Stat on a
	// healthy mount is cheap; on a wedged one it can block — same hazard
	// class as the at-rest re-read above (drainer worker, not the hot path).
	if isOS && destDevValid {
		if fi, statErr := os.Stat(d.fuseRoot); statErr == nil {
			if sys, ok := fi.Sys().(*syscall.Stat_t); ok && uint64(sys.Dev) != destDev {
				tgt.abandon()
				d.failTransient(row, fmt.Errorf("dest device %d != current mount device %d (remount raced the copy): %w",
					destDev, sys.Dev, pin.ErrFUSEIdentityGate))
				return
			}
		}
	}

	// #103: preserve the client's mtime on the backend inode. The open/create
	// stamped it with the drain time; restore the spool file's mtime (what the client
	// wrote / what the in-flight spool served) so the served mtime stays STABLE
	// across the spool→backend→reconcile lifecycle instead of jumping forward at
	// the next reconcileDir refresh. Best-effort: the bytes are already SHA-
	// verified at rest here, so a Chtimes failure leaves the (wrong) drain-time
	// mtime but never loses data. Placed before BOTH the batch and inline
	// completion paths so every drained file is covered.
	// Publish the timestamp the backend actually accepted, not a new drain-time
	// value. Reconcile reads this exact mtime back from FUSE; if the mirror used
	// time.Now instead, a complete cached AppleDouble body would immediately fail
	// validation and Finder's next offline range write would surface ACCES.
	drainedMtime := time.Now()
	var drainedCtime time.Time
	var asked time.Time
	mtimeApplied := false // the server has drainedMtime to the nanosecond
	// An in-place drain keeps the file's inode: its echo is this client's own
	// bytes (metadata/own_marks.go). The value is known before the Chtimes,
	// so it is marked first: the attr push can see the change as soon as it
	// lands (review 99e L1). A stage gets a new inode, reported as it is.
	markOwn := func(mtime time.Time) {
		if tgt.stage == nil && !mtime.IsZero() {
			if owner := d.spool.Meta().Owner(); owner != nil {
				owner.NoteOwnBytes(row.NFSPath, row.Size, mtime, mtime)
			}
		}
	}
	if !spoolMtime.IsZero() {
		markOwn(spoolMtime)
		if got, gotCtime, err := d.dateUploadedTimes(rt, retainedDst, tgt.path, destIno, spoolMtime); err != nil {
			log.Printf("drain: preserve client mtime failed (non-fatal) path=%s: %v", row.NFSPath, err)
		} else {
			drainedMtime, drainedCtime, asked = got, gotCtime, spoolMtime
			mtimeApplied = true
			if !got.Equal(spoolMtime) {
				markOwn(got)
			}
		}
	}
	if !mtimeApplied {
		// Rare fallback only: avoid adding a FUSE GETATTR to every successful
		// drain. If Chtimes failed (or no source timestamp existed), sample the
		// backend inode so the mirror still agrees with the next reconcile.
		if fi, statErr := d.nsStat(rt, tgt.path, true); statErr == nil {
			drainedMtime = time.Unix(fi.ModTime().Unix(), 0)
			drainedCtime = fileInfoCtime(fi)
			markOwn(fi.ModTime()) // known only after the fact
		}
	}
	if mtimeApplied && tgt.stage == nil {
		d.recordUploaded(rt, row, dest, destIno, drainedMtime)
	} else if mtimeApplied {
		tgt.stage.mtime = drainedMtime // recorded once it has its name
	}
	uploadStep("dated", row)
	if tgt.stage == nil && takenBack() {
		d.takenBackInPlace(rt, row, tgt, dest, destIno, n)
		return
	}
	ph.mark_(&ph.chtimes)
	// Read a bounded complete metadata body from the exact source FD while it
	// is still owned by this worker. Never rediscover it by public pathname.
	var sidecarBody []byte
	if row.Size > 0 && row.Size <= sidecarMaxFile && cacheableMetaName(filepath.Base(row.NFSPath)) {
		body := make([]byte, int(row.Size))
		if _, err := io.ReadFull(io.NewSectionReader(src, 0, row.Size), body); err != nil {
			tgt.abandon()
			d.holdCompletion(row, fmt.Errorf("stage exact sidecar body: %w", err))
			return
		}
		hash := sha256.Sum256(body)
		if len(row.SHA256) == 0 || !bytes.Equal(hash[:], row.SHA256) {
			tgt.abandon()
			d.holdCompletion(row, metadata.ErrMirrorConflict)
			return
		}
		sidecarBody = body
	}

	// H-8: a new name is published by one no-replace rename under the
	// namespace lease, after rechecking that the row was not canceled.
	if tgt.stage != nil && !d.installNewName(rt, row, tgt.stage, dest, tainted) {
		return
	}

	uploadStep("named", row)
	var engFD drainEffectFile
	if !isOS {
		var err error
		if engFD, err = d.newEngineEffectFile(rt, dest, destIno, nil); err != nil {
			d.failTransient(row, fmt.Errorf("dest rel: %w", err))
			return
		}
	}
	var postCtimeNs int64
	if mtimeApplied && d.ns != nil && d.ns.tracksLateRename(row.NFSPath) {
		var fi os.FileInfo
		var statErr error
		if retainedDst != nil {
			fi, statErr = retainedDst.Stat()
		} else {
			fi, statErr = d.nsStat(rt, dest, true)
		}
		if statErr == nil && statInode(fi) == destIno && fi.Size() == n && fi.ModTime().Equal(drainedMtime) {
			postCtimeNs = fileCtimeNs(fi)
		}
	}
	pd := pendingDrain{row: row, dest: dest, n: n, mtime: drainedMtime, ctime: drainedCtime, exact: mtimeApplied, asked: asked, fd: retainedDst, engFD: engFD, sidecarBody: sidecarBody, backingIdentity: destIdentity, ctimeNs: postCtimeNs, main: ph.main}
	if d.batch != nil {
		d.batch.enqueue(pd)
		retainedDst = nil
		ph.mark_(&ph.mark)
		ph.report(row.NFSPath, row.Size)
		return
	}

	d.completeInline(pd)
	retainedDst = nil
	ph.mark_(&ph.mark)
	ph.report(row.NFSPath, row.Size)
}

// refusedForRights is what the list of failed saves says about such a refusal.
const refusedForRights = "the file or its folder is read-only on the server; make it writable, then use Retry (this Mac keeps the save)"

// failTransient: retryable failure path. Bumps attempts, schedules a
// delayed wake (so the dispatcher re-picks the row after backoff), and
// returns. If the bump would exceed maxAttempts, transitions to
// permanent failure instead.
//
// HIGH-3 fix (reviewer): the backoff sleep does NOT happen in this
// worker goroutine. Holding the semaphore slot during a 30 s backoff
// blocks healthy work for up to that long when all workers are in
// transient failure. Instead, we schedule a separate timer goroutine
// that fires wakeNonBlocking after the delay; the worker returns
// immediately, freeing its sem slot.
func (d *Drainer) failTransient(row *metadata.SpoolRow, err error) {
	d.ownChanges.begin(row.NFSPath)(err)
	// H-8B: the proxy refused the write (another Mac holds the project).
	// Keep the change on this Mac until the project is free; it is not a
	// failure of this file.
	if d.holdIfRefused(row, err) {
		return
	}
	// Infrastructure-unavailable (the destination filesystem is gone, not the
	// file): a JuiceFS FUSE mount that vanished mid-drain returns ENXIO
	// ("device not configured"), ENODEV, or ENOTCONN for every op against it.
	// This happens during a restart/unmount window. Spending the per-file
	// attempt budget on an OUTAGE would permanently `failed` every in-flight
	// drain within ~maxAttempts*backoff (≈2.5 min) — and a `failed` row is the
	// last copy of a photo. Treat it as a pause, NOT a per-file failure:
	// requeue to `ready` WITHOUT bumping drain_attempts, and re-drive after a
	// fixed backoff once the mount returns. "We can't lose photos."
	//
	// OFFLINE is the same class of outage from the row's perspective: a drain
	// that was in flight when the link dropped (or that raced the dispatcher's
	// pause) fails against the unreachable backend with an error that is NOT
	// necessarily ENXIO (the FUSE mount is still up; only MinIO/Redis is gone),
	// so isInfraUnavailable wouldn't catch it. Gate on pin.IsOffline() too:
	// don't spend this photo's per-file budget on a network outage. The
	// dispatcher is already parked offline, so this just resets the in-flight
	// row to `ready`; it drains on reconnect.
	if isInfraUnavailable(err) || pin.IsOffline() || errors.Is(err, pin.ErrFUSEIdentityGate) {
		if rErr := d.spool.Meta().DeferReady(row.ID, time.Now().Add(infraUnavailableBackoff)); rErr != nil {
			log.Printf("drainer: infra-pause reset %d: %v", row.ID, rErr)
		}
		d.metrics.DrainsRetried.Add(1)
		d.scheduleDelayedWake(infraUnavailableBackoff)
		return
	}
	// F2: a row that already changed the server copy must not run out its
	// attempt budget and leave that copy damaged with nothing retrying it.
	// Waiting does not end a refusal for the rights (a file or folder that
	// somebody made read-only): after the usual attempts the person sees it
	// in the list of failed saves. That is EACCES alone. JuiceFS says EPERM
	// for what cannot be now: a save that is being installed, a file in the trash.
	refused := errors.Is(err, syscall.EACCES)
	if !refused && d.pauseIfServerCopyAtRisk(row, err) {
		return
	}
	nextAttempts := row.DrainAttempts + 1
	if nextAttempts >= d.maxAttempts {
		why := err.Error()
		if refused {
			why = refusedForRights + ": " + why
		}
		d.failPermanent(row, why)
		return
	}
	delay := d.backoffDuration(nextAttempts)
	if rErr := d.spool.MarkDrainRetry(row.ID, err.Error(), time.Time{}, time.Now().Add(delay)); rErr != nil {
		log.Printf("drainer: mark retry %d: %v", row.ID, rErr)
	}
	d.metrics.DrainsRetried.Add(1)
	d.scheduleDelayedWake(delay)
}

// infraUnavailableBackoff is the fixed delay before re-driving a row that
// failed because the destination FUSE mount was unavailable. Kept short so
// recovery is prompt once the mount returns, but long enough that a sustained
// outage doesn't tight-spin the dispatcher. Under the soft-mount timeout.
var infraUnavailableBackoff = 5 * time.Second // tests make it short

// drainOfflineRecheck is how often the parked dispatcher re-checks pin state
// while offline, so it resumes draining within a few seconds of reconnect
// rather than waiting a full pollFallback. Well under the NFS soft-mount
// window; reconnect itself is ~instant (manual toggle / auto recovery), so
// this bounds the resume latency without tight-spinning.
var drainOfflineRecheck = 3 * time.Second // tests make it short

// isInfraUnavailable reports whether err indicates the destination filesystem
// (the JuiceFS FUSE mount) is unavailable, as opposed to a problem with the
// individual file. A dead/unmounting FUSE mount surfaces as ENXIO ("device
// not configured" on Darwin), ENODEV, or ENOTCONN for every operation. These
// are transient outage conditions — the row must be re-driven without
// counting against its permanent-failure budget, never lost. errors.Is walks
// the *os.PathError → syscall.Errno chain through our fmt.Errorf("%w") wraps.
func isInfraUnavailable(err error) bool {
	return errors.Is(err, syscall.ENXIO) ||
		errors.Is(err, syscall.ENODEV) ||
		errors.Is(err, syscall.ENOTCONN)
}

// backoffDuration returns the exponential-backoff delay for the given
// attempt count, capped at 30 s. Pulled out of sleepBackoff so it can
// be reused by both the in-worker path (test compat) and the
// out-of-worker delayed wake.
func (d *Drainer) backoffDuration(attempts int) time.Duration {
	// The upper bound keeps the shift from overflowing: some work is retried
	// for as long as the app runs.
	attempts = min(max(attempts, 1), 16)
	delay := d.backoffBase << (attempts - 1)
	if delay > 30*time.Second {
		delay = 30 * time.Second
	}
	return delay
}

// scheduleDelayedWake fires wakeNonBlocking after delay. Does NOT hold
// the worker semaphore. Self-cancels on d.stop. Tracked via inFlight
// so Stop waits for in-flight backoff timers within its deadline.
func (d *Drainer) scheduleDelayedWake(delay time.Duration) {
	d.inFlight.Add(1)
	go func() {
		defer d.inFlight.Done()
		select {
		case <-d.stop:
		case <-time.After(delay):
			d.wakeNonBlocking()
		}
	}()
}

// failPermanent: terminal failure path. Marks the row failed (no retry)
// and releases its capacity reservation. Terminal rows are not part of
// the `used` budget — QuarantineDrain and the boot scrubber already
// follow that invariant (RecoverOnBoot rebuilds `used` from
// ready/draining rows only), and RetryFailed re-reserves on requeue.
// Before this release, failed rows pinned their bytes in the budget
// until restart. releaseCapacity floors at zero, so the
// file-already-missing case (reservation never held) cannot drive the
// counter negative.
func (d *Drainer) failPermanent(row *metadata.SpoolRow, reason string) {
	transitioned, err := d.spool.Meta().FailClaimedDrain(row.ID, row.NFSPath, row.SpoolFile, reason, false, func() error {
		d.spool.afterClaimedFailure(row.ID, row.NFSPath, row.SpoolFile, row.Size)
		return nil
	})
	if err != nil {
		log.Printf("drainer: mark failed %d: %v", row.ID, err)
		return
	}
	if !transitioned {
		return
	} // rename/cancel owns the old row and source
	// The callback completed RAM, capacity and index changes under the same
	// metadata write lock as the exact draining-row CAS.
	d.metrics.DrainsFailed.Add(1)
}

// quarantine: SHA-mismatch path. Moves the spool file aside, marks the
// row failed, drops capacity reservation, evicts the index entry.
func (d *Drainer) quarantine(row *metadata.SpoolRow, reason string) {
	if err := d.spool.QuarantineDrain(row.ID, row.NFSPath, row.SpoolFile, row.Size, reason); err != nil {
		log.Printf("drainer: quarantine %d: %v", row.ID, err)
	}
	d.metrics.Quarantined.Add(1)
}

// DrainOnceForTest runs a SINGLE ListReady scan, processes the rows
// returned, and waits for them to complete. Test-only entry point —
// not used in production.
//
// Unlike the production dispatchLoop, DrainOnceForTest does NOT re-scan
// after rows are reset to ready by failTransient — so a single call
// represents one drain attempt per ready row at the moment the call
// began, regardless of subsequent retry resets. This makes tests
// deterministic when asserting "after one transient failure the row is
// ready with attempts=1" rather than chasing N retries.
//
// HIGH-4 fix (slice B reviewer): if ctx fires before all dispatched
// rows complete, panic rather than silently returning. Silent return
// would race with workers and create flaky tests under heavy CI load.
// ctx is a hang detector, not a latency budget: every drain makes several
// fsynced SQLite and file commits, each of which can take hundreds of
// milliseconds on a loaded CI host (see spoolFixtureMutationBoundMS), so a
// pass of a few rows can outlast a budget of seconds with nothing wrong.
// The panic carries every goroutine's stack, so a real stall shows where.
//
// Returns the number of rows processed (claimed + handed to workers).
func (d *Drainer) DrainOnceForTest(ctx context.Context) int {
	d.showServerNames()
	rt := d.nsRoute()
	d.finishHeldWork(rt)
	var sentWait map[string]bool
	if !pin.IsOffline() {
		sentWait = d.settleSentFiles(rt)
	}
	rows, _ := d.listDispatchable(d.workers * 2)
	count := 0
	for _, row := range rows {
		if sentWait[row.NFSPath] {
			continue
		}
		if !d.dispatchRow(row) {
			break
		}
		count++
	}
	doneCh := make(chan struct{})
	go func() { d.inFlight.Wait(); close(doneCh) }()
	select {
	case <-doneCh:
	case <-ctx.Done():
		stacks := make([]byte, 1<<20)
		for n := runtime.Stack(stacks, true); ; n = runtime.Stack(stacks, true) {
			if n < len(stacks) {
				stacks = stacks[:n]
				break
			}
			stacks = make([]byte, 2*len(stacks)) // a full buffer may have cut the dump short
		}
		panic("DrainOnceForTest: ctx expired before in-flight drains completed; pass a longer context or check for a stalled FUSE call\n\n" + string(stacks))
	}
	// Lever 1: workers enqueue into the coalescer instead of committing inline,
	// so a single test scan leaves a partial batch. Flush it synchronously here
	// so the same post-conditions the per-file path asserts (row done, spool
	// file gone, size published, capacity released) hold when this returns.
	d.flushBatch()
	return count
}
