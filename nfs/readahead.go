package nfs

import (
	"context"
	"errors"
	"io"
	"log"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

const (
	// Readahead triggers after this many consecutive sequential reads on the same
	// inode when no profile is wired. Wired profiles supply per-class thresholds
	// via netprofile.ReadaheadPolicy (e.g., ClassFast=2, ClassMedium=4).
	sequentialThreshold = 3

	// Number of blocks to prefetch ahead of the current read position.
	readaheadBlocks = 8 // 8 * 4MB = 32MB ahead

	// Max concurrent readahead goroutines across all files. The worker pool is
	// SIZED to the most aggressive (fast-link) policy; the per-link policy caps
	// how many of those slots are actually used, so a slow link stays gentle
	// without re-sizing the semaphore at runtime.
	maxReadaheadWorkers = 8

	// Block size for readahead (matches JuiceFS block size).
	readaheadBlockSize = 4 << 20 // 4MB

	// wanBulkSignalBytes is the amount of contiguous foreground demand that is
	// strong enough to distinguish an actual file read from Finder's small
	// metadata/preview probes. NFS subdivides each 1 MiB READ into 256 KiB
	// ReadAt calls, so the historical hit-count-only guard could not recognize
	// the user's intent reliably when some of those calls were served by the
	// direct SSD cache. One MiB is bounded enough for cellular while allowing a
	// single 4 MiB block to overlap the next foreground reads.
	wanBulkSignalBytes = 1 << 20
	wanBulkSubreadMax  = 256 << 10
)

// Stale tracker entries are cleaned up after this duration.
var trackerTTL = 30 * time.Second

// windowIdleStop ends a windowed prefetch (ParallelFetch policies) when its
// reader has not read for this long. The window already limits how far ahead
// it can run; this also stops refills for an abandoned stream. Five seconds is
// longer than one cold 4 MB block on a 30 Mbit/s link with four blocks sharing
// it, so a reader that is merely waiting is not dropped.
const windowIdleStop = 5 * time.Second

// errPrefetchStopped marks a windowed block that stopped because offline,
// Stop, or cancellation won after admission. errPrefetchShed marks a block that
// was shed due to FUSE gate or backend bulk-lane contention.
var (
	errPrefetchStopped = errors.New("readahead: stopped")
	errPrefetchShed    = errors.New("readahead: shed")
)

// windowBufPool recycles 4 MB block buffers between windowed block reads.
var windowBufPool = sync.Pool{New: func() any {
	b := make([]byte, readaheadBlockSize)
	return &b
}}

// ReadaheadManager detects sequential read patterns and triggers
// background prefetch to warm the JuiceFS SSD cache.
type ReadaheadManager struct {
	fusePath string
	// reads is the handler's read-handle pool, shared; a standalone manager
	// makes its own on first use (acquireRead) and stops it (ownsReads).
	reads     *readHandlePool
	ownsReads bool
	// Acceptance-only: never let a local foreground cache hit schedule a
	// speculative FUSE read behind the zero-byte remote-content guard.
	refuseFUSEContentReads bool

	// Test barriers observe real descriptor acquisition and wrap a real ReadAt.
	// Set only before the manager starts workers; nil leaves production unchanged.
	prefetchWorkerEntry  func()
	prefetchWorkerExit   func()
	afterPrefetchAcquire func(*os.File) // nil file: not a FUSE handle
	afterPrefetchGate    func()
	prefetchReadAt       func(*os.File, []byte, int64) (int, error) // nil file: not a FUSE handle
	// policyOverride replaces the profile's readahead policy (tests and the
	// before/after simulation only).
	policyOverride func() netprofile.ReadaheadPolicy
	// windowIdle is windowIdleStop; tests shorten it before reading.
	windowIdle time.Duration
	// sizeHintTTL is sizeHintTTL; tests shorten it before reading.
	sizeHintTTL time.Duration
	// Installed by the handler before serving. It captures local authority for
	// the scheduled inode before this worker opens/reads its source descriptor.
	mappingCapture func(uint64, string) *readaheadMappingJob

	// profile drives link-aware prefetch policy (depth/width/enable) and is fed
	// throughput samples from prefetch block reads. nil → standalone defaults
	// (SeqThreshold: 3, Blocks: 8, Workers: 4, serial).
	profile *netprofile.Profile

	mu             sync.Mutex
	trackers       map[uint64]*readTracker // inode → tracker
	inflightBlocks map[blockInflightKey]struct{}

	// Semaphore for concurrent readahead goroutines (sized to the fast-link max;
	// the per-link policy.Workers caps how many slots are actually used).
	sem          chan struct{}
	stopCh       chan struct{}
	stopped      bool
	stopOnce     sync.Once
	wg           sync.WaitGroup
	previewQueue chan previewJob
	previewSeen  map[previewKey]time.Time
	// A separate TryLock serializes best-effort directory scan progress without
	// making foreground ReadDir wait for another speculative selector.
	previewScanMu  sync.Mutex
	previewCursors map[previewCursorKey]previewCursor
	previewScanAge uint64
	previewStop    chan struct{}
	previewDone    chan struct{}
	previewOnce    sync.Once
	previewClosed  bool
	previewRun     func(previewJob)
	// Construction-only scalars, set before previewLoop starts. No caller
	// pointer or live environment mutation is retained by the manager.
	previewOptInSet   bool
	previewOptInValue bool

	// activePrefetch is the live count of in-flight prefetch goroutines, gated
	// against the current policy's Workers so a slow link stays gentle.
	activePrefetch atomic.Int64
	// windowInflight counts windowed prefetch blocks in flight across every
	// stream. It is capped below the background gate share (windowBlockCap)
	// so one background slot always stays free for the drainer, membuf, the
	// sidecar warmer and metadata preparation.
	windowInflight atomic.Int64
	// windowCapOverride replaces windowBlockCap when > 0 (simulation only).
	windowCapOverride int

	// Demand first (demand_first.go). demand is the foreground demand-read
	// gate (nil: foregroundDemand); demandFirst reports whether the rules
	// apply now (nil: demandFirstActive); demandDefer bounds one wait (0:
	// demandDeferMax). Tests replace them before reading.
	demand      *demandGate
	demandFirst func() bool
	demandDefer time.Duration
	// blockNS is the smoothed time of one read-ahead block read, scaled to
	// a whole block (demand_first.go rule 4).
	blockNS atomic.Int64
	// blockAt is when blockNS last got a sample (unix nanoseconds).
	blockAt atomic.Int64
	// chunkWithHook makes readBlock read in pieces through prefetchReadAt
	// too (tests of rule 5).
	chunkWithHook bool

	// Stats
	statsMu    sync.Mutex
	triggered  int64
	prefetched int64
}

// effectivePolicy returns the link-aware readahead policy, falling back to the
// historical hard-coded defaults when no profile is wired (nil-safe).
func (rm *ReadaheadManager) effectivePolicy() netprofile.ReadaheadPolicy {
	if rm.policyOverride != nil {
		return rm.policyOverride()
	}
	if rm.profile == nil {
		return netprofile.ReadaheadPolicy{
			Enabled:      true,
			SeqThreshold: sequentialThreshold,
			Blocks:       readaheadBlocks,
			Workers:      4,
		}
	}
	return rm.profile.Readahead()
}

type readTracker struct {
	lastOffset      int64
	sequentialHits  int
	sequentialBytes int64
	wanSubreadRun   bool
	lastAccess      time.Time
	prefetchedTo    int64 // highest offset we've already prefetched to

	// Windowed prefetch (ParallelFetch policies). All fields are block
	// aligned and guarded by ReadaheadManager.mu. windowNext is the next block
	// to fetch; windowEnd is the end of the window the reader has earned.
	// pumping is true while one pumpWindow goroutine serves this tracker.
	windowNext int64
	windowEnd  int64
	pumping    bool
	// windowEOF is where a windowed block read hit end of file (0 = not
	// seen). The window does not extend past it unless the reader reads
	// past it (the file grew).
	windowEOF int64
	// roundGen identifies the round that owns pumping; a round clears
	// pumping only while it still owns it. seekGen increments on real seeks so
	// delayed sheds from a pre-seek round never rewind a post-seek window.
	roundGen uint64
	seekGen  uint64
	// sizeHint is the file size a round last saw with fstat, at sizeHintAt.
	// It is a hint, not an EOF: within sizeHintTTL no new round starts for
	// blocks at or past it, and after that a round re-checks, so a file that
	// grows while it is read keeps its prefetch.
	sizeHint   int64
	sizeHintAt time.Time
	// fileSize is the caller-supplied open-time size (0 = unknown); cleared
	// if a read moves past it.
	fileSize int64
}

type blockInflightKey struct {
	ino      uint64
	filePath string // non-empty only when ino == 0 so path-only callers don't collide
	blockIdx int64
}

func makeBlockInflightKey(ino uint64, filePath string, off int64) blockInflightKey {
	if ino != 0 {
		return blockInflightKey{ino: ino, blockIdx: off / readaheadBlockSize}
	}
	return blockInflightKey{filePath: filePath, blockIdx: off / readaheadBlockSize}
}

func (rm *ReadaheadManager) acquireInflightBlockLocked(key blockInflightKey) bool {
	if rm.inflightBlocks == nil {
		rm.inflightBlocks = make(map[blockInflightKey]struct{})
	}
	if _, busy := rm.inflightBlocks[key]; busy {
		return false
	}
	rm.inflightBlocks[key] = struct{}{}
	return true
}

func (rm *ReadaheadManager) releaseInflightBlock(key blockInflightKey) {
	rm.mu.Lock()
	delete(rm.inflightBlocks, key)
	rm.mu.Unlock()
}

// sizeHintTTL is how long a round's fstat size holds back new rounds at the
// end of a file.
const sizeHintTTL = time.Second

// alignUpBlock rounds off up to the next readahead block boundary without
// overflowing int64 near math.MaxInt64.
func alignUpBlock(off int64) int64 {
	if off <= 0 {
		return 0
	}
	if off > math.MaxInt64-(readaheadBlockSize-1) {
		return math.MaxInt64
	}
	return (off + readaheadBlockSize - 1) / readaheadBlockSize * readaheadBlockSize
}

func advanceBlock(off int64) int64 {
	if off > math.MaxInt64-readaheadBlockSize {
		return math.MaxInt64
	}
	return off + readaheadBlockSize
}

// NewReadaheadManager: the FDPool argument is kept for callers outside this
// package and is unused; reads lease handles from a readHandlePool.
func NewReadaheadManager(fusePath string, _ *FDPool, profile *netprofile.Profile, previewOptIn ...bool) *ReadaheadManager {
	rm := &ReadaheadManager{
		fusePath:       fusePath,
		profile:        profile,
		trackers:       make(map[uint64]*readTracker),
		sem:            make(chan struct{}, maxReadaheadWorkers),
		stopCh:         make(chan struct{}),
		previewQueue:   make(chan previewJob, previewQueueLimit),
		previewSeen:    make(map[previewKey]time.Time),
		previewCursors: make(map[previewCursorKey]previewCursor),
		previewStop:    make(chan struct{}),
		previewDone:    make(chan struct{}),
		windowIdle:     windowIdleStop,
		sizeHintTTL:    sizeHintTTL,
	}
	if len(previewOptIn) != 0 {
		rm.previewOptInSet = true
		rm.previewOptInValue = previewOptIn[0]
	}
	rm.wg.Add(1)
	go rm.previewLoop()
	rm.wg.Add(1)
	go func() {
		defer rm.wg.Done()
		rm.cleanupLoop()
	}()
	return rm
}

// serverReadaheadEnabled is the S2 kill-switch (WAVE 1, RC-4). The server-side
// ReadaheadManager previously had NO env off-switch, violating the kill-switch
// doctrine. JM_SERVER_READAHEAD=0 disables all server prefetch scheduling; every
// other value (incl. unset) keeps the historical behavior. Read per call — this
// only executes on the read path's schedule decision, never a per-RPC syscall.
func serverReadaheadEnabled() bool {
	return os.Getenv("JM_SERVER_READAHEAD") != "0"
}

// smallPreviewRunBlocks returns the S2 short-run guard threshold (WAVE 1, RC-4):
// a sequential run SHORTER than this many blocks is treated as a Finder preview
// probe and is NOT escalated to the full prefetch window — the run keeps
// accumulating, so a GENUINE sequential read still escalates once it grows past
// the guard.
//
// Class-scaled so 10GbE/GbE (Fast/Medium) are UNCHANGED — the guard is DISABLED
// there (0) so LAN prefetch fires exactly as before; only constrained WAN
// classes tighten, where an over-pull crosses the tunnel and costs seconds.
// The value is ABOVE slow's SeqThreshold (4), creating a suppression band at
// hits 4–5; it equals metered's threshold (6), so metered does not schedule
// until a genuine run crosses six sequential blocks. nil profile ⇒
// Medium (0, disabled), so an unwired manager behaves exactly as before.
func smallPreviewRunBlocks(prof *netprofile.Profile) int {
	if prof == nil {
		return 0 // Medium default — guard disabled, historical behavior
	}
	switch prof.Class() {
	case netprofile.ClassMetered, netprofile.ClassSlow:
		// Slow WAN: hold runs under 6 blocks (~24MiB). Above SeqThreshold(=4)
		// so trips at hits 4–5 are suppressed as preview probes; 6+ escalates.
		return 6
	default: // ClassMedium, ClassFast — 10GbE/GbE unchanged
		return 0
	}
}

// OnRead is called by the NFS read handler after every READ operation.
// It tracks the read pattern and triggers readahead if sequential.
func (rm *ReadaheadManager) OnRead(inode uint64, offset int64, size int, filePath string) {
	rm.OnReadSized(inode, offset, size, filePath, 0)
}

// OnReadSized is OnRead with an optional known fileSize (<= 0 if unknown) so
// speculative readahead never schedules or extends past EOF.
func (rm *ReadaheadManager) OnReadSized(inode uint64, offset int64, size int, filePath string, fileSize int64) {
	if rm.refuseFUSEContentReads {
		return
	}
	// S2 kill-switch (WAVE 1): default-on, env-disable. Off the per-RPC FUSE
	// path — a single env read + early return, no lock taken when disabled.
	if !serverReadaheadEnabled() || pin.IsOffline() {
		return
	}

	policy := rm.effectivePolicy()

	rm.mu.Lock()
	defer rm.mu.Unlock()
	if rm.stopped || pin.IsOffline() {
		return
	}

	tracker, ok := rm.trackers[inode]
	if !ok {
		tracker = &readTracker{
			sequentialBytes: int64(size),
			wanSubreadRun:   size > 0 && size <= wanBulkSubreadMax,
		}
		rm.trackers[inode] = tracker
	}

	tracker.lastAccess = time.Now()
	if offset < 0 {
		offset = 0
	}
	readEnd := offset
	if size > 0 {
		if offset > math.MaxInt64-int64(size) {
			readEnd = math.MaxInt64
		} else {
			readEnd = offset + int64(size)
		}
	}
	if fileSize > 0 && readEnd <= fileSize {
		tracker.fileSize = fileSize
	} else if tracker.fileSize > 0 && readEnd > tracker.fileSize {
		tracker.fileSize = 0 // file grew past open-time size
	}

	// Check if this read is sequential (follows the previous read)
	var maxSeqOffset int64 = math.MaxInt64
	if tracker.lastOffset <= math.MaxInt64-2*readaheadBlockSize {
		maxSeqOffset = tracker.lastOffset + 2*readaheadBlockSize
	}
	isSequential := offset >= tracker.lastOffset && offset <= maxSeqOffset

	if isSequential && offset > tracker.lastOffset {
		tracker.sequentialHits++
		tracker.sequentialBytes += int64(size)
		tracker.wanSubreadRun = tracker.wanSubreadRun && size > 0 && size <= wanBulkSubreadMax
	} else {
		tracker.sequentialHits = 0
		if ok {
			tracker.sequentialBytes = int64(size)
			tracker.wanSubreadRun = size > 0 && size <= wanBulkSubreadMax
		}
		// A real seek ends the windowed prefetch: a running pump stops
		// claiming blocks for the old position. A small reorder of concurrent
		// subreads (within one block back) keeps the window.
		if (offset <= math.MaxInt64-readaheadBlockSize && offset+readaheadBlockSize < tracker.lastOffset) || offset > maxSeqOffset {
			tracker.windowNext, tracker.windowEnd, tracker.windowEOF = 0, 0, 0
			tracker.seekGen++
		}
	}
	tracker.lastOffset = offset

	// A disabled policy (operator kill-switch/override) still tracks the pattern
	// so a live policy change can trigger on the next read. Production's metered
	// policy is enabled but guarded and limited to one block/one worker.
	if !policy.Enabled {
		return
	}

	// On WAN, a contiguous 1 MiB foreground run is itself a strong signal even
	// when NFS's 256 KiB subdivision has not reached the historical hit count.
	// Medium/Fast links retain the hit-count-only policy exactly.
	strongWANRun := false
	if rm.profile != nil && tracker.wanSubreadRun && tracker.sequentialBytes >= wanBulkSignalBytes {
		class := rm.profile.Class()
		strongWANRun = class == netprofile.ClassMetered || class == netprofile.ClassSlow
	}

	// Trigger readahead after the link-aware hit threshold or a bounded WAN
	// bulk signal.
	if tracker.sequentialHits >= policy.SeqThreshold || strongWANRun {
		// S2 short-run guard (WAVE 1, RC-4): a SHORT sequential run on a WAN link
		// is a Finder preview probe (a few 256KiB subreads of one file), not a
		// real large sequential reel read. Escalating it to the policy's 64MB
		// window whole-file-pulls across the tunnel for nothing. If the run so
		// far is below the class-scaled small-preview threshold, cap (skip) this
		// round instead — the run keeps accumulating, so a GENUINE sequential
		// read still escalates once it grows past the threshold. This is a plain
		// comparison on the already-tracked sequentialHits — NO new syscall.
		// Disabled (threshold 0) on Fast/Medium, so 10GbE/GbE are unchanged.
		if guard := smallPreviewRunBlocks(rm.profile); !strongWANRun && guard > 0 && tracker.sequentialHits < guard {
			metrics.Default().IncReadaheadSuppressed()
			return
		}
		// Offline may have engaged while this read updated its tracker.
		// Admission and WaitGroup registration stay serialized with Stop.
		if pin.IsOffline() {
			return
		}
		if policy.ParallelFetch {
			rm.extendWindowLocked(inode, tracker, readEnd, policy, filePath)
			return
		}
		// Calculate the range to prefetch (depth scales with the link).
		prefetchStart := readEnd
		depth := int64(policy.Blocks) * readaheadBlockSize
		prefetchEnd := int64(math.MaxInt64)
		if prefetchStart <= math.MaxInt64-depth {
			prefetchEnd = prefetchStart + depth
		}
		knownSize := tracker.fileSize
		if knownSize > 0 {
			if prefetchStart >= knownSize {
				return
			}
			if prefetchEnd > knownSize {
				prefetchEnd = knownSize
			}
		}

		// Don't re-prefetch ranges we've already covered
		if prefetchEnd <= tracker.prefetchedTo {
			return
		}
		if prefetchStart < tracker.prefetchedTo {
			prefetchStart = tracker.prefetchedTo
		}
		tracker.prefetchedTo = prefetchEnd

		rm.statsMu.Lock()
		rm.triggered++
		rm.statsMu.Unlock()
		// WAVE 0 (grades S2): one inc per readahead schedule (SeqThreshold trip).
		metrics.Default().IncReadaheadTriggered()

		// Fire background prefetch (non-blocking), capped by the policy's worker budget.
		rm.wg.Add(1)
		go func() {
			defer rm.wg.Done()
			rm.prefetchWithInodeSize(inode, filePath, prefetchStart, prefetchEnd, knownSize, policy.Workers)
		}()
	}
}

// prefetchAllowed checks the current offline and lifecycle state at each
// admission boundary. A syscall already admitted remains owned until it ends.
func (rm *ReadaheadManager) prefetchAllowed() bool {
	if pin.IsOffline() {
		return false
	}
	select {
	case <-rm.stopCh:
		return false
	default:
		return true
	}
}

// prefetch reads blocks from the JuiceFS FUSE mount to warm the SSD cache.
// maxWorkers caps concurrency to the current link policy (the semaphore is sized
// to the fast-link max; a slow link uses fewer of its slots).
func (rm *ReadaheadManager) prefetch(filePath string, start, end int64, maxWorkers int) {
	rm.prefetchWithInodeSize(0, filePath, start, end, 0, maxWorkers)
}

func (rm *ReadaheadManager) prefetchWithInode(inode uint64, filePath string, start, end int64, maxWorkers int) {
	rm.prefetchWithInodeSize(inode, filePath, start, end, 0, maxWorkers)
}

func (rm *ReadaheadManager) prefetchWithInodeSize(inode uint64, filePath string, start, end, fileSize int64, maxWorkers int) {
	rm.runRoundWithHandle(inode, filePath, maxWorkers, func(rh *roundHandle, mapping *readaheadMappingJob) {
		rm.serialBlocks(rh, mapping, start, end, fileSize)
	})
}

func (rm *ReadaheadManager) engine() Engine {
	rm.mu.Lock()
	reads := rm.reads
	rm.mu.Unlock()
	if reads == nil {
		return nil
	}
	return reads.eng
}

func (rm *ReadaheadManager) usesFUSE() bool {
	eng := rm.engine()
	return eng == nil || eng.Caps().UsesFUSE
}

func (rm *ReadaheadManager) directPrefetchEngine(inode uint64) Engine {
	if inode == 0 || syntheticInode(inode) || rm.prefetchReadAt != nil {
		return nil
	}
	eng := rm.engine()
	if eng != nil && eng.Caps().SupportsDirectPrefetch {
		return eng
	}
	return nil
}

// roundHandle defers opening a ReadHandle when direct engine.Prefetch can warm
// blocks without FUSE or socket reads, while allowing lazy ReadAt fallback on
// ENOSYS.
type roundHandle struct {
	rm       *ReadaheadManager
	inode    uint64
	filePath string
	eng      Engine
	directOK atomic.Bool

	mu    sync.Mutex
	lease *readHandleLease
	h     ReadHandle
}

func (rh *roundHandle) handle() ReadHandle {
	rh.mu.Lock()
	defer rh.mu.Unlock()
	return rh.h
}

func (rh *roundHandle) ensureHandle() (ReadHandle, error) {
	rh.mu.Lock()
	if rh.h != nil {
		h := rh.h
		rh.mu.Unlock()
		return h, nil
	}
	rh.mu.Unlock()

	lease, err := rh.rm.acquireRead(readRefOf(rh.inode, rh.filePath))
	if err != nil {
		return nil, err
	}
	rh.mu.Lock()
	if rh.h != nil {
		h := rh.h
		rh.mu.Unlock()
		lease.Release()
		return h, nil
	}
	rh.lease = lease
	rh.h = lease.Handle()
	h := rh.h
	rh.mu.Unlock()
	return h, nil
}

func (rh *roundHandle) close() {
	rh.mu.Lock()
	lease := rh.lease
	rh.lease = nil
	rh.h = nil
	rh.mu.Unlock()
	if lease != nil {
		lease.Release()
	}
}

type engineStatter interface {
	Stat(ctx context.Context, ref NodeRef) (EngineAttr, error)
}

func (rm *ReadaheadManager) statDirectRoundSize(rh *roundHandle) (int64, error) {
	sctx, scancel := rm.statContext()
	defer scancel()
	if st, ok := rh.eng.(engineStatter); ok && rh.eng != nil {
		attr, err := st.Stat(sctx, NodeRef{Ino: rh.inode, RelPath: rh.filePath})
		if err != nil {
			return -1, err
		}
		if !attr.Mode.IsRegular() {
			return 0, nil
		}
		return attr.Size, nil
	}
	h, err := rh.ensureHandle()
	if err != nil {
		return -1, err
	}
	attr, err := h.Stat(sctx)
	if err != nil {
		return -1, err
	}
	if !attr.Mode.IsRegular() {
		return 0, nil
	}
	return attr.Size, nil
}

func (rm *ReadaheadManager) directPrefetchBlock(eng Engine, inode uint64, filePath string, off, length int64, mapping *readaheadMappingJob, cancel func() bool) error {
	base := context.Background()
	if mapping != nil && mapping.b != nil && mapping.b.workCtx != nil {
		base = mapping.b.workCtx
	}
	ctx, cancelCtx := context.WithTimeout(base, fuseReadTimeout())
	defer cancelCtx()
	doneWatch := make(chan struct{})
	defer close(doneWatch)
	go func() {
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-doneWatch:
				return
			case <-rm.stopCh:
				cancelCtx()
				return
			case <-ticker.C:
				if pin.IsOffline() || (cancel != nil && cancel()) {
					cancelCtx()
					return
				}
			}
		}
	}()
	return eng.Prefetch(ctx, NodeRef{Ino: inode, RelPath: filePath}, off, length)
}

// runRound admits one prefetch round and runs body with an open source
// descriptor. It returns false when the round was shed before body ran.
func (rm *ReadaheadManager) runRound(inode uint64, filePath string, maxWorkers int, body func(ReadHandle, *readaheadMappingJob)) bool {
	return rm.runRoundWithHandle(inode, filePath, maxWorkers, func(rh *roundHandle, mapping *readaheadMappingJob) {
		h, err := rh.ensureHandle()
		if err != nil {
			return
		}
		body(h, mapping)
	})
}

// runRoundWithHandle admits one prefetch round and runs body. When direct
// engine.Prefetch is available it skips ReadHandle acquisition up front.
// Admission order: lifecycle, the per-link round budget, the global worker
// semaphore, then one Read-QoS bulk token held for the whole round.
func (rm *ReadaheadManager) runRoundWithHandle(inode uint64, filePath string, maxWorkers int, body func(*roundHandle, *readaheadMappingJob)) bool {
	if rm.prefetchWorkerExit != nil {
		defer rm.prefetchWorkerExit()
	}
	// Defense in depth for work queued before a lifecycle toggled the guard.
	if rm.prefetchWorkerEntry != nil {
		rm.prefetchWorkerEntry()
	}
	if rm.refuseFUSEContentReads || !rm.prefetchAllowed() {
		return false
	}
	// Gate against the link-aware worker budget BEFORE taking a semaphore slot.
	if maxWorkers < 1 {
		maxWorkers = 1
	}
	if rm.activePrefetch.Add(1) > int64(maxWorkers) {
		rm.activePrefetch.Add(-1)
		return false // over the per-link worker budget — shed this round
	}
	defer rm.activePrefetch.Add(-1)

	select {
	case rm.sem <- struct{}{}:
		defer func() { <-rm.sem }()
	default:
		return false // all workers busy, skip this round
	}

	if !rm.prefetchAllowed() {
		return false
	}

	// Read-QoS (#4, INSTANT-NAV): prefetch is the LOWEST read class. On
	// slow/metered links it only runs when the bulk lane has a free token,
	// and holds it for the whole round below — a contended lane sheds
	// the round entirely (it re-triggers on the next sequential read),
	// handing the bandwidth back to interactive reads. Inert on medium/fast.
	// A windowed round holds ONE token for all its parallel blocks, so the
	// lane keeps the rest of its width for foreground reads.
	qosRelease, qosOK := defaultReadQoS.tryAcquireBulkPrefetch()
	if !qosOK {
		return false
	}
	if !rm.prefetchAllowed() {
		qosRelease()
		return false
	}
	var mapping *readaheadMappingJob
	if inode != 0 && rm.mappingCapture != nil {
		mapping = rm.mappingCapture(inode, filePath)
		if mapping != nil {
			defer mapping.release()
		}
	}

	ran := false
	// Scope the lease before mapping preparation. Metadata traffic must not
	// retain a source handle or any per-read FUSE data gate.
	func() {
		defer qosRelease()
		rh := &roundHandle{rm: rm, inode: inode, filePath: filePath}
		defer rh.close()
		if eng := rm.directPrefetchEngine(inode); eng != nil {
			rh.eng = eng
			rh.directOK.Store(true)
			if rm.afterPrefetchAcquire != nil {
				rm.afterPrefetchAcquire(nil)
			}
		} else {
			if _, err := rh.ensureHandle(); err != nil {
				return
			}
			if rm.afterPrefetchAcquire != nil {
				rm.afterPrefetchAcquire(handleFile(rh.handle()))
			}
		}
		if !rm.prefetchAllowed() {
			return
		}
		ran = true
		body(rh, mapping)
	}()
	if mapping != nil {
		mapping.prepare()
	}
	return ran
}

// handleFile is the descriptor behind a FUSE handle (including epochHandle
// wrappers), nil for any other. The test hooks above take it.
func handleFile(h ReadHandle) *os.File {
	if fh := unwrapFuseHandle(h); fh != nil {
		return fh.f
	}
	return nil
}

// acquireRead leases the read handle of ref. Once Stop has begun no pool is
// made, so a late acquire cannot leak one past Stop.
func (rm *ReadaheadManager) acquireRead(ref NodeRef) (*readHandleLease, error) {
	rm.mu.Lock()
	if rm.stopped {
		rm.mu.Unlock()
		return nil, os.ErrClosed
	}
	if rm.reads == nil {
		rm.reads, rm.ownsReads = newReadHandlePool(NewFUSEEngine(rm.fusePath), 0, 0), true
	}
	reads := rm.reads
	rm.mu.Unlock()
	ctx, cancel := rm.stopContext(readOpenTimeout())
	defer cancel()
	return reads.acquireCtx(ctx, ref)
}

// shareReads makes the manager lease from the handler's pool.
func (rm *ReadaheadManager) shareReads(p *readHandlePool) {
	rm.mu.Lock()
	old, owned := rm.reads, rm.ownsReads
	rm.reads, rm.ownsReads = p, false
	rm.mu.Unlock()
	if owned && old != p {
		old.Stop()
	}
}

// stopContext bounds a handle call by bound and ends it when the manager
// stops, so a hung call cannot hold Stop.
func (rm *ReadaheadManager) stopContext(bound time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	go func() {
		select {
		case <-rm.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// statContext bounds a handle stat by fuseStatTimeout and ends it when the
// manager stops, so a hung stat cannot hold Stop.
func (rm *ReadaheadManager) statContext() (context.Context, context.CancelFunc) {
	return rm.stopContext(fuseStatTimeout())
}

// blockGate is the background data-gate slot a speculative block holds. A
// block gives it back while it waits between pieces (rule 5) and takes one
// again, without waiting, before the next piece.
type blockGate struct {
	release func()
	acquire func() (func(), bool)
}

func (g *blockGate) drop() {
	if g != nil && g.release != nil {
		g.release()
		g.release = nil
	}
}

// readBlock reads one speculative block. With the demand-first rules on, it
// reads in demandChunk pieces (demand_first.go rule 5). Between pieces it
// gives its gate slot back, waits for demand reads (at most demandDeferMax,
// whatever rule 4 says, and only while cancel reports false), then takes a
// slot again without waiting. If cancel fires, the manager stops, or no slot
// is free, the block ends early with errPrefetchStopped and the bytes read
// so far. active is the time spent inside the reads only, for the link
// estimate (the waits are not link time). A test hook, when set, gets the
// whole block unless chunkWithHook is set. The caller drops g at the end.
func (rm *ReadaheadManager) readBlock(h ReadHandle, buf []byte, off int64, g *blockGate, cancel func() bool) (n int, active time.Duration, err error) {
	if (rm.prefetchReadAt != nil && !rm.chunkWithHook) || !rm.demandFirstOn() || len(buf) <= demandChunk {
		t0 := time.Now()
		n, err = rm.readPiece(h, buf, off)
		return n, time.Since(t0), err
	}
	got := 0
	for got < len(buf) {
		if got > 0 {
			// Rule 5: a demand read of this file would queue behind the
			// next piece in macFUSE; let it go first, without holding a
			// gate slot the drainer or a warmer could use meanwhile.
			g.drop()
			rm.waitForDemandUpTo(cancel, rm.pieceWaitMax())
			if !rm.prefetchAllowed() || cancel != nil && cancel() {
				return got, active, errPrefetchStopped
			}
			if g != nil && g.acquire != nil {
				rel, ok := g.acquire()
				if !ok {
					metrics.Default().IncReadQoSPrefetchShed()
					return got, active, errPrefetchShed
				}
				g.release = rel
			}
		}
		end := got + demandChunk
		if end > len(buf) {
			end = len(buf)
		}
		start := got
		t0 := time.Now()
		pn, perr := rm.readPiece(h, buf[start:end], off+int64(start))
		active += time.Since(t0)
		got += pn
		if perr != nil {
			return got, active, perr
		}
		if pn < end-start {
			return got, active, io.EOF // a short piece: the file ends here
		}
	}
	return got, active, nil
}

// pieceWaitMax bounds one wait between pieces: the rule 1 limit, never rule
// 4's (a block that waited minutes would hold its mapping job and round).
func (rm *ReadaheadManager) pieceWaitMax() time.Duration {
	if rm.demandDefer > 0 {
		return rm.demandDefer
	}
	return demandDeferMax
}

// readPiece issues one prefetch ReadAt through the test hook when set.
func (rm *ReadaheadManager) readPiece(h ReadHandle, buf []byte, off int64) (int, error) {
	if rm.prefetchReadAt != nil {
		return rm.prefetchReadAt(handleFile(h), buf, off)
	}
	return handleReadAt(h, buf, off)
}

// noteDirectPrefetchBlock records a completed direct Engine.Prefetch block in
// stats and metrics without feeding ObserveThroughput or blockNS, since
// OpPrefetch does not report how many bytes (if any) crossed the wire.
func (rm *ReadaheadManager) noteDirectPrefetchBlock() {
	rm.statsMu.Lock()
	rm.prefetched++
	rm.statsMu.Unlock()
	metrics.Default().AddReadaheadPrefetchedBlocks(1)
}

// noteBlockRead records one completed prefetch block in stats, metrics and
// the link estimator.
func (rm *ReadaheadManager) noteBlockRead(n int, dur time.Duration) {
	rm.statsMu.Lock()
	rm.prefetched++
	rm.statsMu.Unlock()
	// WAVE 0 (grades S2): accumulate blocks actually prefetched.
	metrics.Default().AddReadaheadPrefetchedBlocks(1)
	// Feed the link estimator. A cold block is a real backend transfer
	// (slow); a cache hit is sub-ms and gets filtered out inside
	// ObserveThroughput, so only wire-speed samples move the estimate.
	// Overlapping windowed blocks are fine: the estimator divides by the
	// union of active transfer time.
	if rm.profile != nil {
		rm.profile.ObserveThroughput(int64(n), dur)
	}
	if n > 0 && dur > 0 {
		sample := time.Duration(int64(dur) * readaheadBlockSize / int64(n))
		// A block time older than demandSlowWindow no longer describes the
		// link (blocksSlow ignores it). Start over from the new sample, or one
		// fast block after a lossy period would only pull 46 s down to 35 s
		// and turn rule 4 back on for several more minutes.
		if at := rm.blockAt.Load(); at == 0 || time.Since(time.Unix(0, at)) >= demandSlowWindow {
			rm.blockNS.Store(int64(sample))
		} else {
			observeBlockEWMA(&rm.blockNS, sample)
		}
		rm.blockAt.Store(time.Now().UnixNano())
	}
}

// observeBlockEWMA folds one block time into v with weight 1/4.
func observeBlockEWMA(v *atomic.Int64, sample time.Duration) {
	for {
		old := v.Load()
		next := int64(sample)
		if old != 0 {
			next = old + (next-old)/4
		}
		if v.CompareAndSwap(old, next) {
			return
		}
	}
}

// blocksSlow is rule 4 of demand_first.go: a speculative block takes longer
// than a demand read may wait for it. A block time older than
// demandSlowWindow no longer counts: rule 4 gives a scrub no read-ahead, so
// without the expiry a scrub-only reader would never sample the link again
// after it recovered.
func (rm *ReadaheadManager) blocksSlow() bool {
	if at := rm.blockAt.Load(); at != 0 && time.Since(time.Unix(0, at)) < demandSlowWindow &&
		time.Duration(rm.blockNS.Load()) > demandDeferMax {
		return true
	}
	return recentDemandJukebox()
}

// serialBlocks is the historical round: one 4 MB buffer, one block at a time
// over [start, end). Metered uses it unchanged.
func (rm *ReadaheadManager) serialBlocks(rh *roundHandle, mapping *readaheadMappingJob, start, end, fileSize int64) {
	if fileSize <= 0 && rh.directOK.Load() {
		sz, err := rm.statDirectRoundSize(rh)
		if err != nil || sz <= 0 {
			return
		}
		fileSize = sz
	}
	var buf []byte
	for off := start; off < end; off = advanceBlock(off) {
		if fileSize > 0 && off >= fileSize {
			break
		}
		if !rm.prefetchAllowed() {
			return
		}
		key := makeBlockInflightKey(rh.inode, rh.filePath, off)
		rm.mu.Lock()
		admitted := rm.acquireInflightBlockLocked(key)
		rm.mu.Unlock()
		if !admitted {
			continue
		}

		var stopErr error
		func() {
			g := &blockGate{}
			defer g.drop()
			defer rm.releaseInflightBlock(key)
			cancelFn := func() bool {
				return !rm.effectivePolicy().Enabled || (mapping != nil && mapping.b.workCtx.Err() != nil)
			}
			rm.waitForDemand(cancelFn)
			if !rm.prefetchAllowed() || cancelFn() {
				stopErr = errPrefetchStopped
				return
			}
			blockLen := int64(readaheadBlockSize)
			if fileSize > 0 && blockLen > fileSize-off {
				blockLen = fileSize - off
			}
			if off > math.MaxInt64-blockLen {
				blockLen = math.MaxInt64 - off
			}
			if blockLen <= 0 {
				stopErr = io.EOF
				return
			}
			if rh.directOK.Load() && rh.eng != nil && rh.eng.Caps().SupportsDirectPrefetch {
				perr := rm.directPrefetchBlock(rh.eng, rh.inode, rh.filePath, off, blockLen, mapping, cancelFn)
				if perr == nil {
					if mapping != nil {
						mapping.record(off, int(blockLen))
					}
					rm.noteDirectPrefetchBlock()
					return
				}
				if !errors.Is(perr, syscall.ENOSYS) {
					if errors.Is(perr, syscall.EAGAIN) || errors.Is(perr, syscall.EBUSY) {
						metrics.Default().IncReadQoSPrefetchShed()
					}
					stopErr = perr
					return
				}
				rh.directOK.Store(false)
			}
			hasGate := false
			if rm.usesFUSE() {
				rel, gateOK := tryAcquireFUSEDataBackground()
				if !gateOK {
					metrics.Default().IncReadQoSPrefetchShed()
					return
				}
				g.release = rel
				hasGate = true
			}
			if rm.afterPrefetchGate != nil {
				rm.afterPrefetchGate()
			}
			if !rm.prefetchAllowed() {
				stopErr = errPrefetchStopped
				return
			}
			h, herr := rh.ensureHandle()
			if herr != nil {
				stopErr = herr
				return
			}
			if !hasGate && (handleFile(h) != nil || rm.usesFUSE()) {
				rel, ok := tryAcquireFUSEDataBackground()
				if !ok {
					metrics.Default().IncReadQoSPrefetchShed()
					stopErr = errPrefetchShed
					return
				}
				g.release = rel
				hasGate = true
			}
			if buf == nil {
				buf = make([]byte, readaheadBlockSize)
			}
			trace := readTimelineOn()
			if trace {
				readTimeline("rt readahead block start", "path", handleLabel(h), "offset", off, "kind", "serial")
			}
			t0 := time.Now()
			g.acquire = func() (func(), bool) {
				if hasGate || handleFile(h) != nil || rm.usesFUSE() {
					return tryAcquireFUSEDataBackground()
				}
				return func() {}, true
			}
			n, active, err := rm.readBlock(h, buf, off, g, cancelFn)
			g.drop()
			if trace {
				readTimeline("rt readahead block end", "path", handleLabel(h), "offset", off, "kind", "serial",
					"n", n, "ms", time.Since(t0).Milliseconds(), "read_ms", active.Milliseconds(), "err", errString(err))
			}
			if n > 0 {
				if mapping != nil {
					mapping.record(off, n)
				}
				rm.noteBlockRead(n, active)
			}
			stopErr = err
		}()
		if stopErr != nil {
			if errors.Is(stopErr, errPrefetchStopped) && !rm.prefetchAllowed() {
				return
			}
			break // EOF or error
		}
		if off == math.MaxInt64 {
			break
		}
	}
}

// extendWindowLocked moves the windowed prefetch (ParallelFetch policies)
// forward after a qualifying sequential read that ended at readEnd. The window
// is whole blocks: it starts at the first block boundary at or after readEnd
// (the reader's own block is left to the reader) and covers policy.Blocks
// blocks, but not past a known end of file. Each block is claimed once, so no
// byte is fetched twice. If no round serves this tracker, one starts. Caller
// holds rm.mu.
func (rm *ReadaheadManager) extendWindowLocked(inode uint64, tracker *readTracker, readEnd int64, policy netprofile.ReadaheadPolicy, filePath string) {
	if tracker.windowEOF > 0 && readEnd > tracker.windowEOF {
		tracker.windowEOF = 0 // the file grew
	}
	start := alignUpBlock(readEnd)
	if start == math.MaxInt64 || (tracker.fileSize > 0 && start >= tracker.fileSize) {
		return // never extend past known EOF or int64 ceiling
	}
	depth := int64(policy.Blocks) * readaheadBlockSize
	end := int64(math.MaxInt64)
	if start <= math.MaxInt64-depth {
		end = start + depth
	}
	if tracker.windowEOF > 0 {
		if limit := alignUpBlock(tracker.windowEOF); end > limit {
			end = limit
		}
	}
	if tracker.fileSize > 0 {
		if limit := alignUpBlock(tracker.fileSize); end > limit {
			end = limit
		}
	}
	if tracker.windowNext < start {
		// The reader passed blocks the window had not fetched yet; skip them.
		tracker.windowNext = start
	}
	if end > tracker.windowEnd {
		tracker.windowEnd = end
	}
	if tracker.pumping || tracker.windowNext >= tracker.windowEnd {
		return
	}
	if tracker.fileSize > 0 && tracker.windowNext >= tracker.fileSize {
		return
	}
	if !tracker.sizeHintAt.IsZero() && time.Since(tracker.sizeHintAt) < rm.sizeHintTTL && tracker.windowNext >= tracker.sizeHint {
		return // at the end of the file as of a moment ago
	}
	tracker.pumping = true
	tracker.roundGen++
	gen := tracker.roundGen
	seekGen := tracker.seekGen
	rm.statsMu.Lock()
	rm.triggered++
	rm.statsMu.Unlock()
	metrics.Default().IncReadaheadTriggered()
	rm.wg.Add(1)
	go func() {
		defer rm.wg.Done()
		rm.pumpWindow(inode, tracker, filePath, policy, gen, seekGen)
	}()
}

// releaseRoundLocked clears pumping if round gen still owns it. Caller holds
// rm.mu.
func releaseRoundLocked(tr *readTracker, gen uint64) {
	if tr.pumping && tr.roundGen == gen {
		tr.pumping = false
	}
}

// clampWindowEOFLocked records an end of file at eof and stops the window
// there. Caller holds rm.mu.
func (rm *ReadaheadManager) clampWindowEOFLocked(tr *readTracker, eof int64) {
	tr.windowEOF = eof
	if limit := alignUpBlock(eof); tr.windowEnd > limit {
		tr.windowEnd = limit
	}
}

// windowBlockCap is the manager-wide limit on windowed blocks in flight:
//   - capped at pol.Workers across all classes (Fast=8, Medium=4, Slow=4);
//   - when UsesFUSE is true (or engine is nil): also capped below the
//     background FUSE data share and maxReadaheadWorkers;
//   - when !engine.Caps().UsesFUSE: keeps foreground headroom below
//     caps.ReadLaneWidth when positive.
func (rm *ReadaheadManager) windowBlockCap(pol netprofile.ReadaheadPolicy) int64 {
	if rm.windowCapOverride > 0 {
		return int64(rm.windowCapOverride)
	}
	limit := int64(pol.Workers)
	if eng := rm.engine(); eng != nil {
		caps := eng.Caps()
		if !caps.UsesFUSE {
			if caps.ReadLaneWidth > 1 && int64(caps.ReadLaneWidth-1) < limit {
				limit = int64(caps.ReadLaneWidth - 1)
			} else if caps.ReadLaneWidth == 1 {
				limit = 1
			}
			if limit < 1 {
				limit = 1
			}
			return limit
		}
	}
	if bg := backgroundFUSEDataWidth() - 1; fuseDataGateEnabled && bg < limit {
		limit = bg
	}
	if limit > maxReadaheadWorkers {
		limit = maxReadaheadWorkers
	}
	if limit < 1 {
		limit = 1
	}
	return limit
}

// demandFirstOn reports whether the demand-first rules apply now, for this
// manager's profile (the one its policy uses).
func (rm *ReadaheadManager) demandFirstOn() bool {
	if rm.demandFirst != nil {
		return rm.demandFirst()
	}
	if rm.profile != nil {
		return demandFirstForClass(rm.profile.Class())
	}
	return demandFirstActive()
}

// demandWaitSlice is how often a read-ahead that waits for a demand read
// re-checks whether it should stop instead (offline, Stop, a class change,
// the binding shutting down, the reader moving away).
const demandWaitSlice = 50 * time.Millisecond

// waitForDemand is rule 1 of demand_first.go: before a read-ahead block is
// claimed, wait while a demand read is in flight, at most demandDeferMax.
// The wait ends early when cancel reports true or the manager stops; the
// caller re-runs every claim check after it returns.
func (rm *ReadaheadManager) waitForDemand(cancel func() bool) {
	rm.waitForDemandUpTo(cancel, 0)
}

// waitForDemandUpTo is waitForDemand with its limit capped at limit (0: no
// cap beyond rules 1 and 4).
func (rm *ReadaheadManager) waitForDemandUpTo(cancel func() bool, limit time.Duration) {
	if !rm.demandFirstOn() {
		return
	}
	g := rm.demand
	if g == nil {
		g = foregroundDemand
	}
	max := rm.demandDefer
	if max <= 0 {
		max = demandDeferMax
	}
	if rm.blocksSlow() {
		// Rule 4: no time limit while blocks are slow; the cancel checks
		// below still end the wait.
		max = demandDeferSlow
	}
	if limit > 0 && max > limit {
		max = limit
	}
	start := time.Now()
	deadline := start.Add(max)
	if readTimelineOn() {
		defer func() {
			if waited := time.Since(start); waited >= time.Millisecond {
				readTimeline("rt readahead defer", "waited_ms", waited.Milliseconds(),
					"limit_ms", max.Milliseconds(), "demand_inflight", g.inflight())
			}
		}()
	}
	for {
		slice := time.Until(deadline)
		if slice <= 0 {
			return
		}
		if slice > demandWaitSlice {
			slice = demandWaitSlice
		}
		if _, idle := g.waitIdle(slice, rm.stopCh); idle {
			return
		}
		if !rm.prefetchAllowed() || cancel != nil && cancel() {
			return
		}
	}
}

// deferWindowClaim runs rule 1 for a windowed round, only when the round
// could claim a block right now; the claim checks then run after the wait.
func (rm *ReadaheadManager) deferWindowClaim(inode uint64, tr *readTracker, mapping *readaheadMappingJob, inflight int) {
	if !rm.demandFirstOn() {
		return
	}
	capLimit := int(rm.windowBlockCap(rm.effectivePolicy()))
	readerHere := func() bool {
		rm.mu.Lock()
		defer rm.mu.Unlock()
		return !rm.stopped && rm.trackers[inode] == tr && tr.windowNext < tr.windowEnd &&
			inflight < rm.windowStreamCapLocked(tr, capLimit, true)
	}
	if !readerHere() {
		return
	}
	rm.waitForDemand(func() bool {
		return !rm.effectivePolicy().ParallelFetch ||
			(mapping != nil && mapping.b.workCtx.Err() != nil) || !readerHere()
	})
}

// windowStreamCapLocked is rule 2 of demand_first.go: how many windowed
// blocks this stream may have in flight. Without demand first it is max.
// Caller holds rm.mu.
func (rm *ReadaheadManager) windowStreamCapLocked(tr *readTracker, max int, demandFirst bool) int {
	if !demandFirst {
		return max
	}
	if tr.sequentialBytes < readaheadBlockSize && rm.blocksSlow() {
		return 0 // rule 4: a scrub gets no speculative block while blocks are slow
	}
	return demandStreamCap(tr.sequentialBytes, max)
}

// admitWindowBlock reserves one manager-wide windowed block slot.
func (rm *ReadaheadManager) admitWindowBlock(limit int64) bool {
	for {
		cur := rm.windowInflight.Load()
		if cur >= limit {
			return false
		}
		if rm.windowInflight.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

type windowResult struct {
	off    int64
	n      int
	err    error
	dur    time.Duration
	direct bool
	shed   bool
}

// acquireWindowGate admits one windowed block through the FUSE data gate.
// Background admission compares the TOTAL in flight (foreground included)
// against the background width; a windowed block is admitted only below that
// width minus one, so with any mix of foreground reads and readahead the last
// background-admissible slot stays free for the spool drainer, membuf, the
// sidecar warmer and metadata preparation, which poll for it.
func acquireWindowGate() (release func(), ok bool) {
	if !fuseDataGateEnabled {
		return func() {}, true
	}
	limit := backgroundFUSEDataWidth() - 1
	if limit < 1 {
		return nil, false
	}
	if admitBackgroundFUSEData(limit) {
		return releaseBackgroundFUSEData, true
	}
	return nil, false
}

// pumpWindow runs one bounded windowed round for a tracker. A round claims
// at most policy.Blocks blocks, then ends; the next qualifying read starts a
// new round. Bounding the round returns its Read-QoS bulk token and lets
// mapping preparation run for each round's chunks. The round gives up
// pumping as soon as it stops claiming, before it waits out its last blocks
// and before mapping preparation, so the next read can start the next round.
func (rm *ReadaheadManager) pumpWindow(inode uint64, tr *readTracker, filePath string, policy netprofile.ReadaheadPolicy, gen, seekGen uint64) {
	defer func() {
		rm.mu.Lock()
		releaseRoundLocked(tr, gen)
		rm.mu.Unlock()
	}()
	rm.runRoundWithHandle(inode, filePath, policy.Workers, func(rh *roundHandle, mapping *readaheadMappingJob) {
		rm.windowBlocks(inode, tr, filePath, gen, seekGen, rh, mapping, policy.Blocks)
	})
}

// windowBlocks runs the parallel block loop of one round. It keeps up to
// windowBlockCap blocks in flight (manager-wide), each a whole aligned block
// read (with its own FUSE data slot when UsesFUSE is true). It stops claiming
// when the round has claimed maxBlocks, the window is fetched, the reader
// seeks or goes idle (windowIdle), the file ends, the link leaves a
// ParallelFetch class, the cache binding shuts down, the gate is full, or
// offline/Stop. When it stops claiming it releases pumping in the same
// critical section as that decision where the decision depends on the
// window, so a read that extends the window right then starts a new round.
func (rm *ReadaheadManager) windowBlocks(inode uint64, tr *readTracker, filePath string, gen, seekGen uint64, rh *roundHandle, mapping *readaheadMappingJob, maxBlocks int) {
	chanCap := maxReadaheadWorkers
	if maxBlocks > chanCap {
		chanCap = maxBlocks
	}
	done := make(chan windowResult, chanCap)
	inflight, claimedTotal := 0, 0
	stopClaims := false
	sizeLimit := int64(-1) // fstat size, after the first admitted claim
	stop := func() {
		if !stopClaims {
			stopClaims = true
			rm.mu.Lock()
			releaseRoundLocked(tr, gen)
			rm.mu.Unlock()
		}
	}
	type span struct {
		off int64
		n   int
	}
	var spans []span
	defer func() {
		if mapping == nil {
			return
		}
		// Blocks finish out of order; record them in file order.
		sort.Slice(spans, func(i, j int) bool { return spans[i].off < spans[j].off })
		for _, sp := range spans {
			mapping.record(sp.off, sp.n)
		}
	}()
	for {
		claimed, off := false, int64(0)
		var claimedKey blockInflightKey
		fileSizeSnap := int64(0)
		if !stopClaims {
			// Rules 1 and 3 of demand_first.go: wait for demand reads before
			// claiming, so every check below runs after the wait (a seek
			// meanwhile has reset the window, so nothing stale is claimed).
			rm.deferWindowClaim(inode, tr, mapping, inflight)
			pol := rm.effectivePolicy()
			if !rm.prefetchAllowed() || !pol.ParallelFetch || claimedTotal >= maxBlocks || (mapping != nil && mapping.b.workCtx.Err() != nil) {
				stop()
			} else {
				limit := rm.windowBlockCap(pol)
				demandFirst := rm.demandFirstOn()
				skippedInflight := false
				rm.mu.Lock()
				fileSizeSnap = tr.fileSize
				live := !rm.stopped && rm.trackers[inode] == tr && time.Since(tr.lastAccess) <= rm.windowIdle
				inFile := (sizeLimit < 0 || tr.windowNext < sizeLimit) && (tr.fileSize <= 0 || tr.windowNext < tr.fileSize)
				underStreamCap := inflight < rm.windowStreamCapLocked(tr, int(limit), demandFirst)
				switch {
				case live && inFile && tr.windowNext < tr.windowEnd && underStreamCap:
					key := makeBlockInflightKey(inode, filePath, tr.windowNext)
					if !rm.acquireInflightBlockLocked(key) {
						tr.windowNext = advanceBlock(tr.windowNext)
						skippedInflight = true
					} else if rm.admitWindowBlock(limit) {
						off = tr.windowNext
						tr.windowNext = advanceBlock(tr.windowNext)
						claimed = true
						claimedTotal++
						claimedKey = key
					} else {
						delete(rm.inflightBlocks, key)
						if inflight == 0 {
							stopClaims = true
							releaseRoundLocked(tr, gen)
						}
					}
				case inflight == 0:
					// Nothing to claim (window fetched, end of file, reader
					// gone, or every windowed slot is taken by other streams):
					// end the round.
					stopClaims = true
					releaseRoundLocked(tr, gen)
				}
				rm.mu.Unlock()
				if skippedInflight {
					continue
				}
			}
		}
		if stopClaims && inflight == 0 {
			return
		}

		if claimed {
			gateRelease, ok, hasGate := func() {}, true, false
			if rm.usesFUSE() {
				gateRelease, ok = acquireWindowGate()
				hasGate = ok
			}
			if ok && sizeLimit < 0 {
				if h := rh.handle(); h != nil {
					// One fstat per round, after the first admitted claim, so a
					// gate-full round costs no metadata call. It bounds this
					// round only; the tracker keeps it as a short-lived hint.
					sctx, scancel := rm.statContext()
					attr, serr := h.Stat(sctx)
					scancel()
					if serr == nil && attr.Mode.IsRegular() {
						sizeLimit = attr.Size
						rm.mu.Lock()
						tr.sizeHint, tr.sizeHintAt = sizeLimit, time.Now()
						rm.mu.Unlock()
					}
				} else if fileSizeSnap > 0 {
					sizeLimit = fileSizeSnap
				} else if rh.directOK.Load() {
					sz, serr := rm.statDirectRoundSize(rh)
					if serr != nil || sz <= 0 {
						if serr == nil && sz == 0 {
							rm.mu.Lock()
							tr.sizeHint, tr.sizeHintAt = 0, time.Now()
							rm.mu.Unlock()
						}
						gateRelease()
						ok = false
					} else {
						sizeLimit = sz
						rm.mu.Lock()
						tr.sizeHint, tr.sizeHintAt = sizeLimit, time.Now()
						rm.mu.Unlock()
					}
				}
				if ok && sizeLimit >= 0 && off >= sizeLimit {
					gateRelease()
					ok = false
				}
			}
			knownSize := sizeLimit
			if knownSize <= 0 && fileSizeSnap > 0 {
				knownSize = fileSizeSnap
			}
			if ok {
				if claimedTotal >= maxBlocks {
					// This round has claimed its last block. Release pumping
					// before starting the worker so the next sequential read
					// can open the following round without waiting for this
					// loop to turn around or for deferWindowClaim.
					stop()
				}
				inflight++
				go rm.windowBlock(rh, off, knownSize, claimedKey, hasGate, gateRelease, mapping, done, rm.windowBlockCancel(inode, tr, off, mapping))
				continue
			}
			// Gate full or past the end of file: give the block back so a
			// later round fetches it rather than skipping it, unless the
			// reader moved past it, and stop claiming.
			rm.windowInflight.Add(-1)
			claimedTotal--
			metrics.Default().IncReadQoSPrefetchShed()
			rm.mu.Lock()
			delete(rm.inflightBlocks, claimedKey)
			if tr.roundGen == gen && tr.seekGen == seekGen && tr.windowNext == advanceBlock(off) {
				tr.windowNext = off
			}
			stopClaims = true
			if inflight == 0 {
				releaseRoundLocked(tr, gen)
			}
			rm.mu.Unlock()
			if inflight == 0 {
				return
			}
		}

		r := <-done
		inflight--
		rm.windowInflight.Add(-1)
		if r.n > 0 {
			spans = append(spans, span{r.off, r.n})
			if r.direct {
				rm.noteDirectPrefetchBlock()
			} else {
				rm.noteBlockRead(r.n, r.dur)
			}
		}
		if r.err != nil {
			if r.shed {
				rm.mu.Lock()
				if tr.roundGen == gen && tr.seekGen == seekGen && tr.windowNext > r.off {
					tr.windowNext = r.off
				}
				rm.mu.Unlock()
				// Drain remaining in-flight blocks before releasing tr.pumping
				// so a follow-up round cannot race ahead past the lowest shed offset.
				stopClaims = true
				if inflight == 0 {
					rm.mu.Lock()
					releaseRoundLocked(tr, gen)
					rm.mu.Unlock()
				}
				continue
			}
			if errors.Is(r.err, io.EOF) {
				eof := int64(math.MaxInt64)
				if r.off <= math.MaxInt64-int64(r.n) {
					eof = r.off + int64(r.n)
				}
				rm.mu.Lock()
				rm.clampWindowEOFLocked(tr, eof)
				rm.mu.Unlock()
			}
			stop() // EOF, error, or offline/Stop after admission
		}
	}
}

// windowBlockCancel reports when a windowed block at off is no longer
// wanted: the link left a ParallelFetch class, the binding is stopping, the
// manager stopped, or the reader moved away (a seek resets the window, and a
// reader past the block no longer needs it).
func (rm *ReadaheadManager) windowBlockCancel(inode uint64, tr *readTracker, off int64, mapping *readaheadMappingJob) func() bool {
	return func() bool {
		if !rm.effectivePolicy().ParallelFetch || (mapping != nil && mapping.b.workCtx.Err() != nil) {
			return true
		}
		rm.mu.Lock()
		defer rm.mu.Unlock()
		return rm.stopped || rm.trackers[inode] != tr || off >= tr.windowEnd || (tr.lastOffset >= readaheadBlockSize && tr.lastOffset-readaheadBlockSize >= off)
	}
}

// windowBlock reads or directly prefetches one aligned block while holding any
// acquired gate slot, releasing both the gate slot and the in-flight dedup key
// BEFORE sending on done (and via defer on panic).
func (rm *ReadaheadManager) windowBlock(rh *roundHandle, off, knownSize int64, key blockInflightKey, hasGate bool, gateRelease func(), mapping *readaheadMappingJob, done chan<- windowResult, cancel func() bool) {
	g := &blockGate{release: gateRelease}
	defer g.drop()
	released := false
	defer func() {
		if !released {
			rm.releaseInflightBlock(key)
		}
	}()
	finish := func(res windowResult) {
		g.drop()
		released = true
		rm.releaseInflightBlock(key)
		done <- res
	}
	if rm.afterPrefetchGate != nil {
		rm.afterPrefetchGate()
	}
	if !rm.prefetchAllowed() {
		finish(windowResult{off: off, err: errPrefetchStopped})
		return
	}
	if rh.directOK.Load() && rh.eng != nil && rh.eng.Caps().SupportsDirectPrefetch {
		if cancel != nil && cancel() {
			finish(windowResult{off: off, err: errPrefetchStopped})
			return
		}
		blockLen := int64(readaheadBlockSize)
		if knownSize > 0 {
			if off >= knownSize {
				finish(windowResult{off: off, err: io.EOF, direct: true})
				return
			}
			if blockLen > knownSize-off {
				blockLen = knownSize - off
			}
		}
		if off > math.MaxInt64-blockLen {
			blockLen = math.MaxInt64 - off
		}
		if blockLen <= 0 {
			finish(windowResult{off: off, err: io.EOF, direct: true})
			return
		}
		perr := rm.directPrefetchBlock(rh.eng, rh.inode, rh.filePath, off, blockLen, mapping, cancel)
		if perr == nil {
			finish(windowResult{off: off, n: int(blockLen), direct: true})
			return
		}
		if !errors.Is(perr, syscall.ENOSYS) {
			shed := false
			if errors.Is(perr, syscall.EAGAIN) || errors.Is(perr, syscall.EBUSY) {
				metrics.Default().IncReadQoSPrefetchShed()
				perr = errPrefetchShed
				shed = true
			}
			finish(windowResult{off: off, err: perr, direct: true, shed: shed})
			return
		}
		rh.directOK.Store(false)
	}
	h, herr := rh.ensureHandle()
	if herr != nil {
		finish(windowResult{off: off, err: herr})
		return
	}
	if !hasGate && (handleFile(h) != nil || rm.usesFUSE()) {
		rel, ok := acquireWindowGate()
		if !ok {
			metrics.Default().IncReadQoSPrefetchShed()
			finish(windowResult{off: off, err: errPrefetchShed, shed: true})
			return
		}
		g.release = rel
		hasGate = true
	}
	bp := windowBufPool.Get().(*[]byte)
	trace := readTimelineOn()
	if trace {
		total, bg := fuseGateCounts()
		readTimeline("rt readahead block start", "path", handleLabel(h), "offset", off, "kind", "window",
			"gate_total", total, "gate_background", bg, "demand_inflight", foregroundDemand.inflight())
	}
	t0 := time.Now()
	g.acquire = func() (func(), bool) {
		if hasGate || handleFile(h) != nil || rm.usesFUSE() {
			return acquireWindowGate()
		}
		return func() {}, true
	}
	n, dur, err := rm.readBlock(h, *bp, off, g, cancel)
	g.drop()
	if trace {
		readTimeline("rt readahead block end", "path", handleLabel(h), "offset", off, "kind", "window",
			"n", n, "ms", time.Since(t0).Milliseconds(), "read_ms", dur.Milliseconds(), "err", errString(err))
	}
	windowBufPool.Put(bp)
	if err == nil && n < readaheadBlockSize {
		err = io.EOF
	}
	finish(windowResult{off: off, n: n, err: err, dur: dur, shed: errors.Is(err, errPrefetchShed)})
}

// Stats returns readahead statistics.
func (rm *ReadaheadManager) Stats() (triggered, prefetched int64) {
	rm.statsMu.Lock()
	defer rm.statsMu.Unlock()
	return rm.triggered, rm.prefetched
}

// cleanupLoop removes stale tracker entries periodically.
func (rm *ReadaheadManager) cleanupLoop() {
	ticker := time.NewTicker(trackerTTL)
	defer ticker.Stop()
	for {
		select {
		case <-rm.stopCh:
			return
		case <-ticker.C:
			now := time.Now()
			rm.mu.Lock()
			for inode, t := range rm.trackers {
				if now.Sub(t.lastAccess) > trackerTTL {
					delete(rm.trackers, inode)
				}
			}
			rm.mu.Unlock()
		}
	}
}

// Stop shuts down the readahead manager.
func (rm *ReadaheadManager) Stop() {
	rm.beginPreviewStop()
	rm.stopOnce.Do(func() {
		// Serialize the stopped transition with OnRead's WaitGroup.Add. Once
		// stopped is visible, no new prefetch goroutine can be registered, so
		// waiting for the existing set is valid and teardown cannot leak work
		// into the next server/test instance.
		rm.mu.Lock()
		rm.stopped = true
		close(rm.stopCh)
		rm.mu.Unlock()
		rm.wg.Wait()
		// Every worker is done, so nothing leases from an owned pool now.
		rm.mu.Lock()
		own := rm.reads
		if !rm.ownsReads {
			own = nil
		}
		rm.mu.Unlock()
		own.Stop()
		triggered, prefetched := rm.Stats()
		log.Printf("readahead: stopped (triggered=%d, prefetched=%d blocks)",
			triggered, prefetched)
	})
}
