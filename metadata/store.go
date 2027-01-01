package metadata

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	_ "modernc.org/sqlite"
)

const schema = `
CREATE TABLE IF NOT EXISTS entries (
    path        TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    parent_path TEXT NOT NULL,
    is_dir      INTEGER NOT NULL,
    size        INTEGER NOT NULL,
    mtime       INTEGER NOT NULL,
    inode       INTEGER NOT NULL,
    mode        INTEGER NOT NULL,
    local_only  INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_parent ON entries(parent_path);
CREATE INDEX IF NOT EXISTS idx_inode ON entries(inode);
CREATE INDEX IF NOT EXISTS idx_name ON entries(name COLLATE NOCASE);
-- idx_parent_name is load-bearing for the paginated READDIR seek-cursor query
-- (serving-layer-decision.md §Item 1, ListChildrenPage): WHERE parent_path=?
-- AND name>? ORDER BY name LIMIT ?. Without it the planner uses idx_parent for
-- the WHERE but then builds a "USE TEMP B-TREE FOR ORDER BY" that sorts the
-- ENTIRE child set by name on EVERY page — making each page O(all-children),
-- ~2.2ms on the 10,774-child DCIM dir regardless of LIMIT (measured). A
-- composite (parent_path, name) index satisfies both the equality seek AND the
-- name ordering from the index itself (no temp b-tree), turning each page into a
-- true O(limit) index seek: ~160µs for a 128-row page (14x faster; the
-- veto-mitigation proof). BINARY collation (default) — matches the plain
-- 'ORDER BY name' / 'name > ?' in ListChildrenPage; idx_name's NOCASE variant
-- does NOT satisfy a BINARY ordering, which is why this is a distinct index.
-- Additive (CREATE IF NOT EXISTS) so it lands on existing mirror DBs at open.
CREATE INDEX IF NOT EXISTS idx_parent_name ON entries(parent_path, name);
`

// metaSchema is a tiny durable key/value side-table for small pieces of
// store-scoped state that must survive across process restarts but don't
// belong in the entries mirror. C1 (2026-07-02) uses it to persist the
// wall-clock time of the last successful metadata SCAN (key "last_sync_time",
// unix seconds), so a fresh restart under keyspace-push can skip the redundant
// boot SCAN. Deliberately separate from the entries table so a mirror wipe
// (the app's "Reset local metadata cache") also drops this state — a wiped
// mirror is stale by definition and must NOT be treated as fresh.
const metaSchema = `
CREATE TABLE IF NOT EXISTS store_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
`

// ftsIndexEpoch is a durable declaration that entries_fts was fully built by
// code with the current FTS schema/maintenance invariants. Bump the value when
// the FTS schema or tokenizer changes. A missing/older value makes Open perform
// one migration rebuild; subsequent clean launches can safely skip it.
const (
	ftsIndexEpochKey = "fts_index_epoch"
	ftsIndexEpoch    = "1"
	ftsIndexDirty    = "dirty"
)

// ftsSchema creates a full-text search virtual table for instant filename search.
// Uses FTS5 with a trigram tokenizer so partial matches work (e.g. "explosion" matches
// "Big_Explosion_4K.mov"). NO triggers — FTS is rebuilt manually after bulk operations
// and updated incrementally for individual inserts/deletes. This avoids the massive
// overhead of per-row trigram indexing during BulkInsert (131K entries).
const ftsSchema = `
CREATE VIRTUAL TABLE IF NOT EXISTS entries_fts USING fts5(
    name,
    path,
    content='entries',
    content_rowid='rowid',
    tokenize='trigram'
);
`

// dropFTSTriggers removes any legacy FTS triggers from previous versions.
const dropFTSTriggers = `
DROP TRIGGER IF EXISTS entries_ai;
DROP TRIGGER IF EXISTS entries_ad;
DROP TRIGGER IF EXISTS entries_au;
`

// ftsPendingSchema creates the durable pending-marker table for the FTS-deferral
// perf lever (JM_FTS_DEFER, #86/#88). When the flag is on, the entries write hot
// path skips the expensive trigram INSERT of the NEW rowid and instead records
// that rowid here (INSERT OR IGNORE, cheap — no _fts5 merge). A background
// compactor (ftsCompactorLoop) drains this table asynchronously, doing the
// trigram INSERT off the write path. The table is a plain rowid set:
// fts_pending.rowid == entries.rowid awaiting indexing.
//
// DURABILITY: this table lives in the SAME SQLite DB (WAL, synchronous=NORMAL)
// as entries and is written in the SAME tx as the entries INSERT OR REPLACE, so
// a pending marker is as durable as the entries row it points at. After a
// crash+restart the compactor resumes from whatever pending rows survived — and
// because entries_fts is external-content, the index is always fully rebuildable
// from `entries` regardless (RebuildFTS at Open re-derives everything). No FTS
// data can be lost, only deferred. Open performs a recovery rebuild whenever
// pending markers survive a restart.
//
// INTEGRITY (the landmine): a pending marker is ONLY ever the NEW rowid of a
// still-present entries row. The OLD-rowid entries_fts('delete', ...) stays
// SYNCHRONOUS in the write path (see ftsExternalUpsertDeferred). Any delete /
// replace of a rowid ALSO deletes that rowid's pending marker synchronously, so
// we never (a) index a rowid whose row is gone, nor (b) leak a marker for a
// freed rowid. See the rowid-lifecycle argument on ftsExternalUpsertDeferred.
const ftsPendingSchema = `
CREATE TABLE IF NOT EXISTS fts_pending (
    rowid INTEGER PRIMARY KEY
);
`

const pragmas = `
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA cache_size = -8000;
PRAGMA busy_timeout = 30000;
`

// syncNormalAllEnabled reports whether Lever 0 is on: pin synchronous=NORMAL
// across ALL pooled connections via a DSN _pragma (see OpenWithMaxCacheSize).
// Read once at Open. Default OFF: flag-off is byte-identical to today's
// behavior (NORMAL on the single connection that runs db.Exec(pragmas), FULL
// on the other SetMaxOpenConns(8)-1 connections).
func syncNormalAllEnabled() bool {
	return os.Getenv("JM_SQLITE_SYNC_NORMAL_ALL") == "1"
}

// ftsDeferEnabled reports whether the FTS-deferral perf lever (#86/#88) is on:
// the synchronous FTS5 trigram INSERT of the new rowid is removed from the
// entries write hot path (~30% CPU under write storms) and caught up
// asynchronously by ftsCompactorLoop. Read once at Open (s.ftsDefer). Default
// OFF: flag-off is BYTE-IDENTICAL to today's synchronous FTS behavior — the
// write path calls ftsExternalUpsert exactly as before and fts_pending stays
// empty. See docs/TUNING/REVERT_LOG.md.
func ftsDeferEnabled() bool {
	return os.Getenv("JM_FTS_DEFER") == "1"
}

// ftsCompactBatch bounds how many pending rowids the compactor indexes per
// writeMu acquisition (ONE tx). Small so the compactor never holds writeMu long
// enough to starve foreground NFS serving / reconcile — it does at most this
// many trigram INSERTs, commits, releases writeMu, then sleeps
// (ftsCompactIdleSleep) before the next batch. Var (not const) so a test can
// shrink it to force multi-batch behavior deterministically.
var ftsCompactBatch = 256

// ftsCompactIdleSleep is the pause the compactor takes between batches while
// draining a backlog. It is the yield window: writeMu is fully released during
// the sleep, so foreground writers (NFS CREATE, reconcile BulkInsert) run
// unblocked between the compactor's bounded bursts. Var so a test can zero it.
var ftsCompactIdleSleep = 2 * time.Millisecond

// ftsCompactTick is the ticker period on which the compactor wakes to look for
// pending rows when idle (no backlog). Var so a test can drive it faster.
var ftsCompactTick = 200 * time.Millisecond

// DefaultMaxCacheSize is the default maximum number of entries in the in-memory caches.
const DefaultMaxCacheSize = 500_000

// cacheMutationChunk bounds how many entries a bulk cache mutation
// (BulkInsert's rebuild loop, DeletePaths' removal loop) processes per single
// s.mu.Lock() acquisition. The lock is RELEASED between chunks so a concurrent
// serve-path reader (NFS LOOKUP/GETATTR/READDIR -> LookupByPath/LookupByInode/
// ListChildren, all under s.mu.RLock) can interleave and is never blocked for
// the full delta.
//
// DRAIN-LATENCY tail fix (2026-06-28): the residual ~300ms p99 tail spike on
// the dir-open / Stat gate (test/qa-battery/11-drain-latency.sh) under a
// sustained spool-drain was the periodic ~30s reconcile's BulkInsert holding
// s.mu.Lock across its ENTIRE upsert delta — and DeletePaths across its entire
// prune delta. During a hot drain, a single 30s cycle can surface a large
// batch of newly-drained / changed entries (toUpsert) and pruned entries
// (toDelete). Each per-entry op is pure in-memory map work (no I/O), but
// iterating thousands of them under one write lock parks every concurrent
// serve RLock for the full pass — a moving 1-per-reconcile multi-hundred-ms
// stall, exactly the periodic tail. The map mutation order is identical
// whether done in one critical section or N chunks (each entry's effect is
// independent and idempotent), so chunking changes only WHEN the lock is
// briefly yielded, never WHAT the caches end up containing — no stale serve.
//
// 2048 keeps each critical section well under the 5ms target on commodity
// hardware (a few thousand map ops) while keeping the lock-acquire overhead
// negligible relative to the work. Var (not const) so a test can shrink it to
// force multi-chunk behavior deterministically on a small delta.
var cacheMutationChunk = 2048

// PinChecker is the minimal interface the metadata layer needs from the pin
// store. QA-30 (2026-05-25): pinned paths must NEVER be pruned from the
// metadata caches — pinning is an explicit user contract that the file
// remains offline-accessible, and dropping its cache entry causes kernel-
// cached NFS handles to surface as ESTALE (observed: DaVinci Resolve
// treating fully-cached media as offline mid-edit). Both syncMetadata's
// transient-SCAN-miss prune and Store.evictOldest's memory-pressure eviction
// consult this to filter pinned paths from any deletion candidate set.
//
// The interface is intentionally tiny and pull-based: callers fetch the
// pinned set once per pass and check against it in memory. Backed by a
// single SELECT against pinned_files; pin counts are small (<1000) so the
// cost is negligible per cycle.
//
// IMPORTANT: an error return from PinnedPaths is a FAIL-SAFE signal. The
// caller does not know what's pinned and MUST NOT proceed with any
// destructive operation (prune, eviction) that relies on the protection.
// Returning an empty set on error would unprotect every pinned file and
// re-introduce the exact ESTALE-on-pinned-media bug QA-30 closes.
type PinChecker interface {
	PinnedPaths() (map[string]struct{}, error)
}

// Store is a SQLite-backed metadata store with in-memory caches.
type Store struct {
	db                 *sql.DB
	kept               keptRows
	fileLock           *storeFileLock
	pruneLadderOwnerID string
	writeMu            sync.Mutex // serializes all SQLite write operations (eliminates SQLITE_BUSY)
	// Serializes remote subscription observations with replacement acceptance,
	// legacy intent upgrade, settlement, and legacy completion hold admission/
	// cleanup. It precedes writeMu and stays held through RAM publication.
	// Other Store writers do not take it.
	replacementObservationMu sync.Mutex
	// A bulk transaction holds this gate without holding mu across SQL or
	// callbacks. Cache-only namespace publishers take it before mu. Lock order:
	// writeMu -> cachePublicationMu -> mu; never acquire writeMu under this gate.
	cachePublicationMu sync.Mutex
	// attrObs: what the Redis publications last saw of each file
	// (mtime_span.go).
	attrObs                     attrObservations
	waitingAttrs                waitingAttrs // waiting_attrs.go
	own                         ownMarks     // this process's own changes (own_marks.go)
	heard                       lastHeard    // last_heard.go
	openedAt                    time.Time    // when this process opened the store and loaded rows from SQLite
	uploaded                    uploadNotes  // uploaded_as.go
	feedTouches                 feedTouches  // guarded by mu; tracks non-local feed updates per inode
	evictionMu                  sync.Mutex   // serializes bounded pressure passes; never acquired under mu/publication
	nextCacheIdentity           uint64       // fresh RAM publication identity, guarded by mu
	readDirAfterCacheCheckHook  func()       // deterministic completeness-race tests; nil in production
	mu                          sync.RWMutex // protects in-memory caches
	deletePathsAfterCommitHook  func()       // test-only synchronization point; nil in production
	evictionAfterSelectHook     func()       // deterministic interleavings; nil in production
	evictionAfterApplyChunkHook func()       // called without serving locks; nil in production
	absentBeforeSelectHook      func()       // before each absent-publication SELECT, without mu; nil in production
	inodeCache                  map[uint64]*Entry
	pathCache                   map[string]*Entry
	preparedCreates             map[string]PreparedCreate    // unresolved local CREATEs, guarded by mu
	exclusive                   exclusiveCreates             // EXCLUSIVE CREATE verifiers (exclusive_create.go)
	cacheGeneration             uint64                       // cache-only publications, guarded by mu
	dirMutEpoch                 uint64                       // per-directory mutation map reset epoch, guarded by mu
	dirMutGen                   map[string]uint64            // parentPath → monotonic mutation counter, guarded by mu
	deleteSeq                   uint64                       // monotonic path-removal sequence, guarded by mu
	deleteFloor                 uint64                       // oldest tracked deleteSeq after cap reset, guarded by mu
	recentDeletes               map[string]uint64            // path → latest deleteSeq, guarded by mu
	childrenIdx                 map[string]map[string]*Entry // parentPath → {path → *Entry}
	// dirVisibilityMtime is an in-memory NFS cache-invalidation generation for
	// each directory. Redis/JuiceFS directory attrs have second precision, so a
	// remote mkdir+create burst can leave the directory's authoritative mtime
	// unchanged even though its child set changed. macOS then keeps an already-
	// cached empty READDIR result indefinitely. Keyspace-push calls
	// NoteDirectoryChanged after applying a membership event; the NFS adapter
	// overlays this timestamp on FileInfo without changing canonical SQLite
	// metadata or adding a write to the cellular hot path. Guarded by mu.
	dirVisibilityMtime map[string]time.Time
	listed             listedFolders // the folders listed last (feed_gap.go)
	maxCacheSize       int
	pinChecker         PinChecker // optional (QA-30); see PinChecker docstring

	// cacheEvicted records that the bounded RAM shadow has dropped at least one
	// durable file row. Once true, a RAM miss is no longer evidence that the
	// path is absent, and a RAM READDIR child set may be incomplete. The NFS
	// serve accessors then use the local SQLite-WAL mirror as a miss/completeness
	// fallback. It is monotonic for the Store lifetime.
	cacheEvicted atomic.Bool

	// How many modes changed, and how many of these are on disk (UpdateMode).
	modeChanges, modesOnDisk atomic.Int64

	// spoolStore is the sibling SpoolStore over the SAME *sql.DB (both created
	// from store.DB(); see the shared-DB note on Open). Wired via
	// SetSpoolStore. Used ONLY by BatchDrainComplete, which must hold
	// SpoolStore.writeMu while it marks spool_entries done so the batched
	// mark-done serializes against DeleteActiveByPath / MarkDone exactly like
	// the per-file path does (QA-37 cancel↔drain race). Nil until wired and
	// when the batch-insert lever is off — BatchDrainComplete errors rather
	// than run the mark-done unserialized. Read-only after SetSpoolStore.
	spoolStore *SpoolStore

	// onSubtreeRenamed is fired by RenameSubtree so the NFS layer can drop the
	// pooled FUSE fds for a moved subtree (they are keyed by path alone and
	// would otherwise keep serving the pre-rename inodes). Injected via
	// SetOnSubtreeRenamed; nil when unwired. Guarded by mu.
	onSubtreeRenamed func(oldDir, newDir string)

	// onDrainUploaded is fired after completeDrains commits a verified upload
	// with an exact server mtime so waiting renames can advance before later
	// local edits change the file's tuple. Guarded by mu.
	onDrainUploaded func(path string, row *Entry, sha256 []byte, ctimeNs int64)

	// onPathInvalidated is fired when a REMOTE mutation (a peer's, the farm's or
	// OpenLoupe's delete/rename, applied via RedisClient.applyEvent) changes what
	// lives at a path, so the NFS layer can drop the pooled FUSE fds for it.
	// Injected via SetOnPathInvalidated; nil when unwired. Guarded by mu.
	onPathInvalidated func(path string, isDir bool)

	// onContentInvalidated is distinct from onPathInvalidated: create/update
	// events commonly preserve path identity (so pooled FUSE descriptors stay
	// valid) while changing the JuiceFS slice mapping behind the inode. The NFS
	// layer uses this hook to drop byte caches without disturbing write slots.
	// onContentReset is the coarse companion for a full reconciliation or
	// subtree prune where missed events make exact path generations unknowable.
	// Both are injected by the NFS layer and guarded by mu.
	onContentInvalidated func(path string, isDir bool)
	// Conditional SCAN and scoped prune publish exact pre-mutation inodes under
	// Store locks; this hook must not call back into Store.
	onScanContentInvalidated func(path string, oldInode uint64)
	onFreshSize              func(path string, size int64, proven bool) (again bool)
	ownState                 atomic.Pointer[func(inode uint64) OwnRun] // own_marks.go
	onContentReset           func()
	// onContentChanged fires only for a juicemount:metadata create/update that
	// changes an existing file (not this client's own echo). Guarded by mu.
	onContentChanged func(path string, oldInode uint64)

	// The folder renames being applied for other clients, the requests that
	// wait for them, and the hook fired after each (peer_move.go).
	subtreeMoves       atomic.Pointer[[]*subtreeMove]
	moveWaiters        [waitKinds]atomic.Int32
	movesMu            sync.Mutex
	movesEnded         []endedMove
	moveCount          uint64
	onPeerSubtreeMoved atomic.Pointer[func(oldDir, newDir string)]

	// The save guard (RedisClient.SetSpoolGuard), the upload probe
	// (RedisClient.SetUploadProbe), and the inodes whose handles belong to a
	// save of this client, by its path (saved_names.go).
	spoolPending  atomic.Pointer[spoolGuardFunc]
	uploadPending atomic.Pointer[spoolGuardFunc]
	// standsFor: the temporary number of a stand-in folder -> the number of the folder of
	// the volume that it stands for (saved_names.go).
	standsFor  sync.Map
	movedHere  atomic.Pointer[func(name string, inode uint64) bool]
	standInAsk atomic.Pointer[func(dir string) bool] // SetStandInKnown
	savedMu    sync.Mutex
	savedOver  map[uint64]string

	// foregroundOwner: foreground_owner.go. Background publication skips a
	// path a foreground NFS mutation owns.
	foregroundOwner atomic.Pointer[foregroundOwnerFunc]

	// ftsInitialized is set once the external-content FTS has been built (the
	// first BulkInsert / initial sync). After that EVERY BulkInsert maintains
	// FTS incrementally — even a large delta — so it never holds writeMu
	// through a full RebuildFTS that would stall concurrent NFS CREATEs (QA-40).
	ftsInitialized atomic.Bool

	// ftsFullRebuilds counts how many times RebuildFTS actually ran the
	// delete-all + whole-catalog reindex (the writeMu-long-hold QA-40 stall
	// path). It exists so a test can deterministically assert that a large
	// post-init BulkInsert delta took the INCREMENTAL path, not the full
	// rebuild — searchability alone can't distinguish the two (a full rebuild
	// also leaves every row searchable), which made the prior QA-40 test a
	// false positive that passed on the broken code.
	ftsFullRebuilds atomic.Uint64

	// ftsDefer is the once-at-Open snapshot of JM_FTS_DEFER (#86/#88). When
	// true, the entries write hot path (Insert / BulkInsert incremental /
	// applyEvent) records the new rowid in fts_pending instead of doing the
	// expensive synchronous trigram INSERT, and ftsCompactorLoop catches up
	// asynchronously. The OLD-rowid entries_fts('delete', ...) stays synchronous
	// regardless (integrity). Read-only after Open. Default false == today's
	// fully-synchronous FTS.
	ftsDefer bool

	// ftsStop stops the background compactor goroutine; closed exactly once by
	// Close (guarded by ftsStopOnce). Nil when ftsDefer is off (no compactor).
	ftsStop     chan struct{}
	ftsStopOnce sync.Once
	// ftsCompactorDone is closed by the compactor goroutine when it exits, so
	// Close (and tests) can wait for a clean shutdown. Nil when ftsDefer is off.
	ftsCompactorDone chan struct{}
	// ftsWake nudges the compactor to drain immediately (buffered, size 1) —
	// signalled by the write path after it records a pending marker so a
	// just-created file becomes searchable within a compact batch rather than
	// waiting up to a full ftsCompactTick. Coalesced: a full buffer is a no-op.
	ftsWake chan struct{}
	// ftsCompactedBatches counts compactor batches that indexed >=1 row — a
	// test-observable proxy for "the compactor ran and made progress".
	ftsCompactedBatches atomic.Uint64

	pruneLadderGCStop        chan struct{}
	pruneLadderGCStopOnce    sync.Once
	pruneLadderGCDone        chan struct{}
	pruneLadderGCWake        chan struct{}
	pruneLadderGCHookMu      sync.RWMutex
	pruneLadderGCBeforeBatch func()

	// QA-30 Layer B (2026-05-25): recently-evicted shadow map. When an entry
	// is removed from pathCache+inodeCache via Delete/DeleteFromCache/
	// DeletePaths or via evictOldest's rebuild, a copy of its scalar
	// metadata is parked here keyed by inode with a TTL. FromHandle in the
	// NFS handler consults this on cache-miss BEFORE returning ESTALE:
	// if the recently-evicted shadow has the inode AND FUSE confirms the
	// path still exists, the entry is re-inserted into pathCache+inodeCache
	// and the request is served normally. This is the safety net for any
	// stale-handle bug class Layers A+C don't catch.
	//
	// Bounded by ShadowTTL × eviction rate; pruned opportunistically when
	// new entries are added. Guarded by mu (same lock as pathCache).
	recentlyEvicted map[uint64]evictedShadow

	// QA-30 Layer B HIGH-2 (2026-05-25): pre-fetched pinned set for the
	// next evictOldest call. Set by stagePinnedForEviction BEFORE the
	// caller acquires mu; consumed and cleared by evictOldest. Guarded
	// by mu (write only happens after stagePinnedForEviction returns).
	// pinnedSetErr non-nil → evictOldest skips this cycle (fail-safe).
	pinnedSetForEviction map[string]struct{}
	pinnedSetErr         error
	// Shadow expiry maintenance shares mu with navigation. Full scans are
	// amortized across expiry cohorts, never repeated for every evicted file.
	shadowSweepAfter time.Time
	shadowSweep      *shadowExpiryCursor // bounded cursor; guarded by mu, stopped at Close

	// syntheticHandles maps a SYNTHETIC inode (high bit set — handed out by
	// ToHandle's fnv64a fallback for a path not yet in the store) to its path.
	//
	// Why this exists (2026-06-14, "error 100070 ESTALE mid-copy", and the
	// retry-storm path to "error 100060"): the inodeCache entry for a synthetic
	// inode is churned away when the 30s reconcile replaces the path's synthetic
	// inode with JuiceFS's real inode (the entry object's .Inode field changes,
	// so the synthetic key is dropped on the next cache rebuild / orphan-evict).
	// But the CLIENT still holds the synthetic handle for the file's lifetime,
	// so its next op → FromHandle(synthetic) → inodeCache miss → ESTALE. Under a
	// heavy Finder copy (every just-created file + its ._ sidecar takes the
	// synthetic path) this fires constantly and aborts the copy. Reproduced
	// locally: 49 FromHandle STALE over a 1500-file parallel copy with ._ sidecars.
	//
	// This map is written ONLY when a synthetic handle is handed out and is
	// never touched by the inodeCache eviction/reconcile churn, so FromHandle
	// can always recover the path for a synthetic handle the client still holds.
	// Bounded FIFO (a synthetic handle the client refreshed via LOOKUP no longer
	// needs recovery, so evicting the oldest is safe). Guarded by mu.
	syntheticHandles map[uint64]string
	syntheticOrder   []uint64

	// fileInodes: the numbers one file has had (file_identity.go).
	fileInodes fileIdentities
	// fileIdentitiesCount tracks rows persisted in file_identities (guarded by writeMu).
	fileIdentitiesCount int
	// clientsKept: this start serves the NFS export of the start before, which
	// ended without a stop. A client of that time can still hold open files.
	clientsKept atomic.Bool
	// The database's log, for FlushLog; no path for a database in memory.
	logPath string
	logRun  sync.Mutex // one flush at a time; guards logFile
	logFile *os.File
	logMu   sync.Mutex
	logNext *logFlush // the flush that has not begun
	// openCreates: see SetOpenCreates.
	openCreates atomic.Pointer[func(path string) bool]
	// clientBack: when the first NFS request of this start came.
	clientBack atomic.Pointer[time.Time]
	// handles: the log of the maps above and of syntheticHandles (handle_log.go).
	handles *handleLog

	// serve holds the lazily-prepared SQLite serve statements used by the
	// SQLite-direct serve path (JM_SERVE_FROM_SQLITE / JM_READDIR_PAGINATED,
	// serving-layer-decision.md §Item 1/2). Prepared against the *sql.DB pool
	// on first serve query; see serve_sqlite.go for the concurrency model.
	// Non-nil for the process lifetime; the statements inside are nil until the
	// first flag-on serve query prepares them (default-off = never prepared).
	serve *serveStmts

	// INSTANT-NAV #2: per-directory recursive aggregates — subtreeBytes[P] /
	// subtreeFiles[P] = total bytes / count of all non-dir entries currently
	// in pathCache anywhere under dir P ("." = volume root). Maintained
	// incrementally on every cache mutation (O(depth) walk up the ParentPath
	// chain under the SAME s.mu write hold the mutation already takes) and
	// recomputed wholesale on rebuildCaches. Guarded by mu. Read via
	// SubtreeSize (O(1) under RLock). nil when JM_SUBTREE_SIZES=0 (subtreeOn
	// false ⇒ every maintenance helper no-ops before touching them). Full
	// design + invariant: subtree_size.go.
	subtreeBytes map[string]int64
	subtreeFiles map[string]int64
	// subtreeOn is the once-at-Open snapshot of JM_SUBTREE_SIZES (default ON;
	// matches the ftsDefer snapshot pattern). Read-only after Open.
	subtreeOn bool
}

// maxSyntheticHandles bounds syntheticHandles. Generous — far above any real
// in-flight working set — because a synthetic handle must stay resolvable for
// the file's lifetime; evicting the oldest can only re-expose ESTALE for a
// handle the client has almost certainly already refreshed via LOOKUP.
// A variable for tests.
var maxSyntheticHandles = 1 << 20 // ~1M

// RecordSyntheticHandle remembers that a synthetic inode was handed out for
// path (called from ToHandle). No-op for non-synthetic inodes. Idempotent.
func (s *Store) RecordSyntheticHandle(inode uint64, path string) {
	if inode&(1<<63) == 0 {
		return
	}
	// Most handles are known, and a file that was made here has a local number for
	// good (ShownInode): no writer lock for each name of a listing.
	if was, ok := s.SyntheticHandlePath(inode); ok && was == path {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordSyntheticHandleLocked(inode, path)
}

func (s *Store) recordSyntheticHandleLocked(inode uint64, path string) {
	if was, ok := s.syntheticHandles[inode]; ok {
		s.syntheticHandles[inode] = path // refresh (e.g. delete + re-create)
		if was != path {
			s.logHandleLocked(logHandleSet, inode, 0, path)
		}
		return
	}
	if s.syntheticHandles == nil {
		s.syntheticHandles = make(map[uint64]string)
	}
	s.syntheticHandles[inode] = path
	s.syntheticOrder = append(s.syntheticOrder, inode)
	s.logHandleLocked(logHandleSet, inode, 0, path)
	// Over the limit the oldest go, a few with each new one: no long pause. One
	// that RAM still leads to its file stays, and its file identity with it.
	for n := 0; n < 4 && len(s.syntheticOrder) > maxSyntheticHandles; n++ {
		oldest := s.syntheticOrder[0]
		s.syntheticOrder = s.syntheticOrder[1:]
		if s.handleInUseLocked(oldest) {
			s.syntheticOrder = append(s.syntheticOrder, oldest)
			continue
		}
		delete(s.syntheticHandles, oldest)
		s.fileInodes.forget(oldest)
		s.logHandleLocked(logHandleDrop, oldest, 0, "")
		s.logHandleLocked(logLocalDrop, oldest, 0, "")
		s.logHandleLocked(logApartDrop, oldest, 0, "")
	}
}

// handleInUseLocked reports that the cache still leads the synthetic number to
// a row, or has the number's own file at the handle's name. Both are bounded by
// the cache's size.
func (s *Store) handleInUseLocked(inode uint64) bool {
	if s.inodeCache[inode] != nil {
		return true
	}
	row := s.pathCache[s.syntheticHandles[inode]]
	return row != nil && s.sameFileLocked(inode, row.Inode)
}

// SyntheticHandlePath returns the path a synthetic inode was handed out for,
// or ("", false). FromHandle uses this to recover a synthetic handle that lost
// its inodeCache entry, instead of returning ESTALE.
func (s *Store) SyntheticHandlePath(inode uint64) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, ok := s.syntheticHandles[inode]
	return p, ok
}

// ForgetSyntheticHandle drops a synthetic handle mapping that no longer refers
// to a live file (for example after an unuploaded local file is removed or
// replaced). Any stale inodeCache alias pointing at a different inode is also
// removed so the old handle cannot resolve to the replacing file.
func (s *Store) ForgetSyntheticHandle(inode uint64) {
	if inode&(1<<63) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur := s.inodeCache[inode]; cur != nil && cur.Inode != inode {
		delete(s.inodeCache, inode)
	}
	if _, ok := s.syntheticHandles[inode]; !ok {
		return
	}
	delete(s.syntheticHandles, inode)
	s.fileInodes.forget(inode)
	s.logHandleLocked(logHandleDrop, inode, 0, "")
	s.logHandleLocked(logLocalDrop, inode, 0, "")
	s.logHandleLocked(logApartDrop, inode, 0, "")
}

// stagePinnedForEviction is called by BulkInsert/rebuildCaches BEFORE they
// take s.mu, so the pin-store SQL query doesn't run while the NFS hot-path
// lock is held. The result is consumed by evictOldest on its next call
// from this caller (caller must call evictOldest while still holding mu).
//
// QA-30 Layer B HIGH-2 fix: previously evictOldest called pinnedSetLocked
// with mu held, blocking all NFS LookupByInode/LookupByPath until SQLite
// returned — up to 30 s under SQLite busy contention.
func (s *Store) stagePinnedForEviction() {
	pinned, err := s.pinnedSetPublic() // takes RLock briefly, NOT mu.Lock
	s.mu.Lock()
	s.pinnedSetForEviction = pinned
	s.pinnedSetErr = err
	s.mu.Unlock()
}

// evictWithPinnedSet serializes pressure passes without retaining either
// serving lock across pin SQL, catalog selection, or sorting. Startup rebuild
// still uses evictOldest before the Store is exposed to serving goroutines.
func (s *Store) evictWithPinnedSet() {
	s.evictionMu.Lock()
	defer s.evictionMu.Unlock()
	s.evictCacheChunks()
}

// ShadowTTL is the lifetime of recently-evicted shadow entries. 5 min is
// chosen to comfortably outlive any reasonable NFS-client handle-cache
// retry window — macOS NFS hangs onto handles for ~3 min by default,
// DaVinci's retry storms last seconds. After ShadowTTL the entry is
// dropped; if the kernel still uses the handle then, ESTALE fires
// (correct NFSv3 behavior, prompts client to re-LOOKUP).
const ShadowTTL = 5 * time.Minute

// evictedShadow captures just enough metadata to rebuild an Entry's cache
// presence if Layer B confirms the file is still on disk. Value-copy of
// scalars only — never aliases the original *Entry.
type evictedShadow struct {
	Path       string
	Name       string
	ParentPath string
	Mode       fs.FileMode
	Size       int64
	Mtime      time.Time
	IsDir      bool
	// Deleted distinguishes an authoritative local unlink from ordinary cache
	// eviction/pruning. NFS clients may keep using the unlinked inode's handle;
	// the serving layer must preserve that handle without recovering the name
	// back into pathCache/childrenIdx.
	Deleted bool
	// Lost marks a "._" file that the server lost, without this Mac's doing. Its
	// handle is stale, as on any NFS server: macOS then looks the name up again
	// and goes on without tags. A handle that still answered would show the old
	// attributes, and take a write and drop it.
	Lost      bool
	ExpiresAt time.Time
}

// shadowEvictedLocked parks a scalar copy of an entry being removed from
// the caches, keyed by inode, with a TTL. Caller must hold s.mu.Lock.
// Expiry cleanup is lazy and bounded per insertion; lookups reject expired
// records immediately. Completed passes are separated by shadowSweepInterval.
// An unfinished pass advances by at most evictionChunk records per insertion.
//
// nil-safe: nil entry is a no-op (legitimate for Delete calls where the
// pre-fetch found nothing).
func (s *Store) shadowEvictedLocked(e *Entry) {
	s.shadowEvictedAtLocked(e, time.Now())
}

// Even staggered expirations must not trigger a full scan on every insertion.
const shadowSweepInterval = time.Second

func (s *Store) shadowEvictedAtLocked(e *Entry, now time.Time) {
	if e == nil {
		return
	}
	if s.recentlyEvicted == nil {
		s.recentlyEvicted = make(map[uint64]evictedShadow, 64)
	}
	s.sweepShadowChunkLocked(now)
	s.parkEvictedShadowLocked(e, now)
}

// parkEvictedShadowLocked records the current generation without a whole-map
// expiry scan. Bounded pressure eviction performs cleanup in separate chunks.
func (s *Store) parkEvictedShadowLocked(e *Entry, now time.Time) {
	if e == nil {
		return
	}
	if s.recentlyEvicted == nil {
		s.recentlyEvicted = make(map[uint64]evictedShadow, 64)
	}
	if s.shadowSweepAfter.IsZero() {
		s.shadowSweepAfter = now.Add(ShadowTTL)
	}
	// A map iterator may yield keys inserted while it was suspended. Account
	// for that work so a new key cannot consume an original key's visit budget.
	// Refreshing an existing inode does not extend the cursor.
	if s.shadowSweep != nil {
		if _, present := s.recentlyEvicted[e.Inode]; !present {
			s.shadowSweep.remaining++
		}
	}
	s.recentlyEvicted[e.Inode] = evictedShadow{
		Path:       e.Path,
		Name:       e.Name,
		ParentPath: e.ParentPath,
		Mode:       e.Mode,
		Size:       e.Size,
		Mtime:      e.Mtime,
		IsDir:      e.IsDir,
		ExpiresAt:  now.Add(ShadowTTL),
	}
}

// LookupRecentlyEvicted returns the shadow record for `inode` if one
// exists and has not yet expired. Used by NFS handler's FromHandle on
// cache-miss to attempt recovery before returning ESTALE.
func (s *Store) LookupRecentlyEvicted(inode uint64) (evictedShadow, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.recentlyEvicted[inode]
	if !ok {
		return evictedShadow{}, false
	}
	if rec.ExpiresAt.Before(time.Now()) {
		return evictedShadow{}, false
	}
	return rec, true
}

// LookupDeletedAlias resolves the subtle handle-generation case where an old
// inode-cache key was redirected to a replacement entry, that replacement was
// later unlinked, and the same pathname has since been recreated. The alias
// key still points at the unlinked entry object by design (it preserves NFS
// handles across metadata reconciliation), while pathCache now points at a
// different live generation. If the replacement entry's own inode has an
// authoritative deleted shadow, callers must treat the alias as a handle-only
// tombstone instead of routing it to the recreated pathname.
//
// This check is O(1) and stays under the store lock so pointer identity between
// inodeCache and pathCache is observed atomically. It deliberately returns
// false for the current live entry, including legitimate inode reuse.
func (s *Store) LookupDeletedAlias(inode uint64) (evictedShadow, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	aliased := s.inodeCache[inode]
	if aliased == nil || s.pathCache[aliased.Path] == aliased {
		return evictedShadow{}, false
	}
	rec, ok := s.recentlyEvicted[aliased.Inode]
	if !ok || !rec.Deleted || rec.ExpiresAt.Before(time.Now()) {
		return evictedShadow{}, false
	}
	return rec, true
}

// EvictedShadow is the public type alias for the shadow record. Renamed
// from evictedShadow without changing fields so external callers (NFS
// handler) can name the type by exported identifier.
type EvictedShadow = evictedShadow

// RecoverShadow promotes a recently-evicted shadow back into the
// pathCache + inodeCache. Used by FromHandle once it has confirmed via
// FUSE Lstat that the file still exists. Builds a new Entry from the
// shadow's scalar copy. It returns nil when the path is a live row of another
// inode: the shadow is then of a file that was deleted and written anew, and
// publishing it would put the old size and date on the new file.
func (s *Store) RecoverShadow(rec evictedShadow, inode uint64) *Entry {
	e := &Entry{
		Path:       rec.Path,
		Name:       rec.Name,
		ParentPath: rec.ParentPath,
		IsDir:      rec.IsDir,
		Size:       rec.Size,
		Mtime:      rec.Mtime,
		Inode:      inode,
		Mode:       rec.Mode,
	}
	e.prepareGetAttrCache()
	s.cachePublicationMu.Lock()
	s.mu.Lock()
	old := s.pathCache[e.Path]
	if old != nil && old.Inode != inode {
		s.mu.Unlock()
		s.cachePublicationMu.Unlock()
		return nil
	}
	// The file is live at another path by now: a folder read came first.
	if now := s.inodeCache[inode]; now != nil && now.Inode == inode && now.Path != e.Path {
		delete(s.recentlyEvicted, inode)
		result := now.snapshot()
		s.mu.Unlock()
		s.cachePublicationMu.Unlock()
		return result
	}
	if old != nil {
		s.removeFromChildrenIdx(old)
	}
	s.evictInodeOrphanLocked(e)
	s.subtreeUpsertLocked(old, e) // INSTANT-NAV #2
	s.inodeCache[e.Inode] = e
	s.markCachePublicationLocked(e)
	s.pathCache[e.Path] = e
	s.addToChildrenIdx(e)
	s.noteDirMutatedLocked(parentKeyOf(e.Path))
	// Clear the shadow now that the entry is live again.
	delete(s.recentlyEvicted, inode)
	s.cacheGeneration++
	result := e.snapshot()
	s.mu.Unlock()
	s.cachePublicationMu.Unlock()
	return result
}

// SetPinChecker installs the pin-store backed pin checker. Nil-safe: callers
// (and tests) may pass nil, in which case the metadata layer falls back to
// "no pinned files" — same behavior as before QA-30.
//
// The checker arrives after Open, so pinned files that Open left in SQLite are
// brought into RAM here. Its paths are mirror paths (MirrorPins).
//
// Concurrency (QA-30 code review HIGH-1): takes s.mu.Lock so we don't race
// with concurrent readers. The bridge wires this on the start path which
// runs after RedisClient.Start has already launched its reconcile goroutine,
// so the very first sync tick can otherwise interleave with this write.
func (s *Store) SetPinChecker(pc PinChecker) {
	s.mu.Lock()
	s.pinChecker = pc
	s.mu.Unlock()
	s.recallPinned()
}

// SetSpoolStore wires the sibling SpoolStore (over the SAME *sql.DB) that
// BatchDrainComplete uses to serialize its batched spool_entries mark-done on
// SpoolStore.writeMu (QA-37). Call once, on the start path, BEFORE the drainer
// can flush a batch — the bridge wires it in nfs.JuiceMountHandler.SetSpool
// alongside SetOnBatchDrainComplete. Idempotent; read-only afterwards, so no
// lock is needed (matches the one-shot SetOnBatchDrainComplete wiring).
func (s *Store) SetSpoolStore(ss *SpoolStore) {
	if ss != nil {
		if ss.db != s.db || (!ss.owner.CompareAndSwap(nil, s) && ss.owner.Load() != s) {
			panic("metadata: spool store must belong to exactly one mirror store and database")
		}
	}
	s.spoolStore = ss
}

// SetOnSubtreeRenamed registers the hook RenameSubtree fires when a directory
// rename re-parents a subtree.
//
// WHY (serving-path data integrity, 2026-07-28): the NFS layer pools open FUSE
// fds keyed by PATH ALONE. A directory rename moves every descendant in one
// syscall, so every descendant's pooled fd instantly refers to the previous
// inode behind that name — a later read of `dir/clip.mov` can be served the
// pre-rename file's bytes, and a later in-place write can land inside it.
// metadata/ must not import nfs/ (and holds no reference to the FDPool), so
// the invalidation is injected as a function hook set once at startup, the
// same idiom as SetClassSignals (keyspace.go) and lstatFnPtr (redis.go).
//
// The hook is handed the two DIRECTORY paths, not the descendant list, on
// purpose: the consumer invalidates off the POOL's own key set, which stays
// correct for descendants the mirror has evicted or never knew about.
//
// Nil-safe; may be called with nil to detach. Concurrency: guarded by s.mu
// because the bridge wires it on the start path while reconcile goroutines may
// already be running.
func (s *Store) SetOnSubtreeRenamed(fn func(oldDir, newDir string)) {
	s.mu.Lock()
	s.onSubtreeRenamed = fn
	s.mu.Unlock()
}

// SetOnDrainUploaded registers a callback fired outside s.mu after completeDrains
// commits an upload with an exact server date.
func (s *Store) SetOnDrainUploaded(fn func(path string, row *Entry, sha256 []byte, ctimeNs int64)) {
	s.mu.Lock()
	s.onDrainUploaded = fn
	s.mu.Unlock()
}

// fireSubtreeRenamed invokes the registered hook (if any) OUTSIDE s.mu — the
// consumer takes its own locks (the FDPool mutex) and must never be called
// with the store's write lock held.
func (s *Store) fireSubtreeRenamed(oldDir, newDir string) {
	s.mu.RLock()
	fn := s.onSubtreeRenamed
	s.mu.RUnlock()
	if fn != nil {
		fn(oldDir, newDir)
	}
}

// SetOnPathInvalidated registers the hook the REMOTE-event apply path fires when
// a peer's delete or rename changes what lives at a path.
//
// WHY (serving-path data integrity, 2026-07-28): the local RPC paths
// (juiceFS.Rename / juiceFS.Remove) drop their pooled FUSE fds directly, but the
// remote-apply path only ever touched the MIRROR — so in this explicitly
// multi-writer product (the farm, ClipLogger, a second Mac) the sequence
//
//	read X.mov here (fd pooled) → a PEER deletes X.mov → the mirror entry drops
//	→ someone recreates X.mov and it re-mirrors → OpenFile takes the `e != nil`
//	branch → fdPool.Get hands back the fd to the DELETED inode
//
// is C1/C3 with a remote actor: wrong bytes served, no error at any layer.
// metadata/ must not import nfs/, so the invalidation is injected as a function
// hook, exactly like SetOnSubtreeRenamed above.
//
// isDir selects the consumer's scope (a directory needs its whole pooled subtree
// dropped, a file only its own two slots). Nil-safe; may be called with nil to
// detach. Guarded by s.mu — the bridge wires it on the start path while the
// subscribe goroutine may already be running.
func (s *Store) SetOnPathInvalidated(fn func(path string, isDir bool)) {
	s.mu.Lock()
	s.onPathInvalidated = fn
	s.mu.Unlock()
}

// NotifyPathInvalidated announces that something OUTSIDE this process changed
// what lives at `path`, and invokes the registered hook (if any) OUTSIDE s.mu —
// the consumer takes its own locks (the FDPool mutex), so it must never be
// called with the store's write lock held. Same discipline as
// fireSubtreeRenamed; exported for the same reason RenameSubtree is, so the
// announcement has a public trigger the consumer side can be tested against.
// Nil-safe on an unwired hook; ignores an empty path.
func (s *Store) NotifyPathInvalidated(p string, isDir bool) {
	if p == "" {
		return
	}
	s.mu.RLock()
	fn := s.onPathInvalidated
	s.mu.RUnlock()
	if fn != nil {
		fn(p, isDir)
	}
}

// SetOnContentInvalidated registers the byte-cache invalidation hook. Unlike
// SetOnPathInvalidated, this is intentionally fired for create/update too: a
// same-inode overwrite changes JuiceFS slice IDs without making a pooled FUSE
// descriptor stale.
func (s *Store) SetOnContentInvalidated(fn func(path string, isDir bool)) {
	s.mu.Lock()
	s.onContentInvalidated = fn
	s.mu.Unlock()
}

// SetOnScanContentInvalidated registers the non-reentrant byte-cache hook for
// conditionally admitted SCAN and scoped-prune mutations. The old inode is
// captured before the mirror row changes, so the consumer needs no Store lookup.
func (s *Store) SetOnScanContentInvalidated(fn func(path string, oldInode uint64)) {
	s.mu.Lock()
	s.onScanContentInvalidated = fn
	s.mu.Unlock()
}

// SetOnFreshSize registers a hook for each file row that a SCAN, a folder
// reconcile or the attribute push publishes, called just before the row shows.
// proven: the row was read after this client's last change of the name (the
// SCAN's epoch, or the row's version: Entry.proven). For another row the hook
// can ask to read the file again. It must not call into Store.
func (s *Store) SetOnFreshSize(fn func(path string, size int64, proven bool) (again bool)) {
	s.mu.Lock()
	s.onFreshSize = fn
	s.mu.Unlock()
}

// confirmSize tells the hook that Redis has e's size, for a read that changes
// nothing. e is the row as it was before the read.
func (s *Store) confirmSize(e *Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if at := s.pathCache[e.Path]; s.onFreshSize != nil && at != nil && at.Version == e.Version && at.Size == e.Size {
		s.onFreshSize(e.Path, e.Size, true)
	}
}

// NotifyContentInvalidated invokes the byte-cache hook outside s.mu. Callers
// must fire it before replacing/removing the mirror row so the consumer can
// resolve the previous inode and invalidate its cached chunk mappings.
func (s *Store) NotifyContentInvalidated(p string, isDir bool) {
	if p == "" {
		return
	}
	s.mu.RLock()
	fn := s.onContentInvalidated
	s.mu.RUnlock()
	if fn != nil {
		fn(p, isDir)
	}
}

// SetOnContentChanged registers the hook for a juicemount:metadata
// create/update that changes an existing file row. Unlike the content
// invalidation hook it skips this client's own echoes (see
// RedisClient.applyEvent), so a consumer may do work there that an echo of
// every drain must not cost (the NFS layer's peer-edit refresh).
func (s *Store) SetOnContentChanged(fn func(path string, oldInode uint64)) {
	s.mu.Lock()
	s.onContentChanged = fn
	s.mu.Unlock()
}

// NotifyContentChanged invokes the content-changed hook outside s.mu.
func (s *Store) NotifyContentChanged(p string, oldInode uint64) {
	if p == "" || oldInode == 0 {
		return
	}
	s.mu.RLock()
	fn := s.onContentChanged
	s.mu.RUnlock()
	if fn != nil {
		fn(p, oldInode)
	}
}

// SetOnContentReset registers the coarse byte-cache reset hook used when a
// reconciliation can cover changes whose individual pub/sub events were lost.
func (s *Store) SetOnContentReset(fn func()) {
	s.mu.Lock()
	s.onContentReset = fn
	s.mu.Unlock()
}

// NotifyContentReset drops all derived byte mappings through the registered
// consumer hook. It is nil-safe and, like the targeted hook, runs outside s.mu.
func (s *Store) NotifyContentReset() {
	s.mu.RLock()
	fn := s.onContentReset
	s.mu.RUnlock()
	if fn != nil {
		fn()
	}
}

// pinnedSetLocked returns the current pinned-path set under s.mu (caller
// already holds the lock, e.g. evictOldest). Returns nil + error to caller
// on DB failure; the caller MUST fail-safe (skip eviction this cycle).
func (s *Store) pinnedSetLocked() (map[string]struct{}, error) {
	pc := s.pinChecker
	if pc == nil {
		return map[string]struct{}{}, nil
	}
	return pc.PinnedPaths()
}

// pinnedSetPublic is the lock-free entry for in-package callers
// (RedisClient.syncMetadata) that do NOT already hold s.mu. Takes RLock to
// snapshot the pinChecker pointer safely, then queries outside the lock to
// avoid holding s.mu across a SQL call. Returns nil + error on failure;
// callers MUST fail-safe.
func (s *Store) pinnedSetPublic() (map[string]struct{}, error) {
	s.mu.RLock()
	pc := s.pinChecker
	s.mu.RUnlock()
	if pc == nil {
		return map[string]struct{}{}, nil
	}
	return pc.PinnedPaths()
}

// isPinned returns true if `p` is in the pinned-set map. Tiny helper to
// keep eviction/prune call sites readable.
func isPinned(set map[string]struct{}, p string) bool {
	_, ok := set[p]
	return ok
}

// Open creates or opens a SQLite metadata database at the given path.
// Use ":memory:" for an in-memory database (tests).
func Open(dbPath string) (*Store, error) {
	return OpenWithMaxCacheSize(dbPath, DefaultMaxCacheSize)
}

// OpenWithMaxCacheSize creates or opens a SQLite metadata database with a
// configurable maximum cache size. When the in-memory caches exceed this
// limit, the oldest entries (by mtime) are evicted.
func OpenWithMaxCacheSize(dbPath string, maxCacheSize int) (*Store, error) {
	fileLock, canonicalPath, err := acquireStoreFileLock(dbPath)
	if err != nil {
		return nil, err
	}
	keepFileLock := false
	defer func() {
		if !keepFileLock && fileLock != nil {
			_ = fileLock.Close()
		}
	}()
	if canonicalPath != "" {
		dbPath = canonicalPath
		if err := recoverInterruptedArchiveUnderLock(canonicalPath); err != nil {
			return nil, fmt.Errorf("recover interrupted metadata archive: %w", err)
		}
	}

	// For in-memory databases with multiple connections, use shared cache
	// so all connections see the same database.
	dsn := dbPath
	if dbPath == ":memory:" {
		dsn = "file::memory:?mode=memory&cache=shared"
	}

	// busy_timeout MUST be a DSN pragma, not an Exec'd one. Pragmas set via
	// db.Exec(pragmas) apply only to the single pooled connection that ran
	// them; with SetMaxOpenConns(8) the other connections lack busy_timeout.
	// The entries store hides this because its own writeMu serializes all its
	// writes (never two concurrent writers). But metadata.SpoolStore holds an
	// INDEPENDENT write mutex over this same DB, so a spool write and an
	// entries write can land on two different pooled connections at once — and
	// a connection without busy_timeout returns SQLITE_BUSY immediately
	// instead of waiting. modernc applies a DSN _pragma to EVERY connection it
	// opens, which is exactly what cross-store write safety needs (surfaced by
	// the spool concurrent-drain integration test, 2026-05-29).
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	dsn += sep + "_pragma=busy_timeout(30000)"

	// Lever 0 (JM_SQLITE_SYNC_NORMAL_ALL): pin synchronous=NORMAL across EVERY
	// pooled connection via a DSN _pragma, for the SAME per-connection reason as
	// busy_timeout above. `synchronous` is a per-CONNECTION setting, so the
	// `PRAGMA synchronous = NORMAL` inside `pragmas` (run via db.Exec below)
	// only takes on the ONE pooled connection that happened to execute it; with
	// SetMaxOpenConns(8) the other 7 fall back to SQLite's default synchronous=
	// FULL. Under write load, commits fan out across all 8 connections, so most
	// commits pay FULL-mode's extra fsync + directory sync — a large slice of
	// the profiled 22% (*Tx).Commit cost. Appending &_pragma=synchronous(1)
	// (1 == NORMAL) makes modernc apply NORMAL to every connection it opens, so
	// all 8 match the app's ALREADY-INTENDED durability level (NORMAL under WAL,
	// declared in `pragmas`) instead of 7 silently running STRICTER FULL. This
	// does NOT weaken durability below intent, and journal_mode (a DB-header
	// setting, correctly Exec-once) is untouched. Default OFF for a clean A/B:
	// flag-off == today's behavior (NORMAL on 1 conn, FULL on 7); flag-on ==
	// NORMAL on all 8. The db.Exec(pragmas) below is kept as-is (harmless).
	if syncNormalAllEnabled() {
		dsn += "&_pragma=synchronous(1)"
	}

	// _txlock=immediate: every transaction takes SQLite's write lock at
	// Begin() instead of upgrading at the first write statement. A DEFERRED
	// tx that SELECTs and then UPDATEs can hit SQLITE_BUSY *immediately* on
	// the upgrade — busy_timeout does NOT apply to a snapshot-stale upgrade
	// (waiting would deadlock), so under concurrent writers the tx fails no
	// matter how long the timeout is. Observed live (2026-06-09): rsync's
	// temp-file rename → MigrateForRename's SELECT-then-UPDATE tx raced a
	// drain-completion metadata write → BUSY → rename RPC failed → rsync
	// aborted with EIO. Every Begin() in this codebase is a write batch
	// (BulkInsert, prune, spool migration — reads use direct queries), so
	// immediate costs nothing and makes Begin() serialize under the 30s
	// busy_timeout, where contention belongs.
	dsn += "&_txlock=immediate"

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}

	db.SetMaxOpenConns(8)

	if _, err := db.Exec(pragmas); err != nil {
		db.Close()
		return nil, fmt.Errorf("set pragmas: %w", err)
	}

	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create schema: %w", err)
	}

	if _, err := db.Exec(metaSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create meta schema: %w", err)
	}
	if _, err := db.Exec(onlineMutationSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create online mutation schema: %w", err)
	}
	if _, err := db.Exec(preparedCreateSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create prepared create schema: %w", err)
	}
	if _, err := db.Exec(exclusiveCreateSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create exclusive create schema: %w", err)
	}
	// A process that died during one CREATE leaves its name reserved. No client
	// was told that the file exists, and the reservation would refuse every
	// later row for the name, so it ends here. If the file did reach the
	// server, the next listing shows it. A write that was interrupted in the
	// same way stays in online_mutations until the server copy can be read
	// (SettleOnlineMutations). Neither may refuse the volume.
	if err := retirePreparedCreates(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("retire prepared creates at open: %w", err)
	}
	if err := initIncarnationSchema(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("initialize mirror incarnations: %w", err)
	}
	if _, err := db.Exec(nfsReportedSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create nfs mtime overlay schema: %w", err)
	}

	// Capture this before CREATE IF NOT EXISTS. A database upgraded from a
	// pre-FTS build may already contain entries but no index; the epoch alone
	// cannot be trusted if the virtual table itself had to be created now.
	var ftsTableExisted int
	if err := db.QueryRow(`SELECT EXISTS(
		SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'entries_fts'
	)`).Scan(&ftsTableExisted); err != nil {
		db.Close()
		return nil, fmt.Errorf("detect existing FTS schema: %w", err)
	}

	if _, err := db.Exec(ftsSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create FTS schema: %w", err)
	}

	// fts_pending is additive (CREATE IF NOT EXISTS) so it lands on existing
	// mirror DBs at open. Always created (harmless when the deferral flag is
	// off — it just stays empty) so toggling JM_FTS_DEFER never needs a schema
	// migration and a crash under the flag leaves a table the next boot can read.
	if _, err := db.Exec(ftsPendingSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create FTS pending schema: %w", err)
	}

	// prune_ladder (#10, task #73 second half) is additive the same way, so it
	// lands on existing mirror DBs at open. Always created — harmless when
	// JM_PRUNE_LADDER_DURABLE=0 (it just stays empty/stale and is never read),
	// so toggling the kill switch never needs a schema migration.
	if _, err := db.Exec(pruneLadderSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create prune ladder schema: %w", err)
	}
	if _, err := db.Exec(dirListingSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create dir listing schema: %w", err)
	}

	// Drop legacy triggers (FTS is maintained manually for performance)
	if _, err := db.Exec(dropFTSTriggers); err != nil {
		db.Close()
		return nil, fmt.Errorf("drop FTS triggers: %w", err)
	}

	// Task #78 one-time mirror GC: drop internal-namespace rows (.trash/,
	// .juicemount/) that pre-fix keyspace-push builds mirrored into SQLite.
	// The full SCAN can never return these paths (see scanFilteredPath), so
	// they were permanently absent from every SCAN diff and cycled in the
	// pruneAbsent ladder forever (~112k pending_prune floor). Runs HERE —
	// after the schema and before rebuildCaches. gcInternalNamespaces deletes
	// the FTS epoch in the SAME transaction as any bare entries delete, so Open
	// must rebuild the index before it can declare it current again. That makes
	// interruption between cleanup and rebuild crash-safe.
	// `._` rows are deliberately NOT touched. Kill switch: JM_MIRROR_NS_GC=0
	// (see docs/TUNING/REVERT_LOG.md).
	if os.Getenv("JM_MIRROR_NS_GC") != "0" {
		if n, gcErr := gcInternalNamespaces(db); gcErr != nil {
			// Fail-open: a GC error must not block boot/mount. The rows it
			// would have removed are inert now that the push filter and the
			// pruneAbsent exclusion are in place.
			log.Printf("metadata: internal-namespace GC failed (continuing): %v", gcErr)
		} else if n > 0 {
			log.Printf("metadata: internal-namespace GC removed %d mirror rows (.trash/ + .juicemount/)", n)
		}
	}

	if maxCacheSize <= 0 {
		maxCacheSize = DefaultMaxCacheSize
	}
	var ownerBytes [16]byte
	if _, err := rand.Read(ownerBytes[:]); err != nil {
		db.Close()
		return nil, fmt.Errorf("create metadata store owner ID: %w", err)
	}

	s := &Store{
		db:                 db,
		fileLock:           fileLock,
		pruneLadderOwnerID: hex.EncodeToString(ownerBytes[:]),
		inodeCache:         make(map[uint64]*Entry),
		savedOver:          make(map[uint64]string),
		pathCache:          make(map[string]*Entry),
		preparedCreates:    make(map[string]PreparedCreate),
		childrenIdx:        make(map[string]map[string]*Entry),
		dirVisibilityMtime: map[string]time.Time{
			".": time.Now(),
		},
		maxCacheSize:     maxCacheSize,
		syntheticHandles: make(map[uint64]string),
		serve:            &serveStmts{},
		ftsDefer:         ftsDeferEnabled(),
		subtreeOn:        subtreeSizesEnabled(),
	}
	if dbPath != ":memory:" {
		s.logPath = dbPath + "-wal"
	}
	// Allocate the subtree-aggregate maps only when the gate is on: flag-off
	// leaves them nil and untouched forever (every maintenance helper checks
	// subtreeOn first), so the off path is byte-identical to pre-feature
	// behavior. rebuildCaches below recomputes them from the loaded mirror.
	if s.subtreeOn {
		s.subtreeBytes = make(map[string]int64)
		s.subtreeFiles = make(map[string]int64)
	}
	s.own.init()
	if err := s.loadWaitingAttrs(); err != nil {
		db.Close()
		return nil, fmt.Errorf("load the rights and dates that wait: %w", err)
	}
	if err := s.loadNFSOverlays(); err != nil {
		db.Close()
		return nil, fmt.Errorf("load nfs mtime overlays: %w", err)
	}
	if s.fileLock != nil {
		if err := s.recoverOwnedPruneLadderCandidates(); err != nil {
			db.Close()
			return nil, fmt.Errorf("recover owned prune ladder candidates: %w", err)
		}
	}

	// Item 2: log the serve substrate ONCE per boot (RAM shadow vs SQLite-WAL)
	// so a live A/B run (JM_SERVE_FROM_SQLITE=0 vs =1 on the same binary) is
	// attributable in the logs. Not per-RPC.
	logServeSubstrate()

	if err := s.rebuildCaches(); err != nil {
		db.Close()
		return nil, fmt.Errorf("rebuild caches: %w", err)
	}
	if err := s.loadFileIdentities(); err != nil {
		db.Close()
		return nil, fmt.Errorf("load file identities: %w", err)
	}
	s.openedAt = time.Now()

	// Do not unconditionally rebuild FTS on every app launch. Every ordinary
	// Insert/Delete/BulkInsert changes `entries` and its external-content FTS
	// state in the SAME SQLite transaction, so a clean steady-state database is
	// already crash-atomic. Rebuilding 383K live rows was measured at 10.4s and
	// sat directly between a ready FUSE mount and Finder's NFS mount.
	//
	// A durable fts_pending row is the exceptional state that DOES require the
	// crash-recovery backstop; preserve the previous full-rebuild behavior for
	// that case. JM_FTS_REBUILD_ON_BOOT=1 remains an explicit repair lever. A
	// genuinely empty/new database stays uninitialized so its first large sync
	// still gets the efficient one-shot bulk build instead of hundreds of
	// thousands of per-row FTS inserts.
	var entryCount, pendingFTS int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM entries`).Scan(&entryCount); err != nil {
		db.Close()
		return nil, fmt.Errorf("count entries for FTS init: %w", err)
	}
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM fts_pending`).Scan(&pendingFTS); err != nil {
		db.Close()
		return nil, fmt.Errorf("count pending FTS at open: %w", err)
	}
	var persistedFTSEpoch string
	ftsEpochErr := s.db.QueryRow(`SELECT value FROM store_meta WHERE key = ?`, ftsIndexEpochKey).Scan(&persistedFTSEpoch)
	if ftsEpochErr != nil && ftsEpochErr != sql.ErrNoRows {
		db.Close()
		return nil, fmt.Errorf("read FTS index epoch: %w", ftsEpochErr)
	}
	forcedFTSRebuild := os.Getenv("JM_FTS_REBUILD_ON_BOOT") == "1"
	// A present non-current value is an explicit dirty marker and must rebuild
	// even when cleanup removed the final entry (stale FTS tokens can otherwise
	// survive in an externally-backed index). A wholly new empty DB has neither
	// rows nor a marker and correctly defers its first build.
	ftsEpochPresent := ftsEpochErr == nil
	migrationFTSRebuild := (entryCount > 0 && (ftsTableExisted == 0 || !ftsEpochPresent)) ||
		(ftsEpochPresent && persistedFTSEpoch != ftsIndexEpoch)
	if pendingFTS > 0 || forcedFTSRebuild || migrationFTSRebuild {
		if err := s.RebuildFTS(); err != nil {
			db.Close()
			return nil, fmt.Errorf("rebuild FTS: %w", err)
		}
		log.Printf("metadata: FTS boot rebuild complete (entries=%d pending_before=%d migration=%t forced=%t)",
			entryCount, pendingFTS, migrationFTSRebuild, forcedFTSRebuild)
	}
	if entryCount > 0 {
		// Existing FTS is transactionally current, or the recovery rebuild above
		// just made it so. Large post-open reconciles must remain incremental.
		s.ftsInitialized.Store(true)
		if pendingFTS == 0 && !migrationFTSRebuild && !forcedFTSRebuild {
			log.Printf("metadata: FTS boot rebuild skipped (transactionally current, entries=%d)", entryCount)
		}
	}

	// Start the background FTS compactor only when the deferral flag is on. It
	// drains fts_pending off the write path. Flag-off: no goroutine, fts_pending
	// stays empty, behavior is byte-identical to today's synchronous FTS.
	if s.ftsDefer {
		s.ftsStop = make(chan struct{})
		s.ftsCompactorDone = make(chan struct{})
		s.ftsWake = make(chan struct{}, 1)
		go s.ftsCompactorLoop()
	}
	s.pruneLadderGCStop = make(chan struct{})
	s.pruneLadderGCDone = make(chan struct{})
	s.pruneLadderGCWake = make(chan struct{}, 1)
	go s.pruneLadderGCWorker()
	s.wakePruneLadderGC()
	if err := s.loadExclusiveCreates(); err != nil {
		_ = s.Close()
		return nil, fmt.Errorf("load exclusive creates: %w", err)
	}

	keepFileLock = true
	return s, nil
}

// gcInternalNamespaces is the task-#78 one-time mirror GC (see the call site
// in OpenWithMaxCacheSize for the full rationale and the safety argument for
// bare DELETEs here). Batched via a rowid subquery — DELETE ... LIMIT needs a
// non-default SQLite compile flag — so a ~112k-row backlog is removed in
// bounded transactions instead of one giant journal spike. Returns the total
// number of rows removed.
func gcInternalNamespaces(db *sql.DB) (int64, error) {
	// Namespaces MUST mirror scanFilteredPath (the single source of truth).
	// Children only ('ns/*'): the bare ".trash"/".juicemount" dir rows are
	// left alone — they are cheap, FUSE-visible directories, and the
	// scanFilteredDescendant split keeps their descendants off the ladder
	// while the bare rows stay prunable via the normal FUSE-verified paths.
	//
	// GLOB, not LIKE (batch-3 adversarial review #3): SQLite LIKE is
	// ASCII-case-INSENSITIVE by default (no case_sensitive_like pragma is
	// set), so LIKE '.trash/%' also matched a root-level USER directory named
	// '.Trash' (e.g. a macOS home-dir backup copied to the volume root) — a
	// real, SCAN-visible namespace that scanFilteredPath does NOT filter —
	// and deleted its mirror rows at EVERY open (delete-at-boot /
	// re-add-at-first-SCAN cycle; invisible offline until the next online
	// SCAN). GLOB is ASCII-case-sensitive and treats '.'/'/' literally, so it
	// matches the predicate's exact byte semantics. PRAGMA case_sensitive_like
	// was rejected: db.Exec pragmas bind to a single pooled connection (see
	// the pragmas note above) and it would silently change the other LIKE
	// query in this file.
	const batch = `DELETE FROM entries WHERE rowid IN (
		SELECT rowid FROM entries
		WHERE path GLOB '.trash/*' OR path GLOB '.juicemount/*'
		LIMIT 5000)`
	var total int64
	for {
		tx, err := db.Begin()
		if err != nil {
			return total, err
		}
		res, err := tx.Exec(batch)
		if err != nil {
			tx.Rollback()
			return total, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			tx.Rollback()
			return total, err
		}
		if n > 0 {
			// The deletes above deliberately bypass per-row external-content
			// FTS maintenance. Invalidate the epoch atomically with the rows so
			// a crash before Open's rebuild cannot make a stale index look clean.
			if _, err := tx.Exec(
				`INSERT INTO store_meta (key, value) VALUES (?, ?)
				 ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
				ftsIndexEpochKey, ftsIndexDirty,
			); err != nil {
				tx.Rollback()
				return total, err
			}
		}
		if err := tx.Commit(); err != nil {
			return total, err
		}
		total += n
		if n == 0 {
			return total, nil
		}
	}
}

// Close closes the database connection.
func (s *Store) Close() error {
	dropOverlaysOf(s)
	if s.pruneLadderGCStop != nil {
		s.pruneLadderGCStopOnce.Do(func() { close(s.pruneLadderGCStop) })
		<-s.pruneLadderGCDone
	}
	// Stop the FTS compactor (if running) and wait for it to exit BEFORE
	// closing the DB, so it can never touch a closed *sql.DB. Idempotent via
	// ftsStopOnce so a double Close (or Close after a flag-off Open) is safe.
	if s.ftsStop != nil {
		s.ftsStopOnce.Do(func() { close(s.ftsStop) })
		<-s.ftsCompactorDone
	}
	s.mu.Lock()
	if s.shadowSweep != nil {
		s.shadowSweep.stop()
		s.shadowSweep = nil
	}
	s.mu.Unlock()
	s.stopExclusiveCreates()
	if err := s.db.Close(); err != nil {
		return err
	}
	s.logRun.Lock()
	if s.logFile != nil {
		_ = s.logFile.Close()
		s.logFile = nil
	}
	s.logRun.Unlock()
	if s.fileLock != nil {
		return s.fileLock.Close()
	}
	return nil
}

// DB returns the underlying *sql.DB. Exposed so peer subsystems can
// register their own schemas alongside `entries` and share the same
// connection pool + WAL — currently used by metadata.InitSpoolSchema +
// metadata.NewSpoolStore for the Option-2 spool architecture, which
// puts its `spool_entries` table in the same database file as the
// entries cache.
func (s *Store) DB() *sql.DB { return s.db }

// Insert adds or replaces an entry in the store.
func (s *Store) Insert(e *Entry) error {
	if !e.Version.IsZero() {
		_, err := s.PublishExpected(e.Version, e)
		return err
	}
	// Streamed partials must never enter the mirror — see InsertToCache.
	if StreamPartialName(e.Name) {
		return nil
	}
	// Serialize the durable write and the cache publication as one ordered
	// operation. NFS create paths intentionally publish the same *Entry to the
	// RAM cache first, then persist it asynchronously; a concurrent WRITE close
	// can therefore call UpdateSize while this goroutine is still starting.
	//
	// Snapshot only the durable fields while holding s.mu. The NFS GETATTR fast
	// path owns an independent atomic cache and does not participate in SQLite
	// persistence.
	// Holding writeMu before the snapshot gives Insert and UpdateSize a single
	// total order, so an old CREATE snapshot can never replace a later size bump
	// in SQLite or pathCache.
	s.writeMu.Lock()
	err := s.insertWriteLocked(e)
	s.writeMu.Unlock()
	if err != nil {
		return err
	}

	// Nudge the compactor so a just-created file becomes searchable promptly
	// (within a compact batch) rather than only on the next ticker. No-op when
	// the flag is off (ftsWake is nil). Non-blocking / coalesced.
	s.wakeFTSCompactor()

	return nil
}

// insertWriteLocked is Insert's durable write and RAM publication. The caller
// holds writeMu (InsertFromFeed checks foreground ownership inside it).
func (s *Store) insertWriteLocked(e *Entry) error {
	return s.insertWriteLockedWithIdentities(e, nil)
}

func (s *Store) insertWriteLockedWithIdentities(e *Entry, idChanges []identityChange) error {
	s.mu.RLock()
	persisted := &Entry{
		Path:           e.Path,
		Name:           e.Name,
		ParentPath:     e.ParentPath,
		IsDir:          e.IsDir,
		Size:           e.Size,
		Mtime:          e.Mtime,
		MtimeNsecKnown: e.MtimeNsecKnown,
		Ctime:          e.Ctime,
		Inode:          e.Inode,
		Mode:           e.Mode,
		LocalOnly:      e.LocalOnly,
	}
	persisted.prepareGetAttrCache()
	s.mu.RUnlock()
	e = persisted
	// entries + external-content FTS updated atomically so search stays in sync
	// without a periodic full rebuild (QA-40). The inode int64 cast for
	// modernc.org/sqlite (rejects uint64 with the high bit set) is inside
	// ftsExternalUpsert.
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("insert begin %q: %w", e.Path, err)
	}
	if err := ftsExternalUpsert(tx, e, s.ftsDefer); err != nil {
		tx.Rollback()
		return fmt.Errorf("insert %q: %w", e.Path, err)
	}
	if err := loadEntryVersion(tx, e); err != nil {
		tx.Rollback()
		return err
	}
	nextIDCount, err := s.persistAndMaybePruneFileIdentitiesTx(tx, idChanges)
	if err != nil {
		tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("insert commit %q: %w", e.Path, err)
	}
	if len(idChanges) > 0 {
		s.fileIdentitiesCount = nextIDCount
	}

	s.mu.Lock()
	s.publishEntryLocked(e)
	if !e.IsDir && !e.LocalOnly {
		s.noteFeedTouchLocked(e.Inode)
	}
	s.mu.Unlock()
	return nil
}

// feedTouches tracks monotonic per-inode sequences of non-local mirror updates
// (feed events, attr pushes, directory reconciles, scans) so late renames can
// tell whether any external update touched an inode while server evidence was
// unprobed (for example during link doubt). Guarded by Store.mu.
const feedTouchesMax = 8192

type feedTouches struct {
	next   uint64
	minSeq uint64
	byIno  map[uint64]uint64
}

func (s *Store) noteFeedTouchLocked(inode uint64) {
	if inode <= 1 {
		return
	}
	ft := &s.feedTouches
	ft.next++
	if ft.byIno == nil {
		ft.byIno = make(map[uint64]uint64)
	}
	if len(ft.byIno) >= feedTouchesMax {
		// Evict conservatively: any entry not present after reset is treated as
		// touched at minSeq so callers comparing an older sequence see a touch.
		ft.minSeq = ft.next
		clear(ft.byIno)
	}
	ft.byIno[inode] = ft.next
	if mapped, ok := s.fileInodes.onVolume(inode); ok && mapped > 1 && mapped != inode {
		ft.byIno[mapped] = ft.next
	}
}

// FeedTouchSeq returns the monotonic feed-update sequence last recorded for
// inode (or its mapped volume inode). A change between two readings means a
// non-local mirror update touched this inode (or the table wrapped).
func (s *Store) FeedTouchSeq(inode uint64) uint64 {
	if inode <= 1 {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	seq := s.feedTouches.minSeq
	if v := s.feedTouches.byIno[inode]; v > seq {
		seq = v
	}
	if mapped, ok := s.fileInodes.onVolume(inode); ok && mapped > 1 && mapped != inode {
		if v := s.feedTouches.byIno[mapped]; v > seq {
			seq = v
		}
	}
	return seq
}

// Delete removes an entry by path.
func (s *Store) Delete(entryPath string) error {
	s.writeMu.Lock()
	s.mu.RLock()
	e := s.pathCache[entryPath]
	s.mu.RUnlock()
	tx, err := s.db.Begin()
	if err != nil {
		s.writeMu.Unlock()
		return fmt.Errorf("delete begin %q: %w", entryPath, err)
	}
	// Read rowid+name+path first so we can remove the external-content FTS
	// tokens after the row is gone (QA-40).
	var oldRowid int64
	var oldName, oldPath string
	hadOld := false
	switch scanErr := tx.QueryRow(`SELECT rowid, name, path FROM entries WHERE path = ?`, entryPath).Scan(&oldRowid, &oldName, &oldPath); scanErr {
	case nil:
		hadOld = true
	case sql.ErrNoRows:
		// nothing indexed for this path
	default:
		tx.Rollback()
		s.writeMu.Unlock()
		return fmt.Errorf("delete read %q: %w", entryPath, scanErr)
	}
	if _, err := tx.Exec(`DELETE FROM entries WHERE path = ?`, entryPath); err != nil {
		tx.Rollback()
		s.writeMu.Unlock()
		return fmt.Errorf("delete %q: %w", entryPath, err)
	}
	if hadOld {
		// Remove the old rowid's FTS state: the external-content 'delete' if it
		// was indexed, or just its pending marker if it was still deferred (a
		// bare 'delete' of never-inserted tokens would corrupt the FTS5 index).
		// Flag-off reduces to the original unconditional 'delete'.
		if err := ftsDeleteOldRowid(tx, oldRowid, oldName, oldPath, s.ftsDefer); err != nil {
			tx.Rollback()
			s.writeMu.Unlock()
			return fmt.Errorf("delete fts %q: %w", entryPath, err)
		}
	}
	if err := tx.Commit(); err != nil {
		s.writeMu.Unlock()
		return fmt.Errorf("delete commit %q: %w", entryPath, err)
	}
	s.mu.Lock()
	if e != nil {
		// QA-25 (2026-05-20): only drop the inode mapping if it still points
		// to THIS entry. A concurrent rename (juicefs preserves inode) may
		// have re-assigned inodeCache[e.Inode] to a new-path entry between
		// our RLock pre-fetch and now; dropping it would orphan that new
		// path and make every cached NFS handle for it go STALE.
		if cur, ok := s.inodeCache[e.Inode]; ok && cur == e {
			delete(s.inodeCache, e.Inode)
		}
		s.removeFromChildrenIdx(e)
		// QA-30 Layer B: park a shadow so FromHandle can recover if FUSE
		// later proves the file actually exists. Cheap; bounded TTL.
		s.shadowEvictedLocked(e)
	}
	delete(s.dirVisibilityMtime, entryPath)
	// INSTANT-NAV #2: subtract whatever entry is ACTUALLY leaving pathCache
	// NOW — re-fetched under this lock, not the pre-fetched e, which can be
	// stale if a concurrent Insert replaced the path since the RLock above.
	// The aggregates' invariant is anchored on pathCache contents.
	if cur, ok := s.pathCache[entryPath]; ok {
		s.subtreeRemoveLocked(cur)
	}
	delete(s.pathCache, entryPath)
	s.notePathDeletedLocked(entryPath)
	s.mu.Unlock()
	s.writeMu.Unlock()

	return nil
}

// InsertToCache adds an entry to the in-memory cache without touching SQLite.
// This makes the entry immediately visible to NFS LOOKUP/GETATTR while the
// SQLite write may be blocked by a concurrent BulkInsert transaction.
func (s *Store) InsertToCache(e *Entry) {
	// A versioned snapshot must publish through its CAS API. Cache-only
	// publication would expose changed fields without changing its token.
	if !e.Version.IsZero() {
		return
	}
	// Streamed partials must never enter the mirror. See StreamPartialName: an
	// in-flight streamed destination is a REAL, root-resolvable JuiceFS file, so
	// the SCAN returns it and keyspace push reports it — but it is a half-written
	// file whose name is the only thing marking it as not-yet-content. Mirrored,
	// it would list in Finder as real and publish its partial size as
	// authoritative. This is the single choke point that covers SCAN, push and
	// reconcile at once; readdir is mirror-served, so what never enters here can
	// never be served.
	if StreamPartialName(e.Name) {
		return
	}
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	s.mu.Lock()
	if s.preparedCreateConflictLocked(e.Path) {
		s.mu.Unlock()
		return
	}
	old := s.pathCache[e.Path]
	if old != nil {
		s.removeFromChildrenIdx(old)
		// QA-27: see Insert.
		s.evictPathOrphanLocked(old, e)
	}
	// QA-25: see Insert.
	s.evictInodeOrphanLocked(e)
	s.subtreeUpsertLocked(old, e) // INSTANT-NAV #2
	s.inodeCache[e.Inode] = e
	e.ObservedAt = time.Now().UnixNano()
	s.markCachePublicationLocked(e)
	s.pathCache[e.Path] = e
	s.addToChildrenIdx(e)
	s.noteDirMutatedLocked(parentKeyOf(e.Path))
	s.cacheGeneration++
	s.mu.Unlock()
}

// DeleteFromCache removes an entry from the in-memory cache without touching SQLite.
func (s *Store) DeleteFromCache(entryPath string) {
	s.deleteFromCache(entryPath, shadowEvicted)
}

// DeleteFromCacheForUnlink removes an entry from the live namespace and marks
// its bounded shadow as authoritatively unlinked. The distinction matters for
// an NFS handle retained across REMOVE: ordinary eviction may be recovered if
// the path still exists, while an unlink must never relist the old generation.
func (s *Store) DeleteFromCacheForUnlink(entryPath string) {
	s.deleteFromCache(entryPath, shadowUnlinked)
}

// shadowReason says why a row leaves the live namespace.
type shadowReason int

const (
	shadowEvicted  shadowReason = iota
	shadowUnlinked              // removed by this Mac (evictedShadow.Deleted)
	shadowLost                  // removed on the server (evictedShadow.Lost)
)

func (s *Store) deleteFromCache(entryPath string, why shadowReason) {
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	s.mu.Lock()
	if e, ok := s.pathCache[entryPath]; ok {
		// QA-25: see Delete.
		if cur, inodeOk := s.inodeCache[e.Inode]; inodeOk && cur == e {
			delete(s.inodeCache, e.Inode)
		}
		s.removeFromChildrenIdx(e)
		// QA-30 Layer B: shadow for possible recovery (see Delete).
		s.shadowEvictedLocked(e)
		switch why {
		case shadowUnlinked:
			rec := s.recentlyEvicted[e.Inode]
			rec.Deleted = true
			s.recentlyEvicted[e.Inode] = rec
		case shadowLost:
			s.markLostLocked(e)
		}
		s.subtreeRemoveLocked(e) // INSTANT-NAV #2
		delete(s.pathCache, entryPath)
	}
	delete(s.dirVisibilityMtime, entryPath)
	s.notePathDeletedLocked(entryPath)
	s.cacheGeneration++
	s.mu.Unlock()
}

// evictInodeOrphanLocked removes a stale path entry that owned `new.Inode`
// under a different path. Caller must hold s.mu.Lock(). This is the QA-25
// proactive-cleanup half: when a rename inserts a new path entry whose inode
// already maps to a stale old-path entry, sweep the old path out of
// pathCache + childrenIdx in the same critical section so callers never see
// the ghost. Pairs with the pointer-equality guard in Delete*.
func (s *Store) evictInodeOrphanLocked(new *Entry) {
	prev, ok := s.inodeCache[new.Inode]
	if !ok || prev == nil || prev.Path == new.Path {
		return
	}
	// The old handle of a displaced file points at the row that took its name
	// (evictPathOrphanLocked). That row is another file and stays: a teammate
	// renamed cut.prproj to cut_v1.prproj and saved a new cut.prproj.
	if prev.Inode != new.Inode {
		return
	}
	s.removeFromChildrenIdx(prev)
	// INSTANT-NAV #2: the delete below removes pathCache[prev.Path] — an
	// existence removal at a DIFFERENT path than new — so undo the aggregate
	// contribution of whatever object is ACTUALLY stored there (normally prev
	// itself; subtracting the stored object keeps the invariant exact even if
	// the two maps ever alias differently). See subtree_size.go.
	if cur, curOk := s.pathCache[prev.Path]; curOk {
		s.subtreeRemoveLocked(cur)
	}
	delete(s.pathCache, prev.Path)
	delete(s.dirVisibilityMtime, prev.Path)
	s.notePathDeletedLocked(prev.Path)
}

// evictPathOrphanLocked is the symmetric counterpart to
// evictInodeOrphanLocked. Addresses two related bugs:
//
//   - QA-27 (2026-05-21): when a path gets reused with a different inode
//     (Finder delete+recreate of `._xxx` AppleDouble sidecars during a
//     folder copy; JuiceFS assigns a fresh inode each cycle), the old
//     entry's inodeCache mapping was left orphaned. 3,806 leaked entries
//     observed in one Editor Resource Vault copy.
//
//   - QA-28 (2026-05-21): a naive "delete the orphan" fix to QA-27
//     caused error code 100070 (ESTALE) mid-copy. Reason: synthetic
//     inodes created by ToHandle's fallback are handed to the kernel
//     as NFS file handles BEFORE the metadata sync replaces them with
//     real juicefs inodes. Deleting the synthetic mapping when the
//     real one arrives broke every in-flight kernel-cached handle —
//     Finder surfaces this as "operation can't be completed (100070)".
//
// Resolution: REDIRECT the old inode's mapping to the new entry rather
// than deleting it. The kernel's cached handle still resolves to the
// correct logical file. pathCache stays clean (caller overwrites it
// with `new` in the next line). Cost: inodeCache may carry alias
// entries for displaced inodes; bounded by the rate of inode-change
// events on shared paths and far below the 500k cache limit in
// realistic use. Pressure eviction retires observed, unchanged aliases in bounded chunks,
// so aliases eventually drop after enough churn — at which point any kernel
// handles still pointing at them will get a fresh ESTALE and the
// client will re-LOOKUP, which is the correct NFSv3 protocol behavior.
//
// Caller must hold s.mu.Lock(). Called BEFORE the new entry is written
// to pathCache; `old` here is `pathCache[new.Path]` at call time.
func (s *Store) evictPathOrphanLocked(old, new *Entry) {
	if old == nil || old.Inode == new.Inode {
		return
	}
	// Redirect only if the old entry is still the authoritative owner of
	// its inode — otherwise another path has already taken over and we
	// shouldn't overwrite that mapping.
	if cur, ok := s.inodeCache[old.Inode]; ok && cur == old {
		s.inodeCache[old.Inode] = new
	}
}

// LookupByInode returns the entry with the given inode, or nil.
//
// SUBSTRATE SWITCH (serving-layer-decision.md §Item 2): when
// JM_SERVE_FROM_SQLITE=1 this queries SQLite-WAL directly via a prepared point
// lookup on idx_inode (no s.mu, WAL reader snapshots around a contending
// writer). Otherwise it reads the in-RAM inodeCache first. After bounded-cache
// eviction, a RAM miss falls back to SQLite because the durable mirror is still
// complete; JM_DURABLE_SERVE_FALLBACK=0 restores strict RAM-only misses.
func (s *Store) LookupByInode(inode uint64) *Entry {
	if !syntheticInode(inode) {
		if now, shown, born := s.supersededInodeOf(inode); now != inode {
			// When the file was born under a synthetic shown handle that still
			// has a live row (under shown or now), ShownInode hands out inode
			// itself for a distinct row sitting directly at inode (e.g. a refused
			// offline move restored to its original name). Resolve that row
			// directly so its own handle does not go STALE or misdirect.
			if born && shown != inode && (s.lookupByOneInode(shown) != nil || s.lookupByOneInode(now) != nil) {
				if e := s.lookupByOneInode(inode); e != nil {
					return e
				}
			}
			if e := s.lookupByOneInode(now); e != nil {
				return e
			}
			// inode was superseded by now, and now is gone. Only fall back to
			// a row still carrying inode if it is a pending/local save of ours,
			// never a stale downgrade row of a teammate's former version.
			if e := s.lookupByOneInode(inode); e != nil && (e.LocalOnly || s.saveKept(e.Path) || s.SavedOver(inode, e.Path)) {
				return e
			}
			return nil
		}
	}
	e := s.lookupByOneInode(inode)
	if e == nil {
		// The row left the cache, and what led there from the number that
		// programs know went with it (ShownInode).
		if now := s.volumeInodeOf(inode); now != inode {
			return s.lookupByOneInode(now)
		}
	}
	return e
}

func (s *Store) lookupByOneInode(inode uint64) *Entry {
	if serveFromSQLite() {
		return s.lookupByInodeSQLite(inode)
	}
	if e := s.lookupByInodeRAM(inode); e != nil || !s.cacheEvicted.Load() || !durableServeFallbackEnabled() {
		return e
	}
	return s.lookupByInodeSQLite(inode)
}

func (s *Store) lookupByInodeRAM(inode uint64) *Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e := s.inodeCache[inode]
	if e != nil && e.Inode != inode {
		// The handle of an earlier number of the file: from before the volume
		// gave it an inode, or from before our save made a new one. It leads where
		// the file's present number leads: to the present name, or to the row of
		// another file that took the name.
		if at := s.inodeCache[e.Inode]; at != nil && (at.Inode == e.Inode || at.Path == e.Path) {
			e = at
		}
		// Each new number takes over from the one before it only. After several saves
		// the first number, which programs still have, leads to a row of the past.
		if now, _ := s.fileInodes.onVolume(inode); now != inode && inode&localInode == 0 {
			if at := s.inodeCache[now]; at != nil && at.Inode == now && s.pathCache[at.Path] == at {
				e = at
			}
		}
	}
	if syntheticInode(inode) {
		if at := s.volumeRowLocked(inode, e); at != nil {
			e = at
		}
	}
	// A former number whose entry no name has any more leads nowhere: the entry keeps
	// the name that the file had when the number changed, and another file can have
	// that name by now.
	if e != nil && e.Inode != inode && s.pathCache[e.Path] != e {
		return nil
	}
	return e.snapshot()
}

// volumeRowLocked returns the row that has the volume's inode of the file with
// the local number inode, or nil. e is what the number leads to. Its row can
// still be at the name that a teammate renamed the file away from, or hold the
// file that took this name. A save that waits here keeps its own row, and the
// row of a save is never the one of the file that it replaces.
func (s *Store) volumeRowLocked(inode uint64, e *Entry) *Entry {
	now, known := s.fileInodes.onVolume(inode)
	if !known {
		return nil
	}
	at := s.inodeCache[now]
	if at == nil || at.Inode != now || s.pathCache[at.Path] != at {
		return nil
	}
	waits := func(row *Entry) bool { return row.LocalOnly || s.savePending(row.Path) }
	own := e != nil && e.Inode == inode && s.pathCache[e.Path] == e
	if own && waits(e) {
		return nil
	}
	if _, apart := s.fileInodes.apart[inode]; apart || own {
		// The volume's inode can be the handle of a save, or the first name of a
		// file with several: this number has its own row while that is listed, and
		// never becomes the save's.
		uploaded, _ := s.fileInodes.onVolume(at.Inode)
		if (apart && own) || waits(at) || uploaded != at.Inode || s.SavedOver(at.Inode, at.Path) {
			return nil
		}
	}
	return at
}

// LookupByPath returns the entry at the given path, or nil.
//
// SUBSTRATE SWITCH: see LookupByInode. SQLite path is a prepared PRIMARY-KEY
// point lookup on entries(path).
func (s *Store) LookupByPath(entryPath string) *Entry {
	if serveFromSQLite() {
		return s.lookupByPathSQLite(entryPath)
	}
	if e := s.lookupByPathRAM(entryPath); e != nil || !s.cacheEvicted.Load() || !durableServeFallbackEnabled() {
		return e
	}
	return s.lookupByPathSQLite(entryPath)
}

func (s *Store) lookupByPathRAM(entryPath string) *Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pathCache[entryPath].snapshot()
}

// CachedFileIdentity is a process-local observation of a resident durable file.
// It is not a backend revision or a token that can survive process restart.
type CachedFileIdentity struct {
	Path        string
	Inode       uint64
	Size        int64
	MtimeNS     int64
	Version     MirrorToken
	Publication uint64
}

// LookupCachedFileIdentity performs no SQL or filesystem I/O. Evicted,
// unversioned and locally provisional rows cannot authorize a content cache.
func (s *Store) LookupCachedFileIdentity(name string) (CachedFileIdentity, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e := s.pathCache[name]
	if e == nil || e.IsDir || e.LocalOnly || !e.MtimeNsecKnown || e.cacheIdentity == 0 || e.Version.Incarnation == "" || e.Version.Revision <= 0 ||
		s.SavedOver(e.Inode, e.Path) {
		return CachedFileIdentity{}, false
	}
	return CachedFileIdentity{e.Path, e.Inode, e.Size, e.Mtime.UnixNano(), e.Version, e.cacheIdentity}, true
}

func dirVisibilityKey(dirPath string) string {
	if dirPath == "" || dirPath == "/" {
		return "."
	}
	return dirPath
}

// NoteDirectoryChanged advances the local visibility generation for dirPath.
// It is intentionally memory-only: the canonical JuiceFS mtime remains the
// authority persisted in SQLite, while this overlay exists solely to make the
// loopback NFS client's directory/name caches notice a push-delivered child-set
// change. Nanosecond monotonicity handles multiple mutations in one filesystem
// mtime second without drifting the durable metadata or generating WAL traffic.
func (s *Store) NoteDirectoryChanged(dirPath string) {
	dirPath = dirVisibilityKey(dirPath)
	now := time.Now()

	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	s.mu.Lock()
	if e := s.pathCache[dirPath]; e != nil {
		if !now.After(e.Mtime) {
			now = e.Mtime.Add(time.Nanosecond)
		}
		if at, ct, waits := s.ShownDateWithChange(e.Inode); waits {
			if !now.After(ct) {
				now = ct.Add(time.Nanosecond)
			}
			if !now.After(at) {
				now = at.Add(time.Nanosecond)
			}
		}
		// A directory GETATTR body serialized before this event contains the old
		// mtime. Detach it so the next request serializes the visibility overlay.
		e.ResetGetAttrCache()
	}
	if previous := s.dirVisibilityMtime[dirPath]; !now.After(previous) {
		now = previous.Add(time.Nanosecond)
	}
	s.dirVisibilityMtime[dirPath] = now
	s.mu.Unlock()
}

// ClearDirectoryVisibilityMtime removes any memory-only visibility override for
// dirPath and detaches its cached GETATTR body so an explicit directory Chtimes
// is not shadowed by an earlier NoteDirectoryChanged.
func (s *Store) ClearDirectoryVisibilityMtime(dirPath string) {
	dirPath = dirVisibilityKey(dirPath)
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	s.mu.Lock()
	delete(s.dirVisibilityMtime, dirPath)
	if e := s.pathCache[dirPath]; e != nil {
		e.ResetGetAttrCache()
	}
	s.mu.Unlock()
}

// DirectoryVisibilityMtime returns the mtime the NFS adapter should expose for
// a directory: canonical metadata unless a newer push-driven visibility
// generation exists. It performs no I/O and is safe on the per-RPC hot path.
func (s *Store) DirectoryVisibilityMtime(dirPath string, canonical time.Time) time.Time {
	dirPath = dirVisibilityKey(dirPath)
	s.mu.RLock()
	visible := s.dirVisibilityMtime[dirPath]
	s.mu.RUnlock()
	if visible.After(canonical) {
		return visible
	}
	return canonical
}

// ListChildren returns all entries whose parent_path matches the given path.
//
// SUBSTRATE SWITCH: see LookupByInode. When JM_SERVE_FROM_SQLITE=1 the child
// set comes from SQLite-WAL via internally-paged ListChildrenPage on
// idx_parent_name (bounded scan, pooled scratch — never a single unbounded
// whole-dir scan); otherwise it reads the in-RAM childrenIdx (O(children))
// exactly as before. Both return (nil, nil) for an empty/unmirrored dir. The
// offline-empty branch (handler.go) and the online FUSE-fallback branch
// downstream are unchanged correctness gates: a SQLite ListChildren returning 0
// for a genuinely-empty dir behaves identically to the RAM map returning 0.
func (s *Store) ListChildren(parentPath string) ([]*Entry, error) {
	if serveFromSQLite() {
		return s.listChildrenSQLite(parentPath)
	}
	return s.listChildrenRAM(parentPath)
}

func (s *Store) listChildrenRAM(parentPath string) ([]*Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	children := s.childrenIdx[parentPath]
	if len(children) == 0 {
		return nil, nil
	}
	entries := make([]*Entry, 0, len(children))
	for _, e := range children {
		entries = append(entries, e.snapshot())
	}
	return entries, nil
}

// listAbsentChildren returns snapshot copies of children of parentPath whose
// Name is not in freshNames. In RAM mode this avoids snapshotting all N present
// children (e.g., 50,000 unchanged entries) when checking for deletions.
func (s *Store) listAbsentChildren(parentPath string, freshNames map[string]struct{}) ([]*Entry, error) {
	if serveFromSQLite() {
		all, err := s.listChildrenSQLite(parentPath)
		if err != nil {
			return nil, err
		}
		var absent []*Entry
		for _, ch := range all {
			if _, present := freshNames[ch.Name]; !present {
				absent = append(absent, ch)
			}
		}
		return absent, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	children := s.childrenIdx[parentPath]
	if len(children) == 0 {
		return nil, nil
	}
	var absent []*Entry
	for _, e := range children {
		if _, present := freshNames[e.Name]; !present {
			absent = append(absent, e.snapshot())
		}
	}
	return absent, nil
}

// DirChildCount returns the number of direct children currently indexed in RAM
// for dirInode (0 if unknown or serving without the RAM index). O(1), no I/O.
func (s *Store) DirChildCount(dirInode uint64) int {
	if s == nil || dirInode == 0 {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var parentPath string
	if dirInode == 1 {
		parentPath = "."
	} else {
		e := s.inodeCache[dirInode]
		if e == nil || !e.IsDir || e.Inode != dirInode {
			return 0
		}
		parentPath = e.Path
	}
	return len(s.childrenIdx[parentPath])
}

// childrenHeldElsewhere returns the subset of non-directory candidates whose
// volume inode is held by another path (a hard link, saved-over file, or
// remapped file identity) so reconcileDirOnce must still fetch their attrs.
// Checks the common RAM path under a single RLock to avoid O(N) lock churn on
// large directories.
func (s *Store) childrenHeldElsewhere(candidates []dirChild) []dirChild {
	if len(candidates) == 0 {
		return nil
	}
	evictedOrSQLite := s.cacheEvicted.Load() || serveFromSQLite()
	var held, needSlow []dirChild
	s.mu.RLock()
	for _, c := range candidates {
		if c.isDir || c.inode <= 1 || syntheticInode(c.inode) {
			continue
		}
		if now, _ := s.fileInodes.onVolume(c.inode); now != c.inode {
			held = append(held, c)
			continue
		}
		holder := s.inodeCache[c.inode]
		if holder == nil {
			if evictedOrSQLite {
				needSlow = append(needSlow, c)
			} else {
				held = append(held, c)
			}
			continue
		}
		if holder.Inode == c.inode && !holder.IsDir && holder.Path != c.childPath {
			held = append(held, c)
			continue
		}
		if evictedOrSQLite {
			needSlow = append(needSlow, c)
		}
	}
	s.mu.RUnlock()
	for _, c := range needSlow {
		if s.saveHolds(c.inode, c.childPath) {
			held = append(held, c)
		}
	}
	return held
}

// BulkInsert inserts entries in batches within transactions.
// batchSize controls how many entries per batch. Defaults to 500 if <= 0.
//
// Locking note: each batch is its own writeMu acquisition. This lets
// concurrent NFS write-back paths (UpdateSize, Insert, applyEvent) and
// pin-store writes get their turn between batches. Previously the entire
// multi-batch loop held writeMu — on a 131K-entry initial sync that meant
// ~seconds of blocked NFS writes, which the user perceived as a frozen
// mount during the "just started" window. With per-batch locking the
// worst-case block is one batch's worth of SQL exec (~ms).
//
// Cache + FTS rebuild done at the very end is left holding mu.Lock for the
// full iteration — that's an in-memory operation, no I/O, and it only
// blocks readers (NFS LOOKUP/GETATTR) not writers, so it's a different
// failure mode that's mitigated by the cache rebuild itself being fast.
func (s *Store) BulkInsert(entries []*Entry, batchSize int) error {
	if batchSize <= 0 {
		batchSize = 500
	}

	// Only the INITIAL sync (FTS not yet built, no NFS ingest in flight) takes
	// the fast bulk-RebuildFTS path. Once the FTS exists, EVERY BulkInsert —
	// including a big offload's >5000-path reconcile delta — maintains it
	// incrementally (per-row, batched, writeMu released between batches), so it
	// never long-holds the SQLite writer through a full reindex (>100s on 130k
	// rows). That full reindex was the QA-40 stall: it blocked the synchronous
	// spool meta.Insert on the shared DB and timed out concurrent NFS CREATEs,
	// failing a copy mid-ingest. A large delta after init is exactly the
	// big-offload case the threshold was wrongly catching.
	incremental := len(entries) > 0 && (s.ftsInitialized.Load() || len(entries) < FTSFullRebuildThreshold)

	for i := 0; i < len(entries); i += batchSize {
		end := i + batchSize
		if end > len(entries) {
			end = len(entries)
		}
		batch := entries[i:end]

		if err := s.bulkInsertBatch(batch, incremental); err != nil {
			return err
		}
	}

	// QA-30 Layer B HIGH-2: pre-fetch the pinned set BEFORE taking mu so
	// the SQLite query on pin.db doesn't block NFS LookupByInode while
	// the write lock is held.
	// Each bounded SQL batch publishes its committed snapshots before releasing
	// writeMu. A later writer cannot be overwritten by a delayed RAM rebuild.

	// Eviction is a separate, final critical section. In production this is a
	// no-op (pathCache ~200k <= maxCacheSize 500k, early return in evictOldest)
	// and never rebuilds the maps; keeping it out of the chunk loop means the
	// staged pinned set (stagePinnedForEviction above) is consumed exactly once
	// and the chunked inserts above don't repeatedly re-check the eviction
	// budget. When eviction DOES fire (small test cache), this single short
	// lock does the trim against the fully-applied delta — same result as
	// before.
	s.evictWithPinnedSet()

	// Startup/large load only: one bulk RebuildFTS. Steady-state reconcile
	// deltas already maintained the external-content FTS incrementally in
	// bulkInsertBatch, so rebuilding here would needlessly hold writeMu through
	// a full reindex — the QA-40 stall that timed out NFS creates.
	if !incremental {
		if err := s.RebuildFTS(); err != nil {
			// Stale FTS is recoverable, lost data isn't — the caller's rows
			// are already committed by the batch loop above. Log loudly so
			// the user (or a future debugger) can see the search index drifted
			// from the row store.
			log.Printf("[metadata] BulkInsert: RebuildFTS failed: %v", err)
		}
	}

	// The FTS is now built (either incrementally above or via the bulk rebuild);
	// all subsequent BulkInserts stay incremental to avoid the QA-40 stall.
	if len(entries) > 0 {
		s.ftsInitialized.Store(true)
	}

	return nil
}

// FTSFullRebuildThreshold: a BulkInsert with at least this many entries is
// treated as a startup/initial load — it skips per-row FTS maintenance and
// does one bulk RebuildFTS at the end (far faster for a huge load). Smaller
// batches (the periodic reconcile delta) maintain the external-content FTS
// incrementally per row.
//
// QA-40 (2026-06-13): before this split, BulkInsert ALWAYS called RebuildFTS,
// which wipes (FTS5 'delete-all') and reindexes the entire entries_fts under
// writeMu. The reconcile runs BulkInsert every ~30s, so under concurrent copy
// load the full reindex's disk I/O held writeMu for >100s while NFS onCreate
// handlers blocked on the same lock — surfacing to the client as ETIMEDOUT
// ("error 100060") mid-copy. Proven via a goroutine dump: the holder was in
// _sqlite3Fts5StorageDeleteAll while four writers (one a live onCreate) waited
// on writeMu. Var so tests can lower it.
var FTSFullRebuildThreshold = 5000

// ftsDeleteOldRowid removes an OLD rowid's FTS state before its rowid can be
// freed+reused, inside the given tx (caller holds writeMu). This is THE
// integrity operation of the FTS-deferral lever, and it MUST handle both index
// states the old row could be in:
//
//   - Old row was ALREADY INDEXED (trigrams present in entries_fts): issue the
//     external-content 'delete' with the exact (rowid, name, path) the tokens
//     were inserted under, so FTS5 can subtract them. Skipping this is the
//     landmine — a later rowid reuse would make a stale token resolve to an
//     unrelated file (wrong hit) and violate FTS5 integrity.
//   - Old row was STILL PENDING (deferred; its trigrams were never inserted):
//     issuing 'delete' here would tell FTS5 to subtract tokens that were never
//     added, corrupting the external-content index ("database disk image is
//     malformed"). So we MUST NOT issue the 'delete'; we only clear the pending
//     marker. There are no stale tokens to worry about precisely because none
//     were ever indexed.
//
// The two cases are disjoint and exhaustive: under deferral a rowid is either in
// fts_pending (never indexed) or not (indexed by the compactor / a boot
// rebuild). We probe fts_pending to disambiguate. When deferFTS is off,
// fts_pending is always empty, so this reduces to the original unconditional
// 'delete' — byte-identical to pre-lever behavior.
func ftsDeleteOldRowid(tx *sql.Tx, oldRowid int64, oldName, oldPath string, deferFTS bool) error {
	if deferFTS {
		var pendingRowid int64
		switch err := tx.QueryRow(`SELECT rowid FROM fts_pending WHERE rowid = ?`, oldRowid).Scan(&pendingRowid); err {
		case nil:
			// Old row was still pending → never indexed → no trigrams to delete.
			// Just drop the marker (skip the 'delete' that would corrupt FTS5).
			if _, err := tx.Exec(`DELETE FROM fts_pending WHERE rowid = ?`, oldRowid); err != nil {
				return fmt.Errorf("clear pending old rowid %d: %w", oldRowid, err)
			}
			return nil
		case sql.ErrNoRows:
			// Not pending → already indexed → fall through to the 'delete'.
		default:
			return fmt.Errorf("probe pending old rowid %d: %w", oldRowid, err)
		}
	}
	if _, err := tx.Exec(
		`INSERT INTO entries_fts(entries_fts, rowid, name, path) VALUES('delete', ?, ?, ?)`,
		oldRowid, oldName, oldPath); err != nil {
		return fmt.Errorf("fts delete old rowid %d: %w", oldRowid, err)
	}
	// Belt-and-braces: an indexed row should never also carry a pending marker,
	// but clear it if one somehow exists so we never leak (no-op normally).
	if deferFTS {
		if _, err := tx.Exec(`DELETE FROM fts_pending WHERE rowid = ?`, oldRowid); err != nil {
			return fmt.Errorf("clear stray pending old rowid %d: %w", oldRowid, err)
		}
	}
	return nil
}

// ftsExternalUpsert maintains the external-content entries_fts index for an
// INSERT OR REPLACE of e, inside the given tx (caller holds writeMu). Because
// the entries PK is the TEXT path (not the rowid), INSERT OR REPLACE on a
// path conflict deletes the old row and inserts a new one with a NEW rowid —
// so we must read the OLD row's rowid+name+path BEFORE the replace to issue
// the FTS5 'delete' for its stale tokens, then index the new rowid. Keeps the
// external-content index consistent without a full rebuild.
//
// deferFTS (JM_FTS_DEFER, #86/#88): when true the EXPENSIVE new-rowid trigram
// INSERT is deferred to the background compactor. The rowid-lifecycle integrity
// invariant is preserved exactly:
//
//   - Removing the OLD rowid's FTS state stays SYNCHRONOUS, via ftsDeleteOldRowid
//     (which issues the external-content 'delete' ONLY if the old row was already
//     indexed, else just clears its pending marker). This is the landmine:
//     external-content FTS5 has no triggers, so if an INDEXED old row's trigrams
//     outlived the INSERT OR REPLACE that frees+reuses its rowid, a later reuse
//     would make a stale token resolve to an unrelated file (a WRONG search hit)
//     and violate FTS5 integrity. Deferring the removal is never safe; only the
//     NEW-rowid insert is.
//   - Instead of the new-rowid trigram INSERT we record the new rowid in
//     fts_pending (INSERT OR IGNORE — cheap, no _fts5 merge) in the SAME tx.
//   - ftsDeleteOldRowid runs BEFORE the new-rowid pending insert below. SQLite
//     may hand the freed old rowid straight back as newRowid on the reinsert, so
//     order matters: clear the old rowid's state first, then mark the new (=
//     reused) rowid pending — so a rowid that is freed and immediately reused
//     ends up correctly PENDING under its new name/path, not deleted.
func ftsExternalUpsert(tx *sql.Tx, e *Entry, deferFTS bool) error {
	var oldRowid int64
	var oldName, oldPath string
	hadOld := false
	switch err := tx.QueryRow(`SELECT rowid, name, path FROM entries WHERE path = ?`, e.Path).Scan(&oldRowid, &oldName, &oldPath); err {
	case nil:
		hadOld = true
	case sql.ErrNoRows:
		// new path
	default:
		return fmt.Errorf("fts upsert read old %q: %w", e.Path, err)
	}
	mtimeNsec := e.mtimeNsecSQL()
	res, err := tx.Exec(
		incarnationUpsertSQL,
		e.Path, e.Name, e.ParentPath,
		boolToInt(e.IsDir), e.Size, e.Mtime.Unix(),
		int64(e.Inode), uint32(e.Mode), boolToInt(e.LocalOnly), mtimeNsec,
		e.ctimeNsSQL(), e.Path, int64(e.Inode), boolToInt(e.IsDir), e.Size, e.Mtime.Unix(), mtimeNsec, e.Mtime.Nanosecond(), mtimeNsec, mtimeNsec, mtimeFloorNs(e.Mtime),
		e.Path, int64(e.Inode), boolToInt(e.IsDir), e.Path,
	)
	if err != nil {
		return fmt.Errorf("fts upsert %q: %w", e.Path, err)
	}
	if err := exactlyOneRow(res); err != nil {
		return err
	}
	newRowid, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("fts upsert lastid %q: %w", e.Path, err)
	}
	// Remove the OLD rowid's FTS state (integrity — see docstring). Done BEFORE
	// the new-rowid pending insert so a reused rowid (newRowid == oldRowid)
	// survives as pending under its new name/path, not deleted.
	if hadOld {
		if err := ftsDeleteOldRowid(tx, oldRowid, oldName, oldPath, deferFTS); err != nil {
			return fmt.Errorf("fts upsert delete-old %q: %w", e.Path, err)
		}
	}
	if deferFTS {
		// Defer the expensive trigram INSERT: record the new rowid as pending.
		// INSERT OR IGNORE so a repeated upsert of the same still-pending rowid
		// is idempotent (no duplicate markers).
		if _, err := tx.Exec(`INSERT OR IGNORE INTO fts_pending(rowid) VALUES(?)`, newRowid); err != nil {
			return fmt.Errorf("fts upsert pending %q: %w", e.Path, err)
		}
		return nil
	}
	if _, err := tx.Exec(
		`INSERT INTO entries_fts(rowid, name, path) VALUES(?, ?, ?)`,
		newRowid, e.Name, e.Path); err != nil {
		return fmt.Errorf("fts upsert insert-new %q: %w", e.Path, err)
	}
	return nil
}

// bulkInsertBatch runs one transaction holding writeMu only for its own
// duration. Extracted so the outer loop can release between batches.
// incremental=true maintains the external-content FTS per row (steady-state
// reconcile deltas); incremental=false skips FTS here and the caller does a
// single bulk RebuildFTS (startup/initial load).
func (s *Store) bulkInsertBatch(batch []*Entry, incremental bool) error {
	_, err := s.bulkInsertBatchWithEpoch(batch, incremental, nil, nil, false, nil)
	return err
}

// ScanUpsertBatch conditionally publishes one SCAN chunk. Its returned token
// includes this batch's commit and is the precondition for the next chunk.
func (s *Store) ScanUpsertBatch(batch []*Entry, expected StoreEpoch, invalidatePaths []string) (StoreEpoch, error) {
	next, _, err := s.ScanUpsertBatchOwned(batch, expected, invalidatePaths)
	return next, err
}

// ScanUpsertBatchOwned also returns the rows skipped because a foreground
// mutation owned them; the SCAN requeues their folders (review M1 of #100).
func (s *Store) ScanUpsertBatchOwned(batch []*Entry, expected StoreEpoch, invalidatePaths []string) (StoreEpoch, []string, error) {
	if len(batch) == 0 || len(batch) > 500 {
		return StoreEpoch{}, nil, ErrMirrorConflict
	}
	var owned []string
	next, err := s.bulkInsertBatchWithEpoch(batch, true, &expected, invalidatePaths, false, &owned)
	if err != nil {
		return StoreEpoch{}, nil, err
	}
	s.evictWithPinnedSet()
	s.ftsInitialized.Store(true)
	return next, owned, nil
}

// ReconcileUpsertBatch gives the keyspace HGETALL path the SCAN admission
// fence while preserving its original byte-cache callback for each admitted
// row. The callback runs after the accepted-publication check and before the
// mirror row changes; protected entries never invoke it.
func (s *Store) ReconcileUpsertBatch(batch []*Entry, expected StoreEpoch) (StoreEpoch, error) {
	next, _, err := s.ReconcileUpsertBatchOwned(batch, expected)
	return next, err
}

// ReconcileUpsertBatchOwned is ReconcileUpsertBatch that also returns the
// paths it skipped because a foreground mutation owned them (see
// foreground_owner.go). The caller retries those after the owner finishes.
//
// still, asked under the write lock, can vouch for the observation where the
// Store-wide epoch has moved: any save of any file moves that one.
func (s *Store) ReconcileUpsertBatchOwned(batch []*Entry, expected StoreEpoch, still ...func() bool) (StoreEpoch, []string, error) {
	if len(batch) == 0 || len(batch) > 500 {
		return StoreEpoch{}, nil, ErrMirrorConflict
	}
	var owned []string
	next, err := s.bulkInsertBatchWithEpoch(batch, true, &expected, nil, true, &owned, still...)
	if err != nil {
		return StoreEpoch{}, nil, err
	}
	s.evictWithPinnedSet()
	s.ftsInitialized.Store(true)
	return next, owned, nil
}

func (s *Store) bulkInsertBatchWithEpoch(batch []*Entry, incremental bool, expected *StoreEpoch, invalidatePaths []string, reconcile bool, owned *[]string, still ...func() bool) (StoreEpoch, error) {
	return s.bulkInsertBatchWithFence(batch, incremental, expected, invalidatePaths, reconcile, owned, nil, still...)
}

func (s *Store) bulkInsertBatchWithFence(batch []*Entry, incremental bool, expected *StoreEpoch, invalidatePaths []string, reconcile bool, owned *[]string, dirFence *dirFenceCheck, still ...func() bool) (StoreEpoch, error) {
	// Reported mtimes moved off the true one (mtime_span.go), logged once the
	// write lock is released (review 99d L3: this defer runs after the
	// unlock below). Set only after the commit.
	type movedMtime struct {
		path             string
		inode            uint64
		trueNS, reportNS int64
		size             int64
		own              bool
		// What it was judged against: the row's previous true and
		// reported mtime (oldTrue -1: no preimage) and the history.
		oldTrue, oldReport int64
		history            []nfsReported
	}
	var moved, committedMoves []movedMtime
	defer func() {
		for _, m := range committedMoves {
			jmlog.Info("metadata mtime span: reported mtime moved", "path", m.path, "inode", m.inode,
				"true_ns", m.trueNS, "reported_ns", m.reportNS, "size", m.size, "own_bytes", m.own,
				"old_true_ns", m.oldTrue, "old_reported_ns", m.oldReport, "history", fmtReported(m.history))
		}
	}()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()

	// The publication gate freezes cache-only successors while writeMu freezes
	// durable writers. Snapshot every cache fact used by admission under a
	// short read lock; no SQL or callback below runs with mu held.
	type cachePreimage struct {
		present bool
		inode   uint64
		version MirrorToken
		isDir   bool
		local   bool
		span    spanPreimage
	}
	snapshots := make([]*Entry, len(batch))
	cached := make(map[string]cachePreimage, len(batch))
	deletedSince := make([]bool, len(batch))
	var dirFenceMatch bool
	s.mu.RLock()
	cacheGeneration := s.cacheGeneration
	invalidate := s.onScanContentInvalidated
	if dirFence != nil {
		dirFenceMatch = s.dirMutationGenLocked(dirFence.dir) == dirFence.gen
	}
	for i, input := range batch {
		e := input.snapshot()
		snapshots[i] = e
		if e.span != nil && e.span.deleteFenced {
			deletedSince[i] = s.deletedSinceLocked(e.Path, e.span.deleteFence)
		}
		if old := s.pathCache[e.Path]; old != nil {
			cached[e.Path] = cachePreimage{present: true, inode: old.Inode, version: old.Version,
				isDir: old.IsDir, local: old.LocalOnly, span: spanPreimage{mtimeNS: old.Mtime.UnixNano(),
					reportedNS: old.NFSMtime().UnixNano(), size: old.Size}}
		}
	}
	s.mu.RUnlock()

	tx, err := s.db.Begin()
	if err != nil {
		return StoreEpoch{}, fmt.Errorf("begin tx: %w", err)
	}

	defer tx.Rollback()
	if expected != nil {
		got, err := captureStoreEpoch(tx, cacheGeneration)
		if err != nil {
			return StoreEpoch{}, err
		}
		if dirFence != nil {
			if !dirFenceMatch {
				return StoreEpoch{}, ErrMirrorConflict
			}
		} else if got != *expected && (len(still) == 0 || !still[0]()) {
			return StoreEpoch{}, ErrMirrorConflict
		}
	}
	var protected replacementObservation
	if expected != nil {
		protected, err = s.scanProtectedObservation(tx)
		if err != nil {
			return StoreEpoch{}, err
		}
	}
	// Incoming aliases must be refused before callbacks or cache publication.
	// First, a name whose inode a save of this client holds gets another one
	// (saved_names.go): it is no alias then. Defer RAM/SQLite mutation until
	// the entry actually passes protected/foreground filters and commits.
	var fgOwned []bool
	if expected != nil {
		fgOwned = make([]bool, len(snapshots))
		for i, e := range snapshots {
			fgOwned[i] = s.ForegroundOwned(e.Path)
		}
	}
	selected := make(map[string]struct{}, len(batch))
	var plannedAparts map[string]plannedApart
	for i, e := range snapshots {
		if expected != nil && !StreamPartialName(e.Name) {
			if _, pathProtected := protected.paths[e.Path]; !pathProtected && !fgOwned[i] {
				if pa, ok := s.planYieldInodeTx(tx, e); ok {
					if plannedAparts == nil {
						plannedAparts = make(map[string]plannedApart)
					}
					plannedAparts[e.Path] = pa
				}
			}
		}
		if _, held := protected.inodes[e.Inode]; held {
			protected.paths[e.Path] = struct{}{}
		}
		// Nothing else would bring the row once the publication is over.
		if _, held := protected.paths[e.Path]; held && owned != nil && !StreamPartialName(e.Name) {
			*owned = append(*owned, e.Path)
		}
		selected[e.Path] = struct{}{}
	}
	// A background (SCAN or keyspace) publication never lands on a path a
	// foreground mutation owns: its CAS would fail after the backing change
	// (foreground_owner.go). Checked under writeMu, like every capture.
	foreground := make(map[string]struct{})
	unproven := make(map[string]*attrSpan) // rows that land, see Entry.proven
	if expected != nil {
		for i, e := range snapshots {
			old := cached[e.Path]
			held := fgOwned[i]
			gone := deletedSince[i]
			if !held && !gone && !old.present && e.span != nil && e.span.fenced && !e.span.from.IsZero() {
				// The row left RAM during the read: evicted, or renamed or
				// deleted by this client. Then the answer must not bring it back.
				var one int
				err := tx.QueryRow(`SELECT 1 FROM entries WHERE path=?`, e.Path).Scan(&one)
				if gone = err == sql.ErrNoRows; err != nil && !gone {
					return StoreEpoch{}, err
				}
			}
			if !held && (gone || old.present && (e.overtaken(old.version, old.inode, old.span.size) || s.undoesOwnDate(e, old.version, old.span))) {
				held, e.span.again = true, true // the caller has the same span
			}
			if held {
				foreground[e.Path] = struct{}{}
				if _, held := protected.paths[e.Path]; owned != nil && !held {
					*owned = append(*owned, e.Path)
				}
			} else if !e.proven(old.version) {
				unproven[e.Path] = e.span
			}
		}
	}
	// A directory content callback drops the path-keyed read caches below it,
	// also those of an accepted replacement in that tree.
	// Refuse an admitted directory before any row or callback in this batch can
	// change; a later reconciliation can retry after the publication is cleaned.
	// A folder this mirror never held has nothing cached below it: it lands
	// without the callback, so a Mac that is saving still shows a teammate's new
	// folder.
	quiet := make(map[string]struct{})
	if reconcile && len(protected.paths) != 0 {
		for _, e := range snapshots {
			if !e.IsDir || StreamPartialName(e.Name) {
				continue
			}
			if _, held := protected.paths[e.Path]; held {
				continue
			}
			var one int
			if err := tx.QueryRow(`SELECT 1 FROM entries WHERE path=?`, e.Path).Scan(&one); err != nil && err != sql.ErrNoRows {
				return StoreEpoch{}, err
			} else if err == nil || cached[e.Path].present {
				return StoreEpoch{}, ErrMirrorConflict
			}
			quiet[e.Path] = struct{}{}
		}
	}
	type oldContent struct {
		path  string
		inode uint64
	}
	oldContentRows := make([]oldContent, 0, len(invalidatePaths))
	seenInvalidations := make(map[string]struct{}, len(invalidatePaths))
	for _, p := range invalidatePaths {
		if _, held := protected.paths[p]; held {
			continue
		}
		if _, held := foreground[p]; held {
			continue
		}
		if _, ok := selected[p]; !ok {
			return StoreEpoch{}, ErrMirrorConflict
		}
		if _, duplicate := seenInvalidations[p]; duplicate {
			continue
		}
		seenInvalidations[p] = struct{}{}
		old := cached[p]
		if old.present {
			oldContentRows = append(oldContentRows, oldContent{path: p, inode: old.inode})
		}
		var inode int64
		if err := tx.QueryRow(`SELECT inode FROM entries WHERE path=?`, p).Scan(&inode); err == sql.ErrNoRows {
			if !old.present {
				return StoreEpoch{}, ErrMirrorConflict
			}
		} else if err != nil {
			return StoreEpoch{}, err
		} else if !old.present || old.inode != uint64(inode) {
			oldContentRows = append(oldContentRows, oldContent{path: p, inode: uint64(inode)})
		}
	}
	committed := make([]*Entry, 0, len(batch))
	var reconcileDirs []string
	var droppedMoved []string
	// The reported mtime and the observations of each committed file row
	// (mtime_span.go): the overlay rows are written in this transaction and
	// published with the rows; observations only for committed rows.
	var overlays []overlayChange
	type spanObs struct {
		inode     uint64
		obs       attrObs
		keepNewer bool
	}
	var observations []spanObs
	for _, input := range snapshots {
		e := input
		if StreamPartialName(e.Name) {
			continue
		}
		if _, held := protected.paths[e.Path]; held {
			continue
		}
		if _, held := foreground[e.Path]; held {
			continue
		}
		// Judge the Mac's own bytes again here (review 99e M1): the push
		// judged before this lock, and a WRITE can mark, publish and
		// release the path in that gap. Its mark is set before the release,
		// so the re-check above and this judgment see it. A late commit
		// that turns out to be the Mac's own is its echo: nothing moves and
		// no content hook fires, as when the push judges it own.
		ownEcho := false
		if sp := e.span; sp != nil && !sp.own && !e.IsDir && e.Inode != 0 && s.ownBytes(e.Inode, e.Size, e.Mtime, sp.ctime, sp.sig) {
			ownEcho = sp.lateCommit
			sp.own, sp.lateCommit = true, false
		}
		if !e.Version.IsZero() {
			if e.Version.Path != e.Path {
				return StoreEpoch{}, ErrMirrorConflict
			}
			if old := cached[e.Path]; old.present && old.version != e.Version {
				return StoreEpoch{}, ErrMirrorConflict
			}
			if err := validateExpected(tx, e.Version); err != nil {
				return StoreEpoch{}, err
			}
		}
		if reconcile {
			if e.IsDir {
				if _, ok := quiet[e.Path]; !ok {
					reconcileDirs = append(reconcileDirs, e.Path)
				}
			} else if invalidate != nil && !ownEcho {
				// The ordinary content hook can query Store and is unsafe
				// with this transaction open. Use the non-reentrant SCAN
				// hook with the exact preimage inode instead.
				old := cached[e.Path]
				if old.present {
					invalidate(e.Path, old.inode)
				}
				var durable int64
				switch err := tx.QueryRow(`SELECT inode FROM entries WHERE path=?`, e.Path).Scan(&durable); err {
				case nil:
					if !old.present || old.inode != uint64(durable) {
						invalidate(e.Path, uint64(durable))
					}
				case sql.ErrNoRows:
					if !old.present {
						invalidate(e.Path, 0) // still drop path-keyed memory buffers
					}
				default:
					return StoreEpoch{}, err
				}
			}
		}
		// The reported-mtime preimage (mtime_span.go): the cached row, or
		// for a steady-state publication of a row evicted from the cache,
		// the durable one (review M2: a regression while evicted).
		var span spanPreimage
		spanPresent := false
		if !e.IsDir && e.Inode != 0 {
			if old := cached[e.Path]; old.present && old.inode == e.Inode && !old.isDir {
				span, spanPresent = old.span, true
			} else if !old.present && expected != nil {
				span, spanPresent = sqlSpanPreimage(tx, e.Path, e.Inode)
			}
		}
		if incremental {
			err = ftsExternalUpsert(tx, e, s.ftsDefer)
		} else {
			var result sql.Result
			mtimeNsec := e.mtimeNsecSQL()
			result, err = tx.Exec(incarnationUpsertSQL,
				e.Path, e.Name, e.ParentPath, boolToInt(e.IsDir), e.Size, e.Mtime.Unix(),
				int64(e.Inode), uint32(e.Mode), boolToInt(e.LocalOnly), mtimeNsec,
				e.ctimeNsSQL(), e.Path, int64(e.Inode), boolToInt(e.IsDir), e.Size, e.Mtime.Unix(), mtimeNsec, e.Mtime.Nanosecond(), mtimeNsec, mtimeNsec, mtimeFloorNs(e.Mtime),
				e.Path, int64(e.Inode), boolToInt(e.IsDir), e.Path)
			if err == nil {
				err = exactlyOneRow(result)
			}
		}
		if err != nil {
			return StoreEpoch{}, err
		}
		if err := loadEntryVersion(tx, e); err != nil {
			return StoreEpoch{}, err
		}
		if dropped, err := s.dropMovedRows(tx, e, protected); err != nil {
			return StoreEpoch{}, err
		} else if len(dropped) > 0 {
			droppedMoved = append(droppedMoved, dropped...)
		}
		if !e.IsDir && e.Inode != 0 {
			history, err := s.spanHistory(tx, e.Inode)
			if err != nil {
				return StoreEpoch{}, err
			}
			ownBytes := e.span != nil && e.span.own
			oldTrue, oldReport := int64(-1), int64(-1)
			if spanPresent {
				oldTrue, oldReport = span.mtimeNS, span.reportedNS
			}
			change, obs, keepNewer := s.mtimeSpanUpdate(e, span, spanPresent, history)
			if change != nil {
				if err := change.write(tx); err != nil {
					return StoreEpoch{}, err
				}
				s.attrObs.noteSQL(e.Inode)
				overlays = append(overlays, *change)
				if r := change.rs[len(change.rs)-1]; r.reportedNS != r.trueNS {
					moved = append(moved, movedMtime{e.Path, e.Inode, r.trueNS, r.reportedNS, e.Size, ownBytes, oldTrue, oldReport, history})
				}
			}
			observations = append(observations, spanObs{e.Inode, obs, keepNewer})
		}
		e.ResetGetAttrCache()
		committed = append(committed, e)
	}
	var next StoreEpoch
	if expected != nil {
		next, err = captureStoreEpoch(tx, cacheGeneration)
		if err != nil {
			return StoreEpoch{}, err
		}
	}
	var batchIDChanges []identityChange
	var persistedOld map[uint64]bool
	if expected != nil {
		for _, e := range committed {
			if pa, ok := plannedAparts[e.Path]; ok && pa.localInode&localInode != 0 && pa.volumeInode > 1 && pa.volumeInode&localInode == 0 {
				batchIDChanges = append(batchIDChanges,
					identityChange{logLocalDrop, pa.localInode, 0},
					identityChange{logApartSet, pa.localInode, pa.volumeInode},
				)
			}
		}
		s.mu.RLock()
		for _, e := range committed {
			if old := cached[e.Path]; old.present && !old.isDir && !old.local && !e.IsDir {
				if _, known := s.fileInodes.onVolume(old.inode); !known && old.inode > 1 && e.Inode > 1 && e.Inode&localInode == 0 {
					changes := s.fileInodes.sameFile(old.inode, e.Inode, s.hasRowLocked(old.inode))
					_, held := s.syntheticHandles[old.inode]
					if len(changes) > 0 && (changes[0].kind != logLocalSet || held) {
						batchIDChanges = append(batchIDChanges, changes...)
						if persistedOld == nil {
							persistedOld = make(map[uint64]bool)
						}
						persistedOld[old.inode] = true
					}
				}
			}
		}
		s.mu.RUnlock()
	}
	nextIDCount, err := s.persistAndMaybePruneFileIdentitiesTx(tx, batchIDChanges)
	if err != nil {
		return StoreEpoch{}, err
	}
	if fn := invalidate; fn != nil {
		for _, old := range oldContentRows {
			fn(old.path, old.inode)
		}
	}
	if err := tx.Commit(); err != nil {
		return StoreEpoch{}, fmt.Errorf("commit: %w", err)
	}
	if len(batchIDChanges) > 0 {
		s.fileIdentitiesCount = nextIDCount
	}
	for i, e := range snapshots {
		batch[i].inodeYielded = e.Inode != batch[i].Inode
	}
	// Directory invalidation is whole-tree and needs no old inode. Defer its
	// legacy callback until the SQL transaction is closed, so a callback that
	// reads Store cannot reenter an open SQLite writer.
	for _, p := range reconcileDirs {
		s.NotifyContentInvalidated(p, true)
	}
	for _, c := range overlays {
		c.apply()
	}
	committedMoves = moved
	for _, o := range observations {
		s.attrObs.put(o.inode, o.obs, o.keepNewer)
	}
	var extraIDChanges []identityChange
	s.mu.Lock()
	for _, e := range committed {
		if pa, ok := plannedAparts[e.Path]; ok {
			s.noteApartLocked(pa.path, pa.localInode, pa.volumeInode)
		}
		if s.onFreshSize != nil && expected != nil && !e.IsDir {
			span := unproven[e.Path]
			if again := s.onFreshSize(e.Path, e.Size, span == nil); again && span != nil {
				span.again = true
			}
		}
		if old := cached[e.Path]; expected != nil && old.present && !old.isDir && !old.local && !e.IsDir {
			// The row had a local number from another client's event.
			if _, known := s.fileInodes.onVolume(old.inode); !known {
				if postChanges := s.noteFileLocked("", old.inode, e.Inode); len(postChanges) > 0 && !persistedOld[old.inode] {
					extraIDChanges = append(extraIDChanges, postChanges...)
				}
			}
		}
		if e.span != nil {
			e.span.former = nil // done
		}
		s.publishEntryLocked(e)
		if !e.IsDir && !e.LocalOnly {
			s.noteFeedTouchLocked(e.Inode)
		}
	}
	for _, p := range droppedMoved {
		s.notePathDeletedLocked(p)
	}
	if dirFence != nil {
		dirFence.gen = s.dirMutationGenLocked(dirFence.dir)
	}
	s.mu.Unlock()
	if len(extraIDChanges) > 0 {
		// RecordSyntheticHandle raced between the pre-commit RLock and post-commit Lock;
		// persist under the still-held writeMu so SQLite and RAM stay identical.
		s.persistFileIdentitiesWriteLocked(extraIDChanges)
	}
	s.wakeFTSCompactor()
	return next, nil
}

// BulkInsertAbsent is the insert-if-absent sibling of BulkInsert, for ASYNC
// FUSE-sourced mirror warmers (U7 refreshUnmirroredDir, prefetchChildren).
//
// Batch-3 adversarial review #1 (TOCTOU): those warmers snapshot FUSE, filter
// via LookupByPath==nil OUTSIDE any store lock, then batch-insert. A fresher
// row landing in the window between the filter and the batch commit (a
// keyspace-push event completing a remote write, a CREATE, the reconcile) was
// REPLACEd by the older FUSE snapshot — no later push event corrects it, so
// GETATTR served a stale (short) size until the SCAN backstop (the
// silent-truncation class), or a remotely-deleted child was resurrected as a
// phantom row. Here the presence check happens INSIDE the same critical
// section as each apply:
//
//   - SQLite: INSERT OR IGNORE, never REPLACE; on the incremental-FTS path an
//     existing row is skipped entirely (no REPLACE, no FTS delete/insert) —
//     see ftsExternalInsertAbsent.
//   - Caches: an entry already present in pathCache is skipped under the SAME
//     s.mu hold that would have inserted it; an entry whose inode is already
//     owned by another live cached path is also skipped (a rename raced the
//     snapshot — the push-event row for the new path is fresher, and
//     inserting the stale old-path entry would evict it: the QA-25
//     stale-handle class).
//
// All interleavings converge to fresh-wins: if the fresh row lands first, the
// warmer skips it in both stores; if the warmer's stale row lands first, the
// fresh writer's replace-semantics path (Insert / applyEvent / reconcile
// BulkInsert) overwrites it. Foreground writers keep BulkInsert unchanged.
// Callers' LookupByPath pre-filters remain as cheap batch-size reducers but
// are no longer load-bearing.
func (s *Store) BulkInsertAbsent(entries []*Entry, batchSize int) error {
	if batchSize <= 0 {
		batchSize = 500
	}

	// Same incremental-vs-bulk FTS decision as BulkInsert (QA-40 rationale).
	incremental := len(entries) > 0 && (s.ftsInitialized.Load() || len(entries) < FTSFullRebuildThreshold)

	for i := 0; i < len(entries); i += batchSize {
		end := i + batchSize
		if end > len(entries) {
			end = len(entries)
		}
		if err := s.bulkInsertAbsentBatch(entries[i:end], incremental); err != nil {
			return err
		}
	}

	// See BulkInsert for the QA-30 Layer B HIGH-2 + chunked-mutation
	// (drain-latency tail) rationale — same structure, absent semantics.
	if err := s.publishAbsentEntries(entries); err != nil {
		return err
	}

	s.evictWithPinnedSet()

	if !incremental {
		if err := s.RebuildFTS(); err != nil {
			log.Printf("[metadata] BulkInsertAbsent: RebuildFTS failed: %v", err)
		}
	}
	if len(entries) > 0 {
		s.ftsInitialized.Store(true)
	}
	return nil
}

// publishAbsentEntries fills missing cache entries from committed SQLite rows.
// It is the final publication phase of BulkInsertAbsent; durable insertion and
// its token checks have already completed. It owns writeMu across this phase.
func (s *Store) publishAbsentEntries(entries []*Entry) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	for i := 0; i < len(entries); i += cacheMutationChunk {
		end := i + cacheMutationChunk
		if end > len(entries) {
			end = len(entries)
		}
		if err := s.publishAbsentChunk(entries[i:end]); err != nil {
			return err
		}
	}
	return nil
}

// publishAbsentChunk fences one bounded interval against cache-only namespace
// successors. It never holds mu over the committed-row SELECTs, so unrelated
// cached readers continue while SQLite waits: every row is looked up first,
// then the whole chunk is published under one mu hold, so a reader sees all
// of the chunk's rows or none of them (a READDIR never lists a half-published
// interval). The caller owns writeMu. Lock order is unchanged:
// writeMu -> cachePublicationMu -> mu.
func (s *Store) publishAbsentChunk(entries []*Entry) error {
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	committed := make([]*Entry, 0, len(entries))
	for _, input := range entries {
		// A cached winner skips SQL entirely, even if the durable row has since
		// disappeared. This is the original fresh-wins admission check.
		s.mu.RLock()
		_, present := s.pathCache[input.Path]
		s.mu.RUnlock()
		if present {
			continue
		}
		if s.absentBeforeSelectHook != nil {
			s.absentBeforeSelectHook()
		}
		// Read the actual committed row and its version, never the warmer's
		// potentially stale input. writeMu and the publication gate keep it
		// stable until the final cache checks and publication below.
		e, err := scanEntry(s.db.QueryRow(`SELECT `+serveColumns+` FROM entries WHERE path=?`, input.Path))
		if err != nil {
			// The rows already read are still committed winners: publish
			// them together, and nothing from the failed row on.
			s.publishAbsentRows(committed)
			return err
		}
		committed = append(committed, e)
	}
	s.publishAbsentRows(committed)
	return nil
}

// publishAbsentRows publishes committed rows under one mu hold. The caller
// holds writeMu and cachePublicationMu.
func (s *Store) publishAbsentRows(committed []*Entry) {
	if len(committed) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range committed {
		// Re-check under mu: a mu-only cache writer may have filled the path
		// since the lookup, and an earlier row of this chunk may own the path
		// or inode already.
		if _, present := s.pathCache[e.Path]; present {
			continue
		}
		if _, taken := s.inodeCache[e.Inode]; taken {
			continue // do not displace an inode's fresher cached owner (rename race)
		}
		s.subtreeUpsertLocked(nil, e)
		s.inodeCache[e.Inode] = e
		e.ObservedAt = time.Now().UnixNano()
		s.markCachePublicationLocked(e)
		s.pathCache[e.Path] = e
		s.addToChildrenIdx(e)
		s.noteDirMutatedLocked(parentKeyOf(e.Path))
	}
}

// ftsExternalInsertAbsent is the insert-if-absent sibling of
// ftsExternalUpsert (caller holds writeMu). An existing row is left entirely
// untouched — no REPLACE, no FTS delete/insert — so a fresher concurrent
// writer's row (and its FTS tokens) survive an async warmer's stale snapshot
// (batch-3 adversarial review #1).
//
// deferFTS: this path only ever inserts a GENUINELY-NEW rowid (no REPLACE, no
// old row, no old trigrams) so the rowid-reuse integrity landmine does not
// apply here — there is no synchronous old-rowid delete to preserve. Under the
// flag the new-rowid trigram INSERT is simply recorded in fts_pending for the
// compactor, same as the upsert path.
func ftsExternalInsertAbsent(tx *sql.Tx, e *Entry, deferFTS bool) error {
	var one int
	switch err := tx.QueryRow(`SELECT 1 FROM entries WHERE path = ?`, e.Path).Scan(&one); err {
	case nil:
		return nil // row exists — the present (fresher) row wins; skip entirely
	case sql.ErrNoRows:
		// genuinely absent — insert below
	default:
		return fmt.Errorf("insert-absent read %q: %w", e.Path, err)
	}
	res, err := tx.Exec(
		`INSERT OR IGNORE INTO entries (path, name, parent_path, is_dir, size, mtime, inode, mode, local_only, mtime_nsec, ctime_ns)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		e.Path, e.Name, e.ParentPath,
		boolToInt(e.IsDir), e.Size, e.Mtime.Unix(),
		int64(e.Inode), uint32(e.Mode), boolToInt(e.LocalOnly), e.mtimeNsecSQL(), e.ctimeNsSQL(),
	)
	if err != nil {
		return fmt.Errorf("insert-absent %q: %w", e.Path, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("insert-absent rows %q: %w", e.Path, err)
	}
	if n == 0 {
		return nil // belt-and-braces: IGNOREd — present row wins, no FTS write
	}
	newRowid, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("insert-absent lastid %q: %w", e.Path, err)
	}
	if deferFTS {
		if _, err := tx.Exec(`INSERT OR IGNORE INTO fts_pending(rowid) VALUES(?)`, newRowid); err != nil {
			return fmt.Errorf("insert-absent pending %q: %w", e.Path, err)
		}
		return nil
	}
	if _, err := tx.Exec(
		`INSERT INTO entries_fts(rowid, name, path) VALUES(?, ?, ?)`,
		newRowid, e.Name, e.Path); err != nil {
		return fmt.Errorf("insert-absent fts %q: %w", e.Path, err)
	}
	return nil
}

// bulkInsertAbsentBatch is bulkInsertBatch with INSERT OR IGNORE semantics
// (one transaction, writeMu held only for its own duration).
func (s *Store) bulkInsertAbsentBatch(batch []*Entry, incremental bool) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()
	for _, e := range batch {
		if !e.Version.IsZero() {
			if e.Version.Path != e.Path {
				return ErrMirrorConflict
			}
			if err := validateExpected(tx, e.Version); err != nil {
				return err
			}
		}
	}

	if incremental {
		for _, e := range batch {
			if err := ftsExternalInsertAbsent(tx, e, s.ftsDefer); err != nil {
				tx.Rollback()
				return err
			}
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit: %w", err)
		}
		s.wakeFTSCompactor()
		return nil
	}

	// Non-incremental (startup/large load): skip per-row FTS here; the caller
	// does one bulk RebuildFTS, which re-derives FTS from `entries` and is
	// therefore consistent with IGNOREd rows too.
	stmt, err := tx.Prepare(
		`INSERT OR IGNORE INTO entries (path, name, parent_path, is_dir, size, mtime, inode, mode, local_only, mtime_nsec, ctime_ns)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		tx.Rollback()
		return fmt.Errorf("prepare: %w", err)
	}
	for _, e := range batch {
		if _, err := stmt.Exec(
			e.Path, e.Name, e.ParentPath,
			boolToInt(e.IsDir), e.Size, e.Mtime.Unix(),
			int64(e.Inode), uint32(e.Mode), boolToInt(e.LocalOnly), e.mtimeNsecSQL(), e.ctimeNsSQL(),
		); err != nil {
			stmt.Close()
			tx.Rollback()
			return fmt.Errorf("exec %q: %w", e.Path, err)
		}
	}
	stmt.Close()
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// UpdateSize updates the size and mtime for an entry identified by path.
//
// QA-16 fix (2026-05-17): MAX semantics on size. Under concurrent NFS
// WRITE RPC dispatch, multiple writeFile.Close() calls land here for
// the same path with each RPC's view of the in-flight high-water mark.
// Without MAX, a Close that observes a stale (lower) value and runs
// last would shrink the stored size, even though earlier RPCs already
// wrote past it. SQLite's metadata then mis-reports the file as
// smaller and NFS readbacks/stats are truncated. mtime is always
// updated to the most-recent call so "newest modification wins" still
// holds.
//
// Truncate(2) does not go through this code path (writeFile.Close is
// the only caller); explicit size shrinks come from a SETATTR path
// that resets the SQLite row directly. So MAX here is safe for the
// real-world write workflow.
func (s *Store) UpdateSize(entryPath string, size int64, mtime time.Time) error {
	s.writeMu.Lock()
	ctime := time.Now()
	_, err := s.db.Exec(
		`UPDATE entries SET size = MAX(size, ?), mtime = ?, mtime_nsec = NULL, ctime_ns = ? WHERE path = ?`,
		size, mtime.Unix(), ctime.UnixNano(), entryPath,
	)
	if err != nil {
		s.writeMu.Unlock()
		return fmt.Errorf("update size %q: %w", entryPath, err)
	}

	// Keep writeMu through the cache update. Insert uses the same lock order
	// (writeMu -> mu), making the SQLite row and its serving-cache counterpart
	// one ordered publication instead of two independently raceable phases.
	s.mu.Lock()
	if e, ok := s.pathCache[entryPath]; ok {
		oldSize := e.Size
		if size > e.Size {
			e.Size = size
		}
		// INSTANT-NAV #2: in-place size change — apply the (new−old) delta to
		// the ancestor aggregates. Zero delta (MAX rejected a shrink) no-ops.
		s.subtreeResizeLocked(e, oldSize)
		e.Mtime = mtime
		e.MtimeNsecKnown = false
		e.Ctime = ctime
		e.ResetGetAttrCache()
		if !e.Version.IsZero() {
			e.Version.Revision++
		}
	}
	s.noteDirMutatedLocked(parentKeyOf(entryPath))
	s.mu.Unlock()
	s.writeMu.Unlock()

	return nil
}

// SetSizeExact records an authoritative file size, including a shrink to zero.
// Unlike UpdateSize, this is not a concurrent-write high-water contribution:
// callers use it only after an explicit truncate or after a completed spool
// drain, where the supplied size is the complete file length.
func (s *Store) SetSizeExact(entryPath string, size int64, mtime time.Time) error {
	return s.setSizeExact(entryPath, size, mtime, false)
}

// SetSizeExactAfterMutation publishes a size that already changed on the backing
// filesystem. Even if SQLite fails, RAM must reflect the new EOF so readers do
// not serve the removed tail. The error still prevents acknowledging durable
// success; after a failed publication, restart requires reconciliation or a
// successful retry because the durable row can retain the old size.
func (s *Store) SetSizeExactAfterMutation(entryPath string, size int64, mtime time.Time) error {
	return s.setSizeExact(entryPath, size, mtime, true)
}

func (s *Store) setSizeExact(entryPath string, size int64, mtime time.Time, publishOnError bool) error {
	s.writeMu.Lock()
	ctime := time.Now()
	_, err := s.db.Exec(
		`UPDATE entries SET size = ?, mtime = ?, mtime_nsec = NULL, ctime_ns = ? WHERE path = ?`,
		size, mtime.Unix(), ctime.UnixNano(), entryPath,
	)
	if err != nil && !publishOnError {
		s.writeMu.Unlock()
		return fmt.Errorf("set exact size %q: %w", entryPath, err)
	}

	s.mu.Lock()
	if e, ok := s.pathCache[entryPath]; ok {
		oldSize := e.Size
		e.Size = size
		s.subtreeResizeLocked(e, oldSize)
		e.Mtime = mtime
		e.MtimeNsecKnown = false
		e.Ctime = ctime
		e.ResetGetAttrCache()
		if err != nil {
			e.Version = MirrorToken{}
		} else if !e.Version.IsZero() {
			e.Version.Revision++
		}
	}
	if err == nil || publishOnError {
		s.noteDirMutatedLocked(parentKeyOf(entryPath))
	}
	s.mu.Unlock()
	s.writeMu.Unlock()

	if err != nil {
		return fmt.Errorf("set exact size %q: %w", entryPath, err)
	}
	return nil
}

// UpdateMode persists a new permission mode for entryPath and updates the
// in-memory cache. Only the permission bits (os.ModePerm) are stored; the
// type bits (dir/symlink) are preserved from the existing cached Entry so a
// SETATTR{mode} can never flip a directory into a regular file.
//
// This is the authority for what NFS GETATTR returns for an entry's mode
// (onGetAttr serves from the cache). The handler's Chmod also best-effort
// os.Chmod's the FUSE file, but the cached/persisted Mode here is what makes
// a copied read-only file (0444) actually read back as read-only over NFS —
// the FUSE chmod alone is lost on a spool-pending file (not yet on FUSE) and
// can be clobbered by os.Create's 0644 on drain. Mirrors UpdateSize's
// write-then-cache shape (writeMu for SQLite, mu for the cache map).
//
// It returns when the mode is on disk: the mode of a save that waits is nowhere
// else, and the upload takes it from here.
func (s *Store) UpdateMode(entryPath string, mode fs.FileMode) error {
	changed, err := s.updateMode(entryPath, mode)
	if err != nil {
		return err
	}
	// A mode that the row has already can be of a request whose flush failed, or
	// still runs.
	last := s.modeChanges.Load()
	if !changed && s.modesOnDisk.Load() >= last {
		return nil
	}
	if err := s.FlushLog(); err != nil {
		return fmt.Errorf("the mode of %q is not on disk: %w", entryPath, err)
	}
	for on := s.modesOnDisk.Load(); on < last && !s.modesOnDisk.CompareAndSwap(on, last); on = s.modesOnDisk.Load() {
	}
	return nil
}

func (s *Store) updateMode(entryPath string, mode fs.FileMode) (changed bool, err error) {
	perm := uint32(mode & fs.ModePerm)

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if handled, err := s.updateBoundSidecarModeLocked(entryPath, mode); handled {
		return false, err
	}
	s.mu.RLock()
	e, known := s.pathCache[entryPath]
	same := known && uint32(e.Mode&fs.ModePerm) == perm
	s.mu.RUnlock()
	if same {
		return false, nil // each CREATE brings the mode that its row has already
	}
	ctime := time.Now()
	_, err = s.db.Exec(
		`UPDATE entries SET mode = (mode & ~511) | ?, ctime_ns = ? WHERE path = ?`,
		perm, ctime.UnixNano(), entryPath,
	)
	if err != nil {
		return false, fmt.Errorf("update mode %q: %w", entryPath, err)
	}
	s.modeChanges.Add(1)

	s.mu.Lock()
	if e, ok := s.pathCache[entryPath]; ok {
		// Preserve type bits (ModeDir/ModeSymlink), replace perm bits only.
		e.Mode = (e.Mode &^ fs.ModePerm) | (mode & fs.ModePerm)
		e.Ctime = ctime
		e.ResetGetAttrCache()
		if !e.Version.IsZero() {
			e.Version.Revision++
		}
	}
	s.noteDirMutatedLocked(parentKeyOf(entryPath))
	s.mu.Unlock()

	return true, nil
}

// FlushLog puts every change that the database has answered on disk. A request that
// is several transactions calls it at its end.
//
// The pool's own commits are not enough for that. One connection answers before its
// log is on disk (synchronous=NORMAL), which keeps copies of small files fast. The
// others call fsync, and on macOS that leaves the bytes in the cache of the disk. This
// is Go's Sync, which empties that cache (F_FULLFSYNC) and is slow. So calls that come
// while a flush runs share the next one: it begins after their changes were made.
func (s *Store) FlushLog() error {
	if s.logPath == "" {
		return nil
	}
	s.logMu.Lock()
	f := s.logNext
	if f == nil {
		f = &logFlush{done: make(chan struct{})}
		s.logNext = f
		go func() {
			s.logRun.Lock() // the flush that runs ends
			defer s.logRun.Unlock()
			s.logMu.Lock()
			s.logNext = nil // from here on a change may come too late for this one
			s.logMu.Unlock()
			f.err = s.syncLog()
			close(f.done)
		}()
	}
	s.logMu.Unlock()
	<-f.done
	return f.err
}

// logFlush is one flush of the log and all who wait for it.
type logFlush struct {
	done chan struct{}
	err  error
}

// testLogSync is the flush of the log (tests count and hold it).
var testLogSync = (*os.File).Sync

// syncLog flushes the log. The caller holds logRun.
func (s *Store) syncLog() error {
	if s.logFile == nil {
		f, err := os.OpenFile(s.logPath, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		s.logFile = f
	}
	return testLogSync(s.logFile)
}

// ClearLocalOnly marks an entry as no longer local-only (confirmed in Redis).
func (s *Store) ClearLocalOnly(entryPath string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.Exec(
		`UPDATE entries SET local_only = 0 WHERE path = ?`, entryPath,
	)
	if err != nil {
		return fmt.Errorf("clear local_only %q: %w", entryPath, err)
	}

	s.mu.Lock()
	if e, ok := s.pathCache[entryPath]; ok {
		e.LocalOnly = false
		if !e.Version.IsZero() {
			e.Version.Revision++
		}
	}
	s.noteDirMutatedLocked(parentKeyOf(entryPath))
	s.mu.Unlock()

	return nil
}

// BulkClearLocalOnly clears the local_only flag for all given paths in a
// single transaction. Much faster than calling ClearLocalOnly individually
// for each path (e.g. 146K entries after a full reconciliation).
func (s *Store) BulkClearLocalOnly(paths []string) error {
	if len(paths) == 0 {
		return nil
	}

	batchSize := 500
	s.writeMu.Lock()
	for i := 0; i < len(paths); i += batchSize {
		end := i + batchSize
		if end > len(paths) {
			end = len(paths)
		}
		batch := paths[i:end]

		tx, err := s.db.Begin()
		if err != nil {
			s.writeMu.Unlock()
			return fmt.Errorf("begin tx: %w", err)
		}

		stmt, err := tx.Prepare(`UPDATE entries SET local_only = 0 WHERE path = ?`)
		if err != nil {
			tx.Rollback()
			s.writeMu.Unlock()
			return fmt.Errorf("prepare: %w", err)
		}

		for _, p := range batch {
			if _, err := stmt.Exec(p); err != nil {
				stmt.Close()
				tx.Rollback()
				s.writeMu.Unlock()
				return fmt.Errorf("exec clear local_only %q: %w", p, err)
			}
		}

		stmt.Close()
		if err := tx.Commit(); err != nil {
			s.writeMu.Unlock()
			return fmt.Errorf("commit: %w", err)
		}
	}
	// Update in-memory cache in bounded chunks (S5 / nav-latency H3) so a large
	// offline->online reconcile clear (e.g. ~146k local_only paths after a big
	// offload) cannot hold s.mu across the WHOLE slice and block concurrent
	// LOOKUP/GETATTR/READDIR readers (was ~12-17ms). Mirrors the per-chunk
	// release BulkInsert/BulkInsertAbsent/DeletePaths already use; same semantics
	// (each entry cleared exactly once), no syscall, caps a reader stall at one chunk.
	for i := 0; i < len(paths); i += cacheMutationChunk {
		end := i + cacheMutationChunk
		if end > len(paths) {
			end = len(paths)
		}
		s.mu.Lock()
		for _, p := range paths[i:end] {
			if e, ok := s.pathCache[p]; ok {
				e.LocalOnly = false
				if !e.Version.IsZero() {
					e.Version.Revision++
				}
			}
			s.noteDirMutatedLocked(parentKeyOf(p))
		}
		s.mu.Unlock()
	}
	s.writeMu.Unlock()

	return nil
}

// LocalOnlyEntries returns all entries marked as local_only.
func (s *Store) LocalOnlyEntries() ([]*Entry, error) {
	rows, err := s.db.Query(
		`SELECT ` + serveColumns + `
		 FROM entries WHERE local_only = 1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []*Entry
	for rows.Next() {
		e, err := scanEntry(rows)
		if err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// Count returns the total number of entries.
func (s *Store) Count() (int, error) {
	var count int
	err := s.db.QueryRow(`SELECT COUNT(*) FROM entries`).Scan(&count)
	return count, err
}

// HasEntries reports whether the mirror holds at least one entry. Unlike
// Count it stops at the first row, so boot can ask "is there any saved file
// list at all?" without scanning a 200k-row table.
func (s *Store) HasEntries() (bool, error) {
	var one int
	switch err := s.db.QueryRow(`SELECT 1 FROM entries LIMIT 1`).Scan(&one); err {
	case nil:
		return true, nil
	case sql.ErrNoRows:
		return false, nil
	default:
		return false, err
	}
}

// GetMeta reads a value from the durable store_meta key/value table (C1).
// ok is false when the key is absent (not an error); a real query error is
// returned in err. Callers treat (…, false, nil) as "no value persisted".
func (s *Store) GetMeta(key string) (value string, ok bool, err error) {
	row := s.db.QueryRow(`SELECT value FROM store_meta WHERE key = ?`, key)
	switch scanErr := row.Scan(&value); scanErr {
	case nil:
		return value, true, nil
	case sql.ErrNoRows:
		return "", false, nil
	default:
		return "", false, scanErr
	}
}

// SetMeta upserts a value into the durable store_meta key/value table (C1).
// Serialized through writeMu like every other SQLite write in this store so it
// never races an entries write on a second pooled connection.
func (s *Store) SetMeta(key, value string) error {
	s.writeMu.Lock()
	_, err := s.db.Exec(
		`INSERT INTO store_meta (key, value) VALUES (?, ?)
		 ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		key, value,
	)
	s.writeMu.Unlock()
	if err != nil {
		return fmt.Errorf("set meta %q: %w", key, err)
	}
	return nil
}

// DeleteMeta removes a value of the store_meta table.
func (s *Store) DeleteMeta(key string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.db.Exec(`DELETE FROM store_meta WHERE key = ?`, key); err != nil {
		return fmt.Errorf("delete meta %q: %w", key, err)
	}
	return nil
}

// MetaUnder returns the values of the store_meta table whose keys begin with prefix.
func (s *Store) MetaUnder(prefix string) (map[string]string, error) {
	rows, err := s.db.Query(`SELECT key, value FROM store_meta WHERE substr(key, 1, length(?1)) = ?1`, prefix)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		out[key] = value
	}
	return out, rows.Err()
}

// AllPaths returns every path in the store (used for reconciliation diffing).
func (s *Store) AllPaths() (map[string]struct{}, error) {
	rows, err := s.db.Query(`SELECT path FROM entries WHERE local_only = 0`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	paths := make(map[string]struct{})
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, err
		}
		paths[p] = struct{}{}
	}
	return paths, rows.Err()
}

// SearchResult is a single search hit with a relevance rank.
type SearchResult struct {
	Entry *Entry
	Rank  float64 // FTS5 rank (lower = more relevant)
}

// Search performs a full-text search on filenames using the FTS5 trigram index.
// Returns up to `limit` results ordered by relevance. The query matches partial
// substrings (e.g. "explo" matches "Big_Explosion_4K.mov").
// Pass an empty parentPath to search the entire tree, or a path to scope results
// to a subtree (e.g. "SFX/Impacts").
// The "._NAME" files that macOS writes next to a file are left out: they repeat
// the file's name and would take the place of real results under the limit.
func (s *Store) Search(query string, limit int, parentPath string) ([]SearchResult, error) {
	if query == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 50
	}

	// FTS5 trigram tokenizer supports substring matching with double quotes.
	// Escape any existing double quotes in the query.
	ftsQuery := `"` + strings.ReplaceAll(query, `"`, `""`) + `"`

	var rows *sql.Rows
	var err error

	if parentPath != "" {
		// Scoped search: only entries under parentPath
		rows, err = s.db.Query(
			`SELECT e.path, e.name, e.parent_path, e.is_dir, e.size, e.mtime, e.inode, e.mode, e.local_only, e.incarnation, e.revision, e.mtime_nsec, e.ctime_ns, rank
			 FROM entries_fts fts
			 JOIN entries e ON e.rowid = fts.rowid
			 WHERE entries_fts MATCH ?
			   AND substr(e.name, 1, 2) <> '._'
			   AND e.path LIKE ?
			 ORDER BY rank
			 LIMIT ?`,
			ftsQuery, parentPath+"/%", limit,
		)
	} else {
		rows, err = s.db.Query(
			`SELECT e.path, e.name, e.parent_path, e.is_dir, e.size, e.mtime, e.inode, e.mode, e.local_only, e.incarnation, e.revision, e.mtime_nsec, e.ctime_ns, rank
			 FROM entries_fts fts
			 JOIN entries e ON e.rowid = fts.rowid
			 WHERE entries_fts MATCH ?
			   AND substr(e.name, 1, 2) <> '._'
			 ORDER BY rank
			 LIMIT ?`,
			ftsQuery, limit,
		)
	}

	if err != nil {
		return nil, fmt.Errorf("search %q: %w", query, err)
	}
	defer rows.Close()

	var results []SearchResult
	for rows.Next() {
		var (
			e         Entry
			isDir     int
			mtimeUnix int64
			mtimeNsec sql.NullInt64
			ctimeNs   sql.NullInt64
			inodeRaw  int64
			mode      uint32
			localOnly int
			rank      float64
		)
		err := rows.Scan(&e.Path, &e.Name, &e.ParentPath, &isDir, &e.Size, &mtimeUnix, &inodeRaw, &mode, &localOnly, &e.Version.Incarnation, &e.Version.Revision, &mtimeNsec, &ctimeNs, &rank)
		if err != nil {
			return nil, err
		}
		e.Inode = uint64(inodeRaw)
		e.IsDir = isDir != 0
		e.restoreMtime(mtimeUnix, mtimeNsec)
		e.restoreCtime(ctimeNs)
		e.Mode = fs.FileMode(mode)
		if e.IsDir {
			e.Mode |= fs.ModeDir
		}
		e.LocalOnly = localOnly != 0
		e.Version.Path = e.Path
		results = append(results, SearchResult{Entry: &e, Rank: rank})
	}
	return results, rows.Err()
}

// RebuildFTS rebuilds the FTS5 index from the entries table.
// Call this after a bulk data load where triggers may not have fired
// (e.g. initial startup with a pre-existing database).
func (s *Store) RebuildFTS() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	// Count the full reindex so tests can assert a large post-init delta did
	// NOT take this path (the QA-40 stall). Incremented under writeMu.
	s.ftsFullRebuilds.Add(1)

	// Keep delete-all, reinsert, pending-marker clear, and the durable epoch in
	// one transaction. Without this, a crash after delete-all could leave an
	// empty index carrying a previously-current epoch and the next boot would
	// incorrectly skip repair.
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("fts rebuild begin: %w", err)
	}
	defer tx.Rollback()

	// Delete all FTS content, then re-insert from entries table.
	if _, err := tx.Exec(`INSERT INTO entries_fts(entries_fts) VALUES('delete-all')`); err != nil {
		return fmt.Errorf("fts delete-all: %w", err)
	}
	if _, err := tx.Exec(`INSERT INTO entries_fts(rowid, name, path) SELECT rowid, name, path FROM entries`); err != nil {
		return fmt.Errorf("fts rebuild: %w", err)
	}
	// A full rebuild indexes EVERY entries row, so nothing is un-indexed
	// afterward — clear the deferral backlog so the pending count is honest (0)
	// and the compactor does no redundant re-index work. Safe: the FTS now
	// covers every row these markers pointed at. No-op when the table is empty
	// (flag-off). This runs under writeMu so it is atomic w.r.t. the write path.
	if _, err := tx.Exec(`DELETE FROM fts_pending`); err != nil {
		return fmt.Errorf("fts clear pending: %w", err)
	}
	if _, err := tx.Exec(
		`INSERT INTO store_meta (key, value) VALUES (?, ?)
		 ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		ftsIndexEpochKey, ftsIndexEpoch,
	); err != nil {
		return fmt.Errorf("fts persist index epoch: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("fts rebuild commit: %w", err)
	}
	return nil
}

// CountPendingFTS returns how many entries rows are awaiting deferred FTS
// indexing (the JM_FTS_DEFER backlog). The bridge/UI can surface this as
// "indexing N…" so a user sees that a just-created file is not yet searchable.
// Always 0 when the deferral flag is off (fts_pending stays empty). Cheap: a
// COUNT over a small PK-only table. Does NOT take writeMu — it is a read.
func (s *Store) CountPendingFTS() (int, error) {
	var n int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM fts_pending`).Scan(&n); err != nil {
		return 0, fmt.Errorf("count pending fts: %w", err)
	}
	return n, nil
}

// wakeFTSCompactor nudges the background compactor to drain fts_pending now
// rather than on its next ticker, so a just-created file becomes searchable
// within a compact batch. No-op when the deferral flag is off (ftsWake is nil).
// Non-blocking and coalesced: a already-buffered wake is left as-is.
func (s *Store) wakeFTSCompactor() {
	if s.ftsWake == nil {
		return
	}
	select {
	case s.ftsWake <- struct{}{}:
	default:
	}
}

// ftsCompactorLoop is the background goroutine (started in Open only when
// JM_FTS_DEFER is on) that catches up the deferred FTS index off the write
// path. It drains fts_pending in COALESCED, BOUNDED batches so it never starves
// foreground NFS serving or reconcile:
//
//   - Each batch holds writeMu for ONE tx that indexes at most ftsCompactBatch
//     (~256) rows, then releases it. Between batches it sleeps
//     ftsCompactIdleSleep so foreground writers run unblocked in the gap — the
//     yield window. A large backlog drains as many short bursts, never one long
//     writeMu hold (contrast RebuildFTS's whole-catalog reindex, the QA-40
//     stall this lever specifically avoids on the write path).
//   - When the backlog is empty it blocks on a ticker (ftsCompactTick) or an
//     explicit wake (ftsWake) from the write path, so it consumes ~nothing when
//     idle yet reacts within a batch to a fresh write.
//   - It exits promptly when ftsStop is closed (Close), signalling via
//     ftsCompactorDone.
func (s *Store) ftsCompactorLoop() {
	defer close(s.ftsCompactorDone)

	ticker := time.NewTicker(ftsCompactTick)
	defer ticker.Stop()

	for {
		// Drain the current backlog in bounded bursts, yielding writeMu between
		// each so foreground writers are never blocked for more than one batch.
		for {
			select {
			case <-s.ftsStop:
				return
			default:
			}
			n, err := s.compactFTSBatch(ftsCompactBatch)
			if err != nil {
				// Fail-open: a compactor error must never wedge the store or the
				// mount. The markers remain durable; the next tick retries, and
				// a boot RebuildFTS is the ultimate backstop. Back off a tick so
				// we don't hot-loop on a persistent error.
				log.Printf("[metadata] fts compactor batch error (will retry): %v", err)
				break
			}
			if n == 0 {
				break // backlog drained
			}
			// Yield: release the CPU and let foreground writers take writeMu
			// before the next burst. writeMu is NOT held here.
			if ftsCompactIdleSleep > 0 {
				select {
				case <-s.ftsStop:
					return
				case <-time.After(ftsCompactIdleSleep):
				}
			}
			if n < ftsCompactBatch {
				break // partial batch → backlog is (near) empty; wait for a signal
			}
		}

		// Backlog empty: wait for the next tick, an explicit wake, or stop.
		select {
		case <-s.ftsStop:
			return
		case <-ticker.C:
		case <-s.ftsWake:
		}
	}
}

// compactFTSBatch indexes up to limit pending rows in ONE writeMu-held tx and
// returns how many pending markers it consumed (indexed OR skipped-and-cleared).
// A pending rowid whose entries row has since vanished is skipped and its marker
// deleted (no-op index). Bounded so it never holds writeMu for unbounded time.
func (s *Store) compactFTSBatch(limit int) (int, error) {
	if limit <= 0 {
		limit = 1
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	// Snapshot a bounded slice of pending rowids. LIMIT keeps the tx small.
	rows, err := s.db.Query(`SELECT rowid FROM fts_pending ORDER BY rowid LIMIT ?`, limit)
	if err != nil {
		return 0, fmt.Errorf("compact select pending: %w", err)
	}
	var pending []int64
	for rows.Next() {
		var rid int64
		if err := rows.Scan(&rid); err != nil {
			rows.Close()
			return 0, fmt.Errorf("compact scan pending: %w", err)
		}
		pending = append(pending, rid)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("compact iterate pending: %w", err)
	}
	rows.Close()
	if len(pending) == 0 {
		return 0, nil
	}

	tx, err := s.db.Begin()
	if err != nil {
		return 0, fmt.Errorf("compact begin: %w", err)
	}

	for _, rid := range pending {
		// Look up the row's current name+path. If the row vanished (deleted
		// meanwhile — though a synchronous DELETE FROM fts_pending on delete
		// should have removed the marker already), skip the trigram insert; the
		// marker is deleted below regardless, so a stale marker self-heals.
		var name, p string
		switch scanErr := tx.QueryRow(`SELECT name, path FROM entries WHERE rowid = ?`, rid).Scan(&name, &p); scanErr {
		case nil:
			// External-content INSERT is idempotent enough for our needs: the
			// row was NOT indexed on the write path (only marked pending), and
			// any old-rowid trigrams were deleted synchronously there, so this
			// is a first index of this rowid's current name+path. If a boot
			// RebuildFTS already indexed it, we re-insert — an external-content
			// duplicate the integrity-check tolerates, and RebuildFTS would
			// also have cleared the marker, so this path is not normally hit.
			if _, err := tx.Exec(
				`INSERT INTO entries_fts(rowid, name, path) VALUES(?, ?, ?)`,
				rid, name, p); err != nil {
				tx.Rollback()
				return 0, fmt.Errorf("compact index rowid %d: %w", rid, err)
			}
		case sql.ErrNoRows:
			// Row gone; nothing to index. Marker cleared below (self-heal).
		default:
			tx.Rollback()
			return 0, fmt.Errorf("compact read rowid %d: %w", rid, scanErr)
		}
		if _, err := tx.Exec(`DELETE FROM fts_pending WHERE rowid = ?`, rid); err != nil {
			tx.Rollback()
			return 0, fmt.Errorf("compact clear marker %d: %w", rid, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("compact commit: %w", err)
	}
	s.ftsCompactedBatches.Add(1)
	return len(pending), nil
}

// drainFTSPendingForTest synchronously compacts the ENTIRE pending backlog and
// returns the total number of markers consumed. Test-only helper so a test can
// deterministically await full catch-up without racing the ticker. Not used in
// production (the background loop handles catch-up there).
func (s *Store) drainFTSPendingForTest() (int, error) {
	total := 0
	for {
		n, err := s.compactFTSBatch(ftsCompactBatch)
		if err != nil {
			return total, err
		}
		total += n
		if n == 0 {
			return total, nil
		}
	}
}

// DeletePaths removes multiple entries by path in a single transaction.
func (s *Store) DeletePaths(paths []string) error {
	if len(paths) == 0 {
		return nil
	}

	s.writeMu.Lock()
	// Remember the cache incarnation each delete is allowed to remove. Durable
	// writers are serialized by writeMu, but cache-only publications may still
	// replace an entry after this snapshot and before the cache cleanup below.
	// Keep each mu hold bounded just like the cleanup loop.
	observedEntries := make([]*Entry, len(paths))
	observedVisibility := make([]time.Time, len(paths))
	observedVisibilityPresent := make([]bool, len(paths))
	for i := 0; i < len(paths); i += cacheMutationChunk {
		end := i + cacheMutationChunk
		if end > len(paths) {
			end = len(paths)
		}
		s.mu.RLock()
		for j, p := range paths[i:end] {
			observedEntries[i+j] = s.pathCache[p]
			observedVisibility[i+j], observedVisibilityPresent[i+j] = s.dirVisibilityMtime[p]
		}
		s.mu.RUnlock()
	}

	tx, err := s.db.Begin()
	if err != nil {
		s.writeMu.Unlock()
		return err
	}

	for _, p := range paths {
		// Read rowid+name+path BEFORE deleting so we can remove the matching
		// external-content FTS tokens. entries_fts has NO triggers (QA-40), so
		// a bare DELETE orphans its FTS rows; once SQLite reuses the rowid for
		// a new INSERT OR REPLACE, a stale token resolves to an unrelated file
		// (wrong search hit) and violates the FTS5 integrity invariant. Mirror
		// Delete()'s proven per-row 'delete' op.
		var oldRowid int64
		var oldName, oldPath string
		hadOld := false
		switch scanErr := tx.QueryRow(`SELECT rowid, name, path FROM entries WHERE path = ?`, p).Scan(&oldRowid, &oldName, &oldPath); scanErr {
		case nil:
			hadOld = true
		case sql.ErrNoRows:
			// nothing indexed for this path
		default:
			tx.Rollback()
			s.writeMu.Unlock()
			return scanErr
		}
		if _, err := tx.Exec(`DELETE FROM entries WHERE path = ?`, p); err != nil {
			tx.Rollback()
			s.writeMu.Unlock()
			return err
		}
		if hadOld {
			// Same rowid-state-aware removal as Delete(): 'delete' if indexed,
			// else clear the pending marker (never 'delete' un-inserted tokens).
			if err := ftsDeleteOldRowid(tx, oldRowid, oldName, oldPath, s.ftsDefer); err != nil {
				tx.Rollback()
				s.writeMu.Unlock()
				return err
			}
		}
	}

	if err := tx.Commit(); err != nil {
		s.writeMu.Unlock()
		return err
	}
	if s.deletePathsAfterCommitHook != nil {
		s.deletePathsAfterCommitHook()
	}

	// DRAIN-LATENCY tail fix: chunk the in-memory removal the same way as
	// BulkInsert's rebuild loop. The periodic reconcile's prune (toDelete) can
	// carry a large delta under a sustained drain; holding s.mu.Lock across the
	// whole set parks every concurrent serve RLock for the full pass. Releasing
	// the lock between bounded chunks lets NFS LOOKUP/GETATTR/READDIR interleave.
	// Each removal is independent; a reader between chunks sees a consistent
	// prefix removed and the rest still present — never a partial/torn entry.
	for i := 0; i < len(paths); i += cacheMutationChunk {
		end := i + cacheMutationChunk
		if end > len(paths) {
			end = len(paths)
		}
		s.mu.Lock()
		for j, p := range paths[i:end] {
			observed := observedEntries[i+j]
			if e, ok := s.pathCache[p]; ok && e == observed {
				// QA-25: see Delete.
				if cur, inodeOk := s.inodeCache[e.Inode]; inodeOk && cur == e {
					delete(s.inodeCache, e.Inode)
				}
				s.removeFromChildrenIdx(e)
				// QA-30 Layer B: shadow for possible recovery (see Delete).
				s.shadowEvictedLocked(e)
				s.subtreeRemoveLocked(e) // INSTANT-NAV #2
				delete(s.pathCache, p)
			}
			if observedVisibilityPresent[i+j] {
				if current, ok := s.dirVisibilityMtime[p]; ok && current == observedVisibility[i+j] {
					delete(s.dirVisibilityMtime, p)
				}
			}
			s.notePathDeletedLocked(p)
		}
		s.mu.Unlock()
	}
	s.writeMu.Unlock()

	return nil
}

// CacheStats returns the current size of the path and inode caches.
func (s *Store) CacheStats() (pathCacheSize, inodeCacheSize int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.pathCache), len(s.inodeCache)
}

// evictOldest trims the caches to maxCacheSize by removing the entries
// with the oldest mtime. Must be called with s.mu held for writing.
//
// QA-18 defense (2026-05-17): directories are always retained. Losing
// a file entry to LRU just means the next access fabricates a fresh
// synthetic handle via ToHandle; harmless. Losing a DIRECTORY entry
// is high-impact: ToHandle's fallback historically hardcoded IsDir=false
// (now Lstat-corrected, but still slower), and any in-flight LOOKUP
// for the dir in the eviction window can race with the re-fabrication.
// Dir count is typically O(thousands) vs file count O(millions), so
// the memory cost of pinning all dirs is negligible.
func (s *Store) evictOldest() {
	if s.maxCacheSize <= 0 || len(s.pathCache) <= s.maxCacheSize {
		return
	}

	// Split entries: directories always retained, files sorted by mtime.
	// QA-30 (2026-05-25): pinned files are also always retained, regardless
	// of mtime budget. Evicting a pinned file's entry causes its kernel-
	// cached NFS handle to surface as ESTALE on next access — DaVinci
	// treats the media as offline mid-edit. Pinning is the user's explicit
	// contract that the file stay available; honoring it through eviction
	// is non-negotiable.
	//
	// QA-30 Layer B code review HIGH-2 (2026-05-25): the pinned set is
	// PRE-FETCHED by the caller (BulkInsert/rebuildCaches) BEFORE the
	// caller acquired s.mu — passed in via s.pinnedSetForEviction. Holding
	// s.mu (the hot NFS-cache lock) across a SQLite query against the
	// pin store could stall every concurrent LookupByInode/LookupByPath
	// up to 30 s (SQLite busy_timeout). The pre-fetch sidesteps that.
	//
	// Fail-safe on pin-checker error: if the pre-fetch failed (caller set
	// pinnedSetErr), SKIP eviction entirely rather than risk evicting
	// pinned entries. The cache will exceed maxCacheSize for one cycle;
	// the next BulkInsert/rebuild retries.
	if s.pinnedSetErr != nil {
		log.Printf("[metadata] evictOldest: pin-checker error, skipping eviction this cycle: %v", s.pinnedSetErr)
		s.pinnedSetForEviction = nil
		s.pinnedSetErr = nil
		return
	}
	pinned := s.pinnedSetForEviction
	if pinned == nil {
		// Caller didn't pre-fetch (legacy path or test). Fail-safe.
		pinned = map[string]struct{}{}
	}
	s.pinnedSetForEviction = nil
	dirs := make([]*Entry, 0, len(s.pathCache)/16)
	pinnedFiles := make([]*Entry, 0, len(pinned))
	files := make([]*Entry, 0, len(s.pathCache))
	for _, e := range s.pathCache {
		switch {
		case e.IsDir:
			dirs = append(dirs, e)
		case isPinned(pinned, e.Path):
			pinnedFiles = append(pinnedFiles, e)
		default:
			files = append(files, e)
		}
	}
	sort.Slice(files, func(i, j int) bool {
		return files[i].Mtime.After(files[j].Mtime)
	})

	// Budget: keep all dirs + all pinned files + as many newest non-pinned
	// files as fit. If dirs+pinned alone exceed maxCacheSize (pathological),
	// keep them all anyway (the alternative — evicting them — re-introduces
	// the bug we're trying to prevent).
	mandatory := len(dirs) + len(pinnedFiles)
	fileBudget := s.maxCacheSize - mandatory
	if fileBudget < 0 {
		fileBudget = 0
	}
	if fileBudget > len(files) {
		fileBudget = len(files)
	}

	newPathCache := make(map[string]*Entry, mandatory+fileBudget)
	newInodeCache := make(map[uint64]*Entry, mandatory+fileBudget)
	newChildrenIdx := make(map[string]map[string]*Entry)
	addEntry := func(e *Entry) {
		newPathCache[e.Path] = e
		newInodeCache[e.Inode] = e
		children, ok := newChildrenIdx[e.ParentPath]
		if !ok {
			children = make(map[string]*Entry)
			newChildrenIdx[e.ParentPath] = children
		}
		children[e.Path] = e
	}
	for _, e := range dirs {
		addEntry(e)
	}
	for _, e := range pinnedFiles {
		addEntry(e)
	}
	for i := 0; i < fileBudget; i++ {
		addEntry(files[i])
	}

	// QA-30 Layer B: shadow every entry that was dropped by this eviction
	// so FromHandle can recover if FUSE proves they still exist. Iterate
	// the OLD pathCache (still in scope until we replace it) and shadow
	// anything that didn't make it into newPathCache.
	//
	// INSTANT-NAV #2: a dropped entry leaves pathCache, so its aggregate
	// contribution is subtracted here too — the invariant tracks what the
	// RAM mirror currently holds. (Production no-op: eviction never fires at
	// ~300k entries vs the 500k budget; dirs are always retained, so the
	// aggregate keys themselves stay valid.) A later re-insert of the same
	// path re-adds exactly once via subtreeUpsertLocked(old=nil, e).
	for path, e := range s.pathCache {
		if _, kept := newPathCache[path]; !kept {
			if s.cacheEvicted.CompareAndSwap(false, true) {
				log.Printf("metadata: RAM shadow reached its bound; serving evicted metadata from the local SQLite mirror")
			}
			s.shadowEvictedLocked(e)
			s.subtreeRemoveLocked(e)
		}
	}

	s.pathCache = newPathCache
	s.inodeCache = newInodeCache
	s.childrenIdx = newChildrenIdx
}

// rebuildCaches loads the entries that fit the RAM bound from SQLite into the
// in-memory caches (boot_load.go).
func (s *Store) rebuildCaches() error {
	iCache := make(map[uint64]*Entry)
	pCache := make(map[string]*Entry)
	cIdx := make(map[string]map[string]*Entry)
	partial, err := s.residentEntries(func(e *Entry) {
		iCache[e.Inode] = e
		pCache[e.Path] = e
		children, ok := cIdx[e.ParentPath]
		if !ok {
			children = make(map[string]*Entry)
			cIdx[e.ParentPath] = children
		}
		children[e.Path] = e
	})
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.inodeCache = iCache
	s.pathCache = pCache
	s.childrenIdx = cIdx
	if partial {
		s.cacheEvicted.Store(true) // before anyone sees the partial index
		log.Printf("metadata: RAM shadow holds %d entries; the others are served from the local SQLite mirror", len(pCache))
	}
	s.evictOldest()
	// Recalled metadata is a fresh RAM publication. This identity is process-local;
	// cached bytes still require a new complete read and descriptor validation.
	for _, e := range s.pathCache {
		s.markCachePublicationLocked(e)
	}
	// INSTANT-NAV #2: the caches were replaced wholesale (boot / full rebuild
	// from SQLite), so recompute the subtree aggregates in one O(N×depth)
	// pass over the FINAL pathCache — after evictOldest, so the pass sees
	// exactly the serving state. (evictOldest's own per-drop subtractions
	// above ran against the superseded maps; this recompute replaces them.)
	s.recomputeSubtreeAggregatesLocked()
	return nil
}

// MakeEntry is a convenience constructor.
func MakeEntry(entryPath string, isDir bool, size int64, mtime time.Time, inode uint64) *Entry {
	var mode fs.FileMode = 0644
	if isDir {
		mode = 0755 | fs.ModeDir
	}
	e := &Entry{
		Path:       entryPath,
		Name:       path.Base(entryPath),
		ParentPath: path.Dir(entryPath),
		IsDir:      isDir,
		Size:       size,
		Mtime:      mtime,
		Inode:      inode,
		Mode:       mode,
	}
	e.prepareGetAttrCache()
	return e
}

type scanner interface {
	Scan(dest ...any) error
}

func scanEntry(s scanner) (*Entry, error) {
	var (
		e         Entry
		isDir     int
		mtimeUnix int64
		mtimeNsec sql.NullInt64
		ctimeNs   sql.NullInt64
		inodeRaw  int64 // SQLite stores uint64 as int64; high-bit inodes become negative
		mode      uint32
		localOnly int
	)
	err := s.Scan(&e.Path, &e.Name, &e.ParentPath, &isDir, &e.Size, &mtimeUnix, &inodeRaw, &mode, &localOnly, &e.Version.Incarnation, &e.Version.Revision, &mtimeNsec, &ctimeNs)
	if err != nil {
		return nil, err
	}
	e.Inode = uint64(inodeRaw) // reinterpret bits — negative int64 → high-bit uint64
	e.IsDir = isDir != 0
	e.restoreMtime(mtimeUnix, mtimeNsec)
	e.restoreCtime(ctimeNs)
	e.Mode = fs.FileMode(mode)
	if e.IsDir {
		e.Mode |= fs.ModeDir
	}
	e.LocalOnly = localOnly != 0
	e.Version.Path = e.Path
	e.prepareGetAttrCache()
	return &e, nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// addToChildrenIdx adds an entry to the children index. Must be called with s.mu held for writing.
func (s *Store) addToChildrenIdx(e *Entry) {
	children, ok := s.childrenIdx[e.ParentPath]
	if !ok {
		children = make(map[string]*Entry)
		s.childrenIdx[e.ParentPath] = children
	}
	children[e.Path] = e
}

// removeFromChildrenIdx removes an entry from the children index. Must be called with s.mu held for writing.
func (s *Store) removeFromChildrenIdx(e *Entry) {
	if children, ok := s.childrenIdx[e.ParentPath]; ok {
		delete(children, e.Path)
		if len(children) == 0 {
			delete(s.childrenIdx, e.ParentPath)
		}
	}
}
