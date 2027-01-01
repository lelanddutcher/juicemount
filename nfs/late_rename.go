package nfs

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/liveness"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A RENAME THAT HEARD "TRY LATER".
//
// While the upload of a program's new file is under way, its name is taken, and a rename
// of it over the document is told to try later. On a slow link that goes on for minutes:
// macOS sends the same request again every 4 to 30 seconds. The program decided when it
// asked first. What a teammate puts at the name after that, it has never seen.
//
// Each try reads the file list again. By then the list can show the teammate's version,
// and a rename replaces what the list shows (rename_known.go): the version was gone, with
// no conflict copy. So the first try writes down what this Mac showed at both names, and
// a later one goes by that:
//
//	the new name has a teammate's version   it stays, and the program's file goes to a
//	                                        conflict copy beside it
//	the old name has one                    it moves, as asked. The program deletes it
//	                                        next, and then it is kept (moved_away.go)
//
// A change that this Mac made itself is no teammate's: what was written down follows it.
// "Itself" needs a proof, and the same length and date are none:
//
//	a save that waits at the name       the row is this Mac's alone, or the queue has it
//	an upload that arrived              the number, the length and the exact date of the
//	                                    file as that upload left it (metadata/uploaded_as.go),
//	                                    and waiting renames advance on verified completion
//	a rename                            told when it is done (moved)
//	a write, a cut, a date              told when it is done (changedHere / changedHereVerified),
//	                                    with exact confirmed server metadata and post-op proof,
//	                                    and only for a version that has not diverged
//
// Once any retry observes divergence on a side, that divergence stays latched until a
// verified whole-file replacement by this Mac replaces it. Without a proof the version at
// the name keeps it, and the save goes beside it.
//
// Remembered first-try observations are keyed by stable parent folder inodes and base
// names (so renaming a parent or ancestor folder does not break matching) and persisted
// in the spool SQLite DB for their 2-minute TTL so an app restart mid-storm preserves
// them.

const (
	// firstTryKept is longer than macOS waits between two tries (30 s). A program that
	// gave up, and asks for the same rename again in that time, gets a conflict copy at
	// worst.
	firstTryKept     = 2 * time.Minute
	firstTryMax      = 4096
	rekeyedFolderMax = 1024
	// lateRenameProbeTimeout bounds opportunistic server stats and content hashes in
	// captureTracked and contentChangedOnServer so a dead or stalled link never holds
	// an NFS RENAME RPC.
	lateRenameProbeTimeout = 200 * time.Millisecond
	// proofBlockSize is the block granularity of per-block SHA-256 digests kept for
	// tracked files so sequential in-place WRITEs verify only touched blocks instead of
	// re-reading the entire file on every RPC.
	proofBlockSize int64 = 256 << 10
)

// hashProbeSem bounds concurrent background goroutines spawned by
// hashServerFileBounded so a stalled FUSE mount cannot accumulate goroutines.
var hashProbeSem = make(chan struct{}, 8)

// testHashServerReadDelay, when non-nil, is called inside hashServerFileBounded
// before reading bytes so tests can deterministically exercise read timeouts.
var testHashServerReadDelay atomic.Pointer[func(ctx context.Context, rel string)]

// trackedBlocks holds an immutable per-block SHA-256 snapshot of a file's bytes.
type trackedBlocks struct {
	size   int64
	hashes [][32]byte
}

func numProofBlocks(size int64) int {
	if size <= 0 {
		return 0
	}
	return int((size + proofBlockSize - 1) / proofBlockSize)
}

func clampProofBlockLen(rem int64) int64 {
	if rem <= 0 {
		return 0
	}
	if rem > proofBlockSize {
		return proofBlockSize
	}
	return rem
}

func (b *trackedBlocks) rootHash() [32]byte {
	h := sha256.New()
	var sz [8]byte
	binary.LittleEndian.PutUint64(sz[:], uint64(b.size))
	h.Write(sz[:])
	for i := range b.hashes {
		h.Write(b.hashes[i][:])
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func (b *trackedBlocks) equal(other *trackedBlocks) bool {
	if b == nil || other == nil || b.size != other.size || len(b.hashes) != len(other.hashes) {
		return false
	}
	for i := range b.hashes {
		if b.hashes[i] != other.hashes[i] {
			return false
		}
	}
	return true
}

var (
	zeroFullBlockOnce sync.Once
	zeroFullBlockHash [32]byte
)

func zeroBlockHash(length int64) [32]byte {
	if length == proofBlockSize {
		zeroFullBlockOnce.Do(func() {
			zeroFullBlockHash = sha256.Sum256(make([]byte, proofBlockSize))
		})
		return zeroFullBlockHash
	}
	return sha256.Sum256(make([]byte, length))
}

// trackedInfo holds divergence and server-side content evidence for one side of a
// remembered rename, independent of displayed modification time.
type trackedInfo struct {
	theirs           bool               // latched once a retry observes a teammate's version
	latchedUploadSeq uint64             // upload seq when theirs was latched; older notes cannot clear theirs
	ctimeNs          int64              // server ctime of the tracked version (0: unknown)
	sha256           [32]byte           // content digest (whole-file when blocks == nil; rootHash when blocks != nil)
	hasHash          bool               // sha256/blocks content digest is recorded
	blocks           *trackedBlocks     // per-256 KiB block digests when captured/updated in place
	unverified       bool               // untouched blocks have not yet been re-read after a partial write
	probed           bool               // server evidence was captured for this tracked version
	wantEvidence     bool               // regular server file that needs evidence before trusting feed updates
	feedSeq          uint64             // store.FeedTouchSeq(inode) when first tracked
	trackedAtNs      int64              // wall-clock timestamp (UnixNano) when this version was first tracked
	hadWaitingSave   bool               // try 1 of REMOVE observed an active waiting local save at this name
	waitingBase      metadata.SpoolBase // server base beneath that waiting save at try 1
}

// lateRenameEnd identifies one side of a remembered rename by its stable parent
// directory inode and base name so renaming a parent or ancestor folder does not
// break recognition of a prior first-try observation. fallbackDir is set only when
// the parent directory is absent from the mirror (parentIno == 0).
type lateRenameEnd struct {
	parentIno   uint64
	fallbackDir string
	name        string
}

type lateRenameKey struct {
	principal string
	from      lateRenameEnd
	to        lateRenameEnd
}

func (e lateRenameEnd) empty() bool {
	return e.parentIno == 0 && e.fallbackDir == "" && e.name == ""
}

func (k lateRenameKey) isRemove() bool {
	return k.to.empty()
}

// firstTry is what this Mac showed at the names of a rename when a program first asked
// for it. nil: nothing.
type firstTry struct {
	source, dest  *metadata.Entry
	sourceInfo    trackedInfo
	destInfo      trackedInfo
	firstInFlight bool      // true until the client has actually been told "try later"
	persisted     bool      // true once persisted (or loaded) in the spool SQLite DB
	gen           uint64    // monotonic mutation generation for ordered DB sync
	at            time.Time // of the last answer
}

type dbLateRename struct {
	gen         uint64
	expiresAtNs int64
}

type firstTries struct {
	mu           sync.Mutex
	all          map[lateRenameKey]firstTry
	count        atomic.Int32
	nextGen      uint64
	rekeyed      map[uint64]uint64 // materialized folder oldIno -> newIno
	rekeyedOrder []uint64
	// told counts the words about this Mac's own changes (moved, follow, uploaded). A try
	// that read the rows before such a word must not write them down after it.
	told uint64
	now  func() time.Time // tests only

	// persistMu serializes spool SQLite syncs and guards inDB/lastPrune.
	// Never acquired while holding mu; lock order is persistMu -> mu.
	persistMu sync.Mutex
	inDB      map[lateRenameKey]dbLateRename
	lastPrune time.Time
}

func (f *firstTries) clock() time.Time {
	if f.now != nil {
		return f.now()
	}
	return time.Now()
}

func (f *firstTries) canonicalInoLocked(ino uint64) uint64 {
	if ino <= 1 || len(f.rekeyed) == 0 {
		return ino
	}
	for range 8 {
		next, ok := f.rekeyed[ino]
		if !ok || next <= 1 || next == ino {
			break
		}
		ino = next
	}
	return ino
}

func (f *firstTries) canonicalEndLocked(end lateRenameEnd) lateRenameEnd {
	if end.parentIno > 1 && len(f.rekeyed) > 0 {
		end.parentIno = f.canonicalInoLocked(end.parentIno)
	}
	return end
}

func (f *firstTries) canonicalKeyLocked(key lateRenameKey) lateRenameKey {
	if len(f.rekeyed) == 0 {
		return key
	}
	key.from = f.canonicalEndLocked(key.from)
	key.to = f.canonicalEndLocked(key.to)
	return key
}

func (f *firstTries) recordRekeyLocked(oldIno, newIno uint64) {
	if oldIno <= 1 || newIno <= 1 || oldIno == newIno {
		return
	}
	// Resolve target and guard against cycles.
	target := f.canonicalInoLocked(newIno)
	if target == oldIno {
		return
	}
	if f.rekeyed == nil {
		f.rekeyed = make(map[uint64]uint64)
	}
	if _, existed := f.rekeyed[oldIno]; !existed {
		f.rekeyedOrder = append(f.rekeyedOrder, oldIno)
		for len(f.rekeyedOrder) > rekeyedFolderMax {
			evict := f.rekeyedOrder[0]
			f.rekeyedOrder = f.rekeyedOrder[1:]
			delete(f.rekeyed, evict)
		}
	}
	f.rekeyed[oldIno] = target
}

func (f *firstTries) of(key lateRenameKey) (firstTry, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key = f.canonicalKeyLocked(key)
	was, ok := f.all[key]
	return was, ok && f.clock().Sub(was.at) < firstTryKept
}

func (f *firstTries) words() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.told
}

// put writes was down. false: this Mac told of a change of its own since told was read
// (words), and was can be from before it. always: it is written down all the same.
func (f *firstTries) put(key lateRenameKey, was firstTry, told uint64, always bool) bool {
	ok, _ := f.putTrack(key, was, told, always)
	return ok
}

func (f *firstTries) putTrack(key lateRenameKey, was firstTry, told uint64, always bool) (bool, []lateRenameKey) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.told != told && !always {
		return false, nil
	}
	key = f.canonicalKeyLocked(key)
	was.at = f.clock()
	if f.all == nil {
		f.all = make(map[lateRenameKey]firstTry)
	}
	var syncKeys []lateRenameKey
	if old, ok := f.all[key]; ok {
		if old.persisted && !was.persisted {
			// Overwriting an expired persisted entry with a fresh unpersisted first try:
			// sync so the stale DB row is removed.
			syncKeys = append(syncKeys, key)
		}
	} else if len(f.all) >= firstTryMax {
		for k, old := range f.all {
			if was.at.Sub(old.at) >= firstTryKept {
				delete(f.all, k)
				if old.persisted {
					syncKeys = append(syncKeys, k)
				}
			}
		}
		if len(f.all) >= firstTryMax {
			f.count.Store(int32(len(f.all)))
			return true, syncKeys
		}
	}
	f.nextGen++
	was.gen = f.nextGen
	f.all[key] = was
	f.count.Store(int32(len(f.all)))
	if was.persisted {
		syncKeys = append(syncKeys, key)
	}
	return true, syncKeys
}

// markWaited clears firstInFlight when a foreground rename or remove waited
// inside runNamespaceOperationUntil (e.g. SAVE-41 ending-upload wait) so
// teammateSince / teammateSinceRemove still checks for teammate edits that
// arrived during the wait.
func (f *firstTries) markWaited(key lateRenameKey) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key = f.canonicalKeyLocked(key)
	if was, ok := f.all[key]; ok && was.firstInFlight {
		was.firstInFlight = false
		f.all[key] = was
	}
}

// answered ends the memory of a rename, unless the client was told to try later.
// It reports whether the rename remains remembered.
func (f *firstTries) answered(key lateRenameKey, err error) bool {
	keep, _ := f.answeredTrack(key, err)
	return keep
}

func (f *firstTries) answeredTrack(key lateRenameKey, err error) (keep, needSync bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key = f.canonicalKeyLocked(key)
	was, ok := f.all[key]
	if !ok {
		return false, false
	}
	if !errors.Is(err, errFUSETimeout) && !errors.Is(err, nfslib.ErrBackendBlip) && !errors.Is(err, syscall.EAGAIN) {
		delete(f.all, key)
		f.count.Store(int32(len(f.all)))
		return false, was.persisted
	}
	was.firstInFlight = false
	was.persisted = true
	was.at = f.clock()
	f.nextGen++
	was.gen = f.nextGen
	f.all[key] = was
	return true, true
}

// moved says that this Mac renamed from to to, which now shows row. nil: it shows another
// file than the one that was renamed.
func (f *firstTries) moved(from, to lateRenameEnd, row *metadata.Entry) {
	f.movedWithInfo(from, to, row, trackedInfo{}, false, false)
}

func (f *firstTries) movedWithInfo(from, to lateRenameEnd, row *metadata.Entry, info trackedInfo, heldFrom, toWaiting bool) []lateRenameKey {
	f.mu.Lock()
	defer f.mu.Unlock()
	from = f.canonicalEndLocked(from)
	to = f.canonicalEndLocked(to)
	f.told++
	var dirty []lateRenameKey
	for key, was := range f.all {
		switch {
		case !key.to.empty() && key.to == from:
			if heldFrom {
				continue // the server's file still holds from (hidden_names.go)
			}
			was.dest, was.destInfo = nil, trackedInfo{}
		case key.isRemove() && key.from == from:
			if heldFrom {
				continue // the server's file still holds from (hidden_names.go)
			}
			was.source, was.sourceInfo = nil, trackedInfo{}
		case row == nil:
			continue
		case !key.to.empty() && key.to == to:
			was.dest, was.destInfo = row, info
		case key.from == to:
			if key.isRemove() && toWaiting && (was.source == nil || was.sourceInfo.wantEvidence || was.sourceInfo.theirs || was.sourceInfo.hadWaitingSave) {
				continue // waiting save moved onto name; preserve original try-1 server file (or nil / waitingBase)
			}
			was.source, was.sourceInfo = row, info
		default:
			continue
		}
		f.nextGen++
		was.gen = f.nextGen
		f.all[key] = was
		if was.persisted {
			dirty = append(dirty, key)
		}
	}
	return dirty
}

// follow tells every remembered rename what this Mac did at end: next gets what is written
// down for end, and returns what to write down now.
func (f *firstTries) follow(end lateRenameEnd, next func(was *metadata.Entry) *metadata.Entry) {
	f.followInfo(end, func(was *metadata.Entry, info trackedInfo) (*metadata.Entry, trackedInfo, bool) {
		after := next(was)
		if after == was {
			return was, info, false
		}
		return after, info, true
	})
}

func (f *firstTries) followInfo(end lateRenameEnd, next func(was *metadata.Entry, info trackedInfo) (*metadata.Entry, trackedInfo, bool)) []lateRenameKey {
	f.mu.Lock()
	defer f.mu.Unlock()
	end = f.canonicalEndLocked(end)
	now := f.clock()
	var dirty []lateRenameKey
	for key, was := range f.all {
		if now.Sub(was.at) >= firstTryKept {
			delete(f.all, key) // or one rename that a program gave up costs every WRITE a row
			if was.persisted {
				dirty = append(dirty, key)
			}
			continue
		}
		changed := false
		if !key.to.empty() && key.to == end {
			row, info, ok := next(was.dest, was.destInfo)
			if ok {
				was.dest, was.destInfo = row, info
				changed = true
			}
		}
		if key.from == end {
			row, info, ok := next(was.source, was.sourceInfo)
			if ok {
				was.source, was.sourceInfo = row, info
				changed = true
			}
		}
		if changed {
			f.nextGen++
			was.gen = f.nextGen
			f.all[key] = was
			f.told++
			if was.persisted {
				dirty = append(dirty, key)
			}
		}
	}
	f.count.Store(int32(len(f.all)))
	return dirty
}

func (f *firstTries) latchTheirs(key lateRenameKey, isSource bool, uploadSeq uint64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	key = f.canonicalKeyLocked(key)
	was, ok := f.all[key]
	if !ok {
		return false
	}
	changed := false
	if isSource && !was.sourceInfo.theirs {
		was.sourceInfo.theirs = true
		was.sourceInfo.latchedUploadSeq = uploadSeq
		changed = true
	}
	if !isSource && !key.to.empty() && !was.destInfo.theirs {
		was.destInfo.theirs = true
		was.destInfo.latchedUploadSeq = uploadSeq
		changed = true
	}
	if changed {
		f.nextGen++
		was.gen = f.nextGen
		f.all[key] = was
		f.told++
		return was.persisted
	}
	return false
}

func (f *firstTries) latchTheirsAll(end lateRenameEnd, uploadSeq uint64) []lateRenameKey {
	f.mu.Lock()
	defer f.mu.Unlock()
	end = f.canonicalEndLocked(end)
	now := f.clock()
	var dirty []lateRenameKey
	for key, was := range f.all {
		if now.Sub(was.at) >= firstTryKept {
			delete(f.all, key)
			if was.persisted {
				dirty = append(dirty, key)
			}
			continue
		}
		changed := false
		if key.from == end && !was.sourceInfo.theirs {
			was.sourceInfo.theirs = true
			was.sourceInfo.latchedUploadSeq = uploadSeq
			changed = true
		}
		if !key.to.empty() && key.to == end && !was.destInfo.theirs {
			was.destInfo.theirs = true
			was.destInfo.latchedUploadSeq = uploadSeq
			changed = true
		}
		if changed {
			f.nextGen++
			was.gen = f.nextGen
			f.all[key] = was
			f.told++
			if was.persisted {
				dirty = append(dirty, key)
			}
		}
	}
	f.count.Store(int32(len(f.all)))
	return dirty
}

func (f *firstTries) needsProbe(key lateRenameKey) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	key = f.canonicalKeyLocked(key)
	was, ok := f.all[key]
	if !ok || f.clock().Sub(was.at) >= firstTryKept {
		return false
	}
	srcNeeds := was.source != nil && was.sourceInfo.wantEvidence && !was.sourceInfo.probed && !was.sourceInfo.theirs
	dstNeeds := was.dest != nil && was.destInfo.wantEvidence && !was.destInfo.probed && !was.destInfo.theirs
	return srcNeeds || dstNeeds
}

func (f *firstTries) attachEvidence(key lateRenameKey, srcRow *metadata.Entry, srcInfo trackedInfo, dstRow *metadata.Entry, dstInfo trackedInfo) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	key = f.canonicalKeyLocked(key)
	was, ok := f.all[key]
	if !ok {
		return false
	}
	changed := false
	if srcInfo.probed && was.source == srcRow && !was.sourceInfo.theirs && !was.sourceInfo.probed {
		was.sourceInfo = srcInfo
		changed = true
	}
	if dstInfo.probed && was.dest == dstRow && !was.destInfo.theirs && !was.destInfo.probed {
		was.destInfo = dstInfo
		changed = true
	}
	if changed {
		f.nextGen++
		was.gen = f.nextGen
		f.all[key] = was
		return was.persisted
	}
	return false
}

func (f *firstTries) markVerified(key lateRenameKey, isSource bool, blocks *trackedBlocks, ctimeNs int64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	key = f.canonicalKeyLocked(key)
	was, ok := f.all[key]
	if !ok {
		return false
	}
	changed := false
	if isSource && was.sourceInfo.unverified && was.sourceInfo.blocks == blocks {
		was.sourceInfo.unverified = false
		if ctimeNs != 0 {
			was.sourceInfo.ctimeNs = ctimeNs
		}
		changed = true
	}
	if !isSource && !key.to.empty() && was.destInfo.unverified && was.destInfo.blocks == blocks {
		was.destInfo.unverified = false
		if ctimeNs != 0 {
			was.destInfo.ctimeNs = ctimeNs
		}
		changed = true
	}
	if changed {
		f.nextGen++
		was.gen = f.nextGen
		f.all[key] = was
		return was.persisted
	}
	return false
}

func trackedEvidenceScore(row *metadata.Entry, info trackedInfo) int {
	score := 0
	if row != nil {
		score++
		if row.MtimeNsecKnown {
			score += 2
		}
	}
	if info.probed {
		score += 8
	}
	if info.ctimeNs != 0 {
		score += 4
	}
	if info.hasHash {
		score += 4
	}
	if info.blocks != nil {
		score += 4
		if !info.unverified {
			score += 2
		}
	}
	return score
}

func mergeTrackedSide(aRow *metadata.Entry, aInfo trackedInfo, bRow *metadata.Entry, bInfo trackedInfo) (*metadata.Entry, trackedInfo) {
	if bInfo.theirs && !aInfo.theirs {
		return bRow, bInfo
	}
	if aInfo.theirs && !bInfo.theirs {
		return aRow, aInfo
	}
	if aInfo.theirs && bInfo.theirs {
		if bInfo.latchedUploadSeq > aInfo.latchedUploadSeq {
			aInfo.latchedUploadSeq = bInfo.latchedUploadSeq
		}
		if aRow == nil && bRow != nil {
			return bRow, aInfo
		}
		return aRow, aInfo
	}
	if aRow == nil && bRow != nil {
		return bRow, bInfo
	}
	if bRow == nil {
		return aRow, aInfo
	}
	if trackedEvidenceScore(bRow, bInfo) > trackedEvidenceScore(aRow, aInfo) {
		return bRow, bInfo
	}
	return aRow, aInfo
}

// rekeyFolder updates active remembered renames whose parent directory inode
// changed from oldIno to newIno (e.g. when a pending offline folder with a
// synthetic or reserved inode materializes with a different server inode) and
// records the mapping so concurrent/in-flight callers using oldIno still resolve
// to newIno.
func (f *firstTries) rekeyFolder(oldIno, newIno uint64) []lateRenameKey {
	if oldIno <= 1 || newIno <= 1 || oldIno == newIno {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordRekeyLocked(oldIno, newIno)
	f.told++
	if len(f.all) == 0 {
		return nil
	}
	now := f.clock()
	var dirty []lateRenameKey
	var moved []struct {
		oldKey, newKey lateRenameKey
		was            firstTry
	}
	for key, was := range f.all {
		if now.Sub(was.at) >= firstTryKept {
			delete(f.all, key)
			if was.persisted {
				dirty = append(dirty, key)
			}
			continue
		}
		nextKey := f.canonicalKeyLocked(key)
		if nextKey == key {
			continue
		}
		moved = append(moved, struct {
			oldKey, newKey lateRenameKey
			was            firstTry
		}{oldKey: key, newKey: nextKey, was: was})
	}
	for _, m := range moved {
		delete(f.all, m.oldKey)
		was := m.was
		if existing, ok := f.all[m.newKey]; ok && now.Sub(existing.at) < firstTryKept {
			was.source, was.sourceInfo = mergeTrackedSide(was.source, was.sourceInfo, existing.source, existing.sourceInfo)
			was.dest, was.destInfo = mergeTrackedSide(was.dest, was.destInfo, existing.dest, existing.destInfo)
			was.firstInFlight = was.firstInFlight && existing.firstInFlight
			if existing.at.After(was.at) {
				was.at = existing.at
			}
			was.persisted = was.persisted || existing.persisted
		}
		f.nextGen++
		was.gen = f.nextGen
		f.all[m.newKey] = was
		f.told++
		if m.was.persisted || was.persisted {
			dirty = append(dirty, m.oldKey, m.newKey)
		}
	}
	f.count.Store(int32(len(f.all)))
	return dirty
}

// matchesTrackedBefore reports whether tracked entry was matches the pre-op
// row before (or preExact when was holds an exact server date while the mirror
// row before is temporarily displaying a throttled inexact date). An inexact
// was still never matches an exact row (sameVersion).
func (h *JuiceMountHandler) matchesTrackedBefore(was, before, preExact *metadata.Entry) bool {
	if was == nil || before == nil {
		return false
	}
	if h.sameVersion(was, before) {
		return true
	}
	return was.MtimeNsecKnown && preExact != nil && !before.MtimeNsecKnown && h.sameVersion(was, preExact)
}

// trackedEvidenceFor returns the trackedInfo of an active non-diverged remembered
// rename matching (end, before/preExact), preferring one that already carries block digests.
func (f *firstTries) trackedEvidenceFor(end lateRenameEnd, before, preExact *metadata.Entry, match func(was, before, preExact *metadata.Entry) bool) (trackedInfo, bool) {
	if before == nil || f.count.Load() == 0 {
		return trackedInfo{}, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	end = f.canonicalEndLocked(end)
	now := f.clock()
	var best trackedInfo
	found := false
	consider := func(was *metadata.Entry, info trackedInfo) {
		if info.theirs || was == nil || !match(was, before, preExact) {
			return
		}
		if !found || (best.blocks == nil && info.blocks != nil) || (!best.probed && info.probed) {
			best = info
			found = true
		}
	}
	for key, was := range f.all {
		if now.Sub(was.at) >= firstTryKept {
			delete(f.all, key)
			continue
		}
		if !key.to.empty() && key.to == end {
			consider(was.dest, was.destInfo)
		}
		if key.from == end {
			consider(was.source, was.sourceInfo)
		}
	}
	f.count.Store(int32(len(f.all)))
	return best, found
}

// none reports that no rename is remembered.
func (f *firstTries) none() bool {
	return f.count.Load() == 0
}

// tracks reports whether any active remembered rename involves end.
func (f *firstTries) tracks(end lateRenameEnd) bool {
	if f.count.Load() == 0 {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.all) == 0 {
		return false
	}
	end = f.canonicalEndLocked(end)
	now := f.clock()
	for key, was := range f.all {
		if now.Sub(was.at) >= firstTryKept {
			delete(f.all, key)
			continue
		}
		if key.from == end || (!key.to.empty() && key.to == end) {
			f.count.Store(int32(len(f.all)))
			return true
		}
	}
	f.count.Store(int32(len(f.all)))
	return false
}

func (h *JuiceMountHandler) waitsForUpload(name string) bool {
	spool := h.spool.Load()
	return spool != nil && spool.waitsForUpload(name)
}

// lateRenameEnd resolves name into its stable (parentDirInode, baseName) key.
// Must be called without holding firstTries.mu.
func (h *JuiceMountHandler) lateRenameEnd(name string) lateRenameEnd {
	name = strings.TrimPrefix(name, "/")
	dir, base := path.Dir(name), path.Base(name)
	if dir == "." || dir == "" {
		return lateRenameEnd{parentIno: 1, name: base}
	}
	if h.store != nil {
		if e := h.store.LookupByPath(dir); e != nil && e.IsDir && e.Inode != 0 {
			return lateRenameEnd{parentIno: h.fileOf(e.Inode), name: base}
		}
		if e, err := h.store.LookupDurable(dir); err == nil && e != nil && e.IsDir && e.Inode != 0 {
			return lateRenameEnd{parentIno: h.fileOf(e.Inode), name: base}
		}
	}
	return lateRenameEnd{fallbackDir: dir, name: base}
}

func (jfs *juiceFS) lateRenameKey(from, to string) lateRenameKey {
	return lateRenameKey{
		principal: jfs.retryPrincipal,
		from:      jfs.handler.lateRenameEnd(from),
		to:        jfs.handler.lateRenameEnd(to),
	}
}

func (jfs *juiceFS) lateRemoveKey(name string) lateRenameKey {
	return lateRenameKey{
		principal: jfs.retryPrincipal,
		from:      jfs.handler.lateRenameEnd(name),
	}
}

func (h *JuiceMountHandler) tracksLateRename(name string) bool {
	if h.firstTries.none() {
		return false
	}
	return h.firstTries.tracks(h.lateRenameEnd(name))
}

func (h *JuiceMountHandler) trackedLateRenameEvidenceFor(name string, before, preExact *metadata.Entry) (trackedInfo, bool) {
	if h.firstTries.none() || before == nil {
		return trackedInfo{}, false
	}
	return h.firstTries.trackedEvidenceFor(h.lateRenameEnd(name), before, preExact, h.matchesTrackedBefore)
}

func (h *JuiceMountHandler) latchLateRenameTheirsAll(name string, uploadSeq uint64) {
	if h.firstTries.none() {
		return
	}
	if dirty := h.firstTries.latchTheirsAll(h.lateRenameEnd(name), uploadSeq); len(dirty) > 0 {
		h.syncLateRenames(false, dirty...)
	}
}

func (h *JuiceMountHandler) rekeyFolderFirstTries(oldIno, newIno uint64) {
	if dirty := h.firstTries.rekeyFolder(oldIno, newIno); len(dirty) > 0 {
		h.syncLateRenames(false, dirty...)
	}
}

// trackedAtNow returns the current time in the server's clock domain for
// unprobed trackedAtNs comparisons against server st.Ctim. Returns 0 (fail
// closed) when the store is in server-time mode without a valid anchor.
func (h *JuiceMountHandler) trackedAtNow() int64 {
	local := h.firstTries.clock()
	if h.firstTries.now != nil {
		return local.UnixNano()
	}
	if srv, ok := h.ownTime(local); ok {
		return srv.UnixNano()
	}
	return 0
}

func (h *JuiceMountHandler) latchTrackedTheirs(key lateRenameKey, isSource bool) {
	if h.firstTries.latchTheirs(key, isSource, h.store.UploadSeq()) {
		h.syncLateRenames(false, key)
	}
}

func (h *JuiceMountHandler) initialTrackedInfo(name string, row *metadata.Entry) trackedInfo {
	if row == nil || !row.Mode.IsRegular() {
		return trackedInfo{}
	}
	if h.waitsForUpload(name) {
		return trackedInfo{}
	}
	if row.LocalOnly && syntheticInode(h.fileOf(row.Inode)) {
		return trackedInfo{}
	}
	return trackedInfo{
		wantEvidence: true,
		feedSeq:      h.store.FeedTouchSeq(row.Inode),
		trackedAtNs:  h.trackedAtNow(),
	}
}

func (h *JuiceMountHandler) movedHere(from, to string, row *metadata.Entry) {
	if h.firstTries.none() {
		h.firstTries.mu.Lock()
		h.firstTries.told++
		h.firstTries.mu.Unlock()
		return
	}
	fromEnd, toEnd := h.lateRenameEnd(from), h.lateRenameEnd(to)
	info := h.initialTrackedInfo(to, row)
	if info.wantEvidence && h.firstTries.tracks(toEnd) {
		if d := h.drainer.Load(); d != nil && !pin.IsOffline() && !liveness.InDoubt() {
			if probed, _, _ := h.probeServerFileBounded(d, to, row, info, lateRenameProbeTimeout, false); probed.probed {
				info = probed
			}
		}
	}
	if dirty := h.firstTries.movedWithInfo(fromEnd, toEnd, row, info, h.heldName(from) != nil, h.waitsForUpload(to)); len(dirty) > 0 {
		h.syncLateRenames(false, dirty...)
	}
}

// uploadedHere advances waiting remembered renames and removes when a verified
// upload of name completes with an exact confirmed server date, before
// subsequent local edits can change the tuple.
func (h *JuiceMountHandler) uploadedHere(name string, row *metadata.Entry, sum []byte, ctimeNs int64) {
	if row == nil || !row.MtimeNsecKnown || h.firstTries.none() {
		return
	}
	end := h.lateRenameEnd(name)
	kept := *row
	kept.LocalOnly = false
	info := trackedInfo{
		ctimeNs:      ctimeNs,
		probed:       ctimeNs != 0,
		wantEvidence: true,
		feedSeq:      h.store.FeedTouchSeq(row.Inode),
		trackedAtNs:  h.trackedAtNow(),
	}
	if len(sum) == sha256.Size {
		copy(info.sha256[:], sum)
		info.hasHash = true
		info.probed = true
	}
	if dirty := h.firstTries.followInfo(end, func(_ *metadata.Entry, _ trackedInfo) (*metadata.Entry, trackedInfo, bool) {
		return &kept, info, true
	}); len(dirty) > 0 {
		h.syncLateRenames(false, dirty...)
	}
}

// uploadedCtimeAdvanced updates the recorded ctimeNs of a just-uploaded tracked
// entry when drain completion applies the file's final mode (which bumps ctime
// without changing bytes) and pre-chmod ctime still matched the uploaded ctime.
func (h *JuiceMountHandler) uploadedCtimeAdvanced(name string, oldCtimeNs, newCtimeNs int64) {
	if oldCtimeNs == 0 || newCtimeNs == 0 || oldCtimeNs == newCtimeNs || h.firstTries.none() {
		return
	}
	if dirty := h.firstTries.followInfo(h.lateRenameEnd(name), func(was *metadata.Entry, info trackedInfo) (*metadata.Entry, trackedInfo, bool) {
		if info.theirs || was == nil || !info.probed || info.ctimeNs != oldCtimeNs {
			return was, info, false
		}
		info.ctimeNs = newCtimeNs
		return was, info, true
	}); len(dirty) > 0 {
		h.syncLateRenames(false, dirty...)
	}
}

// beforeChange is the row of name for changedHere, nil when no rename waits for it.
func (h *JuiceMountHandler) beforeChange(name string) *metadata.Entry {
	if !h.tracksLateRename(name) {
		return nil
	}
	return h.shownRow(name)
}

// tracksUnprobed reports whether any active remembered rename watches end
// without probed content evidence yet.
func (f *firstTries) tracksUnprobed(end lateRenameEnd) bool {
	if f.count.Load() == 0 {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.all) == 0 {
		return false
	}
	end = f.canonicalEndLocked(end)
	now := f.clock()
	for key, was := range f.all {
		if now.Sub(was.at) >= firstTryKept {
			delete(f.all, key)
			continue
		}
		if !key.to.empty() && key.to == end && was.dest != nil && !was.destInfo.probed && was.destInfo.wantEvidence && !was.destInfo.theirs {
			f.count.Store(int32(len(f.all)))
			return true
		}
		if key.from == end && was.source != nil && !was.sourceInfo.probed && was.sourceInfo.wantEvidence && !was.sourceInfo.theirs {
			f.count.Store(int32(len(f.all)))
			return true
		}
	}
	f.count.Store(int32(len(f.all)))
	return false
}

// beforeChangeCtime returns the server ctime of name before a local metadata
// change when an unprobed tracked rename or remove watches name online. Returns
// 0 when no probe is needed or the server does not match before.
func (h *JuiceMountHandler) beforeChangeCtime(name string, before *metadata.Entry) int64 {
	if h.firstTries.none() || !h.firstTries.tracksUnprobed(h.lateRenameEnd(name)) {
		return 0
	}
	return h.probeTrackedCtime(name, before)
}

// beforeChangeCtimeAny returns the server ctime of name before a local chmod
// when any tracked rename or remove (probed or unprobed) watches name online.
func (h *JuiceMountHandler) beforeChangeCtimeAny(name string, before *metadata.Entry) int64 {
	if before == nil || h.firstTries.none() || !h.firstTries.tracks(h.lateRenameEnd(name)) {
		return 0
	}
	return h.probeTrackedCtime(name, before)
}

func (h *JuiceMountHandler) probeTrackedCtime(name string, before *metadata.Entry) int64 {
	if before == nil || !before.Mode.IsRegular() || (before.LocalOnly && syntheticInode(h.fileOf(before.Inode))) {
		return 0
	}
	d := h.drainer.Load()
	if d == nil || pin.IsOffline() || liveness.InDoubt() {
		return 0
	}
	st, err := d.lookNowBounded(d.nsRoute(), d.backendPath(name), lateRenameProbeTimeout)
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return 0
	}
	if !h.store.SameFile(before.Inode, uint64(st.Ino)) || st.Size != before.Size { //nolint:unconvert // int types differ on Darwin
		return 0
	}
	if before.MtimeNsecKnown && st.Mtim.Nano() != before.Mtime.UnixNano() {
		return 0
	}
	return st.Ctim.Nano()
}

// chmodHere advances tracked entries for name after this Mac changed its mode
// on the server (which advances ctime without changing bytes). For unprobed
// entries (e.g. after a link-doubt first try) it verifies preCtimeNs < trackedAtNs
// and re-stamps trackedAtNs; for probed hashless entries (e.g. > 32 MiB) it
// verifies preCtimeNs == info.ctimeNs and records the post-chmod ctime.
func (h *JuiceMountHandler) chmodHere(name string, before *metadata.Entry, preCtimeNs int64) {
	if before == nil || !h.tracksLateRename(name) {
		return
	}
	postCtimeNs := h.probeTrackedCtime(name, before)
	uploadSeq := h.store.UploadSeq()
	feedSeq := h.store.FeedTouchSeq(before.Inode)
	trackedAtNs := h.trackedAtNow()
	if postCtimeNs > 0 && (trackedAtNs == 0 || postCtimeNs >= trackedAtNs) {
		trackedAtNs = postCtimeNs + 1
	}
	offline := h.drainer.Load() == nil || pin.IsOffline()
	if dirty := h.firstTries.followInfo(h.lateRenameEnd(name), func(was *metadata.Entry, info trackedInfo) (*metadata.Entry, trackedInfo, bool) {
		if info.theirs || was == nil || !h.sameVersion(was, before) {
			return was, info, false
		}
		if !info.probed && info.wantEvidence {
			if offline {
				if h.store.FeedTouchSeq(was.Inode) != info.feedSeq {
					info.theirs = true
					info.latchedUploadSeq = uploadSeq
					return was, info, true
				}
				return was, info, false
			}
			if info.trackedAtNs == 0 || preCtimeNs == 0 || postCtimeNs == 0 || preCtimeNs >= info.trackedAtNs {
				info.theirs = true
				info.latchedUploadSeq = uploadSeq
				return was, info, true
			}
			info.trackedAtNs = trackedAtNs
			info.feedSeq = feedSeq
			return was, info, true
		}
		if info.probed {
			canHash := (info.blocks != nil || info.hasHash) && was.Size <= comparedInACall
			if !canHash {
				// Cannot re-hash on retry (hashless or > comparedInACall): preserve
				// ctime evidence strictly instead of clearing ctimeNs to 0.
				if info.ctimeNs != 0 {
					if preCtimeNs == info.ctimeNs && postCtimeNs != 0 {
						info.ctimeNs = postCtimeNs
						info.feedSeq = feedSeq
						return was, info, true
					}
					if preCtimeNs != 0 && preCtimeNs != info.ctimeNs {
						info.theirs = true
						info.latchedUploadSeq = uploadSeq
						return was, info, true
					}
				}
				return was, info, false
			}
			// Content hash exists and is hashable on retry: clear ctime so any
			// concurrent byte rewrite is still caught by hash verification.
			info.ctimeNs = 0
			return was, info, true
		}
		return was, info, false
	}); len(dirty) > 0 {
		h.syncLateRenames(false, dirty...)
	}
}

// changedHere says that this Mac changed the file's metadata (e.g. its date) at name
// where it is: before is the row that it showed there (beforeChange), after the exact
// confirmed row that it shows now. A rename that wrote before down follows while
// keeping its content digest; one that already observed divergence stays diverged.
func (h *JuiceMountHandler) changedHere(name string, before *metadata.Entry, preCtimeNs int64, after *metadata.Entry) {
	if before == nil || after == nil || !after.MtimeNsecKnown || h.firstTries.none() {
		return
	}
	end := h.lateRenameEnd(name)
	kept := *after
	uploadSeq := h.store.UploadSeq()
	feedSeq := h.store.FeedTouchSeq(kept.Inode)
	trackedAtNs := h.trackedAtNow()
	offline := h.drainer.Load() == nil || pin.IsOffline()
	// NoteServerTime anchors trackedAtNow as a conservative lower bound (up to RTT
	// + wall-clock quantization behind true server time). After our own online date
	// change bumps server ctime, advance trackedAtNs strictly past that observed
	// post-change ctime (bounded to 1s ahead of trackedAtNs) so unprobed retries do
	// not mistake our own ctime bump for a teammate rewrite.
	if !offline && trackedAtNs > 0 && h.firstTries.now == nil {
		if postCtimeNs := h.beforeChangeCtime(name, after); postCtimeNs >= trackedAtNs && postCtimeNs-trackedAtNs <= int64(time.Second) {
			trackedAtNs = postCtimeNs + 1
		}
	}
	if dirty := h.firstTries.followInfo(end, func(was *metadata.Entry, info trackedInfo) (*metadata.Entry, trackedInfo, bool) {
		if info.theirs || was == nil || !h.sameVersion(was, before) {
			return was, info, false
		}
		if !info.probed && info.wantEvidence {
			if offline {
				if h.store.FeedTouchSeq(was.Inode) != info.feedSeq {
					info.theirs = true
					info.latchedUploadSeq = uploadSeq
					return was, info, true
				}
			} else if info.trackedAtNs == 0 || preCtimeNs == 0 || preCtimeNs >= info.trackedAtNs {
				info.theirs = true
				info.latchedUploadSeq = uploadSeq
				return was, info, true
			} else {
				info.trackedAtNs = trackedAtNs
				info.feedSeq = feedSeq
			}
		}
		// Setting mtime changes ctime without changing bytes: keep the recorded
		// content digest and clear ctime so any later content rewrite is caught.
		info.ctimeNs = 0
		return &kept, info, true
	}); len(dirty) > 0 {
		h.syncLateRenames(false, dirty...)
	}
}

// changedHereVerified says that this Mac completed a verified in-place write or cut at
// name whose post-op server state matches our expected bytes and exact server mtime.
func (h *JuiceMountHandler) changedHereVerified(name string, before, preExact *metadata.Entry, preCtimeNs int64, after *metadata.Entry, ctimeNs int64, blocks *trackedBlocks, unverified bool) {
	if before == nil || after == nil || !after.MtimeNsecKnown || h.firstTries.none() {
		return
	}
	end := h.lateRenameEnd(name)
	kept := *after
	uploadSeq := h.store.UploadSeq()
	feedSeq := h.store.FeedTouchSeq(kept.Inode)
	trackedAtNs := h.trackedAtNow()
	if dirty := h.firstTries.followInfo(end, func(was *metadata.Entry, info trackedInfo) (*metadata.Entry, trackedInfo, bool) {
		if info.theirs || was == nil || !h.matchesTrackedBefore(was, before, preExact) {
			return was, info, false
		}
		if !info.probed && info.wantEvidence && (info.trackedAtNs == 0 || preCtimeNs == 0 || preCtimeNs >= info.trackedAtNs) {
			info.theirs = true
			info.latchedUploadSeq = uploadSeq
			return was, info, true
		}
		next := trackedInfo{
			ctimeNs:      ctimeNs,
			blocks:       blocks,
			unverified:   unverified,
			probed:       ctimeNs != 0 || blocks != nil,
			wantEvidence: true,
			feedSeq:      feedSeq,
			trackedAtNs:  trackedAtNs,
		}
		if blocks != nil {
			next.sha256 = blocks.rootHash()
			next.hasHash = true
		}
		return &kept, next, true
	}); len(dirty) > 0 {
		h.syncLateRenames(false, dirty...)
	}
}

// tries runs one try of the rename of from to to.
func (jfs *juiceFS) tries(from, to string, try func() error) error {
	h := jfs.handler
	var key lateRenameKey
	firstTime := false
	var putSync []lateRenameKey
	for looks := 0; ; looks++ {
		told := h.firstTries.words()
		key = jfs.lateRenameKey(from, to)
		source, dest := h.shownRow(from), h.shownOrHeldRow(to)
		var next firstTry
		if was, again := h.firstTries.of(key); again {
			firstTime = false
			next.firstInFlight = was.firstInFlight
			next.persisted = was.persisted
			next.source, next.sourceInfo = h.advanceTracked(from, was.source, was.sourceInfo, source)
			next.dest, next.destInfo = h.advanceTracked(to, was.dest, was.destInfo, dest)
		} else {
			firstTime = true
			next.firstInFlight = true
			next.source, next.sourceInfo = source, h.initialTrackedInfo(from, source)
			next.dest, next.destInfo = dest, h.initialTrackedInfo(to, dest)
		}
		// A file that this Mac writes into all the time must not hold the rename up.
		var ok bool
		if ok, putSync = h.firstTries.putTrack(key, next, told, looks == 3); ok {
			break
		}
	}
	if len(putSync) > 0 {
		h.syncLateRenames(false, putSync...)
	}
	tryStart := time.Now()
	err := try()
	keep, needSync := h.firstTries.answeredTrack(key, err)
	if needSync {
		h.syncLateRenames(false, key)
	}
	if keep && time.Since(tryStart) < 500*time.Millisecond && !liveness.InDoubt() {
		if firstTime || h.firstTries.needsProbe(key) {
			h.captureTracked(key, from, to, !firstTime)
		}
	}
	return err
}

// triesRemove runs one try of REMOVE for name, remembering what this Mac showed
// at name on the first try so a retry after "try later" never deletes a
// teammate's file that arrived or changed meanwhile (SAVE-93).
func (jfs *juiceFS) triesRemove(name string, try func() error) error {
	h := jfs.handler
	var key lateRenameKey
	firstTime := false
	var putSync []lateRenameKey
	for looks := 0; ; looks++ {
		told := h.firstTries.words()
		key = jfs.lateRemoveKey(name)
		cur := h.shownOrHeldRow(name)
		var next firstTry
		if was, again := h.firstTries.of(key); again {
			firstTime = false
			next.firstInFlight = was.firstInFlight
			next.persisted = was.persisted
			if h.waitsForUpload(name) && (was.source == nil || was.sourceInfo.wantEvidence || was.sourceInfo.theirs || was.sourceInfo.hadWaitingSave) {
				next.source, next.sourceInfo = was.source, was.sourceInfo
			} else if cur != nil && !cur.Mode.IsRegular() {
				next.source, next.sourceInfo = was.source, was.sourceInfo
				if !cur.IsDir && !next.sourceInfo.theirs && (was.source == nil || was.source.Mode.IsRegular() || !h.store.SameFile(was.source.Inode, cur.Inode)) {
					next.sourceInfo.theirs = true
					next.sourceInfo.latchedUploadSeq = h.store.UploadSeq()
				}
			} else {
				next.source, next.sourceInfo = h.advanceTracked(name, was.source, was.sourceInfo, cur)
			}
		} else {
			firstTime = true
			next.firstInFlight = true
			next.source, next.sourceInfo = cur, h.initialTrackedInfo(name, cur)
			if h.waitsForUpload(name) {
				if save := h.localSave(name); save.waits {
					next.sourceInfo.hadWaitingSave = true
					next.sourceInfo.waitingBase = save.base
					if save.base.Ino != 0 {
						next.sourceInfo.feedSeq = h.store.FeedTouchSeq(save.base.Ino)
					}
					next.sourceInfo.trackedAtNs = h.trackedAtNow()
				}
			}
		}
		var ok bool
		if ok, putSync = h.firstTries.putTrack(key, next, told, looks == 3); ok {
			break
		}
	}
	if len(putSync) > 0 {
		h.syncLateRenames(false, putSync...)
	}
	tryStart := time.Now()
	err := try()
	keep, needSync := h.firstTries.answeredTrack(key, err)
	if needSync {
		h.syncLateRenames(false, key)
	}
	if keep && time.Since(tryStart) < 500*time.Millisecond && !liveness.InDoubt() {
		if firstTime || h.firstTries.needsProbe(key) {
			h.captureTracked(key, name, "", !firstTime)
		}
	}
	return err
}

func (h *JuiceMountHandler) captureTracked(key lateRenameKey, from, to string, lazy bool) {
	d := h.drainer.Load()
	if d == nil || pin.IsOffline() || liveness.InDoubt() {
		return
	}
	was, ok := h.firstTries.of(key)
	if !ok {
		return
	}
	deadline := time.Now().Add(lateRenameProbeTimeout)
	var srcInfo, dstInfo trackedInfo
	timedOut, srcLatch, dstLatch := false, false, false
	if was.source != nil && was.sourceInfo.wantEvidence && !was.sourceInfo.probed && !was.sourceInfo.theirs {
		srcInfo, timedOut, srcLatch = h.probeServerFileBounded(d, from, was.source, was.sourceInfo, time.Until(deadline), lazy)
	}
	if !timedOut && was.dest != nil && was.destInfo.wantEvidence && !was.destInfo.probed && !was.destInfo.theirs {
		dstInfo, _, dstLatch = h.probeServerFileBounded(d, to, was.dest, was.destInfo, time.Until(deadline), lazy)
	}
	needSync := false
	if srcLatch {
		needSync = h.firstTries.latchTheirs(key, true, h.store.UploadSeq()) || needSync
	}
	if dstLatch {
		needSync = h.firstTries.latchTheirs(key, false, h.store.UploadSeq()) || needSync
	}
	needSync = h.firstTries.attachEvidence(key, was.source, srcInfo, was.dest, dstInfo) || needSync
	if needSync {
		h.syncLateRenames(false, key)
	}
}

func (d *Drainer) lookNowBounded(rt drainRoute, name string, timeout time.Duration) (unix.Stat_t, error) {
	if timeout <= 0 {
		return unix.Stat_t{}, errFUSETimeout
	}
	if rt.active() {
		return d.nsLstatUnixBounded(rt, name, timeout)
	}
	st, err, ok := lstatUnixWithTimeout(d.backendPath(name), timeout)
	if !ok {
		return st, errFUSETimeout
	}
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return st, err
	}
	return d.askServer(name, st)
}

// probeServerFileBounded stats and hashes a regular server file within timeout.
// When lazy is true (capturing on a later non-doubt retry after an earlier try
// skipped probing), the server's ctime must be strictly older than trackedAtNs;
// otherwise the file was modified at or after the first try started (even if
// the feed has not delivered that change yet) and the caller must latch theirs.
func (h *JuiceMountHandler) probeServerFileBounded(d *Drainer, name string, row *metadata.Entry, base trackedInfo, timeout time.Duration, lazy bool) (trackedInfo, bool, bool) {
	if row == nil || !row.Mode.IsRegular() || (row.LocalOnly && syntheticInode(h.fileOf(row.Inode))) || timeout <= 0 {
		return trackedInfo{}, timeout <= 0, false
	}
	if h.waitsForUpload(name) {
		return trackedInfo{}, false, false
	}
	deadline := time.Now().Add(timeout)
	rt := d.nsRoute()
	st, err := d.lookNowBounded(rt, d.backendPath(name), time.Until(deadline))
	if err != nil {
		return trackedInfo{}, errors.Is(err, errFUSETimeout), false
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return trackedInfo{}, false, lazy
	}
	if !h.store.SameFile(row.Inode, uint64(st.Ino)) || st.Size != row.Size { //nolint:unconvert // int types differ on Darwin
		return trackedInfo{}, false, lazy
	}
	if row.MtimeNsecKnown && st.Mtim.Nano() != row.Mtime.UnixNano() {
		return trackedInfo{}, false, lazy
	}
	if lazy && (base.trackedAtNs == 0 || st.Ctim.Nano() >= base.trackedAtNs) {
		return trackedInfo{}, false, true
	}
	info := trackedInfo{
		ctimeNs:      st.Ctim.Nano(),
		probed:       true,
		wantEvidence: true,
		feedSeq:      base.feedSeq,
		trackedAtNs:  base.trackedAtNs,
	}
	if rem := time.Until(deadline); rem > 0 {
		if blocks, ok := d.hashServerFileBlocksBounded(rt, d.backendPath(name), uint64(st.Ino), st.Size, rem); ok { //nolint:unconvert // int types differ on Darwin
			info.blocks = blocks
			info.sha256 = blocks.rootHash()
			info.hasHash = true
		} else if time.Now().After(deadline) {
			return info, true, false
		}
	}
	return info, false, false
}

type serverHashResult struct {
	blocks   *trackedBlocks
	whole    [32]byte
	ok       bool
	timedOut bool
}

func (d *Drainer) hashServerFileBounded(rt drainRoute, rel string, ino uint64, size int64, timeout time.Duration, wantBlocks bool) serverHashResult {
	if timeout <= 0 || size < 0 || size > comparedInACall {
		return serverHashResult{timedOut: timeout <= 0}
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	select {
	case hashProbeSem <- struct{}{}:
	case <-ctx.Done():
		return serverHashResult{timedOut: true}
	}
	ch := make(chan serverHashResult, 1)
	go func() {
		defer func() { <-hashProbeSem }()
		ch <- d.hashServerFileOnce(ctx, rt, rel, ino, size, wantBlocks)
	}()
	select {
	case res := <-ch:
		return res
	case <-ctx.Done():
		return serverHashResult{timedOut: true}
	}
}

func (d *Drainer) hashServerFileOnce(ctx context.Context, rt drainRoute, rel string, ino uint64, size int64, wantBlocks bool) serverHashResult {
	if ctx.Err() != nil {
		return serverHashResult{timedOut: true}
	}
	if delay := testHashServerReadDelay.Load(); delay != nil {
		(*delay)(ctx, rel)
		if ctx.Err() != nil {
			return serverHashResult{timedOut: true}
		}
	}
	f, err := d.nsOpenRead(rt, rel)
	if err != nil {
		return serverHashResult{}
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || statInode(fi) != ino || fi.Size() != size {
		return serverHashResult{}
	}
	var blocks *trackedBlocks
	var wholeHasher = sha256.New()
	if wantBlocks {
		blocks = &trackedBlocks{
			size:   size,
			hashes: make([][32]byte, numProofBlocks(size)),
		}
	}
	if size > 0 {
		buf := make([]byte, min(size, proofBlockSize))
		var off int64
		for blockIdx := 0; off < size; blockIdx++ {
			if ctx.Err() != nil {
				return serverHashResult{timedOut: true}
			}
			want := clampProofBlockLen(size - off)
			chunk := buf[:want]
			read := 0
			for read < len(chunk) {
				n, rerr := f.ReadAt(chunk[read:], off+int64(read))
				read += n
				if rerr != nil {
					if errors.Is(rerr, io.EOF) && read == len(chunk) {
						break
					}
					return serverHashResult{}
				}
				if n == 0 {
					return serverHashResult{}
				}
			}
			if wantBlocks {
				blocks.hashes[blockIdx] = sha256.Sum256(chunk)
			} else {
				wholeHasher.Write(chunk)
			}
			off += want
		}
		// Ensure the file did not grow past size while reading.
		var extra [1]byte
		if n, rerr := f.ReadAt(extra[:], size); n > 0 || (rerr != nil && !errors.Is(rerr, io.EOF)) {
			return serverHashResult{}
		}
	}
	if ctx.Err() != nil {
		return serverHashResult{timedOut: true}
	}
	fi2, err := f.Stat()
	if err != nil || statInode(fi2) != ino || fi2.Size() != size ||
		fileCtimeNs(fi2) != fileCtimeNs(fi) || !fi2.ModTime().Equal(fi.ModTime()) {
		return serverHashResult{}
	}
	res := serverHashResult{blocks: blocks, ok: true}
	if !wantBlocks {
		copy(res.whole[:], wholeHasher.Sum(nil))
	}
	return res
}

func (d *Drainer) hashServerFileBlocksBounded(rt drainRoute, rel string, ino uint64, size int64, timeout time.Duration) (*trackedBlocks, bool) {
	res := d.hashServerFileBounded(rt, rel, ino, size, timeout, true)
	return res.blocks, res.ok
}

func (d *Drainer) hashServerFileWholeBounded(rt drainRoute, rel string, ino uint64, size int64, timeout time.Duration) ([32]byte, bool) {
	res := d.hashServerFileBounded(rt, rel, ino, size, timeout, false)
	return res.whole, res.ok
}

func fileCtimeNs(info os.FileInfo) int64 {
	if info == nil {
		return 0
	}
	if ei, ok := info.(engineFileInfo); ok {
		if ei.a.Ctime.IsZero() {
			return 0
		}
		return ei.a.Ctime.UnixNano()
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		return statCtimeNs(st)
	}
	return 0
}

func (h *JuiceMountHandler) shownRow(name string) *metadata.Entry {
	row := h.store.LookupByPath(name)
	if row == nil {
		return nil
	}
	kept := *row
	return &kept
}

func (h *JuiceMountHandler) shownOrHeldRow(name string) *metadata.Entry {
	if row := h.shownRow(name); row != nil {
		return row
	}
	if k := h.heldName(name); k != nil && k.base.Kind != metadata.SpoolBaseAtomicConflict {
		return &metadata.Entry{
			Path:           name,
			Mode:           0o644,
			Inode:          k.file,
			Size:           k.base.Len,
			Mtime:          time.Unix(0, k.base.MtimeNs),
			MtimeNsecKnown: k.base.MtimeNs != 0,
		}
	}
	return nil
}

// advanceTracked returns what to keep for name at a later try: the tracked row and
// its divergence/content info. Once divergence is observed, it stays latched until
// a verified whole-file replacement by this Mac clears it.
func (h *JuiceMountHandler) advanceTracked(name string, first *metadata.Entry, info trackedInfo, now *metadata.Entry) (*metadata.Entry, trackedInfo) {
	if now == nil {
		return first, info
	}
	if info.theirs {
		if h.madeHereAfter(name, now, info.latchedUploadSeq) {
			return now, h.initialTrackedInfo(name, now)
		}
		return first, info
	}
	if h.byTeammate(name, first, now) {
		info.theirs = true
		info.latchedUploadSeq = h.store.UploadSeq()
		return first, info
	}
	if first != nil && h.sameVersion(first, now) {
		if (first.MtimeNsecKnown && !now.MtimeNsecKnown) || (!first.LocalOnly && now.LocalOnly) {
			return first, info
		}
		return now, info
	}
	return now, h.initialTrackedInfo(name, now)
}

// byTeammate reports that row now of name shows a file, or a version of one, that a
// teammate made after this Mac showed first there. A folder or a link at the name is
// none: the rename gets the answer that it always got.
func (h *JuiceMountHandler) byTeammate(name string, first, now *metadata.Entry) bool {
	if now == nil || !now.Mode.IsRegular() || first != nil && h.sameVersion(first, now) {
		return false
	}
	return !h.madeHere(name, now)
}

func (h *JuiceMountHandler) sameVersion(a, b *metadata.Entry) bool {
	if a.Size != b.Size || !h.store.SameFile(a.Inode, b.Inode) {
		return false
	}
	if a.MtimeNsecKnown && b.MtimeNsecKnown {
		return a.Mtime.UnixNano() == b.Mtime.UnixNano()
	}
	if !a.MtimeNsecKnown {
		// An uncertain/approximate remembered date cannot authorize replacing
		// a confirmed exact server version across a two-second window.
		return !b.MtimeNsecKnown && a.Mtime.Equal(b.Mtime)
	}
	return a.Mtime.Sub(b.Mtime).Abs() <= 2*time.Second // see sameDate
}

// madeHere reports that row shows a whole file of this Mac at name: a save that waits, or
// one that arrived and is as its upload left it. The mark of an own write or date
// (metadata/own_marks.go) is no proof: it says who changed the file last, and not whose
// version was changed.
func (h *JuiceMountHandler) madeHere(name string, row *metadata.Entry) bool {
	if row.LocalOnly || h.waitsForUpload(name) {
		return true
	}
	return h.store.UploadedAs(name, h.fileOf(row.Inode), row.Size, row.Mtime, row.MtimeNsecKnown)
}

func (h *JuiceMountHandler) madeHereAfter(name string, row *metadata.Entry, afterUploadSeq uint64) bool {
	if h.waitsForUpload(name) {
		return true
	}
	return h.store.UploadedAsAfter(name, h.fileOf(row.Inode), row.Size, row.Mtime, row.MtimeNsecKnown, afterUploadSeq)
}

func (i trackedInfo) offlineCtimeBound() int64 {
	if i.probed && i.ctimeNs != 0 {
		return i.ctimeNs
	}
	if i.trackedAtNs > 1 {
		return -(i.trackedAtNs - 1)
	}
	if i.wantEvidence {
		return -1
	}
	return 0
}

func (h *JuiceMountHandler) contentChangedOnServer(key lateRenameKey, name string, isSource bool, first *metadata.Entry, info trackedInfo) (bool, error) {
	changed, _, err := h.contentChangedOnServerCtime(key, name, isSource, first, info, false, false)
	return changed, err
}

func (h *JuiceMountHandler) contentChangedOnServerCtime(key lateRenameKey, name string, isSource bool, first *metadata.Entry, info trackedInfo, retryOnStatErr, allowWaiting bool) (bool, int64, error) {
	if first.LocalOnly && !info.wantEvidence {
		return false, 0, nil
	}
	if !allowWaiting && h.waitsForUpload(name) {
		return false, 0, nil
	}
	d := h.drainer.Load()
	if d == nil || pin.IsOffline() {
		if info.wantEvidence && h.store.FeedTouchSeq(first.Inode) != info.feedSeq {
			return true, 0, nil
		}
		if retryOnStatErr {
			return false, info.offlineCtimeBound(), nil
		}
		return false, 0, nil
	}
	if liveness.InDoubt() {
		return false, 0, errFUSETimeout // retry after link doubt clears instead of latching a false conflict
	}
	rt := d.nsRoute()
	st, err := d.lookNowBounded(rt, d.backendPath(name), lateRenameProbeTimeout)
	if err != nil {
		if retryOnStatErr && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
			return false, 0, errFUSETimeout
		}
		return false, 0, nil
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		if retryOnStatErr {
			return true, 0, nil
		}
		return false, 0, nil
	}
	if !h.store.SameFile(first.Inode, uint64(st.Ino)) || st.Size != first.Size { //nolint:unconvert // int types differ on Darwin
		return true, 0, nil
	}
	if first.MtimeNsecKnown && st.Mtim.Nano() != first.Mtime.UnixNano() {
		return true, 0, nil
	}
	if !info.unverified && info.ctimeNs != 0 && st.Ctim.Nano() == info.ctimeNs {
		return false, st.Ctim.Nano(), nil
	}
	if info.blocks != nil {
		res := d.hashServerFileBounded(rt, d.backendPath(name), uint64(st.Ino), st.Size, lateRenameProbeTimeout, true) //nolint:unconvert // int types differ on Darwin
		if !res.ok {
			if retryOnStatErr && res.timedOut {
				return false, 0, errFUSETimeout
			}
			return true, 0, nil
		}
		if !res.blocks.equal(info.blocks) {
			return true, 0, nil
		}
		if info.unverified {
			if h.firstTries.markVerified(key, isSource, info.blocks, st.Ctim.Nano()) {
				h.syncLateRenames(false, key)
			}
		}
		return false, st.Ctim.Nano(), nil
	}
	if info.hasHash {
		res := d.hashServerFileBounded(rt, d.backendPath(name), uint64(st.Ino), st.Size, lateRenameProbeTimeout, false) //nolint:unconvert // int types differ on Darwin
		if !res.ok {
			if retryOnStatErr && res.timedOut {
				return false, 0, errFUSETimeout
			}
			return true, 0, nil
		}
		if res.whole != info.sha256 {
			return true, 0, nil
		}
		return false, st.Ctim.Nano(), nil
	}
	if info.ctimeNs != 0 {
		return true, 0, nil
	}
	return false, st.Ctim.Nano(), nil
}

// unprobedChangedOnServer checks an unprobed tracked regular server file
// (for example when the first try ran during link doubt). When online and not
// in doubt, it probes the server's ctime: a ctime strictly older than
// trackedAtNs proves the file has not changed since before the first try (even
// if a feed echo or scan re-delivered the unchanged row), while a ctime at or
// after trackedAtNs (or a stat mismatch) fails closed. On link doubt or a stat
// timeout it asks the caller to retry (errFUSETimeout) without latching theirs.
// Offline, it falls back to FeedTouchSeq.
func (h *JuiceMountHandler) unprobedChangedOnServer(name string, first *metadata.Entry, info trackedInfo) (bool, error) {
	changed, _, err := h.unprobedChangedOnServerCtime(name, first, info, false, false)
	return changed, err
}

func (h *JuiceMountHandler) unprobedChangedOnServerCtime(name string, first *metadata.Entry, info trackedInfo, retryOnStatErr, allowWaiting bool) (bool, int64, error) {
	if first.LocalOnly && !info.wantEvidence {
		return false, 0, nil
	}
	if !allowWaiting && h.waitsForUpload(name) {
		return false, 0, nil
	}
	d := h.drainer.Load()
	if d == nil || pin.IsOffline() {
		if h.store.FeedTouchSeq(first.Inode) != info.feedSeq {
			return true, 0, nil
		}
		if retryOnStatErr {
			return false, info.offlineCtimeBound(), nil
		}
		return false, 0, nil
	}
	if liveness.InDoubt() {
		return false, 0, errFUSETimeout
	}
	rt := d.nsRoute()
	st, err := d.lookNowBounded(rt, d.backendPath(name), lateRenameProbeTimeout)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || (retryOnStatErr && errors.Is(err, syscall.ENOTDIR)) {
			return false, 0, nil
		}
		if retryOnStatErr || errors.Is(err, errFUSETimeout) {
			return false, 0, errFUSETimeout
		}
		return true, 0, nil
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		if retryOnStatErr {
			return true, 0, nil
		}
		return false, 0, nil
	}
	if !h.store.SameFile(first.Inode, uint64(st.Ino)) || st.Size != first.Size { //nolint:unconvert // int types differ on Darwin
		return true, 0, nil
	}
	if first.MtimeNsecKnown && st.Mtim.Nano() != first.Mtime.UnixNano() {
		return true, 0, nil
	}
	if info.trackedAtNs == 0 || st.Ctim.Nano() >= info.trackedAtNs {
		return true, 0, nil
	}
	return false, st.Ctim.Nano(), nil
}

func (jfs *juiceFS) verifyTrackedServerForRemove(key lateRenameKey, name string, first *metadata.Entry, info trackedInfo) (bool, int64, error) {
	h := jfs.handler
	if first != nil && info.probed && (info.ctimeNs != 0 || info.hasHash || info.blocks != nil) {
		changed, verifiedCtime, checkErr := h.contentChangedOnServerCtime(key, name, true, first, info, true, true)
		if checkErr != nil {
			return false, 0, checkErr
		}
		if changed {
			h.latchTrackedTheirs(key, true)
			return true, 0, nil
		}
		return false, verifiedCtime, nil
	}
	if first != nil && !info.probed && info.wantEvidence {
		changed, verifiedCtime, checkErr := h.unprobedChangedOnServerCtime(name, first, info, true, true)
		if checkErr != nil {
			return false, 0, checkErr
		}
		if changed {
			h.latchTrackedTheirs(key, true)
			return true, 0, nil
		}
		return false, verifiedCtime, nil
	}
	return false, 0, nil
}

func (jfs *juiceFS) verifyWaitingBaseForRemove(key lateRenameKey, name string, info trackedInfo) (bool, int64, error) {
	h := jfs.handler
	wb := info.waitingBase
	wantCtime := wb.CtimeNs
	if wantCtime <= 0 {
		wantCtime = wb.BlocksCtimeNs
	}
	d := h.drainer.Load()
	if d == nil || pin.IsOffline() {
		if h.store.FeedTouchSeq(wb.Ino) != info.feedSeq {
			h.latchTrackedTheirs(key, true)
			return true, 0, nil
		}
		if wantCtime > 0 {
			return false, wantCtime, nil
		}
		if info.trackedAtNs > 1 {
			return false, -(info.trackedAtNs - 1), nil
		}
		return false, -1, nil
	}
	if liveness.InDoubt() {
		return false, 0, errFUSETimeout
	}
	st, err := d.lookNowBounded(d.nsRoute(), d.backendPath(name), lateRenameProbeTimeout)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return false, 0, nil
		}
		return false, 0, errFUSETimeout
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG ||
		!h.store.SameFile(wb.Ino, uint64(st.Ino)) || //nolint:unconvert // int types differ on Darwin
		st.Size != wb.Len ||
		(wb.MtimeNs != 0 && st.Mtim.Nano() != wb.MtimeNs) {
		h.latchTrackedTheirs(key, true)
		return true, 0, nil
	}
	if wantCtime > 0 {
		if st.Ctim.Nano() != wantCtime {
			h.latchTrackedTheirs(key, true)
			return true, 0, nil
		}
		return false, st.Ctim.Nano(), nil
	}
	if info.trackedAtNs == 0 || st.Ctim.Nano() >= info.trackedAtNs {
		h.latchTrackedTheirs(key, true)
		return true, 0, nil
	}
	return false, st.Ctim.Nano(), nil
}

func (jfs *juiceFS) removeWasProbed(name string) bool {
	was, ok := jfs.handler.firstTries.of(jfs.lateRemoveKey(name))
	return ok && was.sourceInfo.probed
}

// teammateSinceRemove reports whether a teammate's file arrived or modified name
// after the first try of this REMOVE. When it verifies the server file is still
// the tracked unmodified version, it returns the verified server ctimeNs (or a
// negative upper bound while offline) so conditional unlink (what=3) and
// offline deleteAlone close the TOCTOU window for same-size/same-mtime edits.
// During link doubt (or a transient probe/hash timeout), it returns
// errFUSETimeout without latching divergence so the caller retries cleanly.
func (jfs *juiceFS) teammateSinceRemove(name string, save localSave) (late bool, ctimeNs int64, err error) {
	h, key := jfs.handler, jfs.lateRemoveKey(name)
	was, ok := h.firstTries.of(key)
	if !ok || was.firstInFlight {
		return false, 0, nil
	}
	first, info := was.source, was.sourceInfo
	now := h.store.LookupByPath(name)
	if now == nil {
		if k := h.heldName(name); k != nil {
			if k.base.Kind == metadata.SpoolBaseAtomicConflict {
				return true, 0, nil
			}
			now = &metadata.Entry{
				Path:           name,
				Mode:           0o644,
				Inode:          k.file,
				Size:           k.base.Len,
				Mtime:          time.Unix(0, k.base.MtimeNs),
				MtimeNsecKnown: k.base.MtimeNs != 0,
			}
		}
	}
	if now == nil {
		return false, 0, nil
	}
	if !now.Mode.IsRegular() {
		if !now.IsDir && (first == nil || first.Mode.IsRegular() || !h.store.SameFile(first.Inode, now.Inode)) {
			h.latchTrackedTheirs(key, true)
			return true, 0, nil
		}
		return false, 0, nil
	}
	if save.waits {
		if save.onlyHere(pin.IsOffline()) {
			return false, 0, nil
		}
		if info.theirs {
			return true, 0, nil
		}
		if save.base.Kind == metadata.SpoolBaseAtomicConflict {
			h.latchTrackedTheirs(key, true)
			return true, 0, nil
		}
		if save.overAFile() {
			if first == nil {
				h.latchTrackedTheirs(key, true)
				return true, 0, nil
			}
			if info.wantEvidence {
				if save.base.Kind == metadata.SpoolBaseWeak || save.base.Ino == 0 ||
					!h.store.SameFile(first.Inode, save.base.Ino) ||
					save.base.Len != first.Size ||
					(first.MtimeNsecKnown && save.base.MtimeNs != first.Mtime.UnixNano()) {
					h.latchTrackedTheirs(key, true)
					return true, 0, nil
				}
				return jfs.verifyTrackedServerForRemove(key, name, first, info)
			}
			if info.hadWaitingSave {
				wb := info.waitingBase
				if wb.Kind == metadata.SpoolBaseClaimed && save.base.Kind == metadata.SpoolBaseReplace && save.base.Ino != 0 &&
					h.store.SameFile(wb.Ino, save.base.Ino) {
					// While the REMOVE waited, the save's next upload proved that the file of
					// its first one is this Mac's own, and replaces it now (ReplaceOwnUpload).
					// No teammate's version came: the server's file must still be that one.
					wb, info.waitingBase = save.base, save.base
				}
				if (wb.Kind != metadata.SpoolBasePresent && wb.Kind != metadata.SpoolBaseMoved && wb.Kind != metadata.SpoolBaseReplace) ||
					wb.Ino == 0 ||
					save.base.Kind == metadata.SpoolBaseWeak || save.base.Ino == 0 ||
					!h.store.SameFile(wb.Ino, save.base.Ino) ||
					save.base.Len != wb.Len ||
					save.base.MtimeNs != wb.MtimeNs {
					h.latchTrackedTheirs(key, true)
					return true, 0, nil
				}
				return jfs.verifyWaitingBaseForRemove(key, name, info)
			}
			h.latchTrackedTheirs(key, true)
			return true, 0, nil
		}
		return false, 0, nil
	}
	if info.theirs {
		if h.store.UploadedAsAfter(name, h.fileOf(now.Inode), now.Size, now.Mtime, now.MtimeNsecKnown, info.latchedUploadSeq) {
			return false, 0, nil
		}
		return true, 0, nil
	}
	if h.byTeammate(name, first, now) {
		h.latchTrackedTheirs(key, true)
		return true, 0, nil
	}
	return jfs.verifyTrackedServerForRemove(key, name, first, info)
}

// teammateSince reports that name shows a teammate's version that was not there when the
// program first asked for this rename. first is what was there then. When the link is in
// doubt and server verification cannot run safely, it returns errFUSETimeout without
// latching divergence so the client retries once doubt clears.
func (jfs *juiceFS) teammateSince(from, to, name string) (first *metadata.Entry, yes bool, err error) {
	h, key := jfs.handler, jfs.lateRenameKey(from, to)
	was, ok := h.firstTries.of(key)
	if !ok || was.firstInFlight {
		return nil, false, nil
	}
	isSource := name == from
	info := was.destInfo
	if first = was.dest; isSource {
		first, info = was.source, was.sourceInfo
	}
	now := h.store.LookupByPath(name)
	if now == nil && name == to {
		if k := h.heldName(name); k != nil {
			if k.base.Kind == metadata.SpoolBaseAtomicConflict {
				return first, true, nil
			}
			now = &metadata.Entry{
				Path:           name,
				Mode:           0o644,
				Inode:          k.file,
				Size:           k.base.Len,
				Mtime:          time.Unix(0, k.base.MtimeNs),
				MtimeNsecKnown: k.base.MtimeNs != 0,
			}
		}
	}
	if now == nil || !now.Mode.IsRegular() {
		return first, false, nil
	}
	if info.theirs {
		if h.madeHereAfter(name, now, info.latchedUploadSeq) {
			return first, false, nil
		}
		return first, true, nil
	}
	if h.byTeammate(name, first, now) {
		if h.firstTries.latchTheirs(key, isSource, h.store.UploadSeq()) {
			h.syncLateRenames(false, key)
		}
		return first, true, nil
	}
	if first != nil && info.probed && (info.ctimeNs != 0 || info.hasHash || info.blocks != nil) {
		changed, checkErr := h.contentChangedOnServer(key, name, isSource, first, info)
		if checkErr != nil {
			return first, false, checkErr
		}
		if changed {
			if h.firstTries.latchTheirs(key, isSource, h.store.UploadSeq()) {
				h.syncLateRenames(false, key)
			}
			return first, true, nil
		}
		return first, false, nil
	}
	if first != nil && !info.probed && info.wantEvidence {
		changed, checkErr := h.unprobedChangedOnServer(name, first, info)
		if checkErr != nil {
			return first, false, checkErr
		}
		if changed {
			if h.firstTries.latchTheirs(key, isSource, h.store.UploadSeq()) {
				h.syncLateRenames(false, key)
			}
			return first, true, nil
		}
	}
	return first, false, nil
}
