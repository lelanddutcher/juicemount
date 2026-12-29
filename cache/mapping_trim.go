package cache

// mapping_trim.go: the bound on how many block lists stay in RAM.

import (
	"cmp"
	"log"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// mappingMaxLists bounds the lists of files that are not pinned. A reconnect
// compares every list with the server before the app is online again, and a far
// link with some loss carries about 500 of them a second. Online, a dropped list
// costs next to nothing: one that is older than 30 s is read again in any case.
// Offline, a file without its list does not open; the ones read last keep theirs,
// and pins are not counted.
const mappingMaxLists = 4096

// mappingTrimBatch is how many lists one hold of the readers' lock drops.
const mappingTrimBatch = 256

// mappingTrimKeep is how long after its last read a file counts as open. NFS has
// no "open", so the reads tell. Beyond it the file read longest ago goes first.
var mappingTrimKeep = 2 * time.Second

// mappingTouchPersistInterval bounds write amplification for read-only LRU
// timestamp updates: continuous cached reads rewrite the snapshot at most once
// per interval (while Stop and FlushMappingSnapshot always flush immediately).
var mappingTouchPersistInterval = 30 * time.Second

// SetPinnedInodes names the files whose block lists trimMappings never drops.
func (r *Reader) SetPinnedInodes(f func() (map[uint64]struct{}, error)) {
	if r != nil && f != nil {
		r.pinnedInodes.Store(&f)
	}
}

// touch notes that a file's lists were read or published just now.
// It stores a strictly non-decreasing wall-clock nanosecond key in r.used so
// trimMappings always has a strict total order even if the OS wall clock steps
// backward while the process is running, and keeps a separate monotonic
// time.Now() in r.usedLive for the 2 s open-file guard (mappingTrimKeep).
func (r *Reader) touch(inode uint64) {
	now := time.Now()
	r.usedMu.Lock()
	if r.used == nil {
		r.used = make(map[uint64]int64)
	}
	if r.usedLive == nil {
		r.usedLive = make(map[uint64]time.Time)
	}
	prev := r.used[inode]
	ns := now.UnixNano()
	if ns <= r.maxUsedNS {
		if r.maxUsedNS < math.MaxInt64 {
			ns = r.maxUsedNS + 1
		} else {
			ns = math.MaxInt64
		}
	}
	if ns <= 0 {
		ns = 1
	}
	r.used[inode] = ns
	r.usedLive[inode] = now
	r.maxUsedNS = ns
	moved := r.lastTouchedInode != inode || prev == 0
	r.lastTouchedInode = inode
	r.usedMu.Unlock()
	if moved {
		r.scheduleTouchPersist()
	}
}

func (r *Reader) lastUseNS(inode uint64) int64 {
	r.usedMu.Lock()
	defer r.usedMu.Unlock()
	return r.used[inode]
}

func (r *Reader) lastUse(inode uint64) time.Time {
	ns := r.lastUseNS(inode)
	if ns <= 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

// isRecentlyUsedLive reports whether inode was touched in this process within
// mappingTrimKeep. Restored timestamps from an earlier process preserve LRU
// order across restarts without falsely marking idle files as open right now.
func (r *Reader) isRecentlyUsedLive(inode uint64) bool {
	r.usedMu.Lock()
	at, live := r.usedLive[inode]
	r.usedMu.Unlock()
	if !live || at.IsZero() {
		return false
	}
	return time.Since(at) < mappingTrimKeep
}

// snapshotLastUsedLocked copies last-use timestamps for live inodes into a
// durable wall-clock map. Caller holds sliceMu (R or W).
func (r *Reader) snapshotLastUsedLocked(liveInodes map[uint64]struct{}) map[uint64]int64 {
	r.usedMu.Lock()
	defer r.usedMu.Unlock()
	if len(r.used) == 0 || len(liveInodes) == 0 {
		return nil
	}
	out := make(map[uint64]int64, min(len(r.used), len(liveInodes)))
	for inode := range liveInodes {
		if ns := r.used[inode]; ns > 0 {
			out[inode] = ns
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// restoreLastUsedLocked restores durable last-use ordering for present inodes.
// If the wall clock stepped backward across a restart, timestamps are shifted
// uniformly so relative LRU order is preserved and no entry sits in the future.
// Caller holds sliceMu for writing.
func (r *Reader) restoreLastUsedLocked(presentInodes map[uint64]struct{}, saved map[uint64]int64) {
	r.usedMu.Lock()
	defer r.usedMu.Unlock()
	clear(r.used)
	clear(r.usedLive)
	r.maxUsedNS = 0
	r.lastTouchedInode = 0
	if len(saved) == 0 || len(presentInodes) == 0 {
		return
	}
	var maxNS int64
	for inode := range presentInodes {
		if ns := saved[inode]; ns > maxNS {
			maxNS = ns
		}
	}
	if maxNS <= 0 {
		return
	}
	var shift int64
	if nowNS := time.Now().UnixNano(); maxNS > nowNS {
		shift = maxNS - nowNS
	}
	if r.used == nil {
		r.used = make(map[uint64]int64, len(presentInodes))
	}
	for inode := range presentInodes {
		ns := saved[inode]
		if ns <= 0 {
			continue
		}
		if shift > 0 {
			ns = max(ns-shift, 1)
		}
		r.used[inode] = ns
		if ns > r.maxUsedNS {
			r.maxUsedNS = ns
		}
	}
}

func (r *Reader) mappingCount() int {
	r.sliceMu.RLock()
	defer r.sliceMu.RUnlock()
	return len(r.sliceCache)
}

// mappingBound applies the limit while new lists keep coming, not only when they
// stop. Only the persist loop uses it.
type mappingBound struct {
	limit int
	above int // look again when there are more lists than this
}

func (b *mappingBound) apply(r *Reader, quiet bool) {
	if total := r.mappingCount(); total <= b.limit || !quiet && total <= b.above {
		return
	}
	// The pinned lists do not count, so the total can stay above the limit. Do
	// not ask for the pins again before enough new lists are there.
	room := b.limit / 16
	if loose, known := r.trimMappings(b.limit); known {
		room = max(room, b.limit-loose)
	}
	b.above = r.mappingCount() + room
}

// trimMappings keeps at most limit lists of files that are not pinned. It drops
// whole files, the ones that were read longest ago first, down to three quarters.
// A dropped list costs its file one request at the next read. Without a server,
// or without knowing the pinned files, it drops nothing. It returns how many
// lists of files that are not pinned are left, when it knows.
//
// Every read takes sliceMu, so the sorting is done without it, and the drops in
// small groups.
func (r *Reader) trimMappings(limit int) (loose int, known bool) {
	f := r.pinnedInodes.Load()
	if f == nil {
		return 0, false
	}
	pinned, err := (*f)()
	if err != nil {
		return 0, false
	}
	keys := make([]string, 0, r.mappingCount()+64)
	r.sliceMu.RLock()
	for key := range r.sliceCache {
		keys = append(keys, key)
	}
	r.sliceMu.RUnlock()
	type use struct {
		inode uint64
		keys  []string
		last  int64
	}
	files := map[uint64]*use{}
	for _, key := range keys {
		text, _, _ := strings.Cut(key, "_")
		inode, err := strconv.ParseUint(text, 10, 64)
		if _, keep := pinned[inode]; keep || err != nil {
			continue
		}
		u := files[inode]
		if u == nil {
			u = &use{inode: inode, last: r.lastUseNS(inode)}
			files[inode] = u
		}
		u.keys = append(u.keys, key)
		loose++
	}
	if loose <= limit {
		return loose, true
	}
	order := make([]*use, 0, len(files))
	for _, u := range files {
		order = append(order, u)
	}
	slices.SortFunc(order, func(a, b *use) int {
		if c := cmp.Compare(a.last, b.last); c != 0 {
			return c
		}
		return cmp.Compare(a.inode, b.inode)
	})
	dropped := 0
	for len(order) > 0 && loose > limit*3/4 {
		r.sliceMu.Lock()
		if r.remoteSuspended { // a list that goes now cannot be fetched again
			r.sliceMu.Unlock()
			break
		}
		for held := 0; held < mappingTrimBatch && len(order) > 0 && loose > limit*3/4; order = order[1:] {
			u := order[0]
			held++
			// Read or published a moment ago in this process, also since the keys were copied.
			if r.isRecentlyUsedLive(u.inode) {
				continue
			}
			r.dropMappingsLocked(u.inode, u.keys)
			held += len(u.keys)
			loose -= len(u.keys)
			dropped++
		}
		r.sliceMu.Unlock()
	}
	if dropped > 0 {
		log.Printf("cache: dropped the block lists of %d files that were read longest ago", dropped)
	}
	return loose, true
}

// dropMappingsLocked drops all lists of a file, with every promise that rests on
// them. Caller holds sliceMu for writing.
func (r *Reader) dropMappingsLocked(inode uint64, keys []string) {
	r.inodeEpoch[inode]++
	delete(r.inodeAttr, inode)
	delete(r.inodeCtime, inode)
	for _, key := range keys {
		delete(r.sliceCache, key)
		delete(r.sliceFetched, key)
		delete(r.attrWitness, key)
	}
	r.usedMu.Lock()
	delete(r.used, inode)
	delete(r.usedLive, inode)
	if r.lastTouchedInode == inode {
		r.lastTouchedInode = 0
	}
	r.usedMu.Unlock()
}
