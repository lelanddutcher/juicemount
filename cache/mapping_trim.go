package cache

// mapping_trim.go: the bound on how many block lists stay in RAM.

import (
	"log"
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

// SetPinnedInodes names the files whose block lists trimMappings never drops.
func (r *Reader) SetPinnedInodes(f func() (map[uint64]struct{}, error)) {
	if r != nil && f != nil {
		r.pinnedInodes.Store(&f)
	}
}

// touch notes that a file's lists were read or published just now.
func (r *Reader) touch(inode uint64) {
	now := time.Now()
	r.usedMu.Lock()
	if r.used == nil {
		r.used = make(map[uint64]time.Time)
	}
	r.used[inode] = now
	r.usedMu.Unlock()
}

func (r *Reader) lastUse(inode uint64) time.Time {
	r.usedMu.Lock()
	defer r.usedMu.Unlock()
	return r.used[inode]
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
	suspended := r.remoteSuspended
	for key := range r.sliceCache {
		keys = append(keys, key)
	}
	r.sliceMu.RUnlock()
	if suspended {
		return 0, false
	}
	type use struct {
		inode uint64
		keys  []string
		last  time.Time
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
			u = &use{inode: inode, last: r.lastUse(inode)}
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
	slices.SortFunc(order, func(a, b *use) int { return a.last.Compare(b.last) })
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
			// Read or published since the keys were copied, or a moment ago.
			if last := r.lastUse(u.inode); !last.Equal(u.last) || time.Since(last) < mappingTrimKeep {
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
	for _, key := range keys {
		delete(r.sliceCache, key)
		delete(r.sliceFetched, key)
		delete(r.attrWitness, key)
	}
	r.usedMu.Lock()
	delete(r.used, inode)
	r.usedMu.Unlock()
}
