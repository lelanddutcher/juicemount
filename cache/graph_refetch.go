package cache

// graph_refetch.go: block lists of whole files, many in one round trip, and the
// bound on how many lists stay in RAM.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// mappingPipeline is how many block lists one round trip asks for.
	mappingPipeline = 1024
	// mappingTripTimeout bounds one round trip of RefetchGraphs.
	mappingTripTimeout = 10 * time.Second
	// mappingMaxLists bounds the lists of files that are not pinned. A reconnect
	// compares every list with the server inside one deadline of 20 s, and the
	// snapshot has a size limit; both would end at some number.
	mappingMaxLists = 16384
)

var boundMappingAttrSHA = redis.NewScript(boundMappingAttrLua).Hash()

// queueMapping adds one bound mapping request to a pipeline. The first command
// of a round trip carries the script, the others only name it.
func (r *Reader) queueMapping(ctx context.Context, pipe redis.Pipeliner, key string, first bool) *redis.Cmd {
	inode, _, _ := strings.Cut(key, "_")
	keys := []string{"setting", "c" + key, "i" + inode}
	if first {
		return pipe.Eval(ctx, boundMappingAttrLua, keys, r.binding.UUID, r.binding.BlockSize/1024)
	}
	return pipe.EvalSha(ctx, boundMappingAttrSHA, keys, r.binding.UUID, r.binding.BlockSize/1024)
}

// GraphRequest is one version of a file.
type GraphRequest struct {
	Inode uint64
	Attr  ResidentAttr
}

type graphFetch struct {
	keys       []string
	slices     [][]SliceInfo
	generation cacheGeneration
	at         time.Time // before the first request
	bad        bool      // another version, or a list that cannot be decoded
}

// RefetchGraphs reads the complete block lists of files from the server again
// and publishes those of each file that still has the expected size and date.
// It reads no block. An answer without a digest means that nothing is known, or
// that the file is another version now. An error means that a round trip got no
// answer; the files that were complete before it have theirs.
func (r *Reader) RefetchGraphs(ctx context.Context, files []GraphRequest) ([]ContentGraphExport, error) {
	out := make([]ContentGraphExport, len(files))
	if r == nil || r.stopped.Load() || !r.binding.valid() {
		return out, ErrCacheMiss
	}
	type item struct{ file, chunk int }
	var items []item
	work := make([]graphFetch, len(files))
	r.sliceMu.RLock()
	remoteEpoch, suspended := r.remoteEpoch, r.remoteSuspended
	for i, f := range files {
		work[i].generation = r.generationLocked(f.Inode)
	}
	r.sliceMu.RUnlock()
	rdb := r.rdb.Load()
	if rdb == nil || suspended {
		return out, ErrCacheMiss
	}
	for i, f := range files {
		if !f.Attr.Valid || f.Attr.Size < 0 || f.Inode == 0 {
			continue
		}
		n := int(max(f.Attr.Size-1, 0)/ChunkSize) + 1
		work[i].slices = make([][]SliceInfo, n)
		for c := range n {
			work[i].keys = append(work[i].keys, strconv.FormatUint(f.Inode, 10)+"_"+strconv.Itoa(c))
			items = append(items, item{i, c})
		}
	}
	for start := 0; start < len(items); start += mappingPipeline {
		trip := items[start:min(start+mappingPipeline, len(items))]
		at := time.Now()
		pipe, cmds := rdb.Pipeline(), make([]*redis.Cmd, len(trip))
		for n, it := range trip {
			if it.chunk == 0 {
				work[it.file].at = at
			}
			cmds[n] = r.queueMapping(ctx, pipe, work[it.file].keys[it.chunk], n == 0)
		}
		tripCtx, cancel := context.WithTimeout(ctx, mappingTripTimeout)
		_, err := pipe.Exec(tripCtx)
		cancel()
		var reply redis.Error
		if err != nil && !errors.As(err, &reply) {
			return out, fmt.Errorf("block lists: %w", err)
		}
		for n, it := range trip {
			w, last := &work[it.file], it.chunk == len(work[it.file].keys)-1
			rows, err := cmds[n].StringSlice()
			if err = classifyMappingError(err); errors.Is(err, ErrVolumeBinding) {
				return out, err
			}
			if err != nil || len(rows) == 0 || decodeResidentAttr(rows[0]) != files[it.file].Attr {
				w.bad = true
			} else if w.slices[it.chunk], err = decodeSliceRecords(rows[1:]); err != nil {
				w.bad = true
			}
			if last && !w.bad && r.publishGraph(files[it.file], w, remoteEpoch) {
				out[it.file], _ = r.ExportContentGraph(files[it.file].Inode, files[it.file].Attr)
			}
		}
	}
	return out, nil
}

func (r *Reader) publishGraph(f GraphRequest, w *graphFetch, remoteEpoch uint64) bool {
	r.sliceMu.Lock()
	defer r.sliceMu.Unlock()
	if r.generationLocked(f.Inode) != w.generation || r.remoteEpoch != remoteEpoch || r.stopped.Load() {
		return false
	}
	persist := false
	for i, key := range w.keys {
		persist = r.publishMappingLocked(f.Inode, key, w.slices[i], f.Attr, w.at) || persist
	}
	if persist {
		r.scheduleMappingPersist()
	}
	return true
}

// BlocksOnDisk reports whether every block of the graph still has its file on
// this disk, by name and size. It does not read the bytes; every read of a
// block checks them.
func (r *Reader) BlocksOnDisk(ctx context.Context, e ContentGraphExport) bool {
	seen := map[string]struct{}{}
	for _, chunk := range e.graph.Chunks {
		for _, x := range chunk.Extents {
			if x.SliceID == 0 || x.Len == 0 {
				return false
			}
			for block := int64(x.Off) / r.blockSize; block <= (int64(x.Off)+int64(x.Len)-1)/r.blockSize; block++ {
				length, ok := r.blockLength(x, block)
				if !ok || ctx.Err() != nil {
					return false
				}
				name := r.blockPath(x.SliceID, block, length)
				if _, done := seen[name]; done {
					continue
				}
				seen[name] = struct{}{}
				if !blockFile(name, length) && !blockFile(r.hashBlockPath(x.SliceID, block, length), length) {
					return false
				}
			}
		}
	}
	return true
}

func blockFile(name string, length int64) bool {
	info, err := os.Lstat(name)
	return err == nil && info.Mode().IsRegular() && info.Size() == length+((length-1)/checksumBlock+1)*4
}

// DropOtherVersion drops the block lists of a file number when they were read
// with another size or date than the server has just confirmed for the file. The
// number can belong to another file since then (a server restored from a backup
// gives numbers out again).
func (r *Reader) DropOtherVersion(inode uint64, confirmed ResidentAttr) {
	r.sliceMu.RLock()
	known, ok := r.inodeAttr[inode]
	r.sliceMu.RUnlock()
	if ok && known.Valid && confirmed.Valid && known != confirmed {
		r.InvalidateSliceCache(inode)
	}
}

// SetPinnedInodes names the files whose block lists trimMappings never drops.
func (r *Reader) SetPinnedInodes(f func() (map[uint64]struct{}, error)) {
	if r != nil && f != nil {
		r.pinnedInodes.Store(&f)
	}
}

// trimMappings keeps at most limit lists of files that are not pinned. It drops
// whole files, the ones that were read longest ago first, down to three quarters.
// A dropped list costs its file one request at the next read. Without knowing the
// pinned files it drops nothing.
func (r *Reader) trimMappings(limit int) {
	r.sliceMu.RLock()
	total := len(r.sliceCache)
	r.sliceMu.RUnlock()
	f := r.pinnedInodes.Load()
	if total <= limit || f == nil {
		return
	}
	pinned, err := (*f)()
	if err != nil {
		return
	}
	type use struct {
		inode uint64
		lists int
		last  time.Time
	}
	r.sliceMu.Lock()
	defer r.sliceMu.Unlock()
	files, loose := map[uint64]*use{}, 0
	for key := range r.sliceCache {
		text, _, _ := strings.Cut(key, "_")
		inode, err := strconv.ParseUint(text, 10, 64)
		if _, keep := pinned[inode]; keep || err != nil {
			continue
		}
		u := files[inode]
		if u == nil {
			u = &use{inode: inode}
			files[inode] = u
		}
		if at := r.sliceFetched[key]; at.After(u.last) {
			u.last = at
		}
		u.lists++
		loose++
	}
	if loose <= limit {
		return
	}
	order := make([]*use, 0, len(files))
	for _, u := range files {
		order = append(order, u)
	}
	sort.Slice(order, func(i, j int) bool { return order[i].last.Before(order[j].last) })
	drop := map[uint64]struct{}{}
	for left := loose; left > limit*3/4; order = order[1:] {
		left -= order[0].lists
		drop[order[0].inode] = struct{}{}
		r.inodeEpoch[order[0].inode]++ // ends every promise that rests on the lists
		delete(r.inodeAttr, order[0].inode)
	}
	for key := range r.sliceCache {
		text, _, _ := strings.Cut(key, "_")
		if inode, err := strconv.ParseUint(text, 10, 64); err == nil {
			if _, gone := drop[inode]; gone {
				delete(r.sliceCache, key)
				delete(r.sliceFetched, key)
				delete(r.attrWitness, key)
			}
		}
	}
	log.Printf("cache: dropped the block lists of %d files that were read longest ago", len(drop))
}
