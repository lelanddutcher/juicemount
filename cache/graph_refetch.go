package cache

// graph_refetch.go: block lists of whole files, many in one round trip.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// mappingPipeline is how many block lists one round trip asks for: about
	// 44 KB up. The clients give a round trip 2 s, and a far link with some loss
	// can carry less than 1 Mbit/s up.
	mappingPipeline = 256
	// mappingTripTimeout bounds one round trip of RefetchGraphs.
	mappingTripTimeout = 10 * time.Second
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
	before     []time.Time // sliceFetched of each key when the question began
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
		if !f.Attr.Valid || f.Attr.Size < 0 || f.Inode == 0 {
			continue
		}
		n := int(max(f.Attr.Size-1, 0)/ChunkSize) + 1
		work[i].slices = make([][]SliceInfo, n)
		for c := range n {
			key := strconv.FormatUint(f.Inode, 10) + "_" + strconv.Itoa(c)
			work[i].keys = append(work[i].keys, key)
			work[i].before = append(work[i].before, r.sliceFetched[key])
			items = append(items, item{i, c})
		}
	}
	r.sliceMu.RUnlock()
	rdb := r.rdb.Load()
	if rdb == nil || suspended {
		return out, ErrCacheMiss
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
			if err = r.classifyMappingError(ctx, rdb, err); errors.Is(err, ErrVolumeBinding) {
				return out, err
			}
			if err != nil || len(rows) == 0 || decodeResidentAttr(rows[0]) != files[it.file].Attr {
				w.bad = true
			} else if w.slices[it.chunk], err = decodeSliceRecords(rows[1:]); err != nil {
				w.bad = true
			} else {
				r.noteCtime(files[it.file].Inode, rows[0])
			}
			if last && !w.bad && r.publishGraph(files[it.file], w, remoteEpoch) {
				out[it.file], _ = r.ExportContentGraph(files[it.file].Inode, files[it.file].Attr)
			}
		}
	}
	return out, nil
}

// publishGraph reports whether the lists in RAM may be used for the answer. It
// publishes nothing over a list that another read published after the question
// began: that one can be newer. The file's generation does not tell, because it
// stays when a list is published for a file whose lists were dropped before.
func (r *Reader) publishGraph(f GraphRequest, w *graphFetch, remoteEpoch uint64) bool {
	r.sliceMu.Lock()
	defer r.sliceMu.Unlock()
	if r.generationLocked(f.Inode) != w.generation || r.remoteEpoch != remoteEpoch || r.stopped.Load() {
		return false
	}
	for i, key := range w.keys {
		if !r.sliceFetched[key].Equal(w.before[i]) {
			return true // ExportContentGraph judges the lists that are there
		}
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
