package cache

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/juicedata/juicefs/pkg/slicegraph"
)

// Which version of a file is it?
//
// A program can change a file and set its length and its date back. Two things
// still tell the versions apart: the change time, which every change of the file
// moves, and the list of its blocks, because each write gets blocks of its own. A
// chmod or a rename moves the change time too, and a compaction writes the same
// bytes to other blocks. So a file is the same when one of the two is the same.

// ctimesDiffer stands for a file that was seen with more than one change time.
const ctimesDiffer = -1

// seenCtime is the change time of a file, as every answer of the server since the
// first one said it for this size and date.
type seenCtime struct {
	attr ResidentAttr
	ns   int64
}

// noteCtime records the change time in an answer of the server. The caller does
// not hold sliceMu, and calls it before it publishes the list of the answer.
func (r *Reader) noteCtime(inode uint64, raw string) {
	attr, ns := decodeResidentAttr(raw), attrCtime(raw)
	if !attr.Valid || ns <= 0 {
		return
	}
	r.sliceMu.Lock()
	defer r.sliceMu.Unlock()
	if prior, known := r.inodeCtime[inode]; known && prior.attr == attr && prior.ns != ns {
		ns = ctimesDiffer
	}
	r.inodeCtime[inode] = seenCtime{attr: attr, ns: ns}
}

// attrCtime is the change time in the server's record of a file, for which
// decodeResidentAttr gives a valid answer.
func attrCtime(raw string) int64 {
	if len(raw) != 72 && len(raw) != 80 {
		return 0
	}
	b := []byte(raw)
	sec, ns := binary.BigEndian.Uint64(b[35:43]), binary.BigEndian.Uint32(b[43:47])
	if sec > 1<<33 || ns >= 1e9 {
		return 0
	}
	return int64(sec)*1e9 + int64(ns)
}

// KnownVersion says which version of a file this Mac has the block lists of: the
// checksum of the lists, and the change time that belongs to them, 0 when it is not
// known. ok is false when not every list is known. It asks nobody.
func (r *Reader) KnownVersion(inode uint64, expected ResidentAttr) (digest [sha256.Size]byte, ctimeNs int64, ok bool) {
	graph, err := r.ExportContentGraph(inode, expected)
	if err != nil {
		return digest, 0, false
	}
	digest = sha256.Sum256(graph.canonical)
	r.sliceMu.RLock()
	defer r.sliceMu.RUnlock()
	if seen := r.inodeCtime[inode]; seen.attr == expected && seen.ns > 0 {
		ctimeNs = seen.ns
	}
	for _, chunk := range graph.graph.Chunks {
		// A list from the disk of this Mac can be older than the change time.
		if r.sliceFetched[strconv.FormatUint(inode, 10)+"_"+strconv.FormatUint(uint64(chunk.Index), 10)].IsZero() {
			ctimeNs = 0
		}
	}
	return digest, ctimeNs, !r.stopped.Load()
}

// ErrNoBlockList says that the server's lists of a file cannot be compared.
var ErrNoBlockList = errors.New("the block lists of the file cannot be read")

// VersionOnServer is the checksum of the block lists that the server has now for the
// first length bytes of a file, to compare with that of KnownVersion.
func VersionOnServer(ctx context.Context, rdb *redis.Client, inode uint64, length int64) (digest [sha256.Size]byte, err error) {
	if rdb == nil || inode == 0 || length < 0 {
		return digest, ErrNoBlockList
	}
	chunks := (length + ChunkSize - 1) / ChunkSize
	graph := slicegraph.Graph{Version: slicegraph.Version, Length: uint64(length)}
	for start := int64(0); start < chunks; start += mappingPipeline {
		pipe := rdb.Pipeline()
		var asked []*redis.StringSliceCmd
		for c := start; c < min(start+mappingPipeline, chunks); c++ {
			asked = append(asked, pipe.LRange(ctx, fmt.Sprintf("c%d_%d", inode, c), 0, -1))
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return digest, fmt.Errorf("block lists: %w", err)
		}
		for i, cmd := range asked {
			list, err := decodeSliceRecords(cmd.Val())
			if err != nil {
				return digest, fmt.Errorf("%w: %w", ErrNoBlockList, err)
			}
			graph.Chunks = append(graph.Chunks, slicegraph.Chunk{Index: uint32(start) + uint32(i), Extents: list}) //nolint:gosec // a file has fewer chunks
		}
	}
	canonical, err := graph.Canonical()
	if err != nil {
		return digest, fmt.Errorf("%w: %w", ErrNoBlockList, err)
	}
	return sha256.Sum256(canonical), nil
}
