package cache

// mapping_renew.go: the age rule for reads that use the block lists in RAM.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// mappingRenewBatch is how many lists one question of RenewMappings asks for:
// about 11 KB up and 7 KB down.
const mappingRenewBatch = 64

// RenewMappings reads the lists of a file's chunks first to last again when one
// of them is older than the ordinary route accepts (mappingMaxAge). It asks once,
// also for the due lists that were read at about the same time: a folder of small
// files is opened together, and on a far link each question costs a round trip.
//
// nil: the lists in RAM are young enough, or there is no server to ask, or a list
// is missing, which the read itself finds out. An error: do not use them.
func (r *Reader) RenewMappings(inode uint64, first, last int64, timeout time.Duration) error {
	if r == nil || !r.binding.valid() || !r.mappingsDue(inode, first, last) {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	// One question at a time: the one under way often has this file's lists too.
	select {
	case r.renewSlot <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-r.renewSlot }()
	if !r.mappingsDue(inode, first, last) {
		return nil
	}
	if err := r.renewAround(ctx, inode, first, last); err != nil {
		return err
	}
	if r.mappingsDue(inode, first, last) {
		return ErrCacheMiss
	}
	return nil
}

func (r *Reader) mappingsDue(inode uint64, first, last int64) bool {
	now := time.Now()
	r.sliceMu.RLock()
	defer r.sliceMu.RUnlock()
	for chunk := first; chunk <= last; chunk++ {
		key := fmt.Sprintf("%d_%d", inode, chunk)
		if _, there := r.sliceCache[key]; !there {
			continue
		}
		if _, young := r.servableSlicesLocked(key, now); !young {
			return true
		}
	}
	return false
}

type dueMapping struct {
	key        string
	inode      uint64
	fetched    time.Time
	generation cacheGeneration
}

// dueAround returns the due lists of the chunks first to last and their
// neighbours in the order of the last fetch.
func (r *Reader) dueAround(inode uint64, first, last int64) (due []dueMapping, remoteEpoch uint64) {
	now := time.Now()
	r.sliceMu.RLock()
	for key := range r.sliceCache {
		if _, young := r.servableSlicesLocked(key, now); !young {
			due = append(due, dueMapping{key: key, fetched: r.sliceFetched[key]})
		}
	}
	remoteEpoch = r.remoteEpoch
	r.sliceMu.RUnlock()
	slices.SortFunc(due, func(a, b dueMapping) int {
		if c := a.fetched.Compare(b.fetched); c != 0 {
			return c
		}
		return strings.Compare(a.key, b.key)
	})
	at := slices.IndexFunc(due, func(d dueMapping) bool { return d.key == fmt.Sprintf("%d_%d", inode, first) })
	from := max(0, min(max(at, 0)-mappingRenewBatch/2, len(due)-mappingRenewBatch))
	near := slices.Clone(due[from:min(from+mappingRenewBatch, len(due))])
	for chunk := first; chunk <= last; chunk++ { // a read asks for all of its own
		key := fmt.Sprintf("%d_%d", inode, chunk)
		if i := slices.IndexFunc(due, func(d dueMapping) bool { return d.key == key }); i >= 0 && (i < from || i >= from+len(near)) {
			near = append(near, due[i])
		}
	}
	r.sliceMu.RLock()
	defer r.sliceMu.RUnlock()
	for i := range near {
		text, _, _ := strings.Cut(near[i].key, "_")
		near[i].inode, _ = strconv.ParseUint(text, 10, 64)
		near[i].generation = r.generationLocked(near[i].inode)
	}
	return near, remoteEpoch
}

func (r *Reader) renewAround(ctx context.Context, inode uint64, first, last int64) error {
	rdb := r.rdb.Load()
	if rdb == nil {
		return ErrCacheMiss
	}
	asked, remoteEpoch := r.dueAround(inode, first, last)
	if len(asked) == 0 {
		return nil
	}
	at := time.Now()
	pipe, cmds := rdb.Pipeline(), make([]*redis.Cmd, len(asked))
	for i, d := range asked {
		cmds[i] = r.queueMapping(ctx, pipe, d.key, i == 0)
	}
	_, err := pipe.Exec(ctx)
	var reply redis.Error
	if err != nil && !errors.As(err, &reply) {
		return fmt.Errorf("block lists: %w", err)
	}
	persist := false
	for i, d := range asked {
		rows, err := cmds[i].StringSlice()
		if err = classifyMappingError(err); errors.Is(err, ErrVolumeBinding) {
			return err
		}
		if err != nil || len(rows) == 0 {
			continue
		}
		list, err := decodeSliceRecords(rows[1:])
		if err != nil {
			continue
		}
		r.noteCtime(d.inode, rows[0])
		r.sliceMu.Lock()
		if r.remoteEpoch != remoteEpoch || r.stopped.Load() {
			r.sliceMu.Unlock()
			return ErrCacheMiss
		}
		// Only over the very list that was due: one that was published since can
		// be newer, and a dropped one must not come back.
		had, there := r.sliceCache[d.key]
		if there && r.generationLocked(d.inode) == d.generation && r.sliceFetched[d.key].Equal(d.fetched) {
			attr := decodeResidentAttr(rows[0])
			prior, known := r.inodeAttr[d.inode]
			if !sliceMappingsEqual(had, list) && (!known || prior == attr) {
				// The server wrote the blocks of an unchanged file again (a
				// compaction). The former list still gives the right bytes, from
				// blocks that can be the only ones on this disk: a ready pin's. So
				// a neighbour keeps it, and stays due. The file that is read takes
				// the new list, and a promise that rests on the former one ends.
				if d.inode != inode {
					r.sliceMu.Unlock()
					continue
				}
				r.inodeEpoch[d.inode]++
			}
			persist = r.publishMappingLocked(d.inode, d.key, list, attr, at) || persist
		}
		r.sliceMu.Unlock()
	}
	if persist {
		r.scheduleMappingPersist()
	}
	return nil
}
