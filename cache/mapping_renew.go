package cache

// mapping_renew.go: the age rule for reads that use the block lists in RAM.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/gather"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/redis/go-redis/v9"
)

const (
	// mappingRenewBatch is how many lists one round trip asks for: about 11 KB up
	// and 7 KB down.
	mappingRenewBatch = 64
	// mappingTrips is how many of these round trips run at the same moment.
	mappingTrips = 4
	// mappingAskers bounds the reads that wait for one.
	mappingAskers = 2048
	// mappingAskTimeout ends a round trip. A reader has its own, shorter time.
	mappingAskTimeout = 4 * time.Second
	// mappingWait is how long a reader waits for its turn while the server answers
	// others. Its own timeout is for a server that says nothing.
	mappingWait = 2 * time.Second
)

// mappingQuestion is one list that a reader needs now, or a neighbour that is
// asked for on the way. State is written before the request goes out.
type mappingQuestion = gather.Question[mappingKey, mappingAsked]

type mappingKey struct {
	inode uint64
	chunk int64
}

func (k mappingKey) String() string { return fmt.Sprintf("%d_%d", k.inode, k.chunk) }

type mappingAsked struct{ before atomic.Pointer[mappingBefore] }

// mappingBefore is what the reader had when the question went out.
type mappingBefore struct {
	there       bool
	fetched     time.Time
	generation  cacheGeneration
	remoteEpoch uint64
}

// AskPause is how long a round trip gathers questions. Alone on a near link it
// goes at once. On a far link it waits a hundredth of its way: the files that are
// opened together then go together, over a connection that is there already.
func AskPause(first bool) time.Duration {
	if first && !netprofile.Default().HighLatency() {
		return 0
	}
	return 2 * time.Millisecond
}

func (r *Reader) newMappingAsker() *gather.Asker[mappingKey, mappingAsked] {
	return &gather.Asker[mappingKey, mappingAsked]{
		Trips: mappingTrips, Batch: mappingRenewBatch, Callers: mappingAskers, Pause: AskPause,
		Ask: r.askMappings, Reuse: r.reuseMappingQuestion, Begin: r.beginMappingTrip, End: r.mappingTrips.Done,
	}
}

func (r *Reader) beginMappingTrip() bool {
	r.sliceMu.RLock() // Stop sets stopped under this lock and then waits
	defer r.sliceMu.RUnlock()
	if r.stopped.Load() {
		return false
	}
	r.mappingTrips.Add(1)
	return true
}

// reuseMappingQuestion: an answer from before a change that this reader has heard
// of does not count, so a question from before it serves nobody who comes now.
func (r *Reader) reuseMappingQuestion(q *mappingQuestion) gather.Use {
	before := q.State.before.Load()
	if before == nil {
		return gather.Join // it has not gone out: its answer is newer than the caller's look
	}
	r.sliceMu.RLock()
	defer r.sliceMu.RUnlock()
	if r.generationLocked(q.Key.inode) != before.generation || r.remoteEpoch != before.remoteEpoch {
		return gather.AskAnew
	}
	return gather.Join
}

// RenewMappings reads the lists of a file's chunks first to last again when one
// of them is older than the ordinary route accepts (mappingMaxAge). It asks once,
// also for the due lists that were read at about the same time: a folder of small
// files is opened together, and on a far link each question costs a round trip.
//
// nil: the lists in RAM are young enough, or there is no server to ask, or a list
// is missing, which the read itself finds out. An error: do not use them.
func (r *Reader) RenewMappings(inode uint64, first, last int64, timeout time.Duration) error {
	return r.askForMappings(inode, first, last, timeout, false)
}

// NeedMappings is RenewMappings that also asks for the lists that are missing.
func (r *Reader) NeedMappings(inode uint64, first, last int64, timeout time.Duration) error {
	return r.askForMappings(inode, first, last, timeout, true)
}

// MappingsNeeded reports whether NeedMappings would ask the server. RAM only.
func (r *Reader) MappingsNeeded(inode uint64, first, last int64) bool {
	return r != nil && r.binding.valid() && r.rdb.Load() != nil && len(r.mappingsToAsk(inode, first, last, true)) > 0
}

func (r *Reader) askForMappings(inode uint64, first, last int64, timeout time.Duration, missing bool) error {
	if r == nil || !r.binding.valid() {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), max(timeout, mappingWait))
	defer cancel()
	// Twice: a list that was only asked for on the way can stay as it was, and a
	// change that came between ends an answer.
	for range 2 {
		need := r.mappingsToAsk(inode, first, last, missing)
		if len(need) == 0 {
			return nil
		}
		errs := make(chan error, len(need))
		for _, key := range need[1:] { // nearly always none: a chunk is 64 MiB
			go func() {
				_, err := r.mappingAsker.Wait(ctx, key, timeout)
				errs <- err
			}()
		}
		_, err := r.mappingAsker.Wait(ctx, need[0], timeout)
		for range need[1:] {
			err = errors.Join(err, <-errs)
		}
		if err != nil {
			return err
		}
	}
	if len(r.mappingsToAsk(inode, first, last, missing)) > 0 {
		return ErrCacheMiss
	}
	return nil
}

// mappingsToAsk are the lists of the chunks that are too old, and with missing
// also those that are not there.
func (r *Reader) mappingsToAsk(inode uint64, first, last int64, missing bool) (need []mappingKey) {
	now := time.Now()
	r.sliceMu.RLock()
	defer r.sliceMu.RUnlock()
	for chunk := first; chunk <= last; chunk++ {
		k := mappingKey{inode, chunk}
		key := k.String()
		if _, there := r.sliceCache[key]; !there {
			if missing && !r.remoteSuspended && !r.stopped.Load() {
				need = append(need, k)
			}
			continue
		}
		if _, young := r.servableSlicesLocked(key, now); !young {
			need = append(need, k)
		}
	}
	return need
}

func (r *Reader) mappingsDue(inode uint64, first, last int64) bool {
	return len(r.mappingsToAsk(inode, first, last, false)) > 0
}

// dueBeside returns up to most due lists that were fetched at about the same time
// as the first of asked that is due.
func (r *Reader) dueBeside(asked []*mappingQuestion, most int) []mappingKey {
	type dueMapping struct {
		key     string
		fetched time.Time
	}
	var due []dueMapping
	now := time.Now()
	r.sliceMu.RLock()
	for key := range r.sliceCache {
		if _, young := r.servableSlicesLocked(key, now); !young {
			due = append(due, dueMapping{key, r.sliceFetched[key]})
		}
	}
	r.sliceMu.RUnlock()
	slices.SortFunc(due, func(a, b dueMapping) int {
		if c := a.fetched.Compare(b.fetched); c != 0 {
			return c
		}
		return strings.Compare(a.key, b.key)
	})
	at := -1 // a missing list has no neighbours
	for _, q := range asked {
		key := q.Key.String()
		if at = slices.IndexFunc(due, func(d dueMapping) bool { return d.key == key }); at >= 0 {
			break
		}
	}
	if at < 0 {
		return nil
	}
	from := max(0, min(at-most/2, len(due)-most))
	out := make([]mappingKey, 0, most)
	for _, d := range due[from:min(from+most, len(due))] {
		text, chunk, _ := strings.Cut(d.key, "_")
		var k mappingKey
		k.inode, _ = strconv.ParseUint(text, 10, 64)
		k.chunk, _ = strconv.ParseInt(chunk, 10, 64)
		out = append(out, k)
	}
	return out
}

// askMappings is one round trip.
func (r *Reader) askMappings(asked []*mappingQuestion) {
	fail := func(err error) {
		for _, q := range asked {
			q.Err = err
		}
	}
	rdb := r.rdb.Load()
	if rdb == nil {
		fail(ErrCacheMiss)
		return
	}
	var beside []*mappingQuestion // nobody has asked for them yet
	if room := mappingRenewBatch - len(asked); room > 0 {
		for _, key := range r.dueBeside(asked, mappingRenewBatch) {
			if len(beside) == room {
				break
			}
			if q, added := r.mappingAsker.Add(key); added {
				beside = append(beside, q)
			}
		}
		defer func() { r.mappingAsker.Settle(beside...) }()
	}
	asked = append(slices.Clip(asked), beside...)
	now := time.Now()
	var open []*mappingQuestion
	r.sliceMu.RLock()
	for _, q := range asked {
		_, there := r.sliceCache[q.Key.String()]
		if _, young := r.servableSlicesLocked(q.Key.String(), now); young {
			continue // another question brought it since the caller looked
		}
		open = append(open, q)
		q.State.before.Store(&mappingBefore{there, r.sliceFetched[q.Key.String()], r.generationLocked(q.Key.inode), r.remoteEpoch})
	}
	r.sliceMu.RUnlock()
	if asked = open; len(asked) == 0 {
		return
	}
	at := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), mappingAskTimeout)
	defer cancel()
	pipe, cmds := rdb.Pipeline(), make([]*redis.Cmd, len(asked))
	for i, q := range asked {
		cmds[i] = r.queueMapping(ctx, pipe, q.Key.String(), i == 0)
	}
	_, err := pipe.Exec(ctx)
	var reply redis.Error
	if err != nil && !errors.As(err, &reply) {
		fail(fmt.Errorf("block lists: %w", err))
		return
	}
	r.mappingAsker.Answered()
	persist := false
	for i, q := range asked {
		rows, err := cmds[i].StringSlice()
		if err = r.classifyMappingError(ctx, rdb, err); errors.Is(err, ErrVolumeBinding) {
			fail(err)
			break
		}
		if err == nil && len(rows) == 0 {
			err = ErrSliceMapping
		}
		var list []SliceInfo
		if err == nil {
			list, err = decodeSliceRecords(rows[1:])
		}
		if err != nil {
			q.Err = fmt.Errorf("%w: %w", ErrCacheMiss, err)
			continue
		}
		r.noteCtime(q.Key.inode, rows[0])
		changed, err := r.publishAsked(q, list, decodeResidentAttr(rows[0]), at)
		q.Err = err
		persist = changed || persist
	}
	if persist {
		r.scheduleMappingPersist()
	}
}

// publishAsked takes the answer to one question. It reports whether the snapshot
// must be written again.
func (r *Reader) publishAsked(q *mappingQuestion, list []SliceInfo, attr ResidentAttr, at time.Time) (bool, error) {
	key, before := q.Key.String(), q.State.before.Load()
	wanted := r.mappingAsker.Wanted(q)
	r.sliceMu.Lock()
	defer r.sliceMu.Unlock()
	if r.remoteEpoch != before.remoteEpoch || r.stopped.Load() {
		return false, ErrCacheMiss
	}
	// Only over the very list that was asked about: one that was published since
	// can be newer, and a dropped one must not come back.
	had, there := r.sliceCache[key]
	if r.generationLocked(q.Key.inode) != before.generation || there != before.there || there && !r.sliceFetched[key].Equal(before.fetched) {
		return false, nil
	}
	prior, known := r.inodeAttr[q.Key.inode]
	if there && !sliceMappingsEqual(had, list) && (!known || prior == attr) {
		// The server wrote the blocks of an unchanged file again (a compaction).
		// The former list still gives the right bytes, from blocks that can be the
		// only ones on this disk: a ready pin's. So a neighbour keeps it, and stays
		// due. The file that is read takes the new list, and a promise that rests on
		// the former one ends.
		if !wanted {
			return false, nil
		}
		r.inodeEpoch[q.Key.inode]++
	}
	return r.publishMappingLockedWithTouch(q.Key.inode, key, list, attr, at, wanted), nil
}
