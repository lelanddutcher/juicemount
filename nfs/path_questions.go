package nfs

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/gather"
	"github.com/lelanddutcher/juicemount/metadata"
)

// Before the first read of a cached file, the server is asked whether the path
// still leads to it. A program that opens a project does that for hundreds of
// files at the same moment, so the questions share few round trips (gather).
//
// Three bounds hold: pathTrips round trips at a time, metadata.MaxPathProofs
// questions in each, and maxPathCallers READs that wait. A round trip whose
// callers have all given up still counts until it has ended, with the SQLite
// transaction that follows it, and StopHandler waits for it.
const (
	pathTrips      = 4
	maxPathCallers = 2048
	// pathTripTimeout bounds the wait for the server's answers, and then again
	// the record of them. A record that comes too late for the callers still
	// saves the next READ its question.
	pathTripTimeout = 2 * time.Second
	// pathWait is the longest that a READ waits for its answer on a near link.
	pathWait = 2 * time.Second
)

// pathKey is one question. The answer goes by the caller's retained file, never
// by the path alone.
type pathKey struct {
	selected metadata.CachePathBinding
	current  metadata.CachedFileIdentity
	epoch    uint64 // of the connection to the backend
}

type pathState struct {
	observed atomic.Pointer[metadata.CachePathObservation] // nil until the rows were read
	answered atomic.Bool                                   // the server's answers have come
	expires  atomic.Pointer[context.Context]               // of the wait for the server, then of the record
}

type pathQuestion = gather.Question[pathKey, pathState]

func (b *cacheBinding) newPathAsker() *gather.Asker[pathKey, pathState] {
	return &gather.Asker[pathKey, pathState]{
		Trips: pathTrips, Batch: metadata.MaxPathProofs, Callers: maxPathCallers, Pause: cache.AskPause,
		Ask: b.askPaths, Reuse: b.reusePathQuestion, Begin: b.beginWork, End: b.endWork,
	}
}

// reusePathQuestion: a question on the way serves a second caller only when a
// new look at the rows would find exactly the ones it was asked with. A question
// that the server has not answered in time is not asked twice.
func (b *cacheBinding) reusePathQuestion(q *pathQuestion) gather.Use {
	if ctx := q.State.expires.Load(); ctx != nil && errors.Is((*ctx).Err(), context.DeadlineExceeded) {
		return gather.Refuse
	}
	// An answer that has come is as old as its question. A caller that comes now
	// asks the server again, and finds what a teammate changed meanwhile.
	if o := q.State.observed.Load(); o == nil || q.State.answered.Load() || !b.paths.CachePathObservationFresh(*o) {
		return gather.AskAnew
	}
	if hook := b.testPathQuestionJoin; hook != nil {
		hook()
	}
	return gather.Join
}

// qualifyPath proves the path of a retained file and records it. It waits until
// ctx ends. That means retry; it never grants backing access.
func (b *cacheBinding) qualifyPath(ctx context.Context, selected metadata.CachePathBinding, current metadata.CachedFileIdentity, epoch uint64) (metadata.CachePathObservation, error) {
	return b.qualifyPathWithin(ctx, selected, current, epoch, 0)
}

// qualifyPathWithin also ends when the server has answered nobody for the time
// silence. A caller that only waits for its turn waits on.
func (b *cacheBinding) qualifyPathWithin(ctx context.Context, selected metadata.CachePathBinding, current metadata.CachedFileIdentity, epoch uint64, silence time.Duration) (metadata.CachePathObservation, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(b.workCtx, cancel)()
	q, err := b.pathAsker.Wait(ctx, pathKey{selected, current, epoch}, silence)
	if q == nil {
		return metadata.CachePathObservation{}, syscall.EAGAIN
	}
	var observed metadata.CachePathObservation
	if o := q.State.observed.Load(); o != nil {
		observed = *o
	}
	return observed, err
}

// proveForRead is qualifyPathWithin for a READ. timeout is how long the READ waits
// for a server that says nothing. While the server answers and there is only a
// queue, or a busy disk here, a READ has pathWait: "try later" costs the program
// 4 to 5 s on a Mac.
func (b *cacheBinding) proveForRead(ctx context.Context, selected metadata.CachePathBinding, current metadata.CachedFileIdentity, epoch uint64, timeout time.Duration) (metadata.CachePathObservation, error) {
	whole := timeout
	if !pin.IsOffline() {
		whole = max(timeout, pathWait)
	}
	ctx, cancel := context.WithTimeout(ctx, whole)
	defer cancel()
	return b.qualifyPathWithin(ctx, selected, current, epoch, timeout)
}

// askPaths is one trip: the rows of all paths, one question for them, and one
// record of the answers. Every path is judged by its own rows and its own answer.
func (b *cacheBinding) askPaths(questions []*pathQuestion) {
	for len(questions) > 0 { // nearly always one pass: one volume, one connection
		first := questions[0].Key
		var these, others []*pathQuestion
		for _, q := range questions {
			if q.Key.selected == first.selected && q.Key.epoch == first.epoch {
				these = append(these, q)
			} else {
				others = append(others, q)
			}
		}
		b.askPathsOf(first.selected, first.epoch, these)
		b.pathAsker.Settle(these...)
		questions = others
	}
}

func (b *cacheBinding) askPathsOf(selected metadata.CachePathBinding, epoch uint64, questions []*pathQuestion) {
	ctx, cancel := context.WithTimeout(b.workCtx, b.tripTimeout)
	defer cancel()
	names := make([]string, len(questions))
	for i, q := range questions {
		q.State.expires.Store(&ctx)
		names[i] = q.Key.current.Path
	}
	// Last of all: what happened to a path or to a folder above it meanwhile ends
	// its answer, whatever that was.
	defer func() {
		for _, q := range questions {
			if o := q.State.observed.Load(); o != nil && !b.paths.CachePathObservationCurrent(*o) && !errors.Is(q.Err, cache.ErrVolumeBinding) {
				q.Err = syscall.EAGAIN
			}
		}
	}()

	seen, errs := b.paths.CaptureCachePaths(ctx, names)
	var asked []*pathQuestion
	var requests []metadata.PathProofRequest
	for i, q := range questions {
		switch {
		case errs[i] == nil && b.paths.CachePathEligible(selected, q.Key.current):
			q.State.observed.Store(&seen[i]) // another question proved it since the caller looked
		case errs[i] == nil:
			q.State.observed.Store(&seen[i])
			asked = append(asked, q)
			requests = append(requests, metadata.PathProofRequest{Path: names[i], ExpectedInodes: seen[i].ExpectedInodes()})
		case ctx.Err() != nil:
			q.Err = syscall.EAGAIN
		default:
			q.Err = cache.ErrCacheMiss
		}
	}
	if len(asked) == 0 {
		return
	}
	answers := b.askServer(ctx, selected.FormatUUID, requests)
	late := ctx.Err() != nil
	for _, q := range asked {
		q.State.answered.Store(true)
	}

	var good []*pathQuestion
	var proven []metadata.ProvenCachePath
	var refused []metadata.CachePathObservation
	for i, q := range asked {
		observed, answer := *q.State.observed.Load(), answers[i]
		switch {
		case errors.Is(answer.Err, metadata.ErrReadProofVolume):
			q.Err = fmt.Errorf("%w: %w", cache.ErrVolumeBinding, answer.Err)
			b.refuseIdentity(q.Err)
		case errors.Is(answer.Err, metadata.ErrReadProofOtherFile):
			refused = append(refused, observed)
			q.Err = cache.ErrCacheMiss
		case late || errors.Is(answer.Err, context.Canceled) || errors.Is(answer.Err, context.DeadlineExceeded) || errors.Is(answer.Err, syscall.EAGAIN):
			q.Err = syscall.EAGAIN
		case answer.Err != nil:
			q.Err = cache.ErrCacheMiss
		case !b.session.MatchesRemoteObservation(epoch):
			q.Err = syscall.EAGAIN
		case !metadata.CachePathProofMatches(selected, observed, answer.Proof):
			refused = append(refused, observed)
			q.Err = cache.ErrCacheMiss
		default:
			good = append(good, q)
			proven = append(proven, metadata.ProvenCachePath{Observed: observed, Proof: answer.Proof})
		}
	}
	b.forgetPaths(refused...)
	if len(good) == 0 {
		return
	}
	record, done := context.WithTimeout(b.workCtx, b.tripTimeout)
	defer done()
	for _, q := range good {
		q.State.expires.Store(&record)
	}
	if hook := b.testBeforeRecord; hook != nil {
		hook()
	}
	for i, err := range b.paths.ConfirmCachePaths(record, selected, proven) {
		q := good[i]
		switch {
		case err != nil && record.Err() != nil:
			q.Err = syscall.EAGAIN
		case err != nil:
			q.Err = cache.ErrCacheMiss
		case !b.session.MatchesRemoteObservation(epoch) || !b.paths.CachePathEligible(selected, q.Key.current):
			q.Err = syscall.EAGAIN
		}
	}
}

// askServer sends one round trip and gives each request its own answer.
func (b *cacheBinding) askServer(ctx context.Context, uuid string, requests []metadata.PathProofRequest) []metadata.PathProofResult {
	if len(requests) == 1 {
		proof, err := b.readProof(ctx, uuid, requests[0].Path, requests[0].ExpectedInodes)
		if err == nil || errors.Is(err, metadata.ErrReadProofOtherFile) {
			b.pathAsker.Answered()
		}
		return []metadata.PathProofResult{{Proof: proof, Err: err}}
	}
	answers, err := b.readProofs(ctx, uuid, requests)
	if err == nil && len(answers) == len(requests) {
		b.pathAsker.Answered()
		return answers
	}
	if err == nil {
		err = metadata.ErrReadPathProof
	}
	answers = make([]metadata.PathProofResult, len(requests))
	for i := range answers {
		answers[i].Err = err
	}
	return answers
}
