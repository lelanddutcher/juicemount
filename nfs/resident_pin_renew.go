package nfs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A ready pin whose folder has a new date gets a new proof here (the pin guard
// asks, internal/cache/pin/pathproof.go).

// PathOutdated reports that nothing about the pinned file has changed here, and
// that its path is not proven as it is now: a folder above it has another date,
// or a read was refused by the server and ended the record. RAM only.
func (p *OwnedPinProvider) PathOutdated(e pin.Entry) bool {
	live, ok := p.authority(e)
	return ok && p.unchanged(e, live) && !p.h.cacheBinding.Load().paths.CachePathEligible(live.pathBinding(), live.identity)
}

// ProvePaths asks the server about the entries, many in one round trip. Only the
// server's own answer that another file or version is at a path is a refusal.
func (p *OwnedPinProvider) ProvePaths(ctx context.Context, entries []pin.Entry) []pin.PathAnswer {
	out := make([]pin.PathAnswer, len(entries))
	b := p.h.cacheBinding.Load()
	if b == nil || b.paths == nil || b.session == nil || b.readProofs == nil || !b.beginWork() {
		return out
	}
	defer b.endWork()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(b.workCtx, cancel)()
	for start := 0; start < len(entries); start += metadata.MaxPathProofs {
		end := min(start+metadata.MaxPathProofs, len(entries))
		if !p.provePathBatch(ctx, b, entries[start:end], out[start:end]) {
			break
		}
	}
	return out
}

// pathProofTimeout bounds one round trip of provePathBatch.
const pathProofTimeout = 10 * time.Second

// provePathBatch reports false when the server did not answer at all.
func (p *OwnedPinProvider) provePathBatch(ctx context.Context, b *cacheBinding, entries []pin.Entry, out []pin.PathAnswer) bool {
	epoch, ready := b.session.RemoteObservation()
	binding, valid := b.session.SnapshotBinding()
	if !ready || !valid || ctx.Err() != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, pathProofTimeout)
	defer cancel()
	selected := metadata.CachePathBinding{Digest: binding.Backend, FormatUUID: binding.UUID}
	var asked []int // index in entries
	var observed []metadata.CachePathObservation
	var questions []metadata.PathProofRequest
	for i, e := range entries {
		name, ok := p.inMount(e.Path)
		if !ok {
			continue
		}
		o, err := b.paths.CaptureCachePathContext(ctx, name)
		if err != nil {
			continue
		}
		asked, observed = append(asked, i), append(observed, o)
		questions = append(questions, metadata.PathProofRequest{Path: name, ExpectedInodes: o.ExpectedInodes()})
	}
	answers, err := b.readProofs(ctx, selected.FormatUUID, questions)
	if err != nil || len(answers) != len(questions) || !b.session.MatchesRemoteObservation(epoch) {
		return false
	}
	for n, answer := range answers {
		switch {
		case errors.Is(answer.Err, metadata.ErrReadProofVolume):
			b.refuseIdentity(fmt.Errorf("%w: %w", cache.ErrVolumeBinding, answer.Err))
			return false
		case errors.Is(answer.Err, metadata.ErrReadProofOtherFile),
			answer.Err == nil && !metadata.CachePathProofMatches(selected, observed[n], answer.Proof):
			b.forgetPath(ctx, observed[n])
			out[asked[n]] = pin.PathRefused
		case answer.Err != nil:
		case b.paths.ConfirmCachePathContext(ctx, selected, observed[n], answer.Proof) == nil:
			out[asked[n]] = pin.PathProven
		}
	}
	return true
}

// beginWork admits one job that StopHandler must wait for. endWork ends it.
func (b *cacheBinding) beginWork() bool {
	b.workMu.Lock()
	defer b.workMu.Unlock()
	if b.workClosed {
		return false
	}
	b.workActive++
	return true
}

func (b *cacheBinding) endWork() {
	b.workMu.Lock()
	defer b.workMu.Unlock()
	b.workActive--
	if b.workClosed && b.workActive == 0 {
		close(b.workDone)
	}
}
