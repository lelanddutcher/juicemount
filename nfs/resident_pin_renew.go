package nfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A ready pin whose folder has a new date gets a new proof here (the pin guard
// asks, internal/cache/pin/pathproof.go).

// PathOutdated reports that the pin was ready and needs the server now: its path
// is not proven as it is (a folder above it has another date, or a read was
// refused and ended the record), or its row or its list of blocks was read
// again, which ends "ready" also when nothing is different. RAM only.
func (p *OwnedPinProvider) PathOutdated(e pin.Entry) bool {
	live, ok := p.authority(e)
	return ok && p.settled(e, live) &&
		!(p.sameFile(live) && p.h.cacheBinding.Load().paths.CachePathEligible(live.pathBinding(), live.identity))
}

// ProvePaths asks the server about the entries, many in one round trip. Only the
// server's own answer that another file or version is at a path is a refusal. A
// file whose row was read again is one too, without a question: only a worker can
// check its bytes, and they are on this disk. A pin that only lost its list of
// blocks gets it back from the server (relist).
func (p *OwnedPinProvider) ProvePaths(ctx context.Context, entries []pin.Entry) []pin.PathAnswer {
	out, _ := p.ProvePathsBatch(ctx, entries)
	return out
}

// ProvePathsBatch runs ProvePaths and also reports, per entry, whether the
// entry was definitively handled (answered by the server or locally unprovable
// such as a hard link or non-admitted Ready row) versus left unanswered by
// server/transport silence (offline, timeout, BUSY, or epoch change).
func (p *OwnedPinProvider) ProvePathsBatch(ctx context.Context, entries []pin.Entry) ([]pin.PathAnswer, []bool) {
	out := make([]pin.PathAnswer, len(entries))
	handled := make([]bool, len(entries))
	b := p.h.cacheBinding.Load()
	if b == nil || b.paths == nil || b.session == nil || b.readProofs == nil || !b.beginWork() {
		return out, handled
	}
	defer b.endWork()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(b.workCtx, cancel)()
	if !p.relist(ctx, b, entries, out) {
		return out, handled
	}
	for start := 0; start < len(entries); start += metadata.MaxPathProofs {
		end := min(start+metadata.MaxPathProofs, len(entries))
		if !p.provePathBatch(ctx, b, entries[start:end], out[start:end], handled[start:end]) {
			break
		}
	}
	return out, handled
}

// relist gives the pins back their lists of blocks where only the list was
// dropped: the same row, the same folders, no writer. A block of juicefs never
// changes its bytes, so the same list with all its blocks on this disk is the
// file that the pin has checked, and nothing is read. With another list, or a
// block that is gone, the pin goes back to the workers. False: no answer.
func (p *OwnedPinProvider) relist(ctx context.Context, b *cacheBinding, entries []pin.Entry, out []pin.PathAnswer) bool {
	var asked []int // index in entries
	var files []cache.GraphRequest
	r := p.h.cacheReader.Load()
	for i, e := range entries {
		live, ok := p.authority(e)
		if !ok || live.token.Valid() || live.reader != r || !p.sameRow(live) {
			continue
		}
		asked = append(asked, i)
		files = append(files, cache.GraphRequest{Inode: live.identity.Inode, Attr: cache.ResidentAttr{Size: live.identity.Size, MtimeNS: live.identity.MtimeNS, Valid: true}})
	}
	if len(files) == 0 {
		return true
	}
	images, err := r.RefetchGraphs(ctx, files)
	b.refuseIdentity(err)
	for n, image := range images {
		if image.Digest == "" { // no answer, or another version: the path's proof tells
			continue
		}
		e := entries[asked[n]]
		live, ok := p.authority(e)
		if !ok {
			continue
		}
		if b.beforeNewToken != nil {
			b.beforeNewToken()
		}
		if image.Digest != live.blocks || !r.BlocksOnDisk(ctx, image) {
			if ctx.Err() == nil {
				out[asked[n]] = pin.PathRefused
			}
			continue
		}
		if token, err := r.ResidentEOF(live.identity.Inode, files[n].Attr); err == nil && image.Token.Valid() {
			p.renewToken(e, token)
		}
	}
	return err == nil
}

func (p *OwnedPinProvider) renewToken(e pin.Entry, token cache.ResidentToken) {
	p.mu.Lock()
	defer p.mu.Unlock()
	key := e.Path + "\x00" + e.Generation
	if live, ok := p.live[key]; ok {
		live.token = token
		p.live[key] = live
	}
}

// pathProofTimeout bounds one round trip of provePathBatch.
const pathProofTimeout = 10 * time.Second

// provePathBatch reports false when the server did not answer at all.
func (p *OwnedPinProvider) provePathBatch(ctx context.Context, b *cacheBinding, entries []pin.Entry, out []pin.PathAnswer, handled []bool) bool {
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
		live, ok := p.authority(e)
		if !ok {
			// Not admitted in RAM (e.g. failed RestoreReady or revoked): not
			// transport silence, so advance past it without starving healthy pins.
			handled[i] = true
			continue
		}
		if !p.sameRow(live) {
			out[i] = pin.PathRefused
		}
		if out[i] == pin.PathRefused { // also by relist
			handled[i] = true
			continue
		}
		name := live.identity.Path
		o, err := b.paths.CaptureCachePathContext(ctx, name)
		if err != nil {
			if ctx.Err() == nil {
				// Local mirror cannot form a path observation for this entry;
				// not server silence.
				handled[i] = true
			}
			continue
		}
		asked, observed = append(asked, i), append(observed, o)
		questions = append(questions, metadata.PathProofRequest{Path: name, ExpectedInodes: o.ExpectedInodes()})
	}
	if len(questions) == 0 {
		return true
	}
	answers, err := b.readProofs(ctx, selected.FormatUUID, questions)
	if err != nil || len(answers) != len(questions) || !b.session.MatchesRemoteObservation(epoch) {
		return false
	}
	var refused []metadata.CachePathObservation
	defer func() { b.forgetPaths(refused...) }()
	for n, answer := range answers {
		switch {
		case errors.Is(answer.Err, metadata.ErrReadProofVolume):
			b.refuseIdentity(fmt.Errorf("%w: %w", cache.ErrVolumeBinding, answer.Err))
			return false
		case errors.Is(answer.Err, metadata.ErrReadProofOtherFile),
			answer.Err == nil && !metadata.CachePathProofMatches(selected, observed[n], answer.Proof):
			refused = append(refused, observed[n])
			out[asked[n]] = pin.PathRefused
			handled[asked[n]] = true
			p.noteRootSuspect(entries[asked[n]].PinRoot)
		case errors.Is(answer.Err, metadata.ErrReadProofHardLink):
			// Server answered cleanly: hardlinked file has Parent=0 and cannot
			// be proved by single-parent path proofs. Advance cursor without retry.
			handled[asked[n]] = true
		case answer.Err != nil:
			// Transient server/script error (e.g. Redis BUSY): keep unanswered.
		case p.provenAlready(b, entries[asked[n]], observed[n]) || b.paths.ConfirmCachePathContext(ctx, selected, observed[n], answer.Proof) == nil:
			handled[asked[n]] = true
			if live, ok := p.authority(entries[asked[n]]); ok && live.token.Valid() {
				out[asked[n]] = pin.PathProven
			}
		default:
			if ctx.Err() == nil {
				// Confirm raced with a local mirror update; not server silence.
				handled[asked[n]] = true
			}
		}
	}
	return true
}

// provenAlready reports that the record says what the answer says. The guard asks
// about pins in turn, and most answers are news of nothing: no write for them.
func (p *OwnedPinProvider) provenAlready(b *cacheBinding, e pin.Entry, observed metadata.CachePathObservation) bool {
	live, ok := p.authority(e)
	return ok && b.paths.CachePathObservationCurrent(observed) && b.paths.CachePathEligible(live.pathBinding(), live.identity)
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

var errNoPinStore = errors.New("the pin store is not open yet")

// pinnedInodes are the files whose block lists the cache reader must keep. The
// reader starts before the pin store is there; that is not "no pins".
func (h *JuiceMountHandler) pinnedInodes() (map[uint64]struct{}, error) {
	out := map[uint64]struct{}{}
	pins := h.pinStore.Load()
	if pins == nil {
		return nil, errNoPinStore
	}
	paths, err := pins.PinInodes()
	if err != nil {
		return nil, err
	}
	for _, inode := range paths {
		out[inode] = struct{}{}
	}
	// JM_PIN_WHOLE_BLOCKS=0 records no inode; the pin's own witness has it.
	ready, err := pins.ReadyWithoutInode()
	if err != nil {
		return nil, err
	}
	for _, authority := range ready {
		var w pinWitness
		if json.Unmarshal(authority, &w) == nil && w.Inode != 0 {
			out[w.Inode] = struct{}{}
		}
	}
	return out, nil
}
