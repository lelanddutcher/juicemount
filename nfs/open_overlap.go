package nfs

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// A cold first read on a far link waits for round trips in series: the
// direct SSD reader's path proof, then its chunk mapping, then (on a miss)
// the FUSE open, then the FUSE read. Each costs one link round trip or more
// (remote lab, abroad: 0.2 + 0.2 + 0.4-0.6 s before the read starts). The
// mapping and the open do not depend on the proof's answer, so they start
// with it:
//
//   - the mapping fetch runs beside the proof (one round trip instead of two
//     when the blocks are local, as after a relaunch with a warm cache);
//   - when the reader has no mapping of the chunk in RAM (the file has no
//     known local blocks), the FUSE open starts too, and the read joins it
//     through the FD pool's single-flight.
//
// Neither grants anything: the proof still decides whether local blocks may
// be read, and the FUSE read path is unchanged. JM_OPEN_OVERLAP=0 turns both
// off.
var openOverlapOff = os.Getenv("JM_OPEN_OVERLAP") == "0"

// farLink is the link test readOpenTimeoutFor uses: a round trip is expensive.
func farLink() bool {
	p := netprofile.Default()
	c := p.Class()
	return p.HighLatency() || c == netprofile.ClassSlow || c == netprofile.ClassMetered
}

// Seams for tests: the reader's RAM mapping check and its bounded prepare.
var (
	chunkMappingInRAM   = (*cache.Reader).HasChunkMapping
	prepareChunkMapping = (*cache.Reader).PrepareChunkMapping
)

// overlapOpenStarted counts overlapped opens (tests and diagnostics).
var overlapOpenStarted atomic.Int64

// readHandleOpenWithTimeout is the pooled read open within timeout. The
// engine gates and bounds the FUSE open itself, so no second gate is taken
// here. A lease that arrives after the bound is released by a watcher.
func readHandleOpenWithTimeout(reads *readHandlePool, ref NodeRef, timeout time.Duration) (*readHandleLease, error, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	type result struct {
		l   *readHandleLease
		err error
	}
	ch := make(chan result, 1)
	go func() {
		l, err := reads.acquireCtx(ctx, ref)
		ch <- result{l, err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case r := <-ch:
		if r.l == nil && errors.Is(r.err, context.DeadlineExceeded) {
			return nil, nil, false // the bound passed first: a timeout, not an error
		}
		return r.l, r.err, true
	case <-timer.C:
		go func() {
			if r := <-ch; r.l != nil {
				r.l.Release()
			}
		}()
		return nil, nil, false
	}
}

// startOverlappedOpen begins the pooled open of a file whose read is about to
// consult the SSD reader. The handle goes to the read pool and its lease is
// released at once; the read's own ensureFuseFD then finds the pooled entry
// or joins the open in flight. At most one per cachedFile.
func (f *cachedFile) startOverlappedOpen(off int64) {
	if openOverlapOff || f.reads == nil || f.handler == nil || f.handler.testRefuseFUSEContentReads ||
		pin.IsOffline() || off < 0 || f.cacheReader == nil || chunkMappingInRAM(f.cacheReader, f.inode, off/cache.ChunkSize) ||
		!farLink() || !f.overlapOpen.CompareAndSwap(false, true) {
		return
	}
	if farLineOn && farOpensAhead.Add(1) > farOpensAheadMax {
		farOpensAhead.Add(-1)
		return // many files at once: each is opened by its question for the size, or in its turn (far_read.go)
	}
	reads, ref := f.reads, f.readRef()
	overlapOpenStarted.Add(1)
	go func() {
		if farLineOn {
			defer farOpensAhead.Add(-1)
		}
		if l, err, ok := readHandleOpenWithTimeout(reads, ref, readOpenTimeout()); ok && err == nil {
			l.Release()
		}
	}()
}

// prepareMappingBesideProof starts the bounded mapping fetch of the chunk at
// off while the caller proves the path. The foreground lookup after the
// proof joins it or finds it in RAM. The job is binding work, so a stop
// waits for it.
func (b *cacheBinding) prepareMappingBesideProof(r *cache.Reader, inode uint64, off int64, timeout time.Duration) {
	if openOverlapOff || r == nil || off < 0 || timeout <= 0 || chunkMappingInRAM(r, inode, off/cache.ChunkSize) || !farLink() {
		return
	}
	b.workMu.Lock()
	if b.workClosed {
		b.workMu.Unlock()
		return
	}
	b.workActive++
	b.workMu.Unlock()
	go func() {
		defer func() {
			b.workMu.Lock()
			b.workActive--
			if b.workClosed && b.workActive == 0 {
				close(b.workDone)
			}
			b.workMu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(b.workCtx, timeout)
		defer cancel()
		_ = prepareChunkMapping(r, ctx, inode, off/cache.ChunkSize)
	}()
}
