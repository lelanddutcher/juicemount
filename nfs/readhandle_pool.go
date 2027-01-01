package nfs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// readHandleLease is a refcounted handle lease; each instance tracks its own
// released flag so double-Release is idempotent and Retain returns a fresh lease.
type readHandleLease struct {
	pool      *readHandlePool
	entry     *rhEntry
	h         ReadHandle
	ownedRefs *atomic.Int64 // non-nil for unpooled owning leases
	released  atomic.Bool
}

func fileLease(f *os.File) *readHandleLease {
	if f == nil {
		return nil
	}
	return &readHandleLease{h: &fuseReadHandle{f: f}}
}

func ownedFileLease(f *os.File) *readHandleLease {
	if f == nil {
		return nil
	}
	return newUnpooledLease(&fuseReadHandle{f: f})
}

func newUnpooledLease(h ReadHandle) *readHandleLease {
	refs := &atomic.Int64{}
	refs.Store(1)
	return &readHandleLease{h: h, ownedRefs: refs}
}

func (l *readHandleLease) Handle() ReadHandle {
	if l == nil {
		return nil
	}
	return l.h
}

func (l *readHandleLease) Ino() uint64 {
	if l == nil || l.h == nil {
		return 0
	}
	return l.h.Ino()
}

func (l *readHandleLease) Epoch() uint64 {
	if l == nil || l.h == nil {
		return 0
	}
	return l.h.Epoch()
}

func (l *readHandleLease) Retain() *readHandleLease {
	if l == nil || l.released.Load() {
		return nil
	}
	if l.pool != nil {
		l.pool.mu.Lock()
		defer l.pool.mu.Unlock()
		if l.released.Load() {
			return nil
		}
		l.entry.refs++
		return &readHandleLease{pool: l.pool, entry: l.entry, h: l.h}
	}
	for l.ownedRefs != nil {
		if cur := l.ownedRefs.Load(); cur <= 0 || l.released.Load() {
			return nil
		} else if l.ownedRefs.CompareAndSwap(cur, cur+1) {
			return &readHandleLease{h: l.h, ownedRefs: l.ownedRefs}
		}
	}
	return &readHandleLease{h: l.h}
}

func (l *readHandleLease) Release() {
	if l == nil || !l.released.CompareAndSwap(false, true) {
		return
	}
	if l.pool != nil {
		l.pool.releaseEntry(l.entry)
	} else if l.ownedRefs != nil && l.ownedRefs.Add(-1) == 0 && l.h != nil {
		_ = l.h.Close()
	}
}

type readPoolStats struct{ cached, inUse, unmapped, inFlight int }
type flightKey struct {
	ino uint64
	rel string
}
type rhFlight struct {
	key        flightKey
	ino, epoch uint64
	rel        string
	started    time.Time
	done       chan struct{}
	err        error
	poisoned   bool
	joiners    int
}
type rhEntry struct {
	ino, seq uint64
	h        ReadHandle
	rels     map[string]bool
	refs     int
	lastUsed time.Time
	unmapped bool
	// For an engine that asks about names (DirectEngine): the path last found
	// to lead to ino, when that was asked, and the question now under way.
	named    string
	namedAt  time.Time
	checking *nameCheck
}

type nameCheck struct {
	rel   string
	asked time.Time
	done  chan struct{}
	err   error // set before done closes
}

// errHandleDropped: the pool let go of the handle while its name was in question.
var errHandleDropped = fmt.Errorf("%w: the read handle was dropped", syscall.ESTALE)

// nameRecheck bounds how old the last look at a pooled handle's name can be
// for a read inside the file, as the mount's kernel trusts a name for its entry
// timeout. A read from the start asks anew (confirmName). From half that age the
// next look is made ahead, so that a stream of reads never waits for one.
const nameRecheck = time.Second

// nameChecker is the engine whose pooled handles must be asked about their name.
func (p *readHandlePool) nameChecker() *DirectEngine {
	eng := p.eng
	if w, ok := eng.(noEpochEngine); ok {
		eng = w.Engine
	}
	d, _ := eng.(*DirectEngine)
	return d
}

// checkLocked is the question about e's name that is under way, or a new one.
func (p *readHandlePool) checkLocked(d *DirectEngine, ref NodeRef, rel string, e *rhEntry) *nameCheck {
	if e.checking != nil {
		return e.checking
	}
	c := &nameCheck{rel: rel, asked: p.nowFn(), done: make(chan struct{})}
	e.checking = c
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), readOpenTimeout())
		defer cancel()
		go func() {
			select {
			case <-p.stopCh:
				cancel()
			case <-ctx.Done():
			}
		}()
		c.err = d.checkName(ctx, ref)
		var toClose []ReadHandle
		p.mu.Lock()
		e.checking = nil
		if c.err == nil {
			e.named, e.namedAt = rel, c.asked
		} else if errors.Is(c.err, syscall.ESTALE) && p.entries[e.ino] == e { // never a newer handle
			for fl := range p.activeFlights {
				fl.poisoned = fl.poisoned || fl.ino == e.ino
			}
			p.unmapLocked(e, &toClose)
		}
		p.mu.Unlock()
		closeHandles(toClose)
		close(c.done)
	}()
	return c
}

// confirm returns nil once e's handle was found to be at rel by a question asked
// at since or later. ESTALE: another file has the name, or none. Every other
// error is retryable: the handle is not served unverified.
func (p *readHandlePool) confirm(ctx context.Context, d *DirectEngine, ref NodeRef, rel string, e *rhEntry, since time.Time) error {
	for {
		p.mu.Lock()
		if e.named == rel && !e.namedAt.Before(since) {
			p.mu.Unlock()
			return nil
		}
		if p.stopped {
			p.mu.Unlock()
			return os.ErrClosed
		}
		if e.unmapped {
			p.mu.Unlock()
			return errHandleDropped
		}
		c := p.checkLocked(d, ref, rel, e)
		p.mu.Unlock()
		select {
		case <-c.done:
		case <-ctx.Done():
			return errNameUnchecked
		}
		// The answer itself counts: a reader of a second name of the file may
		// have the entry's name by now.
		if c.rel == rel && (c.err != nil || !c.asked.Before(since)) {
			return c.err
		}
	}
}

// confirmName is for a reader that starts on a file, at since: the pooled handle
// its lease holds serves it only after a look at its name made for it, even when
// the pool let go of that handle meanwhile. A lease of no entry just opened.
func (p *readHandlePool) confirmName(ctx context.Context, l *readHandleLease, ref NodeRef, since time.Time) error {
	d, rel := p.nameChecker(), normRel(ref.RelPath)
	if d == nil || ref.Ino == 0 || rel == "" || pin.IsOffline() || l == nil || l.entry == nil {
		return nil
	}
	return p.confirm(ctx, d, ref, rel, l.entry, since)
}

// readHandlePool caches Engine ReadHandles by inode with a strict 1:1 secondary
// path index (byRel) for Ino==0 lookups, single-flight opens, and off-lock Close.
type readHandlePool struct {
	eng                              Engine
	maxEntries                       int
	idleTTL, joinMax                 time.Duration
	nowFn                            func() time.Time
	mu                               sync.Mutex
	stopOnce                         sync.Once
	stopped                          bool
	stopCh                           chan struct{}
	entries                          map[uint64]*rhEntry
	byRel                            map[string]*rhEntry
	unmapped                         map[*rhEntry]struct{}
	flights                          map[flightKey]*rhFlight
	activeFlights                    map[*rhFlight]struct{}
	minValidEpoch, lastEpoch, lruSeq uint64
	touched                          map[uint64]time.Time
}

func newReadHandlePool(eng Engine, maxEntries int, idleTTL time.Duration) *readHandlePool {
	if maxEntries <= 0 {
		maxEntries = 512
	}
	if idleTTL <= 0 {
		idleTTL = 2 * time.Minute
	}
	p := &readHandlePool{
		eng: eng, maxEntries: maxEntries, idleTTL: idleTTL, joinMax: fdOpenJoinMax, nowFn: time.Now,
		stopCh: make(chan struct{}), entries: map[uint64]*rhEntry{}, byRel: map[string]*rhEntry{},
		unmapped: map[*rhEntry]struct{}{}, flights: map[flightKey]*rhFlight{},
		activeFlights: map[*rhFlight]struct{}{}, touched: map[uint64]time.Time{},
	}
	if eng != nil {
		eng.OnEpochChange(func(newEpoch uint64) { p.FlushStaleBefore(newEpoch) })
	}
	go p.sweepLoop()
	return p
}

func normRel(rel string) string {
	if rel = strings.Trim(rel, "/"); rel == "" || rel == "." {
		return ""
	}
	return path.Clean(rel)
}

func relMatches(c, root string, sub bool) bool {
	return c != "" && (c == root || (sub && strings.HasPrefix(c, root+"/")))
}
func (p *readHandlePool) acquire(ref NodeRef) (*readHandleLease, error) {
	return p.acquireCtx(context.Background(), ref)
}

func (p *readHandlePool) acquireCtx(ctx context.Context, ref NodeRef) (*readHandleLease, error) {
	if p == nil || p.eng == nil {
		return nil, os.ErrInvalid
	}
	if syntheticInode(ref.Ino) {
		return nil, syscall.EINVAL
	}
	rel, fk := normRel(ref.RelPath), flightKey{ino: ref.Ino}
	if fk.ino == 0 {
		fk.rel = rel
	}
	for ownOpen := false; ; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p.mu.Lock()
		if p.stopped {
			p.mu.Unlock()
			return nil, os.ErrClosed
		}
		e := p.entries[ref.Ino] // Invariant B: ref.Ino!=0 hits entries ONLY; never writes byRel
		if ref.Ino == 0 && rel != "" {
			e = p.byRel[rel]
		}
		if e != nil {
			now := p.nowFn()
			lease := p.useEntryLocked(e, now)
			d := p.nameChecker()
			if d == nil || ref.Ino == 0 || rel == "" || pin.IsOffline() {
				p.mu.Unlock()
				return lease, nil
			}
			if age := now.Sub(e.namedAt); e.named == rel && age < nameRecheck {
				if age >= nameRecheck/2 {
					p.checkLocked(d, ref, rel, e)
				}
				p.mu.Unlock()
				return lease, nil
			}
			p.mu.Unlock()
			if err := p.confirm(ctx, d, ref, rel, e, now.Add(-nameRecheck)); err != nil {
				lease.Release()
				if errors.Is(err, errHandleDropped) {
					continue // open anew
				}
				return nil, err
			}
			return lease, nil
		}
		if lead := p.flights[fk]; fk != (flightKey{}) && !ownOpen && lead != nil && !lead.poisoned && p.nowFn().Sub(lead.started) < p.joinMax {
			lead.joiners++
			p.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-lead.done:
				if lead.err != nil && !lead.poisoned {
					if lead.rel != rel || errors.Is(lead.err, fs.ErrNotExist) || errors.Is(lead.err, context.Canceled) || errors.Is(lead.err, context.DeadlineExceeded) {
						ownOpen = true
						continue
					}
					return nil, lead.err
				}
				continue
			}
		}
		return p.openLocked(ctx, ref, rel, fk)
	}
}

func (p *readHandlePool) useEntryLocked(e *rhEntry, now time.Time) *readHandleLease {
	p.lruSeq++
	e.refs++
	e.lastUsed, e.seq, p.touched[e.ino] = now, p.lruSeq, now
	return &readHandleLease{pool: p, entry: e, h: e.h}
}

func (p *readHandlePool) openLocked(ctx context.Context, ref NodeRef, rel string, fk flightKey) (*readHandleLease, error) {
	now := p.nowFn()
	fl := &rhFlight{key: fk, ino: ref.Ino, epoch: max(p.lastEpoch, p.minValidEpoch), rel: rel, started: now, done: make(chan struct{})}
	if ref.Ino != 0 {
		p.touched[ref.Ino] = now
	}
	p.activeFlights[fl] = struct{}{}
	if fk != (flightKey{}) {
		p.flights[fk] = fl
	}
	p.mu.Unlock()
	h, attr, err := p.eng.OpenRead(ctx, ref)
	bindRel := rel != "" && (ref.Ino == 0 || p.eng.Caps().UsesFUSE)
	var toClose []ReadHandle
	p.mu.Lock()
	delete(p.activeFlights, fl)
	if p.flights[fk] == fl {
		delete(p.flights, fk)
	}
	if err != nil || p.stopped {
		if p.stopped {
			err, toClose = os.ErrClosed, append(toClose, h)
		}
		fl.err = err
		close(fl.done)
		p.mu.Unlock()
		closeHandles(toClose)
		return nil, err
	}
	if fl.poisoned || (p.minValidEpoch > 0 && h.Epoch() < p.minValidEpoch) {
		fl.poisoned = true
		close(fl.done)
		p.mu.Unlock()
		return newUnpooledLease(h), nil
	}
	ino := h.Ino()
	if ino == 0 {
		ino = attr.Ino
	}
	if ino == 0 {
		close(fl.done)
		p.mu.Unlock()
		return newUnpooledLease(h), nil
	}
	p.lastEpoch, now = max(p.lastEpoch, h.Epoch()), p.nowFn()
	var lease *readHandleLease
	if existing := p.entries[ino]; existing != nil && h.Epoch() <= existing.h.Epoch() {
		toClose = append(toClose, h)
		lease = p.useEntryLocked(existing, now)
		if ref.Ino != 0 && fl.started.After(existing.namedAt) { // this open looked
			existing.named, existing.namedAt = rel, fl.started
		}
	} else {
		p.unmapLocked(existing, &toClose)
		p.lruSeq++
		e := &rhEntry{ino: ino, seq: p.lruSeq, h: h, refs: 1, lastUsed: now, named: rel, namedAt: fl.started}
		p.entries[ino], p.touched[ino] = e, now
		lease = &readHandleLease{pool: p, entry: e, h: h}
	}
	if bindRel {
		p.bindRelLocked(lease.entry, rel)
	}
	p.evictLRULocked(&toClose)
	close(fl.done)
	p.mu.Unlock()
	closeHandles(toClose)
	return lease, nil
}

func (p *readHandlePool) bindRelLocked(e *rhEntry, rel string) {
	if rel == "" {
		return
	}
	if prev := p.byRel[rel]; prev != nil && prev != e {
		delete(prev.rels, rel)
	}
	if e.rels == nil {
		e.rels = map[string]bool{}
	}
	e.rels[rel], p.byRel[rel] = true, e
}

func (p *readHandlePool) evictLRULocked(toClose *[]ReadHandle) {
	for len(p.entries) > p.maxEntries {
		var victim *rhEntry
		for _, e := range p.entries {
			if e.refs <= 0 && (victim == nil || e.seq < victim.seq) {
				victim = e
			}
		}
		if victim == nil {
			return
		}
		p.unmapLocked(victim, toClose)
	}
}

func (p *readHandlePool) unmapLocked(e *rhEntry, toClose *[]ReadHandle) (closed, marked int) {
	if e == nil || e.unmapped {
		return 0, 0
	}
	e.unmapped = true
	delete(p.entries, e.ino)
	for r := range e.rels {
		if p.byRel[r] == e {
			delete(p.byRel, r)
		}
	}
	e.rels = nil
	if e.refs <= 0 {
		*toClose = append(*toClose, e.h)
		return 1, 0
	}
	p.unmapped[e] = struct{}{}
	return 0, 1
}

func (p *readHandlePool) releaseEntry(e *rhEntry) {
	var toClose []ReadHandle
	p.mu.Lock()
	if e.refs--; e.refs <= 0 {
		e.refs = 0
		if e.unmapped {
			delete(p.unmapped, e)
			toClose = append(toClose, e.h)
		} else {
			e.lastUsed = p.nowFn()
			p.evictLRULocked(&toClose)
		}
	}
	p.mu.Unlock()
	closeHandles(toClose)
}

func (p *readHandlePool) invalidatePath(rel string, includeSubtree bool) (closed, marked int) {
	if rel = normRel(rel); p == nil || rel == "" {
		return 0, 0
	}
	var toClose []ReadHandle
	p.mu.Lock()
	hitInos := map[uint64]bool{}
	for r, e := range p.byRel {
		if relMatches(r, rel, includeSubtree) {
			hitInos[e.ino] = true
			c, m := p.unmapLocked(e, &toClose)
			closed, marked = closed+c, marked+m
		}
	}
	for fl := range p.activeFlights {
		if hitInos[fl.ino] || relMatches(fl.rel, rel, includeSubtree) {
			fl.poisoned = true
		}
	}
	p.mu.Unlock()
	closeHandles(toClose)
	return closed, marked
}

// dropFormer makes the next read by the path rel open it again if the path still
// leads to the open file ino, which is not at rel any more.
func (p *readHandlePool) dropFormer(rel string, ino uint64) {
	if p == nil {
		return
	}
	rel = normRel(rel)
	p.mu.Lock()
	defer p.mu.Unlock()
	if e := p.byRel[rel]; e != nil && e.ino == ino {
		delete(e.rels, rel)
		delete(p.byRel, rel)
	}
}

func (p *readHandlePool) invalidateInode(ino uint64) (closed, marked int) {
	if p == nil || ino == 0 {
		return 0, 0
	}
	var toClose []ReadHandle
	p.mu.Lock()
	e := p.entries[ino]
	for fl := range p.activeFlights {
		if fl.ino == ino || fl.ino == 0 {
			fl.poisoned = true
		}
	}
	closed, marked = p.unmapLocked(e, &toClose)
	p.mu.Unlock()
	closeHandles(toClose)
	return closed, marked
}

func (p *readHandlePool) renamePath(oldRel, newRel string) {
	if oldRel, newRel = normRel(oldRel), normRel(newRel); p == nil || oldRel == "" || newRel == "" || oldRel == newRel {
		return
	}
	type relMove struct {
		dst string
		e   *rhEntry
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for fl := range p.activeFlights {
		if relMatches(fl.rel, oldRel, true) || relMatches(fl.rel, newRel, true) {
			fl.poisoned = true
		}
	}
	var moves []relMove
	for r, e := range p.byRel {
		if relMatches(r, oldRel, true) {
			moves = append(moves, relMove{newRel + strings.TrimPrefix(r, oldRel), e})
		}
		if relMatches(r, oldRel, true) || relMatches(r, newRel, true) {
			delete(e.rels, r)
			delete(p.byRel, r)
		}
	}
	for _, m := range moves {
		p.bindRelLocked(m.e, m.dst)
	}
}

func (p *readHandlePool) FlushStale() (closed, marked int) { return p.FlushStaleBefore(0) }

func (p *readHandlePool) FlushStaleBefore(beforeEpoch uint64) (closed, marked int) {
	if p == nil {
		return 0, 0
	}
	var toClose []ReadHandle
	p.mu.Lock()
	p.minValidEpoch = max(p.minValidEpoch, beforeEpoch)
	for fl := range p.activeFlights {
		if beforeEpoch == 0 || fl.epoch < beforeEpoch {
			fl.poisoned = true
		}
	}
	for _, e := range p.entries {
		if beforeEpoch == 0 || e.h.Epoch() < beforeEpoch {
			c, m := p.unmapLocked(e, &toClose)
			closed, marked = closed+c, marked+m
		}
	}
	p.mu.Unlock()
	closeHandles(toClose)
	return closed, marked
}

func (p *readHandlePool) HasOpenRefs(rel string) bool {
	if rel = normRel(rel); p == nil || rel == "" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.byRel[rel] != nil && p.byRel[rel].refs > 0
}

func (p *readHandlePool) hasEntryInoLocked(ino uint64, needRefs bool) bool {
	if e := p.entries[ino]; e != nil && (!needRefs || e.refs > 0) {
		return true
	}
	for e := range p.unmapped {
		if e.ino == ino {
			return true
		}
	}
	return false
}

func (p *readHandlePool) HasOpenInode(ino uint64) bool {
	if p == nil || ino == 0 {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.hasEntryInoLocked(ino, true)
}

func (p *readHandlePool) RecentlyOpened(ino uint64, within time.Duration) bool {
	if p == nil || ino == 0 {
		return false
	}
	if within <= 0 {
		within = p.idleTTL + 3*time.Minute
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.hasEntryInoLocked(ino, false) {
		return true
	}
	at, ok := p.touched[ino]
	return ok && p.nowFn().Sub(at) <= within
}

func (p *readHandlePool) Stats() readPoolStats {
	if p == nil {
		return readPoolStats{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	inUse := len(p.unmapped)
	for _, e := range p.entries {
		if e.refs > 0 {
			inUse++
		}
	}
	return readPoolStats{cached: len(p.entries), inUse: inUse, unmapped: len(p.unmapped), inFlight: len(p.activeFlights)}
}

func (p *readHandlePool) sweepLoop() {
	ticker := time.NewTicker(min(30*time.Second, max(p.idleTTL/2, 5*time.Millisecond)))
	defer ticker.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			var toClose []ReadHandle
			p.mu.Lock()
			if !p.stopped {
				now := p.nowFn()
				for _, e := range p.entries {
					if e.refs <= 0 && now.Sub(e.lastUsed) >= p.idleTTL {
						p.unmapLocked(e, &toClose)
					}
				}
				for ino, at := range p.touched {
					if now.Sub(at) > p.idleTTL+3*time.Minute {
						delete(p.touched, ino)
					}
				}
			}
			p.mu.Unlock()
			closeHandles(toClose)
		}
	}
}

func (p *readHandlePool) Stop() {
	if p == nil {
		return
	}
	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.stopped = true
		p.touched = map[uint64]time.Time{}
		p.mu.Unlock()
		close(p.stopCh)
		p.FlushStale()
	})
}

func closeHandles(handles []ReadHandle) {
	for _, h := range handles {
		if h != nil {
			_ = h.Close()
		}
	}
}
