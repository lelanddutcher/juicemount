package nfs

import (
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

// Demand first, on a slow link (2026-11-11 laptop lab, problem 1).
//
// A "demand read" is a foreground FUSE pread that an NFS client is waiting
// for. On a slow or metered link, it must get its bytes before speculative
// work. The lab showed what happens otherwise, at 200 ms RTT and 1% loss:
// one random 1 MB read started a windowed read-ahead of several 4 MiB blocks,
// the next read shared the link with those blocks, and its pread passed the
// 8 s FUSE bound. The NFS client then retried with JUKEBOX, and every retry
// started one more pread at the same offset.
//
// Three rules, all inert on medium and fast links. They also apply on an
// encrypted volume: they only delay or limit speculative block reads, which
// cost a whole-object download there too.
//
//  1. Defer. A read-ahead block waits, at most demandDeferMax, while any
//     demand read is in flight (foregroundDemand).
//  2. Cap. A windowed read-ahead keeps one block in flight until its stream
//     has read a whole block sequentially, then adds one block for each block
//     the reader has read, up to the policy. A scrub (random 1 MiB reads)
//     never gets more than one speculative block.
//  3. Cancel. Blocks are claimed only after the wait, with every stop check
//     run again, so a reader that moved away, a class change, a binding
//     shutdown or offline leaves nothing claimed.
//  4. Slow blocks (2026-11-11 laptop lab, 1% loss and cubic: a block took
//     46-60 s, so every read outlived the 8 s defer and read-ahead always
//     started). While the smoothed read-ahead block time is above
//     demandDeferMax in the last minute, or a demand read timed out or two
//     took longer than demandSlowPread in the last minute, a stream that has
//     not yet read a whole block sequentially (a scrub) gets no speculative
//     block, and the defer before a block has no time limit. The wait between
//     the pieces of a block (rule 5) stays capped at demandDeferMax.
//  5. Pieces (2026-11-11 laptop lab, server BBR). macFUSE runs one read of
//     a file at a time, so a demand read of a file waited behind a whole
//     4 MiB read-ahead pread of that file (5-6 s) even with free data
//     slots. A speculative block is read in demandChunk pieces. Before each
//     piece after the first it gives its gate slot back, waits for demand
//     reads (at most demandDeferMax, and only while the round still wants
//     the block), then takes a slot again without waiting or ends early.
//     Only the time inside the reads counts as block time. A demand read
//     then waits for at most one piece.
//
// The JUKEBOX bound itself (fuseReadTimeout, 8 s on slow links) stays. What
// changes is the retry: a retry of a pread that is still running joins it
// (pendingFUSEReadResults) instead of starting a new pread and taking a new
// FUSE data slot. When that pread ends, the waiting retry gets its bytes. A
// slow but progressing read therefore finishes once, not in a loop.

// demandChunk is rule 5's piece: the NFS client's read size, and the span
// the bundled JuiceFS fetches for one miss.
const demandChunk = 1 << 20

// demandDeferSlow is rule 4's defer: in practice no limit, so a slow block
// waits until the demand reads end (the cancel checks still apply).
const demandDeferSlow = 10 * time.Minute

// demandJukeboxAt is when the link was last found slow for rule 4 (unix
// nanoseconds, 0 = never): a demand read outlived its FUSE bound, or two
// demand reads in a row were slow (demandSlowPread).
var demandJukeboxAt atomic.Int64

// demandSlowWindow: rule 4 holds for this long after the link was found
// slow, and a read-ahead block time older than this no longer counts.
const demandSlowWindow = time.Minute

// demandSlowPread: a demand pread of at least demandSlowPreadMin bytes that
// takes longer than this, timed inside the pread (not the gate wait), is
// slow; two slow ones within demandSlowWindow find the link slow. Lab
// (2026-11-11, 200 ms RTT): with server BBR no 256 KiB demand pread took
// over 2.4 s (scrub at most 1.6 s); with 1% loss and cubic they took 3-14 s.
const (
	demandSlowPread    = 3 * time.Second
	demandSlowPreadMin = 256 << 10
)

// demandSlowAt is when the last slow demand pread ended (unix nanoseconds).
var demandSlowAt atomic.Int64

func noteDemandJukebox() { demandJukeboxAt.Store(time.Now().UnixNano()) }

// noteDemandSlowPread records one slow demand pread; the second within
// demandSlowWindow finds the link slow.
func noteDemandSlowPread() {
	now := time.Now().UnixNano()
	if prev := demandSlowAt.Swap(now); prev != 0 && time.Duration(now-prev) < demandSlowWindow {
		noteDemandJukebox()
	}
}

func recentDemandJukebox() bool {
	at := demandJukeboxAt.Load()
	return at != 0 && time.Since(time.Unix(0, at)) < demandSlowWindow
}

// demandDeferMax bounds how long one read-ahead block waits for demand reads.
// It equals the slow-link FUSE read bound: a demand read still running after
// that has already been answered with JUKEBOX.
const demandDeferMax = 8 * time.Second

// demandGate counts demand reads in flight.
type demandGate struct {
	mu   sync.Mutex
	n    int
	idle chan struct{} // closed while n == 0
}

func newDemandGate() *demandGate {
	idle := make(chan struct{})
	close(idle)
	return &demandGate{idle: idle}
}

// foregroundDemand counts the online foreground FUSE preads of cachedFile.
// A pread counts until its syscall returns, also after it timed out.
var foregroundDemand = newDemandGate()

// begin marks one demand read in flight. The returned func ends it; extra
// calls do nothing.
func (g *demandGate) begin() func() {
	g.mu.Lock()
	if g.n == 0 {
		g.idle = make(chan struct{})
	}
	g.n++
	g.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			g.n--
			if g.n == 0 {
				close(g.idle)
			}
			g.mu.Unlock()
		})
	}
}

func (g *demandGate) inflight() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.n
}

// waitIdle waits until no demand read is in flight, max passes, or stop
// closes. It reports how long it waited and whether the gate was idle.
func (g *demandGate) waitIdle(max time.Duration, stop <-chan struct{}) (time.Duration, bool) {
	g.mu.Lock()
	idle := g.idle
	g.mu.Unlock()
	select {
	case <-idle:
		return 0, true
	default:
	}
	start := time.Now()
	timer := time.NewTimer(max)
	defer timer.Stop()
	select {
	case <-idle:
		return time.Since(start), true
	case <-timer.C:
	case <-stop:
	}
	return time.Since(start), false
}

// demandFirstClass reports the live link class; tests replace it.
var demandFirstClass = func() netprofile.LinkClass { return netprofile.Default().Class() }

// demandFirstActive reports whether the demand-first rules apply now: the
// link is slow or metered, and JM_DEMAND_FIRST is not "0" (field rollback).
func demandFirstActive() bool {
	return demandFirstForClass(demandFirstClass())
}

func demandFirstForClass(c netprofile.LinkClass) bool {
	if os.Getenv("JM_DEMAND_FIRST") == "0" {
		return false
	}
	return c == netprofile.ClassSlow || c == netprofile.ClassMetered
}

// demandStreamCap is how many windowed blocks one stream may have in flight
// under rule 2: one, plus one for each whole block the reader has read in
// its current sequential run, up to max.
func demandStreamCap(sequentialBytes int64, max int) int {
	n := 1 + int(sequentialBytes/readaheadBlockSize)
	if n > max {
		n = max
	}
	if n < 1 {
		n = 1
	}
	return n
}

// pendingReadKey names one foreground pread. A JUKEBOX retry repeats the
// inode, offset and length; the rest pins what the bytes came from:
//   - ino, size and mtime are the open-time identity of the file, so a
//     replacement by rename (a new inode) or an in-place write (new mtime,
//     new size) never matches a pread of the old content. The name is not
//     part of the identity (id): a rename keeps the inode;
//   - epoch is the engine epoch of the read handle the pread used. A remount
//     moves it, so retries stop joining a pread stuck on the dead mount.
type pendingReadKey struct {
	name    string // in-mount path, for path invalidation and logs only
	ino     uint64
	size    int64
	mtime   int64
	version metadata.MirrorToken // the mirror revision the open observed
	epoch   uint64
	off     int64
	n       int
}

// id is the registry's key: k without the name.
func (k pendingReadKey) id() pendingReadKey { k.name = ""; return k }

type readResult struct {
	n   int
	err error
}

// pendingFUSERead is a pread that outlived its bound. buf is its private
// buffer; n and err are valid once done is closed. stale is set when the
// file was invalidated while the pread ran: its bytes then answer nobody.
type pendingFUSERead struct {
	name  string // the key's in-mount path
	done  chan struct{}
	buf   []byte
	n     int
	err   error
	start time.Time
	stale atomic.Bool
	turn  *pendingTurn // not nil: the read waits for its turn, perhaps (far_read.go)
}

// pendingTurn is the turn of a read in the line for the far server.
type pendingTurn struct {
	began atomic.Pointer[time.Time] // nil: it still waits
	leave func()                    // the read need not begin any more. It must not wait for anything.
}

// wedged: this pread takes so long that it is presumed to hang. A read that waits for its
// turn does not hang, however long the line is: a retry that began anew would go to the end
// of the line, and the file would be read twice.
func (pr *pendingFUSERead) wedged() bool {
	start := pr.start
	if pr.turn != nil {
		began := pr.turn.began.Load()
		if began == nil {
			return false
		}
		start = *began
	}
	return time.Since(start) > pendingReadJoinMaxAge
}

// void: the bytes of this pread answer nobody.
func (pr *pendingFUSERead) void() {
	pr.stale.Store(true)
	if pr.turn != nil {
		pr.turn.leave()
	}
}

// pendingFUSEReads holds preads that timed out and are still running, so a
// retry can join one. An entry leaves the registry when its pread ends: the
// result goes only to retries that joined while it ran, never to a read that
// arrives later (that one starts a fresh pread, which the block cache now
// serves). Nothing finished is retained, so no old bytes can outlive an
// invalidation, and memory is bounded by the reads in flight.
type pendingFUSEReads struct {
	mu  sync.Mutex
	m   map[pendingReadKey]*pendingFUSERead
	max int
	// A pread reads its inode's epoch before it starts; adopt refuses it if
	// the epoch moved, so an invalidation before registration is not lost.
	// An epoch is max(epochs[ino], nameAt[name], allAt): it never goes back
	// (nameAt: a path-only invalidation). A full map is dropped behind a new
	// allAt (preads unjoinable, never wrong).
	seq    uint64
	allAt  uint64
	epochs map[uint64]uint64
	nameAt map[string]uint64
}

const pendingEpochsMax = 4096 // bounds epochs

// epoch is the invalidation epoch of ino read under name, before a pread
// starts.
func (r *pendingFUSEReads) epoch(ino uint64, name string) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.epochLocked(ino, name)
}

func (r *pendingFUSEReads) epochLocked(ino uint64, name string) uint64 {
	return max(r.epochs[ino], r.nameAt[name], r.allAt)
}

// bumpAllLocked invalidates every epoch. Caller holds r.mu.
func (r *pendingFUSEReads) bumpAllLocked() {
	r.seq++
	r.allAt = r.seq
	clear(r.epochs)
	clear(r.nameAt)
}

func newPendingFUSEReads(max int) *pendingFUSEReads {
	return &pendingFUSEReads{m: make(map[pendingReadKey]*pendingFUSERead), max: max, epochs: make(map[uint64]uint64), nameAt: make(map[string]uint64)}
}

// pendingFUSEReadResults is the process-wide registry. A read that waits in
// the line for the far server (far_read.go) is in it from the moment its READ
// was told to come again, so it has room for the whole line. Each entry holds
// a buffer of the read's own length; the line bounds their sum.
var pendingFUSEReadResults = newPendingFUSEReads(farWaitingMax + farLongWaitingMax)

// pendingReadJoinMaxAge: a retry joins a pread only while it is younger
// than this. An older pread is presumed wedged, and the retry starts its own.
// Its wait in the line for the far server does not count (wedged).
//
// It covers a legitimately slow read: the juicefs object GET timeout on a
// slow link is 2 minutes. At 3 FUSE bounds (24 s) a retry of a read that was
// still progressing on a lossy link (about 50 s in the 2026-11-11 laptop lab)
// started a second pread of the same bytes, which took another data slot and
// was refused "data gate full". A pread stuck on a dead mount needs no age
// limit to be left: the remount moves the engine epoch, which is part
// of the key.
var pendingReadJoinMaxAge = 150 * time.Second

// pendingReadJoinEnabled: the join applies on slow and metered links only
// (where a read legitimately outlives the 8 s bound), and JM_FUSE_READ_JOIN=0
// turns it off.
func pendingReadJoinEnabled() bool {
	return os.Getenv("JM_FUSE_READ_JOIN") != "0" && demandFirstActive()
}

// adopt registers a pread that timed out. late delivers its result when the
// syscall returns. It reports false (and registers nothing) when the
// registry is full or already holds key.
//
// epoch is r.epoch(key.ino, key.name) read before the pread started: if the inode was
// invalidated since, the pread may hold old bytes and is not registered.
func (r *pendingFUSEReads) adopt(key pendingReadKey, buf []byte, late <-chan readResult, epoch uint64) bool {
	return r.adoptUntil(key, buf, late, epoch, nil)
}

// adoptUntil is adopt for a read that may still wait for its turn. turn.leave is called when
// its bytes can answer nobody any more.
func (r *pendingFUSEReads) adoptUntil(key pendingReadKey, buf []byte, late <-chan readResult, epoch uint64, turn *pendingTurn) bool {
	id := key.id()
	r.mu.Lock()
	if _, ok := r.m[id]; ok || len(r.m) >= r.max || r.epochLocked(key.ino, key.name) != epoch {
		r.mu.Unlock()
		return false
	}
	pr := &pendingFUSERead{name: key.name, done: make(chan struct{}), buf: buf, start: time.Now(), turn: turn}
	r.m[id] = pr
	r.mu.Unlock()
	go func() {
		res := <-late
		pr.n, pr.err = res.n, res.err
		r.drop(id, pr) // before done: a later read never sees the result
		close(pr.done)
	}()
	return true
}

func (r *pendingFUSEReads) drop(key pendingReadKey, pr *pendingFUSERead) {
	r.mu.Lock()
	if r.m[key] == pr {
		delete(r.m, key)
	}
	r.mu.Unlock()
}

// forget drops every entry for name (and, with tree, beneath it) and marks
// it stale, so retries already waiting get JUKEBOX and read again. The
// handler calls it wherever it invalidates a path's read caches or pooled
// descriptors (write, overwrite, rename, remove, remote events). A tree
// also moves every epoch; a file moves name's epoch, so an unpaired
// path-only invalidation (no inode known) still refuses a pread of name that
// has not registered yet; forgetIno moves one inode's.
func (r *pendingFUSEReads) forget(name string, tree bool) {
	if name == "" {
		return
	}
	prefix := strings.TrimSuffix(name, "/") + "/"
	r.mu.Lock()
	if tree || len(r.nameAt) >= pendingEpochsMax {
		r.bumpAllLocked()
	}
	if !tree {
		r.seq++
		r.nameAt[name] = r.seq
	}
	for k, pr := range r.m {
		if pr.name == name || tree && strings.HasPrefix(pr.name, prefix) {
			pr.void()
			delete(r.m, k)
		}
	}
	r.mu.Unlock()
}

// forgetIno drops and marks stale every entry of ino and moves its epoch.
// ino 0 (not known: a rename may have left an entry under another name)
// forgets every entry; a synthetic inode has no preads.
func (r *pendingFUSEReads) forgetIno(ino uint64) {
	if syntheticInode(ino) {
		return
	}
	if ino == 0 {
		r.forgetAll()
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.epochs) >= pendingEpochsMax {
		r.bumpAllLocked()
	}
	r.seq++
	r.epochs[ino] = r.seq
	for k, pr := range r.m {
		if k.ino == ino {
			pr.void()
			delete(r.m, k)
		}
	}
}

// forgetAll drops every entry and invalidates every running pread (a
// content reset after metadata reconciliation, a remount).
func (r *pendingFUSEReads) forgetAll() {
	r.mu.Lock()
	r.bumpAllLocked()
	for k, pr := range r.m {
		pr.void()
		delete(r.m, k)
	}
	r.mu.Unlock()
}

func (r *pendingFUSEReads) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.m)
}

// join lets a retry of key wait for the pread already running for it. ok is
// false when there is none (or it is too old); the caller then reads
// normally. Otherwise it waits up to bound: if the pread ends, it copies its
// bytes into p and returns its result; if not, or the file was invalidated,
// it returns errFUSETimeout, so the client retries again without a new pread.
func (r *pendingFUSEReads) join(key pendingReadKey, p []byte, bound time.Duration) (n int, err error, ok bool) {
	id := key.id()
	r.mu.Lock()
	pr := r.m[id]
	if pr != nil && pr.wedged() {
		delete(r.m, id) // presumed wedged; the retry reads on its own
		pr = nil
	}
	r.mu.Unlock()
	if pr == nil {
		return 0, nil, false
	}
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case <-pr.done:
	case <-timer.C:
		return 0, errFUSETimeout, true
	}
	if pr.stale.Load() {
		return 0, errFUSETimeout, true
	}
	n = pr.n
	if n > len(p) {
		n = len(p)
	}
	copy(p, pr.buf[:n])
	return n, pr.err, true
}
