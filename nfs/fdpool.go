package nfs

import (
	"errors"
	"io/fs"
	"log"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	fdIdleTimeout = 2 * time.Minute
	fdEvictTick   = 30 * time.Second
	// fdOrphanGrace bounds how long a displaced stale fd (see FlushStale /
	// displaceStaleLocked) stays open for its unreachable holders before the
	// evict loop closes it. The fd references a DEAD mount either way; the
	// grace only spares holders an ErrClosed during their (already-failing)
	// final reads.
	fdOrphanGrace = 2 * time.Minute
	// fdOpenJoinMax bounds how old a shared read open may be for a new caller
	// to join it (see Get). It is above the default read-open timeouts (2 s,
	// 4 s on slow links; JM_FUSE_OP_TIMEOUT_MS can set more), so a joiner
	// normally waits out the same open its own open would have queued behind
	// in macFUSE; an open stuck longer than this is treated as wedged and later
	// callers open on their own.
	fdOpenJoinMax = 10 * time.Second
)

// FDPool manages a pool of reusable file descriptors for JuiceFS FUSE reads.
// Opening files on JuiceFS FUSE is expensive (~60ms); this pool amortizes
// that cost across many pread() calls on the same file.
//
// QA-37 fix: keyed by {path, write} so a previously-opened read fd does
// NOT get reused for a write call. Pre-fix, GetWrite would silently
// return a cached O_RDONLY fd if Get had opened one earlier (e.g. via
// Stat), and the next WriteAt would EBADF — surfacing to Finder as -36.
type fdKey struct {
	path  string
	write bool
}

type FDPool struct {
	mu       sync.Mutex
	stopOnce sync.Once
	stopped  bool
	entries  map[fdKey]*poolEntry
	// orphans holds stale-but-held entries displaced by a fresh open — after
	// a remount (#12) or a rename/delete invalidation. Their holders' Releases
	// land on the NEW map entry (Release is key-based), so the orphan itself
	// can't be ref-tracked; it is closed by the evict loop after
	// fdOrphanGrace, which bounds how long a long-held handle keeps the fd
	// alive while its holder finishes. The refs those holders still owe are
	// tracked separately, on the key, as pendingRefs.
	orphans []orphanEntry
	// pendingRefs is refcount DEBT owed to a key by the holders of an entry
	// that was displaced out from under them (displaceStaleLocked). Release is
	// key-based, so those holders' Releases will land on whatever entry occupies
	// the key next; the debt is absorbed into that entry's initial refCount so a
	// mis-landed Release can never drop a LIVE holder's ref to 0 (which would
	// let Invalidate/evict close an fd mid-ReadAt).
	//
	// It lives on the POOL, keyed, rather than in a local variable inside
	// Get/GetWrite, because Get releases p.mu across the os.Open syscall: a
	// racing Get can win the insert in that window, and a local carry would be
	// applied to the new entry too late (or not at all) — proven by
	// TestFDPoolInvalidateRacesInFlightRead.
	//
	// Bounded: unclaimed debt is dropped by the evict loop after fdOrphanGrace,
	// the same window after which the corresponding orphan fd is closed.
	pendingRefs map[fdKey]pendingRef
	// openInFlight is the set of os.Open/os.OpenFile calls currently running
	// with p.mu RELEASED (Get/GetWrite drop the lock across the syscall because
	// a JuiceFS FUSE open costs ~60 ms and holding the pool mutex across it
	// convoys every other caller — the 2026-06-14 "error 100060" class).
	//
	// It exists to close the INVALIDATION-DURING-OPEN hole: an Invalidate that
	// lands in that window finds NO ENTRY at the key and no-ops, and the open
	// then pools an fd for the PRE-rename/PRE-delete inode — C1/C2/C3 again,
	// just narrowed from deterministic to racy. Invalidate/InvalidateTree/
	// FlushStale POISON the in-flight records they cover; a poisoned open is
	// still handed to its caller (the fd was valid when it was opened, and the
	// RPC that asked for it raced the rename) but is pooled as STALE, so no
	// LATER caller can ever be served that identity.
	//
	// Keyed by record pointer for O(1) retire. Bounded by the number of
	// CONCURRENT opens (dozens), which is also what makes poisoning cheap:
	// scanning it is orders of magnitude smaller than scanning p.entries.
	openInFlight map[*openRec]struct{}
	// readFlights is the read-slot open each path's joiners share: the newest
	// in-flight Get open for that path. See Get. Write opens never share: two
	// GetWrite calls may pass different flags.
	readFlights map[string]*openRec
	// openRead is the read-slot opener; nil means os.Open. Tests set it to
	// script a slow or failing open.
	openRead func(string) (*os.File, error)
	// closeFD closes a descriptor the pool dropped (invalidate, displace,
	// flush, evict, stop); nil means fd.Close. Tests set it to script a close
	// that blocks (a busy daemon).
	closeFD func(*os.File)
	// touched is when each path last began a FUSE open through the pool
	// (read or write slot). RecentlyOpened uses it to tell whether juicefs
	// and the kernel may still hold an open handle of the path.
	touched map[string]time.Time
	stopCh  chan struct{}
}

// fdTouchWindow covers every way a pooled open can outlive its last use:
// the idle close, the orphan grace and a deferred close, plus a margin.
const fdTouchWindow = fdIdleTimeout + fdOrphanGrace + time.Minute

// openRec is one in-flight open, registered under p.mu before the lock is
// dropped for the syscall and retired under p.mu after it returns.
type openRec struct {
	key      fdKey
	poisoned bool
	// Read single-flight only (Get): started bounds who may join, done is
	// closed when the leader has pooled its entry or failed, and err is the
	// leader's open error. Written under p.mu before done closes.
	started time.Time
	done    chan struct{}
	err     error
	joiners int // callers waiting on done; diagnostics and tests
}

type pendingRef struct {
	refs  int
	since time.Time
}

type orphanEntry struct {
	fd       *os.File
	orphaned time.Time
}

type poolEntry struct {
	fd       *os.File
	lastUsed time.Time
	refCount int
	// stale marks an fd that must never be re-served because the identity
	// behind its key changed underneath it. Three producers:
	//
	//   - FlushStale (#12): the fd predates a FUSE remount and references
	//     the DEAD mount.
	//   - Invalidate/InvalidateTree (serving-path integrity, 2026-07-28):
	//     the PATH was renamed or removed, so the fd now references the
	//     PREVIOUS inode at that name — serving it returns another file's
	//     bytes (read slot) or writes into another file (write slot).
	//   - A POISONED in-flight open (openInFlight): one of the above landed
	//     while Get/GetWrite was inside the open syscall with p.mu released,
	//     so the fd it is about to pool may already be the previous inode.
	//
	// A stale entry is displaced by a fresh open on the next Get/GetWrite
	// and closed by the evict loop the moment its refs drain.
	stale bool
}

func NewFDPool() *FDPool {
	p := &FDPool{
		entries:     make(map[fdKey]*poolEntry),
		pendingRefs: make(map[fdKey]pendingRef),
		stopCh:      make(chan struct{}),
	}
	go p.evictLoop()
	return p
}

// Get returns a pooled read-only fd for the given path, opening it if
// necessary. The returned fd MUST NOT be used for writes; use GetWrite
// for that and Release/ReleaseWrite accordingly so the read+write fds
// stay segregated.
//
// SINGLE-FLIGHT (2026-11-11). Concurrent misses on one path share ONE open:
// the first caller (the leader) runs os.Open, later callers (joiners) wait for
// it and then take a ref on the entry it pooled. Before this, each miss ran its
// own open. macFUSE serves one request per file at a time, so on a slow link
// the second open queued behind the first caller's pread, passed the read-open
// timeout and sent the client into a ~4 s JUKEBOX retry: the first file of a
// session took 4.4-7.6 s to its first byte (laptop lab, abroad + server BBR).
// macOS sends READs at 0 and 1 MiB for every first open, so every session hit
// it. A joiner refuses the shared open, and opens on its own, when:
//
//   - the flight was poisoned (Invalidate, InvalidateTree, FlushStale) while it
//     ran: the fd may be the pre-rename inode or the dead pre-remount mount, and
//     only the leader, whose RPC raced the mutation, may hold it;
//   - the flight is older than fdOpenJoinMax: a wedged open must not hold every
//     later open of the path.
//
// A joiner of a flight that failed gets the leader's error, so one failing
// open does not run again for each waiter. The flight is retired on every
// return path, so the next Get after a failure opens afresh.
func (p *FDPool) Get(path string) (*os.File, error) {
	k := fdKey{path: path, write: false}
	// ownOpen: a shared open this caller joined failed with ENOENT. That
	// open may have looked the path up before a peer's create landed, so
	// this caller opens on its own once instead of reporting a stale miss.
	ownOpen := false
	// toClose collects displaced 0-ref stale fds. They close on return, after
	// p.mu is released and after this caller's open flight has finished, so
	// neither other paths nor joiners of this path wait on the close.
	var toClose []*os.File
	defer func() { p.closeAll(toClose) }()
	for {
		p.mu.Lock()
		if p.stopped {
			p.mu.Unlock()
			return nil, os.ErrClosed
		}
		if entry, ok := p.entries[k]; ok && !entry.stale {
			entry.lastUsed = time.Now()
			entry.refCount++
			fd := entry.fd
			p.mu.Unlock()
			return fd, nil
		} else if ok {
			p.displaceStaleLocked(k, entry, &toClose)
		}
		if lead := p.readFlights[path]; !ownOpen && lead != nil && !lead.poisoned && time.Since(lead.started) < fdOpenJoinMax {
			lead.joiners++
			p.mu.Unlock()
			<-lead.done
			if lead.err != nil && !lead.poisoned {
				if errors.Is(lead.err, fs.ErrNotExist) {
					ownOpen = true
					continue
				}
				return nil, lead.err
			}
			// The leader pooled an entry (take a ref on it above), or the
			// flight was poisoned or stopped (refuse it: open afresh, or
			// return ErrClosed).
			continue
		}
		return p.openReadLocked(k, &toClose)
	}
}

// openReadLocked is Get's miss path: it runs the open as the leader of a new
// single-flight record. Caller holds p.mu; it is released on return. A stale
// entry it displaces is appended to toClose for the caller to close unlocked.
func (p *FDPool) openReadLocked(k fdKey, toClose *[]*os.File) (*os.File, error) {
	rec := p.beginOpenLocked(k)
	rec.done = make(chan struct{})
	rec.started = time.Now()
	if p.readFlights == nil {
		p.readFlights = make(map[string]*openRec)
	}
	p.readFlights[k.path] = rec
	p.mu.Unlock()

	open := p.openRead
	if open == nil {
		open = os.Open
	}
	fd, err := open(k.path)
	if err != nil {
		// Any displaced holders' debt stays parked on the key (pendingRefs) and
		// is absorbed by whichever Get next succeeds in creating an entry.
		p.mu.Lock()
		p.endOpenLocked(rec)
		stopped := p.stopped
		if stopped {
			err = os.ErrClosed
		}
		p.finishFlightLocked(rec, err)
		p.mu.Unlock()
		return nil, err
	}

	p.mu.Lock()
	poisoned := p.endOpenLocked(rec)
	if p.stopped {
		p.finishFlightLocked(rec, os.ErrClosed)
		p.mu.Unlock()
		fd.Close()
		return nil, os.ErrClosed
	}
	// Double-check under lock: a caller that refused this flight (it was
	// poisoned or too old) may have inserted an entry meanwhile.
	if entry, ok := p.entries[k]; ok && !entry.stale {
		entry.lastUsed = time.Now()
		entry.refCount++
		existingFD := entry.fd
		p.finishFlightLocked(rec, nil)
		p.mu.Unlock()
		fd.Close() // close the one we just opened
		return existingFD, nil
	} else if ok {
		p.displaceStaleLocked(k, entry, toClose)
	}
	p.entries[k] = &poolEntry{
		fd:       fd,
		lastUsed: time.Now(),
		refCount: 1 + p.takePendingLocked(k),
		// Invalidated while this open was in flight: the fd may reference the
		// PRE-invalidation inode, so it is pooled DEAD-ON-ARRIVAL — never
		// re-served, displaced by the next Get, and closed by the evict loop
		// the moment this caller's ref drains. See openInFlight. Joiners of
		// this flight see rec.poisoned and open afresh.
		stale: poisoned,
	}
	p.finishFlightLocked(rec, nil)
	p.mu.Unlock()
	return fd, nil
}

// finishFlightLocked retires a read single-flight record and wakes its
// joiners. It runs after the leader has pooled its entry, so a woken joiner
// finds it. Caller holds p.mu.
func (p *FDPool) finishFlightLocked(rec *openRec, err error) {
	if p.readFlights[rec.key.path] == rec {
		delete(p.readFlights, rec.key.path)
	}
	rec.err = err
	close(rec.done)
}

// GetWrite returns a pooled fd for writing, opening with the given flags
// if necessary. Lives in its own keyspace slot (write=true) so a
// previously-cached read fd never satisfies a write call.
func (p *FDPool) GetWrite(path string, flag int, perm os.FileMode) (*os.File, error) {
	k := fdKey{path: path, write: true}
	var toClose []*os.File // displaced 0-ref stale fds; closed unlocked on return
	defer func() { p.closeAll(toClose) }()
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return nil, os.ErrClosed
	}
	if entry, ok := p.entries[k]; ok && !entry.stale {
		entry.lastUsed = time.Now()
		entry.refCount++
		fd := entry.fd
		p.mu.Unlock()
		return fd, nil
	} else if ok {
		p.displaceStaleLocked(k, entry, &toClose)
	}
	rec := p.beginOpenLocked(k)
	p.mu.Unlock()

	fd, err := os.OpenFile(path, flag, perm)
	if err != nil {
		p.mu.Lock()
		p.endOpenLocked(rec)
		stopped := p.stopped
		p.mu.Unlock()
		if stopped {
			return nil, os.ErrClosed
		}
		return nil, err
	}

	p.mu.Lock()
	poisoned := p.endOpenLocked(rec)
	if p.stopped {
		p.mu.Unlock()
		fd.Close()
		return nil, os.ErrClosed
	}
	if entry, ok := p.entries[k]; ok && !entry.stale {
		entry.lastUsed = time.Now()
		entry.refCount++
		existingFD := entry.fd
		p.mu.Unlock()
		fd.Close()
		return existingFD, nil
	} else if ok {
		p.displaceStaleLocked(k, entry, &toClose)
	}
	p.entries[k] = &poolEntry{
		fd:       fd,
		lastUsed: time.Now(),
		refCount: 1 + p.takePendingLocked(k),
		stale:    poisoned, // invalidated mid-open — see Get
	}
	p.mu.Unlock()
	return fd, nil
}

// beginOpenLocked registers an open that is about to run with p.mu RELEASED, so
// a concurrent Invalidate can mark it. Caller holds p.mu and MUST retire the
// record with endOpenLocked on every return path, error included.
func (p *FDPool) beginOpenLocked(k fdKey) *openRec {
	rec := &openRec{key: k}
	if p.touched == nil {
		p.touched = make(map[string]time.Time)
	}
	p.touched[k.path] = time.Now()
	if p.openInFlight == nil {
		p.openInFlight = make(map[*openRec]struct{})
	}
	p.openInFlight[rec] = struct{}{}
	return rec
}

// endOpenLocked retires an in-flight open and reports whether its key was
// invalidated while the open ran. Caller holds p.mu.
func (p *FDPool) endOpenLocked(rec *openRec) bool {
	delete(p.openInFlight, rec)
	return rec.poisoned
}

// poisonOpensLocked marks every in-flight open whose key `match` selects, so the
// fd it is about to return is pooled stale instead of being served to later
// callers. Caller holds p.mu.
func (p *FDPool) poisonOpensLocked(match func(fdKey) bool) {
	for rec := range p.openInFlight {
		if !rec.poisoned && match(rec.key) {
			rec.poisoned = true
		}
	}
}

// displaceStaleLocked removes a stale entry from the map so a fresh open can
// take its slot. A 0-ref stale fd is queued on toClose, which the caller
// closes once p.mu is released (a FUSE close can block); a HELD one is moved to
// the orphan list, whose fds are grace-closed by the evict loop (their
// holders' Releases are key-based and can no longer reach them).
//
// It also parks the displaced entry's outstanding refs as DEBT on the key
// (pendingRefs), to be absorbed by the next entry created there. Those holders'
// Releases are key-based and will land on that new entry; without the debt each
// mis-landed Release silently drops a LIVE holder's ref, refCount reaches 0
// while a reader is mid-ReadAt, and anything that closes at refCount<=0 yanks
// the fd out from under it ("file already closed" mid-playback).
//
// This was previously "tolerated" (Release clamps at 0, and only the evict
// loop's 2-minute idle path could act on the bogus 0). Invalidate makes it
// acute — it closes an unheld fd IMMEDIATELY — so the accounting is now made
// correct instead of merely survivable. Over-counting is the safe direction:
// an unclaimed debt only delays eviction of one fd, and is dropped after
// fdOrphanGrace anyway.
//
// Caller holds p.mu.
func (p *FDPool) displaceStaleLocked(k fdKey, entry *poolEntry, toClose *[]*os.File) {
	delete(p.entries, k)
	if entry.refCount <= 0 {
		*toClose = append(*toClose, entry.fd)
		return
	}
	p.orphans = append(p.orphans, orphanEntry{fd: entry.fd, orphaned: time.Now()})
	if p.pendingRefs == nil {
		p.pendingRefs = make(map[fdKey]pendingRef)
	}
	cur := p.pendingRefs[k]
	cur.refs += entry.refCount
	cur.since = time.Now()
	p.pendingRefs[k] = cur
}

// takePendingLocked consumes and clears the refcount debt parked on a key, for
// folding into a freshly-created entry's initial refCount. Caller holds p.mu.
func (p *FDPool) takePendingLocked(k fdKey) int {
	pr, ok := p.pendingRefs[k]
	if !ok {
		return 0
	}
	delete(p.pendingRefs, k)
	return pr.refs
}

// FlushStale invalidates every pooled fd (#12): after a FUSE remount the
// pooled fds reference the DEAD mount — reads through them fail forever,
// and Get kept RE-SERVING them (the "stale fd → 0-byte reads" class).
// Idle entries close immediately; held entries are marked stale so the
// next Get/GetWrite displaces them with a fresh open through the new
// mount. Returns (closed, marked) for the caller's log line.
//
// The idle fds close after p.mu is released: FlushStale runs right after a
// remount, when a close through the dead or stalled mount is most likely to
// block, and holding p.mu across it would stall every READ on every file.
func (p *FDPool) FlushStale() (closed, marked int) {
	var toClose []*os.File
	p.mu.Lock()
	// An open that started BEFORE the remount may have resolved through the DEAD
	// mount; pooling it would re-create the #12 "stale fd → 0-byte reads" state
	// this call exists to clear. Same in-flight hole Invalidate has, same fix.
	p.poisonOpensLocked(func(fdKey) bool { return true })
	for k, e := range p.entries {
		if e.refCount <= 0 {
			toClose = append(toClose, e.fd)
			delete(p.entries, k)
			closed++
		} else if !e.stale {
			e.stale = true
			marked++
		}
	}
	p.mu.Unlock()
	p.closeAll(toClose)
	return closed, marked
}

// Invalidate drops BOTH pooled slots (read and write) for exactly `path`.
//
// WHY THIS EXISTS (serving-path data integrity, 2026-07-28). The pool is keyed
// by {path, write} — no inode, no generation — and until this existed NOTHING
// invalidated it on rename or delete. FlushStale (a watchdog FUSE remount) was
// the pool's ONLY invalidator anywhere in the tree. Three silent-corruption
// bugs followed directly:
//
//	C1 read-after-rename:  read A.mov (fd→inode A pooled) → mv A.mov A_OLD.mov
//	                       → create a NEW A.mov → read A.mov serves inode A's
//	                       bytes. If new <= old size: wrong content, RIGHT
//	                       LENGTH, no error anywhere.
//	C2 write-after-rename: mv p.prproj p_v1.prproj → an app rewrites p.prproj
//	                       in place (legacy non-spool write path) → GetWrite
//	                       returns the PRE-rename fd and every WriteAt lands
//	                       inside p_v1.prproj, destroying the archived version
//	                       while the new file is never written.
//	C3 write-after-delete: rm t.mov → recreate → GetWrite returns the fd to the
//	                       UNLINKED inode; the writes go to a ghost that the
//	                       kernel reclaims on close. No error at any layer.
//
// The 2-minute idle bound does NOT contain any of them: Get/GetWrite bump
// lastUsed on every hit and onRead re-opens per READ RPC, so a file under
// sustained playback pins its stale fd indefinitely.
//
// SAFETY (must not close an fd another goroutine is mid-ReadAt on). This is
// deliberately the SAME discipline FlushStale uses, scoped to one path:
//
//   - refCount == 0  → nobody holds it: delete the entry and close the fd.
//   - refCount  > 0  → a reader/writer is mid-I/O: mark it stale and leave the
//     fd open under its holder. The next Get/GetWrite displaces it (fresh
//     open; the held fd moves to the orphan list) and the evict loop closes it
//     once its refs drain. The in-flight holder finishes with the bytes it
//     already had — unavoidable, it holds the fd — but no LATER caller can ever
//     be served the stale identity.
//
// Closes happen OUTSIDE p.mu: a JuiceFS FUSE Close flushes pending data and can
// block for seconds under write load, and holding p.mu across it convoys every
// concurrent Get/GetWrite/Release (the 2026-06-14 "error 100060" class — see
// evictLoop). Invalidate runs on the RENAME/REMOVE RPC path, which is exactly
// when a Finder copy has dozens of parallel WRITE RPCs in GetWrite.
//
// Returns (closed, marked) for the caller's log line. Nil-safe.
func (p *FDPool) Invalidate(path string) (closed, marked int) {
	return p.invalidatePath(path, true)
}

// InvalidateReads is Invalidate restricted to the READ slot, leaving any pooled
// WRITE fd for the path untouched.
//
// WHY THIS EXISTS (xattr-loss regression, 2026-07-28). R1 wired the metadata
// pub/sub into Invalidate on the belief that those events describe REMOTE
// mutations. They do not: `juicemount:metadata` replays THIS process's own
// writes too, and MetadataEvent (metadata/redis.go) then carried no writer
// field, so applyEvent could not tell our write from a peer's (applyOwnEcho now
// stops the echoes that name us; an older version's event names nobody). The
// result was that our own write invalidated its own in-flight pooled write fd:
//
//	macOS sets xattrs → ._name AppleDouble sidecar rewritten ~6x in ~70ms →
//	each drain publishes an event → our own consumer applies it → Invalidate
//	drops the sidecar's WRITE slot mid-sequence → xattrs (quarantine,
//	FinderTags, whereFrom, FinderInfo) silently lost on copy.
//
// Caught by qa-battery 01-file-types: 2/2 LOST with R1, 2/2 PASS without it,
// on both 10GbE and WiFi, against a byte-identical battery.
//
// The boundary this encodes: a mutation we learn about SECOND-HAND is a reason
// to distrust a cached READ fd — the path may now be a different inode. It is
// never a reason to disturb a WRITE fd, because for a path this process is
// actively writing, this process is the authority; no event can tell us
// something about our own in-flight write that we do not already know. The
// LOCAL Rename/Remove RPC path deliberately still calls Invalidate (both
// slots): there we performed the mutation ourselves, and C2/C3 require the
// write slot to be dropped.
func (p *FDPool) InvalidateReads(path string) (closed, marked int) {
	return p.invalidatePath(path, false)
}

// RecentlyOpened reports whether the pool holds an fd of path, or began an
// open of it within fdTouchWindow. Only then can juicefs and the kernel hold
// an open handle of the file that the pool's own reopen cannot refresh (on
// macOS all descriptors of a file share one FUSE handle). A path the pool
// has not touched is opened afresh by its next read.
func (p *FDPool) RecentlyOpened(path string) bool {
	if p == nil || path == "" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.entries[fdKey{path: path}]; ok {
		return true
	}
	if _, ok := p.entries[fdKey{path: path, write: true}]; ok {
		return true
	}
	at, ok := p.touched[path]
	return ok && time.Since(at) <= fdTouchWindow
}

// InvalidateReadsDeferClose is InvalidateReads for a caller that holds
// another lock (the metadata Store's publication locks): the entry is
// unmapped or marked stale before it returns, so no later Get is served it,
// but the close (a FUSE FLUSH/RELEASE that can wait on a busy daemon) runs on
// its own goroutine.
func (p *FDPool) InvalidateReadsDeferClose(path string) (closed, marked int) {
	return p.invalidatePathClose(path, false, true)
}

func (p *FDPool) invalidatePath(path string, includeWrite bool) (closed, marked int) {
	return p.invalidatePathClose(path, includeWrite, false)
}

func (p *FDPool) invalidatePathClose(path string, includeWrite, deferClose bool) (closed, marked int) {
	if p == nil || path == "" {
		return 0, 0
	}
	slots := [2]bool{false, true}
	n := 2
	if !includeWrite {
		n = 1 // read slot only
	}
	var toClose []*os.File
	p.mu.Lock()
	for _, write := range slots[:n] {
		k := fdKey{path: path, write: write}
		e, ok := p.entries[k]
		if !ok {
			continue
		}
		c, m := p.invalidateEntryLocked(k, e, &toClose)
		closed += c
		marked += m
	}
	// An entry that does not exist YET is the dangerous case, not a no-op: a
	// Get/GetWrite that missed and is currently inside os.Open (~60 ms on FUSE)
	// will insert an fd for the PRE-rename inode the moment it returns, and the
	// `!ok → continue` above cannot see it. Poison it. See openInFlight.
	p.poisonOpensLocked(func(k fdKey) bool {
		return k.path == path && (includeWrite || !k.write)
	})
	p.mu.Unlock()
	if deferClose && len(toClose) > 0 {
		go p.closeAll(toClose)
		return closed, marked
	}
	p.closeAll(toClose)
	return closed, marked
}

// closeAll closes descriptors the pool has already unmapped. Callers MUST NOT
// hold p.mu: a JuiceFS FUSE close flushes and can block for seconds on a busy
// or remounted daemon, and every Get/GetWrite/Release waits on p.mu.
func (p *FDPool) closeAll(fds []*os.File) {
	for _, fd := range fds {
		if p.closeFD != nil {
			p.closeFD(fd)
			continue
		}
		fd.Close()
	}
}

// InvalidateTree drops the pooled slots for `root` AND for every pooled path
// beneath it (root + "/..."), read and write side alike.
//
// A DIRECTORY rename re-parents every descendant in one syscall, so every
// descendant's pooled fd becomes a C1/C2 stale-identity fd simultaneously —
// invalidating only the directory's own key would leave the whole subtree
// serving pre-rename inodes. It is a linear scan of p.entries (bounded: idle
// fds evict after fdIdleTimeout, so this is tens-to-low-hundreds of keys, a
// sub-microsecond in-memory scan) and is used in preference to a mirror-driven
// descendant list ON PURPOSE: it invalidates what the POOL actually holds,
// which stays correct even when the metadata mirror has evicted (or never
// knew) a descendant.
//
// Same close-outside-the-lock and refCount discipline as Invalidate.
func (p *FDPool) InvalidateTree(root string) (closed, marked int) {
	return p.invalidateTree(root, true)
}

// InvalidateReadsTree is InvalidateTree restricted to READ slots. Used for
// second-hand (pub/sub) directory mutations; see InvalidateReads for why a
// write slot must never be dropped on an event this process may itself have
// generated.
func (p *FDPool) InvalidateReadsTree(root string) (closed, marked int) {
	return p.invalidateTree(root, false)
}

func (p *FDPool) invalidateTree(root string, includeWrite bool) (closed, marked int) {
	if p == nil || root == "" || root == "/" {
		return 0, 0
	}
	prefix := strings.TrimSuffix(root, "/") + "/"
	inScope := func(k fdKey) bool {
		if !includeWrite && k.write {
			return false
		}
		return k.path == root || strings.HasPrefix(k.path, prefix)
	}
	var toClose []*os.File
	p.mu.Lock()
	for k, e := range p.entries {
		if !inScope(k) {
			continue
		}
		c, m := p.invalidateEntryLocked(k, e, &toClose)
		closed += c
		marked += m
	}
	// Descendant opens already in flight — same hole as Invalidate's.
	p.poisonOpensLocked(inScope)
	p.mu.Unlock()
	p.closeAll(toClose)
	return closed, marked
}

// invalidateEntryLocked applies the Invalidate disposition to one entry:
// unheld entries are unmapped and queued for a close OUTSIDE the lock; held
// entries are marked stale so they can never be re-served (see Invalidate's
// safety note). Caller holds p.mu. Deleting during a range over p.entries is
// safe in Go.
func (p *FDPool) invalidateEntryLocked(k fdKey, e *poolEntry, toClose *[]*os.File) (closed, marked int) {
	if e.refCount <= 0 {
		delete(p.entries, k)
		*toClose = append(*toClose, e.fd)
		return 1, 0
	}
	if !e.stale {
		e.stale = true
		return 0, 1
	}
	return 0, 0
}

// Release decrements the refcount for a path on the READ-side slot.
// Use ReleaseWrite for fds obtained via GetWrite.
func (p *FDPool) Release(path string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.releaseLocked(fdKey{path: path, write: false})
}

// ReleaseWrite decrements the refcount for a path on the WRITE-side slot. A stale one
// closes with its last holder and not at the next tick: a write failed, and JuiceFS keeps
// that error until then.
func (p *FDPool) ReleaseWrite(path string) {
	k := fdKey{path: path, write: true}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.releaseLocked(k)
	if e, ok := p.entries[k]; ok && e.stale && e.refCount == 0 {
		delete(p.entries, k)
		go p.closeAll([]*os.File{e.fd})
	}
}

// releaseLocked pays down exactly ONE outstanding ref on a key. Caller holds p.mu.
//
// Two places the ref can live, and BOTH must be able to absorb it:
//
//   - The entry currently at the key. Clamped at 0 as a backstop. After a
//     displacement (FlushStale or Invalidate) an OLD holder's Release lands here,
//     key-based — that ref is accounted for by displaceStaleLocked's CARRY, so
//     the decrement is correct rather than mis-landed. The clamp remains for a
//     genuinely double-released or unpaired Release.
//
//   - The DEBT parked on the key (pendingRefs) when there is no entry. Dropping
//     the decrement here (the pre-2026-07-28 behavior) double-counted the ref and
//     permanently inflated the pool: holder A holds the slot; Invalidate marks it
//     stale; B's Get displaces it, parking A's ref as debt, and is then inside
//     os.Open with p.mu released; A's Release arrives in that window, finds NO
//     entry, and was silently discarded; B's open then folded the still-parked
//     debt into the new entry, so refCount settled at 1 with ZERO real holders.
//     From there the entry was un-evictable forever (evictLoop needs refCount<=0),
//     its fd pinned open for the process lifetime, and HasOpenRefs stayed true —
//     which permanently disabled the phantom-purge Lstat gate for that path.
func (p *FDPool) releaseLocked(k fdKey) {
	if entry, ok := p.entries[k]; ok {
		if entry.refCount > 0 {
			entry.refCount--
		}
		return
	}
	pr, ok := p.pendingRefs[k]
	if !ok {
		return
	}
	pr.refs--
	if pr.refs <= 0 {
		delete(p.pendingRefs, k)
		return
	}
	p.pendingRefs[k] = pr
}

// HasOpenRefs returns true if there is at least one outstanding Get
// or GetWrite without a matching Release for `path` — i.e. somebody
// currently holds a FD (read OR write) on this file.
//
// QA-35 (2026-05-26): used by juiceFS.Stat to skip the phantom-purge
// FUSE Lstat gate when an active reader holds the file open. If a FD
// is open, the file is not a phantom — the reader proves it exists.
// Eliminates a per-metadata-RPC FUSE round-trip during sustained
// reads of a held file (Resolve playback, Finder Quick Look, etc.).
//
// QA-37: after the read/write keyspace split, check BOTH slots — an
// active writer is just as good as an active reader for proving the
// file isn't a phantom.
func (p *FDPool) HasOpenRefs(path string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if entry, ok := p.entries[fdKey{path: path, write: false}]; ok && entry.refCount > 0 {
		return true
	}
	if entry, ok := p.entries[fdKey{path: path, write: true}]; ok && entry.refCount > 0 {
		return true
	}
	return false
}

func (p *FDPool) evictLoop() {
	ticker := time.NewTicker(fdEvictTick)
	defer ticker.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			now := time.Now()
			// Collect the idle fds under the lock, but CLOSE them outside it.
			// Closing a JuiceFS FUSE fd flushes pending data and can BLOCK for
			// seconds under write load; holding p.mu across that Close convoys
			// every concurrent GetWrite/Get/Release on the single pool mutex.
			// A deep-tree Finder copy generates dozens of parallel WRITE RPCs,
			// all calling GetWrite — 93 were observed wedged on this lock while
			// evictLoop held it inside a stuck Close, saturating the NFS server's
			// in-flight budget and timing out the copy with "error 100060"
			// (2026-06-14, reproduced via ditto of a 5598-file subtree).
			var toClose []*os.File
			p.mu.Lock()
			for path, entry := range p.entries {
				// Stale entries (post-remount, #12) are dead-mount fds:
				// close them the moment their refs drain, no idle wait.
				if entry.refCount <= 0 && (entry.stale || now.Sub(entry.lastUsed) > fdIdleTimeout) {
					toClose = append(toClose, entry.fd)
					delete(p.entries, path)
				}
			}
			// Orphaned stale fds close after the grace window (their
			// refcounts are untrackable — see displaceStaleLocked).
			keep := p.orphans[:0]
			for _, o := range p.orphans {
				if now.Sub(o.orphaned) > fdOrphanGrace {
					toClose = append(toClose, o.fd)
				} else {
					keep = append(keep, o)
				}
			}
			p.orphans = keep
			for path, at := range p.touched {
				if now.Sub(at) > fdTouchWindow {
					delete(p.touched, path)
				}
			}
			// Unclaimed refcount debt (a displaced holder that never
			// Released) is dropped on the same grace as the orphan fd it
			// belongs to — past that window the fd is closed anyway, so
			// keeping the debt would only inflate a future entry forever.
			for k, pr := range p.pendingRefs {
				if now.Sub(pr.since) > fdOrphanGrace {
					delete(p.pendingRefs, k)
				}
			}
			p.mu.Unlock()
			p.closeAll(toClose)
		}
	}
}

// Stop closes all pooled fds and permanently rejects later opens.
//
// NFS handler goroutines can outlive the listener by a small window: closing a
// listener prevents NEW connections, but an RPC already inside the handler may
// reach the pool after teardown begins. Marking the pool stopped before
// detaching the maps makes that race an ordinary ErrClosed instead of either
// reopening the dead FUSE mount or assigning into the nil entries map. The
// in-flight-open check closes an fd whose os.Open completed after Stop.
func (p *FDPool) Stop() {
	p.stopOnce.Do(func() {
		// Detach the fds under the lock, close them outside it (a FUSE fd Close
		// can block; don't hold p.mu across it — see evictLoop). Keep empty maps
		// rather than nil maps so late Release/Invalidate/Stats calls remain safe.
		p.mu.Lock()
		p.stopped = true
		entries := p.entries
		p.entries = make(map[fdKey]*poolEntry)
		// Orphans (displaced-but-held fds) were previously left open at Stop —
		// harmless when only FlushStale produced them (once per remount), but
		// Invalidate produces them on the ordinary rename/delete path, so close
		// them here too rather than leaking an fd per displacement.
		orphans := p.orphans
		p.orphans = nil
		p.pendingRefs = make(map[fdKey]pendingRef)
		p.mu.Unlock()

		close(p.stopCh)
		toClose := make([]*os.File, 0, len(entries)+len(orphans))
		for _, entry := range entries {
			toClose = append(toClose, entry.fd)
		}
		for _, o := range orphans {
			toClose = append(toClose, o.fd)
		}
		p.closeAll(toClose)
		log.Printf("fdpool: stopped")
	})
}

// Stats returns pool statistics.
func (p *FDPool) Stats() (open, active int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, entry := range p.entries {
		open++
		if entry.refCount > 0 {
			active++
		}
	}
	return
}
