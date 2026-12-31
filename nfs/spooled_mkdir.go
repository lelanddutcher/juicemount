package nfs

// Spooled folder creation.
//
// WHY. NFS MKDIR used to create the folder on the JuiceFS mount before it
// answered. On a distant link that is several Redis round trips (a lookup, a
// transaction, a getattr, a chmod), and on the laptop lab (200 ms) it passed
// the 2 s slow-link mutation deadline: the RPC answered JUKEBOX, macOS waited
// its 4 s retry delay, and every mkdir froze the app for 6.0 s.
//
// NOW. MKDIR records the folder in the mirror and in the spool database
// (pending_dirs) and answers at local speed. The drainer creates it on the
// volume later, parents before children, and before any file inside it.
//
// THE FILE ID. macOS treats a changed file id on a folder it holds as a stale
// handle (ESTALE), and that broke bundle copies once (#70: "real inode at
// birth"). So a spooled folder is born with its final inode: the drainer
// reserves numbers from the running juicefs ahead of time (patch 0022,
// JMReserveInodes) and creates the folder with that exact number
// (JMMkdirInode). Without a reserved number (an old juicefs, an empty pool)
// MKDIR keeps the synchronous path, unchanged.
//
// RULES KEPT.
//   - Project leases (H-8B): the drainer takes the project's lease before it
//     creates a folder, as it does before a file; a folder in a project
//     another Mac holds stays on this Mac until the project is free. The
//     RESP proxy still checks the create itself (same transaction as Mkdir).
//   - Identity gate (V2.3 G0): nothing is sent to a mount that fails it.
//   - Namespace ownership: the drainer creates a folder under the same
//     namespace lease the file install takes, so a rename or remove of the
//     folder, or of a parent, never interleaves with its creation.
//
// CONFLICTS.
//   - The name already exists on the volume as a folder: the drainer adopts
//     it. Its inode differs, so the mirror takes the real one (the file id
//     changes once, as for any folder another Mac created first).
//   - The name exists as something else: logged, the row is dropped, and the
//     files inside fail their drain visibly (status shows them).
//   - A parent was removed remotely: the drainer recreates the parent chain,
//     as a file drain already does with os.MkdirAll.
//   - Renamed or removed before it drains: rename moves the pending rows,
//     rmdir drops the row; neither touches the volume. Not when the volume was asked
//     to make the folder and the answer was lost (Tried): it can be there under this
//     name. Then it is made first, and without a link the change is refused, as for
//     any folder of the volume.
//   - Offline: rows wait; the drainer is parked until the link is back. A folder
//     that is made offline is recorded the same way. It has a local number when no
//     reserved one is left, or when many wait (offlineReserved), and then its file
//     id changes once, when it is on the volume.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// spooledMkdirEnabled: JM_SPOOL_MKDIR=0 restores synchronous MKDIR.
func spooledMkdirEnabled() bool { return os.Getenv("JM_SPOOL_MKDIR") != "0" }

func syntheticInode(ino uint64) bool { return ino&(1<<63) != 0 }

// ---------------------------------------------------------------------------
// Pending folder set (SpoolStore)

type pendingDirSet struct {
	mu     sync.RWMutex
	byPath map[string]metadata.PendingDir // nil until loaded
}

func (s *SpoolStore) pendingDirsLocked() (map[string]metadata.PendingDir, error) {
	if s.dirs.byPath != nil {
		return s.dirs.byPath, nil
	}
	rows, err := s.meta.ListPendingDirs()
	if err != nil {
		return nil, err
	}
	m := make(map[string]metadata.PendingDir, len(rows))
	for _, r := range rows {
		m[r.Path] = r
	}
	// waiting_folder marks are a cache of this set: drop stale ones.
	if err := s.meta.ClearStaleFolderWaits(); err != nil {
		return nil, err
	}
	s.dirs.byPath = m
	return m, nil
}

// loadPendingDirs reads the durable rows once; callers that see an error keep
// the synchronous behavior.
func (s *SpoolStore) loadPendingDirs() error {
	if s == nil {
		return os.ErrInvalid
	}
	s.dirs.mu.Lock()
	defer s.dirs.mu.Unlock()
	_, err := s.pendingDirsLocked()
	return err
}

func (s *SpoolStore) addPendingDir(dirPath string, inode uint64) error {
	s.dirs.mu.Lock()
	defer s.dirs.mu.Unlock()
	m, err := s.pendingDirsLocked()
	if err != nil {
		return err
	}
	online := !pin.IsOffline() // then the volume is asked at once
	id, err := s.meta.PutPendingDir(dirPath, inode, online)
	if err != nil {
		return err
	}
	m[dirPath] = metadata.PendingDir{ID: id, Path: dirPath, Inode: inode, CreatedAt: time.Now(), Noted: online, Folder: s.meta.FolderNumberOf(dirPath), Ancestors: s.meta.FolderAncestorsOf(dirPath)}
	return nil
}

// pendingDir returns the row of a folder not yet on the volume.
func (s *SpoolStore) pendingDir(dirPath string) (metadata.PendingDir, bool) {
	if s == nil {
		return metadata.PendingDir{}, false
	}
	s.dirs.mu.RLock()
	defer s.dirs.mu.RUnlock()
	p, ok := s.dirs.byPath[dirPath]
	return p, ok
}

// pendingAncestor reports whether a proper ancestor of p is a pending folder.
// pendingFolderOf returns the row id of the innermost pending folder that p
// is inside, for the waiting marks of ListReadySkipping.
func (s *SpoolStore) pendingFolderOf(p string) (int64, bool) {
	if s == nil {
		return 0, false
	}
	s.dirs.mu.RLock()
	defer s.dirs.mu.RUnlock()
	if len(s.dirs.byPath) == 0 {
		return 0, false
	}
	for d := path.Dir(strings.TrimPrefix(p, "/")); d != "." && d != "/" && d != ""; d = path.Dir(d) {
		if r, ok := s.dirs.byPath[d]; ok {
			return r.ID, true
		}
	}
	return 0, false
}

// pendingAtOrAbove reports whether p or one of its ancestors is pending.
func (s *SpoolStore) pendingAtOrAbove(p string) bool {
	if _, ok := s.pendingDir(p); ok {
		return true
	}
	return s.pendingAncestor(p)
}

func (s *SpoolStore) pendingAncestor(p string) bool {
	if s == nil {
		return false
	}
	s.dirs.mu.RLock()
	defer s.dirs.mu.RUnlock()
	if len(s.dirs.byPath) == 0 {
		return false
	}
	for d := path.Dir(strings.TrimPrefix(p, "/")); d != "." && d != "/" && d != ""; d = path.Dir(d) {
		if _, ok := s.dirs.byPath[d]; ok {
			return true
		}
	}
	return false
}

// pendingAtOrUnder reports whether p, or a folder beneath it, is pending.
func (s *SpoolStore) pendingAtOrUnder(p string) bool {
	if s == nil {
		return false
	}
	s.dirs.mu.RLock()
	defer s.dirs.mu.RUnlock()
	for d := range s.dirs.byPath {
		if metadata.PathAtOrUnder(d, p) {
			return true
		}
	}
	return false
}

// pendingAtOrUnderExcept reports whether a folder strictly beneath p is
// pending.
func (s *SpoolStore) pendingAtOrUnderExcept(p string) bool {
	if s == nil {
		return false
	}
	s.dirs.mu.RLock()
	defer s.dirs.mu.RUnlock()
	for d := range s.dirs.byPath {
		if d != p && metadata.PathAtOrUnder(d, p) {
			return true
		}
	}
	return false
}

func (s *SpoolStore) pendingDirCount() int {
	if s == nil {
		return 0
	}
	s.dirs.mu.RLock()
	defer s.dirs.mu.RUnlock()
	return len(s.dirs.byPath)
}

// listPendingDirs returns the pending folders, oldest row first.
func (s *SpoolStore) listPendingDirs() []metadata.PendingDir {
	s.dirs.mu.RLock()
	out := make([]metadata.PendingDir, 0, len(s.dirs.byPath))
	for _, p := range s.dirs.byPath {
		out = append(out, p)
	}
	s.dirs.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// noteTried records whether the volume may have the folder of p already. That it may is
// in the database before (noteAsked).
func (s *SpoolStore) noteTried(p metadata.PendingDir, tried bool) error {
	s.dirs.mu.Lock()
	defer s.dirs.mu.Unlock()
	cur, ok := s.dirs.byPath[p.Path]
	if !ok || cur.ID != p.ID {
		return nil
	}
	if !tried && cur.Noted {
		if err := s.meta.NotePendingDirsTried(false, p.ID); err != nil {
			return err
		}
		cur.Noted = false
	}
	cur.Tried = tried
	s.dirs.byPath[p.Path] = cur
	return nil
}

// noteAsked records that the volume is asked for these folders now, in one write.
func (s *SpoolStore) noteAsked(dirs ...metadata.PendingDir) error {
	s.dirs.mu.Lock()
	defer s.dirs.mu.Unlock()
	var ids []int64
	var names []string
	for _, p := range dirs {
		if cur, ok := s.dirs.byPath[p.Path]; ok && cur.ID == p.ID && !cur.Noted {
			ids, names = append(ids, p.ID), append(names, p.Path)
		}
	}
	if err := s.meta.NotePendingDirsTried(true, ids...); err != nil {
		return err
	}
	for _, name := range names {
		cur := s.dirs.byPath[name]
		cur.Noted = true
		s.dirs.byPath[name] = cur
	}
	return nil
}

// removePendingDir drops row p if it is still the row of its path.
func (s *SpoolStore) removePendingDir(p metadata.PendingDir) error {
	s.dirs.mu.Lock()
	defer s.dirs.mu.Unlock()
	if _, err := s.meta.DeletePendingDir(p.Path, p.ID); err != nil {
		if !errors.Is(err, metadata.ErrPendingDirMissing) {
			return err
		}
		// Memory and SQLite disagree. Follow SQLite (what a restart loads)
		// and say so: this must never pass silently.
		jmlog.Warn("pending folder row missing from the database; dropping it from memory",
			"path", p.Path, "id", p.ID)
	}
	// Files that waited for this folder may drain now.
	if err := s.meta.ClearFolderWaitsFor(p.ID); err != nil {
		jmlog.Warn("clear folder waits", "path", p.Path, "error", err.Error())
	}
	if cur, ok := s.dirs.byPath[p.Path]; ok && cur.ID == p.ID {
		delete(s.dirs.byPath, p.Path)
	}
	return nil
}

// movePendingDirsInMemoryLocked re-keys the in-memory rows at and beneath
// oldPath after the durable move (MigrateActivePathsWithBase). Caller holds
// s.dirs.mu.
func (s *SpoolStore) movePendingDirsInMemoryLocked(oldPath, newPath string) {
	if oldPath == newPath || len(s.dirs.byPath) == 0 {
		return
	}
	newParentAnc := s.meta.FolderAncestorsOf(newPath)
	next := make(map[string]metadata.PendingDir, len(s.dirs.byPath))
	for d, p := range s.dirs.byPath {
		if metadata.PathAtOrUnder(d, oldPath) {
			p.Path = newPath + d[len(oldPath):]
			if d == oldPath && path.Dir(oldPath) != path.Dir(newPath) {
				p.Folder = s.meta.FolderNumberOf(newPath)
				p.Ancestors = newParentAnc
			} else if d != oldPath && len(p.Ancestors) > 0 {
				p.Ancestors = replaceDirAncestorsPrefix(oldPath, newPath, p.Ancestors, newParentAnc)
			}
		}
		next[p.Path] = p
	}
	s.dirs.byPath = next
}

// ---------------------------------------------------------------------------
// Reserved folder inodes (Drainer)

const (
	// dirInodeBatch must be exactly juicefs's inodeBatch (1024): the Redis
	// proxy lets a Mac principal take nextinode only as a bare INCRBY of
	// exactly 1024 (internal/respproxy/guard.go), so any other size is
	// refused for every enrolled Mac and each MKDIR fell back to the
	// synchronous path (6 s on a 200 ms link; real-NAS lab, 2026-11-12).
	dirInodeBatch = 1024
	dirInodeLow   = 64
)

type inodeRange struct{ next, end uint64 }

// dirInodePool holds folder inode numbers reserved in the running juicefs.
// A refill is one control message (one Redis round trip) per 1024 folders.
type dirInodePool struct {
	ctl *jfsControl

	mu        sync.Mutex
	ranges    []inodeRange
	refilling chan struct{} // non-nil while a refill runs; closed at its end
	disabled  bool          // the juicefs does not support the messages
	retryAt   time.Time     // after a failed refill
	capLogged bool          // the juicefs cap was reported (once per episode)
	closed    bool          // the drainer stopped: no more numbers are taken or reserved
	seen      []inodeRange  // the ranges juicefs gave lately (dirInodeSeen)
}

// dirInodeSeen is how many ranges the pool remembers. juicefs never gives a
// number twice, so a range that meets one of them is not an answer to the
// request, and the pool must not use it: two new folders would get one number.
const dirInodeSeen = 256

// freshLocked notes the range and reports whether it is new.
func (p *dirInodePool) freshLocked(r inodeRange) bool {
	for _, s := range p.seen {
		if r.next < s.end && s.next < r.end {
			return false
		}
	}
	if len(p.seen) >= dirInodeSeen {
		p.seen = append(p.seen[:0], p.seen[len(p.seen)-dirInodeSeen/2:]...)
	}
	p.seen = append(p.seen, r)
	return true
}

// close stops the pool: MKDIR after the drainer stopped takes the
// synchronous path instead of reserving numbers nobody will give back.
func (p *dirInodePool) close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
}

func newDirInodePool(ctl *jfsControl) *dirInodePool { return &dirInodePool{ctl: ctl} }

func (p *dirInodePool) availableLocked() uint64 {
	var n uint64
	for _, r := range p.ranges {
		n += r.end - r.next
	}
	return n
}

// take returns a reserved number, waiting up to wait for a refill when the
// pool is empty. ok=false means MKDIR must take the synchronous path.
func (p *dirInodePool) take(wait time.Duration) (uint64, bool) {
	if p == nil {
		return 0, false
	}
	deadline := time.Now().Add(wait)
	for {
		p.mu.Lock()
		if p.disabled || p.closed {
			p.mu.Unlock()
			return 0, false
		}
		for len(p.ranges) > 0 && p.ranges[0].next >= p.ranges[0].end {
			p.ranges = p.ranges[1:]
		}
		if len(p.ranges) > 0 {
			ino := p.ranges[0].next
			p.ranges[0].next++
			low := p.availableLocked() < dirInodeLow
			p.mu.Unlock()
			if low {
				p.refill()
			}
			return ino, true
		}
		done := p.startRefillLocked()
		p.mu.Unlock()
		remaining := time.Until(deadline)
		if done == nil || remaining <= 0 {
			return 0, false
		}
		select {
		case <-done:
		case <-time.After(remaining):
			return 0, false
		}
	}
}

// topUp starts a background reservation when the pool runs low, so the
// next MKDIR finds a number without waiting.
func (p *dirInodePool) topUp() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.availableLocked() < dirInodeLow {
		p.startRefillLocked()
	}
	p.mu.Unlock()
}

// refill starts a background reservation if none runs.
func (p *dirInodePool) refill() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.startRefillLocked()
	p.mu.Unlock()
}

func (p *dirInodePool) startRefillLocked() chan struct{} {
	if p.disabled || p.closed {
		return nil
	}
	if p.refilling != nil {
		return p.refilling
	}
	if time.Now().Before(p.retryAt) || pin.IsOffline() || (!p.ctl.engineWrites() && !pin.FUSEIdentityOK()) {
		return nil
	}
	done := make(chan struct{})
	p.refilling = done
	go func() {
		first, count, err := p.ctl.reserveInodes(dirInodeBatch)
		p.mu.Lock()
		defer p.mu.Unlock()
		switch {
		case errors.Is(err, errControlUnsupported):
			p.disabled = true
			jmlog.Info("spooled mkdir off: the juicefs does not reserve folder inodes; MKDIR stays synchronous")
		case errors.Is(err, syscall.EAGAIN):
			// juicefs holds its maximum of reserved numbers (leaked by
			// earlier crashes of this app). MKDIR stays synchronous until
			// juicefs restarts; check again in a minute.
			p.retryAt = time.Now().Add(time.Minute)
			if !p.capLogged {
				p.capLogged = true
				jmlog.Info("juicefs holds its maximum of reserved folder inodes; MKDIR is synchronous until juicefs restarts")
			}
		case err != nil:
			p.retryAt = time.Now().Add(5 * time.Second)
			jmlog.Debug("reserve folder inodes failed", "error", err.Error())
		case count > 0 && !p.freshLocked(inodeRange{next: first, end: first + uint64(count)}):
			// Not given back either: the numbers belong to an earlier range.
			p.retryAt = time.Now().Add(5 * time.Second)
			jmlog.Warn("juicefs gave folder numbers that it gave before; not using them", "first", first, "count", count)
		case count > 0 && p.closed:
			// Stopped while this refill ran: give the numbers back.
			go func() { _, _ = p.ctl.releaseInodes(first, count, 2*time.Second) }()
		case count > 0:
			p.capLogged = false
			p.ranges = append(p.ranges, inodeRange{next: first, end: first + uint64(count)})
		}
		p.refilling = nil
		close(done)
	}()
	return done
}

// invalidate empties the pool after juicefs refused one of its numbers. The
// unused numbers are given back, so a juicefs that did not restart does not
// keep them reserved (its cap is 65,536); a reply of 0 released confirms the
// restart.
func (p *dirInodePool) invalidate() {
	if p == nil {
		return
	}
	held, released, err := p.releaseAll(p.ctl.replyTimeout)
	switch {
	case err != nil:
		jmlog.Info("reserved folder inodes dropped; returning them to juicefs failed", "numbers", held, "error", err.Error())
	case held > 0 && released == 0:
		jmlog.Info("juicefs restarted: its reserved folder inodes are void", "numbers", held)
	default:
		jmlog.Info("reserved folder inodes returned to juicefs", "numbers", held, "released", released)
	}
}

// releaseAll empties the pool and gives its unused numbers back to juicefs.
func (p *dirInodePool) releaseAll(timeout time.Duration) (held uint64, released uint64, err error) {
	if p == nil {
		return 0, 0, nil
	}
	p.mu.Lock()
	ranges := p.ranges
	p.ranges = nil
	p.mu.Unlock()
	for _, r := range ranges {
		for next := r.next; next < r.end; {
			n := r.end - next
			if n > dirInodeReleaseMax {
				n = dirInodeReleaseMax
			}
			held += n
			got, rerr := p.ctl.releaseInodes(next, uint32(n), timeout)
			if rerr != nil && err == nil {
				err = rerr
			}
			released += uint64(got)
			next += n
		}
	}
	return held, released, err
}

// stillHeld reports whether juicefs still holds the pool's numbers, by giving
// one of them back: released means held (not restarted). An empty pool
// reports true: there is nothing to drop.
func (p *dirInodePool) stillHeld() bool {
	p.mu.Lock()
	for len(p.ranges) > 0 && p.ranges[0].next >= p.ranges[0].end {
		p.ranges = p.ranges[1:]
	}
	if len(p.ranges) == 0 {
		p.mu.Unlock()
		return true
	}
	ino := p.ranges[0].next
	p.ranges[0].next++
	p.mu.Unlock()
	released, err := p.ctl.releaseInodes(ino, 1, p.ctl.replyTimeout)
	if controlUnanswered(err) {
		return true // nothing learned; a void number is refused when it is used
	}
	return err == nil && released == 1
}

// definiteMkdirRefusal mirrors jmDefiniteRefusal in the juicefs patch: after
// these the engine wrote nothing and the number stays reserved.
func definiteMkdirRefusal(err error) bool {
	for _, e := range []syscall.Errno{syscall.EEXIST, syscall.ENOENT, syscall.ENOTDIR, syscall.EACCES,
		syscall.EPERM, syscall.EROFS, syscall.EINVAL, syscall.ENAMETOOLONG, syscall.EDQUOT, syscall.ENOSPC} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// dirInodeReleaseMax bounds one release message.
const dirInodeReleaseMax = 4096

// offlineReserved is how many folders that wait offline get a reserved number, with
// the mount. Such a folder is made with a message, and the mount takes one message
// after the other, those of small saves too: a tree of 200 folders took minutes on a
// distant link, and plain mkdirs run side by side. A copy that goes on over a short cut
// keeps the file ids of its folders with these.
const offlineReserved = 16

// manyAtOnce reports that folders with a reserved number can be made side by side.
func (p *dirInodePool) manyAtOnce() bool { return p != nil && p.ctl.engineWrites() }

// ---------------------------------------------------------------------------
// MKDIR (handler)

// spoolMkdir answers MKDIR locally when it can. handled=false means the
// caller must create the folder on the volume now, as before.
func (jfs *juiceFS) spoolMkdir(dirname string, perm os.FileMode, op *namespaceOperation) (handled bool, err error) {
	if err := derivativeMkdirRefusal(dirname); err != nil {
		return true, err
	}
	h := jfs.handler
	spool := h.spool.Load()
	drainer := h.drainer.Load()
	offline := pin.IsOffline() // then the row is the only thing that brings the folder to the volume
	if spool == nil || drainer == nil || !offline && (drainer.dirInodes == nil || !spooledMkdirEnabled()) {
		return false, nil
	}
	parent := path.Dir(dirname)
	if parent != "." {
		pe := h.store.LookupByPath(parent)
		if pe == nil && !offline || pe != nil && !pe.IsDir {
			return false, nil // the mirror does not vouch for the parent
		}
	}
	if spool.loadPendingDirs() != nil {
		return false, nil
	}
	// Durable before visible, as for an offline symlink: a crash between the
	// two leaves a row to create, never a folder that vanishes on restart. The
	// client sends the MKDIR again after such a crash, and it goes on with that
	// row: a second one is refused.
	var ino uint64
	if cut, ok := spool.pendingDir(dirname); ok {
		ino = cut.Inode
	} else {
		// Half the mutation deadline: a refill is one round trip; if it takes
		// longer, the synchronous create would not be faster.
		if offline && !drainer.dirInodes.manyAtOnce() && spool.pendingDirCount() >= offlineReserved {
			ino = h.nextSyntheticInode()
		} else if ino, ok = drainer.dirInodes.take(mutationOpTimeout() / 2); !ok && !offline {
			return false, nil
		} else if !ok {
			ino = h.nextSyntheticInode()
		}
		if err := spool.addPendingDir(dirname, ino); err != nil {
			return true, err
		}
	}
	op.mutated = true
	e := metadata.MakeEntry(dirname, true, 0, time.Now(), ino)
	e.Mode = os.ModeDir | perm.Perm()
	e.LocalOnly = true
	op.checkpoint("publish", dirname)
	h.noteSingleChildInsert(dirname)
	if err := h.store.Insert(e); err != nil {
		return true, err
	}
	// Other Macs learn of the folder when it exists on the volume
	// (onDirMaterialized), not before.
	spool.SignalReady()
	return true, nil
}

// onDirMaterialized runs once a pending folder exists on the volume.
func (h *JuiceMountHandler) onDirMaterialized(dirPath string, inode uint64) {
	if err := h.store.ClearLocalOnly(dirPath); err != nil {
		jmlog.Warn("folder created on the volume; clear local_only failed", "path", dirPath, "error", err.Error())
	}
	// The folder can have another inode than the one reserved for it: another
	// client made it first. Its members arrive under the real one. The caller
	// owns the name.
	if e := h.store.LookupByPath(dirPath); e != nil && e.IsDir && inode != 0 && e.Inode != inode {
		oldIno := e.Inode
		real := *e
		real.Inode, real.LocalOnly, real.Version = inode, false, metadata.MirrorToken{}
		real.ResetGetAttrCache()
		if err := h.store.Insert(&real); err != nil {
			jmlog.Warn("folder created on the volume; its inode was not recorded", "path", dirPath, "error", err.Error())
		} else {
			h.rekeyFolderFirstTries(oldIno, inode)
			if rc := h.redisClient.Load(); rc != nil {
				rc.ReadFolderAgain(inode)
			}
		}
	}
	h.publishEvent(metadata.MetadataEvent{Op: "create", Path: dirPath, Mtime: time.Now().Unix(), Inode: inode, IsDir: true})
}

// ---------------------------------------------------------------------------
// Creating pending folders on the volume (Drainer)

// foldersAtOnce is how many folders are made side by side, and siblingsAtOnce how many
// of them in one folder: juicefs and the kernel make those one after the other, so more
// of them would only keep the other folders waiting.
const (
	foldersAtOnce  = 8
	siblingsAtOnce = 2
)

// makeFolders creates the pending folders beside the uploads. It returns true while
// some are left.
func (d *Drainer) makeFolders() bool {
	if d.spool.loadPendingDirs() != nil {
		return true
	}
	if d.spool.pendingDirCount() == 0 {
		return false
	}
	if d.makingFolders.CompareAndSwap(false, true) {
		d.inFlight.Add(1)
		go func() {
			defer d.inFlight.Done()
			left := d.materializePendingDirs()
			d.makingFolders.Store(false)
			if !left || d.spool.pendingDirCount() == 0 {
				d.wakeNonBlocking() // links and names that waited for a folder
			}
		}()
	}
	return true
}

// materializePendingDirs creates every pending folder it can, parents first, and the
// ones that a waiting save needs before all others. It returns true while folders
// remain (a lease, a failure or the link).
func (d *Drainer) materializePendingDirs() bool {
	if d.spool.loadPendingDirs() != nil {
		return true
	}
	failed := map[int64]bool{} // in this pass
	running := map[int64]metadata.PendingDir{}
	type end struct {
		id int64
		ok bool
	}
	ends := make(chan end, foldersAtOnce)
	var queue []metadata.PendingDir
	created, woken := false, time.Time{} // folders that nobody was told of, and when that was
	defer func() {
		if created {
			d.symlinkWake.Store(true)
			d.wakeNonBlocking()
		}
	}()
	for look := true; ; {
		if len(queue) == 0 && look {
			// Links made inside a folder that was pending wait for it, and saves. Not after
			// each folder: the uploader reads the database then, beside the program that
			// makes the next folder.
			if created && time.Since(woken) > 100*time.Millisecond {
				created, woken = false, time.Now()
				d.symlinkWake.Store(true)
				d.wakeNonBlocking()
			}
			queue, look = d.nextFolders(failed, running), false
			if err := d.spool.noteAsked(queue...); err != nil {
				jmlog.Info("the list of new folders was not changed", "error", err.Error()) // each one tries again
			}
		}
		if pin.IsOffline() || d.stopAsked() {
			queue, look = nil, false
		}
		if len(queue) > 0 && len(running) < foldersAtOnce {
			p := queue[0]
			queue, running[p.ID] = queue[1:], p
			go func() { ends <- end{p.ID, d.materializeDir(p)} }()
			continue
		}
		if len(running) == 0 {
			break
		}
		e := <-ends
		delete(running, e.id)
		failed[e.id], created, look = !e.ok, created || e.ok, true
	}
	return d.spool.pendingDirCount() > 0
}

// nextFolders returns folders to make now: their own folder is there, they did not fail
// in this pass, and they are not backing off. The ones that a waiting save needs come
// first, then the oldest ones.
func (d *Drainer) nextFolders(failed map[int64]bool, running map[int64]metadata.PendingDir) (next []metadata.PendingDir) {
	dirs := d.spool.listPendingDirs()
	if len(dirs) == 0 {
		return nil
	}
	byPath, byID := make(map[string]bool, len(dirs)), make(map[int64]string, len(dirs))
	for _, p := range dirs {
		byPath[p.Path], byID[p.ID] = true, p.Path
	}
	needed := map[string]bool{}
	var ids []int64
	if len(dirs) > foldersAtOnce { // else they are all soon next, and a new folder needs no look
		var err error
		if ids, err = d.spool.meta.FoldersWaitedFor(); err != nil {
			jmlog.Debug("the folders that saves wait for were not read", "error", err.Error())
		}
	}
	for _, id := range ids {
		for p := byID[id]; p != "" && p != "." && p != "/" && !needed[p]; p = path.Dir(p) {
			needed[p] = true
		}
	}
	inOne := map[string]int{} // folders on their way, by the folder they are in
	// With the mount, one folder with a reserved number is made at a time (mkdirReserved).
	oneByOne, message := !d.dirInodes.manyAtOnce(), false
	for _, p := range running {
		inOne[path.Dir(p.Path)]++
		message = message || !syntheticInode(p.Inode)
	}
	for _, first := range []bool{true, false} {
		for _, p := range dirs {
			if len(next) >= foldersAtOnce {
				return next
			}
			_, runs := running[p.ID]
			if runs || needed[p.Path] != first || failed[p.ID] || inOne[path.Dir(p.Path)] >= siblingsAtOnce ||
				oneByOne && message && !syntheticInode(p.Inode) || hasAncestorIn(byPath, p.Path) || !d.dirRetry.due(p.ID) {
				continue
			}
			message = message || !syntheticInode(p.Inode)
			inOne[path.Dir(p.Path)]++
			next = append(next, p)
		}
	}
	return next
}

// dirRetryBackoff spaces out attempts at a folder that keeps failing (a
// project held by another Mac, a refused create): the first retry is
// immediate, then 1 s doubling to 5 min. Keyed by row id, which a rename
// keeps.
type dirRetryBackoff struct {
	mu   sync.Mutex
	rows map[int64]dirRetryState
}

type dirRetryState struct {
	failures int
	nextAt   time.Time
}

func (b *dirRetryBackoff) due(id int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	st, ok := b.rows[id]
	return !ok || !time.Now().Before(st.nextAt)
}

// failed notes a failure and returns how many there are.
func (b *dirRetryBackoff) failed(id int64) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.rows == nil {
		b.rows = make(map[int64]dirRetryState)
	}
	st := b.rows[id]
	st.failures++
	var wait time.Duration
	if st.failures >= 2 {
		wait = time.Second << min(st.failures-2, 9)
		if wait > 5*time.Minute {
			wait = 5 * time.Minute
		}
	}
	st.nextAt = time.Now().Add(wait)
	b.rows[id] = st
	return st.failures
}

// reset forgets every failure: the link was away.
func (b *dirRetryBackoff) reset() {
	b.mu.Lock()
	b.rows = nil
	b.mu.Unlock()
}

func (b *dirRetryBackoff) clear(id int64) {
	b.mu.Lock()
	delete(b.rows, id)
	b.mu.Unlock()
}

func hasAncestorIn(set map[string]bool, p string) bool {
	for a := path.Dir(p); a != "." && a != "/" && a != ""; a = path.Dir(a) {
		if set[a] {
			return true
		}
	}
	return false
}

// materializeDir creates one pending folder. It returns false when the row
// must stay for a later attempt.
func (d *Drainer) materializeDir(p metadata.PendingDir) bool {
	rt := d.nsRoute()
	if pin.IsOffline() || (!rt.active() && !pin.FUSEIdentityOK()) {
		return false
	}
	if leases := d.ProjectLeases(); leases != nil {
		if project := projectOf(p.Path); project != "" {
			if dec, err := leases.EnsureForDrain(project); err == nil && !dec.held && dec.heldBy != "" {
				d.dirRetry.failed(p.ID)
				return false // another Mac holds the project: keep it here
			}
		}
	}
	if d.foldersReady(rt, p.Path); len(d.unreadyAbove(p.Path)) > 0 {
		d.scheduleDelayedWake(200 * time.Millisecond)
		return false // the new folder moves the date of its own one, as an upload does
	}
	if d.spool.dirWaitBlocks(p.Path) {
		d.scheduleDelayedWake(100 * time.Millisecond)
		return false // a waiting move or offline folder delete still occupies this name on the server
	}
	var op *namespaceOperation
	// Shallow: a client may keep creating entries inside the folder (local
	// while it is pending) during the server round trip.
	if d.onDirAdmission != nil {
		if op = d.onDirAdmission(p.Path); op == nil {
			return false // a client operation owns the name; next round
		}
	}
	done := d.ownChanges.begin(p.Path)
	err := d.materializeDirOwned(rt, p, op)
	done(err)
	if op != nil {
		op.finish(nil)
	}
	if moved := (*folderElsewhere)(nil); errors.As(err, &moved) && d.ns != nil {
		if ferr := d.ns.moveWaitingFolder(d, p, moved); ferr != nil {
			d.dirRetry.failed(p.ID)
			jmlog.Info("a new folder waits for its renamed folder", "path", p.Path, "now", moved.to, "error", ferr.Error())
		} else {
			d.dirRetry.clear(p.ID)
			d.spool.SignalReady()
		}
		return false // it is made at its new path in the next round
	}
	if errors.Is(err, errPendingDirIsFile) && d.onPendingDirNameTaken != nil {
		d.dirRetry.clear(p.ID) // the renamed row is new work, not a retry
		if conflict, rerr := d.onPendingDirNameTaken(p.Path); rerr != nil {
			d.dirRetry.failed(p.ID)
			jmlog.Warn("a file on the volume has this folder's name; renaming the folder to a conflict name failed, will retry",
				"path", p.Path, "error", rerr.Error())
		} else {
			jmlog.Warn("a file on the volume has this folder's name; the folder and everything in it now use a conflict name",
				"path", p.Path, "conflict_folder", conflict)
		}
		return false // the renamed row drains on the next pass
	}
	if err != nil {
		d.dirRetry.failed(p.ID)
		jmlog.Info("folder not created on the volume yet; will retry", "path", p.Path, "error", err.Error())
		return false
	}
	d.dirRetry.clear(p.ID)
	return true
}

// dirCreateLocks serializes creating one folder: the drainer holds only a
// shallow admission, so a client rename inside the folder may create it too.
type dirCreateLocks struct {
	mu    sync.Mutex
	locks map[string]*dirCreateLock
}

type dirCreateLock struct {
	mu   sync.Mutex
	refs int
}

func (l *dirCreateLocks) lock(p string) func() {
	l.mu.Lock()
	if l.locks == nil {
		l.locks = make(map[string]*dirCreateLock)
	}
	e := l.locks[p]
	if e == nil {
		e = &dirCreateLock{}
		l.locks[p] = e
	}
	e.refs++
	l.mu.Unlock()
	e.mu.Lock()
	return func() {
		e.mu.Unlock()
		l.mu.Lock()
		if e.refs--; e.refs == 0 {
			delete(l.locks, p)
		}
		l.mu.Unlock()
	}
}

// materializeDirOwned runs while the caller owns p.Path in the namespace.
func (d *Drainer) materializeDirOwned(rt drainRoute, p metadata.PendingDir, op *namespaceOperation) error {
	defer d.dirCreate.lock(p.Path)()
	cur, ok := d.spool.pendingDir(p.Path)
	if !ok || cur.ID != p.ID {
		return nil // removed or renamed meanwhile: nothing to create here
	}
	if err := d.folderFollows(rt, cur, false); err != nil {
		return err
	}
	if err := d.spool.noteAsked(cur); err != nil {
		return err
	}
	var store *metadata.Store
	if d.spool.Meta() != nil {
		store = d.spool.Meta().Owner()
	}
	mode := os.FileMode(0o755)
	if store != nil {
		if e := store.LookupByPath(p.Path); e != nil && e.IsDir && e.Mode.Perm() != 0 {
			mode = e.Mode.Perm()
		}
	}
	wish, waits := metadata.WaitingAttrs{}, false
	if store != nil {
		if wish, waits = store.WaitingAttrsOf(p.Inode); waits && wish.SetsMode {
			mode = wish.Open // its files come after it (waiting_attrs.go)
		}
	}
	name, row := path.Base(p.Path), p.Inode // row: the number that the mirror has for it
	err := error(syscall.ESRCH)
	for try := 0; d.dirInodes != nil && try < 2; try++ {
		if syntheticInode(p.Inode) {
			// Made without a link, or its number is void. The engine gives it a new one.
			n, ok := uint64(0), false
			if d.dirInodes.manyAtOnce() {
				n, ok = d.dirInodes.take(mutationOpTimeout() / 2)
			}
			if !ok {
				err = syscall.ESRCH
				break
			}
			p.Inode = n
		}
		if err = d.mkdirReserved(rt, store, p, name, mode); !errors.Is(err, syscall.ESRCH) {
			break
		}
		if fi, lerr := d.nsLstat(rt, p.Path); lerr == nil && fi.IsDir() {
			// An earlier attempt that failed ambiguously did commit.
			err = syscall.EEXIST
			break
		}
		if cause, ok := d.dirAmbiguous.Load(p.ID); ok {
			// Used up by that failed attempt; the pool is fine.
			jmlog.Info("folder's reserved inode was used up by an earlier failed create; making it without",
				"path", p.Path, "earlier_error", cause)
		} else if d.dirInodes.stillHeld() {
			jmlog.Info("juicefs refused this folder's reserved inode but still holds the others; making it without",
				"path", p.Path)
		} else {
			// The juicefs that reserved the numbers restarted: they are
			// void. The file id of this folder changes once.
			d.dirInodes.invalidate()
		}
		p.Inode |= localFolder
	}
	if errors.Is(err, syscall.ESRCH) || errors.Is(err, errControlUnsupported) {
		// On the path-based fallback, verify the server parent folder's inode before
		// creating the child so a stale mirror listing cannot direct a new offline
		// subtree into an unrelated replacement folder with the old name.
		dir := path.Dir(p.Path)
		bindParent := cur.Folder != 0 && dir != "." && dir != "" && !d.spool.pendingAncestor(p.Path)
		if bindParent {
			fi, serr := d.nsStat(rt, dir, true)
			switch {
			case serr == nil && fi.IsDir() && statInode(fi) == cur.Folder:
			case serr == nil || missing(serr) || errors.Is(serr, syscall.ENOTDIR):
				if ferr := d.folderFollows(rt, cur, true); ferr != nil {
					return ferr
				}
				bindParent = false // parent was deleted with no rename
			default:
				return serr
			}
		}
		if err := d.spool.noteTried(p, true); err != nil {
			return err
		}
		needChmod := waits && wish.SetsMode || mode&0o022 != 0
		followStep("before-mkdir", p.Path, "")
		var boundRes mkdirInFolderResult
		var usedBound bool
		if bindParent {
			res, merr := d.nsMkdirInFolder(rt, p.Path, cur.Folder, mode, needChmod, cur.Tried)
			if res.parentMismatch {
				if ferr := d.folderFollows(rt, cur, true); ferr != nil {
					return errors.Join(ferr, d.spool.noteTried(p, false))
				}
				bindParent = false
			} else {
				boundRes = res
				usedBound = true
				err = merr
				if err == nil && !res.existed && res.ino != 0 {
					p.Inode = res.ino
				}
			}
		}
		if !bindParent {
			err = d.nsMkdir(rt, p.Path, mode)
			if errors.Is(err, os.ErrNotExist) {
				if d.spool.pendingAncestor(p.Path) {
					return errPendingParent
				}
				if ferr := d.folderFollows(rt, cur, true); ferr != nil {
					return errors.Join(ferr, d.spool.noteTried(p, false))
				}
				if dir != "." && dir != "" {
					if mErr := d.nsMkdirAll(rt, dir, 0o755); mErr != nil {
						return mErr
					}
				}
				followStep("before-mkdir", p.Path, "")
				err = d.nsMkdir(rt, p.Path, mode)
			}
			if err == nil && needChmod {
				// The process's umask took a part of the mode.
				err = d.nsChmodNoFollow(rt, p.Path, uint16(mode))
			}
			if err == nil {
				if fi, lerr := d.nsLstat(rt, p.Path); lerr == nil {
					if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Ino != 0 {
						p.Inode = uint64(st.Ino) // onDirMaterialized records it
					}
				}
			}
		} else if errors.Is(err, os.ErrNotExist) {
			if d.spool.pendingAncestor(p.Path) {
				return errPendingParent
			}
			if ferr := d.folderFollows(rt, cur, true); ferr != nil {
				return errors.Join(ferr, d.spool.noteTried(p, false))
			}
			if dir != "." && dir != "" {
				if mErr := d.nsMkdirAll(rt, dir, 0o755); mErr != nil {
					return mErr
				}
			}
			err = d.nsMkdir(rt, p.Path, mode)
			if err == nil && needChmod {
				err = d.nsChmodNoFollow(rt, p.Path, uint16(mode))
			}
			if err == nil {
				if fi, lerr := d.nsLstat(rt, p.Path); lerr == nil {
					if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Ino != 0 {
						p.Inode = uint64(st.Ino)
					}
				}
			}
		}
		if usedBound && err == nil && boundRes.existed {
			if !boundRes.mode.IsDir() {
				return errors.Join(errPendingDirIsFile, d.spool.noteTried(p, false))
			}
			realIno := boundRes.ino
			if realIno == 0 {
				realIno = p.Inode
			}
			maybe := cur.Tried && madeWith(boundRes.mode.Perm(), mode.Perm())
			ours := realIno == p.Inode || realIno == row || maybe
			jmlog.Info("folder already existed on the volume; using it", "path", p.Path,
				"same_inode", ours)
			if op != nil {
				op.mutated = true
			}
			if store != nil && store.CountWaitingAttrs() > 0 {
				if werr := store.ChangeWaitingAttrs(row, func(w *metadata.WaitingAttrs) {
					w.Inode, w.Path = realIno, p.Path
					if ours {
						w.Ours, w.Open, w.ModeAt = w.SetsDate, mode, 0
						w.SetsMode = w.SetsMode && w.Mode != mode.Perm()
					}
				}); werr != nil {
					return werr
				}
			}
			if realIno != row {
				if ferr := d.spool.folderMade(p.Path, realIno); ferr != nil {
					return ferr
				}
				if d.ns != nil {
					d.ns.rekeyFolderFirstTries(row, realIno)
				}
			}
			if rerr := d.spool.removePendingDir(p); rerr != nil {
				return rerr
			}
			d.dirAmbiguous.Delete(p.ID)
			if realIno != 0 && !syntheticInode(realIno) &&
				((!syntheticInode(p.Inode) && realIno == p.Inode) || (!syntheticInode(row) && realIno == row)) {
				d.spool.noteOwnDir(realIno)
			}
			if d.onDirMaterialized != nil {
				d.onDirMaterialized(p.Path, realIno)
			}
			return nil
		}
	}
	realIno, ours, createdByUs := p.Inode, true, true
	if errors.Is(err, os.ErrExist) || errors.Is(err, syscall.EEXIST) {
		createdByUs = false
		if cur.Folder != 0 && !d.spool.pendingAncestor(p.Path) {
			if dir := path.Dir(p.Path); dir != "." && dir != "" {
				res, ierr := d.nsInspectExistingDirInFolder(rt, p.Path, cur.Folder, mode, cur.Tried)
				if res.parentMismatch {
					if ferr := d.folderFollows(rt, cur, true); ferr != nil {
						return errors.Join(ferr, d.spool.noteTried(p, false))
					}
					// Parent was deleted with no rename; fall through to path inspection below.
				} else if ierr != nil {
					return ierr
				} else {
					if !res.mode.IsDir() {
						return errors.Join(errPendingDirIsFile, d.spool.noteTried(p, false))
					}
					if res.ino != 0 {
						realIno = res.ino
					}
					maybe := cur.Tried && madeWith(res.mode.Perm(), mode.Perm())
					ours = realIno == p.Inode || realIno == row || maybe
					createdByUs = (!syntheticInode(p.Inode) && realIno == p.Inode) || (!syntheticInode(row) && realIno == row)
					jmlog.Info("folder already existed on the volume; using it", "path", p.Path,
						"same_inode", ours)
					err = nil
				}
			}
		}
	}
	if errors.Is(err, os.ErrExist) || errors.Is(err, syscall.EEXIST) {
		createdByUs = false
		fi, lerr := d.nsLstat(rt, p.Path)
		if lerr != nil {
			return lerr
		}
		if !fi.IsDir() {
			// The caller renames the folder to a conflict name once it no
			// longer holds the name (materializeDir).
			return errors.Join(errPendingDirIsFile, d.spool.noteTried(p, false))
		}
		if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Ino != 0 {
			realIno = uint64(st.Ino)
		}
		// After a lost answer, or a start in which the list says only that the server was
		// going to be asked, nobody can say whose it is. With the rights that our own
		// request leaves it is most likely the one of this Mac; with others a teammate made it.
		maybe := cur.Tried && madeWith(fi.Mode().Perm(), mode.Perm())
		if ours = realIno == p.Inode || realIno == row || maybe; maybe && fi.Mode().Perm() != mode.Perm() {
			if err := d.nsChmodNoFollow(rt, p.Path, uint16(mode)); err != nil {
				return err
			}
		}
		createdByUs = (!syntheticInode(p.Inode) && realIno == p.Inode) || (!syntheticInode(row) && realIno == row)
		jmlog.Info("folder already existed on the volume; using it", "path", p.Path,
			"same_inode", ours)
		err = nil
	}
	if err != nil {
		if notSent := (*errControlNotSent)(nil); definiteMkdirRefusal(err) || isLeaseRefusal(err) || errors.As(err, &notSent) {
			refused := !cur.Tried
			if !refused {
				// An earlier try can have made it. One look tells, and without it the
				// person could never rename or remove a folder that the server refuses.
				_, lerr := d.nsLstat(rt, p.Path)
				refused = errors.Is(lerr, os.ErrNotExist)
			}
			if refused {
				err = errors.Join(err, d.spool.noteTried(p, false)) // it is not there
			}
		}
		if isLeaseRefusal(err) {
			if leases := d.ProjectLeases(); leases != nil {
				if project := projectOf(p.Path); project != "" {
					leases.NoteRefused(project, "")
				}
			}
		}
		return err
	}
	if op != nil {
		op.mutated = true
	}
	if store != nil && store.CountWaitingAttrs() > 0 { // one can have come since the look above
		err := store.ChangeWaitingAttrs(row, func(w *metadata.WaitingAttrs) {
			// With the name that is held here: until the row has this number too, the
			// one from before a rename would lead to nothing.
			w.Inode, w.Path = realIno, p.Path
			if ours { // nothing there is of anybody else
				w.Ours, w.Open, w.ModeAt = w.SetsDate, mode, 0
				w.SetsMode = w.SetsMode && w.Mode != mode.Perm()
			}
		})
		if err != nil {
			return err
		}
	}
	if realIno != row {
		// The saves inside know it by the number that it was to have.
		if err := d.spool.folderMade(p.Path, realIno); err != nil {
			return err
		}
		if d.ns != nil {
			d.ns.rekeyFolderFirstTries(row, realIno)
		}
	}
	if err := d.spool.removePendingDir(p); err != nil {
		return err
	}
	d.dirAmbiguous.Delete(p.ID)
	if createdByUs && realIno != 0 && !syntheticInode(realIno) {
		d.spool.noteOwnDir(realIno)
	}
	if d.onDirMaterialized != nil {
		d.onDirMaterialized(p.Path, realIno)
	}
	return nil
}

// madeWith says whether a folder that has the rights perm can come from a request of this
// Mac for mode that never got its answer. A process's umask can take the right to write from
// the group and from others, and the call that gives it back did not run any more.
func madeWith(perm, mode os.FileMode) bool {
	const umask = 0o022
	return perm&^mode == 0 && perm&^umask == mode&^umask
}

type mkdirInFolderResult struct {
	parentMismatch bool
	existed        bool
	ino            uint64
	mode           os.FileMode
}

// nsMkdirInFolder creates rel only inside the verified parent folder inode wantParent,
// binding creation, chmod, and any EEXIST inspection to the opened parent fd (mount)
// or resolved parent NodeRef (direct) and re-verifying the parent path afterwards so a
// concurrent rename+replacement cannot divert a subtree or chmod an unrelated file.
func (d *Drainer) nsMkdirInFolder(rt drainRoute, rel string, wantParent uint64, perm os.FileMode, chmod, canChmodExisting bool) (mkdirInFolderResult, error) {
	dir, base := path.Dir(rel), path.Base(rel)
	if rt.we != nil {
		ctx, cancel := writeCtx()
		defer cancel()
		pa, pref, err := d.ns.metaResolve(ctx, rt.me, dir, true)
		if err != nil {
			if missing(err) || errors.Is(err, syscall.ENOTDIR) {
				return mkdirInFolderResult{parentMismatch: true}, nil
			}
			return mkdirInFolderResult{}, err
		}
		if !pa.Mode.IsDir() || pa.Ino != wantParent {
			return mkdirInFolderResult{parentMismatch: true}, nil
		}
		created, err := rt.we.Mkdir(ctx, pref, base, uint16(perm.Perm()))
		if err != nil {
			if errors.Is(err, os.ErrExist) || errors.Is(err, syscall.EEXIST) {
				followStep("after-mkdir-eexist", rel, "")
				return d.inspectExistingDirDirect(ctx, rt, pref, dir, base, rel, wantParent, perm, canChmodExisting)
			}
			return mkdirInFolderResult{}, err
		}
		if created.Ino == 0 || !created.Mode.IsDir() {
			return mkdirInFolderResult{}, syscall.ENOTDIR
		}
		if chmod {
			followStep("before-mkdir-chmod", rel, "")
			createdRef := NodeRef{Ino: created.Ino, RelPath: rel}
			targetMode := uint16(perm.Perm())
			if created.Mode&os.ModeSetgid != 0 {
				targetMode |= unix.S_ISGID
			}
			if cerr := rt.setAttr(mutationOpTimeout(), createdRef, EngineSetAttr{Set: wire.SetAttrMode, Mode: targetMode}); cerr != nil {
				// Re-check parent before reporting chmod failure: parent may have moved.
				pa2, _, err2 := d.ns.metaResolve(ctx, rt.me, dir, true)
				if err2 != nil || !pa2.Mode.IsDir() || pa2.Ino != wantParent {
					return mkdirInFolderResult{parentMismatch: true}, nil
				}
				return mkdirInFolderResult{}, cerr
			}
			created.Mode = (created.Mode &^ os.ModePerm) | perm.Perm()
		}
		pa2, _, err2 := d.ns.metaResolve(ctx, rt.me, dir, true)
		if err2 != nil || !pa2.Mode.IsDir() || pa2.Ino != wantParent {
			return mkdirInFolderResult{parentMismatch: true}, nil
		}
		return mkdirInFolderResult{ino: created.Ino, mode: created.Mode}, nil
	}

	dirfd, pst, _, err := openPinnedDir(d.fuseRoot, dir)
	if err != nil {
		if missing(err) || errors.Is(err, syscall.ENOTDIR) {
			return mkdirInFolderResult{parentMismatch: true}, nil
		}
		return mkdirInFolderResult{}, err
	}
	defer unix.Close(dirfd)
	if uint64(pst.Ino) != wantParent { //nolint:unconvert // int types differ on Darwin
		return mkdirInFolderResult{parentMismatch: true}, nil
	}
	var tmpName string
	var mkErr error
	for try := 0; try < 4; try++ {
		var raw [8]byte
		_, _ = rand.Read(raw[:])
		tmpName = ".jm-mkdir-" + hex.EncodeToString(raw[:])
		mkErr = unix.Mkdirat(dirfd, tmpName, 0o700)
		if !errors.Is(mkErr, syscall.EEXIST) {
			break
		}
	}
	if mkErr != nil {
		if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
			return mkdirInFolderResult{parentMismatch: true}, nil
		}
		return mkdirInFolderResult{}, mkErr
	}
	published := false
	defer func() {
		if !published {
			_ = unix.Unlinkat(dirfd, tmpName, unix.AT_REMOVEDIR)
		}
	}()
	childfd, oerr := unix.Openat(dirfd, tmpName, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if oerr != nil {
		if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
			return mkdirInFolderResult{parentMismatch: true}, nil
		}
		return mkdirInFolderResult{}, oerr
	}
	childOpen := true
	defer func() {
		if childOpen {
			_ = unix.Close(childfd)
		}
	}()
	var cst unix.Stat_t
	if err := unix.Fstat(childfd, &cst); err != nil {
		return mkdirInFolderResult{}, err
	}
	if cst.Mode&unix.S_IFMT != unix.S_IFDIR {
		return mkdirInFolderResult{}, syscall.ENOTDIR
	}
	if uint64(cst.Dev) != uint64(pst.Dev) { //nolint:unconvert // int types differ on Darwin
		return mkdirInFolderResult{}, syscall.EXDEV
	}
	targetMode := uint32(perm.Perm()) | (uint32(cst.Mode) & unix.S_ISGID) //nolint:unconvert // mode_t width differs on Darwin
	if cerr := unix.Fchmod(childfd, targetMode); cerr != nil {
		if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
			return mkdirInFolderResult{parentMismatch: true}, nil
		}
		return mkdirInFolderResult{}, cerr
	}
	if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
		return mkdirInFolderResult{parentMismatch: true}, nil
	}
	if rerr := renameatNoReplace(dirfd, tmpName, base); rerr != nil {
		if errors.Is(rerr, syscall.EEXIST) || errors.Is(rerr, syscall.ENOTEMPTY) || errors.Is(rerr, syscall.ENOTDIR) {
			_ = unix.Close(childfd)
			childOpen = false
			_ = unix.Unlinkat(dirfd, tmpName, unix.AT_REMOVEDIR)
			published = true
			followStep("after-mkdir-eexist", rel, "")
			return d.inspectExistingDirMount(dirfd, &pst, dir, base, rel, wantParent, perm, canChmodExisting)
		}
		if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
			return mkdirInFolderResult{parentMismatch: true}, nil
		}
		return mkdirInFolderResult{}, rerr
	}
	published = true
	if chmod {
		followStep("before-mkdir-chmod", rel, "")
		if cerr := unix.Fchmod(childfd, targetMode); cerr != nil {
			if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
				return mkdirInFolderResult{parentMismatch: true}, nil
			}
			return mkdirInFolderResult{}, cerr
		}
	}
	if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
		return mkdirInFolderResult{parentMismatch: true}, nil
	}
	gotMode := os.ModeDir | perm.Perm()
	if cst.Mode&unix.S_ISGID != 0 {
		gotMode |= os.ModeSetgid
	}
	return mkdirInFolderResult{
		ino:  uint64(cst.Ino), //nolint:unconvert // int types differ on Darwin
		mode: gotMode,
	}, nil
}

// nsInspectExistingDirInFolder inspects an existing child at rel relative to the verified
// parent folder wantParent, never resolving the leaf by path.
func (d *Drainer) nsInspectExistingDirInFolder(rt drainRoute, rel string, wantParent uint64, perm os.FileMode, canChmodExisting bool) (mkdirInFolderResult, error) {
	dir, base := path.Dir(rel), path.Base(rel)
	if rt.we != nil {
		ctx, cancel := writeCtx()
		defer cancel()
		pa, pref, err := d.ns.metaResolve(ctx, rt.me, dir, true)
		if err != nil {
			if missing(err) || errors.Is(err, syscall.ENOTDIR) {
				return mkdirInFolderResult{parentMismatch: true}, nil
			}
			return mkdirInFolderResult{}, err
		}
		if !pa.Mode.IsDir() || pa.Ino != wantParent {
			return mkdirInFolderResult{parentMismatch: true}, nil
		}
		return d.inspectExistingDirDirect(ctx, rt, pref, dir, base, rel, wantParent, perm, canChmodExisting)
	}
	dirfd, pst, _, err := openPinnedDir(d.fuseRoot, dir)
	if err != nil {
		if missing(err) || errors.Is(err, syscall.ENOTDIR) {
			return mkdirInFolderResult{parentMismatch: true}, nil
		}
		return mkdirInFolderResult{}, err
	}
	defer unix.Close(dirfd)
	if uint64(pst.Ino) != wantParent { //nolint:unconvert // int types differ on Darwin
		return mkdirInFolderResult{parentMismatch: true}, nil
	}
	return d.inspectExistingDirMount(dirfd, &pst, dir, base, rel, wantParent, perm, canChmodExisting)
}

func (d *Drainer) inspectExistingDirDirect(ctx context.Context, rt drainRoute, pref NodeRef, dir, base, rel string, wantParent uint64, perm os.FileMode, canChmodExisting bool) (mkdirInFolderResult, error) {
	childAttr, lerr := rt.me.Lookup(ctx, pref, base)
	pa2, _, err2 := d.ns.metaResolve(ctx, rt.me, dir, true)
	if err2 != nil || !pa2.Mode.IsDir() || pa2.Ino != wantParent {
		return mkdirInFolderResult{parentMismatch: true}, nil
	}
	if lerr != nil {
		return mkdirInFolderResult{}, lerr
	}
	if !childAttr.Mode.IsDir() {
		return mkdirInFolderResult{existed: true, ino: childAttr.Ino, mode: childAttr.Mode}, nil
	}
	if canChmodExisting && madeWith(childAttr.Mode.Perm(), perm.Perm()) && childAttr.Mode.Perm() != perm.Perm() {
		followStep("before-mkdir-chmod", rel, "")
		targetMode := uint16(perm.Perm())
		if childAttr.Mode&os.ModeSetgid != 0 {
			targetMode |= unix.S_ISGID
		}
		if cerr := rt.setAttr(mutationOpTimeout(), NodeRef{Ino: childAttr.Ino, RelPath: rel}, EngineSetAttr{Set: wire.SetAttrMode, Mode: targetMode}); cerr != nil {
			pa3, _, err3 := d.ns.metaResolve(ctx, rt.me, dir, true)
			if err3 != nil || !pa3.Mode.IsDir() || pa3.Ino != wantParent {
				return mkdirInFolderResult{parentMismatch: true}, nil
			}
			return mkdirInFolderResult{}, cerr
		}
		childAttr.Mode = (childAttr.Mode &^ os.ModePerm) | perm.Perm()
		pa3, _, err3 := d.ns.metaResolve(ctx, rt.me, dir, true)
		if err3 != nil || !pa3.Mode.IsDir() || pa3.Ino != wantParent {
			return mkdirInFolderResult{parentMismatch: true}, nil
		}
	}
	return mkdirInFolderResult{existed: true, ino: childAttr.Ino, mode: childAttr.Mode}, nil
}

func (d *Drainer) inspectExistingDirMount(dirfd int, pst *unix.Stat_t, dir, base, rel string, wantParent uint64, perm os.FileMode, canChmodExisting bool) (mkdirInFolderResult, error) {
	var cst unix.Stat_t
	lerr := unix.Fstatat(dirfd, base, &cst, unix.AT_SYMLINK_NOFOLLOW)
	if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
		return mkdirInFolderResult{parentMismatch: true}, nil
	}
	if lerr != nil {
		return mkdirInFolderResult{}, lerr
	}
	cmode := fuseFileMode(uint32(cst.Mode))
	if cst.Mode&unix.S_IFMT != unix.S_IFDIR {
		return mkdirInFolderResult{existed: true, ino: uint64(cst.Ino), mode: cmode}, nil //nolint:unconvert // int types differ on Darwin
	}
	if uint64(cst.Dev) != uint64(pst.Dev) { //nolint:unconvert // int types differ on Darwin
		return mkdirInFolderResult{}, syscall.EXDEV
	}
	if canChmodExisting && madeWith(cmode.Perm(), perm.Perm()) && cmode.Perm() != perm.Perm() {
		followStep("before-mkdir-chmod", rel, "")
		childfd, oerr := unix.Openat(dirfd, base, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if oerr != nil {
			if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
				return mkdirInFolderResult{parentMismatch: true}, nil
			}
			return mkdirInFolderResult{}, oerr
		}
		var cst2 unix.Stat_t
		ferr := unix.Fstat(childfd, &cst2)
		if ferr == nil && (cst2.Mode&unix.S_IFMT != unix.S_IFDIR || uint64(cst2.Dev) != uint64(pst.Dev) || uint64(cst2.Ino) != uint64(cst.Ino)) { //nolint:unconvert // int types differ on Darwin
			ferr = syscall.ESTALE
		}
		if ferr == nil {
			ferr = unix.Fchmod(childfd, uint32(perm.Perm())|(uint32(cst2.Mode)&unix.S_ISGID)) //nolint:unconvert // mode_t width differs on Darwin
		}
		_ = unix.Close(childfd)
		if ferr != nil {
			if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
				return mkdirInFolderResult{parentMismatch: true}, nil
			}
			return mkdirInFolderResult{}, ferr
		}
		cmode = (cmode &^ os.ModePerm) | perm.Perm()
		if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
			return mkdirInFolderResult{parentMismatch: true}, nil
		}
	}
	return mkdirInFolderResult{
		existed: true,
		ino:     uint64(cst.Ino), //nolint:unconvert // int types differ on Darwin
		mode:    cmode,
	}, nil
}

func replaceDirAncestorsPrefix(oldPath, newPath string, oldAnc, newParentAnc []uint64) []uint64 {
	if len(oldAnc) == 0 {
		return nil
	}
	oldParent := path.Dir(oldPath)
	oldParentDepth := 0
	if oldParent != "" && oldParent != "." && oldParent != "/" {
		oldParentDepth = strings.Count(strings.Trim(oldParent, "/"), "/") + 1
	}
	if oldParentDepth > len(oldAnc) {
		return nil
	}
	out := make([]uint64, 0, len(newParentAnc)+len(oldAnc)-oldParentDepth)
	out = append(out, newParentAnc...)
	out = append(out, oldAnc[oldParentDepth:]...)
	return out
}

// localFolder marks a number that is not one of the volume (syntheticInode).
const localFolder = 1 << 63

// mkdirReserved creates p with its reserved number, in the folder that the mirror or
// the volume has for its parent.
func (d *Drainer) mkdirReserved(rt drainRoute, store *metadata.Store, p metadata.PendingDir, name string, mode os.FileMode) error {
	parentIno, err := d.parentInode(rt, store, path.Dir(p.Path))
	if err != nil {
		return err
	}
	if !d.dirInodes.manyAtOnce() { // a save's message then waits for one folder at most
		d.oneFolder.Lock()
		defer d.oneFolder.Unlock()
	}
	if err := d.spool.noteTried(p, true); err != nil {
		return err
	}
	err = d.dirInodes.ctl.mkdirInode(parentIno, name, mode, p.Inode)
	if errors.Is(err, syscall.ENOENT) {
		// A stale mirror inode, or the parent was removed remotely:
		// resolve it on the mount, recreating the chain if needed.
		if parentIno, err = d.parentInodeFromMount(rt, path.Dir(p.Path)); err != nil {
			return err
		}
		err = d.dirInodes.ctl.mkdirInode(parentIno, name, mode, p.Inode)
	}
	if err == nil && d.dirInodes.ctl.answersWithoutID() {
		err = d.folderMade(rt, p)
	}
	var notSent *errControlNotSent
	if err != nil && !errors.As(err, &notSent) && !errors.Is(err, syscall.ESRCH) && !errors.Is(err, errControlUnsupported) && !definiteMkdirRefusal(err) {
		// juicefs may have committed, and never offers the number again:
		// remember why, for the ESRCH that the next attempt gets.
		d.dirAmbiguous.Store(p.ID, err.Error())
	}
	return err
}

// folderMade looks for the folder that juicefs said it made. Only for a
// juicefs whose answers carry no id (before patch 0044): an id proves that
// the answer is the one to this folder, and the look costs a round trip.
func (d *Drainer) folderMade(rt drainRoute, p metadata.PendingDir) error {
	fi, err := d.nsLstat(rt, p.Path)
	if err != nil {
		return &errControlUnknown{fmt.Errorf("juicefs said the folder is made: %w", err)}
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); !fi.IsDir() || !ok || uint64(st.Ino) != p.Inode {
		return syscall.EEXIST // the caller looks at what is there
	}
	return nil
}

// parentInode resolves the volume inode of folder parent without a round
// trip when the mirror knows it.
func (d *Drainer) parentInode(rt drainRoute, store *metadata.Store, parent string) (uint64, error) {
	if parent == "." || parent == "" {
		return 1, nil
	}
	if store != nil {
		if e := store.LookupByPath(parent); e != nil && e.IsDir && e.Inode > 1 && !syntheticInode(e.Inode) {
			if _, pending := d.spool.pendingDir(parent); !pending {
				return e.Inode, nil
			}
		}
	}
	return d.parentInodeFromMount(rt, parent)
}

// parentInodeFromMount resolves parent on the mount, recreating it (and its
// own parents) when it was removed remotely, as a file drain does.
func (d *Drainer) parentInodeFromMount(rt drainRoute, parent string) (uint64, error) {
	if parent == "." || parent == "" {
		return 1, nil
	}
	if d.spool.pendingAtOrAbove(parent) {
		return 0, errPendingParent
	}
	fi, err := d.nsLstat(rt, parent)
	if errors.Is(err, os.ErrNotExist) {
		if err = d.nsMkdirAll(rt, parent, 0o755); err == nil {
			fi, err = d.nsLstat(rt, parent)
		}
	}
	if err != nil {
		return 0, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || !fi.IsDir() {
		return 0, syscall.ENOTDIR
	}
	return uint64(st.Ino), nil
}

// materializeChainOwned creates, now, the pending folders on the path to p:
// its ancestors, and p itself when includeSelf. The caller owns p in the
// namespace, which covers its ancestors. It is for an operation that must
// find the folder on the volume, such as a rename into it.
func (d *Drainer) materializeChainOwned(p string, includeSelf bool) error {
	rt := d.nsRoute()
	var pending []metadata.PendingDir // outermost first
	start := path.Dir(p)
	if includeSelf {
		start = p
	}
	for a := start; a != "." && a != "/" && a != ""; a = path.Dir(a) {
		if row, ok := d.spool.pendingDir(a); ok {
			pending = append([]metadata.PendingDir{row}, pending...)
		}
	}
	if len(pending) == 0 {
		return nil
	}
	// Refuse at once what cannot succeed now, rather than wait for the
	// control-file reply timeout.
	if pin.IsOffline() {
		return errPendingChainOffline
	}
	if !rt.active() && !pin.FUSEIdentityOK() {
		return pin.ErrFUSEIdentityGate
	}
	if leases := d.ProjectLeases(); leases != nil {
		if project := projectOf(pending[0].Path); project != "" {
			if dec, err := leases.EnsureForDrain(project); err == nil && !dec.held && dec.heldBy != "" {
				return errPendingChainLease
			}
		}
	}
	for _, row := range pending {
		if err := d.materializeDirOwned(rt, row, nil); err != nil {
			if errors.Is(err, errPendingDirIsFile) {
				d.spool.SignalReady() // the drainer renames it to a conflict name
			}
			return err
		}
		if _, still := d.spool.pendingDir(row.Path); still {
			return syscall.EAGAIN
		}
	}
	d.symlinkWake.Store(true)
	return nil
}

var (
	errPendingChainOffline = errors.New("pending folder: offline")
	errPendingChainLease   = errors.New("pending folder: another Mac holds the project")
	// errPendingParent refuses to create a parent folder by plain mkdir
	// while it is pending: that would give it a new inode, and the file id
	// the client already holds would go stale (#70).
	errPendingParent = errors.New("parent folder is still pending")
	// errPendingDirIsFile: the volume has a file where the folder should go.
	errPendingDirIsFile = errors.New("the volume has a file with this folder's name")
)

// conflictFolderPath is conflictCopyPath for a folder: the tag goes after the
// whole name (a folder has no extension).
func conflictFolderPath(p, host string, now time.Time, n int) string {
	stamp := now.Format("2006-01-02 150405")
	tag := fmt.Sprintf(" (conflict %s %s)", host, stamp)
	if n > 1 {
		tag = fmt.Sprintf(" (conflict %s %s %d)", host, stamp, n)
	}
	return path.Join(path.Dir(p), fitConflictName(path.Base(p), tag))
}

// resolvePendingDirNameTaken moves a pending folder whose name a file on the
// volume has taken, with everything in it, to a conflict name. It uses the
// NFS rename path, so the mirror, the spool rows and the pending folder rows
// move together (one SQLite transaction) and clients are told. The file on
// the volume stays as it is.
func (h *JuiceMountHandler) resolvePendingDirNameTaken(p string) (string, error) {
	spool := h.spool.Load()
	if spool == nil {
		return "", os.ErrInvalid
	}
	jfs := &juiceFS{handler: h}
	host, now := drainConflictHost(), drainConflictNow()
	for n := 1; n <= 100; n++ {
		c := conflictFolderPath(p, host, now, n)
		if h.store.LookupByPath(c) != nil {
			continue
		}
		if _, err := h.lstatErr(c); !errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err := jfs.Rename(p, c); err != nil {
			return "", err
		}
		if err := spool.Meta().RecordFolderConflict(p, c); err != nil {
			jmlog.Warn("folder conflict not recorded", "path", p, "error", err.Error())
		}
		spool.SignalReady()
		return c, nil
	}
	return "", os.ErrExist
}

// takeEmptyFolderAway makes room at name for a folder that is renamed there without a
// link. As on the volume, an empty folder is replaced and any other is not. One that
// the volume has keeps its name until the link is back.
func (h *JuiceMountHandler) takeEmptyFolderAway(source *metadata.Entry, name string) error {
	spool := h.spool.Load()
	row, pending := spool.pendingDir(name)
	children, err := h.store.ListChildren(name)
	switch {
	case err != nil:
		return err
	case source == nil || !source.IsDir:
		return syscall.EISDIR
	case len(children) > 0 || spool.pendingAtOrUnderExcept(name):
		return syscall.ENOTEMPTY
	case !pending || row.Tried:
		return h.refuseOffline("rename", name)
	}
	if err := spool.removePendingDir(row); err != nil {
		return err
	}
	gone := h.store.LookupByPath(name)
	h.store.DeleteFromCacheForUnlink(name)
	if err := h.store.Delete(name); err != nil {
		return err
	}
	h.dropAttrs(gone)
	return nil
}
