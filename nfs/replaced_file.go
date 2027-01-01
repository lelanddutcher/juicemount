package nfs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// READING A FILE ANOTHER CLIENT JUST REPLACED.
//
// A read opens its file by path and checks that the path still names the
// mirror's inode. When it does not (ESTALE), one of the two is behind:
//
//   - the mirror: a teammate wrote a new file over this name and its event has
//     not arrived. The row is refreshed, and the read gets the new file.
//   - the mount: the event has arrived, but the kernel still holds the old name
//     for up to its entry timeout. The open is tried again; taking the mount's
//     word would put the old file back.
//
// When the path names nothing (ENOENT), a teammate deleted the file, or renamed
// it or a folder above it. The inode tells in Redis, and the read follows it.
//
// Redis says which. The application never sees an error: what is still
// unsettled after replacedWait is answered JUKEBOX, and the client retries.

// errFileReplaced is retryable (NFS3ERR_JUKEBOX).
var errFileReplaced = fmt.Errorf("%w: the file was replaced by another client", errBackendBlip)

var (
	replacedWait = 1500 * time.Millisecond // above the mount's 1 s entry timeout
	replacedPoll = 100 * time.Millisecond
)

// replacedNodeError is ESTALE from an open whose path names another node, with
// that node's attributes.
type replacedNodeError struct{ attr EngineAttr }

func (e *replacedNodeError) Error() string        { return "the path names another file" }
func (e *replacedNodeError) Is(target error) bool { return target == syscall.ESTALE }

// reopenReplaced settles a read open of the file inode at name that failed, and
// returns the file's current row with a lease on it. The row can be at another
// path: a teammate renamed the file or a folder above it. The error is
// os.ErrNotExist when the volume says that the file is gone, and cause when
// nobody can tell.
func (h *JuiceMountHandler) reopenReplaced(inode uint64, name string, cause error) (row *metadata.Entry, lease *readHandleLease, err error) {
	settled := h.settling.settle(settleKey(h.store.VolumeInodeOf(inode), name), func(wait time.Duration) bool {
		row, lease, err = h.tryReopen(inode, name, &cause, wait)
		return !errors.Is(err, errFileReplaced)
	})
	if settled != nil {
		return nil, nil, settled
	}
	return row, lease, err
}

func (h *JuiceMountHandler) tryReopen(inode uint64, name string, cause *error, wait time.Duration) (*metadata.Entry, *readHandleLease, error) {
	row := h.rowOf(inode, name)
	gone := row == nil || row.IsDir
	switch {
	case !gone && row.Path != name: // the mirror knows the new path by now
	case !gone && errors.Is(*cause, syscall.ESTALE):
		if attr, asked, ok := h.replacementOf(row, name, *cause, wait); ok {
			if err := h.adoptReplacement(row, name, attr, asked); err != nil {
				return nil, nil, fmt.Errorf("%w: %v", errFileReplaced, err)
			}
			row = h.rowOf(inode, name)
			gone = row == nil
		} else if h.volumeHas(inode, name, wait) == fileGone {
			// ESTALE of a deleted file: the engine refuses its number, and
			// no file has taken the name.
			return nil, nil, os.ErrNotExist
		}
	default:
		switch h.volumeHas(inode, name, wait) {
		case fileGone:
			return nil, nil, os.ErrNotExist
		case fileUnknown:
			if gone {
				return nil, nil, os.ErrNotExist
			}
			return nil, nil, *cause
		}
	}
	if gone {
		return nil, nil, errFileReplaced
	}
	lease, err := openReadLease(h.reads, readRefOf(h.contentInode(row), row.Path), path.Join(h.fusePath, row.Path))
	if errors.Is(err, syscall.ESTALE) || errors.Is(err, syscall.ENOENT) {
		*cause = err
		return nil, nil, errFileReplaced
	}
	return row, lease, err
}

// SettleHandle implements internal/nfs.HandleSettler: a WRITE, SETATTR or COMMIT
// for the file of handle failed at name. When a teammate's rename is the reason,
// it waits until the mirror knows the new name.
func (h *JuiceMountHandler) SettleHandle(handle []byte, name string, cause error) error {
	if !errors.Is(cause, os.ErrNotExist) && !errors.Is(cause, metadata.ErrMirrorConflict) && !errors.Is(cause, errFileReplaced) {
		return cause
	}
	inode, err := h.export.inode(handle)
	if err != nil {
		return cause
	}
	name = strings.TrimPrefix(name, "/")
	file := h.fileOf(inode)
	elsewhere := func() bool {
		e := h.store.LookupByInode(inode)
		return e == nil || e.Path != name // the next look at the handle tells
	}
	rc := h.redisClient.Load()
	if elsewhere() {
		return nil
	}
	if rc == nil || syntheticInode(file) || h.store.SavedOver(inode, name) || h.store.SavedOver(file, name) {
		return cause
	}
	answer := error(nil)
	if err := h.settling.settle(settleKey(file, name), func(wait time.Duration) bool {
		if elsewhere() {
			return true
		}
		if fi, ok := h.lstatRel(metrics.FUSESrcForeground, name, wait); ok && fi != nil && statInode(fi) == file {
			return true // it is here after all
		}
		ctx, cancel := context.WithTimeout(context.Background(), wait)
		defer cancel()
		there, parent, err := rc.OnVolume(ctx, file)
		if err == nil && !there {
			answer = cause
		} else if err == nil {
			rc.RereadFile(ctx, file, parent, name)
		}
		return answer != nil
	}); errors.Is(err, os.ErrNotExist) { // the volume has it, and this mirror never gets it
		return &nfslib.NFSStatusError{NFSStatus: nfslib.NFSStatusStale, WrappedErr: err}
	} else if err != nil {
		return err
	}
	return answer
}

// fileOf is the inode on the volume of the file that a handle with inode means,
// or inode while none is known (metadata/file_identity.go).
func (h *JuiceMountHandler) fileOf(inode uint64) uint64 {
	file, _ := h.store.FileOnVolume(inode)
	return file
}

// movedAway reports that the file of row e is not at its path, where found is (0:
// nothing): a teammate renamed it. A row of this client's
// own save carries the inode of the version it replaced, and a file that a new
// version replaced under the same name is followed by its name.
func (h *JuiceMountHandler) movedAway(e *metadata.Entry, found uint64) bool {
	rc := h.redisClient.Load()
	if rc == nil || e == nil || e.LocalOnly || syntheticInode(e.Inode) || found == e.Inode || h.store.SavedOver(e.Inode, e.Path) {
		return false
	}
	if h.goneInodes.has(e.Inode) {
		return false
	}
	wait := fuseStatTimeout()
	if h.endedInodes.has(e.Inode) {
		// This Mac took the name away itself, so no answer is an answer too. It
		// must come before the request's own limit is up, or the program gets
		// "try later" each time and waits as long as the server is away.
		if pin.IsOffline() {
			return false
		}
		wait = max(wait, mutationOpTimeout()) / 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	there, _, err := rc.OnVolume(ctx, e.Inode)
	return there || (err != nil && !h.endedInodes.has(e.Inode))
}

// noteEnded records that this client took the name of e's file away: it renamed
// another file over it or removed it. While Redis does not answer, that says
// that the file is gone. When Redis answers, Redis decides: a teammate can have
// renamed the file just before.
func (h *JuiceMountHandler) noteEnded(e *metadata.Entry) {
	if e == nil || !e.Mode.IsRegular() || h.store.SavedOver(e.Inode, e.Path) {
		return // of a save's row, only the name is known
	}
	if inode := h.fileOf(e.Inode); !syntheticInode(inode) {
		h.endedInodes.add(inode)
	}
}

// rowOfHandle is the mirror's row of the file that handle means and that has the
// volume's inode file. That inode can be the handle of a save too, whose row is
// another file's; a local number knows the difference (metadata/file_identity.go).
func (h *JuiceMountHandler) rowOfHandle(handle, file uint64) *metadata.Entry {
	if syntheticInode(handle) {
		return h.store.LookupByInode(handle)
	}
	return h.store.LookupByInode(file)
}

// rowOf is the row that holds inode (or its non-apart volume inode when inode
// is synthetic and that volume row is not a waiting SavedOver save), at
// whatever path, or else the row at name.
func (h *JuiceMountHandler) rowOf(inode uint64, name string) *metadata.Entry {
	if inode != 0 {
		if e := h.store.LookupByInode(inode); e != nil {
			file := h.store.VolumeInodeOf(inode)
			if e.Inode == inode || (file != 0 && !syntheticInode(file) && e.Inode == file && !h.store.SavedOver(file, e.Path)) {
				return e
			}
		}
	}
	return h.store.LookupByPath(name)
}

// contentInode names the bytes of e for the engine and the caches: its inode,
// or a temporary one while that belongs to the version a save replaced.
func (h *JuiceMountHandler) contentInode(e *metadata.Entry) uint64 {
	if h.store.SavedOver(e.Inode, e.Path) {
		h.reads.dropFormer(e.Path, e.Inode)
		return e.Inode | 1<<63
	}
	return e.Inode
}

type filePresence int

const (
	fileUnknown filePresence = iota // Redis did not answer, or there is none
	fileGone
	fileThere // the volume has it; the folders that can hold it are read again
)

// volumeHas asks Redis whether the volume still has the file inode, or a file
// at name. The mount and the mirror can both be behind a teammate's change.
func (h *JuiceMountHandler) volumeHas(inode uint64, name string, wait time.Duration) filePresence {
	rc := h.redisClient.Load()
	if rc == nil {
		return fileUnknown
	}
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	file := h.fileOf(inode)
	if file != 0 && !syntheticInode(file) {
		there, parent, err := rc.OnVolume(ctx, file)
		if err != nil && !h.endedInodes.has(file) {
			return fileThere // do not drop what the volume may have
		}
		if there {
			rc.RereadFile(ctx, file, parent, name)
			return fileThere
		}
	}
	if name == "" {
		return fileGone
	}
	inodes, err := rc.ChildInodes(ctx, path.Dir(name), path.Base(name))
	if errors.Is(err, metadata.ErrNoFolder) || (err == nil && inodes[0] == 0) {
		return fileGone
	}
	rc.RereadFolder(path.Dir(name))
	return fileThere
}

// settling bounds how long the requests for one file wait, all together, until
// the mirror, the mount and Redis agree on it. The first request that meets the
// disagreement starts replacedWait. The others share it, one of them asks at a
// time, and after it each is answered JUKEBOX at once unless its one try
// settles the file.
type settling struct {
	mu    sync.Mutex
	files map[string]*settlingFile
}

type settlingFile struct {
	turn     chan struct{} // holds one token
	started  time.Time
	deadline time.Time
	tried    time.Time // guarded by turn
	used     time.Time // guarded by settling.mu
}

const (
	// settleGiveUp ends the retries for a file that Redis has and the mirror
	// never gets, for example one that was moved to a folder JuiceMount hides.
	settleGiveUp = time.Minute
	// settleIdle is past the longest pause between two retries of macOS (30 s):
	// a request after it starts anew.
	settleIdle = 45 * time.Second
)

func settleKey(inode uint64, name string) string {
	if inode == 0 || syntheticInode(inode) {
		return name
	}
	return "\x00" + strconv.FormatUint(inode, 10)
}

// settle calls try, which may take wait, until it reports true. It returns
// errFileReplaced when the time is up first, and os.ErrNotExist past
// settleGiveUp.
func (s *settling) settle(key string, try func(wait time.Duration) bool) error {
	now := time.Now()
	s.mu.Lock()
	for k, f := range s.files {
		if now.Sub(f.used) > settleIdle {
			delete(s.files, k)
		}
	}
	f := s.files[key]
	if f == nil {
		f = &settlingFile{turn: make(chan struct{}, 1), started: now, deadline: now.Add(replacedWait)}
		if s.files == nil {
			s.files = make(map[string]*settlingFile)
		}
		s.files[key] = f
	}
	f.used = now
	s.mu.Unlock()

	left := time.NewTimer(max(time.Until(f.deadline), 0))
	defer left.Stop()
	select {
	case f.turn <- struct{}{}:
	default:
		select {
		case f.turn <- struct{}{}:
		case <-left.C:
			return errFileReplaced
		}
	}
	defer func() { <-f.turn }()
	for first := true; ; first = false {
		remain := time.Until(f.deadline)
		if first && remain <= 0 && time.Since(f.tried) < replacedPoll {
			return errFileReplaced // another request has just asked
		}
		done := try(min(max(remain, replacedPoll), fuseStatTimeout()))
		f.tried = time.Now()
		if done || time.Since(f.started) > settleGiveUp {
			s.mu.Lock()
			if s.files[key] == f {
				delete(s.files, key)
			}
			s.mu.Unlock()
			if !done {
				return os.ErrNotExist
			}
			return nil
		}
		if time.Until(f.deadline) < replacedPoll {
			return errFileReplaced
		}
		time.Sleep(replacedPoll)
	}
}

// awaitFile resolves the handle of a file or folder the mirror has no row for.
// nil and no error: the volume does not have it either.
func (h *JuiceMountHandler) awaitFile(handle uint64) (e *metadata.Entry, err error) {
	inode := h.fileOf(handle)
	if syntheticInode(inode) || h.redisClient.Load() == nil {
		return nil, nil
	}
	err = h.settling.settle(settleKey(inode, ""), func(wait time.Duration) bool {
		if e = h.rowOfHandle(handle, inode); e != nil {
			return true
		}
		return h.volumeHas(inode, "", wait) != fileThere
	})
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return e, err
}

// followFile returns the row that the handle of inode means. e is what the mirror
// has for it, and can be the file that took its name. When the handle's own
// regular non-sidecar file is gone, another file took the name, so the handle is
// stale (NFS3ERR_STALE). When a teammate renamed the file and saved a new one
// under the old name, the handle belongs to the renamed file and follows it.
// Directories, Finder "._" sidecars, the handle of a save of this Mac
// (saved_names.go), and this Mac's own next version of the file
// (metadata/file_identity.go) stay valid.
func (h *JuiceMountHandler) followFile(handle uint64, e *metadata.Entry, kind metadata.WaitKind) (*metadata.Entry, error) {
	rc := h.redisClient.Load()
	inode := h.fileOf(handle)
	if h.store.SameFile(e.Inode, handle) || h.store.SavedOver(handle, e.Path) || h.store.SavedOver(inode, e.Path) {
		return e, nil
	}
	if syntheticInode(inode) {
		return e, nil
	}
	// Writes and attribute changes already enforce handle identity inside their
	// serialized turn (writeTurns / checkHandle) so an interleaved stale-handle
	// WRITE still breaks coalescing across adjacent valid WRITEs. Reads and
	// attribute lookups have no checkHandle gate and must fail STALE here.
	changes := kind == metadata.WaitWrite || kind == metadata.WaitChange
	replacedRegular := !changes && !e.IsDir && !isSidecarName(path.Base(e.Path))
	if h.goneInodes.has(inode) {
		if replacedRegular {
			return nil, &nfslib.NFSStatusError{NFSStatus: nfslib.NFSStatusStale}
		}
		return e, nil
	}
	if rc == nil || pin.IsOffline() {
		if replacedRegular && !syntheticInode(h.fileOf(e.Inode)) {
			return nil, &nfslib.NFSStatusError{NFSStatus: nfslib.NFSStatusStale}
		}
		return e, nil
	}
	// A change and a read keep separate settle timers so intervening reads do
	// not reset a write's settleGiveUp bound.
	key := settleKey(inode, "")
	if changes {
		key = "\x00" + key
	}
	gone := false
	err := h.settling.settle(key, func(wait time.Duration) bool {
		if at := h.rowOfHandle(handle, inode); at != nil && at.Inode == inode {
			e = at
			return true
		}
		if h.goneInodes.has(inode) {
			gone = true
			return true
		}
		if changes {
			// What is left of the wait can be shorter than one round trip to a
			// far server. macOS sends the tries seconds apart.
			wait = max(wait, fuseStatTimeout())
		}
		ctx, cancel := context.WithTimeout(context.Background(), wait)
		defer cancel()
		there, parent, err := rc.OnVolume(ctx, inode)
		if err != nil {
			if replacedRegular {
				if h.endedInodes.has(inode) {
					gone = true
					return true
				}
				return false
			}
			return !changes || h.endedInodes.has(inode)
		}
		if !there {
			h.goneInodes.add(inode) // the volume does not use a number twice
			gone = true
			return true
		}
		rc.RereadFile(ctx, inode, parent, e.Path)
		return false
	})
	if errors.Is(err, os.ErrNotExist) { // the volume has it, and this mirror never gets it
		return nil, &nfslib.NFSStatusError{NFSStatus: nfslib.NFSStatusStale, WrappedErr: err}
	} else if err != nil {
		return nil, err
	}
	if gone && replacedRegular {
		return nil, &nfslib.NFSStatusError{NFSStatus: nfslib.NFSStatusStale}
	}
	return e, nil
}

// staleReadError reports whether a read through handleIno cannot be served from
// targetIno at rel because another non-sidecar file took the name. If the
// handle's original file still exists elsewhere on the volume (a peer rename),
// or Redis cannot currently answer for a file this client did not end, it
// returns errFileReplaced (JUKEBOX) so the client retries; otherwise it returns
// NFS3ERR_STALE.
func (h *JuiceMountHandler) staleReadError(handleIno, targetIno uint64, rel string) error {
	if handleIno == 0 || targetIno == 0 {
		return nil
	}
	inode := h.fileOf(handleIno)
	if syntheticInode(inode) || syntheticInode(h.fileOf(targetIno)) {
		return nil
	}
	if isSidecarName(path.Base(rel)) {
		return nil
	}
	if h.store.SameFile(handleIno, targetIno) || h.store.SavedOver(handleIno, rel) || h.store.SavedOver(inode, rel) {
		return nil
	}
	if !pin.IsOffline() && !h.goneInodes.has(inode) {
		if rc := h.redisClient.Load(); rc != nil {
			ctx, cancel := context.WithTimeout(context.Background(), fuseStatTimeout())
			defer cancel()
			there, parent, err := rc.OnVolume(ctx, inode)
			if err != nil {
				if !h.endedInodes.has(inode) {
					return errFileReplaced
				}
			} else if there {
				rc.RereadFile(ctx, inode, parent, rel)
				return errFileReplaced
			} else {
				h.goneInodes.add(inode)
			}
		}
	}
	return &nfslib.NFSStatusError{NFSStatus: nfslib.NFSStatusStale}
}

// inodeSet remembers some inodes, not for ever.
type inodeSet struct {
	mu sync.Mutex
	m  map[uint64]struct{}
}

func (s *inodeSet) has(inode uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.m[inode]
	return ok
}

func (s *inodeSet) add(inode uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m == nil || len(s.m) >= 4096 {
		s.m = map[uint64]struct{}{}
	}
	s.m[inode] = struct{}{}
}

// replacementOf returns the attributes of the file that took name, the time the
// direct server query began (zero when the attributes came from the FUSE kernel
// cache, which must NEVER advance HeardUntil), or false when it is the mount
// that is behind, or nobody can tell.
func (h *JuiceMountHandler) replacementOf(row *metadata.Entry, name string, cause error, wait time.Duration) (EngineAttr, time.Time, bool) {
	var attr EngineAttr
	var asked time.Time
	var replaced *replacedNodeError
	if errors.As(cause, &replaced) {
		// replacedNodeError comes from FUSEEngine.OpenRead (kernel fstat with
		// --attr-cache 10s), so asked stays zero and HeardUntil is not stamped.
		attr = replaced.attr
	} else {
		me := h.metaRoute()
		t := time.Now()
		if fi, ok := h.lstatWith(me, metrics.FUSESrcForeground, name, wait); ok && fi != nil {
			attr = EngineAttr{Ino: statInode(fi), Mode: fi.Mode(), Size: fi.Size(), Mtime: fi.ModTime(), Ctime: fileInfoCtime(fi)}
			if me != nil {
				asked = t
			}
		}
	}
	if attr.Ino == 0 || attr.Ino == row.Inode || !attr.Mode.IsRegular() {
		return EngineAttr{}, time.Time{}, false
	}
	if inode, ok := h.inodeInRedis(name); ok {
		return attr, asked, inode == attr.Ino
	}
	// No answer from Redis: a file this mirror saw leave the name is no news.
	return attr, asked, !h.store.InodeLeft(attr.Ino, name)
}

// inodeInRedis returns the inode the volume has at name, 0 for none, or false
// when Redis did not say. The mount can still show a former one.
func (h *JuiceMountHandler) inodeInRedis(name string) (uint64, bool) {
	rc := h.redisClient.Load()
	if rc == nil {
		return 0, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), fuseStatTimeout())
	defer cancel()
	inodes, err := rc.ChildInodes(ctx, path.Dir(name), path.Base(name))
	if err != nil {
		return 0, false
	}
	return inodes[0], true
}

// formerNames returns the entries of folder dir that only a mount that is
// behind still shows: a teammate moved or deleted them, and putting them in the
// mirror would take the file's row away from its present name. Redis is asked
// only about inodes this mirror has seen leave the name.
func (h *JuiceMountHandler) formerNames(dir string, entries ...*metadata.Entry) map[*metadata.Entry]bool {
	var asked []*metadata.Entry
	for _, e := range entries {
		if e != nil && h.store.HeldElsewhere(e.Inode, e.Path) {
			asked = append(asked, e)
		}
	}
	return h.formerOf(dir, asked)
}

func (h *JuiceMountHandler) formerOf(dir string, asked []*metadata.Entry) map[*metadata.Entry]bool {
	rc := h.redisClient.Load()
	if rc == nil || len(asked) == 0 {
		return nil
	}
	var names []string
	for _, e := range asked {
		names = append(names, e.Name)
	}
	ctx, cancel := context.WithTimeout(context.Background(), fuseStatTimeout())
	defer cancel()
	former := make(map[*metadata.Entry]bool)
	inodes, err := rc.ChildInodes(ctx, dir, names...)
	if errors.Is(err, metadata.ErrNoFolder) {
		for _, e := range asked { // the folder itself moved away
			former[e] = true
		}
		return former
	}
	if err != nil {
		return nil
	}
	for i, e := range asked {
		if inodes[i] != e.Inode {
			former[e] = true
		}
	}
	if len(former) < len(asked) {
		rc.RereadFolder(dir) // it is here now: this read drops what stayed at the old name
	}
	return former
}

// volumeEntry is entryOf for a name the mirror does not have, or nil when the
// file is not there any more.
func (h *JuiceMountHandler) volumeEntry(name string, fi os.FileInfo) *metadata.Entry {
	e := entryOf(name, fi)
	links := linksOf(fi)
	// Another link can hold a temporary inode: then the inode tells nothing.
	if (links > 1 && !e.IsDir && h.formerOf(path.Dir(name), []*metadata.Entry{e})[e]) || h.formerNames(path.Dir(name), e)[e] {
		return nil
	}
	h.store.YieldInode(e, links)
	return e
}

// adoptReplacement publishes the new file's row, unless this client is changing
// the name itself or the row moved on since.
func (h *JuiceMountHandler) adoptReplacement(row *metadata.Entry, name string, attr EngineAttr, asked time.Time) error {
	if spool := h.spool.Load(); row.LocalOnly || h.store.ForegroundOwned(name) || (spool != nil && spool.HasPending(name)) {
		return errors.New("a local change of it is unfinished")
	}
	e := metadata.MakeEntry(name, false, attr.Size, attr.Mtime, attr.Ino)
	e.MtimeNsecKnown = true
	e.Ctime = attr.Ctime
	h.store.YieldInode(e, 1)
	h.store.NotifyContentInvalidated(name, false)
	var applied bool
	var err error
	if row.Version.IsZero() {
		applied, err = h.store.InsertFromFeed(e)
	} else {
		_, err = h.store.PublishExpected(row.Version, e)
		applied = err == nil
	}
	if err != nil && !errors.Is(err, metadata.ErrMirrorConflict) { // a conflict: someone else refreshed it
		return err
	}
	if err == nil && applied && !asked.IsZero() && !metadata.StreamPartialName(e.Name) {
		h.store.NoteFileHeard(e.Inode, asked)
	}
	h.store.NotifyPathInvalidated(name, false)
	h.store.NoteDirectoryChanged(path.Dir(name))
	jmlog.Info("read: another client replaced the file; its row is refreshed",
		"path", name, "old_inode", row.Inode, "inode", attr.Ino, "size", attr.Size)
	return nil
}

func statInode(fi os.FileInfo) uint64 {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		return st.Ino
	}
	return 0
}

func linksOf(fi os.FileInfo) uint64 {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		return uint64(st.Nlink)
	}
	return 1
}

// entryOf is the mirror row of a file the volume was asked about. Every stat
// and listing answers with the row, never with the volume's own FileInfo: that
// one carries the server's owner and link count, and macOS refuses a "._"
// companion whose owner differs from its file's.
func entryOf(name string, fi os.FileInfo) *metadata.Entry {
	inode := statInode(fi)
	if inode == 0 {
		inode = metadata.NewSyntheticInode()
	}
	e := metadata.MakeEntry(name, fi.IsDir(), fi.Size(), fi.ModTime(), inode)
	e.Ctime = fileInfoCtime(fi)
	e.Mode = fi.Mode() // an executable stays one
	return e
}

// successorFile is the read handle that replaces f once its file was replaced
// under it. Later reads of f go there.
func (f *cachedFile) successorFile(cause error) (*cachedFile, error) {
	f.successorMu.Lock()
	defer f.successorMu.Unlock()
	if s := f.successor.Load(); s != nil {
		return s, nil
	}
	if f.isSuccessor || f.handler == nil {
		return nil, errFileReplaced // twice within one READ: the client retries
	}
	name := strings.TrimPrefix(f.name, "/")
	row, lease, err := f.handler.reopenReplaced(f.inode, name, cause)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if f.handler.dropGhostSidecar(name) {
				return nil, fmt.Errorf("%q: %w", name, fs.ErrNotExist) // macOS does without tags
			}
			err = errFileReplaced // the retry's lookup reports it gone
		}
		return nil, err
	}
	defer lease.Release()
	if err := f.handler.staleReadError(f.handleIno, row.Inode, row.Path); err != nil {
		return nil, err
	}
	opened, err := (&juiceFS{handler: f.handler, file: f.handleIno}).OpenFile(row.Path, os.O_RDONLY, 0)
	if err != nil {
		var statusErr *nfslib.NFSStatusError
		if errors.As(err, &statusErr) {
			return nil, statusErr
		}
		return nil, fmt.Errorf("%w: %v", errFileReplaced, err)
	}
	s, ok := opened.(*cachedFile)
	if !ok {
		_ = opened.Close()
		return nil, errFileReplaced
	}
	s.leavePlace, s.farArrived = f.leavePlace, f.farArrived // the same READ
	s.arrived = f.arrived
	s.isSuccessor = true
	f.successor.Store(s)
	return s, nil
}
