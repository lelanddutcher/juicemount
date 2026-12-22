package nfs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/metrics"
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

// reopenReplaced settles a read open of name that answered ESTALE, and returns
// the file's current row with a lease on it.
func (h *JuiceMountHandler) reopenReplaced(name string, cause error) (*metadata.Entry, *readHandleLease, error) {
	for deadline := time.Now().Add(replacedWait); ; {
		row := h.store.LookupByPath(name)
		if row == nil {
			return nil, nil, os.ErrNotExist
		}
		if attr, ok := h.replacementOf(row, name, cause); ok {
			if err := h.adoptReplacement(row, name, attr); err != nil {
				return nil, nil, fmt.Errorf("%w: %v", errFileReplaced, err)
			}
		} else {
			time.Sleep(replacedPoll)
		}
		if row = h.store.LookupByPath(name); row == nil {
			return nil, nil, os.ErrNotExist
		}
		lease, err := openReadLease(h.reads, readRefOf(row.Inode, name), path.Join(h.fusePath, name))
		if err == nil || !errors.Is(err, syscall.ESTALE) {
			return row, lease, err
		}
		if time.Now().After(deadline) {
			return nil, nil, errFileReplaced
		}
		cause = err
	}
}

// replacementOf returns the attributes of the file that took name, or false
// when it is the mount that is behind, or nobody can tell.
func (h *JuiceMountHandler) replacementOf(row *metadata.Entry, name string, cause error) (EngineAttr, bool) {
	var attr EngineAttr
	var replaced *replacedNodeError
	if errors.As(cause, &replaced) {
		attr = replaced.attr
	} else if fi, ok := h.lstatRel(metrics.FUSESrcForeground, name, fuseStatTimeout()); ok && fi != nil {
		attr = EngineAttr{Ino: statInode(fi), Mode: fi.Mode(), Size: fi.Size(), Mtime: fi.ModTime()}
	}
	if attr.Ino == 0 || attr.Ino == row.Inode || !attr.Mode.IsRegular() {
		return EngineAttr{}, false
	}
	if inode, ok := h.inodeInRedis(name); ok {
		return attr, inode == attr.Ino
	}
	// No answer from Redis: a file this mirror saw leave the name is no news.
	return attr, !h.store.InodeLeft(attr.Ino, name)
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
	rc := h.redisClient.Load()
	if rc == nil {
		return nil
	}
	var asked []*metadata.Entry
	var names []string
	for _, e := range entries {
		if e != nil && h.store.HeldElsewhere(e.Inode, e.Path) {
			asked, names = append(asked, e), append(names, e.Name)
		}
	}
	if len(asked) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), fuseStatTimeout())
	defer cancel()
	inodes, err := rc.ChildInodes(ctx, dir, names...)
	if err != nil {
		return nil
	}
	former := make(map[*metadata.Entry]bool)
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
	if h.formerNames(path.Dir(name), e)[e] {
		return nil
	}
	return e
}

// adoptReplacement publishes the new file's row, unless this client is changing
// the name itself or the row moved on since.
func (h *JuiceMountHandler) adoptReplacement(row *metadata.Entry, name string, attr EngineAttr) error {
	if spool := h.spool.Load(); row.LocalOnly || h.store.ForegroundOwned(name) || (spool != nil && spool.HasPending(name)) {
		return errors.New("a local change of it is unfinished")
	}
	e := metadata.MakeEntry(name, false, attr.Size, attr.Mtime, attr.Ino)
	e.MtimeNsecKnown = true
	h.store.NotifyContentInvalidated(name, false)
	var err error
	if row.Version.IsZero() {
		_, err = h.store.InsertFromFeed(e)
	} else {
		_, err = h.store.PublishExpected(row.Version, e)
	}
	if err != nil && !errors.Is(err, metadata.ErrMirrorConflict) { // a conflict: someone else refreshed it
		return err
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
	if fi.Mode()&fs.ModeSymlink != 0 {
		e.Mode = (e.Mode &^ fs.ModeType) | fs.ModeSymlink
	}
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
	_, lease, err := f.handler.reopenReplaced(name, cause)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			err = errFileReplaced // the retry's lookup reports it gone
		}
		return nil, err
	}
	defer lease.Release()
	opened, err := (&juiceFS{handler: f.handler}).OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errFileReplaced, err)
	}
	s, ok := opened.(*cachedFile)
	if !ok {
		_ = opened.Close()
		return nil, errFileReplaced
	}
	s.isSuccessor = true
	f.successor.Store(s)
	return s, nil
}
