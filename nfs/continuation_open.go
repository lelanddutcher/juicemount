package nfs

import (
	"os"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/lelanddutcher/juicemount/metadata"
)

// continuationFS binds an ordinary NFS WRITE's pathname to its resolved
// durable handle and original spool cohort before it may queue.
type continuationFS struct {
	*juiceFS
	spool       *SpoolStore
	entry       *SpoolEntry
	rowID       int64
	path        string
	incarnation string
	inode       uint64
}

func (h *JuiceMountHandler) continuationFS(inode uint64, e *metadata.Entry) billy.Filesystem {
	base := h.fileFS(inode, e)
	if e == nil || e.IsDir || !h.store.SameFile(e.Inode, inode) || e.Version.Revision <= 0 || e.Version.Incarnation == "" || e.Version.Path != e.Path {
		return base
	}
	base.file = inode
	// The handle can have a former number of the file (metadata/file_identity.go).
	// The save has the row's.
	inode = e.Inode
	spool := h.spool.Load()
	if spool == nil {
		return base
	}
	entry, ok := spool.LookupActive(e.Path)
	if !ok || entry.Inode() != inode || !entry.writing.Load() {
		return base
	}
	rowID := entry.cohortID.Load()
	if rowID <= 0 {
		return base
	}
	return &continuationFS{juiceFS: base, spool: spool, entry: entry, rowID: rowID, path: e.Path, incarnation: e.Version.Incarnation, inode: inode}
}

func (fs *continuationFS) OpenFile(name string, flag int, perm os.FileMode) (billy.File, error) {
	// The save was closed when this WRITE came, or since, and goes on with another number
	// (take_back.go): the binding is an old one.
	if flag != os.O_RDWR || fs.hasTurn || fs.entry.cohortID.Load() != fs.rowID || cleanNamespaceName(name) != cleanNamespaceName(fs.path) {
		return fs.juiceFS.OpenFile(name, flag, perm)
	}
	deadline := time.Now().Add(mutationOpTimeout())
	release, err := fs.handler.continuations.acquire(fs.path, deadline, func() {
		if fs.handler.namespace.phase != nil {
			fs.handler.namespace.phase("continuation-queued", fs.path)
		}
	})
	if err != nil {
		fs.noteWait(err)
		fs.holdForLate(fs.path, err)
		return nil, err
	}
	defer release()
	return fs.juiceFS.openFileBound(fs.path, flag, perm, fs, deadline)
}

// lineUp orders the opens of a save whose WRITEs have no binding, because it was closed
// when they came: up to 128 at once, and each open owns the name for a moment. Those
// behind would be told to come again, and macOS waits 4 s before it does. nil: no need to.
func (jfs *juiceFS) lineUp(filename string, flag int) (release func(), err error) {
	spool := jfs.handler.spool.Load()
	if flag != os.O_RDWR || spool == nil {
		return nil, nil
	}
	name := cleanNamespaceName(filename)
	if _, saved := spool.LookupActive(name); !saved {
		return nil, nil
	}
	release, err = jfs.handler.continuations.acquire(name, time.Now().Add(turnOpenWait), nil)
	if err != nil {
		jfs.noteWait(err)
		jfs.holdForLate(name, err)
	}
	return release, err
}
