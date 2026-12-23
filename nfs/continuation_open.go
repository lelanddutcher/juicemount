package nfs

import (
	"errors"
	"fmt"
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
	base := &juiceFS{handler: h}
	if e == nil || e.IsDir || e.Inode != inode || e.Version.Revision <= 0 || e.Version.Incarnation == "" || e.Version.Path != e.Path {
		return base
	}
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
	if flag != os.O_RDWR || cleanNamespaceName(name) != cleanNamespaceName(fs.path) {
		return fs.juiceFS.OpenFile(name, flag, perm)
	}
	deadline := time.Now().Add(mutationOpTimeout())
	release, err := fs.handler.continuations.acquire(fs.path, deadline, func() {
		if fs.handler.namespace.phase != nil {
			fs.handler.namespace.phase("continuation-queued", fs.path)
		}
	})
	if err != nil {
		return nil, err
	}
	defer release()
	return fs.juiceFS.openFileBound(fs.path, flag, perm, fs, deadline)
}

// refusedWriteLimit bounds how long sendAgain asks for one name.
const refusedWriteLimit = 2 * time.Minute

// sendAgain answers a WRITE or truncate that changed nothing yet. The row of
// its file can change between the call's handle lookup and its turn: a feed
// gives the row the volume's inode, or another call has not saved its row yet.
// As an I/O error that lost the file: Finder's empty new file stayed empty and
// was uploaded as the finished copy. "Try later" makes the Mac send the call
// again, and the next lookup finds the row as it is now. A row that never
// settles gets the error after refusedWriteLimit, so that no save hangs.
func (h *JuiceMountHandler) sendAgain(name string, err error) error {
	if !errors.Is(err, metadata.ErrMirrorConflict) {
		if err == nil {
			h.refusedWrites.Delete(name)
		}
		return err
	}
	now := time.Now()
	first, _ := h.refusedWrites.LoadOrStore(name, now)
	switch since := now.Sub(first.(time.Time)); {
	case since > 2*refusedWriteLimit: // left by an earlier save
		h.refusedWrites.Store(name, now)
	case since > refusedWriteLimit:
		return err
	}
	return fmt.Errorf("%w: %w", errFUSETimeout, err)
}
