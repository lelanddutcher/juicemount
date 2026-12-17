package nfs

import (
	"context"

	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// pathOnlyEngine opens by path alone. Scheduling tests feed invented inodes,
// and FUSEEngine refuses (ESTALE) an inode the file does not have; the
// handler's readahead passes the mirror inode, which the file has.
type pathOnlyEngine struct{ *FUSEEngine }

func (e pathOnlyEngine) OpenRead(ctx context.Context, ref NodeRef) (ReadHandle, EngineAttr, error) {
	ref.Ino = 0
	return e.FUSEEngine.OpenRead(ctx, ref)
}

// newReadaheadForTest is NewReadaheadManager over the files under root, read
// by path. The manager owns its pool and stops it.
func newReadaheadForTest(root string, profile *netprofile.Profile) *ReadaheadManager {
	rm := NewReadaheadManager(root, nil, profile)
	rm.reads, rm.ownsReads = newReadHandlePool(pathOnlyEngine{NewFUSEEngine(root)}, 0, 0), true
	return rm
}
