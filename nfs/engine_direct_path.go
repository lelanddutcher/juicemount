package nfs

import (
	"context"
	"errors"
	"io/fs"
	"path"
	"syscall"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

// ONE ROUND TRIP FOR A PATH (juicefs patch 0046).
//
// Without a mount the app resolved a path by asking the helper for one name
// after the other: ten round trips for a folder eight levels deep, twice for a
// rename, and each one waits for the one before. On a link with 200 ms that
// was 4 s before the rename itself began.
//
// The helper can now have the metadata server walk the whole path
// (ResolvePath): one round trip. Every name is still bound on the server at
// that moment; nothing comes from a list on this Mac. What the helper cannot
// do that way stays with the walk by single lookups (errWalk): a symbolic link
// on the way, a helper without the request, a folder that only an access list
// opens.

// pathClient is a helper client that resolves a whole path at once.
type pathClient interface {
	SupportsResolve() bool
	Resolve(ctx context.Context, parent uint64, path string) (wire.Attr, error)
}

// guessClient is a helper client whose rename takes the caller's guess of the
// two inodes (see WriteEngine's renameGuesser).
type guessClient interface {
	RenameGuessed(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32, src, dst uint64, dstDir bool) error
}

// pathResolver is an engine that resolves a path in one round trip.
type pathResolver interface {
	ResolvePath(ctx context.Context, rel string) (EngineMetaAttr, error)
}

// renameGuesser is a WriteEngine whose rename can read everything it needs in
// one round trip when the caller says which file it has at the old name (src)
// and at the new name (dst; 0: none). The metadata server still decides: a
// wrong guess only costs the round trips it would have saved.
type renameGuesser interface {
	RenameGuessed(ctx context.Context, parent NodeRef, name string, newParent NodeRef, newName string, flags uint32, src, dst uint64, dstDir bool) error
}

var (
	_ pathResolver  = (*DirectEngine)(nil)
	_ renameGuesser = (*DirectEngine)(nil)
)

// errWalk: this path is not resolved in one round trip; walk it.
var errWalk = errors.New("the path is resolved name by name")

// ResolvePath returns the node at rel (no "." or ".." in it, not the root), as
// the metadata server has it now. The last name is not followed when it is a
// symbolic link.
func (e *DirectEngine) ResolvePath(ctx context.Context, rel string) (EngineMetaAttr, error) {
	return readWhenFree(ctx, func() (EngineMetaAttr, error) { return e.resolvePath(ctx, rel) })
}

func (e *DirectEngine) resolvePath(ctx context.Context, rel string) (EngineMetaAttr, error) {
	if err := liveWrite(&e.closed, ctx); err != nil {
		return EngineMetaAttr{}, err
	}
	// Said as every other call says it: a write in place waits for the next helper.
	cl, err := e.client()
	if err != nil {
		return EngineMetaAttr{}, err
	}
	pc, ok := cl.(pathClient)
	if !ok || !pc.SupportsResolve() {
		return EngineMetaAttr{}, errWalk
	}
	a, err := pc.Resolve(ctx, directRootInode, rel)
	err = e.heard(writeErr(ctx, err)) // an answer, a good one too, ends an absence
	switch {
	case errors.Is(err, syscall.ENOTSUP), errors.Is(err, syscall.ENOSYS):
		return EngineMetaAttr{}, errWalk
	case err != nil:
		return EngineMetaAttr{}, err
	case a.Inode == 0:
		return EngineMetaAttr{}, errWalk
	}
	return wireAttrToEngineMetaAttr(a), nil
}

// RenameGuessed is Rename with a guess of the two inodes.
func (e *DirectEngine) RenameGuessed(ctx context.Context, parent NodeRef, name string, newParent NodeRef, newName string, flags uint32, src, dst uint64, dstDir bool) error {
	return e.directDone(ctx, []NodeRef{parent, newParent}, badRenameFlags(flags), []string{name, newName}, func(cl hybridClient, inos []uint64) error {
		if gc, ok := cl.(guessClient); ok && src != 0 && !syntheticInode(src) && !syntheticInode(dst) {
			return gc.RenameGuessed(ctx, inos[0], name, inos[1], newName, flags, src, dst, dstDir)
		}
		return cl.Rename(ctx, inos[0], name, inos[1], newName, flags)
	})
}

// metaResolveOnce is metaResolve in one round trip. done is false when the
// path must be walked name by name.
func (h *JuiceMountHandler) metaResolveOnce(ctx context.Context, me MetaEngine, rel string, followFinal bool) (a EngineMetaAttr, ref NodeRef, done bool, err error) {
	pr, ok := me.(pathResolver)
	if !ok {
		return a, ref, false, nil
	}
	segs := metaSegments(path.Clean("/" + rel))
	if len(segs) == 0 {
		return a, ref, false, nil // the root costs the walk one question too
	}
	for _, s := range segs {
		if s == ".." {
			return a, ref, false, nil
		}
	}
	clean := path.Join(segs...)
	a, err = pr.ResolvePath(ctx, clean)
	switch {
	case errors.Is(err, errWalk):
		return EngineMetaAttr{}, NodeRef{}, false, nil
	case err != nil:
		return EngineMetaAttr{}, NodeRef{}, true, err
	case a.Mode&fs.ModeSymlink != 0 && followFinal:
		return EngineMetaAttr{}, NodeRef{}, false, nil
	}
	return a, NodeRef{Ino: a.Ino, RelPath: clean}, true, nil
}
