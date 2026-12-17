package nfs

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"syscall"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

// Engine-direct step 5 (Issue #120): the handler's namespace and attribute
// mutations (rename, remove, mkdir -p, symlink, chmod), and the drainer's
// folder and deferred-link creation, run over WriteEngine when the engine
// speaks write RPC, and over the hidden FUSE mount otherwise, unchanged.
//
// Every name is bound live: a parent is walked from the root inode with
// metaResolve, never taken from the mirror (its inodes may be stale). A routed
// mutation is never replayed here; WriteEngine decides what a door that went
// away may fall back to.
//
// Not routed yet, so a handler on a mount-less engine must not take them:
// file creation and write opens (the FDPool and cachedFile paths) and the
// drainer's data publish (drainer_publish.go, spool_streamer.go).

// writeRoute is the (MetaEngine, WriteEngine) pair the mutations use now; both
// nil keeps the FUSE path. A caller captures it once per operation and uses
// the pair it got, so a gate it skipped for the engine is never followed by a
// second look that could land on the mount.
func (h *JuiceMountHandler) writeRoute() (MetaEngine, WriteEngine) {
	me := h.metaRoute()
	if me == nil || !h.engine.Caps().SupportsWriteRPC {
		return nil, nil
	}
	if we, ok := h.engine.(WriteEngine); ok {
		return me, we
	}
	return nil, nil
}

func writeCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), mutationOpTimeout())
}

// writeParent resolves the directory holding rel (symlinks followed) and the
// name of rel in it.
func (h *JuiceMountHandler) writeParent(ctx context.Context, me MetaEngine, rel string) (NodeRef, string, error) {
	dir, base := path.Split(path.Clean("/" + rel))
	if !validWriteName(base) {
		return NodeRef{}, "", syscall.EINVAL
	}
	a, ref, err := h.metaResolve(ctx, me, dir, true)
	if err == nil && !a.Mode.IsDir() {
		err = syscall.ENOTDIR
	}
	return ref, base, err
}

// fsRename is os.Rename of two volume paths.
func (h *JuiceMountHandler) fsRename(oldrel, newrel string) error {
	me, we := h.writeRoute()
	if we == nil {
		return os.Rename(path.Join(h.fusePath, oldrel), path.Join(h.fusePath, newrel))
	}
	ctx, cancel := writeCtx()
	defer cancel()
	op, ob, err := h.writeParent(ctx, me, oldrel)
	if err != nil {
		return err
	}
	np, nb, err := h.writeParent(ctx, me, newrel)
	if err != nil {
		return err
	}
	return we.Rename(ctx, op, ob, np, nb, 0)
}

// fsRemove is os.Remove: a directory by rmdir, anything else by unlink.
func (h *JuiceMountHandler) fsRemove(rel string) error {
	me, we := h.writeRoute()
	if we == nil {
		return os.Remove(path.Join(h.fusePath, rel))
	}
	ctx, cancel := writeCtx()
	defer cancel()
	parent, base, err := h.writeParent(ctx, me, rel)
	if err != nil {
		return err
	}
	a, err := me.Lookup(ctx, parent, base)
	switch {
	case err != nil:
		return err
	case a.Mode.IsDir():
		return we.Rmdir(ctx, parent, base)
	}
	return we.Unlink(ctx, parent, base)
}

// fsMkdirAll is os.MkdirAll of a volume path.
func (h *JuiceMountHandler) fsMkdirAll(rel string, perm os.FileMode) error {
	me, we := h.writeRoute()
	if we == nil {
		return os.MkdirAll(path.Join(h.fusePath, rel), perm)
	}
	return h.engineMkdirAll(me, we, rel, perm)
}

// engineMkdirAll makes each missing folder of rel in turn. A name that is a
// file, or a link to one, is ENOTDIR; a link to a folder is followed.
func (h *JuiceMountHandler) engineMkdirAll(me MetaEngine, we WriteEngine, rel string, perm os.FileMode) error {
	ctx, cancel := writeCtx()
	defer cancel()
	_, cur, err := h.metaResolve(ctx, me, "", true)
	if err != nil {
		return err
	}
	for _, seg := range metaSegments(path.Clean("/" + rel)) {
		a, err := me.Lookup(ctx, cur, seg)
		if errors.Is(err, os.ErrNotExist) {
			if a, err = we.Mkdir(ctx, cur, seg, uint16(perm.Perm())); errors.Is(err, syscall.EEXIST) {
				a, err = me.Lookup(ctx, cur, seg) // a peer made it first
			}
		}
		next := NodeRef{Ino: a.Ino, RelPath: path.Join(cur.RelPath, seg)}
		if err == nil && a.Mode&fs.ModeSymlink != 0 {
			a, next, err = h.metaResolve(ctx, me, next.RelPath, true)
		}
		if err == nil && !a.Mode.IsDir() {
			err = syscall.ENOTDIR
		}
		if err != nil {
			return err
		}
		cur = next
	}
	return nil
}

// fsSymlink is os.Symlink(target, rel).
func (h *JuiceMountHandler) fsSymlink(target, rel string) error {
	me, we := h.writeRoute()
	if we == nil {
		return os.Symlink(target, path.Join(h.fusePath, rel))
	}
	return h.engineSymlink(me, we, target, rel)
}

func (h *JuiceMountHandler) engineSymlink(me MetaEngine, we WriteEngine, target, rel string) error {
	ctx, cancel := writeCtx()
	defer cancel()
	parent, base, err := h.writeParent(ctx, me, rel)
	if err != nil {
		return err
	}
	_, err = we.Symlink(ctx, parent, base, target)
	return err
}

// engineChmod is os.Chmod: a symlink is followed, to its target.
func (h *JuiceMountHandler) engineChmod(me MetaEngine, we WriteEngine, rel string, mode os.FileMode) error {
	ctx, cancel := writeCtx()
	defer cancel()
	_, ref, err := h.metaResolve(ctx, me, rel, true)
	if err != nil {
		return err
	}
	_, err = we.SetAttr(ctx, ref, EngineSetAttr{Set: wire.SetAttrMode, Mode: uint16(mode.Perm())})
	return err
}

// removeProbe is the type of an unmirrored name for REMOVE/RMDIR, on the
// engine only when it takes writes: the other levels keep their mount probe.
func (h *JuiceMountHandler) removeProbe(rel string) (isDir, ok bool, routed bool) {
	me, we := h.writeRoute()
	if we == nil {
		return false, false, false
	}
	fi, err := h.metaStatBounded(me, rel, false, drainBaseProbeTimeout)
	return err == nil && fi.IsDir(), err == nil, true
}

// ---- The drainer ------------------------------------------------------------

// drainRoute is writeRoute as the drainer captured it for one operation.
type drainRoute struct {
	me MetaEngine
	we WriteEngine
}

func (d *Drainer) nsRoute() drainRoute {
	me, we := d.ns.writeRoute() // a nil handler routes nothing
	return drainRoute{me, we}
}

func (d *Drainer) nsLstat(r drainRoute, rel string) (os.FileInfo, error) {
	if r.we == nil {
		return os.Lstat(filepath.Join(d.fuseRoot, rel))
	}
	return d.ns.metaStatBounded(r.me, rel, false, fuseStatTimeout())
}

func (d *Drainer) nsMkdir(r drainRoute, rel string, perm os.FileMode) error {
	if r.we == nil {
		return os.Mkdir(filepath.Join(d.fuseRoot, rel), perm)
	}
	ctx, cancel := writeCtx()
	defer cancel()
	parent, base, err := d.ns.writeParent(ctx, r.me, rel)
	if err == nil {
		_, err = r.we.Mkdir(ctx, parent, base, uint16(perm.Perm()))
	}
	return err
}

func (d *Drainer) nsMkdirAll(r drainRoute, rel string, perm os.FileMode) error {
	if r.we == nil {
		return os.MkdirAll(filepath.Join(d.fuseRoot, rel), perm)
	}
	return d.ns.engineMkdirAll(r.me, r.we, rel, perm)
}

func (d *Drainer) nsSymlink(r drainRoute, target, rel string) error {
	if r.we == nil {
		return os.Symlink(target, filepath.Join(d.fuseRoot, rel))
	}
	return d.ns.engineSymlink(r.me, r.we, target, rel)
}

func (d *Drainer) nsReadlink(r drainRoute, rel string) (string, error) {
	if r.we == nil {
		return os.Readlink(filepath.Join(d.fuseRoot, rel))
	}
	ctx, cancel := writeCtx()
	defer cancel()
	a, ref, err := d.ns.metaResolve(ctx, r.me, rel, false)
	if err == nil && a.Mode&fs.ModeSymlink == 0 {
		err = syscall.EINVAL
	}
	if err != nil {
		return "", err
	}
	return r.me.Readlink(ctx, ref)
}
