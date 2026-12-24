package nfs

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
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
// File creation and write opens that are not spooled (the FDPool and writeFile
// paths) are not routed: a handler on a mount-less engine (mountless) fails
// them closed with EIO, as it does the offline replacement publish. The spool
// takes the bytes, and the drainer publishes them over the engine.

// writeRoute is the (MetaEngine, WriteEngine) pair the mutations use now; both
// nil keeps the FUSE path. A caller captures it once per operation and uses
// the pair it got, so a gate it skipped for the engine is never followed by a
// second look that could land on the mount.
func (h *JuiceMountHandler) writeRoute() (MetaEngine, WriteEngine) {
	me := h.metaRoute()
	if me == nil {
		return nil, nil
	}
	we, ok := h.engine.(WriteEngine)
	if !ok {
		return nil, nil
	}
	caps := h.engine.Caps()
	if caps.SupportsWriteRPC {
		return me, we
	}
	switch h.engine.(type) {
	case *FUSEEngine, *HybridEngine:
		return nil, nil
	}
	if !caps.UsesFUSE {
		return me, we
	}
	return nil, nil
}

// mountless reports a handler on the standalone DirectEngine. It has no FUSE
// mount, so no path may be opened under fusePath (or, with that empty, under
// the working directory).
func (h *JuiceMountHandler) mountless() bool {
	if h == nil {
		return false
	}
	_, ok := h.engine.(*DirectEngine)
	return ok
}

// writeCtx bounds a drainer call.
func writeCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), mutationOpTimeout())
}

// retainedWriteTimeout bounds a foreground mutation. runNamespaceOperation
// answers its RPC at mutationOpTimeout but keeps the worker, so the engine
// call must outlive that deadline or the worker is cut as JUKEBOX goes out and
// can neither finish nor record the late completion a resend is answered from.
var retainedWriteTimeout = func() time.Duration { return max(4*mutationOpTimeout(), time.Minute) }

func foregroundCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), retainedWriteTimeout())
}

// foregroundErr turns an ended deadline into the retryable answer (JUKEBOX): any
// other error is the volume's and stays as it is.
func foregroundErr(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errFUSETimeout
	}
	return err
}

// writeRel is rel as a mutation names it: no "." or ".." segment (what they
// name is the filesystem's to say, not a lexical clean-up's), and a trailing
// "/" only for a folder to make (dir). "" is the root.
func writeRel(rel string, dir bool) (string, error) {
	if strings.ContainsRune(rel, 0) {
		return "", syscall.EINVAL
	}
	if rel == "/" {
		return "", nil
	}
	if strings.HasSuffix(rel, "/") && !dir {
		return "", syscall.EINVAL
	}
	for _, seg := range strings.Split(rel, "/") {
		if seg == "." || seg == ".." {
			return "", syscall.EINVAL
		}
	}
	if dir {
		rel = strings.TrimRight(rel, "/")
	}
	rel = strings.TrimPrefix(rel, "/")
	return rel, nil
}

// writeParent resolves the directory holding rel (symlinks followed) and the
// name of rel in it.
func (h *JuiceMountHandler) writeParent(ctx context.Context, me MetaEngine, rel string) (NodeRef, string, error) {
	rel, err := writeRel(rel, false)
	if err != nil {
		return NodeRef{}, "", err
	}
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
	return h.fsRenameGuessed(oldrel, newrel, renameGuess{})
}

// renameGuess is the file that the mirror has at the old name of a rename
// (src; 0: no guess) and at the new name (dst; 0: none).
type renameGuess struct {
	src, dst uint64
	dstDir   bool
}

// fsRenameGuessed is fsRename with the mirror's guess of the two files. Only
// the engine without a mount uses it; a wrong guess costs round trips there,
// and nothing else (engine_direct_path.go).
func (h *JuiceMountHandler) fsRenameGuessed(oldrel, newrel string, g renameGuess) error {
	me, we := h.writeRoute()
	if we == nil {
		return os.Rename(path.Join(h.fusePath, oldrel), path.Join(h.fusePath, newrel))
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	op, ob, np, nb, err := h.writeParents(ctx, me, oldrel, newrel)
	if err != nil {
		return foregroundErr(err)
	}
	if gr, ok := we.(renameGuesser); ok && g.src != 0 {
		return foregroundErr(gr.RenameGuessed(ctx, op, ob, np, nb, 0, g.src, g.dst, g.dstDir))
	}
	return foregroundErr(we.Rename(ctx, op, ob, np, nb, 0))
}

// writeParents is writeParent of both ends of a rename. Each folder is a round
// trip to the metadata server at least, so two different folders are resolved
// side by side, and one folder for both names is resolved once. An error of the
// old name's folder comes first, as when they were resolved in turn.
func (h *JuiceMountHandler) writeParents(ctx context.Context, me MetaEngine, oldrel, newrel string) (op NodeRef, ob string, np NodeRef, nb string, err error) {
	if _, ok := me.(pathResolver); !ok {
		if op, ob, err = h.writeParent(ctx, me, oldrel); err == nil {
			np, nb, err = h.writeParent(ctx, me, newrel)
		}
		return op, ob, np, nb, err
	}
	oldDir, _, oldErr := splitWriteRel(oldrel)
	newDir, newBase, newErr := splitWriteRel(newrel)
	if oldErr == nil && newErr == nil && oldDir == newDir {
		if op, ob, err = h.writeParent(ctx, me, oldrel); err == nil {
			np, nb = op, newBase
		}
		return op, ob, np, nb, err
	}
	var nerr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		np, nb, nerr = h.writeParent(ctx, me, newrel)
	}()
	op, ob, err = h.writeParent(ctx, me, oldrel)
	<-done
	if err == nil {
		err = nerr
	}
	return op, ob, np, nb, err
}

// splitWriteRel is the folder and the name of rel as writeParent takes them.
func splitWriteRel(rel string) (dir, base string, err error) {
	if rel, err = writeRel(rel, false); err != nil {
		return "", "", err
	}
	dir, base = path.Split(path.Clean("/" + rel))
	if !validWriteName(base) {
		return "", "", syscall.EINVAL
	}
	return dir, base, nil
}

// fsRemove is os.Remove: a directory by rmdir, anything else by unlink.
func (h *JuiceMountHandler) fsRemove(rel string) error {
	me, we := h.writeRoute()
	if we == nil {
		return os.Remove(path.Join(h.fusePath, rel))
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	parent, base, err := h.writeParent(ctx, me, rel)
	if err != nil {
		return foregroundErr(err)
	}
	a, err := me.Lookup(ctx, parent, base)
	switch {
	case err != nil:
		return foregroundErr(err)
	case a.Mode.IsDir():
		return foregroundErr(we.Rmdir(ctx, parent, base))
	}
	return foregroundErr(we.Unlink(ctx, parent, base))
}

// fsMkdirAll is os.MkdirAll of a volume path.
func (h *JuiceMountHandler) fsMkdirAll(rel string, perm os.FileMode) error {
	me, we := h.writeRoute()
	if we == nil {
		return os.MkdirAll(path.Join(h.fusePath, rel), perm)
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	return foregroundErr(h.engineMkdirAll(ctx, me, we, rel, perm))
}

// engineMkdirAll makes each missing folder of rel in turn. A name that is a
// file, or a link to one, is ENOTDIR; a link to a folder is followed.
func (h *JuiceMountHandler) engineMkdirAll(ctx context.Context, me MetaEngine, we WriteEngine, rel string, perm os.FileMode) error {
	rel, err := writeRel(rel, true)
	if err != nil {
		return err
	}
	_, cur, err := h.metaResolve(ctx, me, "", true)
	if err != nil {
		return err
	}
	for _, seg := range metaSegments(rel) {
		a, err := me.Lookup(ctx, cur, seg)
		if errors.Is(err, os.ErrNotExist) {
			if a, err = we.Mkdir(ctx, cur, seg, uint16(perm.Perm())); errors.Is(err, syscall.EEXIST) {
				a, err = me.Lookup(ctx, cur, seg) // a peer made it first
			}
		}
		next := NodeRef{Ino: a.Ino, RelPath: path.Join(cur.RelPath, seg)}
		if err == nil && a.Mode&fs.ModeSymlink != 0 {
			a, next, err = h.metaResolve(ctx, me, next.RelPath, true)
			if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ELOOP) {
				err = syscall.EEXIST // as os.MkdirAll: a link to nothing is a name that is taken
			}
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
	ctx, cancel := foregroundCtx()
	defer cancel()
	return foregroundErr(h.engineSymlink(ctx, me, we, target, rel))
}

func (h *JuiceMountHandler) engineSymlink(ctx context.Context, me MetaEngine, we WriteEngine, target, rel string) error {
	parent, base, err := h.writeParent(ctx, me, rel)
	if err != nil {
		return err
	}
	_, err = we.Symlink(ctx, parent, base, target)
	return err
}

// engineChmod is os.Chmod: a symlink is followed, to its target.
func (h *JuiceMountHandler) engineChmod(me MetaEngine, we WriteEngine, rel string, mode os.FileMode) error {
	cleanRel, err := writeRel(rel, false)
	if err != nil {
		return err
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	_, ref, err := h.metaResolve(ctx, me, cleanRel, true)
	if err != nil {
		return foregroundErr(err)
	}
	_, err = we.SetAttr(ctx, ref, EngineSetAttr{Set: wire.SetAttrMode, Mode: uint16(mode.Perm())})
	return foregroundErr(err)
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
	me  MetaEngine
	we  WriteEngine
	eng Engine
}

func (r drainRoute) active() bool { return r.me != nil && r.we != nil }

func (r drainRoute) ready() bool {
	return r.active() && r.eng != nil && r.eng.Caps().SupportsWriteRPC
}

func (r drainRoute) canDrain() (bool, string) {
	if r.active() {
		if r.ready() {
			return true, ""
		}
		return false, "engine helper write RPC unavailable"
	}
	return pin.FUSEIdentityState()
}

func (d *Drainer) nsRoute() drainRoute {
	me, we := d.ns.writeRoute() // a nil handler routes nothing
	var eng Engine
	if d.ns != nil {
		eng = d.ns.engine
	}
	return drainRoute{me: me, we: we, eng: eng}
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
	if rel == "." || rel == "" {
		return nil
	}
	ctx, cancel := writeCtx()
	defer cancel()
	return d.ns.engineMkdirAll(ctx, r.me, r.we, rel, perm)
}

func (d *Drainer) nsSymlink(r drainRoute, target, rel string) error {
	if r.we == nil {
		return os.Symlink(target, filepath.Join(d.fuseRoot, rel))
	}
	ctx, cancel := writeCtx()
	defer cancel()
	return d.ns.engineSymlink(ctx, r.me, r.we, target, rel)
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
