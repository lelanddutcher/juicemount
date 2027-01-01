package nfs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"
	"golang.org/x/sys/unix"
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
// A write into a file of the server goes through engine_inplace.go when there is no
// mount (mountless). A new file is made in the spool only, and the drainer publishes
// it over the engine: without a spool, creating one fails with EIO, as does the offline
// replacement publish.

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

// foregroundErr turns an ended deadline into the retryable answer (JUKEBOX), and so a
// helper that is away for a moment: without one nothing was sent (errNotSent), and
// one that went away in the call may have made the change (errFUSETimeout), as a call
// that ran out of time. Past blipParkWindow that is errHelperGone, an EIO. Any other
// error is the volume's and stays as it is.
func foregroundErr(err error) error {
	switch {
	case errors.Is(err, enginehost.ErrCallEnded):
		return errCallEnded
	case errors.Is(err, context.DeadlineExceeded):
		return errFUSETimeout
	case !blipParkEnabled:
	case errors.Is(err, errNoHelper):
		return fmt.Errorf("%w: %w", errNotSent, err)
	case errors.Is(err, errHelperCut):
		return fmt.Errorf("%w: %w", errFUSETimeout, err)
	}
	return err
}

// errCallEnded is an errFUSETimeout of a delete or rename that has no later effect:
// the helper said that its call is over, or the change was never sent.
var errCallEnded = fmt.Errorf("%w: the call has ended", errFUSETimeout)

// errNotSent is an errCallEnded of a look before the change: nothing was sent at all.
// The names need no hold, and the client can try again at once.
var errNotSent = fmt.Errorf("%w before the change", errCallEnded)

// notSent is foregroundErr of a look before the change. A look that says nothing about
// the name (EIO: the server did not answer the helper) is one that ran out of time.
func notSent(err error) error {
	switch {
	case errors.Is(err, errHelperGone):
		return err
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, errFUSETimeout), errors.Is(err, syscall.EIO),
		blipParkEnabled && errors.Is(err, errHelperCut):
		return errNotSent
	}
	return err
}

// whenFree makes a change through the helper, and again while the helper has no place
// for one more call. Such a call was never sent, so it is no answer to a program: a
// server that is silent for some seconds fills the places. Every step of do can run twice.
// A plain EBUSY is an answer (nameTaken), and ends it.
func whenFree(ctx context.Context, do func() error) error {
	for {
		err := do()
		if !errors.Is(err, enginehost.ErrNoPlace) {
			return err
		}
		select {
		case <-ctx.Done():
			return errCallEnded
		case <-time.After(holdLook):
		}
	}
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

// Calls that go through the mount. Tests put a mount there that does not answer.
var (
	mountRename, mountRemove, mountOpen = defaultMountRename, defaultMountRemove, os.OpenFile
	mountMkdir, mountMkdirAll           = defaultMountMkdir, defaultMountMkdirAll
	mountSymlink                        = defaultMountSymlink
	mountRmdir                          = defaultMountRmdir
)

// fsRename is os.Rename of two volume paths.
func (h *JuiceMountHandler) fsRename(oldrel, newrel string) error {
	return h.fsRenameGuessed(oldrel, newrel, renameGuess{})
}

// renameGuess is the file that the mirror has at the old name of a rename
// (src; 0: no guess) and at the new name (dst; 0: none).
type renameGuess struct {
	src, dst uint64
	dstDir   bool
	// only, when set, is no guess: a second try renames this file, and nothing when another
	// one has the old name by now (hold_answer.go).
	only uint64
	// check, when set, runs directly before each rename call, also after a wait for a
	// free place; its error is the rename's (uploadedAtName.verify).
	check func() error
}

// checked runs check, when there is one.
func checked(check func() error) error {
	if check == nil {
		return nil
	}
	return check()
}

// fsRenameGuessed is fsRename with the mirror's guess of the two files. Only
// the engine without a mount uses it; a wrong guess costs round trips there,
// and nothing else (engine_direct_path.go).
func (h *JuiceMountHandler) fsRenameGuessed(oldrel, newrel string, g renameGuess) error {
	return h.renameEnds(oldrel, newrel, g).rename(0)
}

// renameEnds are the two names of one rename. The engine without a mount resolves
// their folders once, however often the rename is tried.
type renameEnds struct {
	h        *JuiceMountHandler
	from, to string
	guess    renameGuess
	me       MetaEngine
	we       WriteEngine // nil: through the mount
	op, np   NodeRef
	ob, nb   string
	resolved bool
}

func (h *JuiceMountHandler) renameEnds(from, to string, g renameGuess) *renameEnds {
	e := &renameEnds{h: h, from: from, to: to, guess: g}
	e.me, e.we = h.writeRoute()
	return e
}

func (e *renameEnds) resolve() (err error) {
	if e.resolved || e.we == nil {
		return nil
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	err = whenFree(ctx, func() (err error) {
		e.op, e.ob, e.np, e.nb, err = e.h.writeParents(ctx, e.me, e.from, e.to)
		return err
	})
	e.resolved = err == nil
	return notSent(err)
}

// look is an lstat of the old name. Without a mount it is a round trip, and so are the
// folders of the rename: both travel at the same time.
func (e *renameEnds) look() (os.FileInfo, error) {
	if e.we == nil {
		return e.h.lstatErr(e.from)
	}
	folders := make(chan error, 1)
	go func() { folders <- e.resolve() }()
	ctx, cancel := foregroundCtx()
	defer cancel()
	var fi os.FileInfo
	err := whenFree(ctx, func() (err error) {
		fi, err = e.h.metaStatBounded(e.me, e.from, false, mutationOpTimeout())
		return err
	})
	if ferr := <-folders; err == nil {
		err = ferr
	}
	return fi, notSent(err)
}

func (e *renameEnds) rename(flags uint32) error {
	if e.we == nil {
		fromRel, err := writeRel(e.from, false)
		if err != nil {
			return &os.LinkError{Op: "rename", Old: path.Join(e.h.fusePath, e.from), New: path.Join(e.h.fusePath, e.to), Err: err}
		}
		toRel, err := writeRel(e.to, false)
		if err != nil {
			return &os.LinkError{Op: "rename", Old: path.Join(e.h.fusePath, e.from), New: path.Join(e.h.fusePath, e.to), Err: err}
		}
		ensurePinnedRoot(e.h.fusePath)
		from, to := path.Join(e.h.fusePath, fromRel), path.Join(e.h.fusePath, toRel)
		if err := checked(e.guess.check); err != nil {
			return err
		}
		if flags == wire.RenameFlagNoReplace {
			return drainRenameNoReplace(from, to)
		}
		return mountRename(from, to)
	}
	if err := e.resolve(); err != nil {
		return err
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	return whenFree(ctx, func() error {
		if err := checked(e.guess.check); err != nil {
			return err
		}
		if gr, ok := e.we.(renameGuesser); ok && e.guess.src != 0 {
			return foregroundErr(gr.RenameGuessed(ctx, e.op, e.ob, e.np, e.nb, flags, e.guess.src, e.guess.dst, e.guess.dstDir))
		}
		return foregroundErr(e.we.Rename(ctx, e.op, e.ob, e.np, e.nb, flags))
	})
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
func (h *JuiceMountHandler) fsRemove(rel string) error { return h.fsRemoveOver(rel, nil) }

// fsRemoveOver is fsRemove that removes only the file over (nil: whatever has the
// name). errNameTaken: the name has another file, and nothing was removed
// (delete_known.go).
func (h *JuiceMountHandler) fsRemoveOver(rel string, over *metadata.FileNow) error {
	me, we := h.writeRoute()
	if we == nil {
		clean, err := writeRel(rel, false)
		if err != nil {
			return &os.PathError{Op: "remove", Path: path.Join(h.fusePath, rel), Err: err}
		}
		ensurePinnedRoot(h.fusePath)
		full := path.Join(h.fusePath, clean)
		if over == nil {
			return mountRemove(full)
		}
		fallback := func() error {
			var st unix.Stat_t
			if unix.Lstat(full, &st) == nil && st.Mode&unix.S_IFMT == unix.S_IFDIR {
				return errNameTaken
			}
			return mountRemove(full)
		}
		parent, ok := h.folderNumber(path.Dir(clean))
		if !ok {
			uncheckedDelete(rel, "the server's number of the folder is not known")
			return fallback()
		}
		ctx, cancel := foregroundCtx()
		defer cancel()
		return whenFree(ctx, func() error {
			return h.unlinkOver(parent, path.Base(clean), *over, fallback)
		})
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	return whenFree(ctx, func() error {
		parent, base, err := h.writeParent(ctx, me, rel)
		if err != nil {
			return notSent(err)
		}
		a, err := me.Lookup(ctx, parent, base)
		switch {
		case err != nil:
			return notSent(err)
		case over == nil:
			if a.Mode.IsDir() {
				return foregroundErr(we.Rmdir(ctx, parent, base))
			}
			return foregroundErr(we.Unlink(ctx, parent, base))
		case !a.Mode.IsRegular() || a.Ino != over.Inode || a.Size != over.Size || a.Mtime.UnixNano() != over.MtimeNs || (over.CtimeNs != 0 && a.Ctime.UnixNano() != over.CtimeNs):
			return errNameTaken // the look says it already
		}
		return h.unlinkOver(parent.Ino, base, *over, func() error { return foregroundErr(we.Unlink(ctx, parent, base)) })
	})
}

// fsMkdirAll is os.MkdirAll of a volume path.
func (h *JuiceMountHandler) fsMkdirAll(rel string, perm os.FileMode) error {
	_, err := h.fsMkdirAllCreated(rel, perm)
	return err
}

// fsMkdirAllCreated is fsMkdirAll that also reports whether this call actually
// created the leaf folder (as opposed to finding one already there).
func (h *JuiceMountHandler) fsMkdirAllCreated(rel string, perm os.FileMode) (bool, error) {
	me, we := h.writeRoute()
	if we == nil {
		clean := ""
		if rel != "" && rel != "." && rel != "/" {
			var err error
			clean, err = writeRel(rel, true)
			if err != nil {
				return false, &os.PathError{Op: "mkdir", Path: path.Join(h.fusePath, rel), Err: err}
			}
		}
		ensurePinnedRoot(h.fusePath)
		if clean == "" {
			return false, mountMkdirAll(h.fusePath, perm)
		}
		full := path.Join(h.fusePath, clean)
		err := mountMkdir(full, perm)
		if err == nil {
			return true, nil
		}
		if errors.Is(err, os.ErrExist) {
			if fi, lerr := os.Lstat(full); lerr == nil && fi.IsDir() {
				return false, nil
			}
			return false, mountMkdirAll(full, perm)
		}
		if errors.Is(err, os.ErrNotExist) {
			if err := mountMkdirAll(full, perm); err != nil {
				return false, err
			}
			return true, nil
		}
		return false, err
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	var created bool
	err := whenFree(ctx, func() error {
		var merr error
		created, merr = h.engineMkdirAll(ctx, me, we, rel, perm)
		return foregroundErr(merr)
	})
	return created, err
}

// engineMkdirAll makes each missing folder of rel in turn. A name that is a
// file, or a link to one, is ENOTDIR; a link to a folder is followed.
func (h *JuiceMountHandler) engineMkdirAll(ctx context.Context, me MetaEngine, we WriteEngine, rel string, perm os.FileMode) (bool, error) {
	rel, err := writeRel(rel, true)
	if err != nil {
		return false, err
	}
	_, cur, err := h.metaResolve(ctx, me, "", true)
	if err != nil {
		return false, err
	}
	segs := metaSegments(rel)
	leafCreated := false
	for i, seg := range segs {
		a, err := me.Lookup(ctx, cur, seg)
		if errors.Is(err, os.ErrNotExist) {
			if a, err = we.Mkdir(ctx, cur, seg, uint16(perm.Perm())); errors.Is(err, syscall.EEXIST) {
				a, err = me.Lookup(ctx, cur, seg) // a peer made it first
			} else if err == nil && i == len(segs)-1 {
				leafCreated = true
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
			return false, err
		}
		cur = next
	}
	return leafCreated, nil
}

// fsSymlink is os.Symlink(target, rel).
func (h *JuiceMountHandler) fsSymlink(target, rel string) error {
	me, we := h.writeRoute()
	if we == nil {
		clean, err := writeRel(rel, false)
		if err != nil {
			return &os.LinkError{Op: "symlink", Old: target, New: path.Join(h.fusePath, rel), Err: err}
		}
		ensurePinnedRoot(h.fusePath)
		return mountSymlink(target, path.Join(h.fusePath, clean))
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	return whenFree(ctx, func() error { return foregroundErr(h.engineSymlink(ctx, me, we, target, rel)) })
}

func (h *JuiceMountHandler) engineSymlink(ctx context.Context, me MetaEngine, we WriteEngine, target, rel string) error {
	parent, base, err := h.writeParent(ctx, me, rel)
	if err != nil {
		return err
	}
	_, err = we.Symlink(ctx, parent, base, target)
	return err
}

// errIsLink: the name is a symbolic link, and its rights are nobody's.
var errIsLink = errors.New("a symbolic link has no rights of its own")

// fsChmod changes the rights of what has the name rel, and never those of what a
// symbolic link points to.
func (h *JuiceMountHandler) fsChmod(me MetaEngine, we WriteEngine, rel string, mode os.FileMode) error {
	if we != nil {
		return h.engineChmod(me, we, rel, mode)
	}
	err := chmodNoFollow(path.Join(h.fusePath, rel), uint32(mode.Perm()), h.onVolume)
	if errors.Is(err, syscall.ESTALE) {
		return errFileReplaced // since the look: the client's next try decides
	}
	return err
}

// chmodNoFollow changes the rights of the thing named full through a descriptor
// that was opened without following a link, so nothing can put a link in its place
// after the look. onVolume, if any, says whether a device is the volume's: a folder
// above the name can have been replaced by a link to this Mac's own disk. A file
// that nobody may read has no such descriptor on macOS; it is changed by name
// there, still without following a link.
func chmodNoFollow(full string, mode uint32, onVolume func(dev uint64) bool) error {
	var st unix.Stat_t
	if err := unix.Lstat(full, &st); err != nil {
		return err
	}
	pre := EngineMetaAttr{EngineAttr: EngineAttr{Ino: uint64(st.Ino), Dev: uint64(st.Dev), Mode: fuseFileMode(uint32(st.Mode))}} //nolint:unconvert // int types differ on Darwin
	switch {
	case pre.Mode&fs.ModeSymlink != 0:
		return errIsLink
	case onVolume != nil && !onVolume(pre.Dev):
		return syscall.EXDEV
	}
	if testBeforeChmod != nil {
		testBeforeChmod(full)
	}
	return chmodPinned(full, pre, uint16(mode))
}

// testBeforeChmod runs between the look at a thing and the change of its rights.
var testBeforeChmod func(name string)

// onVolume reports whether dev is the device of the mounted volume. The mount is
// asked only when the number is another than the last time.
func (h *JuiceMountHandler) onVolume(dev uint64) bool {
	if h.volumeDev.Load() == dev {
		return true
	}
	var st unix.Stat_t
	if unix.Stat(h.fusePath, &st) != nil {
		return false
	}
	h.volumeDev.Store(uint64(st.Dev)) //nolint:unconvert // int32 on Darwin
	return h.volumeDev.Load() == dev
}

// engineChmod changes the rights of what has the name, by its number.
func (h *JuiceMountHandler) engineChmod(me MetaEngine, we WriteEngine, rel string, mode os.FileMode) error {
	cleanRel, err := writeRel(rel, false)
	if err != nil {
		return err
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	return whenFree(ctx, func() error {
		a, ref, err := h.metaResolve(ctx, me, cleanRel, false)
		if err != nil {
			return foregroundErr(err)
		}
		if a.Mode&fs.ModeSymlink != 0 {
			return errIsLink
		}
		_, err = we.SetAttr(ctx, ref, EngineSetAttr{Set: wire.SetAttrMode, Mode: uint16(mode.Perm())})
		return foregroundErr(err)
	})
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
		if d.fuseRoot != "" {
			return pinnedMkdir(d.fuseRoot, rel, perm)
		}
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
		if d.fuseRoot != "" {
			return pinnedMkdirAll(d.fuseRoot, rel, perm)
		}
		return os.MkdirAll(filepath.Join(d.fuseRoot, rel), perm)
	}
	if rel == "." || rel == "" {
		return nil
	}
	ctx, cancel := writeCtx()
	defer cancel()
	_, err := d.ns.engineMkdirAll(ctx, r.me, r.we, rel, perm)
	return err
}

func (d *Drainer) nsSymlink(r drainRoute, target, rel string) error {
	if r.we == nil {
		if d.fuseRoot != "" {
			return pinnedSymlink(d.fuseRoot, target, rel)
		}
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

func readlinkAt(dirfd int, base string) (string, error) {
	for sz := 256; sz <= 1<<20; sz *= 2 {
		buf := make([]byte, sz)
		n, err := unix.Readlinkat(dirfd, base, buf)
		if err != nil {
			return "", err
		}
		if n < sz {
			return string(buf[:n]), nil
		}
	}
	return "", syscall.ENAMETOOLONG
}

// nsSymlinkInFolder creates and verifies the symlink rel -> target only inside the
// verified parent folder inode wantParent, binding both creation and readlink to the
// opened parent fd (mount) or resolved parent NodeRef (direct).
func (d *Drainer) nsSymlinkInFolder(r drainRoute, target, rel string, wantParent uint64) (parentMismatch bool, actualTarget string, err error) {
	dir, base := path.Dir(rel), path.Base(rel)
	if r.we != nil {
		ctx, cancel := writeCtx()
		defer cancel()
		pa, pref, err := d.ns.metaResolve(ctx, r.me, dir, true)
		if err != nil {
			if missing(err) || errors.Is(err, syscall.ENOTDIR) {
				return true, "", nil
			}
			return false, "", err
		}
		if !pa.Mode.IsDir() || pa.Ino != wantParent {
			return true, "", nil
		}
		created, serr := r.we.Symlink(ctx, pref, base, target)
		if errors.Is(serr, os.ErrExist) || errors.Is(serr, syscall.EEXIST) {
			created, serr = r.me.Lookup(ctx, pref, base)
		}
		if serr != nil {
			pa2, _, err2 := d.ns.metaResolve(ctx, r.me, dir, true)
			if err2 != nil || !pa2.Mode.IsDir() || pa2.Ino != wantParent {
				return true, "", nil
			}
			return false, "", serr
		}
		if created.Mode&fs.ModeSymlink == 0 {
			pa2, _, err2 := d.ns.metaResolve(ctx, r.me, dir, true)
			if err2 != nil || !pa2.Mode.IsDir() || pa2.Ino != wantParent {
				return true, "", nil
			}
			return false, "", syscall.EINVAL
		}
		actual, rerr := r.me.Readlink(ctx, NodeRef{Ino: created.Ino, RelPath: rel})
		if rerr != nil {
			pa2, _, err2 := d.ns.metaResolve(ctx, r.me, dir, true)
			if err2 != nil || !pa2.Mode.IsDir() || pa2.Ino != wantParent {
				return true, "", nil
			}
			return false, "", rerr
		}
		pa2, _, err2 := d.ns.metaResolve(ctx, r.me, dir, true)
		if err2 != nil || !pa2.Mode.IsDir() || pa2.Ino != wantParent {
			return true, "", nil
		}
		return false, actual, nil
	}

	dirfd, pst, _, err := openPinnedDir(d.fuseRoot, dir)
	if err != nil {
		if missing(err) || errors.Is(err, syscall.ENOTDIR) {
			return true, "", nil
		}
		return false, "", err
	}
	defer unix.Close(dirfd)
	if uint64(pst.Ino) != wantParent { //nolint:unconvert // int types differ on Darwin
		return true, "", nil
	}
	if serr := unix.Symlinkat(target, dirfd, base); serr != nil && !errors.Is(serr, syscall.EEXIST) {
		if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
			return true, "", nil
		}
		return false, "", serr
	}
	actual, rerr := readlinkAt(dirfd, base)
	if rerr != nil {
		if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
			return true, "", nil
		}
		return false, "", rerr
	}
	if !pinnedDirHasInode(d.fuseRoot, dir, wantParent) {
		return true, "", nil
	}
	return false, actual, nil
}
