package nfs

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

const directRootInode uint64 = 1

// DirectEngine is the standalone zero-macFUSE Engine, MetaEngine, and WriteEngine
// backed solely by an enginehost.Supervisor (Issue #120). Operations fail closed
// when the helper is down; Close does not stop the caller-owned Supervisor.
type DirectEngine struct {
	src          directSource
	cancelWatch  func()
	closed       atomic.Bool
	epoch        atomic.Uint64
	awayAt       atomic.Int64 // the first call without a helper, 0 when there is one (restarts)
	notifyMu, mu sync.Mutex   // notifyMu orders bumps; mu guards fns
	fns          []func(uint64)
	// movedHere reports that this Mac shows the server's file ino at rel and the
	// server does not yet: a rename that waits for its upload (SetSpool).
	movedHere atomic.Pointer[func(rel string, ino uint64) bool]
}

// errNameUnchecked is retryable: nobody could say which file has the name.
var errNameUnchecked = fmt.Errorf("%w: the file's name was not checked", errBackendBlip)

var (
	_ Engine      = (*DirectEngine)(nil)
	_ MetaEngine  = (*DirectEngine)(nil)
	_ WriteEngine = (*DirectEngine)(nil)
)

type directSource interface {
	Client() hybridClient
	Status() enginehost.Status
	OnEpochChangeCancel(fn func(uint64)) func()
}
type realSupervisor struct{ *enginehost.Supervisor }

func (r realSupervisor) Client() hybridClient {
	if cl := r.Supervisor.Client(); cl != nil {
		return cl
	}
	return nil
}

// NewDirectEngine returns a standalone DirectEngine over sup (panics if nil).
func NewDirectEngine(sup *enginehost.Supervisor) *DirectEngine {
	if sup == nil {
		panic("nfs: NewDirectEngine needs a Supervisor")
	}
	return newDirectEngine(realSupervisor{sup})
}
func newDirectEngine(src directSource) *DirectEngine {
	e := &DirectEngine{src: src}
	e.epoch.Store(1)
	e.cancelWatch = src.OnEpochChangeCancel(func(uint64) { e.bump() })
	return e
}

// firstEngineWait bounds awaitEngine. An engine that does not come up must not keep
// the files of this Mac from their programs.
const firstEngineWait = 5 * time.Second

// awaitEngine returns when an engine without a mount can change files, when the
// link is down, when on says that the server has stopped, or after limit.
func (h *JuiceMountHandler) awaitEngine(limit time.Duration, on func() bool) {
	e, ok := h.engine.(*DirectEngine)
	for end := time.Now().Add(limit); ok && on() && !pin.IsOffline() && !e.Caps().SupportsWriteRPC && time.Now().Before(end); {
		time.Sleep(5 * time.Millisecond)
	}
}

func (e *DirectEngine) bump() {
	e.notifyMu.Lock()
	defer e.notifyMu.Unlock()
	if e.closed.Load() {
		return
	}
	n := e.epoch.Add(1)
	e.mu.Lock()
	fns := append([]func(uint64){}, e.fns...)
	e.mu.Unlock()
	for _, fn := range fns {
		fn(n)
	}
}
func (e *DirectEngine) OnEpochChange(fn func(uint64)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if fn != nil && !e.closed.Load() {
		e.fns = append(e.fns, fn)
	}
}
func (e *DirectEngine) Close() error {
	if !e.closed.CompareAndSwap(false, true) {
		return nil
	}
	if e.cancelWatch != nil {
		e.cancelWatch()
	}
	e.mu.Lock()
	e.fns = nil
	e.mu.Unlock()
	return nil
}
func (e *DirectEngine) Caps() EngineCaps {
	cl := e.src.Client()
	if cl == nil {
		return EngineCaps{}
	}
	c := EngineCaps{SupportsDirectPrefetch: cl.SupportsReads(), SupportsControlRPC: cl.SupportsControl(), SupportsMetaRPC: cl.SupportsMeta(), SupportsWriteRPC: cl.SupportsWrites()}
	if c.SupportsDirectPrefetch {
		c.ReadLaneWidth = 32
	}
	return c
}
func (e *DirectEngine) Identity(ctx context.Context) (EngineIdentity, error) {
	if err := liveWrite(&e.closed, ctx); err != nil {
		return EngineIdentity{}, err
	}
	gen := e.epoch.Load()
	st, cl := e.src.Status(), e.src.Client()
	if st.State != enginehost.StateReady || cl == nil {
		return EngineIdentity{}, syscall.EIO
	}
	return EngineIdentity{VolumeID: st.VolumeID, SessionID: st.SessionID, MountGen: gen}, nil
}

// resolveIno returns ref.Ino when non-zero; otherwise walks ref.RelPath from
// directRootInode via cl.Lookup without touching FUSE.
func (e *DirectEngine) resolveIno(ctx context.Context, cl hybridClient, ref NodeRef) (uint64, error) {
	if ref.Ino != 0 {
		return ref.Ino, nil
	}
	if strings.IndexByte(ref.RelPath, 0) >= 0 {
		return 0, syscall.EINVAL
	}
	var comps []string
	for _, seg := range strings.Split(ref.RelPath, "/") {
		if seg == ".." {
			return 0, syscall.EINVAL
		}
		if seg != "" && seg != "." {
			comps = append(comps, seg)
		}
	}
	switch {
	case len(comps) == 0:
		return directRootInode, nil
	case !cl.SupportsMeta():
		return 0, syscall.ENOSYS
	}
	cur := directRootInode
	for i, comp := range comps {
		if err := liveWrite(&e.closed, ctx); err != nil {
			return 0, err
		}
		a, err := cl.Lookup(ctx, cur, comp)
		switch {
		case err != nil:
			return 0, writeErr(ctx, err)
		case a.Inode == 0:
			return 0, syscall.EIO
		case i < len(comps)-1 && !wireAttrToEngineAttr(a).Mode.IsDir():
			return 0, syscall.ENOTDIR
		}
		cur = a.Inode
	}
	return cur, nil
}

// errNoHelper is the EIO of a call that no helper took while the next one is expected
// (blipParkWindow). A change answers it with "try later" (foregroundErr).
var errNoHelper = fmt.Errorf("no engine helper: %w", syscall.EIO)

// errHelperGone is the EIO of a call that no helper took, or whose helper went away,
// when none has answered for blipParkWindow: an outage, which is told.
var errHelperGone = fmt.Errorf("no engine helper for %v: %w", blipParkWindow, syscall.EIO)

// helperAway reports that the volume has no mount and its helper is not there now.
func (h *JuiceMountHandler) helperAway() bool {
	e, ok := h.engine.(*DirectEngine)
	return ok && !e.closed.Load() && e.src.Client() == nil
}

// restarts reports that a read failed because its helper is gone and the next one is
// expected (blipParkWindow): the read is good a moment later. An error would end the
// program, and a database would call its file damaged.
func (e *DirectEngine) restarts(err error) bool {
	return err != nil && blipParkEnabled && e.lost(err) && e.awayShort()
}

// awayShort reports that no helper has been away, or not for blipParkWindow yet.
func (e *DirectEngine) awayShort() bool {
	at := e.awayAt.Load()
	return at == 0 || time.Since(time.Unix(0, at)) < blipParkWindow
}

// client is the helper for a call, or errNoHelper. Past blipParkWindow without one it
// is errHelperGone.
func (e *DirectEngine) client() (hybridClient, error) {
	if cl := e.src.Client(); cl != nil {
		return cl, nil
	}
	e.awayAt.CompareAndSwap(0, time.Now().UnixNano())
	if blipParkEnabled && !e.awayShort() {
		return nil, errHelperGone
	}
	return nil, errNoHelper
}

// errHelperCut marks an error of a call whose helper went away before its answer. Only
// DirectEngine says it: on the mount an EIO is the volume's.
var errHelperCut = errors.New("the engine helper went away in the call")

// heard keeps when the helper went away, if err says that it did (helperCut), and marks
// it errHelperCut: a helper that dies in each call is away as one that is not there. Any
// other end of a call is an answer. Past blipParkWindow the cut is errHelperGone.
func (e *DirectEngine) heard(err error) error {
	if errors.Is(err, enginehost.ErrNoPlace) || errors.Is(err, context.Canceled) {
		return err // the client can refuse it without the helper: that says nothing of it
	}
	if !helperCut(err) {
		if e.awayAt.Load() != 0 {
			e.awayAt.Store(0)
		}
		return err
	}
	e.awayAt.CompareAndSwap(0, time.Now().UnixNano())
	if blipParkEnabled && !e.awayShort() {
		return fmt.Errorf("%w: %v", errHelperGone, err)
	}
	return fmt.Errorf("%w: %w", errHelperCut, err)
}

type directPair[A, B any] struct {
	a A
	b B
}

func directCall[T any](ctx context.Context, e *DirectEngine, check func(hybridClient) bool, refs []NodeRef, bad bool, names []string, fn func(hybridClient, []uint64) (T, error)) (T, error) {
	var zero T
	if err := checkWrite(ctx, liveWrite(&e.closed, ctx), refs, bad, names...); err != nil {
		return zero, err
	}
	cl, err := e.client()
	if err != nil {
		return zero, err
	}
	if check != nil && !check(cl) {
		return zero, syscall.ENOSYS
	}
	inos := make([]uint64, len(refs))
	for i, r := range refs {
		if inos[i], err = e.resolveIno(ctx, cl, r); err != nil {
			return zero, e.heard(err)
		}
	}
	v, err := fn(cl, inos)
	if err = e.heard(writeErr(ctx, err)); err != nil {
		return zero, err
	}
	return v, nil
}

func (e *DirectEngine) directAttr(ctx context.Context, check func(hybridClient) bool, refs []NodeRef, bad bool, names []string, fn func(hybridClient, []uint64) (wire.Attr, error)) (EngineMetaAttr, error) {
	return directCall(ctx, e, check, refs, bad, names, func(cl hybridClient, inos []uint64) (EngineMetaAttr, error) {
		a, err := fn(cl, inos)
		return wireAttrToEngineMetaAttr(a), err
	})
}
func (e *DirectEngine) directDone(ctx context.Context, refs []NodeRef, bad bool, names []string, fn func(hybridClient, []uint64) error) error {
	_, err := directCall(ctx, e, hybridClient.SupportsWrites, refs, bad, names, func(cl hybridClient, inos []uint64) (struct{}, error) { return struct{}{}, fn(cl, inos) })
	return err
}
func (e *DirectEngine) OpenRead(ctx context.Context, ref NodeRef) (ReadHandle, EngineAttr, error) {
	gen := e.epoch.Load()
	// The number can live on under another name while the caller's name has
	// another file. Asked beside the open, so it costs no round trip of its own.
	cctx, cancel := context.WithCancel(ctx)
	defer cancel() // a failed open does not wait for the look
	named := make(chan error, 1)
	go func() { named <- e.checkName(cctx, ref) }()
	r, err := readWhenFree(ctx, func() (directPair[ReadHandle, EngineAttr], error) {
		return directCall(ctx, e, hybridClient.SupportsReads, []NodeRef{ref}, false, nil, func(cl hybridClient, inos []uint64) (directPair[ReadHandle, EngineAttr], error) {
			fh, a, err := cl.Open(ctx, inos[0], syscall.O_RDONLY)
			return directPair[ReadHandle, EngineAttr]{&doorReadHandle{cl: cl, ino: inos[0], fh: fh, epoch: gen}, wireAttrToEngineAttr(a)}, err
		})
	})
	if err != nil {
		return r.a, r.b, err
	}
	if nameErr := <-named; nameErr != nil {
		_ = r.a.Close()
		return nil, EngineAttr{}, nameErr
	}
	return r.a, r.b, nil
}

// checkName is ESTALE when the name ref.RelPath does not lead to ref.Ino, as an
// open by path says on the mount. Only a waiting rename of this Mac excuses a
// name with nothing on it. No answer is errNameUnchecked; a refusal, a helper
// that stays away, a closed engine and the end of ctx are told as they are.
func (e *DirectEngine) checkName(ctx context.Context, ref NodeRef) error {
	rel := normRel(ref.RelPath)
	if ref.Ino == 0 || rel == "" || pin.IsOffline() {
		return nil
	}
	a, err := e.ResolvePath(ctx, rel)
	now := a.Ino
	if errors.Is(err, errWalk) {
		now, err = readWhenFree(ctx, func() (uint64, error) {
			return directCall(ctx, e, hybridClient.SupportsMeta, []NodeRef{{RelPath: rel}}, false, nil, func(_ hybridClient, inos []uint64) (uint64, error) { return inos[0], nil })
		})
	}
	switch {
	case errors.Is(err, syscall.ENOENT), errors.Is(err, syscall.ENOTDIR):
		if moved := e.movedHere.Load(); moved != nil && (*moved)(rel, ref.Ino) {
			return nil
		}
		return syscall.ESTALE
	case errors.Is(err, syscall.ENOSYS): // an engine that cannot be asked
		return nil
	case err != nil && ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, syscall.EACCES), errors.Is(err, syscall.EPERM), errors.Is(err, errHelperGone), errors.Is(err, os.ErrClosed):
		return err
	case err != nil:
		return fmt.Errorf("%w: %w", errNameUnchecked, err)
	case now != ref.Ino:
		return syscall.ESTALE
	}
	return nil
}
func (e *DirectEngine) Prefetch(ctx context.Context, ref NodeRef, off, length int64) error {
	if err := checkWrite(ctx, liveWrite(&e.closed, ctx), []NodeRef{ref}, off < 0 || length < 0); err != nil || length == 0 {
		return err
	}
	_, err := directCall(ctx, e, hybridClient.SupportsReads, []NodeRef{ref}, false, nil, func(cl hybridClient, inos []uint64) (struct{}, error) {
		if length > prefetchStep {
			a, err := attrCtx(ctx, cl, inos[0])
			if err != nil || uint64(off) >= a.Size {
				return struct{}{}, err
			}
			length = int64(min(uint64(length), a.Size-uint64(off)))
		}
		for rem := length; rem > 0 && off < math.MaxInt64; {
			if err := liveWrite(&e.closed, ctx); err != nil {
				return struct{}{}, err
			}
			step := min(rem, prefetchStep, math.MaxInt64-off)
			if err := cl.Prefetch(ctx, inos[0], uint64(off), uint32(step)); err != nil {
				return struct{}{}, err
			}
			off, rem = off+step, rem-step
		}
		return struct{}{}, nil
	})
	if errors.Is(err, syscall.EBUSY) {
		return syscall.EAGAIN
	}
	return err
}
func (e *DirectEngine) Control(ctx context.Context, _ ControlClass, msg []byte, _ int, _ func([]byte) int) ([]byte, error) {
	bad := len(msg) < 8 || uint64(binary.BigEndian.Uint32(msg[4:8])) != uint64(len(msg)-8)
	return directCall(ctx, e, hybridClient.SupportsControl, nil, bad, nil, func(cl hybridClient, _ []uint64) ([]byte, error) {
		cmd, payload := binary.BigEndian.Uint32(msg[0:4]), msg[8:]
		send, limit, needWrite := hybridClient.Control, wire.MaxRequestBody-wire.ControlHeaderLen, false
		switch {
		case isDoorControlCmd(cmd), cmd == jfsMsgOwnChanges:
		case cmd >= jfsMsgReserveInodes && cmd <= jfsMsgReleaseInodes, cmd == jfsMsgRenameExpect, cmd == jfsMsgUnlinkExpect, cmd == jfsMsgRescueTrash:
			needWrite = true
		case cmd == jfsMsgCreateFiles:
			send, limit, needWrite = hybridClient.ControlBulk, wire.MaxBulkControlBody-wire.ControlHeaderLen, true
		default:
			return nil, syscall.ENOSYS
		}
		switch {
		case len(payload) > limit:
			return nil, syscall.EINVAL
		case needWrite && !cl.SupportsWrites():
			return nil, syscall.ENOSYS
		}
		return send(cl, ctx, cmd, payload)
	})
}

// ---- MetaEngine ------------------------------------------------------------

func (e *DirectEngine) Stat(ctx context.Context, ref NodeRef) (EngineMetaAttr, error) {
	return readWhenFree(ctx, func() (EngineMetaAttr, error) {
		return e.directAttr(ctx, hybridClient.SupportsMeta, []NodeRef{ref}, false, nil, func(cl hybridClient, inos []uint64) (wire.Attr, error) { return attrCtx(ctx, cl, inos[0]) })
	})
}
func (e *DirectEngine) Lookup(ctx context.Context, parent NodeRef, name string) (EngineMetaAttr, error) {
	if name == "." {
		a, err := e.Stat(ctx, parent)
		if err == nil && !a.Mode.IsDir() {
			return EngineMetaAttr{}, syscall.ENOTDIR
		}
		return a, err
	}
	return readWhenFree(ctx, func() (EngineMetaAttr, error) {
		return e.directAttr(ctx, hybridClient.SupportsMeta, []NodeRef{parent}, !validMetaName(name), nil, func(cl hybridClient, inos []uint64) (wire.Attr, error) { return cl.Lookup(ctx, inos[0], name) })
	})
}
func (e *DirectEngine) ReadDir(ctx context.Context, dir NodeRef, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName string) (EngineReadDirPage, error) {
	return readWhenFree(ctx, func() (EngineReadDirPage, error) {
		return e.readDir(ctx, dir, plus, offset, maxEntries, cookieVerf, afterName)
	})
}
func (e *DirectEngine) readDir(ctx context.Context, dir NodeRef, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName string) (EngineReadDirPage, error) {
	return directCall(ctx, e, hybridClient.SupportsMeta, []NodeRef{dir}, false, nil, func(cl hybridClient, inos []uint64) (EngineReadDirPage, error) {
		r, err := cl.ReadDir(ctx, inos[0], plus, offset, maxEntries, cookieVerf, []byte(afterName))
		if err != nil {
			return EngineReadDirPage{}, err
		}
		page := EngineReadDirPage{Entries: make([]EngineDirEntry, len(r.Entries)), NextOffset: r.NextOffset, CookieVerf: r.CookieVerf, EOF: r.EOF}
		for i, ent := range r.Entries {
			d := EngineDirEntry{Name: string(ent.Name), Ino: ent.Ino, Mode: wireTypeToFileMode(ent.Type)}
			if plus && ent.Attr != nil {
				a := wireAttrToEngineMetaAttr(*ent.Attr)
				if a.Ino == 0 {
					a.Ino = ent.Ino
				}
				d.Mode, d.Attr = a.Mode, &a
			}
			page.Entries[i] = d
		}
		return page, nil
	})
}
func (e *DirectEngine) Readlink(ctx context.Context, ref NodeRef) (string, error) {
	return readWhenFree(ctx, func() (string, error) {
		return directCall(ctx, e, hybridClient.SupportsMeta, []NodeRef{ref}, false, nil, func(cl hybridClient, inos []uint64) (string, error) { return cl.Readlink(ctx, inos[0]) })
	})
}
func (e *DirectEngine) StatFS(ctx context.Context) (EngineStatFS, error) {
	return directCall(ctx, e, hybridClient.SupportsMeta, nil, false, nil, func(cl hybridClient, _ []uint64) (EngineStatFS, error) {
		r, err := cl.StatFS(ctx)
		return EngineStatFS{Total: r.Total, Avail: r.Avail, IUsed: r.IUsed, IAvail: r.IAvail}, err
	})
}

// ---- WriteEngine -----------------------------------------------------------

func (e *DirectEngine) Mkdir(ctx context.Context, parent NodeRef, name string, mode uint16) (EngineMetaAttr, error) {
	return e.directAttr(ctx, hybridClient.SupportsWrites, []NodeRef{parent}, false, []string{name}, func(cl hybridClient, inos []uint64) (wire.Attr, error) {
		return cl.Mkdir(ctx, inos[0], name, mode&0o7777, 0)
	})
}
func (e *DirectEngine) Unlink(ctx context.Context, parent NodeRef, name string) error {
	return e.directDone(ctx, []NodeRef{parent}, false, []string{name}, func(cl hybridClient, inos []uint64) error { return cl.Unlink(ctx, inos[0], name) })
}
func (e *DirectEngine) Rmdir(ctx context.Context, parent NodeRef, name string) error {
	return e.directDone(ctx, []NodeRef{parent}, false, []string{name}, func(cl hybridClient, inos []uint64) error { return cl.Rmdir(ctx, inos[0], name) })
}
func (e *DirectEngine) Rename(ctx context.Context, parent NodeRef, name string, newParent NodeRef, newName string, flags uint32) error {
	return e.directDone(ctx, []NodeRef{parent, newParent}, badRenameFlags(flags), []string{name, newName}, func(cl hybridClient, inos []uint64) error {
		return cl.Rename(ctx, inos[0], name, inos[1], newName, flags)
	})
}
func (e *DirectEngine) Symlink(ctx context.Context, parent NodeRef, name, target string) (EngineMetaAttr, error) {
	return e.directAttr(ctx, hybridClient.SupportsWrites, []NodeRef{parent}, !validTarget(target), []string{name}, func(cl hybridClient, inos []uint64) (wire.Attr, error) { return cl.Symlink(ctx, inos[0], name, target) })
}
func (e *DirectEngine) Link(ctx context.Context, ref NodeRef, newParent NodeRef, newName string) (EngineMetaAttr, error) {
	return e.directAttr(ctx, hybridClient.SupportsWrites, []NodeRef{ref, newParent}, false, []string{newName}, func(cl hybridClient, inos []uint64) (wire.Attr, error) {
		return cl.Link(ctx, inos[0], inos[1], newName)
	})
}
func (e *DirectEngine) SetAttr(ctx context.Context, ref NodeRef, req EngineSetAttr) (EngineMetaAttr, error) {
	if err := checkSetAttr(ctx, liveWrite(&e.closed, ctx), ref, req); err != nil {
		return EngineMetaAttr{}, err
	}
	return e.directAttr(ctx, hybridClient.SupportsWrites, []NodeRef{ref}, false, nil, func(cl hybridClient, inos []uint64) (wire.Attr, error) {
		w := wire.SetAttrRequest{Ino: inos[0], Set: req.Set &^ (wire.SetAttrAtime | wire.SetAttrMtime), Uid: req.Uid, Gid: req.Gid, Size: req.Size}
		if req.Set&wire.SetAttrMode != 0 {
			w.Mode = req.Mode & 0o7777
		}
		if req.Set&(wire.SetAttrAtime|wire.SetAttrAtimeNow) == wire.SetAttrAtime {
			w.Set |= wire.SetAttrAtime
			w.Atime, w.Atimensec = req.Atime.Unix(), uint32(req.Atime.Nanosecond())
		}
		if req.Set&(wire.SetAttrMtime|wire.SetAttrMtimeNow) == wire.SetAttrMtime {
			w.Set |= wire.SetAttrMtime
			w.Mtime, w.Mtimensec = req.Mtime.Unix(), uint32(req.Mtime.Nanosecond())
		}
		return cl.SetAttr(ctx, w)
	})
}
func (e *DirectEngine) directOpenWrite(ctx context.Context, ref NodeRef, bad bool, names []string, fallbackIno bool, fn func(hybridClient, uint64) (uint64, wire.Attr, error)) (WriteHandle, EngineMetaAttr, error) {
	gen := e.epoch.Load()
	r, err := directCall(ctx, e, hybridClient.SupportsWrites, []NodeRef{ref}, bad, names, func(cl hybridClient, inos []uint64) (directPair[WriteHandle, EngineMetaAttr], error) {
		fh, a, err := fn(cl, inos[0])
		ino := a.Inode
		if ino == 0 && fallbackIno {
			ino = inos[0]
		}
		return directPair[WriteHandle, EngineMetaAttr]{&doorWriteHandle{cl: cl, ino: ino, fh: fh, epoch: gen}, wireAttrToEngineMetaAttr(a)}, err
	})
	return r.a, r.b, err
}
func (e *DirectEngine) Create(ctx context.Context, parent NodeRef, name string, mode uint16, flags uint32) (WriteHandle, EngineMetaAttr, error) {
	return e.directOpenWrite(ctx, parent, badCreateFlags(flags), []string{name}, false, func(cl hybridClient, ino uint64) (uint64, wire.Attr, error) {
		return cl.Create(ctx, ino, name, mode&0o7777, 0, flags)
	})
}
func (e *DirectEngine) OpenWrite(ctx context.Context, ref NodeRef, flags uint32) (WriteHandle, EngineMetaAttr, error) {
	return e.directOpenWrite(ctx, ref, badOpenFlags(flags), nil, true, func(cl hybridClient, ino uint64) (uint64, wire.Attr, error) { return cl.OpenWrite(ctx, ino, flags) })
}
