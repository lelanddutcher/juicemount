package nfs

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"golang.org/x/sys/unix"
)

// WriteEngine is the write and namespace-mutation side of engine-direct step 5
// (Issue #120), over RPC when EngineCaps.SupportsWriteRPC. Every method refuses
// a synthetic inode, a bad name, and unknown flag bits with EINVAL before it
// touches the FUSE or the door, and answers os.ErrClosed after Close.
// Mutations are never replayed: once the door has been asked, only ENOSYS (the
// peer refused the op unrun) falls back to FUSE.
type WriteEngine interface {
	Mkdir(ctx context.Context, parent NodeRef, name string, mode uint16) (EngineMetaAttr, error)
	Unlink(ctx context.Context, parent NodeRef, name string) error
	Rmdir(ctx context.Context, parent NodeRef, name string) error
	// Rename: the FUSE engine supports flags == 0 only (ENOTSUP otherwise).
	Rename(ctx context.Context, parent NodeRef, name string, newParent NodeRef, newName string, flags uint32) error
	SetAttr(ctx context.Context, ref NodeRef, req EngineSetAttr) (EngineMetaAttr, error)
	Symlink(ctx context.Context, parent NodeRef, name, target string) (EngineMetaAttr, error)
	Link(ctx context.Context, ref NodeRef, newParent NodeRef, newName string) (EngineMetaAttr, error)
	Create(ctx context.Context, parent NodeRef, name string, mode uint16, flags uint32) (WriteHandle, EngineMetaAttr, error)
	OpenWrite(ctx context.Context, ref NodeRef, flags uint32) (WriteHandle, EngineMetaAttr, error)
}

var _, _ WriteEngine = (*FUSEEngine)(nil), (*HybridEngine)(nil)

// WriteHandle is an open writer bound to one engine epoch. After a WriteAt that
// returns a timeout or a context error the caller must not reuse p: the FUSE
// call may still be running on it.
type WriteHandle interface {
	Ino() uint64
	Epoch() uint64
	WriteAt(ctx context.Context, p []byte, off int64) (int, error)
	Sync(ctx context.Context, flush bool) error
	Stat(ctx context.Context) (EngineMetaAttr, error)
	// Close flushes; its error is the flush's: never ignore it.
	Close() error
}

// EngineSetAttr: Set holds wire.SetAttr* bits; only the fields they name are used.
type EngineSetAttr struct {
	Set          uint32
	Mode         uint16
	Uid, Gid     uint32
	Size         uint64
	Atime, Mtime time.Time
}

const setAttrKnown = wire.SetAttrMode | wire.SetAttrUid | wire.SetAttrGid | wire.SetAttrSize |
	wire.SetAttrAtime | wire.SetAttrMtime | wire.SetAttrAtimeNow | wire.SetAttrMtimeNow

// doorWriteCloseTimeout bounds the flush a door handle's Close waits for (a slow link uploads blocks).
const doorWriteCloseTimeout = 30 * time.Second

func badRenameFlags(f uint32) bool {
	return f&^(wire.RenameFlagNoReplace|wire.RenameFlagExchange) != 0 || f == wire.RenameFlagNoReplace|wire.RenameFlagExchange
}
func badCreateFlags(f uint32) bool { return f&^(wire.CreateFlagExcl|wire.CreateFlagTrunc) != 0 }
func badOpenFlags(f uint32) bool   { return f&^(wire.OpenFlagWrite|wire.OpenFlagTrunc) != 0 }

// validWriteName: one real entry name ("." and ".." name no new entry).
func validWriteName(name string) bool { return name != "." && validMetaName(name) }

func validTarget(t string) bool { return t != "" && strings.IndexByte(t, 0) < 0 }

// checkWrite orders the checks: closed engine or ended ctx (live is the
// engine's answer; a deadline that passed counts too), synthetic inodes,
// unknown flag bits, entry names.
func checkWrite(ctx context.Context, live error, refs []NodeRef, badFlags bool, names ...string) error {
	if live == nil {
		live = ctxEnd(ctx)
	}
	if live != nil {
		return live
	}
	for _, r := range refs {
		if err := checkEngineRef(r); err != nil {
			return err
		}
	}
	if badFlags {
		return syscall.EINVAL
	}
	for _, n := range names {
		if !validWriteName(n) {
			return syscall.EINVAL
		}
	}
	return nil
}

func checkSetAttr(ctx context.Context, live error, ref NodeRef, req EngineSetAttr) error {
	if err := checkWrite(ctx, live, []NodeRef{ref}, req.Set&^setAttrKnown != 0); err != nil {
		return err
	}
	if req.Set&wire.SetAttrSize != 0 && req.Size > math.MaxInt64 {
		return syscall.EFBIG
	}
	return nil
}

func checkOffset(off int64, n int) error {
	if off < 0 {
		return syscall.EINVAL
	}
	if off > math.MaxInt64-int64(n) {
		return syscall.EFBIG
	}
	return nil
}

func statToMeta(st *unix.Stat_t) EngineMetaAttr {
	return EngineMetaAttr{
		EngineAttr: EngineAttr{Ino: uint64(st.Ino), Dev: uint64(st.Dev), Mode: fuseFileMode(uint32(st.Mode)), //nolint:unconvert // int32 on Darwin
			Size: st.Size, Mtime: time.Unix(st.Mtim.Unix()), Ctime: unixTimespecNonZero(st.Ctim)},
		Uid: uint32(st.Uid), Gid: uint32(st.Gid), Nlink: uint32(st.Nlink), //nolint:unconvert // uint16 on Darwin
		Atime: time.Unix(st.Atim.Unix()),
	}
}

// ---- FUSE -----------------------------------------------------------------

// statWrite is statRef for a mutation: every directory above ref's last
// component must lstat as a directory too, else ENOTDIR. A symlink there would
// be followed by the kernel, out of the mount.
func (e *FUSEEngine) statWrite(ctx context.Context, ref NodeRef) (EngineMetaAttr, string, error) {
	full, err := e.metaTarget(ctx, ref)
	if err != nil {
		return EngineMetaAttr{}, "", err
	}
	rel, err := filepath.Rel(e.root, full)
	if err != nil {
		return EngineMetaAttr{}, "", syscall.EINVAL
	}
	comps := strings.Split(rel, string(filepath.Separator))
	for i := 1; i < len(comps); i++ {
		a, err := e.lstatMeta(ctx, filepath.Join(e.root, filepath.Join(comps[:i]...)))
		if err == nil && !a.Mode.IsDir() {
			err = syscall.ENOTDIR
		}
		if err != nil {
			return EngineMetaAttr{}, "", err
		}
	}
	return e.statRef(ctx, ref)
}

// dirOf is the path of a parent that lstats as a directory (a symlink is not
// one), behind the identity gate. Every mutation names its parents through it.
func (e *FUSEEngine) dirOf(ctx context.Context, ref NodeRef) (string, error) {
	a, full, err := e.statWrite(ctx, ref)
	if err == nil && !a.Mode.IsDir() {
		err = syscall.ENOTDIR
	}
	return full, err
}

// fuseMut runs one bounded mutation; a timeout leaves it possibly applied.
func fuseMut(ctx context.Context, fn func() error) error {
	_, err := fuseCall(ctx, fuseReadTimeout(), func() (struct{}, error) { return struct{}{}, fn() })
	return err
}

// fuseCallWithFDs transfers ownership of fds to a bounded worker goroutine.
// Every fd in fds is closed exactly once: synchronously before returning if
// ctx is already ended (so the worker never starts), or via defer inside the
// worker goroutine after fn finishes (even if the caller timed out/cancelled).
func fuseCallWithFDs[T any](ctx context.Context, d time.Duration, fds []int, fn func() (T, error)) (T, error) {
	closeAll := func() {
		for _, fd := range fds {
			if fd >= 0 {
				_ = unix.Close(fd)
			}
		}
	}
	var zero T
	if err := ctx.Err(); err != nil {
		closeAll()
		return zero, err
	}
	type result struct {
		v   T
		err error
	}
	ch := make(chan result, 1)
	go func() {
		defer closeAll()
		v, err := fn()
		ch <- result{v, err}
	}()
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case r := <-ch:
		return r.v, r.err
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-t.C:
		return zero, errFUSETimeout
	}
}

// openPinnedParent opens parent ref by walking from e.root with O_NOFOLLOW
// and verifying root identity, st_dev invariance, and ref.Ino (when set).
// Bounded by ctx and fuseStatTimeout; closes any late-arriving fd on timeout.
func (e *FUSEEngine) openPinnedParent(ctx context.Context, ref NodeRef) (int, string, EngineMetaAttr, error) {
	full, err := e.metaTarget(ctx, ref)
	if err != nil {
		return -1, "", EngineMetaAttr{}, err
	}
	if err := ctx.Err(); err != nil {
		return -1, "", EngineMetaAttr{}, err
	}
	rel, err := filepath.Rel(e.root, full)
	if err != nil {
		return -1, "", EngineMetaAttr{}, syscall.EINVAL
	}
	if rel == "." {
		rel = ""
	}
	type res struct {
		fd  int
		st  unix.Stat_t
		err error
	}
	ch := make(chan res, 1)
	go func() {
		fd, st, _, err := openPinnedDir(e.root, filepath.ToSlash(rel))
		ch <- res{fd: fd, st: st, err: err}
	}()
	t := time.NewTimer(fuseStatTimeout())
	defer t.Stop()
	var r res
	select {
	case r = <-ch:
	case <-ctx.Done():
		go func() {
			if late := <-ch; late.fd >= 0 {
				_ = unix.Close(late.fd)
			}
		}()
		return -1, "", EngineMetaAttr{}, ctx.Err()
	case <-t.C:
		go func() {
			if late := <-ch; late.fd >= 0 {
				_ = unix.Close(late.fd)
			}
		}()
		return -1, "", EngineMetaAttr{}, errFUSETimeout
	}
	if r.err != nil {
		return -1, "", EngineMetaAttr{}, r.err
	}
	a := statToMeta(&r.st)
	if ref.Ino != 0 && a.Ino != ref.Ino {
		_ = unix.Close(r.fd)
		return -1, "", EngineMetaAttr{}, syscall.ESTALE
	}
	return r.fd, full, a, nil
}

// mutatePinned runs fn against a pinned parent directory FD, closing the FD
// on every exit path including pre-start ctx cancellation and timeout.
func (e *FUSEEngine) mutatePinned(ctx context.Context, parent NodeRef, name string, fn func(dirFD int) error) error {
	if err := checkWrite(ctx, e.live(ctx), []NodeRef{parent}, false, name); err != nil {
		return err
	}
	dirFD, _, _, err := e.openPinnedParent(ctx, parent)
	if err != nil {
		return err
	}
	_, err = fuseCallWithFDs(ctx, fuseReadTimeout(), []int{dirFD}, func() (struct{}, error) {
		return struct{}{}, fn(dirFD)
	})
	return err
}

// createdPinned is mutatePinned for an op that makes a node: it creates and
// fstatats the child through the same pinned parent directory FD.
func (e *FUSEEngine) createdPinned(ctx context.Context, parent NodeRef, name string, fn func(dirFD int) error) (EngineMetaAttr, error) {
	if err := checkWrite(ctx, e.live(ctx), []NodeRef{parent}, false, name); err != nil {
		return EngineMetaAttr{}, err
	}
	dirFD, _, _, err := e.openPinnedParent(ctx, parent)
	if err != nil {
		return EngineMetaAttr{}, err
	}
	return fuseCallWithFDs(ctx, fuseReadTimeout(), []int{dirFD}, func() (EngineMetaAttr, error) {
		if err := fn(dirFD); err != nil {
			return EngineMetaAttr{}, err
		}
		var st unix.Stat_t
		if err := unix.Fstatat(dirFD, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return EngineMetaAttr{}, err
		}
		a := statToMeta(&st)
		if err := pin.FUSEIdentityCheckDev(a.Dev); err != nil {
			return EngineMetaAttr{}, err
		}
		return a, nil
	})
}

// Mkdir: the process umask applies on top of mode.
func (e *FUSEEngine) Mkdir(ctx context.Context, parent NodeRef, name string, mode uint16) (EngineMetaAttr, error) {
	return e.createdPinned(ctx, parent, name, func(dirFD int) error {
		return unix.Mkdirat(dirFD, name, uint32(mode&0o7777))
	})
}

var fuseUnlink = unix.Unlink // tests inject Darwin's answer

// Unlink: Darwin answers EPERM for a directory where Linux and NFS say EISDIR.
func (e *FUSEEngine) Unlink(ctx context.Context, parent NodeRef, name string) error {
	unlink, lstat := fuseUnlink, fuseLstat // read here: the call may outlive its caller and a test's restore
	if isDefaultHook(unlink, defaultFuseUnlinkPtr) {
		return e.mutatePinned(ctx, parent, name, func(dirFD int) error {
			err := unix.Unlinkat(dirFD, name, 0)
			var st unix.Stat_t
			if errors.Is(err, syscall.EPERM) && unix.Fstatat(dirFD, name, &st, unix.AT_SYMLINK_NOFOLLOW) == nil && uint32(st.Mode)&unix.S_IFMT == unix.S_IFDIR { //nolint:unconvert // uint16 on Darwin
				return syscall.EISDIR
			}
			return err
		})
	}
	if err := checkWrite(ctx, e.live(ctx), []NodeRef{parent}, false, name); err != nil {
		return err
	}
	dirFD, dir, _, err := e.openPinnedParent(ctx, parent)
	if err != nil {
		return err
	}
	_ = unix.Close(dirFD)
	c := filepath.Join(dir, name)
	return fuseMut(ctx, func() error {
		err := unlink(c)
		var st unix.Stat_t
		if errors.Is(err, syscall.EPERM) && lstat(c, &st) == nil && uint32(st.Mode)&unix.S_IFMT == unix.S_IFDIR { //nolint:unconvert // uint16 on Darwin
			return syscall.EISDIR
		}
		return err
	})
}

func (e *FUSEEngine) Rmdir(ctx context.Context, parent NodeRef, name string) error {
	return e.mutatePinned(ctx, parent, name, func(dirFD int) error {
		return unix.Unlinkat(dirFD, name, unix.AT_REMOVEDIR)
	})
}

func (e *FUSEEngine) Symlink(ctx context.Context, parent NodeRef, name, target string) (EngineMetaAttr, error) {
	if err := checkWrite(ctx, e.live(ctx), []NodeRef{parent}, !validTarget(target), name); err != nil {
		return EngineMetaAttr{}, err
	}
	return e.createdPinned(ctx, parent, name, func(dirFD int) error {
		return unix.Symlinkat(target, dirFD, name)
	})
}

// Rename: plain renameat(2) only; NOREPLACE and EXCHANGE have no portable form.
func (e *FUSEEngine) Rename(ctx context.Context, parent NodeRef, name string, newParent NodeRef, newName string, flags uint32) error {
	if err := checkWrite(ctx, e.live(ctx), []NodeRef{parent, newParent}, badRenameFlags(flags), name, newName); err != nil {
		return err
	}
	if flags != 0 {
		return syscall.ENOTSUP
	}
	oldFD, _, oldAttr, err := e.openPinnedParent(ctx, parent)
	if err != nil {
		return err
	}
	newFD, _, newAttr, err := e.openPinnedParent(ctx, newParent)
	if err != nil {
		_ = unix.Close(oldFD)
		return err
	}
	if oldAttr.Dev != newAttr.Dev {
		_ = unix.Close(oldFD)
		_ = unix.Close(newFD)
		return syscall.EXDEV
	}
	_, err = fuseCallWithFDs(ctx, fuseReadTimeout(), []int{oldFD, newFD}, func() (struct{}, error) {
		return struct{}{}, unix.Renameat(oldFD, name, newFD, newName)
	})
	return err
}

// Link makes a hard link to ref (never to a directory); linkat with no flags
// never follows a symlink, on Linux and on Darwin.
func (e *FUSEEngine) Link(ctx context.Context, ref NodeRef, newParent NodeRef, newName string) (EngineMetaAttr, error) {
	if err := checkWrite(ctx, e.live(ctx), []NodeRef{ref, newParent}, false, newName); err != nil {
		return EngineMetaAttr{}, err
	}
	full, err := e.metaTarget(ctx, ref)
	if err != nil {
		return EngineMetaAttr{}, err
	}
	rel, err := filepath.Rel(e.root, full)
	if err != nil || rel == "." || rel == "" {
		return EngineMetaAttr{}, syscall.EPERM
	}
	srcDirRel, srcBase := filepath.Dir(rel), filepath.Base(rel)
	if srcDirRel == "." {
		srcDirRel = ""
	}
	srcParentFD, _, srcParentAttr, err := e.openPinnedParent(ctx, NodeRef{RelPath: filepath.ToSlash(srcDirRel)})
	if err != nil {
		return EngineMetaAttr{}, err
	}
	dstParentFD, _, dstParentAttr, err := e.openPinnedParent(ctx, newParent)
	if err != nil {
		_ = unix.Close(srcParentFD)
		return EngineMetaAttr{}, err
	}
	if srcParentAttr.Dev != dstParentAttr.Dev {
		_ = unix.Close(srcParentFD)
		_ = unix.Close(dstParentFD)
		return EngineMetaAttr{}, syscall.EXDEV
	}
	return fuseCallWithFDs(ctx, fuseReadTimeout(), []int{srcParentFD, dstParentFD}, func() (EngineMetaAttr, error) {
		var srcSt unix.Stat_t
		if err := unix.Fstatat(srcParentFD, srcBase, &srcSt, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return EngineMetaAttr{}, err
		}
		srcAttr := statToMeta(&srcSt)
		if ref.Ino != 0 && srcAttr.Ino != ref.Ino {
			return EngineMetaAttr{}, syscall.ESTALE
		}
		if srcAttr.Dev != srcParentAttr.Dev {
			return EngineMetaAttr{}, syscall.EXDEV
		}
		if srcAttr.Mode.IsDir() {
			return EngineMetaAttr{}, syscall.EPERM
		}
		if err := unix.Linkat(srcParentFD, srcBase, dstParentFD, newName, 0); err != nil {
			return EngineMetaAttr{}, err
		}
		var st unix.Stat_t
		if err := unix.Fstatat(dstParentFD, newName, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return EngineMetaAttr{}, err
		}
		a := statToMeta(&st)
		if err := pin.FUSEIdentityCheckDev(a.Dev); err != nil {
			return EngineMetaAttr{}, err
		}
		return a, nil
	})
}

func (e *FUSEEngine) SetAttr(ctx context.Context, ref NodeRef, req EngineSetAttr) (EngineMetaAttr, error) {
	if err := checkSetAttr(ctx, e.live(ctx), ref, req); err != nil {
		return EngineMetaAttr{}, err
	}
	pre, full, err := e.statWrite(ctx, ref)
	switch { // refuse by type before anything changes
	case err != nil:
	case req.Set&wire.SetAttrMode != 0 && pre.Mode&fs.ModeSymlink != 0:
		err = syscall.ENOTSUP
	case req.Set&wire.SetAttrSize != 0 && !pre.Mode.IsRegular():
		err = notRegular(pre.Mode)
	default:
		err = fuseMut(ctx, func() error { return applySetAttr(full, pre, req) })
	}
	if err != nil {
		return EngineMetaAttr{}, err
	}
	return e.lstatMeta(ctx, full)
}

// openPinned opens full without following a symlink and checks that it still
// is the node pre named (inode and type) on the mount.
func openPinned(full string, flag int, pre EngineMetaAttr) (*os.File, error) {
	f, err := os.OpenFile(full, flag|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err == nil {
		if st, _ := fi.Sys().(*syscall.Stat_t); st == nil || uint64(st.Ino) != pre.Ino || pre.Dev != 0 && uint64(st.Dev) != pre.Dev || fi.Mode().Type() != pre.Mode.Type() { //nolint:unconvert
			err = syscall.ESTALE
		} else {
			err = pin.FUSEIdentityCheckDev(uint64(st.Dev)) //nolint:unconvert // int32 on Darwin
		}
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// chmodPinned changes the mode through a descriptor of the checked node; one
// that cannot be opened for reading (mode 0, a socket) goes to chmodNoOpen.
func chmodPinned(full string, pre EngineMetaAttr, mode uint16) error {
	m := uint32(mode & 0o7777)
	f, err := openPinned(full, os.O_RDONLY, pre)
	if errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.ENXIO) || errors.Is(err, syscall.EOPNOTSUPP) {
		return chmodNoOpen(full, pre, m)
	}
	if err != nil {
		return err
	}
	err = f.Chmod(fuseFileMode(m))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// applySetAttr applies the fields in an order that keeps them all: the owner
// first (a chown clears setuid), then the size, then the times, the mode last.
// The size and the mode go through descriptors of the checked node.
func applySetAttr(full string, pre EngineMetaAttr, req EngineSetAttr) error {
	if req.Set&(wire.SetAttrUid|wire.SetAttrGid) != 0 {
		uid, gid := -1, -1 // -1 keeps the owner
		if req.Set&wire.SetAttrUid != 0 {
			uid = int(req.Uid)
		}
		if req.Set&wire.SetAttrGid != 0 {
			gid = int(req.Gid)
		}
		if err := unix.Lchown(full, uid, gid); err != nil {
			return err
		}
	}
	if req.Set&wire.SetAttrSize != 0 {
		f, err := openPinned(full, os.O_WRONLY, pre)
		if errors.Is(err, syscall.EACCES) && req.Set&wire.SetAttrMode != 0 && req.Mode&0o222 != 0 { // a read-only file this call makes writable
			if err = chmodPinned(full, pre, req.Mode); err == nil {
				f, err = openPinned(full, os.O_WRONLY, pre)
			}
		}
		if err != nil {
			return err
		}
		err = f.Truncate(int64(req.Size))
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
	}
	if times := uint32(wire.SetAttrAtime | wire.SetAttrMtime); req.Set&^wire.SetAttrMode == times && req.Atime.Equal(req.Mtime) && pre.Mode.IsRegular() {
		// The date of a save (save_date.go). By name it could reach a new file.
		f, err := openPinned(full, os.O_RDONLY, pre)
		if errors.Is(err, os.ErrPermission) {
			f, err = openPinned(full, os.O_WRONLY, pre)
		}
		if err != nil {
			return err
		}
		if testBeforeDate != nil {
			testBeforeDate(full)
		}
		err = replacementFDSetMtime(int(f.Fd()), req.Mtime.UnixNano())
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
	} else if req.Set&(wire.SetAttrAtime|wire.SetAttrMtime|wire.SetAttrAtimeNow|wire.SetAttrMtimeNow) != 0 {
		ts := []unix.Timespec{timeSpec(req.Set, wire.SetAttrAtime, wire.SetAttrAtimeNow, req.Atime), timeSpec(req.Set, wire.SetAttrMtime, wire.SetAttrMtimeNow, req.Mtime)}
		if err := unix.UtimesNanoAt(unix.AT_FDCWD, full, ts, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
	}
	if req.Set&wire.SetAttrMode != 0 {
		return chmodPinned(full, pre, req.Mode)
	}
	return nil
}

// notRegular is the errno of a data op on a node that is no regular file.
func notRegular(m fs.FileMode) error {
	if m.IsDir() {
		return syscall.EISDIR
	}
	return syscall.EINVAL
}

// timeSpec is one utimensat time. x/sys has no UTIME_NOW or UTIME_OMIT on Darwin.
func timeSpec(set, setBit, nowBit uint32, t time.Time) unix.Timespec {
	now, omit := int64(1<<30-1), int64(1<<30-2) // Linux
	if runtime.GOOS == "darwin" {
		now, omit = -1, -2
	}
	switch {
	case set&nowBit != 0:
		return unix.Timespec{Nsec: now}
	case set&setBit != 0:
		return unix.Timespec{Sec: t.Unix(), Nsec: int64(t.Nanosecond())}
	}
	return unix.Timespec{Nsec: omit}
}

// openBounded is os.OpenFile bounded by ctx and readOpenTimeout; a descriptor
// that arrives after the caller gave up is closed.
func openBounded(ctx context.Context, full string, flag int, mode os.FileMode) (*os.File, error) {
	if err := ctxEnd(ctx); err != nil {
		return nil, err
	}
	type result struct {
		f   *os.File
		err error
	}
	ch := make(chan result, 1)
	go func() { f, err := os.OpenFile(full, flag, mode); ch <- result{f, err} }()
	t := time.NewTimer(readOpenTimeout())
	defer t.Stop()
	var err error
	select {
	case r := <-ch:
		return r.f, r.err
	case <-ctx.Done():
		err = ctx.Err()
	case <-t.C:
		err = errFUSETimeout
	}
	go func() {
		if r := <-ch; r.f != nil {
			_ = r.f.Close()
		}
	}()
	return nil, err
}

// openWrite opens full without following a symlink; the epoch is sampled
// before the open, as OpenRead does. The node must be a regular file, and
// when want is set the one it names. trunc empties the file, but only after
// the opened inode is checked.
func (e *FUSEEngine) openWrite(ctx context.Context, full string, flag int, mode os.FileMode, want *EngineMetaAttr, trunc bool) (WriteHandle, EngineMetaAttr, error) {
	epoch := e.epoch.Load()
	f, err := openBounded(ctx, full, flag|unix.O_NOFOLLOW, mode)
	if err != nil {
		return nil, EngineMetaAttr{}, err
	}
	h := &fuseWriteHandle{f: f, epoch: epoch}
	a, err := h.Stat(ctx)
	if err == nil && want != nil && a.Ino != want.Ino {
		err = syscall.ESTALE // the path names another node than the one checked
	}
	if err == nil && !a.Mode.IsRegular() {
		err = notRegular(a.Mode)
	}
	if err == nil && trunc {
		if err = fuseMut(ctx, func() error { return f.Truncate(0) }); err == nil {
			a, err = h.Stat(ctx)
		}
	}
	if err != nil {
		_ = h.Close()
		return nil, EngineMetaAttr{}, err
	}
	h.ino = a.Ino
	return h, a, nil
}

func (e *FUSEEngine) Create(ctx context.Context, parent NodeRef, name string, mode uint16, flags uint32) (WriteHandle, EngineMetaAttr, error) {
	if err := checkWrite(ctx, e.live(ctx), []NodeRef{parent}, badCreateFlags(flags), name); err != nil {
		return nil, EngineMetaAttr{}, err
	}
	dir, err := e.dirOf(ctx, parent)
	if err != nil {
		return nil, EngineMetaAttr{}, err
	}
	flag := os.O_RDWR | os.O_CREATE
	if flags&wire.CreateFlagExcl != 0 {
		flag |= os.O_EXCL
	}
	if flags&wire.CreateFlagTrunc != 0 {
		flag |= os.O_TRUNC
	}
	full := filepath.Join(dir, name)
	perm := fuseFileMode(uint32(mode & 0o7777))
	if mode&0o7000 == 0 {
		return e.openWrite(ctx, full, flag, perm, nil, false)
	}
	// macOS XNU strips S_ISUID/S_ISGID/S_ISVTX in open(O_CREAT). Try O_EXCL
	// first so special bits are fchmod'd only onto a newly created file.
	h, a, err := e.openWrite(ctx, full, flag|os.O_EXCL, perm, nil, false)
	if err != nil {
		if errors.Is(err, syscall.EEXIST) && flags&wire.CreateFlagExcl == 0 {
			return e.openWrite(ctx, full, flag, perm, nil, false)
		}
		return nil, EngineMetaAttr{}, err
	}
	special := perm & (fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky)
	if a.Mode&(fs.ModeSetuid|fs.ModeSetgid|fs.ModeSticky) != special {
		fh := h.(*fuseWriteHandle)
		if err = fuseMut(ctx, func() error { return fh.f.Chmod((a.Mode & fs.ModePerm) | special) }); err == nil {
			a, err = fh.Stat(ctx)
		}
		if err != nil {
			_ = h.Close()
			return nil, EngineMetaAttr{}, err
		}
	}
	return h, a, nil
}

// OpenWrite never lets O_TRUNC touch a node other than ref: the open has no
// O_TRUNC and no symlink follow, and openWrite checks the opened inode first.
func (e *FUSEEngine) OpenWrite(ctx context.Context, ref NodeRef, flags uint32) (WriteHandle, EngineMetaAttr, error) {
	if err := checkWrite(ctx, e.live(ctx), []NodeRef{ref}, badOpenFlags(flags)); err != nil {
		return nil, EngineMetaAttr{}, err
	}
	pre, full, err := e.statWrite(ctx, ref)
	if err == nil && !pre.Mode.IsRegular() {
		err = notRegular(pre.Mode)
	}
	if err != nil {
		return nil, EngineMetaAttr{}, err
	}
	return e.openWrite(ctx, full, os.O_RDWR, 0, &pre, flags&wire.OpenFlagTrunc != 0)
}

type fuseWriteHandle struct { // a FUSE descriptor bound to one epoch
	f          *os.File
	ino, epoch uint64
	closed     atomic.Bool
}

func (h *fuseWriteHandle) Ino() uint64   { return h.ino }
func (h *fuseWriteHandle) Epoch() uint64 { return h.epoch }

// liveWrite: a closed handle, or an ended ctx (a passed deadline too).
func liveWrite(closed *atomic.Bool, ctx context.Context) error {
	if closed.Load() {
		return os.ErrClosed
	}
	return ctxEnd(ctx)
}

func (h *fuseWriteHandle) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	if err := liveWrite(&h.closed, ctx); err != nil {
		return 0, err
	}
	if err := checkOffset(off, len(p)); err != nil {
		return 0, err
	}
	return fuseCall(ctx, fuseReadTimeout(), func() (int, error) { return h.f.WriteAt(p, off) })
}

func (h *fuseWriteHandle) Sync(ctx context.Context, _ bool) error {
	if err := liveWrite(&h.closed, ctx); err != nil {
		return err
	}
	return fuseMut(ctx, h.f.Sync)
}

// Stat is one fstat bounded by ctx and fuseStatTimeout, behind the identity gate.
func (h *fuseWriteHandle) Stat(ctx context.Context) (EngineMetaAttr, error) {
	if err := liveWrite(&h.closed, ctx); err != nil {
		return EngineMetaAttr{}, err
	}
	fstat := fuseFstat // read here, as lstatMeta does
	st, err := fuseCall(ctx, fuseStatTimeout(), func() (unix.Stat_t, error) {
		var st unix.Stat_t
		rc, err := h.f.SyscallConn() // holds the descriptor open, even if Stat gave up
		if err == nil {
			if cerr := rc.Control(func(fd uintptr) { err = fstat(int(fd), &st) }); cerr != nil {
				err = cerr
			}
		}
		return st, err
	})
	if err != nil {
		return EngineMetaAttr{}, err
	}
	a := statToMeta(&st)
	if err := pin.FUSEIdentityCheckDev(a.Dev); err != nil {
		return EngineMetaAttr{}, err
	}
	return a, nil
}

// Close closes the descriptor once; the close error (the FUSE flush) is returned.
func (h *fuseWriteHandle) Close() error {
	if !h.closed.CompareAndSwap(false, true) {
		return nil
	}
	return fuseMut(context.Background(), h.f.Close)
}

// ---- Hybrid ---------------------------------------------------------------

// writeClient: the door's client when writes over the door are on and it speaks
// them. A viaFUSE fallback names the volume root with fuseRoot: the mount's own
// root inode need not be 1 (see engine_meta.go).
func (e *HybridEngine) writeClient() hybridClient {
	if e.writesOverDoor && e.door != nil {
		if cl := e.door.Client(); cl != nil && cl.SupportsWrites() {
			return cl
		}
	}
	return nil
}

// ctxEnd: ctx's end, or the deadline that passed though ctx.Err() does not show it yet.
func ctxEnd(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d, ok := ctx.Deadline(); ok && time.Until(d) <= 0 {
		return context.DeadlineExceeded
	}
	return nil
}

// writeErr is the error of a failed door write: ctx's end, else the helper's
// answer (an io.EOF is a cut connection, never a file's end).
func writeErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, enginehost.ErrCallEnded) {
		return err // ctx's end too
	}
	if cerr := ctxEnd(ctx); cerr != nil {
		return cerr
	}
	return mapErr(err)
}

// hybridWrite checks the args, then runs viaDoor, or viaFUSE when the door
// cannot take it: no client, an unknown inode, or ENOSYS (refused unrun). Any
// other answer, a transport error included, ends the call: the mutation may
// have run, so it is never replayed.
func hybridWrite[T any](ctx context.Context, e *HybridEngine, refs []NodeRef, bad bool, names []string, viaDoor func(hybridClient) (T, error), viaFUSE func() (T, error)) (T, error) {
	var zero T
	if err := checkWrite(ctx, e.live(ctx), refs, bad, names...); err != nil {
		return zero, err
	}
	cl := e.writeClient()
	for _, r := range refs {
		if r.Ino == 0 {
			cl = nil
		}
	}
	if cl != nil {
		v, err := viaDoor(cl)
		if err == nil {
			return v, nil
		}
		if cerr := ctxEnd(ctx); cerr != nil || !errors.Is(err, syscall.ENOSYS) {
			return zero, writeErr(ctx, err)
		}
	}
	return viaFUSE()
}

// hybridAttr is hybridWrite for an op that answers one node's attributes.
func hybridAttr(ctx context.Context, e *HybridEngine, refs []NodeRef, bad bool, names []string, viaDoor func(hybridClient) (wire.Attr, error), viaFUSE func() (EngineMetaAttr, error)) (EngineMetaAttr, error) {
	return hybridWrite(ctx, e, refs, bad, names, func(cl hybridClient) (EngineMetaAttr, error) {
		a, err := viaDoor(cl)
		return wireAttrToEngineMetaAttr(a), err
	}, viaFUSE)
}

// hybridDone is hybridWrite for an op with no result.
func hybridDone(ctx context.Context, e *HybridEngine, refs []NodeRef, bad bool, names []string, viaDoor func(hybridClient) error, viaFUSE func() error) error {
	_, err := hybridWrite(ctx, e, refs, bad, names, func(cl hybridClient) (struct{}, error) { return struct{}{}, viaDoor(cl) },
		func() (struct{}, error) { return struct{}{}, viaFUSE() })
	return err
}

func (e *HybridEngine) Mkdir(ctx context.Context, parent NodeRef, name string, mode uint16) (EngineMetaAttr, error) {
	return hybridAttr(ctx, e, []NodeRef{parent}, false, []string{name}, func(cl hybridClient) (wire.Attr, error) {
		return cl.Mkdir(ctx, parent.Ino, name, mode&0o7777, 0)
	}, func() (EngineMetaAttr, error) { return e.fuse.Mkdir(ctx, fuseRoot(parent), name, mode) })
}

func (e *HybridEngine) Unlink(ctx context.Context, parent NodeRef, name string) error {
	return hybridDone(ctx, e, []NodeRef{parent}, false, []string{name}, func(cl hybridClient) error { return cl.Unlink(ctx, parent.Ino, name) },
		func() error { return e.fuse.Unlink(ctx, fuseRoot(parent), name) })
}

func (e *HybridEngine) Rmdir(ctx context.Context, parent NodeRef, name string) error {
	return hybridDone(ctx, e, []NodeRef{parent}, false, []string{name}, func(cl hybridClient) error { return cl.Rmdir(ctx, parent.Ino, name) },
		func() error { return e.fuse.Rmdir(ctx, fuseRoot(parent), name) })
}

func (e *HybridEngine) Rename(ctx context.Context, parent NodeRef, name string, newParent NodeRef, newName string, flags uint32) error {
	return hybridDone(ctx, e, []NodeRef{parent, newParent}, badRenameFlags(flags), []string{name, newName}, func(cl hybridClient) error {
		return cl.Rename(ctx, parent.Ino, name, newParent.Ino, newName, flags)
	}, func() error { return e.fuse.Rename(ctx, fuseRoot(parent), name, fuseRoot(newParent), newName, flags) })
}

func (e *HybridEngine) SetAttr(ctx context.Context, ref NodeRef, req EngineSetAttr) (EngineMetaAttr, error) {
	if err := checkSetAttr(ctx, e.live(ctx), ref, req); err != nil {
		return EngineMetaAttr{}, err
	}
	return hybridAttr(ctx, e, []NodeRef{ref}, false, nil, func(cl hybridClient) (wire.Attr, error) {
		w := wire.SetAttrRequest{Ino: ref.Ino, Set: req.Set, Uid: req.Uid, Gid: req.Gid, Size: req.Size}
		if req.Set&wire.SetAttrMode != 0 {
			w.Mode = req.Mode & 0o7777
		}
		if req.Set&(wire.SetAttrAtime|wire.SetAttrAtimeNow) == wire.SetAttrAtime { // "now" wins, as on FUSE
			w.Atime, w.Atimensec = req.Atime.Unix(), uint32(req.Atime.Nanosecond())
		} else {
			w.Set &^= wire.SetAttrAtime
		}
		if req.Set&(wire.SetAttrMtime|wire.SetAttrMtimeNow) == wire.SetAttrMtime {
			w.Mtime, w.Mtimensec = req.Mtime.Unix(), uint32(req.Mtime.Nanosecond())
		} else {
			w.Set &^= wire.SetAttrMtime
		}
		return cl.SetAttr(ctx, w)
	}, func() (EngineMetaAttr, error) { return e.fuse.SetAttr(ctx, fuseRoot(ref), req) })
}

func (e *HybridEngine) Symlink(ctx context.Context, parent NodeRef, name, target string) (EngineMetaAttr, error) {
	return hybridAttr(ctx, e, []NodeRef{parent}, !validTarget(target), []string{name}, func(cl hybridClient) (wire.Attr, error) {
		return cl.Symlink(ctx, parent.Ino, name, target)
	}, func() (EngineMetaAttr, error) { return e.fuse.Symlink(ctx, fuseRoot(parent), name, target) })
}

func (e *HybridEngine) Link(ctx context.Context, ref NodeRef, newParent NodeRef, newName string) (EngineMetaAttr, error) {
	return hybridAttr(ctx, e, []NodeRef{ref, newParent}, false, []string{newName}, func(cl hybridClient) (wire.Attr, error) {
		return cl.Link(ctx, ref.Ino, newParent.Ino, newName)
	}, func() (EngineMetaAttr, error) { return e.fuse.Link(ctx, fuseRoot(ref), fuseRoot(newParent), newName) })
}

// epochWriteHandle stamps the engine epoch on a FUSE handle.
type epochWriteHandle struct {
	WriteHandle
	epoch uint64
}

func (h epochWriteHandle) Epoch() uint64 { return h.epoch }

// openedVia runs an open on the door (a handle bound to the client) or on FUSE;
// the epoch is sampled before it.
func (e *HybridEngine) openedVia(ctx context.Context, refs []NodeRef, bad bool, names []string, door func(hybridClient) (uint64, wire.Attr, error), fuse func() (WriteHandle, EngineMetaAttr, error)) (WriteHandle, EngineMetaAttr, error) {
	gen := e.epoch.Load()
	var attr EngineMetaAttr
	h, err := hybridWrite(ctx, e, refs, bad, names, func(cl hybridClient) (WriteHandle, error) {
		fh, a, err := door(cl)
		attr = wireAttrToEngineMetaAttr(a)
		return &doorWriteHandle{cl: cl, ino: a.Inode, fh: fh, epoch: gen}, err
	}, func() (WriteHandle, error) {
		h, a, err := fuse()
		attr = a
		if err != nil {
			return nil, err
		}
		return epochWriteHandle{h, gen}, nil
	})
	if err != nil {
		return nil, EngineMetaAttr{}, err
	}
	return h, attr, nil
}

func (e *HybridEngine) Create(ctx context.Context, parent NodeRef, name string, mode uint16, flags uint32) (WriteHandle, EngineMetaAttr, error) {
	return e.openedVia(ctx, []NodeRef{parent}, badCreateFlags(flags), []string{name}, func(cl hybridClient) (uint64, wire.Attr, error) {
		return cl.Create(ctx, parent.Ino, name, mode&0o7777, 0, flags)
	}, func() (WriteHandle, EngineMetaAttr, error) {
		return e.fuse.Create(ctx, fuseRoot(parent), name, mode, flags)
	})
}

func (e *HybridEngine) OpenWrite(ctx context.Context, ref NodeRef, flags uint32) (WriteHandle, EngineMetaAttr, error) {
	return e.openedVia(ctx, []NodeRef{ref}, badOpenFlags(flags), nil, func(cl hybridClient) (uint64, wire.Attr, error) {
		return cl.OpenWrite(ctx, ref.Ino, flags)
	}, func() (WriteHandle, EngineMetaAttr, error) { return e.fuse.OpenWrite(ctx, fuseRoot(ref), flags) })
}

// doorWriteHandle is a helper handle bound to the client (one door epoch).
type doorWriteHandle struct {
	cl             hybridClient
	ino, fh, epoch uint64
	closed         atomic.Bool
}

func (h *doorWriteHandle) Ino() uint64   { return h.ino }
func (h *doorWriteHandle) Epoch() uint64 { return h.epoch }

func (h *doorWriteHandle) live(ctx context.Context) error { return liveWrite(&h.closed, ctx) }

// WriteAt sends p in pieces of wire.MaxWriteChunk; on an error it returns the
// bytes the helper confirmed before it.
func (h *doorWriteHandle) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	if err := h.live(ctx); err != nil {
		return 0, err
	}
	if err := checkOffset(off, len(p)); err != nil {
		return 0, err
	}
	total := 0
	for {
		if err := h.live(ctx); err != nil {
			return total, err
		}
		if total == len(p) {
			return total, nil
		}
		chunk := p[total : total+min(len(p)-total, wire.MaxWriteChunk)]
		n, err := h.cl.Write(ctx, h.fh, uint64(off)+uint64(total), chunk)
		if int(n) > len(chunk) {
			return total, syscall.EIO // more than was sent
		}
		total += int(n)
		if err != nil {
			return total, writeErr(ctx, err)
		}
		if int(n) < len(chunk) {
			return total, syscall.EIO // the helper wrote less than it was sent
		}
	}
}

func (h *doorWriteHandle) Sync(ctx context.Context, flush bool) error {
	if err := h.live(ctx); err != nil {
		return err
	}
	return writeErr(ctx, h.cl.Fsync(ctx, h.fh, h.ino, flush))
}

// soFarClient is a helper that can flush what was written so far while more is
// written (juicefs patch 0055).
type soFarClient interface {
	SupportsSyncNow() bool
	MarkSoFar(ctx context.Context, fh, ino uint64) (uint64, error)
	SentSoFar(ctx context.Context, fh, ino, mark uint64) error
	KeptSoFar(ctx context.Context, fh, ino, mark uint64) error
}

// soFarHandle is a WriteHandle of such a helper.
type soFarHandle interface {
	WriteHandle
	// CanMark reports whether the helper has the two calls.
	CanMark() bool
	// MarkSoFar closes what was written through the handle before the call and
	// starts its upload. It does not wait.
	MarkSoFar(ctx context.Context) (mark uint64, err error)
	// SentSoFar returns when the blocks of all up to mark are uploaded, and
	// KeptSoFar when the server has all of it. A WriteAt after the mark is not
	// held, and is not part of it. Only KeptSoFar tells an error of the bytes.
	SentSoFar(ctx context.Context, mark uint64) error
	KeptSoFar(ctx context.Context, mark uint64) error
}

func (h *doorWriteHandle) CanMark() bool {
	cl, ok := h.cl.(soFarClient)
	return ok && cl.SupportsSyncNow()
}

func (h *doorWriteHandle) MarkSoFar(ctx context.Context) (uint64, error) {
	if err := h.live(ctx); err != nil {
		return 0, err
	}
	cl, ok := h.cl.(soFarClient)
	if !ok {
		return 0, syscall.ENOSYS
	}
	mark, err := cl.MarkSoFar(ctx, h.fh, h.ino)
	return mark, writeErr(ctx, err)
}

func (h *doorWriteHandle) SentSoFar(ctx context.Context, mark uint64) error {
	if err := h.live(ctx); err != nil {
		return err
	}
	cl, ok := h.cl.(soFarClient)
	if !ok {
		return syscall.ENOSYS
	}
	return writeErr(ctx, cl.SentSoFar(ctx, h.fh, h.ino, mark))
}

func (h *doorWriteHandle) KeptSoFar(ctx context.Context, mark uint64) error {
	if err := h.live(ctx); err != nil {
		return err
	}
	cl, ok := h.cl.(soFarClient)
	if !ok {
		return syscall.ENOSYS
	}
	return writeErr(ctx, cl.KeptSoFar(ctx, h.fh, h.ino, mark))
}

func (h *doorWriteHandle) Stat(ctx context.Context) (EngineMetaAttr, error) {
	if err := h.live(ctx); err != nil {
		return EngineMetaAttr{}, err
	}
	a, err := attrCtx(ctx, h.cl, h.ino)
	if err != nil {
		return EngineMetaAttr{}, writeErr(ctx, err)
	}
	return wireAttrToEngineMetaAttr(a), nil
}

// Close releases the helper handle once, which flushes it. Unlike a read
// handle's, every error is returned, a gone door too: the flush may not have run.
func (h *doorWriteHandle) Close() error {
	if !h.closed.CompareAndSwap(false, true) {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), doorWriteCloseTimeout)
	defer cancel()
	// A lane that is taken sent nothing: the helper would keep the file open for good.
	_, err := onLane(ctx, func() (struct{}, error) { return struct{}{}, h.cl.Release(ctx, h.ino, h.fh) })
	return mapErr(err)
}
