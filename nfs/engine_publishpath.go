package nfs

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/metadata"
	"golang.org/x/sys/unix"
)

// drainWriteFile is the destination handle used by staged, in-place, and
// streaming publishers (*os.File on FUSE, *engineWriteFile on WriteEngine).
type drainWriteFile interface {
	io.Writer
	io.WriterAt
	io.ReaderAt
	Sync() error
	Truncate(int64) error
	Chmod(os.FileMode) error
	Stat() (os.FileInfo, error)
	Close() error
}

var (
	_ drainWriteFile = (*os.File)(nil)
	_ drainWriteFile = (*engineWriteFile)(nil)
)

func (r drainRoute) setAttr(d time.Duration, ref NodeRef, req EngineSetAttr) error {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	_, err := r.we.SetAttr(ctx, ref, req)
	return err
}

type engineWriteFile struct {
	rt  drainRoute
	ref NodeRef
	h   WriteHandle
	mu  sync.Mutex
	pos int64
}

func (f *engineWriteFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, err := f.WriteAt(p, f.pos)
	f.pos += int64(n)
	return n, err
}
func (f *engineWriteFile) WriteAt(p []byte, off int64) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), doorWriteCloseTimeout)
	defer cancel()
	return f.h.WriteAt(ctx, p, off)
}
func (f *engineWriteFile) ReadAt(p []byte, off int64) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), doorWriteCloseTimeout)
	defer cancel()
	ref := f.ref
	if ref.Ino != 0 {
		ref.RelPath = "" // the file that is held open, whatever has its name by now
	}
	rh, _, err := f.rt.eng.OpenRead(ctx, ref)
	if err != nil {
		return 0, err
	}
	defer rh.Close()
	return rh.ReadAt(ctx, p, off)
}
func (f *engineWriteFile) Sync() error {
	ctx, cancel := context.WithTimeout(context.Background(), max(retainedWriteTimeout(), 2*time.Minute))
	defer cancel()
	return f.h.Sync(ctx, true)
}
func (f *engineWriteFile) Truncate(size int64) error {
	if size < 0 {
		return syscall.EINVAL
	}
	return f.rt.setAttr(doorWriteCloseTimeout, f.ref, EngineSetAttr{Set: wire.SetAttrSize, Size: uint64(size)})
}
func (f *engineWriteFile) Chmod(mode os.FileMode) error {
	return f.rt.setAttr(mutationOpTimeout(), f.ref, EngineSetAttr{Set: wire.SetAttrMode, Mode: uint16(mode.Perm())})
}
func (f *engineWriteFile) Stat() (os.FileInfo, error) {
	ctx, cancel := writeCtx()
	defer cancel()
	a, err := f.h.Stat(ctx)
	if err != nil {
		return nil, err
	}
	return engineFileInfo{name: path.Base("/" + f.ref.RelPath), a: a}, nil
}
func (f *engineWriteFile) Close() error { return f.h.Close() }

// drainEffectFile is the retained destination capability for generation-bound
// completion effects on engine-routed drains (where no OS descriptor exists).
type drainEffectFile interface {
	Stat() (os.FileInfo, error)
	Chmod(os.FileMode) error
	SetMtime(at time.Time) (time.Time, error)
	Close() error
}

type engineEffectFile struct {
	rt  drainRoute
	ref NodeRef
	rf  drainReadFile // optional: held from openPublished until completion retires it
}

func (d *Drainer) newEngineEffectFile(rt drainRoute, dest string, ino uint64, rf drainReadFile) (drainEffectFile, error) {
	cleanDest, err := d.engineRel(dest)
	if err != nil {
		return nil, err
	}
	return &engineEffectFile{rt: rt, ref: NodeRef{Ino: ino, RelPath: cleanDest}, rf: rf}, nil
}
func (f *engineEffectFile) Stat() (os.FileInfo, error) {
	ctx, cancel := writeCtx()
	defer cancel()
	a, err := f.rt.me.Stat(ctx, f.ref)
	if err != nil {
		return nil, err
	}
	return engineFileInfo{name: path.Base("/" + f.ref.RelPath), a: a}, nil
}
func (f *engineEffectFile) Chmod(mode os.FileMode) error {
	return f.rt.setAttr(mutationOpTimeout(), f.ref, EngineSetAttr{Set: wire.SetAttrMode, Mode: uint16(mode.Perm())})
}
func (f *engineEffectFile) Close() error {
	if f.rf == nil {
		return nil
	}
	rf := f.rf
	f.rf = nil
	return rf.Close()
}

func backingIdentityMatches(gotDev, gotIno uint64, want string) bool {
	if fmt.Sprintf("%d:%d", gotDev, gotIno) == want {
		return true
	}
	if gotIno == 0 {
		return false
	}
	i := strings.IndexByte(want, ':')
	if i <= 0 || i+1 >= len(want) {
		return false
	}
	wantDev, err1 := strconv.ParseUint(want[:i], 10, 64)
	wantIno, err2 := strconv.ParseUint(want[i+1:], 10, 64)
	if err1 != nil || err2 != nil || wantIno == 0 || wantIno != gotIno {
		return false
	}
	return gotDev == 0 || wantDev == 0
}

func (h *JuiceMountHandler) applyEngineDrainEffects(item metadata.DrainCommitItem, receipt metadata.DrainCommitResult, ef drainEffectFile, body []byte) error {
	if ef == nil || h == nil || h.store == nil {
		return metadata.ErrMirrorConflict
	}
	if err := h.store.ApplyLegacyDrainEffects(item, receipt, func(metadata.DrainCommitResult) {}); err != nil {
		return err
	}
	owned, err := ef.Stat()
	if err != nil || !owned.Mode().IsRegular() || owned.Size() != item.Size {
		return metadata.ErrMirrorConflict
	}
	if st, ok := owned.Sys().(*syscall.Stat_t); !ok || !backingIdentityMatches(uint64(st.Dev), st.Ino, receipt.BackingIdentity) { //nolint:unconvert // int32 on Darwin
		return metadata.ErrMirrorConflict
	}
	obsSidecar, obsMemBuf := h.sidecar.captureEntry(item.NFSPath), h.memBuf.captureEntry(item.NFSPath)
	chmodRan := false
	if owned.Mode().Perm() != receipt.Mode.Perm() {
		chmodRan = true
		if err := ef.Chmod(receipt.Mode.Perm()); err != nil {
			if fi, serr := ef.Stat(); !errors.Is(err, syscall.EPERM) || serr != nil || fi.Mode().Perm() != receipt.Mode.Perm() {
				return err
			}
		}
	}
	fi, err := ef.Stat()
	if err != nil || fi.Mode().Perm() != receipt.Mode.Perm() {
		return metadata.ErrMirrorConflict
	}
	if chmodRan {
		h.uploadedCtimeAdvanced(item.NFSPath, fileCtimeNs(owned), fileCtimeNs(fi))
	}
	return h.store.ApplyLegacyDrainEffects(item, receipt, func(metadata.DrainCommitResult) {
		if len(body) != 0 && cacheableMetaName(path.Base(item.NFSPath)) {
			h.sidecar.putIfEntry(item.NFSPath, obsSidecar, body, receipt.Mtime.UnixNano(), receipt.Size)
		}
		h.clearWriteSize(item.NFSPath) // as applyLegacyDrainEffects
		if cr := h.cacheReader.Load(); cr != nil && receipt.Inode != 0 {
			cr.InvalidateSliceCache(receipt.Inode)
		}
		h.memBuf.invalidateIfEntry(item.NFSPath, obsMemBuf)
	})
}

func openOSWriteFile(name string, flags int, perm os.FileMode) (drainWriteFile, EngineMetaAttr, error) {
	f, err := os.OpenFile(name, flags, perm)
	if err != nil {
		return nil, EngineMetaAttr{}, err
	}
	var a EngineMetaAttr
	if fi, serr := f.Stat(); serr == nil {
		a.Mode, a.Size, a.Mtime = fi.Mode(), fi.Size(), fi.ModTime()
		if sys, ok := fi.Sys().(*syscall.Stat_t); ok {
			a.Ino, a.Dev, a.Uid, a.Gid = uint64(sys.Ino), uint64(sys.Dev), sys.Uid, sys.Gid //nolint:unconvert // int32 on Darwin
		}
	}
	return f, a, nil
}
func finishEngineWrite(rt drainRoute, rel string, h WriteHandle, a EngineMetaAttr) (drainWriteFile, EngineMetaAttr, error) {
	if a.Ino == 0 {
		a.Ino = h.Ino()
	}
	if a.Ino == 0 {
		_ = h.Close()
		return nil, EngineMetaAttr{}, syscall.EIO
	}
	return &engineWriteFile{rt: rt, ref: NodeRef{Ino: a.Ino, RelPath: rel}, h: h}, a, nil
}
func engineUnixTimespec(t time.Time) unix.Timespec {
	if t.IsZero() {
		return unix.Timespec{}
	}
	return unix.NsecToTimespec(t.UnixNano())
}
func engineUnixStat(a EngineMetaAttr) unix.Stat_t {
	s := engineStatT(a)
	return unix.Stat_t{
		Dev: s.Dev, Ino: s.Ino, Mode: s.Mode, Nlink: s.Nlink, Uid: s.Uid, Gid: s.Gid, Size: s.Size,
		Atim: engineUnixTimespec(a.Atime), Mtim: engineUnixTimespec(a.Mtime), Ctim: engineUnixTimespec(a.Ctime),
	}
}
func (d *Drainer) nsLstatUnix(rt drainRoute, name string) (unix.Stat_t, error) {
	return d.nsLstatUnixBounded(rt, name, mutationOpTimeout())
}
func (d *Drainer) nsLstatUnixBounded(rt drainRoute, name string, timeout time.Duration) (unix.Stat_t, error) {
	if !rt.active() {
		var st unix.Stat_t
		return st, kernelLstat(d.backendPath(name), &st)
	}
	rel, err := d.engineRel(name)
	if err != nil {
		return unix.Stat_t{}, syscall.EINVAL
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	a, _, err := d.ns.metaResolve(ctx, rt.me, rel, false)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) {
			return unix.Stat_t{}, errFUSETimeout
		}
		return unix.Stat_t{}, err
	}
	return engineUnixStat(a), nil
}
func (d *Drainer) resolveNoFollow(ctx context.Context, rt drainRoute, name string) (EngineMetaAttr, NodeRef, error) {
	rel, err := d.engineRel(name)
	if err != nil {
		return EngineMetaAttr{}, NodeRef{}, syscall.EINVAL
	}
	a, ref, err := d.ns.metaResolve(ctx, rt.me, rel, false)
	if err != nil {
		return EngineMetaAttr{}, NodeRef{}, err
	}
	if a.Mode&fs.ModeSymlink != 0 {
		return EngineMetaAttr{}, NodeRef{}, syscall.ELOOP
	}
	if ref.Ino == 0 {
		return EngineMetaAttr{}, NodeRef{}, syscall.EIO
	}
	return a, ref, nil
}
func (d *Drainer) nsCreateExclusive(rt drainRoute, name string, mode uint16) (drainWriteFile, EngineMetaAttr, error) {
	if !rt.active() {
		return openOSWriteFile(d.backendPath(name), os.O_RDWR|os.O_CREATE|os.O_EXCL, os.FileMode(mode&0o7777))
	}
	rel, err := d.engineRel(name)
	if err != nil {
		return nil, EngineMetaAttr{}, syscall.EINVAL
	}
	ctx, cancel := writeCtx()
	defer cancel()
	parent, base, err := d.ns.writeParent(ctx, rt.me, rel)
	if err != nil {
		return nil, EngineMetaAttr{}, err
	}
	h, a, err := rt.we.Create(ctx, parent, base, mode&0o7777, wire.CreateFlagExcl)
	if err != nil {
		return nil, EngineMetaAttr{}, err
	}
	return finishEngineWrite(rt, path.Join(parent.RelPath, base), h, a)
}
func (d *Drainer) nsOpenWriteNoFollow(rt drainRoute, name string, flags uint32) (drainWriteFile, EngineMetaAttr, error) {
	if !rt.active() {
		osFlags := os.O_RDWR | syscall.O_NOFOLLOW
		if flags&wire.OpenFlagTrunc != 0 {
			osFlags |= os.O_TRUNC
		}
		return openOSWriteFile(d.backendPath(name), osFlags, 0)
	}
	ctx, cancel := writeCtx()
	defer cancel()
	a, ref, err := d.resolveNoFollow(ctx, rt, name)
	if err != nil {
		return nil, EngineMetaAttr{}, err
	}
	if !a.Mode.IsRegular() {
		return nil, EngineMetaAttr{}, notRegular(a.Mode)
	}
	h, wa, err := rt.we.OpenWrite(ctx, ref, flags)
	if err != nil {
		return nil, EngineMetaAttr{}, err
	}
	return finishEngineWrite(rt, ref.RelPath, h, wa)
}
func (d *Drainer) nsCreateOrOpenWrite(rt drainRoute, name string, mode uint16) (drainWriteFile, EngineMetaAttr, error) {
	if !rt.active() {
		return openOSWriteFile(d.backendPath(name), os.O_RDWR|os.O_CREATE, os.FileMode(mode&0o7777))
	}
	if f, a, err := d.nsCreateExclusive(rt, name, mode); err == nil || !errors.Is(err, os.ErrExist) {
		return f, a, err
	}
	return d.nsOpenWriteNoFollow(rt, name, wire.OpenFlagWrite)
}
func (d *Drainer) nsRename(rt drainRoute, oldPath, newPath string, flags uint32) error {
	return d.nsRenameChecked(rt, oldPath, newPath, flags, nil)
}

// nsRenameChecked is nsRename with check directly before each rename call (renameGuess).
func (d *Drainer) nsRenameChecked(rt drainRoute, oldPath, newPath string, flags uint32, check func() error) error {
	if !rt.active() {
		oldP, newP := d.backendPath(oldPath), d.backendPath(newPath)
		if d.fuseRoot != "" {
			oldRel, err := d.engineRel(oldPath)
			if err != nil {
				return &os.LinkError{Op: "rename", Old: oldP, New: newP, Err: err}
			}
			newRel, err := d.engineRel(newPath)
			if err != nil {
				return &os.LinkError{Op: "rename", Old: oldP, New: newP, Err: err}
			}
			ensurePinnedRoot(d.fuseRoot)
			oldP, newP = filepath.Join(d.fuseRoot, oldRel), filepath.Join(d.fuseRoot, newRel)
		}
		if err := checked(check); err != nil {
			return err
		}
		if flags&wire.RenameFlagNoReplace != 0 {
			return drainRenameNoReplace(oldP, newP)
		}
		return drainRenameReplace(oldP, newP)
	}
	oldRel, err := d.engineRel(oldPath)
	if err != nil {
		return syscall.EINVAL
	}
	newRel, err := d.engineRel(newPath)
	if err != nil {
		return syscall.EINVAL
	}
	ctx, cancel := writeCtx()
	defer cancel()
	return whenFree(ctx, func() error {
		op, ob, err := d.ns.writeParent(ctx, rt.me, oldRel)
		if err != nil {
			return err
		}
		np, nb, err := d.ns.writeParent(ctx, rt.me, newRel)
		if err != nil {
			return err
		}
		if err := checked(check); err != nil {
			return err
		}
		return rt.we.Rename(ctx, op, ob, np, nb, flags)
	})
}
func (d *Drainer) nsChmodNoFollow(rt drainRoute, name string, mode uint16) error {
	if !rt.active() {
		return chmodNoFollow(d.backendPath(name), uint32(mode&0o7777), nil)
	}
	ctx, cancel := writeCtx()
	defer cancel()
	_, ref, err := d.resolveNoFollow(ctx, rt, name)
	if err != nil {
		return err
	}
	return rt.setAttr(mutationOpTimeout(), ref, EngineSetAttr{Set: wire.SetAttrMode, Mode: mode & 0o7777})
}
func (d *Drainer) nsReadDir(rt drainRoute, dirPath string) ([]os.DirEntry, error) {
	if !rt.active() {
		return os.ReadDir(d.backendPath(dirPath))
	}
	var rel string
	if dirPath != "" && dirPath != "." && dirPath != "/" &&
		(d.fuseRoot == "" || strings.TrimRight(dirPath, "/") != strings.TrimRight(d.fuseRoot, "/")) {
		var err error
		if rel, err = d.engineRel(dirPath); err != nil {
			return nil, syscall.EINVAL
		}
	}
	ctx, cancel := writeCtx()
	defer cancel()
	return d.ns.metaReadDir(ctx, rt.me, rel)
}
func (d *Drainer) nsHashFile(rt drainRoute, name string) ([]byte, int64, error) {
	if !rt.active() {
		return hashSpoolFile(d.backendPath(name))
	}
	f, err := d.nsOpenRead(rt, name)
	if err != nil {
		return nil, 0, fmt.Errorf("hashSpoolFile: open: %w", err)
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.CopyBuffer(h, io.NewSectionReader(f, 0, math.MaxInt64), make([]byte, 1<<20))
	if err != nil {
		return nil, n, fmt.Errorf("hashSpoolFile: read: %w", err)
	}
	return h.Sum(nil), n, nil
}

func dirRelFromNFSPath(nfsPath string) string {
	dir := filepath.Dir(strings.TrimPrefix(nfsPath, "/"))
	if dir == "." || dir == "/" {
		return ""
	}
	return dir
}
