package nfs

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"golang.org/x/sys/unix"
)

// MetaEngine is the metadata side of engine-direct step 4 (Issue #120), over
// RPC when EngineCaps.SupportsMetaRPC. Every method refuses a synthetic inode
// with EINVAL, answers os.ErrClosed after Close, and ESTALE when a path now
// names another inode than ref.Ino.
type MetaEngine interface {
	Stat(ctx context.Context, ref NodeRef) (EngineMetaAttr, error)
	Lookup(ctx context.Context, parent NodeRef, name string) (EngineMetaAttr, error)
	ReadDir(ctx context.Context, dir NodeRef, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName string) (EngineReadDirPage, error)
	Readlink(ctx context.Context, ref NodeRef) (string, error)
	StatFS(ctx context.Context) (EngineStatFS, error)
}

var _, _ MetaEngine = (*FUSEEngine)(nil), (*HybridEngine)(nil)

// EngineMetaAttr is EngineAttr plus the owner, link count and access time.
type EngineMetaAttr struct {
	EngineAttr
	Uid, Gid, Nlink uint32
	Atime           time.Time
}

func unixTimespecNonZero(ts unix.Timespec) time.Time {
	sec, nsec := ts.Unix()
	if sec <= 0 && nsec <= 0 {
		return time.Time{}
	}
	return time.Unix(sec, nsec)
}

// EngineDirEntry is one directory entry; Attr is set only for a plus listing.
type EngineDirEntry struct {
	Name string
	Ino  uint64
	Mode fs.FileMode
	Attr *EngineMetaAttr
}

// EngineReadDirPage is one page of a listing. NextOffset resumes it; CookieVerf
// is the engine's snapshot cookie (0: none, resume by name).
type EngineReadDirPage struct {
	Entries    []EngineDirEntry
	NextOffset uint64
	CookieVerf uint64
	EOF        bool
}

// EngineStatFS is the volume's space in bytes and its inode counters.
type EngineStatFS struct{ Total, Avail, IUsed, IAvail uint64 }

const maxMetaDirEntries = 4096 // most entries of one ReadDir page

var fuseLstat = unix.Lstat // tests wedge it

// fuseCall runs fn off the caller's goroutine, bounded by ctx and d (a wedged mount cannot hang it).
func fuseCall[T any](ctx context.Context, d time.Duration, fn func() (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil { // an ended ctx starts no call
		return zero, err
	}
	type result struct {
		v   T
		err error
	}
	ch := make(chan result, 1)
	go func() { v, err := fn(); ch <- result{v, err} }()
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

// lstatMeta is one bounded lstat (no symlink followed) behind the identity gate.
func (e *FUSEEngine) lstatMeta(ctx context.Context, full string) (EngineMetaAttr, error) {
	lstat := fuseLstat // read here: a call that outlives its caller must not race a test's restore
	st, err := fuseCall(ctx, fuseStatTimeout(), func() (unix.Stat_t, error) {
		var st unix.Stat_t
		err := lstat(full, &st)
		return st, err
	})
	if err != nil {
		if errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENOTDIR) { // a plain folder in place of the mount says this: no answer
			if gerr := e.rootGate(ctx); gerr != nil {
				err = gerr
			}
		}
		return EngineMetaAttr{}, err
	}
	a := EngineMetaAttr{
		EngineAttr: EngineAttr{Ino: uint64(st.Ino), Dev: uint64(st.Dev), Mode: fuseFileMode(uint32(st.Mode)), //nolint:unconvert // int32 on Darwin
			Size: st.Size, Mtime: time.Unix(st.Mtim.Unix()), Ctime: unixTimespecNonZero(st.Ctim)},
		Uid: uint32(st.Uid), Gid: uint32(st.Gid), Nlink: uint32(st.Nlink), //nolint:unconvert // uint16 on Darwin
		Atime: time.Unix(st.Atim.Unix()),
	}
	if err := pin.FUSEIdentityCheckDev(a.Dev); err != nil {
		return EngineMetaAttr{}, err
	}
	return a, nil
}

// rootGate refuses a plain folder that stands in for a missing mount.
func (e *FUSEEngine) rootGate(ctx context.Context) error {
	dev, err := fuseCall(ctx, fuseStatTimeout(), func() (uint64, error) {
		var st unix.Stat_t
		err := unix.Stat(e.root, &st)
		return uint64(st.Dev), err //nolint:unconvert // int32 on Darwin
	})
	if err != nil {
		return err
	}
	return pin.FUSEIdentityCheckDev(dev)
}

// metaTarget checks the engine and ref and maps ref under the mount.
func (e *FUSEEngine) metaTarget(ctx context.Context, ref NodeRef) (string, error) {
	if err := e.live(ctx); err != nil {
		return "", err
	}
	if err := checkEngineRef(ref); err != nil {
		return "", err
	}
	return e.fusePathOf(ref)
}

// statRef lstats ref; a path now naming another inode than ref.Ino: ESTALE.
func (e *FUSEEngine) statRef(ctx context.Context, ref NodeRef) (EngineMetaAttr, string, error) {
	full, err := e.metaTarget(ctx, ref)
	if err != nil {
		return EngineMetaAttr{}, "", err
	}
	a, err := e.lstatMeta(ctx, full)
	if err == nil && ref.Ino != 0 && a.Ino != ref.Ino {
		return EngineMetaAttr{}, "", syscall.ESTALE
	}
	return a, full, err
}

func (e *FUSEEngine) Stat(ctx context.Context, ref NodeRef) (EngineMetaAttr, error) {
	a, _, err := e.statRef(ctx, ref)
	return a, err
}

func validMetaName(name string) bool {
	return name != "" && name != ".." && !strings.ContainsRune(name, '/') && strings.IndexByte(name, 0) < 0
}

func (e *FUSEEngine) Lookup(ctx context.Context, parent NodeRef, name string) (EngineMetaAttr, error) {
	err := e.live(ctx) // checks in this order: closed, synthetic inode, bad name
	if err == nil {
		err = checkEngineRef(parent)
	}
	if err == nil && name != "." && !validMetaName(name) {
		err = syscall.EINVAL
	}
	if err != nil {
		return EngineMetaAttr{}, err
	}
	pa, full, err := e.statRef(ctx, parent) // lstat: a symlink parent is no directory
	if err != nil {
		return EngineMetaAttr{}, err
	}
	if !pa.Mode.IsDir() {
		return EngineMetaAttr{}, syscall.ENOTDIR
	}
	if name == "." {
		return pa, nil
	}
	return e.lstatMeta(ctx, filepath.Join(full, name))
}

// ReadDir lists dir in byte order of name; a page resumes by offset or by afterName
// (strictly greater). No snapshot cookie: CookieVerf is 0. Every entry costs one
// lstat, for its inode; one that vanished meanwhile is skipped.
func (e *FUSEEngine) ReadDir(ctx context.Context, dir NodeRef, plus bool, offset uint64, maxEntries uint32, _ uint64, afterName string) (EngineReadDirPage, error) {
	da, full, err := e.statRef(ctx, dir)
	if err != nil {
		return EngineReadDirPage{}, err
	}
	if !da.Mode.IsDir() {
		return EngineReadDirPage{}, syscall.ENOTDIR
	}
	names, err := fuseCall(ctx, fuseReadTimeout(), func() ([]string, error) {
		f, err := os.Open(full)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		return f.Readdirnames(-1) // never "." or ".."
	})
	if err != nil {
		return EngineReadDirPage{}, err
	}
	slices.Sort(names)
	names = slices.Compact(names)
	start := len(names)
	if afterName != "" {
		start = sort.Search(len(names), func(i int) bool { return names[i] > afterName })
	} else if offset < uint64(len(names)) {
		start = int(offset)
	}
	if maxEntries == 0 || maxEntries > maxMetaDirEntries {
		maxEntries = maxMetaDirEntries
	}
	page := EngineReadDirPage{}
	i := start
	for ; i < len(names) && len(page.Entries) < int(maxEntries); i++ {
		if err := e.live(ctx); err != nil {
			return EngineReadDirPage{}, err
		}
		a, err := e.lstatMeta(ctx, filepath.Join(full, names[i]))
		if err == syscall.ENOENT {
			continue
		}
		if err != nil {
			return EngineReadDirPage{}, err
		}
		ent := EngineDirEntry{Name: names[i], Ino: a.Ino, Mode: a.Mode}
		if plus {
			ent.Attr = &a
		}
		page.Entries = append(page.Entries, ent)
	}
	page.NextOffset, page.EOF = uint64(i), i >= len(names) // vanished entries count as consumed
	return page, nil
}

func (e *FUSEEngine) Readlink(ctx context.Context, ref NodeRef) (string, error) {
	a, full, err := e.statRef(ctx, ref)
	if err != nil {
		return "", err
	}
	if a.Mode&fs.ModeSymlink == 0 {
		return "", syscall.EINVAL
	}
	return fuseCall(ctx, fuseStatTimeout(), func() (string, error) { return os.Readlink(full) })
}

// StatFS reports the mount root's space; a plain folder standing in for a
// missing mount is refused, never reported as the volume.
func (e *FUSEEngine) StatFS(ctx context.Context) (EngineStatFS, error) {
	if err := e.live(ctx); err != nil {
		return EngineStatFS{}, err
	}
	if err := e.rootGate(ctx); err != nil {
		return EngineStatFS{}, err
	}
	return fuseCall(ctx, fuseStatTimeout(), func() (EngineStatFS, error) {
		var st unix.Statfs_t
		if err := unix.Statfs(e.root, &st); err != nil {
			return EngineStatFS{}, err
		}
		var bs uint64
		if st.Bsize > 0 {
			bs = uint64(st.Bsize) //nolint:unconvert // int64 or uint32
		}
		out := EngineStatFS{Total: satMul(uint64(st.Blocks), bs), Avail: satMul(uint64(st.Bavail), bs), IAvail: uint64(st.Ffree)} //nolint:unconvert
		out.IUsed = uint64(st.Files - min(st.Files, st.Ffree))                                                                    //nolint:unconvert
		return out, nil
	})
}

// satMul is a*b, or MaxUint64 when that overflows.
func satMul(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi != 0 {
		return math.MaxUint64
	}
	return lo
}

// wireTypeToFileMode maps a wire type to the type bits of an fs.FileMode.
func wireTypeToFileMode(t uint8) fs.FileMode {
	if m := wireTypes[t]; m != 0 {
		return fuseFileMode(m)
	}
	return fs.ModeIrregular
}

func wireAttrToEngineMetaAttr(a wire.Attr) EngineMetaAttr {
	var atime time.Time
	if a.Atime > 0 {
		atime = time.Unix(0, a.Atime)
	}
	return EngineMetaAttr{EngineAttr: wireAttrToEngineAttr(a), Uid: a.Uid, Gid: a.Gid, Nlink: a.Nlink, Atime: atime}
}

// metaEnd: the error ending a failed door call (a helper answer, an ended ctx); nil: the FUSE answers.
func metaEnd(ctx context.Context, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	if d, ok := ctx.Deadline(); ok && time.Until(d) <= 0 { // passed, though ctx.Err() does not show it yet
		return context.DeadlineExceeded
	}
	if out, done := answered(ctx, err); done {
		return mapErr(out)
	}
	return nil
}

// fuseRoot clears the inode of the volume root before a FUSE fallback: the
// mount's own root inode need not be 1, and the mount root is gated by
// lstatMeta already.
func fuseRoot(ref NodeRef) NodeRef {
	if ref.RelPath == "" && ref.Ino == directRootInode {
		ref.Ino = 0
	}
	return ref
}

func (e *HybridEngine) Stat(ctx context.Context, ref NodeRef) (EngineMetaAttr, error) {
	if err := e.checkRef(ctx, ref); err != nil {
		return EngineMetaAttr{}, err
	}
	if cl := e.metaClient(); cl != nil && ref.Ino != 0 {
		a, err := attrCtx(ctx, cl, ref.Ino)
		if err == nil {
			return wireAttrToEngineMetaAttr(a), nil
		}
		if out := metaEnd(ctx, err); out != nil {
			return EngineMetaAttr{}, out
		}
	}
	return e.fuse.Stat(ctx, fuseRoot(ref))
}

func (e *HybridEngine) Lookup(ctx context.Context, parent NodeRef, name string) (EngineMetaAttr, error) {
	if err := e.checkRef(ctx, parent); err != nil {
		return EngineMetaAttr{}, err
	}
	if name == "." {
		a, err := e.Stat(ctx, parent)
		if err == nil && !a.Mode.IsDir() {
			return EngineMetaAttr{}, syscall.ENOTDIR
		}
		return a, err
	}
	if !validMetaName(name) {
		return EngineMetaAttr{}, syscall.EINVAL
	}
	if cl := e.metaClient(); cl != nil && parent.Ino != 0 {
		a, err := cl.Lookup(ctx, parent.Ino, name)
		if err == nil {
			return wireAttrToEngineMetaAttr(a), nil
		}
		if out := metaEnd(ctx, err); out != nil {
			return EngineMetaAttr{}, out
		}
	}
	return e.fuse.Lookup(ctx, fuseRoot(parent), name)
}

func (e *HybridEngine) ReadDir(ctx context.Context, dir NodeRef, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName string) (EngineReadDirPage, error) {
	if err := e.checkRef(ctx, dir); err != nil {
		return EngineReadDirPage{}, err
	}
	if cl := e.metaClient(); cl != nil && dir.Ino != 0 {
		r, err := cl.ReadDir(ctx, dir.Ino, plus, offset, maxEntries, cookieVerf, []byte(afterName)) // "" is omitted on the wire
		if err == nil {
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
		}
		if out := metaEnd(ctx, err); out != nil {
			return EngineReadDirPage{}, out
		}
	}
	return e.fuse.ReadDir(ctx, fuseRoot(dir), plus, offset, maxEntries, cookieVerf, afterName)
}

func (e *HybridEngine) Readlink(ctx context.Context, ref NodeRef) (string, error) {
	if err := e.checkRef(ctx, ref); err != nil {
		return "", err
	}
	if cl := e.metaClient(); cl != nil && ref.Ino != 0 {
		target, err := cl.Readlink(ctx, ref.Ino)
		if err == nil {
			return target, nil
		}
		if out := metaEnd(ctx, err); out != nil {
			return "", out
		}
	}
	return e.fuse.Readlink(ctx, fuseRoot(ref))
}

func (e *HybridEngine) StatFS(ctx context.Context) (EngineStatFS, error) {
	if err := e.live(ctx); err != nil {
		return EngineStatFS{}, err
	}
	if cl := e.metaClient(); cl != nil {
		r, err := cl.StatFS(ctx)
		if err == nil {
			return EngineStatFS{Total: r.Total, Avail: r.Avail, IUsed: r.IUsed, IAvail: r.IAvail}, nil
		}
		if out := metaEnd(ctx, err); out != nil {
			return EngineStatFS{}, out
		}
	}
	return e.fuse.StatFS(ctx)
}
