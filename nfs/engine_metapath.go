package nfs

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path"
	"strings"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/metrics"
	"golang.org/x/sys/unix"
)

// Engine-direct step 4 (Issue #120): the read-only metadata paths of the
// handler (lstat, stat, readdir, readlink, statfs of a mirror miss) run over
// MetaEngine when the engine speaks meta RPC (or reads no mount at all), and
// over the hidden FUSE mount otherwise, unchanged.

const (
	maxSymlinkHops = 8
	fsStatTTL      = 5 * time.Second
)

// metaEngine is h's engine as a MetaEngine (nil: none).
func (h *JuiceMountHandler) metaEngine() MetaEngine {
	if h == nil || h.engine == nil {
		return nil
	}
	me, _ := h.engine.(MetaEngine)
	return me
}

// metaRoute is the MetaEngine the metadata ops use now; nil keeps the FUSE path.
// A FUSE-backed engine (FUSEEngine, HybridEngine) routes only while its door
// answers meta: a HybridEngine with the door up for reads reports UsesFUSE false,
// but without meta RPC its metadata must stay on the mount, as before.
func (h *JuiceMountHandler) metaRoute() MetaEngine {
	me := h.metaEngine()
	if me == nil {
		return nil
	}
	caps := h.engine.Caps()
	if caps.SupportsMetaRPC {
		return me
	}
	switch h.engine.(type) {
	case *FUSEEngine, *HybridEngine:
		return nil
	}
	if !caps.UsesFUSE {
		return me
	}
	return nil
}

// metaRef names rel for the engine: the mirror's real inode when it has one
// (a synthetic inode is never sent: Ino 0 lets the engine resolve the path).
func (h *JuiceMountHandler) metaRef(rel string) NodeRef {
	rel = strings.Trim(path.Clean("/"+rel), "/")
	if rel == "" {
		return NodeRef{Ino: directRootInode}
	}
	ref := NodeRef{RelPath: rel}
	if h.store != nil {
		if e := h.store.LookupByPath(rel); e != nil && !syntheticInode(e.Inode) {
			ref.Ino = e.Inode
		}
	}
	return ref
}

func metaTimedOut(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errFUSETimeout)
}

// metaStat is stat (follow) or lstat of rel through me. A followed symlink
// resolves inside the volume only: an absolute or escaping target is ENOENT.
func (h *JuiceMountHandler) metaStat(ctx context.Context, me MetaEngine, rel string, follow bool) (os.FileInfo, error) {
	name := path.Base("/" + strings.Trim(rel, "/"))
	cur := rel
	for hops := 0; ; hops++ {
		ref := h.metaRef(cur)
		a, err := me.Stat(ctx, ref)
		if err != nil {
			return nil, err
		}
		if !follow || a.Mode&fs.ModeSymlink == 0 {
			return engineFileInfo{name: name, a: a}, nil
		}
		if hops >= maxSymlinkHops {
			return nil, syscall.ELOOP
		}
		target, err := me.Readlink(ctx, ref)
		if err != nil {
			return nil, err
		}
		if strings.HasPrefix(target, "/") {
			return nil, syscall.ENOENT
		}
		if cur = path.Join(path.Dir("/"+strings.Trim(cur, "/")), target); cur == ".." || strings.HasPrefix(cur, "../") {
			return nil, syscall.ENOENT
		}
	}
}

// metaStatBounded is metaStat bounded by timeout.
func (h *JuiceMountHandler) metaStatBounded(me MetaEngine, rel string, follow bool, timeout time.Duration) (os.FileInfo, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return h.metaStat(ctx, me, rel, follow)
}

// lstatRel is lstatWithTimeout of rel: engine-routed or on the mount.
func (h *JuiceMountHandler) lstatRel(src metrics.FUSESource, rel string, timeout time.Duration) (os.FileInfo, bool) {
	me := h.metaRoute()
	if me == nil {
		return lstatWithTimeout(src, path.Join(h.fusePath, rel), timeout)
	}
	fi, err := h.metaStatBounded(me, rel, false, timeout)
	return fi, !metaTimedOut(err)
}

// statRel is statWithTimeout of rel (follows a symlink).
func (h *JuiceMountHandler) statRel(src metrics.FUSESource, rel string, timeout time.Duration) (os.FileInfo, error, bool) {
	me := h.metaRoute()
	if me == nil {
		return statWithTimeout(src, path.Join(h.fusePath, rel), timeout)
	}
	fi, err := h.metaStatBounded(me, rel, true, timeout)
	return fi, err, !metaTimedOut(err)
}

// lstatNotExistRel is lstatNotExistWithTimeout of rel.
func (h *JuiceMountHandler) lstatNotExistRel(src metrics.FUSESource, rel string, timeout time.Duration) (isNotExist, ok bool) {
	me := h.metaRoute()
	if me == nil {
		return lstatNotExistWithTimeout(src, path.Join(h.fusePath, rel), timeout)
	}
	_, err := h.metaStatBounded(me, rel, false, timeout)
	return os.IsNotExist(err), !metaTimedOut(err)
}

// lstatErr is os.Lstat of rel (a mutation's probe), engine-routed when it applies.
func (h *JuiceMountHandler) lstatErr(rel string) (os.FileInfo, error) {
	if me := h.metaRoute(); me != nil {
		return h.metaStatBounded(me, rel, false, fuseStatTimeout())
	}
	return os.Lstat(path.Join(h.fusePath, rel))
}

// readDirRel is readDirBounded of rel: the whole listing, paged through the engine.
func (h *JuiceMountHandler) readDirRel(src metrics.FUSESource, rel string, timeout time.Duration, gate chan struct{}) ([]os.DirEntry, error, bool, <-chan struct{}) {
	me := h.metaRoute()
	if me == nil {
		return readDirBounded(src, path.Join(h.fusePath, rel), timeout, gate)
	}
	ctx, cancel := context.WithTimeout(context.Background(), max(timeout, fuseReadTimeout()))
	defer cancel()
	ents, err := h.metaReadDir(ctx, me, rel)
	if metaTimedOut(err) {
		return nil, nil, false, nil
	}
	return ents, err, true, nil
}

func (h *JuiceMountHandler) metaReadDir(ctx context.Context, me MetaEngine, rel string) ([]os.DirEntry, error) {
	ref := h.metaRef(rel)
	var (
		out       []os.DirEntry
		off, verf uint64
		afterName string
	)
	for {
		page, err := me.ReadDir(ctx, ref, true, off, maxMetaDirEntries, verf, afterName)
		if err != nil {
			return nil, err
		}
		for _, e := range page.Entries {
			out = append(out, engineDirEntry{e})
		}
		if page.EOF {
			return out, nil
		}
		if len(page.Entries) == 0 && page.NextOffset <= off { // no progress: never loop
			return nil, syscall.EIO
		}
		off, verf, afterName = page.NextOffset, page.CookieVerf, ""
		if verf == 0 && len(page.Entries) > 0 { // no snapshot: resume by name
			afterName = page.Entries[len(page.Entries)-1].Name
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
}

// readlinkRel is os.Readlink of rel.
func (h *JuiceMountHandler) readlinkRel(rel string) (string, error) {
	if me := h.metaRoute(); me != nil {
		ctx, cancel := context.WithTimeout(context.Background(), fuseStatTimeout())
		defer cancel()
		return me.Readlink(ctx, h.metaRef(rel))
	}
	return os.Readlink(path.Join(h.fusePath, rel))
}

type fsStatSnap struct {
	s  EngineStatFS
	at time.Time
}

// engineStatFS is the volume's space from the engine, cached a few seconds.
func (h *JuiceMountHandler) engineStatFS() (EngineStatFS, bool) {
	me := h.metaRoute()
	if me == nil {
		return EngineStatFS{}, false
	}
	if c := h.fsStat.Load(); c != nil && time.Since(c.at) < fsStatTTL {
		return c.s, true
	}
	ctx, cancel := context.WithTimeout(context.Background(), fuseStatTimeout())
	defer cancel()
	s, err := me.StatFS(ctx)
	if err != nil || s.Total == 0 {
		return EngineStatFS{}, false
	}
	h.fsStat.Store(&fsStatSnap{s: s, at: time.Now()})
	return s, true
}

// engineFileInfo is an engine attribute as an os.FileInfo; Sys is a *syscall.Stat_t.
type engineFileInfo struct {
	name string
	a    EngineMetaAttr
}

func (i engineFileInfo) Name() string       { return i.name }
func (i engineFileInfo) Size() int64        { return i.a.Size }
func (i engineFileInfo) Mode() fs.FileMode  { return i.a.Mode }
func (i engineFileInfo) ModTime() time.Time { return i.a.Mtime }
func (i engineFileInfo) IsDir() bool        { return i.a.Mode.IsDir() }
func (i engineFileInfo) Sys() any           { return engineStatT(i.a) }

// engineDirEntry is a listing entry; Info costs no call.
type engineDirEntry struct{ e EngineDirEntry }

func (d engineDirEntry) Name() string      { return d.e.Name }
func (d engineDirEntry) IsDir() bool       { return d.e.Mode.IsDir() }
func (d engineDirEntry) Type() fs.FileMode { return d.e.Mode.Type() }
func (d engineDirEntry) Info() (fs.FileInfo, error) {
	if d.e.Attr != nil {
		return engineFileInfo{name: d.e.Name, a: *d.e.Attr}, nil
	}
	return engineFileInfo{name: d.e.Name, a: EngineMetaAttr{EngineAttr: EngineAttr{Ino: d.e.Ino, Mode: d.e.Mode}}}, nil
}

// engineStMode is st_mode of m (fuseFileMode's inverse).
func engineStMode(m fs.FileMode) uint32 {
	v := uint32(m.Perm())
	switch {
	case m&fs.ModeDir != 0:
		v |= unix.S_IFDIR
	case m&fs.ModeSymlink != 0:
		v |= unix.S_IFLNK
	case m&fs.ModeNamedPipe != 0:
		v |= unix.S_IFIFO
	case m&fs.ModeSocket != 0:
		v |= unix.S_IFSOCK
	case m&fs.ModeCharDevice != 0:
		v |= unix.S_IFCHR
	case m&fs.ModeDevice != 0:
		v |= unix.S_IFBLK
	default:
		v |= unix.S_IFREG
	}
	for f, bit := range map[fs.FileMode]uint32{fs.ModeSetuid: unix.S_ISUID, fs.ModeSetgid: unix.S_ISGID, fs.ModeSticky: unix.S_ISVTX} {
		if m&f != 0 {
			v |= bit
		}
	}
	return v
}

func engineTimespec(t time.Time) syscall.Timespec {
	if t.IsZero() {
		return syscall.Timespec{}
	}
	return syscall.NsecToTimespec(t.UnixNano())
}
