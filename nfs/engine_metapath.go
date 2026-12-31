package nfs

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"os"
	"path"
	"slices"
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

func metaTimedOut(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errFUSETimeout)
}

// metaSegments splits a path or symlink target; empty and "." segments vanish.
func metaSegments(p string) []string {
	var out []string
	for _, s := range strings.Split(p, "/") {
		if s != "" && s != "." {
			out = append(out, s)
		}
	}
	return out
}

// metaResolve walks rel from the root inode with me.Lookup, so every name is
// bound live (a mirror inode may be stale) and every call has a parent inode
// (a HybridEngine sends those over its door). Symlinks in the middle are always
// followed, the last one only with followFinal; all share maxSymlinkHops. A
// target that is empty, absolute, holds a NUL or climbs above the root names
// nothing in the volume: ENOENT. It returns the node's attributes and its ref
// (live inode, symlink-free RelPath).
func (h *JuiceMountHandler) metaResolve(ctx context.Context, me MetaEngine, rel string, followFinal bool) (EngineMetaAttr, NodeRef, error) {
	// One round trip when the engine can (engine_direct_path.go). The walk
	// below stays for what it cannot: a symbolic link on the way, for example.
	if a, ref, done, err := h.metaResolveOnce(ctx, me, rel, followFinal); done {
		return a, ref, err
	}
	type node struct {
		name string
		a    EngineMetaAttr
	}
	stack := []node{{a: EngineMetaAttr{EngineAttr: EngineAttr{Ino: directRootInode, Mode: fs.ModeDir}}}}
	stackPath := func(extra ...string) string {
		var names []string
		for _, n := range stack[1:] {
			names = append(names, n.name)
		}
		return strings.Join(append(names, extra...), "/")
	}
	// needDir holds the len(todo) at which the node just reached must be a
	// directory: a symlink target that ends in "/" or "/." says so.
	todo, hops, needDir := metaSegments(path.Clean("/"+rel)), 0, []int(nil)
	for len(todo) > 0 {
		seg := todo[0]
		todo = todo[1:]
		top := stack[len(stack)-1].a
		if !top.Mode.IsDir() { // "file/.." is no path either
			return EngineMetaAttr{}, NodeRef{}, syscall.ENOTDIR
		}
		if seg == ".." {
			if len(stack) == 1 {
				return EngineMetaAttr{}, NodeRef{}, syscall.ENOENT
			}
			stack = stack[:len(stack)-1]
			continue
		}
		a, err := me.Lookup(ctx, NodeRef{Ino: top.Ino, RelPath: stackPath()}, seg)
		if err != nil {
			return EngineMetaAttr{}, NodeRef{}, err
		}
		if a.Mode&fs.ModeSymlink == 0 || (len(todo) == 0 && !followFinal) {
			if !a.Mode.IsDir() && slices.Contains(needDir, len(todo)) {
				return EngineMetaAttr{}, NodeRef{}, syscall.ENOTDIR
			}
			needDir = slices.DeleteFunc(needDir, func(n int) bool { return n >= len(todo) }) // spent
			stack = append(stack, node{seg, a})
			continue
		}
		if hops++; hops > maxSymlinkHops {
			return EngineMetaAttr{}, NodeRef{}, syscall.ELOOP
		}
		target, err := me.Readlink(ctx, NodeRef{Ino: a.Ino, RelPath: stackPath(seg)})
		if err != nil {
			return EngineMetaAttr{}, NodeRef{}, err
		}
		if target == "" || target[0] == '/' || strings.IndexByte(target, 0) >= 0 {
			return EngineMetaAttr{}, NodeRef{}, syscall.ENOENT
		}
		if target == "." || strings.HasSuffix(target, "/") || strings.HasSuffix(target, "/.") {
			needDir = append(needDir, len(todo))
		}
		todo = append(metaSegments(target), todo...)
	}
	top := stack[len(stack)-1].a
	ref := NodeRef{Ino: top.Ino, RelPath: stackPath()}
	if len(stack) == 1 { // the root's own attributes
		top, err := me.Stat(ctx, ref)
		ref.Ino = top.Ino
		return top, ref, err
	}
	return top, ref, nil
}

// metaStat is stat (follow) or lstat of rel through me.
func (h *JuiceMountHandler) metaStat(ctx context.Context, me MetaEngine, rel string, follow bool) (os.FileInfo, error) {
	a, _, err := h.metaResolve(ctx, me, rel, follow)
	if err != nil {
		return nil, err
	}
	return engineFileInfo{name: path.Base("/" + strings.Trim(rel, "/")), a: a}, nil
}

// metaStatBounded is metaStat bounded by timeout.
func (h *JuiceMountHandler) metaStatBounded(me MetaEngine, rel string, follow bool, timeout time.Duration) (os.FileInfo, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return h.metaStat(ctx, me, rel, follow)
}

// lstatRel is lstatWithTimeout of rel: engine-routed or on the mount. Routed,
// ok is false for anything but an answer or a plain "not there" (a timeout, a
// helper that is down): the caller must not take that for a gone file.
func (h *JuiceMountHandler) lstatRel(src metrics.FUSESource, rel string, timeout time.Duration) (os.FileInfo, bool) {
	return h.lstatWith(h.metaRoute(), src, rel, timeout)
}

// lstatWith runs lstat on the exact MetaEngine the caller captured (me), or on
// the FUSE mount when me == nil. Callers that rely on the result coming from a
// direct (non-FUSE-cached) route must capture me := h.metaRoute() once and pass
// it here so a route change mid-call cannot silently fall back to FUSE.
func (h *JuiceMountHandler) lstatWith(me MetaEngine, src metrics.FUSESource, rel string, timeout time.Duration) (os.FileInfo, bool) {
	if me == nil {
		return lstatWithTimeout(src, path.Join(h.fusePath, rel), timeout)
	}
	fi, err := h.metaStatBounded(me, rel, false, timeout)
	return fi, err == nil || os.IsNotExist(err) || errors.Is(err, syscall.ENOTDIR)
}

// lstatErrRel is lstatRel with the error.
func (h *JuiceMountHandler) lstatErrRel(src metrics.FUSESource, rel string, timeout time.Duration) (os.FileInfo, error, bool) {
	me := h.metaRoute()
	if me == nil {
		return lstatErrWithTimeout(src, path.Join(h.fusePath, rel), timeout)
	}
	fi, err := h.metaStatBounded(me, rel, false, timeout)
	return fi, err, !metaTimedOut(err)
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
	return h.lstatNotExistWith(h.metaRoute(), src, rel, timeout)
}

// lstatNotExistWith runs on the engine the caller saw (me) even if the route
// has changed since: a caller that gated on the route must not fall onto the
// mount ungated.
func (h *JuiceMountHandler) lstatNotExistWith(me MetaEngine, src metrics.FUSESource, rel string, timeout time.Duration) (isNotExist, ok bool) {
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
	return h.readDirWith(h.metaRoute(), src, rel, timeout, gate)
}

// readDirWith is readDirRel on the engine the caller saw (see lstatNotExistWith).
func (h *JuiceMountHandler) readDirWith(me MetaEngine, src metrics.FUSESource, rel string, timeout time.Duration, gate chan struct{}) ([]os.DirEntry, error, bool, <-chan struct{}) {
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
	a, ref, err := h.metaResolve(ctx, me, rel, true)
	if err != nil {
		return nil, err
	}
	if !a.Mode.IsDir() {
		return nil, syscall.ENOTDIR
	}
	var (
		out         []os.DirEntry
		off, verf   uint64
		maxOff      uint64 // the furthest offset any page reached
		afterName   string // the furthest name any page ended on
		resumeAfter string // what the next call sends: afterName, in a cookieless page
	)
	for {
		page, err := me.ReadDir(ctx, ref, true, off, maxMetaDirEntries, verf, resumeAfter)
		if err != nil {
			return nil, err
		}
		for _, e := range page.Entries {
			out = append(out, engineDirEntry{e: e, me: me, rel: path.Join(ref.RelPath, e.Name)})
		}
		if page.EOF {
			return out, nil
		}
		// Every page must move the listing on, or a bad helper spins this loop.
		last := ""
		if n := len(page.Entries); n > 0 {
			last = page.Entries[n-1].Name
		}
		progress := page.NextOffset > maxOff // against the high water, so pages cannot trade places
		if page.CookieVerf == 0 && len(page.Entries) > 0 {
			progress = last != "" && (afterName == "" || last > afterName)
		}
		if !progress {
			return nil, syscall.EIO
		}
		maxOff = max(maxOff, page.NextOffset)
		if page.CookieVerf == 0 && last != "" {
			afterName = last
		}
		off, verf, resumeAfter = page.NextOffset, page.CookieVerf, ""
		if verf == 0 { // no snapshot: resume by name
			resumeAfter = afterName
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
}

// readlinkRel is os.Readlink of rel.
func (h *JuiceMountHandler) readlinkRel(rel string) (string, error) {
	me := h.metaRoute()
	if me == nil {
		return os.Readlink(path.Join(h.fusePath, rel))
	}
	ctx, cancel := context.WithTimeout(context.Background(), fuseStatTimeout())
	defer cancel()
	a, ref, err := h.metaResolve(ctx, me, rel, false)
	if err != nil {
		return "", err
	}
	if a.Mode&fs.ModeSymlink == 0 {
		return "", syscall.EINVAL
	}
	return me.Readlink(ctx, ref)
}

type fsStatSnap struct {
	s  EngineStatFS
	at time.Time
}

// files is the inode count, saturating.
func (s EngineStatFS) files() uint64 {
	if sum := s.IUsed + s.IAvail; sum >= s.IUsed {
		return sum
	}
	return math.MaxUint64
}

// engineStatFS is the volume's space from the engine, cached a few seconds
// (an epoch change drops the cache); ctx bounds the call.
func (h *JuiceMountHandler) engineStatFS(ctx context.Context) (EngineStatFS, bool) {
	me := h.metaRoute()
	if me == nil {
		return EngineStatFS{}, false
	}
	if c := h.fsStat.Load(); c != nil && time.Since(c.at) < fsStatTTL {
		return c.s, true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, fuseStatTimeout())
	defer cancel()
	s, err := me.StatFS(ctx)
	if err != nil || s.Total == 0 {
		return EngineStatFS{}, false
	}
	h.fsStat.Store(&fsStatSnap{s: s, at: time.Now()})
	return s, true
}

// cachedEngineInfo is the FileInfo of a listing entry that carries its
// attributes: no call, so no FUSE gate.
func cachedEngineInfo(de os.DirEntry) (os.FileInfo, bool) {
	if d, ok := de.(engineDirEntry); ok && d.e.Attr != nil {
		return engineFileInfo{name: d.e.Name, a: *d.e.Attr}, true
	}
	return nil, false
}

// engineFileInfo is an engine attribute as an os.FileInfo; Sys is a *syscall.Stat_t.
type engineFileInfo struct {
	name string
	a    EngineMetaAttr
}

func (i engineFileInfo) Name() string          { return i.name }
func (i engineFileInfo) Size() int64           { return i.a.Size }
func (i engineFileInfo) Mode() fs.FileMode     { return i.a.Mode }
func (i engineFileInfo) ModTime() time.Time    { return i.a.Mtime }
func (i engineFileInfo) ChangeTime() time.Time { return i.a.Ctime }
func (i engineFileInfo) IsDir() bool           { return i.a.Mode.IsDir() }
func (i engineFileInfo) Sys() any              { return engineStatT(i.a) }

// engineDirEntry is a listing entry; Info costs no call when the page carried
// the attributes, else one bounded Stat (never invented zeros).
type engineDirEntry struct {
	e   EngineDirEntry
	me  MetaEngine
	rel string
}

func (d engineDirEntry) Name() string      { return d.e.Name }
func (d engineDirEntry) IsDir() bool       { return d.e.Mode.IsDir() }
func (d engineDirEntry) Type() fs.FileMode { return d.e.Mode.Type() }
func (d engineDirEntry) Info() (fs.FileInfo, error) {
	if fi, ok := cachedEngineInfo(d); ok {
		return fi, nil
	}
	if d.me == nil || d.e.Ino == 0 {
		return nil, syscall.EIO
	}
	ctx, cancel := context.WithTimeout(context.Background(), fuseStatTimeout())
	defer cancel()
	a, err := d.me.Stat(ctx, NodeRef{Ino: d.e.Ino, RelPath: d.rel})
	if err != nil {
		return nil, err
	}
	return engineFileInfo{name: d.e.Name, a: a}, nil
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
	case m&fs.ModeIrregular != 0: // no type bits: never a regular file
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

// clampU16 is v saturated to a uint16 (Darwin's st_nlink).
func clampU16(v uint32) uint16 { return uint16(min(v, math.MaxUint16)) }
