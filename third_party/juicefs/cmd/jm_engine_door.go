/*
 * JuiceMount patch 0038, step 2 ("reads"): the engine socket inside
 * `juicefs mount` ("both doors").
 *
 * At the app's engine levels `reads` to `writes` the mount process serves the
 * socket beside the kernel mount: two doors into one engine (one block cache,
 * one set of open files, one upload queue, one pin table).
 *
 * The app passes two inherited descriptors and two flags:
 *
 *	--jm-door-start-fd N   the read end of a private pipe; the first message
 *	                       is the start message (only the launch token is used)
 *	--jm-door-listen-fd M  the listening Unix socket, in a folder only the
 *	                       app's user can open
 *
 * Without the flags (the default) nothing here runs. When the app closes the
 * pipe the door stops and the mount carries on; when the mount stops, the
 * door stops first.
 */

package cmd

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"
	"net"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine"
	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/version"
	"github.com/juicedata/juicefs/pkg/vfs"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/urfave/cli/v2"
)

func jmDoorFlags() []cli.Flag {
	return []cli.Flag{
		&cli.IntFlag{Name: "jm-door-start-fd", Usage: "JuiceMount: pipe with the engine socket's start message (0 = no socket)"},
		&cli.IntFlag{Name: "jm-door-listen-fd", Usage: "JuiceMount: inherited listening Unix socket for the engine (0 = no socket)"},
	}
}

// jmDoorVFS is the mount's engine: the step-1 adapter plus ReadBackend,
// ControlBackend, and MetaBackend (with bounded ReadDir snapshot caching).
type jmDoorVFS struct {
	jmEngineVFS
	dirCache dirSnapshotCache
}

const (
	maxDirSnapshots            = 32
	maxDirSnapshotTotalEntries = 262144
	dirSnapshotTTL             = 30 * time.Second
)

type dirSnapshot struct {
	verf     uint64
	ino      uint64
	plus     bool
	entries  []wire.ReadDirEntry
	expires  time.Time
	lastUsed time.Time
}

type dirSnapshotCache struct {
	mu              sync.Mutex
	seeded          bool
	nextVerf        uint64
	totalEntries    int
	byVerf          map[uint64]*dirSnapshot
	now             func() time.Time // nil -> time.Now
	maxSnapshots    int              // 0 -> maxDirSnapshots
	maxTotalEntries int              // 0 -> maxDirSnapshotTotalEntries
	ttl             time.Duration    // 0 -> dirSnapshotTTL
}

func (c *dirSnapshotCache) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *dirSnapshotCache) ttlOrDefault() time.Duration {
	if c.ttl > 0 {
		return c.ttl
	}
	return dirSnapshotTTL
}

func (c *dirSnapshotCache) pruneLocked(now time.Time) {
	for k, s := range c.byVerf {
		if !now.Before(s.expires) {
			c.totalEntries -= len(s.entries)
			delete(c.byVerf, k)
		}
	}
}

func (c *dirSnapshotCache) get(verf, ino uint64, plus bool) ([]wire.ReadDirEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock()
	c.pruneLocked(now)
	s := c.byVerf[verf]
	if s == nil || s.ino != ino || s.plus != plus {
		return nil, false
	}
	s.lastUsed = now
	s.expires = now.Add(c.ttlOrDefault())
	return s.entries, true
}

func (c *dirSnapshotCache) put(ino uint64, plus bool, entries []wire.ReadDirEntry) uint64 {
	ms, mt := maxDirSnapshots, maxDirSnapshotTotalEntries
	if c.maxSnapshots > 0 {
		ms = c.maxSnapshots
	}
	if c.maxTotalEntries > 0 {
		mt = c.maxTotalEntries
	}
	if len(entries) > mt {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock()
	c.pruneLocked(now)
	for len(c.byVerf) >= ms || c.totalEntries+len(entries) > mt {
		var oldest *dirSnapshot
		for _, s := range c.byVerf {
			if oldest == nil || s.lastUsed.Before(oldest.lastUsed) {
				oldest = s
			}
		}
		if oldest == nil {
			break
		}
		c.totalEntries -= len(oldest.entries)
		delete(c.byVerf, oldest.verf)
	}
	if c.byVerf == nil {
		c.byVerf = make(map[uint64]*dirSnapshot)
	}
	if !c.seeded {
		var b [8]byte
		if _, err := rand.Read(b[:]); err == nil {
			c.nextVerf = binary.BigEndian.Uint64(b[:])
		} else {
			c.nextVerf = uint64(time.Now().UnixNano())
		}
		c.seeded = true
	}
	c.nextVerf++
	if c.nextVerf == 0 {
		c.nextVerf = 1
	}
	verf := c.nextVerf
	c.byVerf[verf] = &dirSnapshot{
		verf: verf, ino: ino, plus: plus, entries: entries,
		expires: now.Add(c.ttlOrDefault()), lastUsed: now,
	}
	c.totalEntries += len(entries)
	return verf
}

func (c *dirSnapshotCache) del(verf uint64) {
	if verf == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if s, ok := c.byVerf[verf]; ok {
		c.totalEntries -= len(s.entries)
		delete(c.byVerf, verf)
	}
}

// jmDoorAllowPeer overrides the server's peer rule (tests only). nil keeps the
// default: the mount's parent, the app (it starts the mount with JFS_SUPERVISOR).
var jmDoorAllowPeer func(uid, pid int) bool

// jmRangePrefetcher is the chunk store's block warmer (patch 0038).
type jmRangePrefetcher interface {
	PrefetchRange(ctx context.Context, id uint64, length int, startOff, endOff int) error
}

func jmDoorContext(ctx context.Context) (meta.Context, func() bool) {
	mctx := meta.NewContext(uint32(os.Getpid()), uint32(os.Getuid()), []uint32{uint32(os.Getgid())})
	return mctx, context.AfterFunc(ctx, mctx.Cancel)
}

// jmDoorErrno is the reply status: a call cut short is a timeout.
func jmDoorErrno(ctx context.Context, st syscall.Errno) syscall.Errno {
	if ctx.Err() != nil {
		return syscall.ETIMEDOUT
	}
	return st
}

// jmDoorNotFile: EISDIR for a folder, EINVAL for any other non-file (as pin).
func jmDoorNotFile(a *meta.Attr) syscall.Errno {
	if a != nil && a.Typ == meta.TypeDirectory {
		return syscall.EISDIR
	}
	return syscall.EINVAL
}

// Open opens one regular file read-only.
func (e *jmDoorVFS) Open(ctx context.Context, ino uint64) (uint64, wire.Attr, syscall.Errno) {
	return e.openFile(ctx, ino, syscall.O_RDONLY, false)
}

func (e *jmDoorVFS) openFile(ctx context.Context, ino uint64, oflags uint32, trunc bool) (uint64, wire.Attr, syscall.Errno) {
	if ctx != nil && ctx.Err() != nil {
		return 0, wire.Attr{}, syscall.ETIMEDOUT
	}
	if vfs.IsSpecialNode(meta.Ino(ino)) {
		return 0, wire.Attr{}, syscall.ENOENT
	}
	mctx, stop := jmDoorContext(ctx)
	defer stop()
	lctx := vfs.NewLogContext(mctx)
	entry, fh, st := e.v.Open(lctx, meta.Ino(ino), oflags)
	if st != 0 {
		// A read opens by the number the app's list has. A number that is gone
		// (replaced or deleted, trash off) is stale, not a missing name.
		if st == syscall.ENOENT && oflags == syscall.O_RDONLY {
			st = syscall.ESTALE
		}
		return 0, wire.Attr{}, jmDoorErrno(ctx, st)
	}
	if ctx != nil && ctx.Err() != nil {
		e.Release(ino, fh)
		return 0, wire.Attr{}, syscall.ETIMEDOUT
	}
	if entry == nil || entry.Attr == nil || entry.Attr.Typ != meta.TypeFile {
		e.Release(ino, fh)
		if entry == nil {
			return 0, wire.Attr{}, syscall.EINVAL
		}
		return 0, wire.Attr{}, jmDoorNotFile(entry.Attr)
	}
	// The old bytes of a replaced file are never served to a new read open.
	if oflags == syscall.O_RDONLY {
		if st := e.jmRemoved(mctx, meta.Ino(ino), entry.Attr); st != 0 {
			e.Release(ino, fh)
			return 0, wire.Attr{}, jmDoorErrno(ctx, st)
		}
	}
	if oflags != syscall.O_RDONLY {
		if entry.Attr.Flags&(meta.FlagImmutable|meta.FlagAppend) != 0 || entry.Attr.Parent > meta.TrashInode {
			e.Release(ino, fh)
			return 0, wire.Attr{}, syscall.EPERM
		}
		if e.v.Conf != nil && e.v.Conf.Meta != nil && e.v.Conf.Meta.OpenCache > 0 {
			if ast := e.v.Meta.Access(mctx, meta.Ino(ino), meta.MODE_MASK_R|meta.MODE_MASK_W, entry.Attr); ast != 0 {
				e.Release(ino, fh)
				return 0, wire.Attr{}, jmDoorErrno(ctx, ast)
			}
		}
	}
	if trunc {
		var tattr meta.Attr
		if st := e.v.Truncate(lctx, meta.Ino(ino), 0, fh, &tattr); st != 0 {
			e.Release(ino, fh)
			return 0, wire.Attr{}, jmDoorErrno(ctx, st)
		}
		entry.Attr = &tattr
	}
	return fh, jmWireAttr(entry.Inode, entry.Attr), 0
}

// jmRemoved is ESTALE when no folder outside the trash names the file: it is in
// the trash, or it has no name left (trash off, held open by some session).
// EAGAIN: its folders could not be read, so nobody can tell.
func (e *jmDoorVFS) jmRemoved(ctx meta.Context, ino meta.Ino, a *meta.Attr) syscall.Errno {
	if a.Nlink == 0 || a.Parent > meta.TrashInode {
		return syscall.ESTALE
	}
	if a.Parent != 0 {
		return 0
	}
	// A file with hard links keeps its folders apart.
	parents := e.v.Meta.GetParents(ctx, ino)
	if len(parents) == 0 { // nil is also the answer of a lookup that failed
		return syscall.EAGAIN
	}
	for p := range parents {
		if p < meta.TrashInode {
			return 0
		}
	}
	return syscall.ESTALE
}

// Read fills buf from off until it is full or the file ends.
func (e *jmDoorVFS) Read(ctx context.Context, ino, fh uint64, buf []byte, off uint64) (int, syscall.Errno) {
	mctx, stop := jmDoorContext(ctx)
	defer stop()
	lctx := vfs.NewLogContext(mctx)
	return jmDoorReadFull(ctx, buf, off, func(b []byte, o uint64) (int, syscall.Errno) {
		return e.v.Read(lctx, meta.Ino(ino), b, o, fh)
	})
}

// jmDoorReadFull loops read until buf is full or the file ends. An error is
// never a short success: the app would take it for the end of the file.
func jmDoorReadFull(ctx context.Context, buf []byte, off uint64, read func([]byte, uint64) (int, syscall.Errno)) (int, syscall.Errno) {
	got := 0
	for got < len(buf) {
		n, st := read(buf[got:], off+uint64(got))
		if st != 0 {
			return 0, jmDoorErrno(ctx, st)
		}
		if n == 0 {
			break // end of file
		}
		got += n
	}
	return got, 0
}

// Release closes a handle from Open. A read-only handle flushes nothing.
func (e *jmDoorVFS) Release(ino, fh uint64) {
	mctx, stop := jmDoorContext(context.Background())
	defer stop()
	e.v.Release(vfs.NewLogContext(mctx), meta.Ino(ino), fh)
}

// Prefetch warms the 4 MiB blocks behind [off, off+length) of one file into
// the local cache. Holes and the range past the end of the file are skipped.
func (e *jmDoorVFS) Prefetch(ctx context.Context, ino, off uint64, length uint32) syscall.Errno {
	if vfs.IsSpecialNode(meta.Ino(ino)) {
		return syscall.ENOENT
	}
	pf, ok := e.v.Store.(jmRangePrefetcher)
	if !ok {
		return syscall.ENOSYS
	}
	mctx, stop := jmDoorContext(ctx)
	defer stop()
	var attr meta.Attr
	if st := e.v.Meta.GetAttr(mctx, meta.Ino(ino), &attr); st != 0 {
		return jmDoorErrno(ctx, st)
	}
	if attr.Typ != meta.TypeFile {
		return jmDoorNotFile(&attr)
	}
	if off >= attr.Length {
		return 0 // nothing past the end: no chunk lookup
	}
	end := min(off+uint64(length), attr.Length)
	for indx := off / meta.ChunkSize; indx*meta.ChunkSize < end; indx++ {
		var slices []meta.Slice
		if st := e.v.Meta.Read(mctx, meta.Ino(ino), uint32(indx), &slices); st != 0 {
			return jmDoorErrno(ctx, st)
		}
		pos := indx * meta.ChunkSize // file offset of the slice's first byte
		for _, s := range slices {
			sEnd := pos + uint64(s.Len)
			if lo, hi := max(off, pos), min(end, sEnd); s.Id != 0 && lo < hi {
				err := pf.PrefetchRange(ctx, s.Id, int(s.Size), int(uint64(s.Off)+lo-pos), int(uint64(s.Off)+hi-pos))
				if err != nil {
					logger.Debugf("jm-door: prefetch inode %d slice %d: %s", ino, s.Id, err)
					return jmDoorErrno(ctx, syscall.EIO)
				}
			}
			pos = sEnd
		}
	}
	return 0
}

// Control runs one allowlisted control message (1101..1107) on the mount's VFS.
func (e *jmDoorVFS) Control(ctx context.Context, cmd uint32, payload []byte) ([]byte, syscall.Errno) {
	if e.ro && vfs.IsWriteJMControlCmd(cmd) {
		return nil, syscall.EROFS
	}
	return e.v.HandleJMControl(ctx, cmd, payload)
}

// Lookup resolves one child name under parent. Forbidden internal files are never exposed.
func (e *jmDoorVFS) Lookup(ctx context.Context, parent uint64, name []byte) (wire.Attr, syscall.Errno) {
	if parent == 0 || parent >= 1<<63 || vfs.IsSpecialNode(meta.Ino(parent)) || len(name) == 0 {
		return wire.Attr{}, syscall.EINVAL
	}
	if jmengine.IsForbiddenMetaName(parent, string(name)) {
		return wire.Attr{}, syscall.ENOENT
	}
	mctx, stop := jmDoorContext(ctx)
	defer stop()
	entry, st := e.v.Lookup(vfs.NewLogContext(mctx), meta.Ino(parent), string(name))
	if st != 0 {
		return wire.Attr{}, jmDoorErrno(ctx, st)
	}
	if entry == nil || entry.Attr == nil || vfs.IsSpecialNode(entry.Inode) || uint64(entry.Inode) >= 1<<63 {
		return wire.Attr{}, syscall.ENOENT
	}
	return jmWireAttr(entry.Inode, entry.Attr), 0
}

// Resolve walks path from parent in one metadata round trip (patch 0046): the
// engine's own script does the walk on the server. ENOTSUP sends the caller to
// its walk by single lookups: a symbolic link on the way, an engine without
// the script, or a refusal by the mode bits, which only that walk may judge
// (it knows access lists).
func (e *jmDoorVFS) Resolve(ctx context.Context, parent uint64, path []byte) (wire.Attr, syscall.Errno) {
	if parent == 0 || parent >= 1<<63 || vfs.IsSpecialNode(meta.Ino(parent)) {
		return wire.Attr{}, syscall.EINVAL
	}
	mctx, stop := jmDoorContext(ctx)
	defer stop()
	var ino meta.Ino
	attr := &meta.Attr{}
	st := e.v.Meta.Resolve(mctx, meta.Ino(parent), string(path), &ino, attr)
	switch {
	case st == syscall.EACCES || st == syscall.ENOTSUP:
		return wire.Attr{}, syscall.ENOTSUP
	case st != 0:
		return wire.Attr{}, jmDoorErrno(ctx, st)
	case vfs.IsSpecialNode(ino) || uint64(ino) >= 1<<63:
		return wire.Attr{}, syscall.ENOENT
	}
	return jmWireAttr(ino, attr), 0
}

// jmRenameGuesser is implemented by the Redis engine (pkg/meta/redis_jm_ahead.go).
type jmRenameGuesser interface {
	JMRenameGuess(parentSrc meta.Ino, nameSrc string, src meta.Ino, parentDst meta.Ino, nameDst string, dst meta.Ino, dstDir bool)
}

// RenameGuess hands the app's guess of a rename's two inodes to the engine.
func (e *jmDoorVFS) RenameGuess(parent uint64, name []byte, src uint64, newParent uint64, newName []byte, dst uint64, dstDir bool) {
	if g, ok := e.v.Meta.(jmRenameGuesser); ok {
		g.JMRenameGuess(meta.Ino(parent), string(name), meta.Ino(src), meta.Ino(newParent), string(newName), meta.Ino(dst), dstDir)
	}
}

// ReadDir lists directory entries using a bounded snapshot cache on cache hits
// and single-call Opendir -> Readdir -> defer Releasedir on cache misses.
func (e *jmDoorVFS) ReadDir(ctx context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName []byte) (wire.ReadDirReply, syscall.Errno) {
	return e.readDirWithMaxBytes(ctx, ino, plus, offset, maxEntries, cookieVerf, afterName, wire.MaxReplyBody)
}

func (e *jmDoorVFS) listDirSnapshot(ctx context.Context, ino uint64, plus bool) ([]wire.ReadDirEntry, syscall.Errno) {
	mctx, stop := jmDoorContext(ctx)
	defer stop()
	lctx := vfs.NewLogContext(mctx)
	fh, st := e.v.Opendir(lctx, meta.Ino(ino), syscall.O_RDONLY)
	if st != 0 {
		return nil, jmDoorErrno(ctx, st)
	}
	defer e.v.Releasedir(lctx, meta.Ino(ino), fh)

	var entries []wire.ReadDirEntry
	batchOff := 0
	for {
		raw, _, st := e.v.Readdir(lctx, meta.Ino(ino), 0, batchOff, fh, plus)
		if st != 0 {
			return nil, jmDoorErrno(ctx, st)
		}
		if ctx.Err() != nil {
			return nil, syscall.ETIMEDOUT
		}
		if batchOff == 0 && len(raw) > 0 {
			for _, ent := range raw {
				if string(ent.Name) == "." && ent.Attr != nil && ent.Attr.Typ != 0 && ent.Attr.Typ != meta.TypeDirectory {
					return nil, syscall.ENOTDIR
				}
			}
		}
		if len(raw) == 0 {
			break
		}
		for _, ent := range raw {
			if len(ent.Name) == 0 {
				continue
			}
			name := string(ent.Name)
			if name == "." || name == ".." || jmengine.IsForbiddenMetaName(ino, name) ||
				vfs.IsSpecialNode(ent.Inode) || uint64(ent.Inode) >= 1<<63 {
				continue
			}
			var typ uint8
			var wattr *wire.Attr
			if ent.Attr != nil {
				typ = ent.Attr.Typ
				// Only expose Attr when Full=true; never fabricate zeroed attributes.
				if plus && ent.Attr.Full {
					a := jmWireAttr(ent.Inode, ent.Attr)
					wattr = &a
				}
			}
			entries = append(entries, wire.ReadDirEntry{
				Name: append([]byte(nil), ent.Name...),
				Ino:  uint64(ent.Inode),
				Type: typ,
				Attr: wattr,
			})
		}
		batchOff += len(raw)
	}
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].Name, entries[j].Name) < 0
	})
	return dedupSortedDirEntries(entries), 0
}

func dedupSortedDirEntries(entries []wire.ReadDirEntry) []wire.ReadDirEntry {
	if len(entries) < 2 {
		return entries
	}
	w := 1
	for i := 1; i < len(entries); i++ {
		if !bytes.Equal(entries[i].Name, entries[w-1].Name) {
			entries[w] = entries[i]
			w++
		}
	}
	return entries[:w]
}

func sliceDirPage(entries []wire.ReadDirEntry, startIdx int, maxEntries uint32, maxReplyBytes int) ([]wire.ReadDirEntry, int, bool, syscall.Errno) {
	if startIdx >= len(entries) {
		return []wire.ReadDirEntry{}, len(entries), true, 0
	}
	const jsonEnvelopeOverhead = 128
	usedBytes := jsonEnvelopeOverhead
	out := make([]wire.ReadDirEntry, 0, min(int(maxEntries), len(entries)-startIdx))
	idx := startIdx
	for idx < len(entries) {
		de := entries[idx]
		eb, err := json.Marshal(de)
		if err != nil {
			return nil, 0, false, syscall.EIO
		}
		sep := 0
		if len(out) > 0 {
			sep = 1
		}
		if len(out) >= int(maxEntries) || (len(out) > 0 && usedBytes+sep+len(eb) > maxReplyBytes) {
			return out, idx, false, 0
		}
		if len(out) == 0 && usedBytes+len(eb) > maxReplyBytes {
			return nil, 0, false, syscall.EMSGSIZE
		}
		usedBytes += sep + len(eb)
		out = append(out, de)
		idx++
	}
	return out, idx, true, 0
}

func (e *jmDoorVFS) readDirWithMaxBytes(ctx context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName []byte, maxReplyBytes int) (wire.ReadDirReply, syscall.Errno) {
	if ino == 0 || ino >= 1<<63 || vfs.IsSpecialNode(meta.Ino(ino)) {
		return wire.ReadDirReply{}, syscall.EINVAL
	}
	if maxEntries == 0 || maxEntries > jmengine.MaxDirEntries {
		maxEntries = jmengine.MaxDirEntries
	}
	var entries []wire.ReadDirEntry
	var verf uint64
	if offset > 0 && cookieVerf != 0 {
		if cached, ok := e.dirCache.get(cookieVerf, ino, plus); ok {
			entries = cached
			verf = cookieVerf
		}
	}
	cacheMiss := entries == nil
	if cacheMiss {
		var st syscall.Errno
		if entries, st = e.listDirSnapshot(ctx, ino, plus); st != 0 {
			return wire.ReadDirReply{}, st
		}
	}
	startIdx := len(entries)
	if offset <= math.MaxInt {
		startIdx = min(int(offset), len(entries))
	}
	if cacheMiss && offset > 0 && len(afterName) > 0 {
		startIdx = sort.Search(len(entries), func(i int) bool {
			return bytes.Compare(entries[i].Name, afterName) > 0
		})
	}

	page, nextIdx, eof, st := sliceDirPage(entries, startIdx, maxEntries, maxReplyBytes)
	if st != 0 {
		return wire.ReadDirReply{}, st
	}
	if eof {
		if verf != 0 {
			e.dirCache.del(verf)
		}
		return wire.ReadDirReply{Entries: page, NextOffset: uint64(nextIdx), EOF: true}, 0
	}
	if verf == 0 {
		verf = e.dirCache.put(ino, plus, entries)
	}
	return wire.ReadDirReply{Entries: page, NextOffset: uint64(nextIdx), CookieVerf: verf, EOF: false}, 0
}

// Readlink reads a symlink target as raw bytes.
func (e *jmDoorVFS) Readlink(ctx context.Context, ino uint64) ([]byte, syscall.Errno) {
	if ino == 0 || ino >= 1<<63 || vfs.IsSpecialNode(meta.Ino(ino)) {
		return nil, syscall.EINVAL
	}
	mctx, stop := jmDoorContext(ctx)
	defer stop()
	target, st := e.v.Readlink(vfs.NewLogContext(mctx), meta.Ino(ino))
	if st != 0 {
		return nil, jmDoorErrno(ctx, st)
	}
	return append([]byte(nil), target...), 0
}

// StatFS returns volume space and inode counters.
func (e *jmDoorVFS) StatFS(ctx context.Context) (wire.StatFSReply, syscall.Errno) {
	mctx, stop := jmDoorContext(ctx)
	defer stop()
	stfs, st := e.v.StatFS(vfs.NewLogContext(mctx), 1)
	if st != 0 || ctx.Err() != nil {
		return wire.StatFSReply{}, jmDoorErrno(ctx, st)
	}
	var iused uint64
	if stfs.Files >= stfs.Favail {
		iused = stfs.Files - stfs.Favail
	}
	return wire.StatFSReply{Total: stfs.Total, Avail: stfs.Avail, IUsed: iused, IAvail: stfs.Favail}, 0
}

func (e *jmDoorVFS) callMut(ctx context.Context, fn func(vfs.Context) syscall.Errno) syscall.Errno {
	if ctx != nil && ctx.Err() != nil {
		return syscall.ETIMEDOUT
	}
	if e.ro {
		return syscall.EROFS
	}
	mctx, stop := jmDoorContext(ctx)
	defer stop()
	if st := fn(vfs.NewLogContext(mctx)); st != 0 {
		return jmDoorErrno(ctx, st)
	}
	return 0
}

func (e *jmDoorVFS) callMutEntry(ctx context.Context, fn func(vfs.Context) (*meta.Entry, syscall.Errno)) (wire.Attr, syscall.Errno) {
	var out wire.Attr
	st := e.callMut(ctx, func(lctx vfs.Context) syscall.Errno {
		entry, st := fn(lctx)
		if st != 0 {
			return st
		}
		if entry == nil || entry.Attr == nil {
			return syscall.EIO
		}
		out = jmWireAttr(entry.Inode, entry.Attr)
		return 0
	})
	return out, st
}

func (e *jmDoorVFS) Mkdir(ctx context.Context, parent uint64, name []byte, mode, umask uint16) (wire.Attr, syscall.Errno) {
	return e.callMutEntry(ctx, func(lctx vfs.Context) (*meta.Entry, syscall.Errno) {
		return e.v.Mkdir(lctx, meta.Ino(parent), string(name), mode, umask)
	})
}

func (e *jmDoorVFS) Unlink(ctx context.Context, parent uint64, name []byte) syscall.Errno {
	return e.callMut(ctx, func(lctx vfs.Context) syscall.Errno {
		return e.v.Unlink(lctx, meta.Ino(parent), string(name))
	})
}

func (e *jmDoorVFS) Rmdir(ctx context.Context, parent uint64, name []byte) syscall.Errno {
	return e.callMut(ctx, func(lctx vfs.Context) syscall.Errno {
		return e.v.Rmdir(lctx, meta.Ino(parent), string(name))
	})
}

func (e *jmDoorVFS) Rename(ctx context.Context, parent uint64, name []byte, newParent uint64, newName []byte, flags uint32) syscall.Errno {
	var mflags uint32
	if flags&wire.RenameFlagNoReplace != 0 {
		mflags |= meta.RenameNoReplace
	}
	if flags&wire.RenameFlagExchange != 0 {
		mflags |= meta.RenameExchange
	}
	return e.callMut(ctx, func(lctx vfs.Context) syscall.Errno {
		return e.v.Rename(lctx, meta.Ino(parent), string(name), meta.Ino(newParent), string(newName), mflags)
	})
}

var setAttrBitMap = [...]struct {
	w uint32
	m int
}{
	{wire.SetAttrMode, meta.SetAttrMode}, {wire.SetAttrUid, meta.SetAttrUID},
	{wire.SetAttrGid, meta.SetAttrGID}, {wire.SetAttrSize, meta.SetAttrSize},
	{wire.SetAttrAtime, meta.SetAttrAtime}, {wire.SetAttrMtime, meta.SetAttrMtime},
	{wire.SetAttrAtimeNow, meta.SetAttrAtimeNow}, {wire.SetAttrMtimeNow, meta.SetAttrMtimeNow},
}

func (e *jmDoorVFS) SetAttr(ctx context.Context, req wire.SetAttrRequest) (wire.Attr, syscall.Errno) {
	var mset int
	for _, b := range setAttrBitMap {
		if req.Set&b.w != 0 {
			mset |= b.m
		}
	}
	return e.callMutEntry(ctx, func(lctx vfs.Context) (*meta.Entry, syscall.Errno) {
		return e.v.SetAttr(lctx, meta.Ino(req.Ino), mset, 0, uint32(req.Mode), req.Uid, req.Gid,
			req.Atime, req.Mtime, req.Atimensec, req.Mtimensec, req.Size)
	})
}

func (e *jmDoorVFS) Symlink(ctx context.Context, parent uint64, name, target []byte) (wire.Attr, syscall.Errno) {
	return e.callMutEntry(ctx, func(lctx vfs.Context) (*meta.Entry, syscall.Errno) {
		return e.v.Symlink(lctx, string(target), meta.Ino(parent), string(name))
	})
}

func (e *jmDoorVFS) Link(ctx context.Context, ino, newParent uint64, newName []byte) (wire.Attr, syscall.Errno) {
	return e.callMutEntry(ctx, func(lctx vfs.Context) (*meta.Entry, syscall.Errno) {
		return e.v.Link(lctx, meta.Ino(ino), meta.Ino(newParent), string(newName))
	})
}

func (e *jmDoorVFS) Create(ctx context.Context, parent uint64, name []byte, mode, umask uint16, flags uint32) (uint64, wire.Attr, syscall.Errno) {
	if ctx != nil && ctx.Err() != nil {
		return 0, wire.Attr{}, syscall.ETIMEDOUT
	}
	if e.ro {
		return 0, wire.Attr{}, syscall.EROFS
	}
	mctx, stop := jmDoorContext(ctx)
	defer stop()
	lctx := vfs.NewLogContext(mctx)
	oflags := uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL)
	if flags&wire.CreateFlagTrunc != 0 {
		oflags |= syscall.O_TRUNC
	}
	entry, fh, st := e.v.Create(lctx, meta.Ino(parent), string(name), mode, umask, oflags)
	if st == syscall.EEXIST && flags&wire.CreateFlagExcl == 0 {
		existing, lst := e.v.Lookup(lctx, meta.Ino(parent), string(name))
		if lst != 0 {
			return 0, wire.Attr{}, jmDoorErrno(ctx, lst)
		}
		if existing == nil || existing.Attr == nil {
			return 0, wire.Attr{}, syscall.ENOENT
		}
		if existing.Attr.Typ != meta.TypeFile {
			return 0, wire.Attr{}, jmDoorNotFile(existing.Attr)
		}
		wflags := wire.OpenFlagWrite
		if flags&wire.CreateFlagTrunc != 0 {
			wflags |= wire.OpenFlagTrunc
		}
		return e.OpenWrite(ctx, uint64(existing.Inode), wflags)
	}
	if st != 0 {
		return 0, wire.Attr{}, jmDoorErrno(ctx, st)
	}
	if entry == nil || entry.Attr == nil {
		e.Release(0, fh)
		return 0, wire.Attr{}, syscall.EIO
	}
	return fh, jmWireAttr(entry.Inode, entry.Attr), 0
}

func (e *jmDoorVFS) OpenWrite(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, syscall.Errno) {
	if e.ro {
		return 0, wire.Attr{}, syscall.EROFS
	}
	oflags := uint32(syscall.O_RDWR)
	if flags&wire.OpenFlagTrunc != 0 {
		oflags |= syscall.O_TRUNC
	}
	return e.openFile(ctx, ino, oflags, flags&wire.OpenFlagTrunc != 0)
}

func (e *jmDoorVFS) Write(ctx context.Context, ino, fh uint64, data []byte, off uint64) (uint32, syscall.Errno) {
	if st := e.callMut(ctx, func(lctx vfs.Context) syscall.Errno {
		return e.v.Write(lctx, meta.Ino(ino), data, off, fh)
	}); st != 0 {
		return 0, st
	}
	return uint32(len(data)), 0
}

func (e *jmDoorVFS) Fsync(ctx context.Context, ino, fh uint64, flush bool) syscall.Errno {
	return e.callMut(ctx, func(lctx vfs.Context) syscall.Errno {
		return e.v.Fsync(lctx, meta.Ino(ino), 0, fh)
	})
}

// MarkSoFar and KeptSoFar implement jmengine.SoFarBackend (patch 0055,
// pkg/vfs/jm_so_far.go).
func (e *jmDoorVFS) MarkSoFar(ctx context.Context, ino, fh uint64) (mark uint64, st syscall.Errno) {
	st = e.callMut(ctx, func(lctx vfs.Context) (st syscall.Errno) {
		mark, st = e.v.JMMarkSoFar(lctx, meta.Ino(ino), fh)
		return st
	})
	return mark, st
}

func (e *jmDoorVFS) SentSoFar(ctx context.Context, ino, fh, mark uint64) syscall.Errno {
	return e.callMut(ctx, func(lctx vfs.Context) syscall.Errno {
		return e.v.JMSentSoFar(lctx, meta.Ino(ino), fh, mark)
	})
}

func (e *jmDoorVFS) KeptSoFar(ctx context.Context, ino, fh, mark uint64) syscall.Errno {
	return e.callMut(ctx, func(lctx vfs.Context) syscall.Errno {
		return e.v.JMKeptSoFar(lctx, meta.Ino(ino), fh, mark)
	})
}

func (e *jmDoorVFS) Flush(ctx context.Context, ino, fh uint64) syscall.Errno {
	return e.callMut(ctx, func(lctx vfs.Context) syscall.Errno {
		return e.v.Fsync(lctx, meta.Ino(ino), 0, fh)
	})
}

var jmDoorStopper atomic.Pointer[func()] // the mount's door, once started

func jmStopEngineDoor() {
	if stop := jmDoorStopper.Load(); stop != nil {
		(*stop)()
	}
}

// jmStartEngineDoor starts the engine socket of a mount when the app asked
// for one and returns at once. The returned func (also run by the signal
// handler, via jmStopEngineDoor) stops it and releases its handles; twice is safe.
func jmStartEngineDoor(c *cli.Context, v *vfs.VFS, format *meta.Format, sid uint64, ro bool, registry *prometheus.Registry) (stop func()) {
	defer func() { jmDoorStopper.Store(&stop) }()
	sfd, lfd := c.Int("jm-door-start-fd"), c.Int("jm-door-listen-fd")
	allowPeer := jmDoorAllowPeer // read here, never from the goroutine
	if sfd <= 0 || lfd <= 0 || sfd == lfd {
		for i, fd := range []int{sfd, lfd} { // close what was given
			if fd > 0 && (i == 0 || fd != sfd) {
				_ = syscall.Close(fd)
			}
		}
		return func() {}
	}
	// A non-blocking pipe joins the poller: closing it wakes a waiting read.
	_ = syscall.SetNonblock(sfd, true)
	start := os.NewFile(uintptr(sfd), "jm-door-start")
	lfile := os.NewFile(uintptr(lfd), "jm-door-listen")
	if start == nil || lfile == nil {
		logger.Errorf("jm-door: the start pipe and the socket must be inherited; no engine socket")
		return func() {}
	}
	ln, err := net.FileListener(lfile)
	_ = lfile.Close()
	ul, ok := ln.(*net.UnixListener)
	if err != nil || !ok {
		logger.Errorf("jm-door: inherited socket is not a listening Unix socket; no engine socket")
		if ln != nil {
			_ = ln.Close()
		}
		_ = start.Close()
		return func() {}
	}
	ul.SetUnlinkOnClose(false) // the app owns the path
	quit, finished := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		defer start.Close()
		defer ul.Close()
		msg, err := wire.ReadStartMessage(start)
		token, terr := hex.DecodeString(msg.Token)
		if err != nil || terr != nil || len(token) < 16 {
			// Never the token, nor hex's error (it names a byte of it).
			logger.Errorf("jm-door: no valid start message (unreadable, or its token is missing, not hex or too short); no engine socket")
			return
		}
		var eb [8]byte
		if _, err := rand.Read(eb[:]); err != nil {
			return
		}
		srv := jmengine.New(jmengine.Config{
			Listener: ul, Token: token, Version: version.Version(),
			Epoch:  binary.BigEndian.Uint64(eb[:]),
			Engine: &jmDoorVFS{jmEngineVFS: jmEngineVFS{v: v, format: format, sid: sid, reg: registry, ro: ro}},
			Logf:   logger.Infof, AllowPeer: allowPeer,
		})
		srv.NoteMetaOK()
		logger.Infof("jm-door ready: engine socket beside the mount, volume %s, version %s", format.Name, version.Version())
		failed := make(chan struct{})
		go func() {
			if err := srv.Serve(); err != nil {
				logger.Errorf("jm-door: socket failed: %s", err)
				close(failed)
			}
		}()
		appGone := make(chan struct{})
		go func() { _, _ = io.Copy(io.Discard, start); close(appGone) }()
		select {
		case <-appGone:
			logger.Infof("jm-door: the app closed the start pipe; the engine socket stops")
		case <-srv.ShutdownRequested():
			logger.Infof("jm-door: the app asked the engine socket to stop; the mount carries on")
		case <-failed:
		case <-quit:
		}
		srv.Close(5 * time.Second)
	}()
	var once sync.Once
	return func() {
		once.Do(func() { close(quit); _ = start.Close() })
		<-finished
	}
}
