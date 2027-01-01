package nfs

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"io/fs"
	"math"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
	"golang.org/x/sys/unix"
)

// HybridEngine is the Engine of engine-direct step 2 (Issue #120/#119):
// reads and prefetch go through the engine door (internal/enginehost) while
// it is ready; identity, control and every fallback (a door that is down, a
// peer without protocol 1.1, an unknown inode) use the FUSEEngine.
// Close closes the FUSEEngine only. The caller (FUSEManager) owns the Door.
type HybridEngine struct {
	fuse            *FUSEEngine
	door            hybridDoor
	controlOverDoor bool
	metaOverDoor    bool
	writesOverDoor  bool
	cancelDoorWatch func()
	closed          atomic.Bool
	// epoch grows by one on every door or FUSE epoch change (the door's own
	// epochs are random, 0 on exit): the one epoch of every handle.
	epoch    atomic.Uint64
	notifyMu sync.Mutex // orders bumps and their callbacks
	mu       sync.Mutex // guards fns
	fns      []func(uint64)
}

var _ Engine = (*HybridEngine)(nil)

// hybridDoor and hybridClient: what is used of *enginehost.Door and *Client.
type hybridDoor interface {
	Client() hybridClient // nil when the door is not ready
	OnEpochChange(fn func(uint64))
}

type hybridClient interface {
	SupportsReads() bool
	SupportsControl() bool
	Open(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, error)
	ReadInto(ctx context.Context, ino, fh, off uint64, dst []byte) (int, error)
	Release(ctx context.Context, ino, fh uint64) error
	Prefetch(ctx context.Context, ino, off uint64, length uint32) error
	GetAttr(ino uint64, timeout time.Duration) (wire.Attr, error)
	Control(ctx context.Context, cmd uint32, payload []byte) ([]byte, error)
	SupportsMeta() bool
	Lookup(ctx context.Context, parent uint64, name string) (wire.Attr, error)
	ReadDir(ctx context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName []byte) (wire.ReadDirReply, error)
	Readlink(ctx context.Context, ino uint64) (string, error)
	StatFS(ctx context.Context) (wire.StatFSReply, error)
	SupportsWrites() bool
	Mkdir(ctx context.Context, parent uint64, name string, mode, umask uint16) (wire.Attr, error)
	Unlink(ctx context.Context, parent uint64, name string) error
	Rmdir(ctx context.Context, parent uint64, name string) error
	Rename(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32) error
	SetAttr(ctx context.Context, req wire.SetAttrRequest) (wire.Attr, error)
	Symlink(ctx context.Context, parent uint64, name, target string) (wire.Attr, error)
	Link(ctx context.Context, ino, newParent uint64, newName string) (wire.Attr, error)
	Create(ctx context.Context, parent uint64, name string, mode, umask uint16, flags uint32) (uint64, wire.Attr, error)
	OpenWrite(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, error)
	Write(ctx context.Context, fh, off uint64, data []byte) (uint32, error)
	Fsync(ctx context.Context, fh, ino uint64, flush bool) error
	ControlBulk(ctx context.Context, cmd uint32, payload []byte) ([]byte, error)
}

type realDoor struct{ *enginehost.Door }

func (r realDoor) Client() hybridClient {
	if cl := r.Door.Client(); cl != nil {
		return cl
	}
	return nil
}

// HybridEngineOption configures a HybridEngine.
type HybridEngineOption func(*HybridEngine)

// WithControlOverDoor routes allowlisted control messages (1105/1106/1107)
// over the engine door when the peer speaks protocol 1.2+.
func WithControlOverDoor(enabled bool) HybridEngineOption {
	return func(e *HybridEngine) { e.controlOverDoor = enabled }
}

// WithMetaOverDoor routes the MetaEngine ops over the door when the peer speaks 1.3+ meta.
func WithMetaOverDoor(enabled bool) HybridEngineOption {
	return func(e *HybridEngine) { e.metaOverDoor = enabled }
}

// WithWritesOverDoor routes the WriteEngine ops and the mutating control
// messages 1101-1104 over the door when the peer speaks 1.4+ writes.
func WithWritesOverDoor(enabled bool) HybridEngineOption {
	return func(e *HybridEngine) { e.writesOverDoor = enabled }
}

// NewHybridEngine returns the engine over fuse and door (nil door: reads
// stay on FUSE). It panics when fuse is nil.
func NewHybridEngine(fuse *FUSEEngine, door *enginehost.Door, opts ...HybridEngineOption) *HybridEngine {
	if door == nil {
		return newHybridEngine(fuse, nil, opts...)
	}
	return newHybridEngine(fuse, realDoor{door}, opts...)
}

func newHybridEngine(fuse *FUSEEngine, door hybridDoor, opts ...HybridEngineOption) *HybridEngine {
	if fuse == nil {
		panic("nfs: NewHybridEngine needs a FUSEEngine")
	}
	e := &HybridEngine{fuse: fuse, door: door}
	for _, opt := range opts {
		if opt != nil {
			opt(e)
		}
	}
	e.epoch.Store(1)
	fuse.OnEpochChange(func(uint64) { e.bump() })
	if door != nil {
		if cd, ok := door.(interface{ OnEpochChangeCancel(func(uint64)) func() }); ok {
			e.cancelDoorWatch = cd.OnEpochChangeCancel(func(uint64) { e.bump() })
		} else {
			door.OnEpochChange(func(uint64) { e.bump() })
		}
	}
	return e
}

// NewServerWithOptions constructs an NFS server with additional handler options
// such as WithEngine while preserving all Config-derived handler defaults.
func NewServerWithOptions(config Config, store *metadata.Store, opts ...HandlerOption) *Server {
	installNFSLogBridge()
	s := &Server{
		config: config,
		store:  store,
	}
	exportName := sanitizeExportName(s.config.VolumeName)
	if exportName == "" && s.config.MountPoint != "" {
		exportName = sanitizeExportName(filepath.Base(s.config.MountPoint))
	}
	allOpts := append([]HandlerOption{
		WithExportName(exportName),
		WithExportState(s.config),
		WithNativePreviewWarm(s.config.NativePreviewWarm),
		WithMemBufLimits(
			int64(s.config.MemBufFileLimitMB)<<20,
			int64(s.config.MemBufBudgetMB)<<20,
		),
	}, opts...)
	s.handler = NewHandler(s.store, s.config.FUSEPath, allOpts...)
	return s
}

// bump starts the next epoch and tells the listeners in order (not after Close).
func (e *HybridEngine) bump() {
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

func (e *HybridEngine) OnEpochChange(fn func(uint64)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if fn != nil && !e.closed.Load() {
		e.fns = append(e.fns, fn)
	}
}

func liveCtx(closed *atomic.Bool, ctx context.Context) error {
	if closed.Load() {
		return os.ErrClosed
	}
	return ctx.Err()
}

func (e *HybridEngine) live(ctx context.Context) error { return liveCtx(&e.closed, ctx) }

// client: the door's client when it is up and speaks reads, else nil.
func (e *HybridEngine) client() hybridClient {
	if e.door != nil {
		if cl := e.door.Client(); cl != nil && cl.SupportsReads() {
			return cl
		}
	}
	return nil
}

// metaClient: the door's client when meta over the door is on and it speaks meta.
func (e *HybridEngine) metaClient() hybridClient {
	if e.metaOverDoor && e.door != nil {
		if cl := e.door.Client(); cl != nil && cl.SupportsMeta() {
			return cl
		}
	}
	return nil
}

func (e *HybridEngine) Caps() EngineCaps {
	var cl hybridClient
	if e.door != nil {
		cl = e.door.Client()
	}
	meta := e.metaOverDoor && cl != nil && cl.SupportsMeta()
	writes := e.writesOverDoor && cl != nil && cl.SupportsWrites()
	if cl != nil && cl.SupportsReads() {
		return EngineCaps{
			SupportsDirectPrefetch: true,
			SupportsControlRPC:     e.controlOverDoor && cl.SupportsControl(),
			SupportsMetaRPC:        meta,
			SupportsWriteRPC:       writes,
			ReadLaneWidth:          32,
		}
	}
	c := e.fuse.Caps()
	c.SupportsMetaRPC, c.SupportsWriteRPC = meta, writes
	return c
}

func (e *HybridEngine) Identity(ctx context.Context) (EngineIdentity, error) {
	if err := e.live(ctx); err != nil {
		return EngineIdentity{}, err
	}
	gen := e.epoch.Load() // before the stat: a remount during it is the next epoch's
	id, err := e.fuse.Identity(ctx)
	if err != nil {
		return EngineIdentity{}, err
	}
	id.MountGen = gen
	return id, nil
}

func isDoorControlCmd(cmd uint32) bool {
	return cmd == jfsMsgPinCache || cmd == jfsMsgLinkPolicy || cmd == jfsMsgRefreshInode
}

func controlAnswered(ctx context.Context, err error) (error, bool) {
	if cerr := ctx.Err(); cerr != nil {
		return cerr, true
	}
	for _, transient := range []error{
		syscall.ENOSYS, syscall.EBUSY, syscall.ECONNRESET, syscall.EPIPE,
		io.EOF, io.ErrUnexpectedEOF, net.ErrClosed, enginehost.ErrClosed,
	} {
		if errors.Is(err, transient) {
			return err, false
		}
	}
	return answered(ctx, err)
}

func (e *HybridEngine) Control(ctx context.Context, class ControlClass, msg []byte, maxReply int, wantLen func([]byte) int) ([]byte, error) {
	if err := e.live(ctx); err != nil {
		return nil, err
	}
	if e.writesOverDoor && e.door != nil && len(msg) >= 8 {
		// 1104 (create files) carries file data on the bulk lane; 1101-1103 are small, on the control lane.
		cmd, payload := binary.BigEndian.Uint32(msg[0:4]), msg[8:]
		send, limit := hybridClient.Control, wire.MaxRequestBody-wire.ControlHeaderLen
		if cmd == jfsMsgCreateFiles {
			send, limit = hybridClient.ControlBulk, wire.MaxBulkControlBody-wire.ControlHeaderLen
		}
		// 1109 goes where the rename goes that it is about, 1112 where the unlink goes,
		// and 1113 where trash rescue runs.
		if (cmd >= jfsMsgReserveInodes && cmd <= jfsMsgCreateFiles || cmd == jfsMsgRenameExpect || cmd == jfsMsgUnlinkExpect || cmd == jfsMsgRescueTrash) && int(binary.BigEndian.Uint32(msg[4:8])) == len(payload) && len(payload) <= limit {
			if cl := e.door.Client(); cl != nil && cl.SupportsControl() && cl.SupportsWrites() {
				reply, err := send(cl, ctx, cmd, payload)
				if err == nil {
					return reply, nil
				}
				// They mutate: only ENOSYS (refused unrun) may run again on FUSE.
				if cerr := ctxEnd(ctx); cerr != nil || !errors.Is(err, syscall.ENOSYS) {
					return nil, writeErr(ctx, err)
				}
			}
		}
	}
	if e.controlOverDoor && e.door != nil && len(msg) >= 8 {
		cmd := binary.BigEndian.Uint32(msg[0:4])
		bodyLen := int(binary.BigEndian.Uint32(msg[4:8]))
		payload := msg[8:]
		if isDoorControlCmd(cmd) && bodyLen == len(payload) && len(payload) <= wire.MaxRequestBody-wire.ControlHeaderLen {
			if cl := e.door.Client(); cl != nil && cl.SupportsControl() {
				reply, err := cl.Control(ctx, cmd, payload)
				if err == nil {
					return reply, nil
				}
				if out, done := controlAnswered(ctx, err); done {
					return nil, out
				}
			}
		}
	}
	return e.fuse.Control(ctx, class, msg, maxReply, wantLen)
}

// Close closes the FUSEEngine, not the Door.
func (e *HybridEngine) Close() error {
	if !e.closed.CompareAndSwap(false, true) {
		return nil
	}
	if e.cancelDoorWatch != nil {
		e.cancelDoorWatch()
	}
	e.mu.Lock()
	e.fns = nil
	e.mu.Unlock()
	return e.fuse.Close()
}

// hybridErr maps a helper answer to an errno; posix reports that the helper
// answered (no FUSE fallback). ENOSYS (a peer without reads) does not count.
// ETIMEDOUT is the helper's word for the end of the caller's time. Its clock can be a
// moment before the caller's, so the end of ctx does not have to show yet.
func hybridErr(err error) (out error, posix bool) {
	var se *enginehost.StatusError
	en, ok := err.(syscall.Errno) // only a bare one: a wrapped errno is a socket error
	if errors.As(err, &se) {
		if se.Op == wire.OpHello { // a refused dial is the transport's, not the file's
			return err, false
		}
		en, ok = se.Status, true
	}
	if ok && en == syscall.ETIMEDOUT {
		return context.DeadlineExceeded, true
	}
	if ok {
		return en, en != syscall.ENOSYS
	}
	return err, false
}

// mapErr is hybridErr's error; an io.EOF is a cut connection (a file's end is
// n < len with no error), never a file EOF.
func mapErr(err error) error {
	out, _ := hybridErr(err)
	if errors.Is(out, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return out
}

// answered: err ends the call (no FUSE fallback) as the helper answered or ctx ended.
func answered(ctx context.Context, err error) (error, bool) {
	if cerr := ctx.Err(); cerr != nil { // a helper ETIMEDOUT at the deadline is the ctx's
		return cerr, true
	}
	out, posix := hybridErr(err)
	return out, posix
}

func (e *HybridEngine) checkRef(ctx context.Context, ref NodeRef) error {
	if err := e.live(ctx); err != nil {
		return err
	}
	return checkEngineRef(ref)
}

// epochHandle stamps the engine epoch on a FUSE handle.
type epochHandle struct {
	ReadHandle
	epoch uint64
}

func (h epochHandle) Epoch() uint64 { return h.epoch }

func (e *HybridEngine) fuseOpen(ctx context.Context, ref NodeRef, gen uint64) (ReadHandle, EngineAttr, error) {
	h, attr, err := e.fuse.OpenRead(ctx, ref)
	if err != nil {
		return nil, EngineAttr{}, err
	}
	return epochHandle{h, gen}, attr, nil
}

// OpenRead opens through the door when it is up; the epoch is sampled before
// the open. A helper answer (ENOENT, ESTALE, ...) and a ended ctx are returned
// as they are; only a door that is down or unreachable falls back to FUSE.
func (e *HybridEngine) OpenRead(ctx context.Context, ref NodeRef) (ReadHandle, EngineAttr, error) {
	if err := e.checkRef(ctx, ref); err != nil {
		return nil, EngineAttr{}, err
	}
	gen := e.epoch.Load()
	cl := e.client()
	if ref.Ino == 0 || cl == nil {
		return e.fuseOpen(ctx, ref, gen)
	}
	fh, attr, err := cl.Open(ctx, ref.Ino, syscall.O_RDONLY)
	if err == nil {
		return &doorReadHandle{cl: cl, ino: ref.Ino, fh: fh, epoch: gen, stop: &e.closed}, wireAttrToEngineAttr(attr), nil
	}
	if out, done := answered(ctx, err); done {
		return nil, EngineAttr{}, out
	}
	return e.fuseOpen(ctx, ref, gen)
}

const prefetchStep = 16 << 20 // the most one OpPrefetch asks for

// Prefetch asks the helper to warm [off, off+length); no bytes cross the
// socket. A full lane answers EAGAIN, as the FUSE gate does.
func (e *HybridEngine) Prefetch(ctx context.Context, ref NodeRef, off, length int64) error {
	if err := e.checkRef(ctx, ref); err != nil {
		return err
	}
	if off < 0 || length < 0 {
		return syscall.EINVAL
	}
	if length == 0 {
		return nil
	}
	cl := e.client()
	if ref.Ino == 0 || cl == nil {
		return e.fuse.Prefetch(ctx, ref, off, length)
	}
	fail := func(err error) (error, bool) {
		out, done := answered(ctx, err)
		if errors.Is(out, syscall.EBUSY) {
			out = syscall.EAGAIN
		}
		return out, done
	}
	if length > prefetchStep { // "to the end" (MaxInt64): the helper answers 0 past EOF, so ask the size
		a, err := attrCtx(ctx, cl, ref.Ino)
		if err != nil {
			if out, done := fail(err); done {
				return out
			}
			return e.fuse.Prefetch(ctx, ref, off, length)
		}
		if uint64(off) >= a.Size {
			return nil
		}
		length = int64(min(uint64(length), a.Size-uint64(off)))
	}
	for rem := length; rem > 0 && off < math.MaxInt64; { // rem: off+length may overflow
		if err := e.live(ctx); err != nil {
			return err
		}
		step := min(rem, prefetchStep, math.MaxInt64-off)
		if err := cl.Prefetch(ctx, ref.Ino, uint64(off), uint32(step)); err != nil {
			if out, done := fail(err); done {
				return out
			}
			return e.fuse.Prefetch(ctx, ref, off, rem)
		}
		off += step
		rem -= step
	}
	return nil
}

// doorReadHandle is a helper handle bound to the client (one door epoch).
type doorReadHandle struct {
	cl             hybridClient
	ino, fh, epoch uint64
	closed         atomic.Bool
	stop           *atomic.Bool // the engine's: once closed, a release that waits ends
}

func (h *doorReadHandle) Ino() uint64   { return h.ino }
func (h *doorReadHandle) Epoch() uint64 { return h.epoch }

func (h *doorReadHandle) live(ctx context.Context) error { return liveCtx(&h.closed, ctx) }

// ReadAt fills p straight from the socket in pieces of wire.MaxReadLength;
// like os.File.ReadAt it returns io.EOF with n < len(p) at the end of the file.
func (h *doorReadHandle) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	if err := h.live(ctx); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if len(p) == 0 {
		return 0, nil
	}
	want := len(p)
	if room := math.MaxInt64 - off; int64(want) > room { // never past the offset space
		p = p[:room]
	}
	total := 0
	for total < len(p) {
		if err := h.live(ctx); err != nil {
			return total, err
		}
		chunk := p[total : total+min(len(p)-total, wire.MaxReadLength)]
		n, err := readWhenFree(ctx, func() (int, error) { return h.cl.ReadInto(ctx, h.ino, h.fh, uint64(off)+uint64(total), chunk) })
		if err != nil {
			if cerr := ctx.Err(); cerr != nil {
				err = cerr
			}
			return total, mapErr(err)
		}
		if total += n; n < len(chunk) {
			break
		}
	}
	if total < want {
		return total, io.EOF
	}
	return total, nil
}

const doorStatTimeout = 2 * time.Second

// attrCtx is one GetAttr bounded by ctx's deadline and 2 s; ctx's end returns at once.
func attrCtx(ctx context.Context, cl hybridClient, ino uint64) (wire.Attr, error) {
	timeout := doorStatTimeout
	if d, ok := ctx.Deadline(); ok {
		timeout = min(timeout, time.Until(d))
	}
	if timeout <= 0 {
		return wire.Attr{}, context.DeadlineExceeded
	}
	type result struct {
		a   wire.Attr
		err error
	}
	ch := make(chan result, 1)
	go func() { a, err := cl.GetAttr(ino, timeout); ch <- result{a, err} }()
	select {
	case r := <-ch:
		if cerr := ctx.Err(); r.err != nil && cerr != nil {
			r.err = cerr
		}
		// The limit of the call itself (a deadline on the socket) can end a
		// moment before ctx. It is the same thing: the helper did not answer
		// in time. Without this a READ on a full link got "input/output
		// error" for it, and not "come again".
		if errors.Is(r.err, os.ErrDeadlineExceeded) {
			r.err = context.DeadlineExceeded
		}
		return r.a, r.err
	case <-ctx.Done():
		return wire.Attr{}, ctx.Err()
	}
}

func (h *doorReadHandle) Stat(ctx context.Context) (EngineAttr, error) {
	if err := h.live(ctx); err != nil {
		return EngineAttr{}, err
	}
	attr, err := readWhenFree(ctx, func() (wire.Attr, error) { return attrCtx(ctx, h.cl, h.ino) })
	if err != nil {
		return EngineAttr{}, mapErr(err)
	}
	return wireAttrToEngineAttr(attr), nil
}

// Close releases the helper handle once; a door that has gone is not an error.
func (h *doorReadHandle) Close() error {
	if !h.closed.CompareAndSwap(false, true) {
		return nil
	}
	err := h.release(context.Background())
	switch {
	case errors.Is(err, enginehost.ErrNoPlace):
		// A lane that is taken sent nothing: the helper would keep the file open for
		// good. The release waits in line for a place, but not the open that made room
		// in the pool of handles (closeHandles).
		h.releaseLater()
		return nil
	case releaseGone(err):
		return nil
	}
	return mapErr(err)
}

// releaseGone reports a release whose client is gone: so is the handle.
func releaseGone(err error) bool {
	for _, gone := range []error{enginehost.ErrClosed, io.EOF, io.ErrUnexpectedEOF, syscall.EPIPE, syscall.ECONNRESET, net.ErrClosed} {
		if errors.Is(err, gone) {
			return true
		}
	}
	return false
}

// The releases that found no place wait in a line of their client, and its own worker
// sends them as places free, taking turns. So a client whose lane stays full holds up
// no other. A release ends when the helper answers, when its client is closed (a helper
// that went away, or the next one came: the handle has gone with it), or when its engine
// is closed. The worker ends when its line is empty. A release that fails is told.
var (
	releaseLinesMu sync.Mutex
	releaseLines   = map[hybridClient][]*doorReadHandle{}
)

func (h *doorReadHandle) releaseLater() {
	releaseLinesMu.Lock()
	defer releaseLinesMu.Unlock()
	line, working := releaseLines[h.cl]
	releaseLines[h.cl] = append(line, h)
	if !working {
		go releaseInLine(h.cl)
	}
}

// nextRelease takes the first release of cl's line, or ends the line: ok is false.
func nextRelease(cl hybridClient, again *doorReadHandle) (h *doorReadHandle, ok bool) {
	releaseLinesMu.Lock()
	defer releaseLinesMu.Unlock()
	line := releaseLines[cl]
	if again != nil {
		line = append(line, again) // its turn comes after the others
	}
	if len(line) == 0 {
		delete(releaseLines, cl)
		return nil, false
	}
	releaseLines[cl] = line[1:]
	return line[0], true
}

func releaseInLine(cl hybridClient) {
	var again *doorReadHandle
	for {
		h, ok := nextRelease(cl, again)
		if !ok {
			return
		}
		again = nil
		if h.stop != nil && h.stop.Load() {
			continue
		}
		switch err := h.release(context.Background()); {
		case errors.Is(err, enginehost.ErrNoPlace):
			again = h
			time.Sleep(inPlacePause)
		case err != nil && !releaseGone(err):
			jmlog.Warn("engine: the helper did not release a read handle", "inode", h.ino, "error", err.Error())
		}
	}
}

// release is one Release of the handle, in doorStatTimeout.
func (h *doorReadHandle) release(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, doorStatTimeout)
	defer cancel()
	return h.cl.Release(ctx, h.ino, h.fh)
}

var wireTypes = map[uint8]uint32{1: unix.S_IFREG, 2: unix.S_IFDIR, 3: unix.S_IFLNK, 4: unix.S_IFIFO, 5: unix.S_IFBLK, 6: unix.S_IFCHR, 7: unix.S_IFSOCK}

// wireAttrToEngineAttr maps the helper's attributes with the FUSE rules (fuseFileMode).
func wireAttrToEngineAttr(a wire.Attr) EngineAttr {
	m := uint32(a.Mode)&0o7777 | wireTypes[a.Type]
	mode := fuseFileMode(m)
	if wireTypes[a.Type] == 0 {
		mode |= fs.ModeIrregular // never a regular file
	}
	var ctime time.Time
	if a.Ctime > 0 {
		ctime = time.Unix(0, a.Ctime)
	}
	return EngineAttr{Ino: a.Inode, Mode: mode, Size: int64(min(a.Size, math.MaxInt64)), Mtime: time.Unix(0, a.Mtime), Ctime: ctime}
}
