// Package jmengine serves the JuiceFS engine to the JuiceMount app over a
// private Unix socket (JuiceMount patch 0037). The `juicefs jm-engine`
// command builds the engine as `juicefs mount` does, without a mount, and
// hands it to this server through the Engine interface.
//
// Who may connect (all three must pass):
//  1. the socket lives in a folder only the app's user can enter (the app
//     makes it, mode 0700);
//  2. the kernel's peer credentials: same user ID as the helper, and the
//     helper's own parent process (the app that started it);
//  3. the first request is OpHello with the launch token from the start
//     message.
package jmengine

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/vfs"
)

// Engine is what the server needs from the engine. The jm-engine command
// adapts the JuiceFS VFS to it; tests use a fake.
type Engine interface {
	// Volume identity for the hello.
	VolumeID() string
	VolumeName() string
	SessionID() uint64
	ReadOnly() bool
	// GetAttr reads one inode's attributes. ctx ends at the request deadline.
	GetAttr(ctx context.Context, ino uint64) (wire.Attr, syscall.Errno)
	// Metrics is the engine registry as Prometheus text ("" if none).
	Metrics() string
}

// ReadBackend is the read path of step 2 (protocol 1.1); an engine without it
// answers ENOSYS. The server has already refused inode 0 and high-bit inodes.
type ReadBackend interface {
	// Open opens one regular file read-only and returns the engine's handle.
	Open(ctx context.Context, ino uint64) (handle uint64, attr wire.Attr, st syscall.Errno)
	// Read fills buf from off, looping until buf is full or the file ends.
	// n < len(buf) with st 0 means the file ends at off+n.
	Read(ctx context.Context, ino, handle uint64, buf []byte, off uint64) (n int, st syscall.Errno)
	// Release closes a handle from Open. It never waits on the NAS.
	Release(ino, handle uint64)
	// Prefetch warms the blocks of [off, off+length) into the local cache.
	Prefetch(ctx context.Context, ino, off uint64, length uint32) syscall.Errno
}

// ControlBackend is the control path of step 3 (protocol 1.2); an engine
// without it answers ENOSYS. The server enforces the 1105/1106/1107 allowlist
// and OpControl framing before calling Control.
type ControlBackend interface {
	Control(ctx context.Context, cmd uint32, payload []byte) ([]byte, syscall.Errno)
}

// MetaBackend is the metadata path of step 4 (protocol 1.3); an engine without
// it answers ENOSYS. The server validates inodes and names before calling it.
type MetaBackend interface {
	Lookup(ctx context.Context, parent uint64, name []byte) (wire.Attr, syscall.Errno)
	ReadDir(ctx context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName []byte) (wire.ReadDirReply, syscall.Errno)
	Readlink(ctx context.Context, ino uint64) ([]byte, syscall.Errno)
	StatFS(ctx context.Context) (wire.StatFSReply, syscall.Errno)
}

// PathBackend (patch 0046) resolves a whole path in one metadata round trip.
// An engine without it does not list OpResolve in its hello.
type PathBackend interface {
	Resolve(ctx context.Context, parent uint64, path []byte) (wire.Attr, syscall.Errno)
}

// SoFarBackend (patch 0055) flushes what was written through a handle up to a call,
// and holds no write that comes later. MarkSoFar starts it and does not wait.
// SentSoFar waits until the blocks of all up to a mark are uploaded, KeptSoFar
// until the volume has all of it. An engine without it does not list OpSyncNow in
// its hello.
type SoFarBackend interface {
	MarkSoFar(ctx context.Context, ino, handle uint64) (mark uint64, st syscall.Errno)
	SentSoFar(ctx context.Context, ino, handle, mark uint64) syscall.Errno
	KeptSoFar(ctx context.Context, ino, handle, mark uint64) syscall.Errno
}

// RenameGuessBackend (patch 0046) takes the app's guess of the two inodes of
// the rename that follows at once, so its reads take one round trip.
type RenameGuessBackend interface {
	RenameGuess(parent uint64, name []byte, src uint64, newParent uint64, newName []byte, dst uint64, dstDir bool)
}

// WriteBackend is the write and namespace-mutation path of step 5 (protocol 1.4);
// an engine without it (or with ReadOnly() == true) answers ENOSYS / EROFS.
type WriteBackend interface {
	Mkdir(ctx context.Context, parent uint64, name []byte, mode, umask uint16) (wire.Attr, syscall.Errno)
	Unlink(ctx context.Context, parent uint64, name []byte) syscall.Errno
	Rmdir(ctx context.Context, parent uint64, name []byte) syscall.Errno
	Rename(ctx context.Context, parent uint64, name []byte, newParent uint64, newName []byte, flags uint32) syscall.Errno
	SetAttr(ctx context.Context, req wire.SetAttrRequest) (wire.Attr, syscall.Errno)
	Symlink(ctx context.Context, parent uint64, name, target []byte) (wire.Attr, syscall.Errno)
	Link(ctx context.Context, ino, newParent uint64, newName []byte) (wire.Attr, syscall.Errno)
	Create(ctx context.Context, parent uint64, name []byte, mode, umask uint16, flags uint32) (handle uint64, attr wire.Attr, st syscall.Errno)
	OpenWrite(ctx context.Context, ino uint64, flags uint32) (handle uint64, attr wire.Attr, st syscall.Errno)
	Write(ctx context.Context, ino, handle uint64, data []byte, off uint64) (written uint32, st syscall.Errno)
	Fsync(ctx context.Context, ino, handle uint64, flush bool) syscall.Errno
	Flush(ctx context.Context, ino, handle uint64) syscall.Errno
}

// MaxHandles bounds the handles one server holds open (over it: EMFILE).
const MaxHandles = 4096

// MaxDirEntries caps entries returned per OpReadDir call (and is the default when 0).
const MaxDirEntries = 4096

// readBufSize is the size of a pooled read reply buffer: one NFS READ.
const readBufSize = 1 << 20

var readBufPool = sync.Pool{New: func() interface{} { b := make([]byte, readBufSize); return &b }}

// Config configures a Server.
type Config struct {
	Listener *net.UnixListener
	Token    []byte // the launch token
	Engine   Engine
	Version  string // juicefs version string for the hello
	Epoch    uint64 // random per helper start
	// AllowPeer decides on the kernel's peer credentials. nil = same user ID
	// as this process and the parent process of this process.
	AllowPeer func(uid, pid int) bool
	// MaxInFlight caps requests being served at once when ClassCaps is nil;
	// over it the server answers EBUSY at once. 0 = 256.
	// OpPing, OpHello, and OpShutdown are always exempt.
	MaxInFlight int
	// ClassCaps caps requests being served at once per wire.Class. Each class
	// gets its own reserved slots so saturating bulk cannot starve control,
	// metadata, or demand reads. nil uses DefaultClassCaps (or scales them
	// when MaxInFlight is set).
	ClassCaps map[wire.Class]int
	// DefaultDeadline bounds a request that names none. 0 = 60 s.
	DefaultDeadline time.Duration
	// ProtoMajor/ProtoMinor override the protocol version (tests only).
	ProtoMajor, ProtoMinor int
	Logf                   func(format string, args ...interface{})
}

const numClasses = 5

// DefaultClassCaps returns the default per-class concurrency caps (sum 256).
// Each class owns reserved capacity so saturating bulk/background requests
// cannot starve control, metadata, or demand reads.
func DefaultClassCaps() map[wire.Class]int {
	return map[wire.Class]int{
		wire.ClassCtl:   32,
		wire.ClassRead:  96,
		wire.ClassMeta:  64,
		wire.ClassWrite: 32,
		wire.ClassBulk:  32,
	}
}

func normalizeClass(c wire.Class) wire.Class {
	if c >= numClasses {
		return wire.ClassBulk
	}
	return c
}

func className(c wire.Class) string {
	switch c {
	case wire.ClassCtl:
		return "ctl"
	case wire.ClassRead:
		return "read"
	case wire.ClassMeta:
		return "meta"
	case wire.ClassWrite:
		return "write"
	case wire.ClassBulk:
		return "bulk"
	default:
		return "bulk"
	}
}

func resolveClassCaps(maxInFlight int, custom map[wire.Class]int) ([numClasses]int, int) {
	defaults := DefaultClassCaps()
	var caps [numClasses]int
	if custom != nil {
		for c, v := range defaults {
			caps[c] = v
		}
		for c, v := range custom {
			if c < numClasses && v > 0 {
				caps[c] = v
			}
		}
		return caps, 0
	}
	if maxInFlight <= 0 || maxInFlight == 256 {
		for c, v := range defaults {
			caps[c] = v
		}
		return caps, 0
	}
	if maxInFlight < numClasses {
		for c := wire.Class(0); c < numClasses; c++ {
			caps[c] = maxInFlight
		}
		return caps, maxInFlight
	}
	// Scale defaults proportionally while reserving at least 1 slot per class.
	remaining := maxInFlight
	for c := wire.Class(0); c < numClasses; c++ {
		caps[c] = 1
		remaining--
	}
	if remaining > 0 {
		for c := wire.Class(0); c < numClasses; c++ {
			share := remaining * defaults[c] / 256
			caps[c] += share
		}
		used := 0
		for c := wire.Class(0); c < numClasses; c++ {
			used += caps[c]
		}
		// Give any rounding remainder to ClassRead first.
		caps[wire.ClassRead] += maxInFlight - used
	}
	return caps, 0
}

// Server serves one engine on one listener.
type Server struct {
	cfg           Config
	classCaps     [numClasses]int
	globalCap     int
	classInFlight [numClasses]atomic.Int64
	start         time.Time
	shutdown      chan struct{}
	shutOnce      sync.Once
	closing       atomic.Bool
	inFlight      atomic.Int64
	conns         atomic.Int64
	metaOK        atomic.Int64 // unix nanos of the last good engine metadata call
	objOK         atomic.Int64 // unix nanos of the last good object request (none in step 1)
	mu            sync.Mutex
	live          map[net.Conn]struct{}
	requests      sync.Map // op name -> *atomic.Uint64
	refused       sync.Map // reason -> *atomic.Uint64
	wg            sync.WaitGroup
	// handles: every handle this server opened for a client and not yet
	// released. A read names a handle from this table only, so a client can
	// never read through a handle of the kernel door.
	hmu             sync.Mutex
	handles         map[uint64]*handle
	reservedHandles int
}

// handle is one open engine handle. A released handle leaves the table at
// once; the engine closes it when its last op ends, so no op touches a
// handle the engine has closed or reopened.
type handle struct {
	fh, ino   uint64
	refs      int
	released  bool
	writable  bool
	drained   chan struct{}
	syncFlush bool
	claimed   bool
}

// New returns a server; call Serve.
func New(cfg Config) *Server {
	classCaps, globalCap := resolveClassCaps(cfg.MaxInFlight, cfg.ClassCaps)
	if cfg.MaxInFlight <= 0 {
		cfg.MaxInFlight = 256
	}
	if cfg.DefaultDeadline <= 0 {
		cfg.DefaultDeadline = 60 * time.Second
	}
	if cfg.ProtoMajor == 0 {
		cfg.ProtoMajor, cfg.ProtoMinor = wire.ProtoMajor, wire.ProtoMinor
	}
	if cfg.AllowPeer == nil {
		uid, ppid := os.Getuid(), os.Getppid()
		cfg.AllowPeer = func(u, p int) bool { return u == uid && p == ppid }
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...interface{}) {}
	}
	return &Server{
		cfg: cfg, classCaps: classCaps, globalCap: globalCap,
		start: time.Now(), shutdown: make(chan struct{}), live: map[net.Conn]struct{}{},
		handles: map[uint64]*handle{},
	}
}

// Ops is the list of operations this server answers.
var Ops = []wire.Op{wire.OpHello, wire.OpPing, wire.OpStats, wire.OpGetAttr, wire.OpShutdown}

// ReadOps are answered when the engine is a ReadBackend (step 2).
var ReadOps = []wire.Op{wire.OpOpen, wire.OpRead, wire.OpRelease, wire.OpPrefetch}

// MetaOps are answered when the engine is a MetaBackend (step 4).
var MetaOps = []wire.Op{wire.OpLookup, wire.OpReadDir, wire.OpReadlink, wire.OpStatFS}

// WriteOps are answered when the engine is a writable WriteBackend (step 5).
var WriteOps = []wire.Op{
	wire.OpMkdir, wire.OpUnlink, wire.OpRmdir, wire.OpRename, wire.OpSetAttr,
	wire.OpSymlink, wire.OpLink, wire.OpCreate, wire.OpWrite, wire.OpFsync,
}

// AllowedControlCmds are the JuiceFS control messages OpControl serves.
var AllowedControlCmds = []int{meta.JMPinCache, meta.JMLinkPolicy, meta.JMRefreshInode}

// AllowedWriteControlCmds are the mutating JuiceFS control messages served when WriteBackend is enabled.
var AllowedWriteControlCmds = []int{meta.JMReserveInodes, meta.JMMkdirInode, meta.JMReleaseInodes, meta.JMCreateFiles}

func (s *Server) readBackend() ReadBackend {
	rb, _ := s.cfg.Engine.(ReadBackend)
	return rb
}

func (s *Server) controlBackend() ControlBackend {
	cb, _ := s.cfg.Engine.(ControlBackend)
	return cb
}

func (s *Server) metaBackend() MetaBackend {
	mb, _ := s.cfg.Engine.(MetaBackend)
	return mb
}

func (s *Server) writeBackend() WriteBackend {
	if s.cfg.Engine == nil || s.cfg.Engine.ReadOnly() || s.readBackend() == nil {
		return nil
	}
	wb, _ := s.cfg.Engine.(WriteBackend)
	return wb
}

// OpenHandles is the number of handles clients hold (stats, tests).
func (s *Server) OpenHandles() int {
	s.hmu.Lock()
	defer s.hmu.Unlock()
	return len(s.handles)
}

// ShutdownRequested is closed when a client sent OpShutdown.
func (s *Server) ShutdownRequested() <-chan struct{} { return s.shutdown }

// NoteMetaOK records a good metadata request made outside the server (the
// engine's start).
func (s *Server) NoteMetaOK() { s.metaOK.Store(time.Now().UnixNano()) }

// Serve accepts until Close. It returns nil after Close.
func (s *Server) Serve() error {
	for {
		c, err := s.cfg.Listener.AcceptUnix()
		if err != nil {
			if s.closing.Load() {
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			return err
		}
		s.mu.Lock()
		if s.closing.Load() {
			s.mu.Unlock()
			c.Close()
			return nil
		}
		s.live[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go s.serveConn(c)
	}
}

// Close stops accepting, closes every connection and waits up to bound for
// requests being served.
func (s *Server) Close(bound time.Duration) {
	s.closing.Store(true)
	_ = s.cfg.Listener.Close()
	s.mu.Lock()
	for c := range s.live {
		_ = c.Close()
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(bound):
		s.cfg.Logf("jm-engine: %d requests still running at close", s.inFlight.Load())
	}
	// No client can use a handle now: flush writable handles and release all.
	rb := s.readBackend()
	wb := s.writeBackend()
	if rb != nil || wb != nil {
		var idle []*handle
		s.hmu.Lock()
		for _, h := range s.handles {
			if s.dropLocked(h) {
				h.claimed = true
				idle = append(idle, h)
			}
		}
		s.hmu.Unlock()
		if len(idle) > 0 {
			d := bound
			if d <= 0 {
				d = s.cfg.DefaultDeadline
			}
			fctx, cancel := context.WithTimeout(context.Background(), d)
			for _, h := range idle {
				s.releaseEngineHandle(fctx, rb, wb, h)
			}
			cancel()
		}
	}
}

// dropLocked unlinks h (hmu held); true: close it in the engine now.
func (s *Server) dropLocked(h *handle) bool {
	delete(s.handles, h.fh)
	h.released = true
	return h.refs == 0
}

func count(m *sync.Map, key string) {
	v, _ := m.LoadOrStore(key, new(atomic.Uint64))
	v.(*atomic.Uint64).Add(1)
}

func snapshot(m *sync.Map) map[string]uint64 {
	out := map[string]uint64{}
	m.Range(func(k, v interface{}) bool {
		out[k.(string)] = v.(*atomic.Uint64).Load()
		return true
	})
	return out
}

func (s *Server) refuse(c net.Conn, reason string, status syscall.Errno, body []byte) {
	count(&s.refused, reason)
	s.cfg.Logf("jm-engine: refused a connection: %s", reason)
	_ = c.SetWriteDeadline(time.Now().Add(time.Second))
	_ = wire.WriteReply(c, wire.Reply{Status: uint32(status), Body: body})
}

func (s *Server) serveConn(c *net.UnixConn) {
	s.conns.Add(1)
	defer func() {
		s.conns.Add(-1)
		s.mu.Lock()
		delete(s.live, c)
		s.mu.Unlock()
		c.Close()
		s.wg.Done()
	}()
	uid, pid, err := peerCred(c)
	if err != nil {
		s.refuse(c, "peer credentials unavailable", syscall.EACCES, nil)
		return
	}
	if !s.cfg.AllowPeer(uid, pid) {
		s.refuse(c, "peer is not the app", syscall.EACCES, nil)
		return
	}
	// The hello must arrive promptly; later requests may come at any time.
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	req, err := wire.ReadRequest(c)
	if err != nil {
		count(&s.refused, "no hello")
		return
	}
	_ = c.SetReadDeadline(time.Time{})
	if req.Op != wire.OpHello {
		s.refuse(c, "first request is not hello", syscall.EACCES, nil)
		return
	}
	var hello wire.HelloRequest
	if json.Unmarshal(req.Body, &hello) != nil {
		s.refuse(c, "hello does not parse", syscall.EINVAL, nil)
		return
	}
	token, err := hex.DecodeString(hello.Token)
	if err != nil || len(s.cfg.Token) == 0 || subtle.ConstantTimeCompare(token, s.cfg.Token) != 1 {
		s.refuse(c, "wrong token", syscall.EACCES, nil)
		return
	}
	reply := s.helloReply()
	if hello.ProtoMajor != s.cfg.ProtoMajor {
		s.refuse(c, "protocol major differs", syscall.EPROTONOSUPPORT, reply)
		return
	}
	count(&s.requests, wire.OpHello.String())
	if wire.WriteReply(c, wire.Reply{Body: reply}) != nil {
		return
	}
	connCtx, connCancel := context.WithCancel(context.Background())
	defer connCancel()

	// Dedicated reader goroutine: blocks in ReadRequest while a handler runs,
	// so client disconnect (EOF / reset) cancels connCtx promptly without
	// consuming or corrupting pipelined requests on keep-alive connections.
	readCh := make(chan wire.Request, 1)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		defer close(readCh)
		for {
			req, err := wire.ReadRequest(c)
			if err != nil {
				connCancel()
				return
			}
			select {
			case readCh <- req:
			case <-connCtx.Done():
				return
			}
		}
	}()

	for {
		req, ok := <-readCh
		if !ok {
			break
		}
		rep, closeAfter, done := s.handle(connCtx, req)
		delivered := connCtx.Err() == nil && wire.WriteReply(c, rep) == nil
		if done != nil {
			done(delivered) // pooled buffer reusable; an open nobody heard of is closed
		}
		if !delivered || closeAfter {
			break
		}
	}
	connCancel()
	_ = c.Close()
	<-readerDone
}

func (s *Server) helloReply() []byte {
	all := append([]wire.Op{}, Ops...)
	if s.readBackend() != nil {
		all = append(all, ReadOps...)
	}
	control := []int{}
	if s.controlBackend() != nil {
		all = append(all, wire.OpControl)
		control = append([]int(nil), AllowedControlCmds...)
	}
	if s.metaBackend() != nil {
		all = append(all, MetaOps...)
		if _, ok := s.cfg.Engine.(PathBackend); ok {
			all = append(all, wire.OpResolve)
		}
	}
	if s.writeBackend() != nil {
		all = append(all, WriteOps...)
		if _, ok := s.cfg.Engine.(SoFarBackend); ok {
			all = append(all, wire.OpSyncNow)
		}
		if s.controlBackend() != nil {
			control = append(control, AllowedWriteControlCmds...)
		}
	}
	ops := make([]string, len(all))
	for i, o := range all {
		ops[i] = o.String()
	}
	b, _ := json.Marshal(wire.HelloReply{
		ProtoMajor: s.cfg.ProtoMajor, ProtoMinor: s.cfg.ProtoMinor,
		JuiceFSVersion: s.cfg.Version, Ops: ops, Control: control,
		VolumeID: s.cfg.Engine.VolumeID(), VolumeName: s.cfg.Engine.VolumeName(),
		SessionID: s.cfg.Engine.SessionID(), Epoch: s.cfg.Epoch, PID: os.Getpid(),
		ReadOnly: s.cfg.Engine.ReadOnly(),
	})
	return b
}

func ageMs(nanos int64) int64 {
	if nanos == 0 {
		return -1
	}
	return time.Since(time.Unix(0, nanos)).Milliseconds()
}

func errReply(e syscall.Errno) wire.Reply { return wire.Reply{Status: uint32(e)} }

func jsonReply(v interface{}) wire.Reply {
	b, err := json.Marshal(v)
	if err != nil {
		return errReply(syscall.EIO)
	}
	if len(b) > wire.MaxReplyBody {
		return errReply(syscall.EMSGSIZE)
	}
	return wire.Reply{Body: b}
}

func (s *Server) acquireSlot(raw wire.Class) (func(), bool) {
	c := normalizeClass(raw)
	if s.classInFlight[c].Add(1) > int64(s.classCaps[c]) {
		s.classInFlight[c].Add(-1)
		return nil, false
	}
	if s.globalCap > 0 {
		if s.inFlight.Add(1) > int64(s.globalCap) {
			s.inFlight.Add(-1)
			s.classInFlight[c].Add(-1)
			return nil, false
		}
	} else {
		s.inFlight.Add(1)
	}
	return func() {
		s.inFlight.Add(-1)
		s.classInFlight[c].Add(-1)
	}, true
}

func (s *Server) handle(parentCtx context.Context, req wire.Request) (wire.Reply, bool, func(delivered bool)) {
	// Liveness and lifecycle ops are always exempt from in-flight caps so a
	// busy healthy helper always answers pings and shutdown promptly.
	switch req.Op {
	case wire.OpPing:
		count(&s.requests, req.Op.String())
		// No engine call, no lock, no network: answers while the NAS is gone.
		return jsonReply(wire.PingReply{
			Epoch: s.cfg.Epoch, UptimeMs: time.Since(s.start).Milliseconds(),
			MetaOKAgeMs: ageMs(s.metaOK.Load()), ObjectOKAgeMs: ageMs(s.objOK.Load()),
			InFlight: s.inFlight.Load(),
		}), false, nil
	case wire.OpShutdown:
		count(&s.requests, req.Op.String())
		// Announced after the reply is written: it cannot be cut off.
		return wire.Reply{}, true, func(bool) { s.shutOnce.Do(func() { close(s.shutdown) }) }
	case wire.OpHello:
		count(&s.requests, req.Op.String())
		return errReply(syscall.EINVAL), false, nil
	}

	release, ok := s.acquireSlot(opClass(req))
	if !ok {
		count(&s.refused, "busy")
		count(&s.refused, "busy:"+className(normalizeClass(opClass(req))))
		return wire.Reply{Status: uint32(syscall.EBUSY), Flags: wire.ReplyFlagNoPlace}, false, nil
	}
	defer release()

	count(&s.requests, req.Op.String())
	switch req.Op {
	case wire.OpStats:
		return jsonReply(wire.StatsReply{
			Epoch: s.cfg.Epoch, UptimeMs: time.Since(s.start).Milliseconds(),
			Requests: snapshot(&s.requests), Refused: snapshot(&s.refused),
			Connections: s.conns.Load(), Goroutines: runtime.NumGoroutine(),
			Metrics: s.cfg.Engine.Metrics(),
		}), false, nil
	case wire.OpGetAttr:
		var r wire.GetAttrRequest
		if json.Unmarshal(req.Body, &r) != nil || r.Inode == 0 {
			return errReply(syscall.EINVAL), false, nil
		}
		ctx, cancel := context.WithTimeout(parentCtx, s.deadline(req))
		defer cancel()
		a, st := s.cfg.Engine.GetAttr(ctx, r.Inode)
		if st != 0 {
			if parentCtx.Err() == nil && st != syscall.ETIMEDOUT && st != syscall.EINTR && st != syscall.EIO && st != syscall.ECANCELED {
				s.NoteMetaOK() // an answer such as ENOENT is a good round trip
			}
			return errReply(st), false, nil
		}
		s.NoteMetaOK()
		return jsonReply(a), false, nil
	case wire.OpOpen, wire.OpRead, wire.OpRelease, wire.OpPrefetch:
		rb := s.readBackend()
		if rb == nil {
			return errReply(syscall.ENOSYS), false, nil
		}
		ctx, cancel := context.WithTimeout(parentCtx, s.deadline(req))
		defer cancel()
		switch req.Op {
		case wire.OpOpen:
			rep, done := s.open(ctx, rb, req)
			return rep, false, done
		case wire.OpRead:
			rep, done := s.read(ctx, rb, req)
			return rep, false, done
		case wire.OpRelease:
			return s.release(ctx, rb, req), false, nil
		default:
			return s.prefetch(ctx, rb, req), false, nil
		}
	case wire.OpControl:
		cb := s.controlBackend()
		if cb == nil {
			return errReply(syscall.ENOSYS), false, nil
		}
		ctx, cancel := context.WithTimeout(parentCtx, s.deadline(req))
		defer cancel()
		return s.control(ctx, cb, req), false, nil
	case wire.OpLookup, wire.OpReadDir, wire.OpReadlink, wire.OpStatFS, wire.OpResolve:
		mb := s.metaBackend()
		if mb == nil {
			return errReply(syscall.ENOSYS), false, nil
		}
		ctx, cancel := context.WithTimeout(parentCtx, s.deadline(req))
		defer cancel()
		switch req.Op {
		case wire.OpResolve:
			pb, ok := s.cfg.Engine.(PathBackend)
			if !ok {
				return errReply(syscall.ENOSYS), false, nil
			}
			return s.resolve(ctx, parentCtx, pb, req), false, nil
		case wire.OpLookup:
			return s.lookup(ctx, parentCtx, mb, req), false, nil
		case wire.OpReadDir:
			return s.readDir(ctx, parentCtx, mb, req), false, nil
		case wire.OpReadlink:
			return s.readlink(ctx, parentCtx, mb, req), false, nil
		default:
			return s.statFS(ctx, parentCtx, mb), false, nil
		}
	case wire.OpMkdir, wire.OpUnlink, wire.OpRmdir, wire.OpRename, wire.OpSetAttr,
		wire.OpSymlink, wire.OpLink, wire.OpCreate, wire.OpWrite, wire.OpFsync, wire.OpSyncNow:
		wb := s.writeBackend()
		if wb == nil {
			if _, ok := s.cfg.Engine.(WriteBackend); ok && s.cfg.Engine.ReadOnly() {
				return errReply(syscall.EROFS), false, nil
			}
			return errReply(syscall.ENOSYS), false, nil
		}
		ctx, cancel := context.WithTimeout(parentCtx, s.deadline(req))
		defer cancel()
		return s.handleWrite(ctx, parentCtx, wb, req)
	}
	return errReply(syscall.ENOSYS), false, nil
}

func (s *Server) deadline(req wire.Request) time.Duration {
	if req.DeadlineMs > 0 {
		return time.Duration(req.DeadlineMs) * time.Millisecond
	}
	return s.cfg.DefaultDeadline
}

// opClass is the lane a request is counted in. Step 2 operations have a fixed
// lane: prefetch is always bulk, so it never takes a demand read's slot.
func opClass(req wire.Request) wire.Class {
	switch req.Op {
	case wire.OpControl:
		if len(req.Body) >= wire.ControlHeaderLen && binary.BigEndian.Uint32(req.Body[:4]) == meta.JMCreateFiles {
			return wire.ClassBulk
		}
		return wire.ClassCtl
	case wire.OpOpen, wire.OpRead, wire.OpRelease:
		return wire.ClassRead
	case wire.OpLookup, wire.OpReadDir, wire.OpReadlink, wire.OpStatFS, wire.OpResolve,
		wire.OpMkdir, wire.OpUnlink, wire.OpRmdir, wire.OpRename, wire.OpSetAttr, wire.OpSymlink, wire.OpLink:
		return wire.ClassMeta
	case wire.OpCreate, wire.OpWrite, wire.OpFsync, wire.OpSyncNow:
		return wire.ClassWrite
	case wire.OpPrefetch:
		return wire.ClassBulk
	}
	return req.Class
}

// badInode reports an inode a client may never name: 0, or a high-bit
// inode (the engine's internal files).
func badInode(ino uint64) bool { return ino == 0 || ino >= 1<<63 }

// badMetaInode rejects 0, high-bit synthetic inodes, and JuiceFS internal nodes.
// Root (1) is valid.
func badMetaInode(ino uint64) bool {
	return vfs.IsBadJMMetaInode(meta.Ino(ino))
}

// IsForbiddenMetaName reports whether name is an internal JuiceFS file that
// must never be exposed under parent.
func IsForbiddenMetaName(parent uint64, name string) bool {
	return vfs.IsForbiddenJMMetaName(meta.Ino(parent), name)
}

func validateMutateName(parent uint64, name []byte) syscall.Errno {
	return vfs.ValidateJMMutateName(meta.Ino(parent), name)
}

// netFailure reports an engine answer that says the NAS was not reached.
func netFailure(st syscall.Errno) bool {
	return st == syscall.ETIMEDOUT || st == syscall.EINTR || st == syscall.EIO || st == syscall.ECANCELED
}

func (s *Server) open(ctx context.Context, rb ReadBackend, req wire.Request) (wire.Reply, func(bool)) {
	r, ok := parseReq[wire.OpenRequest](req.Body)
	if !ok || badMetaInode(r.Inode) {
		return errReply(syscall.EINVAL), nil
	}
	if r.Flags&^(wire.OpenFlagWrite|wire.OpenFlagTrunc) != 0 || (r.Flags != 0 && r.Flags&wire.OpenFlagWrite == 0) {
		return errReply(syscall.EINVAL), nil
	}
	wb := s.writeBackend()
	writable := r.Flags != 0
	if writable && wb == nil {
		return errReply(syscall.EROFS), nil
	}
	if !s.reserveHandleSlot() {
		count(&s.refused, "too many handles")
		return errReply(syscall.EMFILE), nil
	}
	reserved := true
	defer func() {
		if reserved {
			s.unreserveHandleSlot()
		}
	}()
	var fh uint64
	var a wire.Attr
	var st syscall.Errno
	if writable {
		fh, a, st = wb.OpenWrite(ctx, r.Inode, r.Flags)
	} else {
		fh, a, st = rb.Open(ctx, r.Inode)
	}
	if st != 0 {
		if !netFailure(st) {
			s.NoteMetaOK()
		}
		return errReply(st), nil
	}
	s.NoteMetaOK()
	reserved = false
	if st := s.insertHandle(ctx, rb, wb, r.Inode, fh, writable); st != 0 {
		return errReply(st), nil
	}
	return jsonReply(wire.OpenReply{Handle: fh, Attr: a}), s.undeliveredCloser(rb, wb, fh, r.Inode)
}

func (s *Server) reserveHandleSlot() bool {
	s.hmu.Lock()
	defer s.hmu.Unlock()
	if s.closing.Load() || len(s.handles)+s.reservedHandles >= MaxHandles {
		return false
	}
	s.reservedHandles++
	return true
}

func (s *Server) unreserveHandleSlot() {
	s.hmu.Lock()
	s.reservedHandles--
	s.hmu.Unlock()
}

func (s *Server) undeliveredCloser(rb ReadBackend, wb WriteBackend, fh, ino uint64) func(bool) {
	return func(delivered bool) {
		if !delivered {
			fctx, cancel := context.WithTimeout(context.Background(), s.cfg.DefaultDeadline)
			s.closeHandle(fctx, rb, wb, fh, ino, false)
			cancel()
		}
	}
}

func (s *Server) insertHandle(ctx context.Context, rb ReadBackend, wb WriteBackend, ino, fh uint64, writable bool) syscall.Errno {
	var st syscall.Errno
	s.hmu.Lock()
	s.reservedHandles--
	switch {
	case ctx.Err() != nil:
		st = syscall.ETIMEDOUT
	case s.closing.Load() || len(s.handles) >= MaxHandles:
		st = syscall.EMFILE
	default:
		s.handles[fh] = &handle{fh: fh, ino: ino, writable: writable, drained: make(chan struct{})}
	}
	s.hmu.Unlock()
	if st != 0 {
		fctx, cancel := context.WithTimeout(context.Background(), s.cfg.DefaultDeadline)
		s.releaseEngineHandle(fctx, rb, wb, &handle{fh: fh, ino: ino, writable: writable})
		cancel()
	}
	return st
}

func (s *Server) useHandle(ino, fh uint64, needWrite bool) *handle {
	if ino == 0 || fh == 0 {
		return nil
	}
	s.hmu.Lock()
	defer s.hmu.Unlock()
	h := s.handles[fh]
	if h == nil || h.released || h.ino != ino || (needWrite && !h.writable) {
		return nil
	}
	h.refs++
	return h
}

func (s *Server) useHandleByFH(fh uint64, needWrite bool) *handle {
	if fh == 0 {
		return nil
	}
	s.hmu.Lock()
	defer s.hmu.Unlock()
	h := s.handles[fh]
	if h == nil || h.released || (needWrite && !h.writable) {
		return nil
	}
	h.refs++
	return h
}

func (s *Server) unuseHandle(rb ReadBackend, wb WriteBackend, h *handle) {
	s.hmu.Lock()
	h.refs--
	var claim bool
	if h.released && h.refs == 0 {
		close(h.drained)
		if !h.syncFlush && !h.claimed {
			h.claimed = true
			claim = true
		}
	}
	s.hmu.Unlock()
	if claim {
		fctx, cancel := context.WithTimeout(context.Background(), s.cfg.DefaultDeadline)
		s.releaseEngineHandle(fctx, rb, wb, h)
		cancel()
	}
}

func (s *Server) releaseEngineHandle(ctx context.Context, rb ReadBackend, wb WriteBackend, h *handle) syscall.Errno {
	var st syscall.Errno
	if h.writable && wb != nil {
		st = wb.Flush(ctx, h.ino, h.fh)
	}
	if rb != nil {
		rb.Release(h.ino, h.fh)
	}
	return st
}

// closeHandle releases fh of ino if the table still has it. When waitWrite is
// true and h is a writable handle with in-flight ops, it waits until they drain
// (or ctx expires) and runs Flush synchronously so errors propagate to OpRelease.
func (s *Server) closeHandle(ctx context.Context, rb ReadBackend, wb WriteBackend, fh, ino uint64, waitWrite bool) (bool, syscall.Errno) {
	s.hmu.Lock()
	h, ok := s.handles[fh]
	ok = ok && h.ino == ino
	if !ok {
		s.hmu.Unlock()
		return false, 0
	}
	now := s.dropLocked(h)
	if now {
		h.claimed = true
		s.hmu.Unlock()
		return true, s.releaseEngineHandle(ctx, rb, wb, h)
	}
	if !waitWrite || !h.writable {
		s.hmu.Unlock()
		return true, 0
	}
	h.syncFlush = true
	s.hmu.Unlock()

	select {
	case <-h.drained:
		s.hmu.Lock()
		claim := !h.claimed
		if claim {
			h.claimed = true
		}
		s.hmu.Unlock()
		if claim {
			return true, s.releaseEngineHandle(ctx, rb, wb, h)
		}
		return true, 0
	case <-ctx.Done():
		s.hmu.Lock()
		h.syncFlush = false
		claim := h.released && h.refs == 0 && !h.claimed
		if claim {
			h.claimed = true
		}
		s.hmu.Unlock()
		if claim {
			fctx, cancel := context.WithTimeout(context.Background(), s.cfg.DefaultDeadline)
			s.releaseEngineHandle(fctx, rb, wb, h)
			cancel()
		}
		return true, syscall.ETIMEDOUT
	}
}

// read answers OpRead. A read of at most 1 MiB borrows a pooled buffer; the
// returned func gives it back once the reply has been written.
func (s *Server) read(ctx context.Context, rb ReadBackend, req wire.Request) (wire.Reply, func(bool)) {
	r, err := wire.DecodeReadArgs(req.Body)
	if err != nil || r.Inode == 0 || r.Length == 0 || r.Length > wire.MaxReadLength || r.Offset+uint64(r.Length) < r.Offset {
		return errReply(syscall.EINVAL), nil
	}
	h := s.useHandle(r.Inode, r.Handle, false)
	if h == nil {
		return errReply(syscall.EBADF), nil
	}
	defer s.unuseHandle(rb, s.writeBackend(), h)
	var buf []byte
	var done func(bool)
	if r.Length <= readBufSize {
		bp := readBufPool.Get().(*[]byte)
		buf, done = (*bp)[:r.Length], func(bool) { readBufPool.Put(bp) }
	} else {
		buf = make([]byte, r.Length)
	}
	n, st := rb.Read(ctx, h.ino, h.fh, buf, r.Offset)
	if st != 0 {
		if done != nil {
			done(false)
		}
		return errReply(st), nil
	}
	s.objOK.Store(time.Now().UnixNano()) // bytes came from the cache or the object store
	return wire.Reply{Body: buf[:n]}, done
}

func (s *Server) release(ctx context.Context, rb ReadBackend, req wire.Request) wire.Reply {
	var r wire.ReleaseRequest
	if json.Unmarshal(req.Body, &r) != nil {
		return errReply(syscall.EINVAL)
	}
	ok, st := s.closeHandle(ctx, rb, s.writeBackend(), r.Handle, r.Inode, true)
	if !ok {
		return errReply(syscall.EBADF)
	}
	if st != 0 {
		return errReply(st)
	}
	return wire.Reply{}
}

func (s *Server) prefetch(ctx context.Context, rb ReadBackend, req wire.Request) wire.Reply {
	r, err := wire.DecodePrefetchArgs(req.Body)
	if err != nil || r.Reserved != 0 || badInode(r.Inode) || r.Length == 0 ||
		r.Length > wire.MaxPrefetchLength || r.Offset+uint64(r.Length) < r.Offset {
		return errReply(syscall.EINVAL)
	}
	if st := rb.Prefetch(ctx, r.Inode, r.Offset, r.Length); st != 0 {
		return errReply(st)
	}
	s.objOK.Store(time.Now().UnixNano())
	return wire.Reply{}
}

func (s *Server) control(ctx context.Context, cb ControlBackend, req wire.Request) wire.Reply {
	if len(req.Body) > wire.MaxBulkControlBody {
		return errReply(syscall.EINVAL)
	}
	cmd, payload, err := wire.DecodeControl(req.Body)
	if err != nil {
		return errReply(syscall.EINVAL)
	}
	if cmd != meta.JMCreateFiles && len(req.Body) > wire.MaxRequestBody {
		return errReply(syscall.EINVAL)
	}
	if !vfs.IsAllowedJMControlCmd(cmd) {
		return errReply(syscall.EPERM)
	}
	if vfs.IsWriteJMControlCmd(cmd) && s.writeBackend() == nil {
		return errReply(syscall.EPERM)
	}
	if st := vfs.ValidateJMControlPayload(cmd, payload); st != 0 {
		return errReply(st)
	}
	out, st := cb.Control(ctx, cmd, payload)
	if st != 0 {
		return errReply(st)
	}
	if len(out) > wire.MaxReplyBody {
		return errReply(syscall.EMSGSIZE)
	}
	return wire.Reply{Body: out}
}

func (s *Server) metaErr(parentCtx context.Context, st syscall.Errno) wire.Reply {
	if parentCtx.Err() == nil && !netFailure(st) {
		s.NoteMetaOK()
	}
	return errReply(st)
}

func (s *Server) lookup(ctx, parentCtx context.Context, mb MetaBackend, req wire.Request) wire.Reply {
	var r wire.LookupRequest
	if json.Unmarshal(req.Body, &r) != nil || badMetaInode(r.Parent) {
		return errReply(syscall.EINVAL)
	}
	if len(r.Name) == 0 || bytes.IndexByte(r.Name, '/') >= 0 || bytes.IndexByte(r.Name, 0) >= 0 {
		return errReply(syscall.EINVAL)
	}
	if len(r.Name) > 255 {
		return errReply(syscall.ENAMETOOLONG)
	}
	if IsForbiddenMetaName(r.Parent, string(r.Name)) {
		return errReply(syscall.ENOENT)
	}
	a, st := mb.Lookup(ctx, r.Parent, r.Name)
	if st != 0 {
		return s.metaErr(parentCtx, st)
	}
	if badMetaInode(a.Inode) {
		return errReply(syscall.ENOENT)
	}
	s.NoteMetaOK()
	return jsonReply(wire.LookupReply{Attr: a})
}

// resolve answers OpResolve. Every name is checked as lookup checks its one
// name. A path with "." or "..", and one of more than 4096 bytes, is left to the
// caller's walk (ENOTSUP).
func (s *Server) resolve(ctx, parentCtx context.Context, pb PathBackend, req wire.Request) wire.Reply {
	var r wire.ResolveRequest
	if json.Unmarshal(req.Body, &r) != nil || badMetaInode(r.Parent) || bytes.IndexByte(r.Path, 0) >= 0 {
		return errReply(syscall.EINVAL)
	}
	if len(r.Path) > 4096 {
		return errReply(syscall.ENOTSUP) // the walk has no limit for the whole path
	}
	parent := r.Parent
	for _, name := range bytes.Split(r.Path, []byte{'/'}) {
		switch {
		case len(name) == 0 || string(name) == "." || string(name) == "..":
			return errReply(syscall.ENOTSUP)
		case len(name) > 255:
			return errReply(syscall.ENAMETOOLONG)
		case IsForbiddenMetaName(parent, string(name)):
			return errReply(syscall.ENOENT)
		}
		parent = 0 // only the first folder is known; 0 is no special folder
	}
	a, st := pb.Resolve(ctx, r.Parent, r.Path)
	if st != 0 {
		return s.metaErr(parentCtx, st)
	}
	if badMetaInode(a.Inode) {
		return errReply(syscall.ENOENT)
	}
	s.NoteMetaOK()
	return jsonReply(wire.LookupReply{Attr: a})
}

func (s *Server) readDir(ctx, parentCtx context.Context, mb MetaBackend, req wire.Request) wire.Reply {
	var r wire.ReadDirRequest
	if json.Unmarshal(req.Body, &r) != nil || badMetaInode(r.Ino) {
		return errReply(syscall.EINVAL)
	}
	if r.MaxEntries == 0 || r.MaxEntries > MaxDirEntries {
		r.MaxEntries = MaxDirEntries
	}
	rep, st := mb.ReadDir(ctx, r.Ino, r.Plus, r.Offset, r.MaxEntries, r.CookieVerf, r.AfterName)
	if st != 0 {
		return s.metaErr(parentCtx, st)
	}
	s.NoteMetaOK()
	return jsonReply(rep)
}

func (s *Server) readlink(ctx, parentCtx context.Context, mb MetaBackend, req wire.Request) wire.Reply {
	var r wire.ReadlinkRequest
	if json.Unmarshal(req.Body, &r) != nil || badMetaInode(r.Ino) {
		return errReply(syscall.EINVAL)
	}
	target, st := mb.Readlink(ctx, r.Ino)
	if st != 0 {
		return s.metaErr(parentCtx, st)
	}
	s.NoteMetaOK()
	return jsonReply(wire.ReadlinkReply{Target: target})
}

func (s *Server) statFS(ctx, parentCtx context.Context, mb MetaBackend) wire.Reply {
	rep, st := mb.StatFS(ctx)
	if st != 0 {
		return s.metaErr(parentCtx, st)
	}
	s.NoteMetaOK()
	return jsonReply(rep)
}

const validSetAttrMask = wire.SetAttrMode | wire.SetAttrUid | wire.SetAttrGid | wire.SetAttrSize |
	wire.SetAttrAtime | wire.SetAttrMtime | wire.SetAttrAtimeNow | wire.SetAttrMtimeNow

func (s *Server) attrOrErr(parentCtx context.Context, a wire.Attr, st syscall.Errno) wire.Reply {
	if st != 0 {
		return s.metaErr(parentCtx, st)
	}
	s.NoteMetaOK()
	return jsonReply(a)
}

func (s *Server) errOrEmpty(parentCtx context.Context, st syscall.Errno) wire.Reply {
	if st != 0 {
		return s.metaErr(parentCtx, st)
	}
	s.NoteMetaOK()
	return wire.Reply{}
}

func parseReq[T any](body []byte) (T, bool) {
	var v T
	return v, json.Unmarshal(body, &v) == nil
}

func (s *Server) handleWrite(ctx, parentCtx context.Context, wb WriteBackend, req wire.Request) (wire.Reply, bool, func(bool)) {
	switch req.Op {
	case wire.OpMkdir:
		r, ok := parseReq[wire.MkdirRequest](req.Body)
		if !ok || badMetaInode(r.Parent) || r.Mode&^0o7777 != 0 {
			return errReply(syscall.EINVAL), false, nil
		}
		if st := validateMutateName(r.Parent, r.Name); st != 0 {
			return errReply(st), false, nil
		}
		a, st := wb.Mkdir(ctx, r.Parent, r.Name, r.Mode, r.Umask)
		return s.attrOrErr(parentCtx, a, st), false, nil
	case wire.OpUnlink, wire.OpRmdir:
		r, ok := parseReq[wire.UnlinkRequest](req.Body)
		if !ok || badMetaInode(r.Parent) {
			return errReply(syscall.EINVAL), false, nil
		}
		if st := validateMutateName(r.Parent, r.Name); st != 0 {
			return errReply(st), false, nil
		}
		if req.Op == wire.OpUnlink {
			return s.errOrEmpty(parentCtx, wb.Unlink(ctx, r.Parent, r.Name)), false, nil
		}
		return s.errOrEmpty(parentCtx, wb.Rmdir(ctx, r.Parent, r.Name)), false, nil
	case wire.OpRename:
		r, ok := parseReq[wire.RenameRequest](req.Body)
		if !ok || badMetaInode(r.Parent) || badMetaInode(r.NewParent) ||
			r.Flags&^(wire.RenameFlagNoReplace|wire.RenameFlagExchange) != 0 ||
			r.Flags == (wire.RenameFlagNoReplace|wire.RenameFlagExchange) {
			return errReply(syscall.EINVAL), false, nil
		}
		if st := validateMutateName(r.Parent, r.Name); st != 0 {
			return errReply(st), false, nil
		}
		if st := validateMutateName(r.NewParent, r.NewName); st != 0 {
			return errReply(st), false, nil
		}
		if gb, ok := s.cfg.Engine.(RenameGuessBackend); ok && r.Guess && !badMetaInode(r.Src) && (r.Dst == 0 || !badMetaInode(r.Dst)) {
			gb.RenameGuess(r.Parent, r.Name, r.Src, r.NewParent, r.NewName, r.Dst, r.DstDir)
		}
		return s.errOrEmpty(parentCtx, wb.Rename(ctx, r.Parent, r.Name, r.NewParent, r.NewName, r.Flags)), false, nil
	case wire.OpSetAttr:
		r, ok := parseReq[wire.SetAttrRequest](req.Body)
		if !ok || badMetaInode(r.Ino) || r.Set&^validSetAttrMask != 0 ||
			(r.Set&wire.SetAttrMode != 0 && r.Mode&^0o7777 != 0) ||
			(r.Set&wire.SetAttrSize != 0 && r.Size > math.MaxInt64) ||
			(r.Set&wire.SetAttrAtime != 0 && (r.Atime < 0 || r.Atime > math.MaxInt64/1_000_000_000-1 || r.Atimensec >= 1_000_000_000)) ||
			(r.Set&wire.SetAttrMtime != 0 && (r.Mtime < 0 || r.Mtime > math.MaxInt64/1_000_000_000-1 || r.Mtimensec >= 1_000_000_000)) {
			return errReply(syscall.EINVAL), false, nil
		}
		a, st := wb.SetAttr(ctx, r)
		return s.attrOrErr(parentCtx, a, st), false, nil
	case wire.OpSymlink:
		r, ok := parseReq[wire.SymlinkRequest](req.Body)
		if !ok || badMetaInode(r.Parent) {
			return errReply(syscall.EINVAL), false, nil
		}
		if st := validateMutateName(r.Parent, r.Name); st != 0 {
			return errReply(st), false, nil
		}
		if len(r.Target) == 0 || bytes.IndexByte(r.Target, 0) >= 0 {
			return errReply(syscall.EINVAL), false, nil
		}
		if len(r.Target) > 4096 {
			return errReply(syscall.ENAMETOOLONG), false, nil
		}
		a, st := wb.Symlink(ctx, r.Parent, r.Name, r.Target)
		return s.attrOrErr(parentCtx, a, st), false, nil
	case wire.OpLink:
		r, ok := parseReq[wire.LinkRequest](req.Body)
		if !ok || badMetaInode(r.Ino) || badMetaInode(r.NewParent) {
			return errReply(syscall.EINVAL), false, nil
		}
		if st := validateMutateName(r.NewParent, r.NewName); st != 0 {
			return errReply(st), false, nil
		}
		a, st := wb.Link(ctx, r.Ino, r.NewParent, r.NewName)
		return s.attrOrErr(parentCtx, a, st), false, nil
	case wire.OpCreate:
		rep, done := s.create(ctx, parentCtx, wb, req)
		return rep, false, done
	case wire.OpWrite:
		return s.write(ctx, wb, req), false, nil
	case wire.OpFsync:
		return s.fsync(ctx, wb, req), false, nil
	case wire.OpSyncNow:
		return s.syncNow(ctx, wb, req), false, nil
	}
	return errReply(syscall.ENOSYS), false, nil
}

func (s *Server) create(ctx, parentCtx context.Context, wb WriteBackend, req wire.Request) (wire.Reply, func(bool)) {
	r, ok := parseReq[wire.CreateRequest](req.Body)
	if !ok || badMetaInode(r.Parent) || r.Mode&^0o7777 != 0 || r.Flags&^(wire.CreateFlagExcl|wire.CreateFlagTrunc) != 0 {
		return errReply(syscall.EINVAL), nil
	}
	if st := validateMutateName(r.Parent, r.Name); st != 0 {
		return errReply(st), nil
	}
	if !s.reserveHandleSlot() {
		count(&s.refused, "too many handles")
		return errReply(syscall.EMFILE), nil
	}
	reserved := true
	defer func() {
		if reserved {
			s.unreserveHandleSlot()
		}
	}()
	fh, a, st := wb.Create(ctx, r.Parent, r.Name, r.Mode, r.Umask, r.Flags)
	if st != 0 {
		return s.metaErr(parentCtx, st), nil
	}
	s.NoteMetaOK()
	rb := s.readBackend()
	reserved = false
	if st := s.insertHandle(ctx, rb, wb, a.Inode, fh, true); st != 0 {
		return errReply(st), nil
	}
	return jsonReply(wire.CreateReply{FH: fh, Attr: a}), s.undeliveredCloser(rb, wb, fh, a.Inode)
}

func (s *Server) write(ctx context.Context, wb WriteBackend, req wire.Request) wire.Reply {
	fh, off, data, err := wire.DecodeWrite(req.Body)
	if err != nil || len(data) > wire.MaxWriteChunk {
		return errReply(syscall.EINVAL)
	}
	if off > math.MaxInt64 || off+uint64(len(data)) < off || off+uint64(len(data)) > math.MaxInt64 {
		return errReply(syscall.EFBIG)
	}
	h := s.useHandleByFH(fh, true)
	if h == nil {
		return errReply(syscall.EBADF)
	}
	defer s.unuseHandle(s.readBackend(), wb, h)
	if len(data) == 0 {
		return wire.Reply{Body: wire.EncodeWriteReply(0)}
	}
	written, st := wb.Write(ctx, h.ino, h.fh, data, off)
	if st != 0 {
		return errReply(st)
	}
	s.objOK.Store(time.Now().UnixNano())
	return wire.Reply{Body: wire.EncodeWriteReply(written)}
}

func (s *Server) fsync(ctx context.Context, wb WriteBackend, req wire.Request) wire.Reply {
	r, ok := parseReq[wire.FsyncRequest](req.Body)
	if !ok || r.Ino == 0 {
		return errReply(syscall.EINVAL)
	}
	h := s.useHandle(r.Ino, r.FH, true)
	if h == nil {
		return errReply(syscall.EBADF)
	}
	defer s.unuseHandle(s.readBackend(), wb, h)
	if st := wb.Fsync(ctx, h.ino, h.fh, r.Flush); st != 0 {
		return errReply(st)
	}
	s.objOK.Store(time.Now().UnixNano())
	return wire.Reply{}
}

// syncNow answers OpSyncNow (patch 0055).
func (s *Server) syncNow(ctx context.Context, wb WriteBackend, req wire.Request) wire.Reply {
	r, ok := parseReq[wire.SyncNowRequest](req.Body)
	if !ok || r.Ino == 0 {
		return errReply(syscall.EINVAL)
	}
	sf, ok := wb.(SoFarBackend)
	if !ok {
		return errReply(syscall.ENOSYS)
	}
	h := s.useHandle(r.Ino, r.FH, true)
	if h == nil {
		return errReply(syscall.EBADF)
	}
	defer s.unuseHandle(s.readBackend(), wb, h)
	switch r.Wait {
	case wire.SyncNowMark:
		mark, st := sf.MarkSoFar(ctx, h.ino, h.fh)
		if st != 0 {
			return errReply(st)
		}
		return jsonReply(wire.SyncNowReply{Mark: mark})
	case wire.SyncNowSent:
		if st := sf.SentSoFar(ctx, h.ino, h.fh, r.Mark); st != 0 {
			return errReply(st)
		}
	case wire.SyncNowKept:
		if st := sf.KeptSoFar(ctx, h.ino, h.fh, r.Mark); st != 0 {
			return errReply(st)
		}
	default:
		return errReply(syscall.EINVAL)
	}
	s.objOK.Store(time.Now().UnixNano())
	return wire.Reply{}
}
