package enginehost

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

// ErrClosed is returned by a client after Close.
var ErrClosed = errors.New("engine client closed")

// ErrCallEnded marks the timeout of a delete or rename that the helper answered:
// the call is over and has no later effect. A timeout without this mark says
// nothing: the helper can still be at work on the call.
var ErrCallEnded = errors.New("engine call ended by its deadline")

// answerWait is how long past its deadline a delete or rename waits for that
// answer. The helper starts no new attempt after the deadline, and one attempt ends
// with the 30 s read timeout of its Redis client.
var answerWait = 35 * time.Second

// ErrNoPlace marks a call that found no free place, here or in the helper. It was never
// done. A plain EBUSY is an answer: a rename met another file than it may replace.
var ErrNoPlace = fmt.Errorf("the engine has no place for one more call: %w", syscall.EBUSY)

// StatusError is a non-zero reply status (an errno of this host).
type StatusError struct {
	Op     wire.Op
	Status syscall.Errno
}

func (e *StatusError) Error() string { return fmt.Sprintf("engine %s: %v", e.Op, e.Status) }
func (e *StatusError) Unwrap() error { return e.Status }

const numClasses = 5

// DefaultClassLimits returns the default per-class concurrency caps (design 2.9).
// Each class has its own semaphore and idle pool so saturating bulk/background
// work can never starve control, metadata, or demand reads.
func DefaultClassLimits() map[wire.Class]int {
	return map[wire.Class]int{
		wire.ClassCtl:   16,
		wire.ClassRead:  96, // matches jmengine.DefaultClassCaps()[ClassRead] for cold uncached folder bursts
		wire.ClassMeta:  64, // matches jmengine.DefaultClassCaps()[ClassMeta] for concurrent GetAttr/AuthoritativeSize bursts
		wire.ClassWrite: 16, // a change in place holds one until the server has it
		wire.ClassBulk:  12,
	}
}

func normalizeClass(c wire.Class) wire.Class {
	if c >= numClasses {
		return wire.ClassBulk
	}
	return c
}

// Client talks to one helper (one epoch). Each connection carries one request
// at a time; each class has a bounded concurrency semaphore and idle pool.
type Client struct {
	path    string
	token   []byte
	sems    [numClasses]chan struct{}
	poolCap [numClasses]int
	mu      sync.Mutex
	idle    map[wire.Class][]net.Conn
	shut    bool

	// The peer's protocol version and capabilities from its latest hello.
	peerMajor, peerMinor atomic.Int32
	peerControl          atomic.Bool
	peerResolve          atomic.Bool // the peer resolves a path in one round trip (OpResolve)
	peerSyncNow          atomic.Bool // the peer flushes what is written so far (OpSyncNow)
	peerMeta             atomic.Bool
	peerWrites           atomic.Bool
}

func newClient(path string, token []byte) *Client {
	return newClientWithLimits(path, token, nil)
}

func newClientWithLimits(path string, token []byte, limits map[wire.Class]int) *Client {
	cl := &Client{path: path, token: token, idle: map[wire.Class][]net.Conn{}}
	defaults := DefaultClassLimits()
	for c := wire.Class(0); c < numClasses; c++ {
		n := defaults[c]
		if limits != nil {
			if v, ok := limits[c]; ok && v > 0 {
				n = v
			}
		}
		if n <= 0 {
			n = 1
		}
		cl.poolCap[c] = n
		cl.sems[c] = make(chan struct{}, n)
	}
	return cl
}

// dialHello opens a connection and completes the hello before deadline.
func dialHello(path string, token []byte, major int, deadline time.Time) (net.Conn, wire.HelloReply, error) {
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	return dialHelloCtx(ctx, path, token, major)
}

// dialHelloCtx is dialHello bounded by ctx: when ctx ends the connection is
// closed, so a dial or hello that waits on a slow peer returns at once.
func dialHelloCtx(ctx context.Context, path string, token []byte, major int) (net.Conn, wire.HelloReply, error) {
	var h wire.HelloReply
	var d net.Dialer
	c, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, h, err
	}
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	body, _ := json.Marshal(wire.HelloRequest{ProtoMajor: major, ProtoMinor: wire.ProtoMinor, Token: hex.EncodeToString(token)})
	werr := wire.WriteRequest(c, wire.Request{Op: wire.OpHello, Class: wire.ClassCtl, Body: body})
	// A refused peer gets its answer before it writes; read it either way.
	r, err := wire.ReadReply(c)
	if err != nil && werr != nil {
		err = werr
	}
	if !stop() || err != nil {
		c.Close()
		if cerr := ctx.Err(); cerr != nil {
			err = cerr
		}
		if err == nil {
			err = ErrClosed
		}
		return nil, h, err
	}
	if len(r.Body) > 0 {
		_ = json.Unmarshal(r.Body, &h)
	}
	if r.Status != 0 {
		c.Close()
		return nil, h, &StatusError{Op: wire.OpHello, Status: syscall.Errno(r.Status)}
	}
	return c, h, nil
}

// noteHello records the peer's protocol version and advertised capabilities.
func (cl *Client) noteHello(h wire.HelloReply) {
	cl.peerMajor.Store(int32(h.ProtoMajor))
	cl.peerMinor.Store(int32(h.ProtoMinor))
	cl.peerControl.Store(slices.Contains(h.Ops, wire.OpControl.String()))
	cl.peerResolve.Store(slices.Contains(h.Ops, wire.OpResolve.String()))
	cl.peerSyncNow.Store(slices.Contains(h.Ops, wire.OpSyncNow.String()))
	cl.peerMeta.Store(
		slices.Contains(h.Ops, wire.OpLookup.String()) &&
			slices.Contains(h.Ops, wire.OpReadDir.String()) &&
			slices.Contains(h.Ops, wire.OpReadlink.String()) &&
			slices.Contains(h.Ops, wire.OpStatFS.String()),
	)
	cl.peerWrites.Store(
		!h.ReadOnly &&
			slices.Contains(h.Ops, wire.OpMkdir.String()) &&
			slices.Contains(h.Ops, wire.OpUnlink.String()) &&
			slices.Contains(h.Ops, wire.OpRmdir.String()) &&
			slices.Contains(h.Ops, wire.OpRename.String()) &&
			slices.Contains(h.Ops, wire.OpSetAttr.String()) &&
			slices.Contains(h.Ops, wire.OpSymlink.String()) &&
			slices.Contains(h.Ops, wire.OpLink.String()) &&
			slices.Contains(h.Ops, wire.OpCreate.String()) &&
			slices.Contains(h.Ops, wire.OpWrite.String()) &&
			slices.Contains(h.Ops, wire.OpFsync.String()),
	)
}

// SupportsReads reports whether the peer speaks protocol 1.1 or later:
// OpOpen, OpRead, OpRelease and OpPrefetch (engine-direct step 2).
func (cl *Client) SupportsReads() bool {
	return cl.peerMajor.Load() == wire.ProtoMajor && cl.peerMinor.Load() >= 1
}

// SupportsControl reports whether the peer speaks protocol 1.2 or later and
// advertises OpControl in its hello (engine-direct step 3).
func (cl *Client) SupportsControl() bool {
	return cl.peerMajor.Load() == wire.ProtoMajor && cl.peerMinor.Load() >= 2 && cl.peerControl.Load()
}

// SupportsMeta reports whether the peer speaks protocol 1.3 or later and
// advertises lookup, readdir, readlink and statfs in its hello (engine-direct step 4).
func (cl *Client) SupportsMeta() bool {
	return cl.peerMajor.Load() == wire.ProtoMajor && cl.peerMinor.Load() >= 3 && cl.peerMeta.Load()
}

// SupportsResolve reports whether the peer resolves a whole path in one
// metadata round trip (OpResolve in its hello; juicefs patch 0046).
func (cl *Client) SupportsResolve() bool {
	return cl.SupportsMeta() && cl.peerResolve.Load()
}

// SupportsSyncNow reports whether the peer can wait for what was written so far
// without holding later writes (OpSyncNow in its hello; juicefs patch 0055).
func (cl *Client) SupportsSyncNow() bool {
	return cl.SupportsWrites() && cl.peerSyncNow.Load()
}

// SupportsWrites reports whether the peer speaks protocol 1.4 or later, is not
// read-only, and advertises all 10 write/namespace ops in its hello (step 5).
func (cl *Client) SupportsWrites() bool {
	return cl.peerMajor.Load() == wire.ProtoMajor && cl.peerMinor.Load() >= 4 && cl.peerWrites.Load()
}

func (cl *Client) isClosed() bool {
	cl.mu.Lock()
	shut := cl.shut
	cl.mu.Unlock()
	return shut
}

func (cl *Client) get(class wire.Class, deadline time.Time) (net.Conn, error) {
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	return cl.getCtx(ctx, class)
}

// helloBound bounds a new connection's hello when ctx has no deadline.
const helloBound = 10 * time.Second

func (cl *Client) getCtx(ctx context.Context, class wire.Class) (net.Conn, error) {
	class = normalizeClass(class)
	cl.mu.Lock()
	if cl.shut {
		cl.mu.Unlock()
		return nil, ErrClosed
	}
	if n := len(cl.idle[class]); n > 0 {
		c := cl.idle[class][n-1]
		cl.idle[class] = cl.idle[class][:n-1]
		cl.mu.Unlock()
		return c, nil
	}
	cl.mu.Unlock()
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, helloBound)
		defer cancel()
	}
	c, h, err := dialHelloCtx(ctx, cl.path, cl.token, wire.ProtoMajor)
	if err == nil {
		cl.noteHello(h)
	}
	return c, err
}

func (cl *Client) put(class wire.Class, c net.Conn) {
	class = normalizeClass(class)
	cl.mu.Lock()
	defer cl.mu.Unlock()
	if cl.shut || len(cl.idle[class]) >= cl.poolCap[class] {
		c.Close()
		return
	}
	cl.idle[class] = append(cl.idle[class], c)
}

// Call sends one request and returns the reply body. timeout bounds the
// whole call here and is sent to the helper as the request deadline.
// When the class's concurrency lane is full, Call fails fast with EBUSY
// without affecting other classes. OpPing and OpShutdown bypass lane limits.
func (cl *Client) Call(class wire.Class, op wire.Op, req interface{}, timeout time.Duration) ([]byte, error) {
	if cl.isClosed() {
		return nil, ErrClosed
	}
	normClass := normalizeClass(class)
	if op != wire.OpPing && op != wire.OpShutdown {
		sem := cl.sems[normClass]
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		default:
			return nil, fmt.Errorf("engine %s: %w", op, ErrNoPlace)
		}
	}
	deadline := time.Now().Add(timeout)
	c, err := cl.get(normClass, deadline)
	if err != nil {
		return nil, err
	}
	var body []byte
	if req != nil {
		if body, err = json.Marshal(req); err != nil {
			cl.put(normClass, c)
			return nil, err
		}
	}
	_ = c.SetDeadline(deadline)
	if err := wire.WriteRequest(c, wire.Request{Op: op, Class: class, DeadlineMs: uint32(timeout / time.Millisecond), Body: body}); err != nil {
		c.Close()
		return nil, err
	}
	r, err := wire.ReadReply(c)
	if err != nil {
		// Closing the connection is the cancel (design 2.9).
		c.Close()
		return nil, err
	}
	_ = c.SetDeadline(time.Time{})
	if op == wire.OpShutdown {
		c.Close()
	} else {
		cl.put(normClass, c)
	}
	if r.Flags&wire.ReplyFlagNoPlace != 0 {
		return nil, fmt.Errorf("engine %s: %w", op, ErrNoPlace)
	}
	if r.Status != 0 {
		return nil, &StatusError{Op: op, Status: syscall.Errno(r.Status)}
	}
	return r.Body, nil
}

// Ping answers without the NAS or an engine lock.
func (cl *Client) Ping(timeout time.Duration) (wire.PingReply, error) {
	var p wire.PingReply
	b, err := cl.Call(wire.ClassCtl, wire.OpPing, nil, timeout)
	if err == nil {
		err = json.Unmarshal(b, &p)
	}
	return p, err
}

// Stats returns the helper's counters and engine metrics.
func (cl *Client) Stats(timeout time.Duration) (wire.StatsReply, error) {
	var s wire.StatsReply
	b, err := cl.Call(wire.ClassCtl, wire.OpStats, nil, timeout)
	if err == nil {
		err = json.Unmarshal(b, &s)
	}
	return s, err
}

// GetAttr reads one inode's attributes through the engine.
func (cl *Client) GetAttr(ino uint64, timeout time.Duration) (wire.Attr, error) {
	var a wire.Attr
	b, err := cl.Call(wire.ClassMeta, wire.OpGetAttr, wire.GetAttrRequest{Inode: ino}, timeout)
	if err == nil {
		err = json.Unmarshal(b, &a)
	}
	return a, err
}

// Shutdown asks the helper to stop accepting, flush, close its session and
// exit. It returns once the helper acknowledged.
func (cl *Client) Shutdown(timeout time.Duration) error {
	_, err := cl.Call(wire.ClassCtl, wire.OpShutdown, nil, timeout)
	return err
}

// Close drops every idle connection; later calls fail with ErrClosed.
func (cl *Client) Close() {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	cl.shut = true
	for k, cs := range cl.idle {
		for _, c := range cs {
			c.Close()
		}
		delete(cl.idle, k)
	}
}

// exchange is one request on a class lane for the step-2 operations. The
// reply body comes back as bytes, or when into is set goes straight into dst
// (raw file bytes: no second buffer). ctx is the cancel: when it ends the
// connection is closed, which cancels the blocked call in the helper at once
// (design 2.9); a connection that was cut is never reused. A reply status is
// returned as the bare syscall.Errno it carries; a full lane is ErrNoPlace. A delete or
// rename waits a little longer for its answer (ErrCallEnded).
func (cl *Client) exchange(ctx context.Context, class wire.Class, op wire.Op, body, dst []byte, into bool) ([]byte, int, error) {
	supported := cl.SupportsReads()
	switch op {
	case wire.OpControl:
		supported = cl.SupportsControl()
	case wire.OpLookup, wire.OpReadDir, wire.OpReadlink, wire.OpStatFS:
		supported = cl.SupportsMeta()
	case wire.OpResolve:
		supported = cl.SupportsResolve()
	case wire.OpMkdir, wire.OpUnlink, wire.OpRmdir, wire.OpRename, wire.OpSetAttr,
		wire.OpSymlink, wire.OpLink, wire.OpCreate, wire.OpWrite, wire.OpFsync:
		supported = cl.SupportsWrites()
	case wire.OpSyncNow:
		supported = cl.SupportsSyncNow()
	}
	if !supported {
		return nil, 0, syscall.ENOSYS
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if cl.isClosed() {
		return nil, 0, ErrClosed
	}
	class = normalizeClass(class)
	select {
	case cl.sems[class] <- struct{}{}:
		defer func() { <-cl.sems[class] }()
	default:
		return nil, 0, ErrNoPlace
	}
	c, err := cl.getCtx(ctx, class)
	if err != nil {
		return nil, 0, err
	}
	cut := ctx
	switch op {
	case wire.OpUnlink, wire.OpRmdir, wire.OpRename:
		var done context.CancelFunc
		cut, done = pastDeadline(ctx, answerWait)
		defer done()
	}
	stop := context.AfterFunc(cut, func() { _ = c.Close() })
	var ms uint32
	if dl, ok := ctx.Deadline(); ok {
		ms = uint32(min(max(time.Until(dl)/time.Millisecond, 1), math.MaxUint32))
	}
	var status uint32
	var noPlace bool
	var n int
	var rbody []byte
	err = wire.WriteRequest(c, wire.Request{Op: op, Class: class, DeadlineMs: ms, Body: body})
	if err == nil && into {
		status, n, err = wire.ReadReplyInto(c, dst)
		noPlace = syscall.Errno(status) == syscall.EBUSY // a read has no other EBUSY
	} else if err == nil {
		var r wire.Reply
		r, err = wire.ReadReply(c)
		status, rbody, noPlace = r.Status, r.Body, r.Flags&wire.ReplyFlagNoPlace != 0
	}
	// stop() false: ctx ended and its func closes (or closed) the connection.
	// A reply read in full is still a good answer.
	if live := stop(); err != nil || !live {
		c.Close()
	} else {
		cl.put(class, c)
	}
	if err != nil {
		if cerr := ctx.Err(); cerr != nil {
			err = cerr
		}
		return nil, 0, err
	}
	if noPlace {
		return nil, 0, ErrNoPlace
	}
	if status != 0 {
		// The helper's own timer can be a moment before ctx.
		if cut != ctx && (syscall.Errno(status) == syscall.ETIMEDOUT || errors.Is(ctx.Err(), context.DeadlineExceeded)) {
			return nil, 0, fmt.Errorf("%w: %w", ErrCallEnded, context.DeadlineExceeded)
		}
		return nil, 0, syscall.Errno(status)
	}
	return rbody, n, nil
}

// pastDeadline ends wait after ctx's deadline, or with ctx when that is cancelled.
func pastDeadline(ctx context.Context, wait time.Duration) (context.Context, context.CancelFunc) {
	out, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t := time.NewTimer(wait)
			defer t.Stop()
			select {
			case <-t.C:
			case <-out.Done():
			}
		}
		cancel()
	})
	return out, func() { stop(); cancel() }
}

// Open opens one regular file (ClassRead) and returns the helper's handle,
// valid for this helper (epoch) until Release. Non-zero flags must be portable
// wire OpenFlag* bits and require SupportsWrites.
func (cl *Client) Open(ctx context.Context, ino uint64, flags uint32) (fh uint64, attr wire.Attr, err error) {
	if !cl.SupportsReads() {
		return 0, wire.Attr{}, syscall.ENOSYS
	}
	if flags != 0 {
		if flags&^(wire.OpenFlagWrite|wire.OpenFlagTrunc) != 0 || flags&wire.OpenFlagWrite == 0 {
			return 0, wire.Attr{}, syscall.EINVAL
		}
		if !cl.SupportsWrites() {
			return 0, wire.Attr{}, syscall.EROFS
		}
	}
	body, _ := json.Marshal(wire.OpenRequest{Inode: ino, Flags: flags})
	b, _, err := cl.exchange(ctx, wire.ClassRead, wire.OpOpen, body, nil, false)
	if err != nil {
		return 0, wire.Attr{}, err
	}
	var r wire.OpenReply
	if err := json.Unmarshal(b, &r); err != nil {
		return 0, wire.Attr{}, err
	}
	return r.Handle, r.Attr, nil
}

// ReadInto reads len(dst) bytes at off (ClassRead), the reply body going
// straight from the socket into dst. A result shorter than dst means the file
// ends at off+n. An empty dst answers 0, nil without a round trip; one over
// wire.MaxReadLength is EINVAL. On an error or a cancelled ctx dst may hold
// partial bytes and n is 0.
func (cl *Client) ReadInto(ctx context.Context, ino, fh, off uint64, dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	if len(dst) > wire.MaxReadLength || off+uint64(len(dst)) < off {
		return 0, syscall.EINVAL
	}
	args := wire.ReadArgs{Inode: ino, Handle: fh, Offset: off, Length: uint32(len(dst))}
	_, n, err := cl.exchange(ctx, wire.ClassRead, wire.OpRead, args.Encode(), dst, true)
	return n, err
}

// Release closes a handle from Open (ClassRead).
func (cl *Client) Release(ctx context.Context, ino, fh uint64) error {
	body, _ := json.Marshal(wire.ReleaseRequest{Inode: ino, Handle: fh})
	_, _, err := cl.exchange(ctx, wire.ClassRead, wire.OpRelease, body, nil, false)
	return err
}

// Prefetch asks the helper to warm the blocks of [off, off+length) into its
// local cache (ClassBulk, so it never takes a demand read's lane). No file
// bytes cross the socket: the reply is empty. A zero length is a no-op.
func (cl *Client) Prefetch(ctx context.Context, ino, off uint64, length uint32) error {
	if length == 0 {
		return nil
	}
	if length > wire.MaxPrefetchLength || off+uint64(length) < off {
		return syscall.EINVAL
	}
	args := wire.PrefetchArgs{Inode: ino, Offset: off, Length: length}
	_, _, err := cl.exchange(ctx, wire.ClassBulk, wire.OpPrefetch, args.Encode(), nil, false)
	return err
}

// Control sends one JuiceFS control message on ClassCtl and returns the raw
// control reply bytes. A payload exceeding wire.MaxRequestBody-4 returns EINVAL.
func (cl *Client) Control(ctx context.Context, cmd uint32, payload []byte) ([]byte, error) {
	if len(payload) > wire.MaxRequestBody-wire.ControlHeaderLen {
		return nil, syscall.EINVAL
	}
	b, _, err := cl.exchange(ctx, wire.ClassCtl, wire.OpControl, wire.EncodeControl(cmd, payload), nil, false)
	return b, err
}

// Lookup resolves one child name under parent on ClassMeta.
func (cl *Client) Lookup(ctx context.Context, parent uint64, name string) (wire.Attr, error) {
	body, _ := json.Marshal(wire.LookupRequest{Parent: parent, Name: []byte(name)})
	b, _, err := cl.exchange(ctx, wire.ClassMeta, wire.OpLookup, body, nil, false)
	if err != nil {
		return wire.Attr{}, err
	}
	var r wire.LookupReply
	if err := json.Unmarshal(b, &r); err != nil {
		return wire.Attr{}, err
	}
	return r.Attr, nil
}

// Resolve walks path (names separated by "/") from parent in one metadata
// round trip. ENOTSUP: the helper cannot, and the caller walks by Lookup.
func (cl *Client) Resolve(ctx context.Context, parent uint64, path string) (wire.Attr, error) {
	r, err := exchangeJSON[wire.LookupReply](cl, ctx, wire.ClassMeta, wire.OpResolve, wire.ResolveRequest{Parent: parent, Path: []byte(path)})
	return r.Attr, err
}

// ReadDir lists directory entries on ClassMeta using snapshot cookies and
// AfterName fallback. For the initial call pass offset=0, cookieVerf=0,
// afterName=nil; for subsequent pages pass the previous reply's NextOffset,
// CookieVerf, and last entry Name so an evicted or expired snapshot resumes
// deterministically without skipping or duplicating entries.
//
// Progress invariant: a non-EOF reply must return non-empty entries and
// advance: under the same non-zero CookieVerf NextOffset must exceed offset;
// for cookie-less replies (CookieVerf == 0) with AfterName the first entry must
// sort strictly after AfterName, or without AfterName NextOffset must exceed
// offset. Stalled replies return EIO.
func (cl *Client) ReadDir(ctx context.Context, ino uint64, plus bool, offset uint64, maxEntries uint32, cookieVerf uint64, afterName []byte) (wire.ReadDirReply, error) {
	body, _ := json.Marshal(wire.ReadDirRequest{
		Ino: ino, Plus: plus, Offset: offset, MaxEntries: maxEntries,
		CookieVerf: cookieVerf, AfterName: afterName,
	})
	b, _, err := cl.exchange(ctx, wire.ClassMeta, wire.OpReadDir, body, nil, false)
	if err != nil {
		return wire.ReadDirReply{}, err
	}
	var r wire.ReadDirReply
	if err := json.Unmarshal(b, &r); err != nil {
		return wire.ReadDirReply{}, err
	}
	if !r.EOF {
		if len(r.Entries) == 0 {
			return wire.ReadDirReply{}, syscall.EIO
		}
		if r.CookieVerf != 0 {
			if r.CookieVerf == cookieVerf && r.NextOffset <= offset {
				return wire.ReadDirReply{}, syscall.EIO
			}
		} else if len(afterName) > 0 {
			if bytes.Compare(r.Entries[0].Name, afterName) <= 0 {
				return wire.ReadDirReply{}, syscall.EIO
			}
		} else if r.NextOffset <= offset {
			return wire.ReadDirReply{}, syscall.EIO
		}
	}
	return r, nil
}

// Readlink reads a symlink target on ClassMeta.
func (cl *Client) Readlink(ctx context.Context, ino uint64) (string, error) {
	body, _ := json.Marshal(wire.ReadlinkRequest{Ino: ino})
	b, _, err := cl.exchange(ctx, wire.ClassMeta, wire.OpReadlink, body, nil, false)
	if err != nil {
		return "", err
	}
	var r wire.ReadlinkReply
	if err := json.Unmarshal(b, &r); err != nil {
		return "", err
	}
	return string(r.Target), nil
}

// StatFS returns volume space and inode counters on ClassMeta.
func (cl *Client) StatFS(ctx context.Context) (wire.StatFSReply, error) {
	b, _, err := cl.exchange(ctx, wire.ClassMeta, wire.OpStatFS, nil, nil, false)
	if err != nil {
		return wire.StatFSReply{}, err
	}
	var r wire.StatFSReply
	if err := json.Unmarshal(b, &r); err != nil {
		return wire.StatFSReply{}, err
	}
	return r, nil
}

func exchangeJSON[T any](cl *Client, ctx context.Context, class wire.Class, op wire.Op, req any) (T, error) {
	var zero T
	body, err := json.Marshal(req)
	if err != nil {
		return zero, err
	}
	b, _, err := cl.exchange(ctx, class, op, body, nil, false)
	if err != nil {
		return zero, err
	}
	var out T
	if err := json.Unmarshal(b, &out); err != nil {
		return zero, err
	}
	return out, nil
}

func (cl *Client) exchangeEmpty(ctx context.Context, class wire.Class, op wire.Op, req any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	_, _, err = cl.exchange(ctx, class, op, body, nil, false)
	return err
}

// Mkdir creates a directory under parent on ClassMeta.
func (cl *Client) Mkdir(ctx context.Context, parent uint64, name string, mode, umask uint16) (wire.Attr, error) {
	return exchangeJSON[wire.Attr](cl, ctx, wire.ClassMeta, wire.OpMkdir,
		wire.MkdirRequest{Parent: parent, Name: []byte(name), Mode: mode, Umask: umask})
}

// Unlink removes a directory entry on ClassMeta.
func (cl *Client) Unlink(ctx context.Context, parent uint64, name string) error {
	return cl.exchangeEmpty(ctx, wire.ClassMeta, wire.OpUnlink, wire.UnlinkRequest{Parent: parent, Name: []byte(name)})
}

// Rmdir removes an empty directory on ClassMeta.
func (cl *Client) Rmdir(ctx context.Context, parent uint64, name string) error {
	return cl.exchangeEmpty(ctx, wire.ClassMeta, wire.OpRmdir, wire.RmdirRequest{Parent: parent, Name: []byte(name)})
}

// Rename renames or exchanges a directory entry on ClassMeta.
func (cl *Client) Rename(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32) error {
	return cl.exchangeEmpty(ctx, wire.ClassMeta, wire.OpRename, wire.RenameRequest{
		Parent: parent, Name: []byte(name), NewParent: newParent, NewName: []byte(newName), Flags: flags,
	})
}

// RenameGuessed is Rename with the inodes that the caller has for the old name
// (src) and the new one (dst; 0: none). The helper then reads what the rename
// needs in one round trip. A wrong guess costs round trips and changes nothing
// else; a helper without juicefs patch 0046 ignores it.
func (cl *Client) RenameGuessed(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32, src, dst uint64, dstDir bool) error {
	return cl.exchangeEmpty(ctx, wire.ClassMeta, wire.OpRename, wire.RenameRequest{
		Parent: parent, Name: []byte(name), NewParent: newParent, NewName: []byte(newName), Flags: flags,
		Guess: src != 0, Src: src, Dst: dst, DstDir: dstDir,
	})
}

// SetAttr updates inode metadata/size on ClassMeta.
func (cl *Client) SetAttr(ctx context.Context, req wire.SetAttrRequest) (wire.Attr, error) {
	return exchangeJSON[wire.Attr](cl, ctx, wire.ClassMeta, wire.OpSetAttr, req)
}

// Symlink creates a symlink under parent on ClassMeta.
func (cl *Client) Symlink(ctx context.Context, parent uint64, name, target string) (wire.Attr, error) {
	return exchangeJSON[wire.Attr](cl, ctx, wire.ClassMeta, wire.OpSymlink,
		wire.SymlinkRequest{Parent: parent, Name: []byte(name), Target: []byte(target)})
}

// Link creates a hard link under newParent on ClassMeta.
func (cl *Client) Link(ctx context.Context, ino, newParent uint64, newName string) (wire.Attr, error) {
	return exchangeJSON[wire.Attr](cl, ctx, wire.ClassMeta, wire.OpLink,
		wire.LinkRequest{Ino: ino, NewParent: newParent, NewName: []byte(newName)})
}

// Create creates or opens a regular file on ClassWrite and returns a writable handle.
func (cl *Client) Create(ctx context.Context, parent uint64, name string, mode, umask uint16, flags uint32) (uint64, wire.Attr, error) {
	r, err := exchangeJSON[wire.CreateReply](cl, ctx, wire.ClassWrite, wire.OpCreate,
		wire.CreateRequest{Parent: parent, Name: []byte(name), Mode: mode, Umask: umask, Flags: flags})
	if err != nil {
		return 0, wire.Attr{}, err
	}
	return r.FH, r.Attr, nil
}

// OpenWrite opens an existing regular file for writing on ClassRead.
func (cl *Client) OpenWrite(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, error) {
	if !cl.SupportsWrites() {
		return 0, wire.Attr{}, syscall.ENOSYS
	}
	if flags&^(wire.OpenFlagWrite|wire.OpenFlagTrunc) != 0 {
		return 0, wire.Attr{}, syscall.EINVAL
	}
	r, err := exchangeJSON[wire.OpenReply](cl, ctx, wire.ClassRead, wire.OpOpen,
		wire.OpenRequest{Inode: ino, Flags: flags | wire.OpenFlagWrite})
	if err != nil {
		return 0, wire.Attr{}, err
	}
	return r.Handle, r.Attr, nil
}

// Write writes data at off through fh on ClassWrite using binary framing.
func (cl *Client) Write(ctx context.Context, fh, off uint64, data []byte) (uint32, error) {
	if len(data) > wire.MaxWriteChunk {
		return 0, syscall.EINVAL
	}
	if off > math.MaxInt64 || off+uint64(len(data)) < off || off+uint64(len(data)) > math.MaxInt64 {
		return 0, syscall.EFBIG
	}
	b, _, err := cl.exchange(ctx, wire.ClassWrite, wire.OpWrite, wire.EncodeWrite(fh, off, data), nil, false)
	if err != nil {
		return 0, err
	}
	n, err := wire.DecodeWriteReply(b)
	if err != nil {
		return 0, err
	}
	if n > uint32(len(data)) {
		return 0, syscall.EIO
	}
	if len(data) > 0 && n == 0 {
		return 0, io.ErrShortWrite
	}
	return n, nil
}

// MarkSoFar closes what was written through fh before the call and starts its upload
// (juicefs patch 0055). It does not wait. SentSoFar returns when the blocks of all up
// to a mark are uploaded, KeptSoFar when the server has all of it. A Write that comes
// after the mark is not held, and is not part of it.
func (cl *Client) MarkSoFar(ctx context.Context, fh, ino uint64) (uint64, error) {
	r, err := exchangeJSON[wire.SyncNowReply](cl, ctx, wire.ClassWrite, wire.OpSyncNow, wire.SyncNowRequest{FH: fh, Ino: ino})
	return r.Mark, err
}

func (cl *Client) SentSoFar(ctx context.Context, fh, ino, mark uint64) error {
	return cl.exchangeEmpty(ctx, wire.ClassWrite, wire.OpSyncNow, wire.SyncNowRequest{FH: fh, Ino: ino, Wait: wire.SyncNowSent, Mark: mark})
}

func (cl *Client) KeptSoFar(ctx context.Context, fh, ino, mark uint64) error {
	return cl.exchangeEmpty(ctx, wire.ClassWrite, wire.OpSyncNow, wire.SyncNowRequest{FH: fh, Ino: ino, Wait: wire.SyncNowKept, Mark: mark})
}

// Fsync flushes buffered writes on ClassWrite.
func (cl *Client) Fsync(ctx context.Context, fh, ino uint64, flush bool) error {
	return cl.exchangeEmpty(ctx, wire.ClassWrite, wire.OpFsync, wire.FsyncRequest{FH: fh, Ino: ino, Flush: flush})
}

// ControlBulk sends a bulk mutating control message (e.g. 1104 JMCreateFiles) on ClassBulk.
func (cl *Client) ControlBulk(ctx context.Context, cmd uint32, payload []byte) ([]byte, error) {
	if !cl.SupportsControl() || !cl.SupportsWrites() {
		return nil, syscall.ENOSYS
	}
	if len(payload) > wire.MaxBulkControlBody-wire.ControlHeaderLen {
		return nil, syscall.EINVAL
	}
	b, _, err := cl.exchange(ctx, wire.ClassBulk, wire.OpControl, wire.EncodeControl(cmd, payload), nil, false)
	return b, err
}
