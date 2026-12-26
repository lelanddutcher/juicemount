/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

// Package jmlink ends the calls that wait for a server that is gone (patch 0051).
//
// A dead link gives no error. A metadata call that is on its way then waits for the
// read timeout of the Redis client (30 s), its repeats and their pauses, and nobody
// can take a FUSE call back. So a program that saved in the moment the link died
// stood still for up to four minutes.
//
// Only the JuiceMount app decides that the server is gone, after more than one
// question to it that got no answer. It says so with a file, and it touches the file
// every few seconds while that lasts. The file is no control message, because those
// go through the same mount: one that waits for the server holds up all the others,
// and a rename in the root folder holds up the look for the control file.
//
//	the file is there and fresh    every waiting call ends now, a new one at once
//	no file, or an old one         calls wait as they always did
//
// An old file does not count, so an app that crashed stops nothing.
//
// This process checks what it can see itself: while bytes of the server arrive, the
// file is not believed.
//
// WHAT AN ENDED CALL MEANS. The server may have done it, and only the answer is
// missing. The connection is reset, so bytes that were not sent yet are thrown away
// and do not reach the server later. The error is EIO, as after a timeout, and says
// nothing about the outcome.
package jmlink

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Env names the file. Without it nothing here runs.
const Env = "JM_LINK_STATE"

const (
	// Fresh is how old the file may be. The app touches it every Renew.
	Fresh = 10 * time.Second
	Renew = 2 * time.Second
	// lookEvery is how often the file is looked at.
	lookEvery = 200 * time.Millisecond
	// quietFor is how long nothing may have come from the server.
	quietFor = 2 * time.Second
)

// ErrDown ends a call because the server is gone. It has no Timeout method and is no
// Redis reply, so the Redis client and the transaction loop do not repeat the call.
var ErrDown = errors.New("the app says that the server is gone; it may have done this call")

// gate is the state of this process. down is only changed under mu.
type gate struct {
	path  string
	down  atomic.Bool
	heard atomic.Int64 // unix nanoseconds of the last bytes from the server

	mu      sync.Mutex
	ctx     context.Context // ends when the server is gone
	end     context.CancelFunc
	waiting map[*conn]int
}

var current atomic.Pointer[gate]

// Prepare comes before the first connection: only one that was made after it can be
// ended. It does not look at the file yet, so a start is never disturbed.
func Prepare(path string) {
	if path == "" {
		return
	}
	g := &gate{path: path, waiting: map[*conn]int{}}
	g.ctx, g.end = context.WithCancel(context.Background())
	current.Store(g)
}

// Start begins to look at the file, when this process is ready to serve.
func Start() (stop func()) {
	g := current.Load()
	if g == nil {
		return func() {}
	}
	quit := make(chan struct{})
	go func() {
		t := time.NewTicker(lookEvery)
		defer t.Stop()
		for {
			select {
			case <-quit:
				return
			case <-t.C:
				g.look()
			}
		}
	}()
	return sync.OnceFunc(func() {
		close(quit)
		current.CompareAndSwap(g, nil)
		g.set(false)
	})
}

// Down reports that the server is gone. It costs one atomic load while it is not.
// While it is, each call looks at the file: the app takes it away before it says that
// it is online again, and from then on no call may be refused.
func Down() bool {
	g := current.Load()
	if g == nil || !g.down.Load() {
		return false
	}
	g.look()
	return g.down.Load()
}

func (g *gate) look() {
	fi, err := os.Stat(g.path)
	said := err == nil && time.Since(fi.ModTime()).Abs() < Fresh
	if said && !g.down.Load() && time.Since(time.Unix(0, g.heard.Load())) < quietFor {
		return // the server answers
	}
	g.set(said)
}

func (g *gate) set(down bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	was := g.down.Swap(down)
	if !down {
		if was {
			g.ctx, g.end = context.WithCancel(context.Background())
		}
		return
	}
	g.end()
	for c := range g.waiting { // also one that began just before
		c.cut()
	}
}

// Context is ctx for a call to the server. It also ends when the server is gone.
func Context(ctx context.Context) (_ context.Context, done func()) {
	g := current.Load()
	if g == nil {
		return ctx, func() {}
	}
	g.mu.Lock()
	link := g.ctx
	g.mu.Unlock()
	if ctx.Done() == nil { // a FUSE call: nothing else ends it
		return &linkContext{Context: ctx, link: link}, func() {}
	}
	both, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(link, func() { cancel(ErrDown) })
	return both, func() { stop(); cancel(nil) }
}

// linkContext has the values and the deadline of a context that never ends, and the
// end of the link.
type linkContext struct {
	context.Context
	link context.Context
}

func (c *linkContext) Done() <-chan struct{} { return c.link.Done() }
func (c *linkContext) Err() error {
	if c.link.Err() != nil {
		return context.Canceled
	}
	return nil
}

// Ended is err of a call with a context of Context: ErrDown when the call ended
// because the server is gone.
func Ended(ctx context.Context, err error) error {
	if err == nil || !errors.Is(err, context.Canceled) {
		return err
	}
	if l, ok := ctx.(*linkContext); ok && l.link.Err() != nil || errors.Is(context.Cause(ctx), ErrDown) {
		return ErrDown
	}
	return err
}

// Conn is a connection to the server. cut: its waiting calls end when the server is
// gone. Without it the connection only tells that bytes arrive.
func Conn(c net.Conn, cut bool) net.Conn {
	g := current.Load()
	if g == nil || c == nil {
		return c
	}
	w := &conn{Conn: c, g: g, cutting: cut}
	if s, ok := c.(syscall.Conn); ok { // the Redis client looks at an idle connection through it
		return &sysConn{conn: w, s: s}
	}
	return w
}

type conn struct {
	net.Conn
	g       *gate
	cutting bool
	wasCut  atomic.Bool
}

type sysConn struct {
	*conn
	s syscall.Conn
}

func (c *sysConn) SyscallConn() (syscall.RawConn, error) { return c.s.SyscallConn() }

func (c *conn) Read(p []byte) (int, error) {
	n, err := c.wait(p, c.Conn.Read)
	if n > 0 {
		c.g.heard.Store(time.Now().UnixNano())
	}
	return n, err
}

func (c *conn) Write(p []byte) (int, error) { return c.wait(p, c.Conn.Write) }

func (c *conn) wait(p []byte, do func([]byte) (int, error)) (int, error) {
	if c.cutting {
		c.g.mu.Lock()
		c.g.waiting[c]++
		if c.g.down.Load() {
			c.cut()
		}
		c.g.mu.Unlock()
		defer func() {
			c.g.mu.Lock()
			if c.g.waiting[c]--; c.g.waiting[c] == 0 {
				delete(c.g.waiting, c)
			}
			c.g.mu.Unlock()
		}()
	}
	n, err := do(p)
	if err != nil && c.wasCut.Load() {
		return n, ErrDown
	}
	return n, err
}

// cut resets the connection: what the kernel has not sent is dropped. A plain close
// would send it as soon as the link is back, after the app has looked at the server
// and gone on.
func (c *conn) cut() {
	if c.wasCut.Swap(true) {
		return
	}
	raw := c.Conn
	if t, ok := raw.(interface{ NetConn() net.Conn }); ok { // TLS: its Close would send
		raw = t.NetConn()
	}
	if t, ok := raw.(*net.TCPConn); ok {
		_ = t.SetLinger(0)
	}
	_ = raw.Close()
}

type notHere struct{}

// WithNotHere is ctx for a read of blocks. The store calls not when it has to ask the
// server for one: it is not in the cache of this Mac.
func WithNotHere(ctx context.Context, not func()) context.Context {
	return context.WithValue(ctx, notHere{}, not)
}

// NotHere says so.
func NotHere(ctx context.Context) {
	if not, ok := ctx.Value(notHere{}).(func()); ok {
		not()
	}
}
