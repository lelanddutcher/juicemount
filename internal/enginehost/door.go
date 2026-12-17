package enginehost

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// Door is the engine socket inside `juicefs mount` (engine-direct step 2,
// level "reads"): two doors into one engine, the kernel mount and this
// socket, with one block cache and one set of open files. No second engine
// runs.
//
// The mount's owner calls Prepare before each `juicefs mount` child and
// Started right after cmd.Start. Prepare makes a fresh private socket
// folder (0700, under a base outside the temp dir) and a start pipe; the
// child inherits the listening socket and the pipe's read end as
// descriptors 3 and 4. Started closes this process's copies of them, sends
// the 256-bit launch token over the pipe and connects in the background. A
// remount is a new launch: a new socket, a new token, a new epoch. The
// token never goes to argv, the environment, disk or the log.
//
// Who may connect is the same as for the helper (design 2.9): the folder
// is 0700, the mount accepts only its own parent process and user, and
// every connection starts with the token. The pipe's write end closes only
// when a launch ends; its end of file is how the mount's door learns the app
// is gone (the mount itself carries on).
type Door struct {
	cfg DoorConfig

	mu       sync.Mutex
	cur      *DoorLaunch // the launch not yet ended
	live     *DoorLaunch // cur, once its hello is verified
	shut     bool
	watchers []func(epoch uint64)
	wg       sync.WaitGroup // connect goroutines
}

// DoorConfig configures a Door.
type DoorConfig struct {
	// SocketBase is the parent of the private socket folder. "" takes
	// DefaultSocketBase (never the temp dir). The folder's path is checked
	// against MaxSocketPath.
	SocketBase string
	// ExpectVersion is the juicefs version this app build expects in the
	// hello. "" accepts any version with a usable protocol.
	ExpectVersion string
	// ConnectTimeout bounds Prepare → first good hello (120 s: a mount
	// abroad loads its settings over several round trips first).
	ConnectTimeout time.Duration
	// ClassLimits overrides DefaultClassLimits for the client.
	ClassLimits map[wire.Class]int
	// OnEvent gets EventReady, EventStartFailed, EventRefused and EventExit.
	// Keep it short. nil logs them (LogDoorEvents).
	OnEvent func(Event)
}

// NewDoor returns a door with no launch yet.
func NewDoor(cfg DoorConfig) *Door {
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = 120 * time.Second
	}
	if cfg.OnEvent == nil {
		cfg.OnEvent = LogDoorEvents
	}
	return &Door{cfg: cfg}
}

// DoorArgs are the mount flags for a socket whose start pipe and listening
// socket are the first two entries of cmd.ExtraFiles (descriptors 3 and 4).
func DoorArgs() []string {
	return []string{"--jm-door-start-fd", "3", "--jm-door-listen-fd", "4"}
}

// DoorLaunch is one `juicefs mount` child's socket. Every method is safe
// from any goroutine; a launch that ended ignores later calls.
type DoorLaunch struct {
	d        *Door
	dir      string
	sock     string
	token    []byte
	pipeW    *os.File
	prepared time.Time
	ctx      context.Context // ends with the launch or ConnectTimeout
	cancel   context.CancelFunc
	ready    chan struct{} // closed when the hello is settled or the launch ends

	// Guarded by d.mu.
	child             []*os.File // this process's copies of the child's ends
	client            *Client
	hello             wire.HelloReply
	err               error
	finished, retired bool
}

var errMountExited = errors.New("engine door: the mount exited")

// Prepare makes the socket and the pipe for the next mount child and ends
// the previous launch. Pass Args to the mount and ExtraFiles to cmd. Call
// exactly one of Started or Abort next.
func (d *Door) Prepare() (*DoorLaunch, error) {
	l, err := d.newLaunch()
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	if d.shut {
		d.mu.Unlock()
		l.end(ErrClosed)
		return nil, ErrClosed
	}
	prev := d.cur
	d.cur = l
	d.mu.Unlock()
	if prev != nil {
		prev.end(ErrClosed)
	}
	return l, nil
}

func (d *Door) newLaunch() (*DoorLaunch, error) {
	dir, err := privateDir(d.cfg.SocketBase)
	if err != nil {
		return nil, err
	}
	l := &DoorLaunch{d: d, dir: dir, sock: filepath.Join(dir, "s"), prepared: time.Now(), ready: make(chan struct{})}
	l.ctx, l.cancel = context.WithDeadline(context.Background(), l.prepared.Add(d.cfg.ConnectTimeout))
	fail := func(err error) (*DoorLaunch, error) {
		l.cancel()
		for _, f := range l.child {
			f.Close()
		}
		if l.pipeW != nil {
			l.pipeW.Close()
		}
		os.RemoveAll(dir)
		return nil, err
	}
	if len(l.sock) > MaxSocketPath {
		return fail(fmt.Errorf("engine socket path is %d bytes, over %d", len(l.sock), MaxSocketPath))
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: l.sock, Net: "unix"})
	if err != nil {
		return fail(err)
	}
	ln.SetUnlinkOnClose(false) // the app owns the path
	if err := os.Chmod(l.sock, 0o600); err != nil {
		ln.Close()
		return fail(err)
	}
	lf, err := ln.File()
	ln.Close() // the mount holds the only listening descriptor from here on
	if err != nil {
		return fail(err)
	}
	pr, pw, err := os.Pipe()
	if err != nil {
		lf.Close()
		return fail(err)
	}
	l.child, l.pipeW = []*os.File{pr, lf}, pw
	l.token = make([]byte, 32)
	if _, err := rand.Read(l.token); err != nil {
		return fail(err)
	}
	return l, nil
}

// Args are the flags to add to the mount's arguments.
func (l *DoorLaunch) Args() []string { return DoorArgs() }

// ExtraFiles are the descriptors for cmd.ExtraFiles, in this order: the
// start pipe's read end (3), the listening socket (4).
func (l *DoorLaunch) ExtraFiles() []*os.File {
	l.d.mu.Lock()
	defer l.d.mu.Unlock()
	return slices.Clone(l.child)
}

func (l *DoorLaunch) closeChild() {
	l.d.mu.Lock()
	child := l.child
	l.child = nil
	l.d.mu.Unlock()
	for _, f := range child {
		f.Close()
	}
}

// Started is called right after cmd.Start, with its error. It closes this
// process's copies of the child's descriptors (start or fail), then sends the
// start message and connects in the background. A failed start ends the
// launch like Abort.
func (l *DoorLaunch) Started(startErr error) {
	l.closeChild()
	if startErr == nil {
		startErr = wire.WriteStartMessage(l.pipeW, wire.StartMessage{Token: hex.EncodeToString(l.token)})
	}
	if startErr != nil {
		l.fail(EventStartFailed, fmt.Errorf("engine door: %w", startErr))
		return
	}
	d := l.d
	d.mu.Lock()
	if l.retired {
		d.mu.Unlock()
		return
	}
	d.wg.Add(1)
	d.mu.Unlock()
	go func() {
		defer d.wg.Done()
		l.connect()
	}()
}

// Abort ends a launch whose mount never started (a refusal before
// cmd.Start, or a start that failed). Safe after Started too.
func (l *DoorLaunch) Abort(err error) {
	l.closeChild()
	l.fail(EventStartFailed, fmt.Errorf("engine door: %w", err))
}

// MountExited ends the launch: the mount exited, before or after its hello.
// A connect still waiting returns at once; the door is not ready until the
// next launch's hello.
func (l *DoorLaunch) MountExited() {
	if l.end(errMountExited) {
		l.d.event(Event{Kind: EventExit, Err: errMountExited})
	}
}

// end ends the launch for good, whatever its state: it closes every
// descriptor and the client, removes the folder and tells the epoch
// watchers when it was the ready launch. It reports whether this call ended
// it (not an earlier one).
func (l *DoorLaunch) end(err error) bool {
	d := l.d
	d.mu.Lock()
	if l.retired {
		d.mu.Unlock()
		return false
	}
	l.retired = true
	if !l.finished {
		l.finished, l.err = true, err
		close(l.ready)
	}
	wasLive := d.live == l
	if wasLive {
		d.live = nil
	}
	if d.cur == l {
		d.cur = nil
	}
	child, client := l.child, l.client
	l.child = nil
	watchers := slices.Clone(d.watchers)
	d.mu.Unlock()
	l.cancel()
	for _, f := range child {
		f.Close()
	}
	if client != nil {
		client.Close()
	}
	l.pipeW.Close() // end of file: the mount's door stops; the mount carries on
	os.RemoveAll(l.dir)
	if wasLive {
		for _, fn := range watchers {
			fn(0)
		}
	}
	return true
}

func (l *DoorLaunch) fail(kind string, err error) {
	if l.end(err) {
		l.d.event(Event{Kind: kind, Err: err})
	}
}

// markReady records a verified hello. It reports false when the launch ended
// meanwhile (the caller closes cl).
func (l *DoorLaunch) markReady(cl *Client, h wire.HelloReply) bool {
	d := l.d
	d.mu.Lock()
	if l.retired || l.finished {
		d.mu.Unlock()
		return false
	}
	l.finished, l.client, l.hello = true, cl, h
	d.live = l
	close(l.ready)
	watchers := slices.Clone(d.watchers)
	d.mu.Unlock()
	for _, fn := range watchers {
		fn(h.Epoch)
	}
	return true
}

// connect dials the mount's socket until a good hello, a refusal, the end
// of the launch or ConnectTimeout. The socket exists from Prepare, so the
// first dial queues behind the mount's start and waits there.
func (l *DoorLaunch) connect() {
	d := l.d
	wait := 50 * time.Millisecond
	for {
		conn, h, err := dialHelloCtx(l.ctx, l.sock, l.token, wire.ProtoMajor)
		if err == nil {
			if verr := d.verify(h); verr != nil {
				conn.Close()
				l.fail(EventRefused, verr)
				return
			}
			cl := newClientWithLimits(l.sock, l.token, d.cfg.ClassLimits)
			cl.noteHello(h)
			cl.put(wire.ClassCtl, conn)
			if !l.markReady(cl, h) {
				cl.Close()
				return
			}
			d.event(Event{Kind: EventReady, PID: h.PID, Epoch: h.Epoch, Elapsed: time.Since(l.prepared)})
			return
		}
		var se *StatusError
		switch {
		case l.ctx.Err() != nil:
			l.fail(EventStartFailed, fmt.Errorf("engine door: no hello within %s: %w", d.cfg.ConnectTimeout, err))
			return
		case errors.As(err, &se) && se.Status == syscall.EACCES:
			// Wrong token, or the mount is not this process's direct child
			// (the app sets JFS_SUPERVISOR). Retrying cannot help.
			l.fail(EventRefused, fmt.Errorf("%w: the mount refused this process (EACCES); is juicefs its direct child?", ErrRefused))
			return
		case errors.As(err, &se) && se.Status == syscall.EPROTONOSUPPORT:
			l.fail(EventRefused, fmt.Errorf("%w: protocol %d.%d, app speaks %d.%d (juicefs %s)", ErrRefused,
				h.ProtoMajor, h.ProtoMinor, wire.ProtoMajor, wire.ProtoMinor, h.JuiceFSVersion))
			return
		}
		select {
		case <-l.ctx.Done():
		case <-time.After(wait):
		}
		wait = min(wait*2, time.Second)
	}
}

// verify accepts a mount whose engine socket serves the step-2 reads.
func (d *Door) verify(h wire.HelloReply) error {
	if h.ProtoMajor != wire.ProtoMajor || h.ProtoMinor < 1 {
		return fmt.Errorf("%w: protocol %d.%d has no reads, app speaks %d.%d", ErrRefused,
			h.ProtoMajor, h.ProtoMinor, wire.ProtoMajor, wire.ProtoMinor)
	}
	if d.cfg.ExpectVersion != "" && h.JuiceFSVersion != d.cfg.ExpectVersion {
		return fmt.Errorf("%w: juicefs %q, this app expects %q", ErrRefused, h.JuiceFSVersion, d.cfg.ExpectVersion)
	}
	for _, op := range []wire.Op{wire.OpOpen, wire.OpRead, wire.OpRelease, wire.OpPrefetch} {
		if !slices.Contains(h.Ops, op.String()) {
			return fmt.Errorf("%w: the engine socket does not serve %s", ErrRefused, op)
		}
	}
	return nil
}

func (d *Door) event(e Event) {
	if d.cfg.OnEvent != nil {
		d.cfg.OnEvent(e)
	}
}

// Client returns the client of the ready launch, or nil while the socket is
// not ready (before the first hello, after a failure or a mount exit, after
// Close). The caller then reads through the mount door, as today.
func (d *Door) Client() *Client {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.live == nil {
		return nil
	}
	return d.live.client
}

// Epoch is the ready launch's epoch, a random number each mount start picks.
// 0 means not ready. A remount gives a new epoch: handles of the old launch
// are then refused and the caller reopens by inode.
func (d *Door) Epoch() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.live == nil {
		return 0
	}
	return d.live.hello.Epoch
}

// Ready reports whether a launch has a verified hello and has not ended.
func (d *Door) Ready() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.live != nil
}

// OnEpochChange registers fn, called with the new epoch when a launch
// becomes ready and with 0 when the ready launch ends. Calls come from the
// goroutine that caused the change, outside the door's lock: keep fn short.
func (d *Door) OnEpochChange(fn func(epoch uint64)) {
	d.mu.Lock()
	d.watchers = append(d.watchers, fn)
	d.mu.Unlock()
}

// WaitReady waits for the current launch's hello. It returns the launch's
// error when it ended first, and never waits past ctx.
func (d *Door) WaitReady(ctx context.Context) error {
	d.mu.Lock()
	l := d.cur
	d.mu.Unlock()
	if l == nil {
		return errors.New("engine door: no launch")
	}
	select {
	case <-l.ready:
		d.mu.Lock()
		defer d.mu.Unlock()
		return l.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close ends the current launch and stops its connect. Later Prepare calls
// fail with ErrClosed. It returns once no goroutine of the door runs.
func (d *Door) Close() {
	d.mu.Lock()
	d.shut = true
	l := d.cur
	d.mu.Unlock()
	if l != nil {
		l.end(ErrClosed)
	}
	d.wg.Wait()
}

// LogDoorEvents writes the door's events to the JuiceMount log.
func LogDoorEvents(e Event) {
	if e.Kind == EventReady {
		jmlog.Info("engine socket ready", "epoch", e.Epoch, "pid", e.PID, "ms", e.Elapsed.Milliseconds())
		return
	}
	msg := ""
	if e.Err != nil {
		msg = e.Err.Error()
	}
	jmlog.Warn("engine socket "+e.Kind+"; reads stay on the mount", "error", msg)
}
