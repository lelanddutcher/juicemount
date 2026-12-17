package enginehost

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// Door is the engine socket inside `juicefs mount` (engine-direct step 2,
// level "reads"): two doors into one engine with one block cache and one set
// of open files. Prepare allocates a private 0700 socket folder and start
// pipe; DoorLaunch.Start attaches them to cmd dynamically, holds startMu across
// cmd.Start so Close cannot close them in flight, sends the 256-bit launch
// token over the pipe only, and connects in the background.
type Door struct {
	cfg DoorConfig

	mu          sync.Mutex
	cur         *DoorLaunch // launch not yet ended
	last        *DoorLaunch // most recent launch (kept for WaitReady until next Prepare)
	live        *DoorLaunch // cur once its hello is verified
	shut          bool
	nextWatcherID uint64
	watchers      []doorWatcher
	notifyQueue   []uint64
	wg          sync.WaitGroup
	notifyMu    sync.Mutex // serializes OnEpochChange outside d.mu (order: notifyMu -> d.mu)
}

// DoorConfig configures a Door.
type DoorConfig struct {
	SocketBase     string
	ExpectVersion  string
	ConnectTimeout time.Duration
	ClassLimits    map[wire.Class]int
	OnEvent        func(Event)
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

// DoorArgs returns the mount flags for a socket starting at descriptor firstFD.
func DoorArgs(firstFD int) []string {
	return []string{"--jm-door-start-fd=" + strconv.Itoa(firstFD), "--jm-door-listen-fd=" + strconv.Itoa(firstFD+1)}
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
	ctx      context.Context
	cancel   context.CancelFunc
	ready    chan struct{}

	// startMu serializes cmd.Start against closing child descriptors (order: startMu -> d.mu).
	startMu sync.Mutex
	child   []*os.File

	// Guarded by d.mu.
	client            *Client
	hello             wire.HelloReply
	err               error
	finished, retired bool
}

type doorWatcher struct {
	id uint64
	fn func(uint64)
}

type endResult struct {
	retired bool
	wasLive bool
	client  *Client
}

var errMountExited = errors.New("engine door: the mount exited")

// Prepare creates the socket and pipe for the next mount child and retires
// any previous launch atomically under d.mu.
func (d *Door) Prepare() (*DoorLaunch, error) {
	l, err := d.newLaunch()
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	if d.shut {
		d.mu.Unlock()
		l.dispose()
		return nil, ErrClosed
	}
	prev := d.cur
	var prevRes endResult
	if prev != nil {
		prevRes = prev.retireLocked(ErrClosed)
	}
	d.cur, d.last = l, l
	d.mu.Unlock()
	if prev != nil {
		prev.finishEnd(prevRes)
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
		l.dispose()
		return nil, err
	}
	if len(l.sock) > MaxSocketPath {
		return fail(fmt.Errorf("engine socket path is %d bytes, over %d", len(l.sock), MaxSocketPath))
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: l.sock, Net: "unix"})
	if err != nil {
		return fail(err)
	}
	ln.SetUnlinkOnClose(false)
	if err := os.Chmod(l.sock, 0o600); err != nil {
		ln.Close()
		return fail(err)
	}
	lf, err := ln.File()
	ln.Close()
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

// Args returns the default mount flags for descriptors 3 and 4.
func (l *DoorLaunch) Args() []string { return DoorArgs(3) }

// ExtraFiles returns a clone of this launch's child descriptors.
func (l *DoorLaunch) ExtraFiles() []*os.File {
	l.startMu.Lock()
	defer l.startMu.Unlock()
	return slices.Clone(l.child)
}

func (l *DoorLaunch) closeChildLocked() {
	child := l.child
	l.child = nil
	for _, f := range child {
		_ = f.Close()
	}
}

func (l *DoorLaunch) dispose() {
	l.cancel()
	l.startMu.Lock()
	l.closeChildLocked()
	l.startMu.Unlock()
	if l.pipeW != nil {
		_ = l.pipeW.Close()
	}
	os.RemoveAll(l.dir)
}

// Start attaches the door descriptors to cmd at dynamic ExtraFiles indices
// (base := 3 + len(cmd.ExtraFiles)), appends --jm-door-*-fd flags, and runs
// cmd.Start under startMu so Close cannot close descriptors in flight.
func (l *DoorLaunch) Start(cmd *exec.Cmd) error {
	if cmd == nil {
		err := errors.New("engine door: nil command")
		l.Abort(err)
		return err
	}
	l.startMu.Lock()
	d := l.d
	d.mu.Lock()
	if l.retired || d.shut || d.cur != l || len(l.child) != 2 {
		d.mu.Unlock()
		l.startMu.Unlock()
		return ErrClosed
	}
	base := 3 + len(cmd.ExtraFiles)
	if len(cmd.Args) == 0 && cmd.Path != "" {
		cmd.Args = []string{cmd.Path}
	}
	cmd.Args = append(cmd.Args, DoorArgs(base)...)
	cmd.ExtraFiles = append(cmd.ExtraFiles, l.child...)
	d.mu.Unlock()

	err := cmd.Start()
	l.closeChildLocked()
	l.startMu.Unlock()

	l.finishStart(err)
	return err
}

// Started closes the parent's copies of child descriptors after an external
// cmd.Start, sends the launch token, and starts connecting.
func (l *DoorLaunch) Started(startErr error) {
	l.startMu.Lock()
	l.closeChildLocked()
	l.startMu.Unlock()
	l.finishStart(startErr)
}

func (l *DoorLaunch) finishStart(startErr error) {
	if startErr != nil {
		l.fail(EventStartFailed, fmt.Errorf("engine door: %w", startErr))
		return
	}
	d := l.d
	d.mu.Lock()
	active := !l.retired && !d.shut && d.cur == l
	d.mu.Unlock()
	if !active {
		return
	}
	if err := wire.WriteStartMessage(l.pipeW, wire.StartMessage{Token: hex.EncodeToString(l.token)}); err != nil {
		l.fail(EventStartFailed, fmt.Errorf("engine door: %w", err))
		return
	}
	d.mu.Lock()
	if l.retired || d.shut || d.cur != l {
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

// Abort ends a launch whose mount never started. Safe after Start/Started too.
func (l *DoorLaunch) Abort(err error) {
	l.fail(EventStartFailed, fmt.Errorf("engine door: %w", err))
}

// MountExited ends the launch when the mount process exits.
func (l *DoorLaunch) MountExited() {
	if l.end(errMountExited) {
		l.d.event(Event{Kind: EventExit, Err: errMountExited})
	}
}

func (l *DoorLaunch) retireLocked(err error) endResult {
	if l.retired {
		return endResult{}
	}
	l.retired = true
	if !l.finished {
		l.finished, l.err = true, err
		close(l.ready)
	}
	d := l.d
	wasLive := d.live == l
	if wasLive {
		d.live = nil
		d.notifyQueue = append(d.notifyQueue, 0)
	}
	if d.cur == l {
		d.cur = nil
	}
	client := l.client
	l.client = nil
	l.cancel()
	return endResult{retired: true, wasLive: wasLive, client: client}
}

func (l *DoorLaunch) finishEnd(res endResult) {
	if !res.retired {
		return
	}
	if res.client != nil {
		res.client.Close()
	}
	l.dispose()
	if res.wasLive {
		l.d.flushNotifications()
	}
}

func (l *DoorLaunch) end(err error) bool {
	d := l.d
	d.mu.Lock()
	res := l.retireLocked(err)
	d.mu.Unlock()
	l.finishEnd(res)
	return res.retired
}

func (l *DoorLaunch) fail(kind string, err error) {
	if l.end(err) {
		l.d.event(Event{Kind: kind, Err: err})
	}
}

func (l *DoorLaunch) markReady(cl *Client, h wire.HelloReply) bool {
	d := l.d
	d.mu.Lock()
	if l.retired || l.finished || d.shut || d.cur != l {
		d.mu.Unlock()
		return false
	}
	l.finished, l.client, l.hello = true, cl, h
	d.live = l
	d.notifyQueue = append(d.notifyQueue, h.Epoch)
	close(l.ready)
	d.mu.Unlock()
	d.flushNotifications()
	return true
}

func (d *Door) flushNotifications() {
	d.notifyMu.Lock()
	defer d.notifyMu.Unlock()
	for {
		d.mu.Lock()
		if len(d.notifyQueue) == 0 {
			d.mu.Unlock()
			return
		}
		batch := d.notifyQueue
		d.notifyQueue = nil
		watchers := slices.Clone(d.watchers)
		d.mu.Unlock()
		for _, epoch := range batch {
			for _, w := range watchers {
				w.fn(epoch)
			}
		}
	}
}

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

// Client returns the ready launch's client, or nil when not ready.
func (d *Door) Client() *Client {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.live == nil {
		return nil
	}
	return d.live.client
}

// Epoch returns the ready launch's epoch, or 0 when not ready.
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

// OnEpochChange registers fn, called with the new epoch on ready and 0 on exit.
// Calls are serialized in state-change order outside d.mu: keep fn short.
func (d *Door) OnEpochChange(fn func(epoch uint64)) {
	_ = d.OnEpochChangeCancel(fn)
}

// OnEpochChangeCancel registers fn like OnEpochChange and returns an idempotent
// cancel function that unregisters fn so closed consumers do not accumulate.
func (d *Door) OnEpochChangeCancel(fn func(epoch uint64)) (cancel func()) {
	if fn == nil {
		return func() {}
	}
	d.mu.Lock()
	d.nextWatcherID++
	id := d.nextWatcherID
	d.watchers = append(d.watchers, doorWatcher{id: id, fn: fn})
	d.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			d.mu.Lock()
			d.watchers = slices.DeleteFunc(d.watchers, func(w doorWatcher) bool { return w.id == id })
			d.mu.Unlock()
		})
	}
}

// WaitReady waits for the most recent launch's hello or failure.
func (d *Door) WaitReady(ctx context.Context) error {
	d.mu.Lock()
	l := d.last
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

// Close ends the current launch, waits for connect goroutines, and prevents future launches.
func (d *Door) Close() {
	d.mu.Lock()
	d.shut = true
	l := d.cur
	var res endResult
	if l != nil {
		res = l.retireLocked(ErrClosed)
	}
	d.mu.Unlock()
	if l != nil {
		l.finishEnd(res)
	}
	d.flushNotifications()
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
