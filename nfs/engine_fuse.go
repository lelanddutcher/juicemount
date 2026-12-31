package nfs

import (
	"context"
	"io"
	"io/fs"
	"math"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"golang.org/x/sys/unix"
)

// FUSEEngine is the Engine over the hidden JuiceFS FUSE mount at root; it
// wraps the existing bounded helpers and changes no behaviour.
type FUSEEngine struct {
	root      string
	closed    atomic.Bool
	epoch     atomic.Uint64 // grows on every remount
	mu        sync.Mutex
	listeners []func(uint64)
}

// NewFUSEEngine returns the engine of the JuiceFS mount at root.
func NewFUSEEngine(root string) *FUSEEngine { return &FUSEEngine{root: root} }

var _ Engine = (*FUSEEngine)(nil)

// Bounds when the context has no deadline (control: the channel default).
const (
	engineIdentityTimeout = 2 * time.Second
	engineControlTimeout  = 60 * time.Second
)

func (e *FUSEEngine) live(ctx context.Context) error {
	if e.closed.Load() {
		return os.ErrClosed
	}
	return ctx.Err()
}

func (e *FUSEEngine) Caps() EngineCaps {
	return EngineCaps{UsesFUSE: true, ReadLaneWidth: int(effectiveFUSEDataWidth())}
}

// Identity stats the mount root, bounded, and refuses a plain folder that
// stands in for a missing mount (the V2.3 G0 identity rule).
func (e *FUSEEngine) Identity(ctx context.Context) (EngineIdentity, error) {
	if err := e.live(ctx); err != nil {
		return EngineIdentity{}, err
	}
	gen := e.epoch.Load()
	ch := make(chan error, 1)
	var st unix.Stat_t
	go func() { ch <- unix.Stat(e.root, &st) }()
	t := time.NewTimer(engineIdentityTimeout)
	defer t.Stop()
	select {
	case err := <-ch:
		if err != nil {
			return EngineIdentity{}, err
		}
	case <-ctx.Done():
		return EngineIdentity{}, ctx.Err()
	case <-t.C:
		return EngineIdentity{}, errFUSETimeout
	}
	dev := uint64(st.Dev) //nolint:unconvert // int32 on Darwin
	if err := pin.FUSEIdentityCheckDev(dev); err != nil {
		return EngineIdentity{}, err
	}
	return EngineIdentity{MountGen: gen, Dev: dev}, nil
}

// fusePathOf maps ref under the mount; a path that leaves the root or holds
// a NUL is refused with EINVAL.
func (e *FUSEEngine) fusePathOf(ref NodeRef) (string, error) {
	rel := strings.TrimPrefix(ref.RelPath, "/")
	if strings.IndexByte(rel, 0) >= 0 {
		return "", syscall.EINVAL
	}
	c := path.Clean("./" + rel)
	if c == ".." || strings.HasPrefix(c, "../") {
		return "", syscall.EINVAL
	}
	return filepath.Join(e.root, filepath.FromSlash(c)), nil
}

// OpenRead samples the epoch before the open (an open racing a remount
// keeps the old one); a path now naming another inode than ref.Ino: ESTALE,
// with that node's attributes (replacedNodeError).
func (e *FUSEEngine) OpenRead(ctx context.Context, ref NodeRef) (ReadHandle, EngineAttr, error) {
	if err := e.live(ctx); err != nil {
		return nil, EngineAttr{}, err
	}
	if err := checkEngineRef(ref); err != nil {
		return nil, EngineAttr{}, err
	}
	full, err := e.fusePathOf(ref)
	if err != nil {
		return nil, EngineAttr{}, err
	}
	epoch := e.epoch.Load()
	f, err, ok := openFileWithTimeout(metrics.FUSESrcForeground, full, os.O_RDONLY, 0, readOpenTimeout())
	if !ok {
		return nil, EngineAttr{}, errFUSETimeout
	}
	if err != nil {
		return nil, EngineAttr{}, err
	}
	h := &fuseReadHandle{f: f, epoch: epoch}
	attr, err := h.Stat(ctx)
	if err == nil {
		// First: a folder that stands in for a missing mount replaces nothing.
		err = pin.FUSEIdentityCheckDev(attr.Dev)
	}
	if err == nil && ref.Ino != 0 && attr.Ino != ref.Ino {
		err = &replacedNodeError{attr: attr}
	}
	if err != nil {
		_ = f.Close()
		return nil, EngineAttr{}, err
	}
	h.ino = attr.Ino
	return h, attr, nil
}

// Prefetch reads [off, off+length) of ref piece by piece, each in a
// background FUSE data slot and pooled buffer; a full gate ends it (EAGAIN).
func (e *FUSEEngine) Prefetch(ctx context.Context, ref NodeRef, off, length int64) error {
	if err := e.live(ctx); err != nil {
		return err
	}
	if err := checkEngineRef(ref); err != nil {
		return err
	}
	if _, err := e.fusePathOf(ref); err != nil || off < 0 {
		return syscall.EINVAL
	}
	if length <= 0 {
		return nil
	}
	h, _, err := e.OpenRead(ctx, ref)
	if err != nil {
		return err
	}
	defer h.Close()
	f := h.(*fuseReadHandle).f
	for rem := length; rem > 0; { // remaining bytes: off+length may overflow
		if err := e.live(ctx); err != nil {
			return err
		}
		release, ok := tryAcquireFUSEDataBackground()
		if !ok {
			return syscall.EAGAIN
		}
		buf := offlineReadBuf(int(min(rem, offlineReadBufCap)))
		n, err, done := readAtCallBounded(f.ReadAt, buf, off, fuseReadTimeout(), release)
		releaseOfflineReadBuf(buf, done)
		switch {
		case !done:
			return errFUSETimeout
		case err == io.EOF || (err == nil && n == 0):
			return nil
		case err != nil:
			return err
		}
		if off > math.MaxInt64-int64(n) {
			return nil // end of the offset space
		}
		off += int64(n)
		rem -= int64(n)
	}
	return nil
}

// Control: ControlMeta uses the shared .control channel, ControlQuick the
// .jmcontrol lane (which falls back to .control without patch 0033).
func (e *FUSEEngine) Control(ctx context.Context, class ControlClass, msg []byte, maxReply int, wantLen func([]byte) int) ([]byte, error) {
	reply, _, _, err := e.controlTimed(ctx, class, msg, maxReply, wantLen)
	return reply, err
}

// controlTimed also reports the channel wait and hold.
func (e *FUSEEngine) controlTimed(ctx context.Context, class ControlClass, msg []byte, maxReply int, wantLen func([]byte) int) ([]byte, time.Duration, time.Duration, error) {
	if err := e.live(ctx); err != nil {
		return nil, 0, 0, err
	}
	timeout := engineControlTimeout
	if d, ok := ctx.Deadline(); ok {
		timeout = time.Until(d)
	}
	if timeout <= 0 {
		return nil, 0, 0, context.DeadlineExceeded
	}
	c := sharedJFSControl(e.root)
	if class == ControlQuick {
		c = refreshJFSControl(e.root)
	}
	return c.exchangeUntilTimed(msg, maxReply, wantLen, timeout)
}

func (e *FUSEEngine) OnEpochChange(fn func(uint64)) {
	if fn == nil {
		return
	}
	e.mu.Lock()
	e.listeners = append(e.listeners, fn)
	e.mu.Unlock()
}

// advanceEpoch starts a new epoch after a remount (Handler.FlushStaleFDs,
// before the dead descriptors close) and tells the listeners.
func (e *FUSEEngine) advanceEpoch() uint64 {
	n := e.epoch.Add(1)
	e.mu.Lock()
	fns := append([]func(uint64){}, e.listeners...)
	e.mu.Unlock()
	for _, fn := range fns {
		fn(n)
	}
	return n
}

func (e *FUSEEngine) Close() error {
	e.closed.Store(true)
	return nil
}

type fuseReadHandle struct { // a FUSE descriptor bound to one epoch
	f          *os.File
	ino, epoch uint64
}

func (r *fuseReadHandle) Ino() uint64   { return r.ino }
func (r *fuseReadHandle) Epoch() uint64 { return r.epoch }
func (r *fuseReadHandle) Close() error  { return r.f.Close() }

// ReadAt is one bounded foreground pread (data slot, private buffer, bound).
func (r *fuseReadHandle) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n, err, _ := boundedFUSEReadCall(r.f.ReadAt, p, off, fuseReadTimeout(), nil, nil)
	return n, err
}

var fuseFstat = unix.Fstat // tests wedge it

// Stat is one fstat bounded by ctx and fuseStatTimeout: a wedged mount
// cannot hang its caller.
func (r *fuseReadHandle) Stat(ctx context.Context) (EngineAttr, error) {
	if err := ctx.Err(); err != nil {
		return EngineAttr{}, err
	}
	var st unix.Stat_t
	ch := make(chan error, 1)
	go func() {
		rc, err := r.f.SyscallConn() // holds the descriptor open, even if Stat gave up
		if err == nil {
			if cerr := rc.Control(func(fd uintptr) { err = fuseFstat(int(fd), &st) }); cerr != nil {
				err = cerr
			}
		}
		ch <- err
	}()
	t := time.NewTimer(fuseStatTimeout())
	defer t.Stop()
	var err error
	select {
	case err = <-ch:
	case <-ctx.Done():
		err = ctx.Err()
	case <-t.C:
		err = errFUSETimeout
	}
	if err != nil {
		return EngineAttr{}, err
	}
	return EngineAttr{Ino: uint64(st.Ino), Dev: uint64(st.Dev), Mode: fuseFileMode(uint32(st.Mode)), Size: st.Size, //nolint:unconvert
		Mtime: time.Unix(st.Mtim.Unix()), Ctime: unixTimespecNonZero(st.Ctim)}, nil
}

var fuseTypeModes = map[uint32]fs.FileMode{
	unix.S_IFDIR: fs.ModeDir, unix.S_IFLNK: fs.ModeSymlink, unix.S_IFIFO: fs.ModeNamedPipe,
	unix.S_IFSOCK: fs.ModeSocket, unix.S_IFCHR: fs.ModeDevice | fs.ModeCharDevice, unix.S_IFBLK: fs.ModeDevice,
}

// fuseFileMode maps st_mode to fs.FileMode: every file type (a FIFO, socket
// or device is never regular) and the setuid, setgid and sticky bits.
func fuseFileMode(m uint32) fs.FileMode {
	mode := fs.FileMode(m&0o777) | fuseTypeModes[m&unix.S_IFMT]
	for bit, f := range map[uint32]fs.FileMode{unix.S_ISUID: fs.ModeSetuid, unix.S_ISGID: fs.ModeSetgid, unix.S_ISVTX: fs.ModeSticky} {
		if m&bit != 0 {
			mode |= f
		}
	}
	return mode
}

// controlChannel exchanges a control message: a jfsControl or an Engine.
type controlChannel interface {
	exchangeUntilTimed(msg []byte, maxLen int, want func([]byte) int, timeout time.Duration) ([]byte, time.Duration, time.Duration, error)
}

// engineControl sends control messages of one class through an Engine.
type engineControl struct {
	e     Engine
	class ControlClass
}

func (c engineControl) exchangeUntilTimed(msg []byte, maxLen int, want func([]byte) int, timeout time.Duration) ([]byte, time.Duration, time.Duration, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if fe, ok := c.e.(*FUSEEngine); ok {
		return fe.controlTimed(ctx, c.class, msg, maxLen, want)
	}
	reply, err := c.e.Control(ctx, c.class, msg, maxLen, want)
	return reply, 0, 0, err
}

func exchangeOver(ch controlChannel, msg []byte, maxLen int, want func([]byte) int, timeout time.Duration) ([]byte, error) {
	reply, _, _, err := ch.exchangeUntilTimed(msg, maxLen, want, timeout)
	return reply, err
}
