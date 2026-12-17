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
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"io"
	"net"
	"os"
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

// jmDoorVFS is the mount's engine: the step-1 adapter plus ReadBackend.
type jmDoorVFS struct {
	jmEngineVFS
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

// Open opens one regular file read-only. The control and other internal
// files are not reachable through the socket.
func (e *jmDoorVFS) Open(ctx context.Context, ino uint64) (uint64, wire.Attr, syscall.Errno) {
	if vfs.IsSpecialNode(meta.Ino(ino)) {
		return 0, wire.Attr{}, syscall.ENOENT
	}
	mctx, stop := jmDoorContext(ctx)
	defer stop()
	lctx := vfs.NewLogContext(mctx)
	entry, fh, st := e.v.Open(lctx, meta.Ino(ino), syscall.O_RDONLY)
	if st != 0 {
		return 0, wire.Attr{}, jmDoorErrno(ctx, st)
	}
	if entry == nil || entry.Attr == nil || entry.Attr.Typ != meta.TypeFile {
		e.Release(ino, fh)
		if entry == nil {
			return 0, wire.Attr{}, syscall.EINVAL
		}
		return 0, wire.Attr{}, jmDoorNotFile(entry.Attr)
	}
	return fh, jmWireAttr(entry.Inode, entry.Attr), 0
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

// Control runs one allowlisted control message (1105/1106/1107) on the mount's VFS.
func (e *jmDoorVFS) Control(ctx context.Context, cmd uint32, payload []byte) ([]byte, syscall.Errno) {
	return e.v.HandleJMControl(ctx, cmd, payload)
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
			Engine: &jmDoorVFS{jmEngineVFS{v: v, format: format, sid: sid, reg: registry, ro: ro}},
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
