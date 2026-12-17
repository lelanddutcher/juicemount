/*
 * JuiceMount patch 0038, step 2 ("reads"): the engine socket inside
 * `juicefs mount` ("both doors").
 *
 * At the app's engine levels `reads` to `writes` the socket is served by the
 * mount process itself, beside the kernel mount: two doors into one engine,
 * one block cache, one set of open files, one upload queue, one pin table.
 * A read through the socket and a read through the kernel see the same
 * engine state, and a refresh message sent through the control file
 * (patches 0031/0032) refreshes every open reader of the inode, the socket's
 * included.
 *
 * The app passes two inherited descriptors and two flags:
 *
 *	--jm-door-start-fd N   the read end of a private pipe; the first message
 *	                       is the start message (only the launch token is
 *	                       used: the mount gets its secrets as today)
 *	--jm-door-listen-fd M  the listening Unix socket, in a folder only the
 *	                       app's user can open
 *
 * Without the flags (the default) nothing here runs. The door never stops
 * the mount: when the app closes the pipe, the door stops serving and the
 * mount carries on. When the mount stops, the door stops first.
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

// jmDoorVFS is the engine of a mount, served through the socket: the step-1
// adapter plus jmengine.ReadBackend.
type jmDoorVFS struct {
	jmEngineVFS
}

// jmDoorAllowPeer overrides the server's peer rule (tests only). nil keeps
// the default: the mount's parent, the app, which starts the mount with
// JFS_SUPERVISOR so the serving process is its child.
var jmDoorAllowPeer func(uid, pid int) bool

// jmRangePrefetcher is the chunk store's block warmer (patch 0038).
type jmRangePrefetcher interface {
	PrefetchRange(ctx context.Context, id uint64, length int, startOff, endOff int) error
}

func jmDoorContext(ctx context.Context) (meta.Context, func() bool) {
	mctx := meta.NewContext(uint32(os.Getpid()), uint32(os.Getuid()), []uint32{uint32(os.Getgid())})
	return mctx, context.AfterFunc(ctx, mctx.Cancel)
}

// jmDoorErrno turns an engine answer into the reply status: a call cut by
// its deadline or the client's close is a timeout.
func jmDoorErrno(ctx context.Context, st syscall.Errno) syscall.Errno {
	if ctx.Err() != nil {
		return syscall.ETIMEDOUT
	}
	return st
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
		e.v.Release(lctx, meta.Ino(ino), fh)
		return 0, wire.Attr{}, syscall.EISDIR
	}
	return fh, jmWireAttr(entry.Inode, entry.Attr), 0
}

// Read fills buf from off until it is full or the file ends.
func (e *jmDoorVFS) Read(ctx context.Context, ino, fh uint64, buf []byte, off uint64) (int, syscall.Errno) {
	mctx, stop := jmDoorContext(ctx)
	defer stop()
	lctx := vfs.NewLogContext(mctx)
	got := 0
	for got < len(buf) {
		n, st := e.v.Read(lctx, meta.Ino(ino), buf[got:], off+uint64(got), fh)
		if st != 0 {
			if got > 0 && st == syscall.EIO && ctx.Err() == nil {
				break // the bytes so far are good; the app asks again for the rest
			}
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
		return syscall.EISDIR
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

// jmStartEngineDoor starts the engine socket of a mount when the app asked
// for one. It returns at once; the socket serves on its own goroutines. The
// returned func stops the socket and releases its handles (mount shutdown).
func jmStartEngineDoor(c *cli.Context, v *vfs.VFS, format *meta.Format, sid uint64, ro bool, registry *prometheus.Registry) func() {
	sfd, lfd := c.Int("jm-door-start-fd"), c.Int("jm-door-listen-fd")
	if sfd <= 0 || lfd <= 0 {
		return func() {}
	}
	// A non-blocking pipe joins the poller, so closing it at mount stop
	// wakes a read that waits for the app.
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
		logger.Errorf("jm-door: inherited socket is not a listening Unix socket (%v); no engine socket", err)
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
			logger.Errorf("jm-door: no valid start message (%v); no engine socket", err)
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
			Logf:   logger.Infof, AllowPeer: jmDoorAllowPeer,
		})
		srv.NoteMetaOK()
		logger.Infof("jm-door ready: engine socket beside the mount, volume %s, version %s", format.Name, version.Version())
		go func() {
			if err := srv.Serve(); err != nil {
				logger.Errorf("jm-door: socket failed: %s", err)
			}
		}()
		appGone := make(chan struct{})
		go func() { _, _ = io.Copy(io.Discard, start); close(appGone) }()
		select {
		case <-appGone:
			logger.Infof("jm-door: the app closed the start pipe; the engine socket stops")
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
