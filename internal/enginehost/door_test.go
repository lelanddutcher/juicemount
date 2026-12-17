package enginehost

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine"
	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

// fakeDoorMount is the test binary playing `juicefs mount` with the door
// flags (JM_ENGINEHOST_DOORMOUNT=<mode>): it takes the start pipe and the
// listening socket from the descriptors the flags name and serves a real
// jmengine.Server on them, until the pipe ends.
func fakeDoorMount(mode string) int {
	args := os.Args[1:]
	flagFD := func(name string) int {
		for i := 0; i+1 < len(args); i++ {
			if args[i] == name {
				n, _ := strconv.Atoi(args[i+1])
				return n
			}
		}
		return 0
	}
	sfd, lfd := flagFD("--jm-door-start-fd"), flagFD("--jm-door-listen-fd")
	if mode == "crash" || sfd < 3 || lfd < 3 {
		return 3 // before it reads the start message
	}
	start := os.NewFile(uintptr(sfd), "start")
	msg, err := wire.ReadStartMessage(start)
	if err != nil {
		return 2
	}
	token, _ := hex.DecodeString(msg.Token)
	ln, err := net.FileListener(os.NewFile(uintptr(lfd), "listen"))
	if err != nil {
		return 6
	}
	ul := ln.(*net.UnixListener)
	ul.SetUnlinkOnClose(false)
	var eb [8]byte
	_, _ = rand.Read(eb[:])
	cfg := jmengine.Config{Listener: ul, Token: token, Engine: newReadEngine(), Version: "test-door",
		Epoch: binary.BigEndian.Uint64(eb[:]) | 1}
	switch mode {
	case "proto0":
		cfg.ProtoMajor, cfg.ProtoMinor = wire.ProtoMajor, 0
	case "slow":
		time.Sleep(400 * time.Millisecond) // the first dial waits in the backlog
	case "wrong-version":
		cfg.Version = "test-bad"
	}
	srv := jmengine.New(cfg)
	go func() { _ = srv.Serve() }()
	appGone := make(chan struct{})
	go func() { _, _ = io.Copy(io.Discard, start); close(appGone) }()
	select {
	case <-appGone:
	case <-srv.ShutdownRequested():
	}
	srv.Close(time.Second)
	return 0
}

type doorMount struct {
	launch *DoorLaunch
	cmd    *exec.Cmd
	done   chan struct{} // the child exited and was reaped
}

// startDoorMount does what the mount's owner does: Prepare, start the child
// with the files and flags, Started, and MountExited when the child ends.
func startDoorMount(t *testing.T, d *Door, mode string) *doorMount {
	t.Helper()
	l, err := d.Prepare()
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	cmd := exec.Command(os.Args[0], append([]string{"mount"}, l.Args()...)...)
	cmd.Env = []string{"JM_ENGINEHOST_DOORMOUNT=" + mode, "PATH=" + os.Getenv("PATH")}
	cmd.ExtraFiles = l.ExtraFiles()
	if len(cmd.ExtraFiles) != 2 {
		t.Fatalf("ExtraFiles = %d, want the pipe and the socket", len(cmd.ExtraFiles))
	}
	err = cmd.Start()
	l.Started(err)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	m := &doorMount{launch: l, cmd: cmd, done: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(m.done); l.MountExited() }()
	t.Cleanup(func() { _ = cmd.Process.Kill(); <-m.done })
	return m
}

func (m *doorMount) waitExit(t *testing.T, within time.Duration) {
	t.Helper()
	select {
	case <-m.done:
	case <-time.After(within):
		t.Fatalf("the mount child did not exit within %s", within)
	}
}

func newTestDoor(t *testing.T, events *recorder) *Door {
	t.Helper()
	cfg := DoorConfig{SocketBase: shortTestSocketBase(t), ExpectVersion: "test-door", ConnectTimeout: 20 * time.Second}
	if events != nil {
		cfg.OnEvent = events.add
	}
	d := NewDoor(cfg)
	t.Cleanup(d.Close)
	return d
}

func waitDoor(t *testing.T, d *Door) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := d.WaitReady(ctx); err != nil {
		t.Fatalf("door not ready: %v", err)
	}
}

func readThroughDoor(t *testing.T, cl *Client, ino uint64) {
	t.Helper()
	ctx := context.Background()
	fh, attr, err := cl.Open(ctx, ino, syscall.O_RDONLY)
	if err != nil || attr.Size != readFileSize {
		t.Fatalf("Open = %d, %+v, %v", fh, attr, err)
	}
	dst := make([]byte, 256<<10)
	if n, err := cl.ReadInto(ctx, ino, fh, 1000, dst); err != nil || n != len(dst) || dst[0] != fileByte(ino, 1000) || dst[len(dst)-1] != fileByte(ino, 1000+uint64(len(dst))-1) {
		t.Fatalf("ReadInto = %d, %v", n, err)
	}
	if n, err := cl.ReadInto(ctx, ino, fh, readFileSize-10, dst); err != nil || n != 10 {
		t.Fatalf("read at the end = %d, %v; want 10, nil", n, err)
	}
	if err := cl.Prefetch(ctx, ino, 0, 4<<20); err != nil {
		t.Fatalf("Prefetch: %v", err)
	}
	if err := cl.Release(ctx, ino, fh); err != nil {
		t.Fatalf("Release: %v", err)
	}
}

func openFDs(t *testing.T) int {
	t.Helper()
	ents, err := os.ReadDir("/dev/fd")
	if err != nil {
		t.Skipf("no /dev/fd: %v", err)
	}
	return len(ents)
}

func TestDoorLifecycleRemountAndTeardown(t *testing.T) {
	ev := &recorder{}
	d := newTestDoor(t, ev)
	var mu sync.Mutex
	var seen []uint64
	d.OnEpochChange(func(e uint64) { mu.Lock(); seen = append(seen, e); mu.Unlock() })
	if d.Ready() || d.Client() != nil || d.Epoch() != 0 {
		t.Fatal("a door with no launch is ready")
	}

	m1 := startDoorMount(t, d, "ok")
	tok1 := hex.EncodeToString(m1.launch.token)
	for _, s := range append(m1.cmd.Args, m1.cmd.Env...) {
		if strings.Contains(s, tok1) {
			t.Fatal("the launch token is in the child's argv or environment")
		}
	}
	waitDoor(t, d)
	e1, c1 := d.Epoch(), d.Client()
	if !d.Ready() || e1 == 0 || c1 == nil || !c1.SupportsReads() {
		t.Fatalf("after the hello: ready=%v epoch=%d client=%v", d.Ready(), e1, c1)
	}
	readThroughDoor(t, c1, 7)
	// The start pipe stays open after the token: the mount is not told the app left.
	select {
	case <-m1.done:
		t.Fatal("the mount's door stopped while the app is alive")
	case <-time.After(200 * time.Millisecond):
	}
	dir1 := m1.launch.dir

	// A remount: a new socket, a new token, a new epoch; the old launch is over.
	m2 := startDoorMount(t, d, "ok")
	m1.waitExit(t, 5*time.Second) // the pipe's end of file reached the old mount
	if bytes.Equal(m1.launch.token, m2.launch.token) || m1.launch.sock == m2.launch.sock {
		t.Fatal("a remount reused the token or the socket")
	}
	if _, err := os.Stat(dir1); !os.IsNotExist(err) {
		t.Fatalf("old socket folder not removed: %v", err)
	}
	if _, err := c1.ReadInto(context.Background(), 7, 1, 0, make([]byte, 8)); !errors.Is(err, ErrClosed) {
		t.Fatalf("old client after a remount = %v, want ErrClosed", err)
	}
	waitDoor(t, d)
	e2, c2 := d.Epoch(), d.Client()
	if e2 == 0 || e2 == e1 || c2 == nil || c2 == c1 {
		t.Fatalf("remount epoch %d (was %d), client %v", e2, e1, c2)
	}
	readThroughDoor(t, c2, 8)

	// The mount exits: not ready until the next launch.
	_ = m2.cmd.Process.Kill()
	m2.waitExit(t, 5*time.Second)
	deadline := time.Now().Add(2 * time.Second)
	for d.Ready() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if d.Ready() || d.Client() != nil || d.Epoch() != 0 {
		t.Fatal("door still ready after its mount exited")
	}
	d.Close()
	if _, err := d.Prepare(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Prepare after Close = %v, want ErrClosed", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 4 || seen[0] != e1 || seen[1] != 0 || seen[2] != e2 || seen[3] != 0 {
		t.Fatalf("epoch changes = %v, want [%d 0 %d 0]", seen, e1, e2)
	}
	if ev.count(EventReady) != 2 || ev.count(EventExit) < 1 {
		t.Fatalf("events: %+v", ev.events)
	}
}

func TestDoorCloseEndsMountDoorAndLeaksNothing(t *testing.T) {
	baseFDs, baseG := openFDs(t), runtime.NumGoroutine()
	d := NewDoor(DoorConfig{SocketBase: shortTestSocketBase(t), ExpectVersion: "test-door", OnEvent: func(Event) {}})
	m1 := startDoorMount(t, d, "ok")
	waitDoor(t, d)
	m2 := startDoorMount(t, d, "slow") // a remount whose handshake is still pending at Close
	m1.waitExit(t, 5*time.Second)
	d.Close()
	m2.waitExit(t, 5*time.Second) // Close's end of file is the only thing that stops it
	if d.Ready() {
		t.Fatal("door ready after Close")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		fds, g := openFDs(t), runtime.NumGoroutine()
		if fds <= baseFDs && g <= baseG {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("leak: %d descriptors (was %d), %d goroutines (was %d)", fds, baseFDs, g, baseG)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestDoorSlowMountHandshakeWaits(t *testing.T) {
	d := newTestDoor(t, nil)
	m := startDoorMount(t, d, "slow")
	start := time.Now()
	waitDoor(t, d)
	if time.Since(start) < 300*time.Millisecond || !d.Ready() {
		t.Fatalf("ready after %s: the dial did not wait for the mount", time.Since(start))
	}
	_ = m
}

func TestDoorMountExitBeforeHandshakeNeverHangs(t *testing.T) {
	ev := &recorder{}
	d := newTestDoor(t, ev)
	baseFDs := openFDs(t)
	m := startDoorMount(t, d, "crash")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if err := d.WaitReady(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("WaitReady after a crashed mount = %v (ctx %v)", err, ctx.Err())
	}
	if time.Since(start) > 3*time.Second {
		t.Fatalf("took %s to notice the mount exit", time.Since(start))
	}
	m.waitExit(t, 3*time.Second)
	if d.Ready() || d.Client() != nil {
		t.Fatal("door ready after the mount crashed")
	}
	ev.waitFor(t, EventExit, 1, 3*time.Second)
	if _, err := os.Stat(m.launch.dir); !os.IsNotExist(err) {
		t.Fatalf("socket folder remains: %v", err)
	}
	// The door is not spent: the next launch works.
	ok := startDoorMount(t, d, "ok")
	waitDoor(t, d)
	d.Close()
	ok.waitExit(t, 5*time.Second)
	waitFDsBack(t, baseFDs)
}

// waitFDsBack waits for the descriptors of finished children (a process
// handle is one until it is reaped) to go, then checks none leaked.
func waitFDsBack(t *testing.T, base int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for openFDs(t) > base && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if fds := openFDs(t); fds > base {
		t.Fatalf("%d descriptors after (was %d)", fds, base)
	}
}

func TestDoorAbortAndStartFailure(t *testing.T) {
	d := newTestDoor(t, &recorder{})
	baseFDs := openFDs(t)
	l, err := d.Prepare()
	if err != nil {
		t.Fatal(err)
	}
	dir := l.dir
	if len(l.ExtraFiles()) != 2 || len(openFDsList(t)) <= baseFDs {
		t.Fatal("Prepare made no descriptors")
	}
	// The mount was never started: Abort ends the launch without a hang.
	l.Abort(errors.New("juicefs mount did not start"))
	l.Abort(errors.New("twice is fine"))
	l.MountExited()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if d.cur != nil || len(l.ExtraFiles()) != 0 {
		t.Fatal("an aborted launch is still current or holds descriptors")
	}
	select {
	case <-l.ready:
		if l.err == nil {
			t.Fatal("aborted launch is ready")
		}
	case <-ctx.Done():
		t.Fatal("aborted launch never settled")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("socket folder remains: %v", err)
	}
	// A start that failed after Prepare.
	l2, err := d.Prepare()
	if err != nil {
		t.Fatal(err)
	}
	l2.Started(errors.New("fork failed"))
	if l2.err == nil || d.Ready() {
		t.Fatalf("failed start: err=%v ready=%v", l2.err, d.Ready())
	}
	if fds := openFDs(t); fds != baseFDs {
		t.Fatalf("%d descriptors after (was %d)", fds, baseFDs)
	}
}

func openFDsList(t *testing.T) []os.DirEntry {
	t.Helper()
	ents, err := os.ReadDir("/dev/fd")
	if err != nil {
		t.Skip(err)
	}
	return ents
}

func TestDoorRefusesPeerWithoutReads(t *testing.T) {
	for _, mode := range []string{"proto0", "wrong-version"} {
		t.Run(mode, func(t *testing.T) {
			ev := &recorder{}
			d := newTestDoor(t, ev)
			startDoorMount(t, d, mode)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := d.WaitReady(ctx); !errors.Is(err, ErrRefused) {
				t.Fatalf("WaitReady = %v, want ErrRefused", err)
			}
			ev.waitFor(t, EventRefused, 1, 3*time.Second)
			if d.Ready() || d.Client() != nil || ev.count(EventRefused) != 1 {
				t.Fatalf("ready=%v refused events=%d", d.Ready(), ev.count(EventRefused))
			}
		})
	}
}

func TestDoorPrivateSocketFolder(t *testing.T) {
	base := shortTestSocketBase(t)
	d := NewDoor(DoorConfig{SocketBase: base, OnEvent: func(Event) {}})
	t.Cleanup(d.Close)
	l, err := d.Prepare()
	if err != nil {
		t.Fatal(err)
	}
	defer l.Abort(errors.New("test over"))
	fi, err := os.Stat(l.dir)
	if err != nil || fi.Mode().Perm() != 0o700 || filepath.Dir(l.dir) != base {
		t.Fatalf("folder %s: %v %v", l.dir, fi, err)
	}
	si, err := os.Stat(l.sock)
	if err != nil || si.Mode().Perm() != 0o600 || si.Mode()&os.ModeSocket == 0 {
		t.Fatalf("socket %s: %v %v", l.sock, si, err)
	}
	if len(l.sock) > MaxSocketPath {
		t.Fatalf("socket path is %d bytes", len(l.sock))
	}
	if got := l.Args(); strings.Join(got, " ") != "--jm-door-start-fd 3 --jm-door-listen-fd 4" {
		t.Fatalf("flags = %v", got)
	}
	// A base too deep for sun_path is refused before anything is made.
	deep := NewDoor(DoorConfig{SocketBase: filepath.Join(base, strings.Repeat("d", 100)), OnEvent: func(Event) {}})
	if _, err := deep.Prepare(); err == nil {
		t.Fatal("Prepare accepted a socket path over the sun_path limit")
	}
	// With no base the folder is the private run directory, not the temp dir.
	t.Setenv("HOME", base)
	home := NewDoor(DoorConfig{OnEvent: func(Event) {}})
	hl, err := home.Prepare()
	if err != nil {
		t.Fatal(err)
	}
	defer hl.Abort(errors.New("test over"))
	if want := filepath.Join(base, ".juicemount", "run"); filepath.Dir(hl.dir) != want {
		t.Fatalf("default folder %s, want under %s", hl.dir, want)
	}
}
