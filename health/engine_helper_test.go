package health

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine"
	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

func TestEngineHelperArgsKeepSecretsOut(t *testing.T) {
	t.Setenv("META_PASSWORD", "inherited")
	t.Setenv("MINIO_SECRET_KEY", "inherited")
	args, pw := EngineHelperArgs("redis://mac-a:s3cret@nas.local:6379/1", "http://nas.local:9000/zpool")
	if pw != "s3cret" {
		t.Fatalf("password %q", pw)
	}
	joined := strings.Join(args, " ")
	if strings.Contains(joined, "s3cret") {
		t.Fatalf("password in argv: %s", joined)
	}
	for _, want := range []string{"jm-engine redis://mac-a@nas.local:6379/1", "--read-only", "--cache-size 0",
		"--no-bgjob", "--no-agent", "--max-deletes 0", "--bucket http://nas.local:9000/zpool"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("args %q lack %q", joined, want)
		}
	}
	if args, _ := EngineHelperArgs("redis://nas.local:6379/1", ""); strings.Contains(strings.Join(args, " "), "--bucket") {
		t.Fatal("--bucket without an override")
	}
	for _, kv := range EngineHelperEnvironment() {
		if strings.HasPrefix(kv, "META_PASSWORD=") || strings.HasPrefix(kv, "MINIO_") || strings.HasPrefix(kv, "JFS_SUPERVISOR=") {
			t.Fatalf("helper environment carries %s", strings.SplitN(kv, "=", 2)[0])
		}
	}
}

func TestDirectHelperKnowsWhenTheServerIsGone(t *testing.T) {
	if env := DirectHelperEnvironment("/data/server-gone"); !slices.Contains(env, "JM_LINK_STATE=/data/server-gone") {
		t.Errorf("the helper has no file to look at: %q", env)
	}
	for _, kv := range DirectHelperEnvironment("") {
		if strings.HasPrefix(kv, "JM_LINK_STATE") {
			t.Errorf("%s without a file", kv)
		}
	}
}

// The test binary doubles as a `juicefs mount` that serves the engine socket
// (JM_HEALTH_FAKEDOOR=1): the start pipe and the socket are the descriptors
// the --jm-door-* flags name, and it stops when the pipe ends.
func TestMain(m *testing.M) {
	if os.Getenv("JM_HEALTH_FAKEDOOR") == "1" {
		os.Exit(fakeDoorMount())
	}
	os.Exit(m.Run())
}

type fakeDoorEngine struct{}

func (fakeDoorEngine) VolumeID() string   { return "vol" }
func (fakeDoorEngine) VolumeName() string { return "vol" }
func (fakeDoorEngine) SessionID() uint64  { return 0 }
func (fakeDoorEngine) ReadOnly() bool     { return true }
func (fakeDoorEngine) Metrics() string    { return "" }
func (fakeDoorEngine) GetAttr(context.Context, uint64) (wire.Attr, syscall.Errno) {
	return wire.Attr{}, syscall.ENOSYS
}
func (fakeDoorEngine) Open(_ context.Context, ino uint64) (uint64, wire.Attr, syscall.Errno) {
	return 1, wire.Attr{Inode: ino, Size: 64}, 0
}
func (fakeDoorEngine) Read(_ context.Context, _, _ uint64, buf []byte, off uint64) (int, syscall.Errno) {
	if off >= 64 {
		return 0, 0
	}
	n := min(uint64(len(buf)), 64-off)
	for i := range buf[:n] {
		buf[i] = 'x'
	}
	return int(n), 0
}
func (fakeDoorEngine) Release(uint64, uint64) {}
func (fakeDoorEngine) Prefetch(context.Context, uint64, uint64, uint32) syscall.Errno {
	return 0
}

func fakeDoorMount() int {
	fds := map[string]int{}
	for i := 0; i < len(os.Args); i++ {
		if k, v, ok := strings.Cut(os.Args[i], "="); ok && strings.HasPrefix(k, "--jm-door-") {
			fds[k], _ = strconv.Atoi(v)
		} else if strings.HasPrefix(os.Args[i], "--jm-door-") && i+1 < len(os.Args) {
			fds[os.Args[i]], _ = strconv.Atoi(os.Args[i+1])
		}
	}
	start := os.NewFile(uintptr(fds["--jm-door-start-fd"]), "start")
	msg, err := wire.ReadStartMessage(start)
	if err != nil {
		return 2
	}
	token, _ := hex.DecodeString(msg.Token)
	ln, err := net.FileListener(os.NewFile(uintptr(fds["--jm-door-listen-fd"]), "listen"))
	if err != nil {
		return 3
	}
	srv := jmengine.New(jmengine.Config{Listener: ln.(*net.UnixListener), Token: token, Engine: fakeDoorEngine{},
		Version: "test-door", Epoch: 99})
	go func() { _ = srv.Serve() }()
	_, _ = io.Copy(io.Discard, start) // the app's end of the pipe closing
	srv.Close(time.Second)
	return 0
}

func shortDoorBase(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if len(dir)+enginehost.SocketLeafMaxLen > enginehost.MaxSocketPath {
		d, err := os.MkdirTemp("/tmp", "jmd-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(d) })
		return d
	}
	return dir
}

func doorFDs(t *testing.T) int {
	t.Helper()
	ents, err := os.ReadDir("/dev/fd")
	if err != nil {
		t.Skipf("no /dev/fd: %v", err)
	}
	return len(ents)
}

// recordingMount is a fake juicefs that records what the mount child sees
// and exits: its arguments, its environment, whether descriptor 3 is open
// and (with door set) the start message on it.
func recordingMount(t *testing.T, out string) string {
	t.Helper()
	script := `#!/bin/sh
printf '%s\n' "$@" > '` + out + `/args'
env > '` + out + `/env'
true <&3 2>/dev/null && echo open > '` + out + `/fd3'
if [ -e '` + out + `/fd3' ]; then head -c 80 <&3 > '` + out + `/msg'; fi
exit 7
`
	bin := filepath.Join(t.TempDir(), "fake-juicefs")
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin
}

func newFakeMountManager(t *testing.T, cfg FUSEConfig) *FUSEManager {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	cfg.MountPoint = filepath.Join(t.TempDir(), "fuse")
	fm := NewFUSEManager(cfg)
	fm.observeMount = testEmptyFUSESnapshot
	fm.custodyPreflight = func() error { return nil }
	return fm
}

// settleMount reaps what MountWithReceipt left of an exited fake mount.
func settleMount(receipt *MountReceipt) error {
	if receipt == nil {
		return nil
	}
	select {
	case <-receipt.waitDone:
	case <-time.After(5 * time.Second):
		return errors.New("the fake mount did not exit")
	}
	return receipt.Rollback()
}

func mountWithFakeBinary(t *testing.T, cfg FUSEConfig) error {
	t.Helper()
	receipt, err := newFakeMountManager(t, cfg).MountWithReceipt()
	if serr := settleMount(receipt); serr != nil {
		t.Fatal(serr)
	}
	return err
}

func TestFUSEManagerWithoutEngineDoorIsUnchanged(t *testing.T) {
	out := t.TempDir()
	err := mountWithFakeBinary(t, FUSEConfig{JuiceFSBin: recordingMount(t, out), RedisURL: "redis://127.0.0.1:1/0"})
	if err == nil {
		t.Fatal("the fake mount exits; MountWithReceipt must report it")
	}
	args, _ := os.ReadFile(filepath.Join(out, "args"))
	if strings.Contains(string(args), "jm-door") {
		t.Fatalf("a door flag without a door:\n%s", args)
	}
	if _, err := os.Stat(filepath.Join(out, "fd3")); !os.IsNotExist(err) {
		t.Fatal("the mount child inherited a descriptor without a door")
	}
}

func TestFUSEManagerPassesEngineDoorToMount(t *testing.T) {
	out := t.TempDir()
	door := enginehost.NewDoor(enginehost.DoorConfig{SocketBase: shortDoorBase(t), OnEvent: func(enginehost.Event) {}})
	t.Cleanup(door.Close)
	baseFDs := doorFDs(t)
	err := mountWithFakeBinary(t, FUSEConfig{JuiceFSBin: recordingMount(t, out), RedisURL: "redis://127.0.0.1:1/0", EngineDoor: door})
	if err == nil {
		t.Fatal("the fake mount exits; MountWithReceipt must report it")
	}
	argsRaw, _ := os.ReadFile(filepath.Join(out, "args"))
	args := strings.Fields(string(argsRaw))
	if !slices.Contains(args, "--jm-door-start-fd=3") || !slices.Contains(args, "--jm-door-listen-fd=4") {
		t.Fatalf("door flags missing or wrong in:\n%s", argsRaw)
	}
	// The token reaches the child by the start pipe only.
	raw, _ := os.ReadFile(filepath.Join(out, "msg"))
	msg, err := wire.ReadStartMessage(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("start message %q: %v", raw, err)
	}
	if tok, err := hex.DecodeString(msg.Token); err != nil || len(tok) != 32 {
		t.Fatalf("token %q is not 256 bits of hex", msg.Token)
	}
	envRaw, _ := os.ReadFile(filepath.Join(out, "env"))
	if strings.Contains(string(argsRaw), msg.Token) || strings.Contains(string(envRaw), msg.Token) {
		t.Fatal("the launch token is in the mount's argv or environment")
	}
	// The mount exited before its hello: the launch ends, never hangs.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := door.WaitReady(ctx); err == nil || ctx.Err() != nil || door.Ready() {
		t.Fatalf("WaitReady = %v (ctx %v), ready %v", err, ctx.Err(), door.Ready())
	}
	deadline := time.Now().Add(5 * time.Second)
	for doorFDs(t) > baseFDs && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := doorFDs(t); got > baseFDs {
		t.Fatalf("%d descriptors after the mount (was %d): the child's ends leaked", got, baseFDs)
	}
}

func TestFUSEManagerEngineDoorServesWhileMountRuns(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(t.TempDir(), "fake-juicefs")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nJM_HEALTH_FAKEDOOR=1 exec '"+exe+"' \"$@\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	door := enginehost.NewDoor(enginehost.DoorConfig{SocketBase: shortDoorBase(t), OnEvent: func(enginehost.Event) {}})
	t.Cleanup(door.Close)
	fm := newFakeMountManager(t, FUSEConfig{JuiceFSBin: bin, RedisURL: "redis://127.0.0.1:1/0", EngineDoor: door})
	mounted := make(chan error, 1)
	go func() {
		receipt, err := fm.MountWithReceipt()
		if serr := settleMount(receipt); serr != nil && err == nil {
			err = serr
		}
		mounted <- err
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	// The goroutine prepares the launch; until it has, there is none to wait for.
	for door.WaitReady(ctx) != nil {
		if ctx.Err() != nil {
			t.Fatal("door not ready beside a running mount")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cl := door.Client()
	if door.Epoch() != 99 || cl == nil || !cl.SupportsReads() {
		t.Fatalf("epoch %d client %v", door.Epoch(), cl)
	}
	fh, attr, err := cl.Open(ctx, 5, syscall.O_RDONLY)
	if err != nil || attr.Size != 64 {
		t.Fatalf("Open = %d, %+v, %v", fh, attr, err)
	}
	buf := make([]byte, 100)
	if n, err := cl.ReadInto(ctx, 5, fh, 60, buf); err != nil || n != 4 || string(buf[:n]) != "xxxx" {
		t.Fatalf("ReadInto = %d, %v", n, err)
	}
	select {
	case err := <-mounted:
		t.Fatalf("the mount ended while the door was up: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	// Closing the door ends the pipe; the fake mount exits and the manager reports it.
	door.Close()
	select {
	case err := <-mounted:
		if err == nil {
			t.Fatal("expected the exited mount to be reported")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("MountWithReceipt did not return after the mount exited")
	}
	if door.Ready() {
		t.Fatal("door ready after Close")
	}
}

func TestFUSEManagerStopClosesEngineDoor(t *testing.T) {
	door := enginehost.NewDoor(enginehost.DoorConfig{SocketBase: shortDoorBase(t), OnEvent: func(enginehost.Event) {}})
	fm := NewFUSEManager(FUSEConfig{MountPoint: t.TempDir(), EngineDoor: door})
	fm.observeMount = testEmptyFUSESnapshot
	launch, err := door.Prepare()
	if err != nil {
		t.Fatal(err)
	}
	_ = launch
	if got := fm.stopWithBounds(time.Second, time.Second); !got.Complete() {
		t.Fatalf("Stop = %+v", got)
	}
	if _, err := door.Prepare(); !errors.Is(err, enginehost.ErrClosed) {
		t.Fatalf("Prepare after Stop = %v, want ErrClosed", err)
	}
	// Prepare failing (with manager not stopping) costs only the socket: the child still starts.
	trueBin, err := exec.LookPath("true")
	if err != nil {
		t.Fatal(err)
	}
	fmOpen := newFakeMountManager(t, FUSEConfig{JuiceFSBin: trueBin, EngineDoor: door})
	cmd := exec.Command(trueBin, "mount")
	l, err := fmOpen.startWithEngineDoor(cmd)
	if l != nil || err != nil {
		t.Fatalf("a closed door changed the mount: launch=%v err=%v", l, err)
	}
	_ = cmd.Wait()
}

func TestFUSEManagerStopConcurrentWithMountStartHasNoFDRace(t *testing.T) {
	baseFDs := doorFDs(t)
	base := shortDoorBase(t)
	bin := filepath.Join(t.TempDir(), "fake-juicefs")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nexit 7\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 15; i++ {
		door := enginehost.NewDoor(enginehost.DoorConfig{SocketBase: base, OnEvent: func(enginehost.Event) {}})
		fm := newFakeMountManager(t, FUSEConfig{JuiceFSBin: bin, RedisURL: "redis://127.0.0.1:1/0", EngineDoor: door})
		stopDone := make(chan FUSEStopResult, 1)
		mountDone := make(chan struct{})
		go func() {
			defer close(mountDone)
			receipt, _ := fm.MountWithReceipt()
			_ = settleMount(receipt)
		}()
		go func() {
			stopDone <- fm.stopWithBounds(2*time.Second, 2*time.Second)
		}()
		<-mountDone
		<-stopDone
	}
	deadline := time.Now().Add(5 * time.Second)
	for doorFDs(t) > baseFDs && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := doorFDs(t); got > baseFDs {
		t.Fatalf("%d descriptors after concurrent Stop+Mount (was %d)", got, baseFDs)
	}
}
