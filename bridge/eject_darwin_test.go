//go:build darwin && cgo && !serviceclient

package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/ejectwatch"
	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/serve"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// An eject on the real macOS, without an administrator: our NFS server, a local
// buffer with no room, a program that writes, servers that say nothing, the real
// health monitor and the real question of macOS. Without the fix the unmount takes
// minutes, and then the volume comes back.
//
// Set JM_EJECT_ROUNDS, and put juicemount-mount-probe beside this test program.
func TestAnEjectOnTheRealKernel(t *testing.T) {
	rounds, _ := strconv.Atoi(os.Getenv("JM_EJECT_ROUNDS"))
	if rounds == 0 {
		t.Skip("set JM_EJECT_ROUNDS; it mounts a volume, and one round takes about 20 s")
	}
	stop, err := ejectwatch.Watch(ejectAsked) // watchEjects does this in the service
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	for _, how := range []struct {
		name string
		cmd  []string
		asks bool // macOS asks before it
	}{
		{"diskutil, as Finder", []string{"/usr/sbin/diskutil", "unmount"}, true},
		{"command line", []string{"/sbin/umount"}, false},
	} {
		for i := range rounds {
			t.Run(fmt.Sprintf("%s %d", how.name, i+1), func(t *testing.T) { ejectOnce(t, how.cmd, how.asks) })
		}
	}
}

// silentServer takes connections and never answers.
func silentServer(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go io.Copy(io.Discard, c)
		}
	}()
	return l.Addr().String()
}

func ejectOnce(t *testing.T, cmd []string, asks bool) {
	servingDesiredFixture(t)
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	files, dir := filepath.Join(base, "files"), filepath.Join(base, "volume")
	for _, d := range []string{files, dir} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	store, err := metadata.Open(filepath.Join(base, "list.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	spool, err := jmnfs.NewSpoolStore(filepath.Join(base, "spool"), 3<<20, metadata.NewSpoolStore(store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	srv := jmnfs.NewServer(jmnfs.Config{ListenAddr: "127.0.0.1:0", FUSEPath: files}, store)
	srv.Handler().SetSpool(spool, nil)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	_, port, _ := net.SplitHostPort(srv.Addr())
	mount := func() error {
		out, err := exec.Command("/sbin/mount_nfs", "-o", serve.NFSMountOpts(port), "-o", "nobg,retrycnt=1", "127.0.0.1:"+srv.ExportPath(), dir).CombinedOutput()
		if err != nil {
			return fmt.Errorf("%v %s", err, out)
		}
		return nil
	}
	if err := mount(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = exec.CommandContext(ctx, "/sbin/umount", "-f", dir).Run()
	}()
	exe, _ := os.Executable()
	probe := filepath.Join(filepath.Dir(exe), "juicemount-mount-probe")
	row := func() (boot string, e *mounttable.MountEntry) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		list, err := mounttable.SnapshotFromHelper(ctx, probe)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range list.Entries {
			if e.Path == dir {
				return list.BootID, &e
			}
		}
		return list.BootID, nil
	}
	boot, entry := row()
	if entry == nil {
		t.Fatal("not mounted")
	}

	silent := silentServer(t)
	mon := health.New(health.Config{RedisURL: silent, MinIOURL: "http://" + silent, FUSEPath: files, NFSMountPoint: dir})
	var again atomic.Int32
	remount := func() error { again.Add(1); return mount() }
	mon.SetOwnedFUSEProbe(func() health.FUSESteadyEvidence {
		return health.FUSESteadyEvidence{Ready: true, ChildAlive: true, ChildProven: true}
	})
	mon.SetJuiceFSLiveness(func() (bool, bool) { return true, true })
	mon.SetNFSServerAddr(srv.Addr())
	mon.EnableNFSRemount(remount)
	mon.EnableNFSAbsentRemount(remount)
	flights := newNFSMountFlights()
	mon.SetNFSEjection(volumeEjection{flights})
	srv.Handler().SetOnUnmounted(mon.NoteNFSGoodbye)
	globalMu.Lock()
	globalNFSController = &fakeNFSCustody{path: dir, record: &mountbroker.Record{BootID: boot, OperationID: "op", Mount: entry}}
	globalSpool, globalMonitor = spool, mon
	globalMu.Unlock()
	volumeEjected.Store(false)
	pin.SetOffline(true)
	started := make(chan struct{})
	go func() { mon.Start(); close(started) }()
	defer func() {
		pin.SetOffline(false)
		<-started
		mon.Stop()
		globalMu.Lock()
		globalNFSController, globalSpool, globalMonitor = nil, nil, nil
		globalMu.Unlock()
		volumeEjected.Store(false)
	}()

	// Few WRITEs: with many of 1 MB at once a Mac with little memory runs out of
	// network buffers, and then macOS itself stands still for some 20 s.
	w := exec.Command("/bin/dd", "if=/dev/zero", "of="+filepath.Join(dir, "big.mov"), "bs=1m", "count=10")
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	wrote := make(chan error, 1)
	go func() { wrote <- w.Wait() }()
	for end := time.Now().Add(20 * time.Second); spool.StallWaiters() == 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("no WRITE waits")
		}
	}
	<-started
	time.Sleep(500 * time.Millisecond)

	began := time.Now()
	eject := func() (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, cmd[0], append(cmd[1:], dir)...).CombinedOutput()
		return string(out), err
	}
	waits := spool.StallWaiters()
	out, err := eject()
	first := time.Since(began)
	if err != nil && !asks {
		// The program still had its file open. It has its error now.
		if e := <-wrote; e == nil {
			t.Fatal("the program did not get an error")
		}
		wrote <- nil
		out, err = eject()
	}
	took := time.Since(began)
	t.Logf("%d WRITEs waited; the first answer after %v, gone after %v", waits, first.Round(10*time.Millisecond), took.Round(10*time.Millisecond))
	limit := 20 * time.Second // the first question after macOS has started takes 10 s
	if !asks {
		limit = 10 * time.Second // the ordinary look of the monitor would come later
	}
	if err != nil || took > limit {
		t.Fatalf("the eject: %v %s", err, out)
	}
	<-wrote
	pin.SetOffline(false) // the servers are back: now everything may mount again
	for end := time.Now().Add(30 * time.Second); !volumeEjected.Load(); time.Sleep(50 * time.Millisecond) {
		if again.Load() != 0 || time.Now().After(end) {
			t.Fatalf("ejected: %v, mounted again: %d times", volumeEjected.Load(), again.Load())
		}
	}
	time.Sleep(13 * time.Second) // one more look of the monitor
	if _, e := row(); e != nil || again.Load() != 0 {
		t.Fatalf("the volume came back: %+v, %d times", e, again.Load())
	}
}
