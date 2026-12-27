//go:build darwin && cgo && !serviceclient

package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/serve"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// A save over a file of the server, and the volume leaves: on the real macOS, with our
// server, the kernel's own answers and its own goodbye. By force in the middle of the save,
// the server keeps the whole old file and the half one is in the list. An ordinary eject
// right after the save: the new one goes up. The same for a large file that is new.
//
// Set JM_EJECT_ROUNDS, and put juicemount-mount-probe beside this test program.
func TestAForcedEjectOnTheRealKernel(t *testing.T) {
	if os.Getenv("JM_EJECT_ROUNDS") == "" {
		t.Skip("set JM_EJECT_ROUNDS; it mounts a volume, and one case takes about 10 s")
	}
	for _, c := range []struct {
		name  string
		cmd   []string
		force bool
		other bool // just before it, a second mount of the export says goodbye
		fresh bool // the server has no such file yet
	}{
		{"umount -f", []string{"/sbin/umount", "-f"}, true, false, false},
		{"Force Eject", []string{"/usr/sbin/diskutil", "unmount", "force"}, true, false, false},
		{"umount -f after the goodbye of another mount", []string{"/sbin/umount", "-f"}, true, true, false},
		{"umount", []string{"/sbin/umount"}, false, false, false},
		{"Eject", []string{"/usr/sbin/diskutil", "unmount"}, false, false, false},
		{"Force Eject, a new file", []string{"/usr/sbin/diskutil", "unmount", "force"}, true, false, true},
		{"Eject, a new file", []string{"/usr/sbin/diskutil", "unmount"}, false, false, true},
	} {
		t.Run(c.name, func(t *testing.T) { saveAndEject(t, c.cmd, c.force, c.other, c.fresh) })
	}
}

func saveAndEject(t *testing.T, cmd []string, force, other, fresh bool) {
	servingDesiredFixture(t)
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "3")
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	files, dir, dir2 := filepath.Join(base, "files"), filepath.Join(base, "volume"), filepath.Join(base, "second")
	for _, d := range []string{files, dir, dir2} {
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
	meta := metadata.NewSpoolStore(store.DB())
	store.SetSpoolStore(meta)
	spool, err := jmnfs.NewSpoolStore(filepath.Join(base, "spool"), 1<<30, meta)
	if err != nil {
		t.Fatal(err)
	}
	drainer, err := jmnfs.NewDrainer(spool, jmnfs.DrainerConfig{FuseRoot: files, BackoffBase: 20 * time.Millisecond, PollFallback: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	srv := jmnfs.NewServer(jmnfs.Config{ListenAddr: "127.0.0.1:0", FUSEPath: files}, store)
	h := srv.Handler()
	mon := health.New(health.Config{NFSMountPoint: dir})
	var bye atomic.Pointer[time.Time]
	h.SetOnUnmounted(func() { now := time.Now(); bye.CompareAndSwap(nil, &now); noteNFSGoodbye() })
	h.SetVolumeAsk(func() jmnfs.VolumeState {
		began := time.Now()
		state := volumeState()
		t.Logf("asked: the answer is %d after %v", state, time.Since(began).Round(time.Millisecond))
		return state
	})
	h.SetSpool(spool, drainer)
	drainer.Start()
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Stop(); drainer.Stop(10 * time.Second); h.StopHandler() }()
	_, port, _ := net.SplitHostPort(srv.Addr())
	mount := func(at string) ([]byte, error) {
		return exec.Command("/sbin/mount_nfs", "-o", serve.NFSMountOpts(port), "-o", "nobg,retrycnt=1", "127.0.0.1:"+srv.ExportPath(), at).CombinedOutput()
	}
	unmount := func(at string) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = exec.CommandContext(ctx, "/sbin/umount", "-f", at).Run()
	}
	if out, err := mount(dir); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	defer unmount(dir)
	exe, _ := os.Executable()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	list, err := mounttable.SnapshotFromHelper(ctx, filepath.Join(filepath.Dir(exe), "juicemount-mount-probe"))
	if err != nil {
		t.Fatal(err)
	}
	var entry *mounttable.MountEntry
	for _, e := range list.Entries {
		if e.Path == dir {
			entry = &e
		}
	}
	if entry == nil {
		t.Fatal("not mounted")
	}
	globalMu.Lock()
	globalNFSController = &fakeNFSCustody{path: dir, record: &mountbroker.Record{BootID: list.BootID, OperationID: "op", Mount: entry}}
	globalServer, globalSpool, globalMonitor, globalMountFlights = srv, spool, mon, newNFSMountFlights()
	globalMu.Unlock()
	defer func() {
		globalMu.Lock()
		globalNFSController, globalServer, globalSpool, globalMonitor, globalMountFlights = nil, nil, nil, nil, nil
		globalMu.Unlock()
	}()
	server := func() []byte { b, _ := os.ReadFile(filepath.Join(files, "clip.mov")); return b }
	until := func(what string, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(40 * time.Second); !ok(); time.Sleep(50 * time.Millisecond) {
			if time.Now().After(end) {
				saves, err := spool.FailedSaves()
				t.Fatalf("not in time: %s; the server has %d bytes, the list %+v, %v", what, len(server()), saves, err)
			}
		}
	}
	// write is a program that empties the file, writes n pieces and asks to keep them. It
	// closes the file when it is told to. One that goes on writes more until it gets an
	// error: the first eject after a start of macOS takes 10 s, longer than the silence that
	// ends a save.
	write := func(piece string, n int, goesOn bool) (end func()) {
		w := exec.Command("/usr/bin/perl", "-e", `use IO::Handle; $|=1; open(F,">",$ARGV[0]) or die $!; print F $ARGV[1] x $ARGV[2]; F->flush or die $!; F->sync or die $!; print "ready\n"; if ($ARGV[3]) { while (F->print($ARGV[1] x 1000) && F->flush && F->sync) { select(undef,undef,undef,0.3) } sleep 600 } <STDIN>; close(F) or die $!; print "closed\n"; <STDIN>`,
			filepath.Join(dir, "clip.mov"), piece, fmt.Sprint(n), map[bool]string{true: "1", false: "0"}[goesOn])
		in, _ := w.StdinPipe()
		out, _ := w.StdoutPipe()
		w.Stderr = os.Stderr
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		lines := bufio.NewReader(out)
		t.Cleanup(func() { _ = w.Process.Kill(); _ = w.Wait() })
		if s, err := lines.ReadString('\n'); s != "ready\n" {
			t.Fatalf("the program said %q, %v", s, err)
		}
		return func() {
			_, _ = in.Write([]byte("\n"))
			if s, err := lines.ReadString('\n'); s != "closed\n" {
				t.Fatalf("the program said %q, %v", s, err)
			}
		}
	}
	before, came := wholeOld, halfNew
	if fresh { // more than 16 MiB: a smaller new file goes up as its program left it
		before, came = nil, bytes.Repeat([]byte("new take "), 2_000_000)
	} else {
		write("old take ", 300_000, false)()
		until("the old file is on the server", func() bool { return bytes.Equal(server(), before) && !h.SavesThatCanBeCut() })
	}
	end := write("new take ", len(came)/len("new take "), force)
	if !force {
		end()
	} else if fresh {
		time.Sleep(time.Second) // it has written more since the first COMMIT, so that was not the end
	}
	if !h.SavesThatCanBeCut() {
		t.Fatal("the save is not open; the test does not reach its case")
	}
	if other {
		bye.Store(nil)
		out, err := mount(dir2)
		t.Logf("a second mount: %v %s", err, out)
		defer unmount(dir2)
		if err == nil {
			if out, err := exec.Command("/sbin/umount", dir2).CombinedOutput(); err != nil {
				t.Fatalf("%v %s", err, out)
			}
		}
		time.Sleep(200 * time.Millisecond)
		t.Logf("its goodbye was heard: %v", bye.Load() != nil)
		until("nobody has said goodbye for our mount", func() bool { return !mon.NFSSaidGoodbye() })
	}
	began := time.Now()
	bye.Store(nil)
	// After its own goodbye our mount must not be found there again: noteNFSGoodbye would
	// take that goodbye for one of another mount.
	var thereLast time.Duration
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		for !force && time.Since(began) < time.Minute {
			asked, at := time.Now(), bye.Load()
			if at != nil && asked.Sub(*at) > goodbyeCheck+time.Second {
				return
			}
			if state, _ := lookAtVolume(); at != nil && state == jmnfs.VolumeThere {
				thereLast = asked.Sub(*at)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	defer func() { <-watched }()
	limit, stop := context.WithTimeout(context.Background(), 60*time.Second)
	defer stop()
	out, err := exec.CommandContext(limit, cmd[0], append(cmd[1:], dir)...).CombinedOutput()
	took := time.Since(began)
	if err != nil {
		t.Fatalf("the eject: %v %s", err, out)
	}
	if force {
		until("the half save is in the list", func() bool { s, err := spool.FailedSaves(); return err == nil && len(s) == 1 })
	} else {
		until("the new file is on the server", func() bool { return bytes.Equal(server(), came) })
	}
	heard := "none"
	if at := bye.Load(); at != nil {
		heard = at.Sub(began).Round(time.Millisecond).String()
	}
	t.Logf("gone after %v, the goodbye after %s, judged after %v", took.Round(time.Millisecond), heard, time.Since(began).Round(time.Millisecond))
	time.Sleep(4 * time.Second) // one more silence
	<-watched
	if thereLast > 0 {
		t.Logf("our mount was still found there %v after its goodbye", thereLast.Round(time.Millisecond))
	}
	if thereLast > goodbyeCheck/2 {
		t.Error("too close to the look that tells whose goodbye it was")
	}
	saves, err := spool.FailedSaves()
	if force {
		if !bytes.Equal(server(), before) || err != nil || len(saves) != 1 || saves[0].Kind != jmnfs.FailedKept || saves[0].Size < int64(len(came)) || heard != "none" {
			t.Fatalf("the server has %d bytes, the list %+v, %v", len(server()), saves, err)
		}
	} else if !bytes.Equal(server(), came) || err != nil || len(saves) != 0 || heard == "none" {
		t.Fatalf("the server has %d bytes, the list %+v, %v", len(server()), saves, err)
	}
}
