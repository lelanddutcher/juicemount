//go:build darwin && cgo

package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/internal/nfs/helpers"
	"github.com/lelanddutcher/juicemount/internal/nfs/helpers/memfs"
)

// A volume that macOS gives up, on the real kernel: a small NFS server on
// loopback, mounted without an administrator, that is suspended until the short
// deadtimeout is over. It takes some minutes, so it runs only with
// JM_DEAD_MOUNT_PROBE, the path of a built juicemount-mount-probe.
//
// It holds what the recovery in health/dead_mount.go counts on:
//   - the answer "no such device" of our own server (NFS3ERR_NXIO) is not
//     taken for a dead mount, although the program sees the same ENXIO;
//   - the kernel says "dead" to a process without root;
//   - it stays dead when the server goes on, and nothing more reaches the server;
//   - a forced unmount works at once, and the next mount is healthy.

const deadServerEnv = "JM_DEAD_MOUNT_SERVER"

// notHere is a file that is not on this Mac while the server is away.
const notHere = "not-here"

type offlineFS struct{ billy.Filesystem }

func (f offlineFS) Lstat(name string) (os.FileInfo, error) {
	if path.Base(name) == notHere {
		return nil, pin.ErrOfflineNotAvailable
	}
	return f.Filesystem.Lstat(name)
}

func init() {
	if os.Getenv(deadServerEnv) == "" {
		return
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Println("error", err)
		os.Exit(1)
	}
	fmt.Println(listener.Addr().(*net.TCPAddr).Port)
	handler := helpers.NewCachingHandler(helpers.NewNullAuthHandler(offlineFS{memfs.New()}), 1024)
	err = (&nfs.Server{Handler: handler, Context: context.Background()}).Serve(listener)
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

// within runs a call that can hang in the kernel.
func within(d time.Duration, f func() error) error {
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		return context.DeadlineExceeded
	}
}

func TestMacOSCallsAGivenUpMountDead(t *testing.T) {
	probe := os.Getenv("JM_DEAD_MOUNT_PROBE")
	if probe == "" {
		t.Skip("set JM_DEAD_MOUNT_PROBE to the path of juicemount-mount-probe; it takes some minutes")
	}
	if os.Getuid() == 0 {
		t.Fatal("run it without root: the service has none")
	}
	server := exec.Command(os.Args[0])
	server.Env = append(os.Environ(), deadServerEnv+"=1")
	server.Stderr = os.Stderr
	out, err := server.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir, second := filepath.Join(base, "volume"), filepath.Join(base, "second")
	t.Cleanup(func() {
		_ = server.Process.Signal(syscall.SIGCONT)
		for _, d := range []string{dir, second} {
			_ = within(20*time.Second, func() error { return exec.Command("/sbin/umount", "-f", d).Run() })
		}
		_ = server.Process.Kill()
		_ = server.Wait()
	})
	port, err := bufio.NewReader(out).ReadString('\n')
	if port = strings.TrimSpace(port); err != nil || strings.HasPrefix(port, "error") {
		t.Fatalf("server: %q %v", port, err)
	}
	mount := func(dir string) {
		t.Helper()
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		opts := "port=" + port + ",mountport=" + port + ",hard,intr,timeo=10,retrans=1,mutejukebox,nonegnamecache,nolocks,locallocks," +
			"acregmin=1,acregmax=1,acdirmin=1,acdirmax=1,vers=3,tcp,deadtimeout=5"
		if b, err := exec.Command("/sbin/mount_nfs", "-o", opts, "-o", "nobg,retrycnt=1", "127.0.0.1:/", dir).CombinedOutput(); err != nil {
			t.Fatalf("mount_nfs: %v %s", err, b)
		}
	}
	row := func(dir string) (e mounttable.MountEntry, there bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		list, err := mounttable.SnapshotFromHelper(ctx, probe)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range list.Entries {
			if e.Path == dir {
				return e, true
			}
		}
		return e, false
	}
	ask := func(fsid [2]int32) (mounttable.NFSState, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return mounttable.NFSStateFromHelper(ctx, probe, fsid)
	}

	mount(dir)
	e, there := row(dir)
	if !there || e.Type != "nfs" {
		t.Fatalf("not mounted: %+v", e)
	}
	if err := os.WriteFile(filepath.Join(dir, "before"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if s, err := ask(e.FSID); err != nil || s.Dead || s.Waiting {
		t.Fatalf("a healthy volume: %+v %v", s, err)
	}
	if _, err := os.Stat(filepath.Join(dir, notHere)); !errors.Is(err, syscall.ENXIO) {
		t.Fatalf("our server's own answer gives %v, want ENXIO: the trap that this test is about", err)
	}
	if s, err := ask(e.FSID); err != nil || s.Dead {
		t.Fatalf("a file that is not here made the volume count as dead: %+v %v", s, err)
	}
	if _, err := ask([2]int32{e.FSID[0] + 7777, e.FSID[1]}); err == nil {
		t.Fatal("an answer about a mount that does not exist")
	}

	if err := server.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	stopped := time.Now()
	go func() {
		for time.Since(stopped) < 5*time.Minute {
			if _, err := os.Stat(filepath.Join(dir, "before")); errors.Is(err, syscall.ENXIO) || errors.Is(err, os.ErrNotExist) {
				return
			}
			time.Sleep(200 * time.Millisecond)
		}
	}()
	dead, waited := false, false
	for !dead && time.Since(stopped) < 5*time.Minute {
		time.Sleep(200 * time.Millisecond)
		s, err := ask(e.FSID)
		if err != nil {
			if _, there := row(dir); !there {
				t.Fatalf("macOS took the mount away after %s before anybody saw it dead", time.Since(stopped))
			}
			t.Fatal(err)
		}
		dead, waited = s.Dead, waited || s.Waiting
	}
	if !dead {
		t.Fatal("macOS never gave the volume up")
	}
	t.Logf("dead after %s; seen as not responding before: %v", time.Since(stopped).Round(time.Second), waited)
	time.Sleep(15 * time.Second)
	_, stays := row(dir)
	t.Logf("15 s later the mount is in the list: %v", stays)
	if err := server.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Second)
	if _, stays = row(dir); stays {
		if s, err := ask(e.FSID); err != nil || !s.Dead {
			t.Fatalf("the server goes on, and the volume: %+v %v; dead must be for good", s, err)
		}
		if err := within(10*time.Second, func() error { return os.WriteFile(filepath.Join(dir, "late"), []byte("x"), 0o600) }); !errors.Is(err, syscall.ENXIO) {
			t.Fatalf("a save on the dead volume: %v, want ENXIO", err)
		}
		began := time.Now()
		if err := within(30*time.Second, func() error { return exec.Command("/sbin/umount", "-f", dir).Run() }); err != nil {
			t.Fatalf("forced unmount of the dead volume: %v", err)
		}
		t.Logf("the forced unmount took %s", time.Since(began).Round(time.Millisecond))
	} else {
		t.Log("macOS took the dead mount away by itself")
	}
	mount(second)
	if _, err := os.Stat(filepath.Join(second, "before")); err != nil {
		t.Fatalf("the save from before: %v", err)
	}
	if _, err := os.Stat(filepath.Join(second, "late")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a save on the dead volume reached the server: %v", err)
	}
	e, _ = row(second)
	if s, err := ask(e.FSID); err != nil || s.Dead {
		t.Fatalf("the new volume: %+v %v", s, err)
	}
}
