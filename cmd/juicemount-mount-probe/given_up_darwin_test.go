//go:build darwin && cgo

package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

// suspendable is a volume whose server is another process.
type suspendable struct {
	t       *testing.T
	server  *exec.Cmd
	port    string
	dir     string
	options string
}

func newSuspendable(t *testing.T, options string) *suspendable {
	t.Helper()
	v := &suspendable{t: t, server: exec.Command(os.Args[0]), options: options}
	v.server.Env = append(os.Environ(), deadServerEnv+"=1")
	out, err := v.server.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := v.server.Start(); err != nil {
		t.Fatal(err)
	}
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	v.dir = filepath.Join(base, "volume")
	t.Cleanup(func() {
		v.signal(syscall.SIGCONT)
		_ = within(30*time.Second, func() error { return exec.Command("/sbin/umount", "-f", v.dir).Run() })
		_ = v.server.Process.Kill()
		_ = v.server.Wait()
	})
	port, err := bufio.NewReader(out).ReadString('\n')
	if v.port = strings.TrimSpace(port); err != nil || strings.HasPrefix(v.port, "error") {
		t.Fatalf("server: %q %v", port, err)
	}
	if err := os.Mkdir(v.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := v.mount(); err != nil {
		t.Fatal(err)
	}
	return v
}

func (v *suspendable) mount() error {
	opts := "port=" + v.port + ",mountport=" + v.port + ",hard,intr,timeo=10,retrans=1,mutejukebox,nonegnamecache," +
		"acregmin=1,acregmax=1,acdirmin=1,acdirmax=1,vers=3,tcp" + v.options
	if b, err := exec.Command("/sbin/mount_nfs", "-o", opts, "-o", "nobg,retrycnt=1", "127.0.0.1:/", v.dir).CombinedOutput(); err != nil {
		return fmt.Errorf("mount_nfs: %v %s", err, b)
	}
	return nil
}

func (v *suspendable) signal(s os.Signal) { _ = v.server.Process.Signal(s) }

// nobodysWish is the bridge's part for a person who does nothing.
type nobodysWish struct {
	probe string
	fsid  [2]int32
	mu    sync.Mutex
	why   string
}

func (w *nobodysWish) Held() bool  { return true }
func (w *nobodysWish) Waits() bool { return false }
func (w *nobodysWish) Listed(bool) {}
func (w *nobodysWish) Ejected() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.why != ""
}
func (w *nobodysWish) Eject(why string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.why = why
}
func (w *nobodysWish) Kernel() (known, silent bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s, err := mounttable.NFSStateFromHelper(ctx, w.probe, w.fsid)
	return err == nil && !s.Dead, err == nil && (s.Dead || s.Waiting)
}

// macOS gives a volume up by itself, and the real health monitor brings it back.
// Set JM_GIVEN_UP_ROUNDS, and put juicemount-mount-probe beside this test program.
func TestAVolumeThatMacOSGaveUpComesBack(t *testing.T) {
	rounds, _ := strconv.Atoi(os.Getenv("JM_GIVEN_UP_ROUNDS"))
	if rounds == 0 {
		t.Skip("set JM_GIVEN_UP_ROUNDS; it takes about a minute, all rounds at once")
	}
	exe, _ := os.Executable()
	probe := filepath.Join(filepath.Dir(exe), "juicemount-mount-probe")
	for i := range rounds {
		t.Run(strconv.Itoa(i+1), func(t *testing.T) {
			t.Parallel()
			// The app has 300 s. It must be longer than the time between two looks, or
			// no look finds the volume silent before it is gone.
			v := newSuspendable(t, ",deadtimeout=20")
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			list, err := mounttable.SnapshotFromHelper(ctx, probe)
			cancel()
			if err != nil {
				t.Fatal(err)
			}
			wish := &nobodysWish{probe: probe}
			for _, e := range list.Entries {
				if e.Path == v.dir {
					wish.fsid = e.FSID
				}
			}
			mon := health.New(health.Config{RedisURL: "127.0.0.1:1", MinIOURL: "http://127.0.0.1:1", FUSEPath: v.dir, NFSMountPoint: v.dir})
			mon.SetOwnedFUSEProbe(func() health.FUSESteadyEvidence {
				return health.FUSESteadyEvidence{Ready: true, ChildAlive: true, ChildProven: true}
			})
			mon.SetJuiceFSLiveness(func() (bool, bool) { return true, true })
			mon.SetNFSServerAddr("127.0.0.1:" + v.port)
			back := make(chan error, 10)
			remount := func() error { err := v.mount(); back <- err; return err }
			mon.EnableNFSAbsentRemount(remount)
			mon.SetNFSEjection(wish)
			mon.Start()
			defer mon.Stop()
			if !mon.Status().NFS.Healthy {
				t.Fatalf("before: %+v", mon.Status().NFS)
			}

			v.signal(syscall.SIGSTOP)
			began := time.Now()
			go func() { // without a call nothing notices that the server is silent
				for time.Since(began) < 2*time.Minute {
					if _, err := os.Stat(filepath.Join(v.dir, "before")); errors.Is(err, syscall.ENXIO) || errors.Is(err, os.ErrNotExist) {
						break
					}
					time.Sleep(200 * time.Millisecond)
				}
				v.signal(syscall.SIGCONT)
			}()
			select {
			case err := <-back:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Minute):
				t.Fatalf("it did not come back; ejected: %q, %+v", wish.why, mon.Status().NFS)
			}
			t.Logf("back after %v", time.Since(began).Round(100*time.Millisecond))
			if _, err := os.Stat(filepath.Join(v.dir, "before")); err != nil || wish.Ejected() {
				t.Fatalf("%v, ejected: %v", err, wish.Ejected())
			}
		})
	}
}

// The app's own code for names, URLs, Finder and Quick Look on a volume whose server
// is suspended: nothing of it may hold the main thread. JM_SILENT_VOLUME_PROBE is the
// built app/JuiceMount/Tests/SilentVolumeProbe.swift.
func TestTheMenuOnASilentVolume(t *testing.T) {
	menu := os.Getenv("JM_SILENT_VOLUME_PROBE")
	if menu == "" {
		t.Skip("set JM_SILENT_VOLUME_PROBE")
	}
	v := newSuspendable(t, ",deadtimeout=300") // as in the app
	run := func(state string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, menu, v.dir, state)
		cmd.WaitDelay = 5 * time.Second
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		cmd.Stderr = cmd.Stdout
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		text, _ := io.ReadAll(out)
		if err := cmd.Wait(); err != nil {
			t.Fatalf("%s: %v\n%s", state, err, text)
		}
		t.Logf("%s:\n%s", state, text)
	}
	run("answers")
	v.signal(syscall.SIGSTOP)
	defer v.signal(syscall.SIGCONT)
	run("silent")
	// From here on macOS answers an open and a stat of the volume from its memory.
	v.waitFor(true)
	// An app that takes such an open for a word of the volume then hangs in its file panel.
	if err := within(time.Second, func() error { d, err := os.Open(v.dir); _ = d.Close(); return err }); err != nil {
		t.Errorf("macOS did not open the silent volume from its memory, so this proves nothing: %v", err)
	}
	run("silent")
	v.signal(syscall.SIGCONT)
	v.waitFor(false)
	run("answers")
}

// waitFor waits until the kernel counts the volume as silent, or no longer.
func (v *suspendable) waitFor(silent bool) {
	v.t.Helper()
	exe, _ := os.Executable()
	probe := filepath.Join(filepath.Dir(exe), "juicemount-mount-probe")
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	list, err := mounttable.SnapshotFromHelper(ctx, probe)
	if err != nil {
		v.t.Fatal(err)
	}
	var fsid [2]int32
	for _, e := range list.Entries {
		if e.Path == v.dir {
			fsid = e.FSID
		}
	}
	go func() { _, _ = os.Lstat(filepath.Join(v.dir, "asked "+time.Now().String())) }() // without a call nothing notices
	for began := time.Now(); ; time.Sleep(200 * time.Millisecond) {
		s, err := mounttable.NFSStateFromHelper(ctx, probe, fsid)
		if err != nil {
			v.t.Fatalf("the kernel's word about %v: %v", fsid, err)
		}
		if s.Waiting == silent {
			v.t.Logf("silent %v after %v", silent, time.Since(began).Round(100*time.Millisecond))
			return
		}
	}
}
