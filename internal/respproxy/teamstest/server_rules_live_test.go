//go:build linux

package teamstest

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/respproxy"
)

// The tests in this file run real juicefs mounts through the proxy. Set
// JM_RESPPROXY_JUICEFS to one or more juicefs programs (comma separated: the
// bundled version, a stock one). They need /dev/fuse and the right to mount,
// and touch only folders below the test's own temporary folder.

func juicefsPrograms(t *testing.T) []string {
	if os.Getenv("JM_RESPPROXY_JUICEFS") == "" {
		t.Skip("JM_RESPPROXY_JUICEFS not set")
	}
	return strings.Split(os.Getenv("JM_RESPPROXY_JUICEFS"), ",")
}

// mount runs `juicefs mount` as principal who until the test ends.
func (e *env) mount(jfs, who string, flags ...string) (dir, logFile string) {
	e.t.Helper()
	base := e.t.TempDir()
	dir, logFile = filepath.Join(base, "mnt"), filepath.Join(base, "log")
	if err := os.Mkdir(dir, 0o755); err != nil {
		e.t.Fatal(err)
	}
	out, err := os.Create(logFile)
	if err != nil {
		e.t.Fatal(err)
	}
	defer out.Close()
	args := append([]string{"mount", "--no-usage-report", "--enable-xattr", "--metrics", "127.0.0.1:0", "--cache-dir", filepath.Join(base, "cache")}, flags...)
	cmd := exec.Command(jfs, append(args, fmt.Sprintf("redis://%s@%s/%d", who, e.paddr, testDB), dir)...)
	cmd.Env = append(os.Environ(), "META_PASSWORD="+passOf(who), "SKIP_BACKUP_META_CHECK=true", "TMPDIR="+base)
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		e.t.Fatal(err)
	}
	ended := make(chan struct{})
	go func() { cmd.Wait(); close(ended) }()
	e.t.Cleanup(func() {
		syscall.Unmount(dir, 2 /* MNT_DETACH */)
		cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-ended:
		case <-time.After(10 * time.Second):
			cmd.Process.Kill()
		}
	})
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		var st syscall.Stat_t
		if syscall.Stat(dir, &st) == nil && st.Ino == 1 {
			return dir, logFile
		}
		if time.Now().After(deadline) {
			b, _ := os.ReadFile(logFile)
			e.t.Fatalf("%s did not mount as %s:\n%s", jfs, who, b)
		}
	}
}

// TestLiveNormalWorkIsNotRefused: what a Mac and the farm do with files and
// folders, inside the derivative tree and outside, gets no refusal.
func TestLiveNormalWorkIsNotRefused(t *testing.T) {
	for _, jfs := range juicefsPrograms(t) {
		for _, mode := range allModes {
			t.Run(filepath.Base(jfs)+"/"+string(mode), func(t *testing.T) {
				e := newEnv(t, mode, nil)
				for _, who := range []string{"mac-john", "farm1"} {
					mnt, _ := e.mount(jfs, who, "--no-bgjob", "--backup-meta", "0")
					// Each its own project: in enforce mode a project has one writer.
					project := filepath.Join(mnt, "Clients", map[string]string{"mac-john": "A", "farm1": "B"}[who])
					if err := normalWork(mnt, project, who); err != nil {
						t.Errorf("%s: %v", who, err)
					}
				}
				for _, d := range e.proxy.Stats.Snapshot().Decisions {
					if d.Outcome == respproxy.DecDeny {
						t.Errorf("refused: %+v (last: %+v)", d, e.lastRefusal())
					}
				}
			})
		}
	}
}

func normalWork(mnt, project, who string) error {
	tree := filepath.Join(mnt, ".juicemount", "derivatives")
	if err := os.MkdirAll(tree, 0o777); err != nil {
		return err
	}
	for i := range 20 {
		sub := filepath.Join(project, fmt.Sprintf("%s-%d", who, i))
		clip, moved := filepath.Join(sub, "deep", "clip.mov"), filepath.Join(sub, "clip.mov")
		asset := filepath.Join(tree, fmt.Sprintf("%s%d", map[string]string{"mac-john": "1", "farm1": "2"}[who], i))
		data := bytes.Repeat([]byte{byte(i)}, 5000*(i+1))
		tmp, poster := filepath.Join(asset, ".tmp-1-poster.jpg"), filepath.Join(asset, "poster.jpg")
		_, statErr := os.Stat(asset)
		steps := []error{
			os.MkdirAll(filepath.Dir(clip), 0o755), os.WriteFile(clip, data, 0o644), os.Rename(clip, moved),
			os.Rename(filepath.Dir(clip), filepath.Join(sub, "renamed")), os.Remove(filepath.Join(sub, "renamed")),
			syscall.Setxattr(moved, "user.tag", []byte("red"), 0), syscall.Setxattr(mnt, "user."+who, []byte("x"), 0),
			os.Chmod(sub, 0o775), os.Truncate(moved, 100), os.WriteFile(moved, data, 0o644),
			os.Mkdir(asset, 0o775), os.WriteFile(tmp, data, 0o644), os.Rename(tmp, poster),
			os.WriteFile(tmp, data, 0o644), os.Rename(tmp, poster), os.Chtimes(asset, time.Now(), time.Now()),
		}
		if i%2 == 1 { // kept: these are not deleted below
			steps = append(steps, os.Link(moved, moved+".link"))
		}
		if !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("%s is there before the test: %v", asset, statErr)
		}
		for n, err := range steps {
			if err != nil {
				return fmt.Errorf("round %d step %d: %w", i, n, err)
			}
		}
		for _, p := range []string{moved, poster} {
			if got, err := os.ReadFile(p); err != nil || !bytes.Equal(got, data) {
				return fmt.Errorf("%s: %d bytes, %v", p, len(got), err)
			}
		}
		if i%2 == 0 {
			if err := errors.Join(os.RemoveAll(sub), os.RemoveAll(asset)); err != nil {
				return err
			}
		}
	}
	return nil
}

// TestLiveServerBackupBesideClientJob: the server's mount writes a dump each
// time although a client's mount runs a backup job too. That job is refused
// again and again, and the client's mount saves and reads all the time.
func TestLiveServerBackupBesideClientJob(t *testing.T) {
	const dumps, every = 5, 3 * time.Second
	for _, jfs := range juicefsPrograms(t) {
		t.Run(filepath.Base(jfs), func(t *testing.T) {
			e := newEnv(t, respproxy.ModePassthrough, nil)
			client, clientLog := e.mount(jfs, "mac-john", "--backup-meta", "1")
			_, serverLog := e.mount(jfs, "bg1", "--backup-meta", "3")
			count := func(file, text string) int {
				b, err := os.ReadFile(file)
				if err != nil {
					t.Fatal(err)
				}
				return strings.Count(string(b), text)
			}
			start := time.Now()
			saved := 0
			// A job looks every tenth of its interval, so a turn takes 3.3 s at
			// most, and the dump itself a moment.
			for limit := start.Add(dumps*every + dumps*every/4 + 3*time.Second); time.Now().Before(limit) && count(serverLog, "backup metadata succeed") < dumps; saved++ {
				p := filepath.Join(client, "Clients", "A", fmt.Sprintf("take-%d", saved))
				if err := os.WriteFile(p, []byte(p), 0o644); err != nil {
					t.Fatalf("the client cannot save: %v", err)
				}
				if b, err := os.ReadFile(p); err != nil || string(b) != p {
					t.Fatalf("the client cannot read: %q, %v", b, err)
				}
				time.Sleep(20 * time.Millisecond)
			}
			made, refused := count(serverLog, "backup metadata succeed"), count(clientLog, "setxattr inode 1 key lastBackup")
			t.Logf("%d dumps by the server in %s; the client's job was refused %d times, wrote %d dumps, and its mount saved %d files",
				made, time.Since(start).Round(100*time.Millisecond), refused, count(clientLog, "backup metadata succeed"), saved)
			if made != dumps || refused == 0 || count(clientLog, "backup metadata succeed") != 0 {
				t.Errorf("want %d dumps by the server, none by the client, and refusals of the client's job", dumps)
			}
		})
	}
}
