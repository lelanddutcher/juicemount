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

	"github.com/lelanddutcher/juicemount/internal/historypath"
	"github.com/lelanddutcher/juicemount/internal/respproxy"
)

// The tests in this file run real juicefs mounts through the proxy. Set
// JM_RESPPROXY_JUICEFS to one or more juicefs programs (comma separated: the
// bundled version, a stock one). They need /dev/fuse and the right to mount,
// and touch only folders below the test's own temporary folder. CI runs them
// with the bundled version (the linux job).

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
					if err := copyAndRestore(jfs, mnt, project); err != nil {
						t.Errorf("%s: %v", who, err)
					}
				}
				e.noRefusals()
			})
		}
	}
}

func (e *env) noRefusals() {
	e.t.Helper()
	for _, d := range e.proxy.Stats.Snapshot().Decisions {
		if d.Outcome == respproxy.DecDeny {
			e.t.Errorf("refused: %+v (last: %+v)", d, e.lastRefusal())
		}
	}
}

// copyAndRestore clones a file, replaces a file by a link and back,
// and (as root, who alone may) takes both kinds out of the trash.
func copyAndRestore(jfs, mnt, project string) error {
	p := func(name string) string { return filepath.Join(project, name) }
	run := func(args ...string) error {
		if out, err := exec.Command(jfs, args...).CombinedOutput(); err != nil {
			return fmt.Errorf("juicefs %s: %w: %s", args[0], err, out)
		}
		return nil
	}
	steps := []func() error{
		func() error { return os.MkdirAll(p("tree/a/b"), 0o755) },
		func() error { return os.WriteFile(p("tree/a/b/f"), []byte("f"), 0o644) },
		func() error { return run("clone", p("tree/a/b/f"), p("f2")) },
		func() error { return os.Symlink("f2", p("link")) },
		func() error { return os.Rename(p("link"), p("f2")) },
		func() error { return os.Remove(p("f2")) },
		func() error { return os.Mkdir(p("f2"), 0o755) },
		func() error { return os.Remove(p("tree/a/b/f")) },
		func() error { return os.Remove(p("tree/a/b")) },
	}
	if os.Getuid() == 0 {
		back := func(suffix, to string) func() error {
			return func() error {
				got, err := filepath.Glob(filepath.Join(mnt, ".trash", "*", "*-*-"+suffix))
				if err != nil || len(got) == 0 {
					return fmt.Errorf("%s is not in the trash: %v", suffix, err)
				}
				return os.Rename(got[len(got)-1], p(to))
			}
		}
		steps = append(steps, back("b", "tree/a/back"), back("f", "tree/a/back/f"),
			func() error { return os.WriteFile(p("tree/a/back/f"), []byte("again"), 0o644) },
			func() error { return os.Mkdir(p("tree/a/back/more"), 0o755) })
	}
	for i, step := range steps {
		if err := step(); err != nil {
			return fmt.Errorf("copy and restore, step %d: %w", i, err)
		}
	}
	return nil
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
// again and again, and the client's mount saves and reads all the time. The
// record of the last backup starts with a date a year ahead.
func TestLiveServerBackupBesideClientJob(t *testing.T) {
	const dumps, every = 5, 3 * time.Second
	for _, jfs := range juicefsPrograms(t) {
		t.Run(filepath.Base(jfs), func(t *testing.T) {
			e := &env{volume: newVolume(t), mode: respproxy.ModePassthrough}
			// A record dated in the future, from before the proxy starts.
			e.rdb.HSet(t.Context(), "x1", "lastBackup", time.Now().AddDate(1, 0, 0).Format(time.RFC3339))
			e.startProxy(nil)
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

// TestLiveHistoryReadOnly verifies a Mac mount can read the kept bytes and
// cannot change them, even when the proxy is in passthrough.
func TestLiveHistoryReadOnly(t *testing.T) {
	for _, jfs := range juicefsPrograms(t) {
		t.Run(filepath.Base(jfs), func(t *testing.T) {
			e := newEnv(t, respproxy.ModePassthrough, nil)
			mount := func(who string) string {
				mnt, _ := e.mount(jfs, who, "--no-bgjob", "--backup-meta", "0")
				return mnt
			}
			server := mount("bg1")
			file := filepath.Join(historypath.Dir, "2", "edit", "123-456")
			saved := filepath.Join(server, file)
			if err := os.MkdirAll(filepath.Dir(saved), 0755); err != nil {
				t.Fatal(err)
			}
			data := bytes.Repeat([]byte("kept"), 4096)
			if err := os.WriteFile(saved, data, 0644); err != nil {
				t.Fatal(err)
			}
			client := mount("mac-john")
			visible := filepath.Join(client, file)
			check := func(name string) {
				t.Helper()
				if got, err := os.ReadFile(name); err != nil || !bytes.Equal(got, data) {
					t.Fatalf("read %d bytes: %v", len(got), err)
				}
			}
			check(visible)
			for i := range 100 {
				if err := os.Truncate(visible, 0); !errors.Is(err, syscall.EROFS) {
					t.Fatalf("truncate %d: %v (last refusal %+v)", i, err, e.lastRefusal())
				}
			}
			check(saved)
			check(visible)
		})
	}
}
