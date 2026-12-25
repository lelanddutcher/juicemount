//go:build darwin

package serve

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

const lockedFileEnv = "JM_TEST_LOCKED_FILE"

// TestProgramsCanLockFiles mounts a small volume with the options of the app, on
// the real macOS and without an administrator. The options said nolocks beside
// locallocks once: each lock was refused, and SQLite could not make a database.
func TestProgramsCanLockFiles(t *testing.T) {
	if name := os.Getenv(lockedFileEnv); name != "" {
		secondProgram(t, name)
		return
	}
	dir := mountVolume(t, NFSMountOpts)
	name := filepath.Join(dir, "project")
	first, err := os.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	if err := syscall.Flock(int(first.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Errorf("flock: %v", err)
	}
	if err := syscall.Flock(int(second.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Errorf("a second flock while the first is held: %v, want EWOULDBLOCK", err)
	}
	if err := syscall.Flock(int(first.Fd()), syscall.LOCK_UN); err != nil {
		t.Errorf("flock, unlock: %v", err)
	}

	whole := syscall.Flock_t{Type: syscall.F_WRLCK}
	if err := syscall.FcntlFlock(first.Fd(), syscall.F_SETLK, &whole); err != nil {
		t.Errorf("fcntl: %v", err)
	}
	other := exec.Command(os.Args[0], "-test.run=^TestProgramsCanLockFiles$", "-test.v")
	other.Env = append(os.Environ(), lockedFileEnv+"="+name)
	if out, err := other.CombinedOutput(); err != nil {
		t.Errorf("the second program: %v\n%s", err, out)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "/usr/bin/sqlite3", filepath.Join(dir, "catalog.db"),
		"create table t(n); insert into t values(1),(2); select 'rows', count(*) from t;").CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != "rows|2" {
		t.Errorf("macOS's SQLite: %v %q", err, out)
	}
}

func secondProgram(t *testing.T, name string) {
	f, err := os.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	whole := syscall.Flock_t{Type: syscall.F_WRLCK}
	if err := syscall.FcntlFlock(f.Fd(), syscall.F_SETLK, &whole); !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EACCES) {
		t.Fatalf("fcntl on a file that another program holds: %v, want EAGAIN", err)
	}
}

// TestNolocksCancelsLocallocks is the reason for the rule in NFSMountOpts.
func TestNolocksCancelsLocallocks(t *testing.T) {
	dir := mountVolume(t, func(port string) string { return "nolocks," + NFSMountOpts(port) })
	f, err := os.Create(filepath.Join(dir, "project"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.ENOTSUP) {
		t.Errorf("flock: %v, want ENOTSUP", err)
	}
}

func mountVolume(t *testing.T, options func(port string) string) string {
	t.Helper()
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
	t.Cleanup(func() { _ = store.Close() })
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	srv := jmnfs.NewServer(jmnfs.Config{ListenAddr: "127.0.0.1:0", FUSEPath: files}, store)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = srv.Stop()
		srv.Handler().StopHandler()
	})
	_, port, err := net.SplitHostPort(srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = exec.CommandContext(ctx, "/sbin/umount", "-f", dir).Run()
	})
	if out, err := exec.CommandContext(ctx, "/sbin/mount_nfs", "-o", options(port), "-o", "nobg,retrycnt=1",
		"127.0.0.1:"+srv.ExportPath(), dir).CombinedOutput(); err != nil {
		t.Fatalf("mount_nfs: %v %s", err, out)
	}
	return dir
}
