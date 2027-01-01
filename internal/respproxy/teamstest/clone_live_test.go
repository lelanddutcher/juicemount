//go:build linux

package teamstest

import (
	"crypto/rand"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"
)

// Set JM_CLONE_10K=1 for the full 100-directory benchmark. Each file has
// its own object. Watch the backing store while the mount clones metadata.
func TestLiveDirectoryBranch(t *testing.T) {
	for _, jfs := range juicefsPrograms(t) {
		for _, mode := range allModes {
			t.Run(string(mode), func(t *testing.T) {
				e := newEnv(t, mode, nil)
				mount := func(who string) string {
					m, _ := e.mount(jfs, who, "--no-bgjob", "--backup-meta", "0")
					return filepath.Join(m, "Clients")
				}
				bg := mount("bg1")
				src := filepath.Join(bg, "source")
				size := 10
				if os.Getenv("JM_CLONE_10K") == "1" {
					size = 100
				}
				var seed errgroup.Group
				seed.SetLimit(4)
				for i := 0; i < size; i++ {
					dir := filepath.Join(src, fmt.Sprint(i))
					if err := os.MkdirAll(dir, 0755); err != nil {
						t.Fatal(err)
					}
					for j := 0; j < size; j++ {
						name := filepath.Join(dir, fmt.Sprint(j))
						k := (i*size + j) % 20
						seed.Go(func() error {
							n := 4096
							if k == 19 {
								n = 1 << 20
							} else if k >= 14 {
								n = 65536
							}
							data := make([]byte, n)
							if _, err := rand.Read(data); err != nil {
								return err
							}
							return os.WriteFile(name, data, 0644)
						})
					}
				}
				if err := seed.Wait(); err != nil {
					t.Fatal(err)
				}
				format, err := e.admin.Load(true)
				if err != nil {
					t.Fatal(err)
				}
				fd, err := syscall.InotifyInit1(syscall.IN_NONBLOCK)
				if err != nil {
					t.Fatal(err)
				}
				defer syscall.Close(fd)
				var objects int
				err = filepath.Walk(format.Bucket, func(path string, info os.FileInfo, err error) error {
					if err != nil {
						return err
					}
					if !info.IsDir() {
						objects++
						return nil
					}
					_, err = syscall.InotifyAddWatch(fd, path, syscall.IN_ACCESS|syscall.IN_MODIFY|syscall.IN_CREATE|syscall.IN_MOVED_TO|syscall.IN_DELETE)
					return err
				})
				if err != nil || objects < size*size {
					t.Fatalf("object store: %v objects=%d", err, objects)
				}
				t.Logf("watching %d object files", objects)
				buf := make([]byte, 65536)
				for {
					if _, err := syscall.Read(fd, buf); err == syscall.EAGAIN {
						break
					} else if err != nil {
						t.Fatal(err)
					}
				}
				for _, who := range []string{"bg1", "admin1", "mac-john"} {
					root := bg
					if who != "bg1" {
						root = mount(who)
					}
					dst := filepath.Join(root, who)
					start := time.Now()
					out, err := exec.Command(jfs, "clone", filepath.Join(root, "source"), dst).CombinedOutput()
					elapsed := time.Since(start)
					t.Logf("%s files=%d elapsed=%s error=%v %s", who, size*size, elapsed, err, out)
					if n, err := syscall.Read(fd, buf); err != syscall.EAGAIN {
						t.Fatalf("object events (%d bytes): %v", n, err)
					}
					t.Logf("%s object bytes copied=0 (no object reads, writes or creates)", who)
					if who == "mac-john" {
						if d := e.lastRefusal(); !strings.Contains(d.Detail, "detachedNodes") {
							t.Errorf("expected refusal at the detached root: %+v", d)
						}
						if err == nil || !strings.Contains(string(out), "read-only file system") || e.exists(e.ino["/Clients"], who) {
							t.Error("expected a read-only refusal and no published branch")
						}
						continue
					}
					if err != nil {
						t.Errorf("%v: %+v", err, e.lastRefusal())
						continue
					}
					files := 0
					err = filepath.WalkDir(dst, func(_ string, d os.DirEntry, err error) error {
						if err == nil && !d.IsDir() {
							files++
						}
						return err
					})
					if err != nil || files != size*size {
						t.Fatalf("files=%d err=%v", files, err)
					}
				}
			})
		}
	}
}
