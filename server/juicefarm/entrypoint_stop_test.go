package juicefarm

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The farm's container must not end while its mount is there: a juicefs that
// is killed while it waits for Redis can never exit, and docker cannot remove
// the container. So each end of entrypoint.sh takes the same steps in the same
// order: the worker, then the FUSE connection, then juicefs. The commands here
// only write down what happens to them; test/trash-lab stops the real ones.
func TestEntrypointEndsTheMountBeforeItself(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("entrypoint.sh runs in a Linux container and reads /proc")
	}
	const ended = "jmfarm TERM\numount -f /jfs\njuicefs TERM\n"
	for _, c := range []struct {
		name   string
		env    []string
		worker string // what jmfarm does
		stop   bool
		want   string
		code   int
	}{
		{"stop while it waits for jobs", []string{"JM_FARM_QUEUE=1"}, "stay", true, ended, 0},
		{"stop in a sweep", nil, "stay", true, ended, 0},
		{"stop between sweeps", nil, "exit 0", true, "umount -f /jfs\njuicefs TERM\n", 0},
		{"stop with a worker that does not end", []string{"JM_FARM_QUEUE=1"}, "trap '' TERM; stay", true, "umount -f /jfs\njuicefs TERM\n", 0},
		{"the worker fails", []string{"JM_FARM_QUEUE=1"}, "exit 7", false, "umount -f /jfs\njuicefs TERM\n", 7},
		{"one sweep only", []string{"JM_FARM_ONCE=1", "JM_FARM_MODE=derivatives"}, "exit 0", false, "umount -f /jfs\njuicefs TERM\n", 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			log, ready := filepath.Join(dir, "log"), filepath.Join(dir, "ready")
			stay := "stay() { while :; do sleep 0.05; done; }\n"
			for name, body := range map[string]string{
				"juicefs":    stay + "trap 'echo juicefs TERM >> \"$LOG\"; exit 0' TERM\nstay",
				"jmfarm":     stay + "trap 'echo jmfarm TERM >> \"$LOG\"; exit 0' TERM\necho > \"$READY\"\n" + c.worker,
				"umount":     `echo "umount $*" >> "$LOG"`,
				"mountpoint": "exit 0",
				"ionice":     `shift 2; exec "$@"`,
			} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			model := filepath.Join(dir, "model")
			if err := os.WriteFile(model, nil, 0o644); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("/bin/sh", "entrypoint.sh")
			cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"), "LOG="+log, "READY="+ready, "JM_META=redis://farm@none:6379/1",
				"JM_FARM_DB="+dir+"/db", "JM_FARM_CACHE_DIR="+dir+"/cache", "JM_FARM_MODEL="+model)
			cmd.Env = append(cmd.Env, c.env...)
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			done := make(chan int, 1)
			go func() { cmd.Wait(); done <- cmd.ProcessState.ExitCode() }()
			if c.stop {
				for end := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
					if _, err := os.Stat(ready); err == nil {
						break
					}
					if time.Now().After(end) {
						t.Fatal("the worker did not start")
					}
				}
				time.Sleep(300 * time.Millisecond)
				cmd.Process.Signal(syscall.SIGTERM)
			}
			select {
			case code := <-done:
				got, _ := os.ReadFile(log)
				if string(got) != c.want || code != c.code {
					t.Errorf("exit %d, want %d; steps:\n%swant:\n%s", code, c.code, got, c.want)
				}
			case <-time.After(9 * time.Second):
				t.Error("still running after 9 s: docker would kill it at 10 s")
			}
		})
	}
}

// Every exit of the entrypoint after the mount goes through finish.
func TestEntrypointHasNoOtherExitAfterTheMount(t *testing.T) {
	src := dockerfile(t, "entrypoint.sh")
	_, after, ok := strings.Cut(src, "\njuicefs=$!\n")
	if !ok {
		t.Fatal("entrypoint.sh does not keep the process number of its mount")
	}
	for _, line := range strings.Split(after, "\n") {
		code, _, _ := strings.Cut(line, "#")
		if strings.Contains(code, "exit ") || strings.Contains(code, "exec ") {
			t.Errorf("leaves the mount to a SIGKILL: %s", line)
		}
	}
}
