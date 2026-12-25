//go:build darwin

package mountbroker

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func init() {
	if os.Getenv("JM_TEST_CUSTODIAN") != "" {
		time.Sleep(20 * time.Second)
		os.Exit(0)
	}
}

// This test's own binary, copied to the custodian's name, stands for one.
func TestCustodiansSeesARunningOne(t *testing.T) {
	const op = "00112233445566778899aabbccddeeff"
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "juicemount-mount-probe")
	if err := os.WriteFile(path, data, 0700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(path, "--nfs-custodian", "session", "boot", op, "/Volumes/x", "127.0.0.1:/x")
	cmd.Env = append(os.Environ(), "JM_TEST_CUSTODIAN=1")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		list, err := Custodians()
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range list {
			if p.Operation != op {
				continue
			}
			if p.PID != cmd.Process.Pid || p.Orphan {
				t.Fatalf("%+v, want pid %d with a living parent", p, cmd.Process.Pid)
			}
			if err := EndCustodian(p.PID); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	t.Fatal("a running custodian was not seen")
}
