//go:build darwin

package mountbroker

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// This test's own binary, copied to the name mount_nfs, stands for a mount
// command that hangs.
func TestNoMountCommandSeesARunningOne(t *testing.T) {
	if os.Getenv("JM_TEST_HANG") != "" {
		time.Sleep(20 * time.Second)
		return
	}
	if err := NoMountCommand(); err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "mount_nfs")
	if err := os.WriteFile(path, data, 0700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(path, "-test.run=^TestNoMountCommandSeesARunningOne$")
	cmd.Env = append(os.Environ(), "JM_TEST_HANG=1")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if NoMountCommand() != nil {
			return
		}
	}
	t.Fatal("a running mount command was not seen")
}
