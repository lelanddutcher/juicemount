//go:build darwin

package openfiles

import (
	"os/exec"
	"path/filepath"
	"testing"
)

// The kernel of a real Mac says which programs are its own: launchd is one, and a program
// that a compiler made a moment ago is none.
func TestAppleProgram(t *testing.T) {
	run := filepath.Join(t.TempDir(), "apple")
	if out, err := exec.Command("cc", "-Wall", "-Wno-unused-function", "-Werror", "-I.", "-o", run, "testdata/apple.c").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	out, err := exec.Command(run).Output()
	if err != nil || string(out) != "launchd 1 self 0 none 0\n" {
		t.Fatalf("%q, %v", out, err)
	}
}
