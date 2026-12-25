//go:build !serviceclient

package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/nfscustody"
)

// closedMountFolder is what nfscustody leaves at the mount point: the hidden,
// empty file in a folder that nobody can write to.
func closedMountFolder(t *testing.T, path string) {
	t.Helper()
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o700) })
	if err := os.WriteFile(filepath.Join(path, nfscustody.MountMarker), nil, 0o400); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o500); err != nil {
		t.Fatal(err)
	}
}

// folderState is the mode of the folder and the names in it.
func folderState(t *testing.T, path string) string {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	state := st.Mode().Perm().String()
	for _, e := range entries {
		state += " " + e.Name()
	}
	return state
}

const closedState = "-r-x------ " + nfscustody.MountMarker

// wayBackLine is the line that a person copies out of the document.
func wayBackLine(t *testing.T, document string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", document))
	if err != nil {
		t.Fatal(err)
	}
	lines := regexp.MustCompile(`(?m)^ *(sh -c '.*' sh '<name>')$`).FindAllStringSubmatch(string(data), -1)
	if len(lines) != 1 {
		t.Fatalf("%s has %d such lines", document, len(lines))
	}
	return lines[0][1]
}

// openForOlderVersion runs that line for the folder at path. mounts replaces the
// answer of the mount command when it is not empty.
func openForOlderVersion(t *testing.T, path, mounts string) (string, bool) {
	t.Helper()
	line := wayBackLine(t, "docs/mount-folder.md")
	line = strings.Replace(line, "/Volumes/", filepath.Dir(path)+"/", 1)
	line = strings.Replace(line, "<name>", strings.ReplaceAll(filepath.Base(path), "'", `'\''`), 1) // the document's rule for a '
	cmd := exec.Command("sh", "-c", line)
	if mounts != "" {
		bin := t.TempDir()
		if err := os.WriteFile(filepath.Join(bin, "mount"), []byte("#!/bin/sh\necho '"+mounts+"'\n"), 0o700); err != nil {
			t.Fatal(err)
		}
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
	}
	out, err := cmd.CombinedOutput()
	return string(out), err == nil
}

// The line for the way back opens exactly one folder: JuiceMount's own, with
// nothing in it but the hidden file, and with no volume on it.
func TestTheLineForTheWayBackToAnOlderVersion(t *testing.T) {
	if a, b := wayBackLine(t, "docs/mount-folder.md"), wayBackLine(t, "CHANGELOG.md"); a != b {
		t.Fatalf("two lines:\n%s\n%s", a, b)
	}
	put := func(name, text string) func(*testing.T, string) {
		return func(t *testing.T, path string) {
			t.Helper()
			for _, step := range []func() error{
				func() error { return os.Chmod(path, 0o700) },
				func() error { return os.RemoveAll(filepath.Join(path, name)) },
				func() error { return os.WriteFile(filepath.Join(path, name), []byte(text), 0o600) },
				func() error { return os.Chmod(path, 0o500) },
			} {
				if err := step(); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	nothing := func(*testing.T, string) {}
	for name, tc := range map[string]struct {
		change func(*testing.T, string)
		mounts string // FOLDER and UPPER stand for the folder
		opens  bool
	}{
		"closed":                       {nothing, "", true},
		"another volume is mounted":    {nothing, "127.0.0.1:/x on FOLDER 2 (nfs)", true},
		"a volume is mounted there":    {nothing, "127.0.0.1:/x on FOLDER (nfs)", false},
		"mounted, other capitals":      {nothing, "127.0.0.1:/x on UPPER (nfs)", false},
		"another file":                 {put("cut.mov", "frames"), "", false},
		"the hidden file is not empty": {put(nfscustody.MountMarker, "frames"), "", false},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "My Volume")
			closedMountFolder(t, path)
			tc.change(t, path)
			before := folderState(t, path)
			mounts := strings.NewReplacer("FOLDER", path, "UPPER", strings.ToUpper(path)).Replace(tc.mounts)
			out, opened := openForOlderVersion(t, path, mounts)
			after := folderState(t, path)
			if opened != tc.opens || opened && after != "-rwx------" || !opened && (after != before || !strings.Contains(out, "Nothing changed")) {
				t.Fatalf("%s\nbefore: %s\nafter: %s", out, before, after)
			}
			if again, ok := openForOlderVersion(t, path, mounts); ok || !strings.Contains(again, "Nothing changed") {
				t.Fatalf("a second time: %s", again)
			}
		})
	}
	// The person's shell must not read anything in the name.
	parent := t.TempDir()
	for i, name := range []string{"a$HOME", "a`id`b", `a\b`, `a"b`, "a'b", "a*", " a ", "-n", "a;b", "a!!", "Média (2)"} {
		t.Run("name "+name, func(t *testing.T) {
			dir := filepath.Join(parent, strconv.Itoa(i)) // the document's line holds /Volumes here
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, name)
			closedMountFolder(t, path)
			if out, ok := openForOlderVersion(t, path, ""); !ok || folderState(t, path) != "-rwx------" {
				t.Fatalf("%s: %s", out, folderState(t, path))
			}
		})
	}
	t.Run("a link", func(t *testing.T) {
		dir := t.TempDir()
		real, link := filepath.Join(dir, "real"), filepath.Join(dir, "link")
		closedMountFolder(t, real)
		if err := os.Symlink(real, link); err != nil {
			t.Fatal(err)
		}
		if out, ok := openForOlderVersion(t, link, ""); ok || folderState(t, real) != closedState {
			t.Fatalf("%s: %s", out, folderState(t, real))
		}
	})
	t.Run("no folder", func(t *testing.T) {
		if out, ok := openForOlderVersion(t, filepath.Join(t.TempDir(), "gone"), ""); ok || !strings.Contains(out, "Nothing changed") {
			t.Fatal(out)
		}
	})
}

// Neither "Stop everything" nor the Quit after it touches the folder: a copy that
// still runs gets an error, and the next Start needs no administrator, also after
// a restart of the Mac. The folder here is a real one.
func TestTheFolderStaysClosedAfterAStopAndAQuit(t *testing.T) {
	m := newSimMac(t)
	closedMountFolder(t, m.cfg.MountPoint)
	marker := filepath.Join(m.cfg.MountPoint, nfscustody.MountMarker)
	was, err := os.Stat(marker)
	if err != nil {
		t.Fatal(err)
	}
	closed := func(after string) {
		t.Helper()
		now, err := os.Stat(marker)
		if err != nil || !os.SameFile(was, now) || folderState(t, m.cfg.MountPoint) != closedState {
			t.Fatalf("after %s: %s (%v)", after, folderState(t, m.cfg.MountPoint), err)
		}
		if err := os.WriteFile(filepath.Join(m.cfg.MountPoint, "cut.mov"), nil, 0o600); os.Getuid() != 0 && !os.IsPermission(err) {
			t.Fatalf("after %s a copy goes on: %v", after, err)
		}
	}
	m.launch()
	m.stop()
	closed("Stop everything")
	m.quit()
	closed("the Quit after it")
	m.reboot()
	closed("the restart")
	if got := m.start(); !m.mounted() || m.prompts != 0 {
		t.Fatalf("Start: %s, %d password prompts", got, m.prompts)
	}
	if r := m.call("stop-mount"); r.Int != 1 {
		t.Fatalf("Stop mount: %+v", r)
	}
	closed("Stop mount")
	m.quit()
	closed("the Quit after that")
}
