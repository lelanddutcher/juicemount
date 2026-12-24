package nfs

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

func rightsOf(t *testing.T, name string) os.FileMode {
	t.Helper()
	fi, err := os.Lstat(name)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode().Perm()
}

// SYMLINK sends rights for the new link, and a program can set them later. They
// went to the target: a read-only file became writable for everybody, and so did a
// private file on this Mac's own disk.
func TestRightsNeverGoThroughALink(t *testing.T) {
	jfs, _, d, root := newSpoolWiredHandlerNoDrain(t)
	outside := filepath.Join(t.TempDir(), "private.txt")
	folder, readOnly := filepath.Join(root, "folder"), filepath.Join(root, "read-only.mov")
	for name, mode := range map[string]os.FileMode{outside: 0o600, readOnly: 0o444} {
		if err := os.WriteFile(name, []byte("x"), mode); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	change := jfs.handler.Change(jfs)
	for link, target := range map[string]string{"l1": "read-only.mov", "l2": "folder", "l3": outside, "l4": "nothing"} {
		if err := jfs.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		calls := fuseCellCounts(t)
		for _, mode := range []os.FileMode{0o777, 0o755} {
			if err := change.Chmod(link, mode); err != nil {
				t.Errorf("chmod of the link to %s: %v", target, err)
			}
		}
		if n, _, _, _ := cellDelta(calls, fuseCellCounts(t), "foreground/chmod"); n != 0 {
			t.Errorf("the volume was asked %d times about the rights of a link", n) // a round trip for each new link
		}
		if fi, err := jfs.Lstat(link); err != nil || fi.Mode() != os.ModeSymlink|0o755 {
			t.Errorf("the link shows %v, %v", fi, err)
		}
		// The mirror is behind: the volume has the link, the list a file. The volume
		// did not take the change, and the program hears that.
		listAs := link + ".mov"
		if err := os.Symlink(target, filepath.Join(root, listAs)); err != nil {
			t.Fatal(err)
		}
		if err := change.Chmod(listAs, 0o777); !errors.Is(err, errIsLink) {
			t.Errorf("chmod of the unknown link to %s: %v", target, err)
		}
		if err := d.nsChmodNoFollow(d.nsRoute(), filepath.Join(root, listAs), 0o777); !errors.Is(err, errIsLink) {
			t.Errorf("the drainer's chmod of a link: %v", err)
		}
	}
	for name, want := range map[string]os.FileMode{outside: 0o600, readOnly: 0o444, folder: 0o700} {
		if got := rightsOf(t, name); got != want {
			t.Errorf("%s has %v, want %v", filepath.Base(name), got, want)
		}
	}
}

// A teammate puts a link in the place of the file after the app looked at it.
func TestLinkThatComesDuringAChmod(t *testing.T) {
	jfs, _, d, root := newSpoolWiredHandlerNoDrain(t)
	target := filepath.Join(t.TempDir(), "private.txt")
	if err := os.WriteFile(target, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(root, "clip.mov")
	t.Cleanup(func() { testBeforeChmod = nil })
	for what, chmod := range map[string]func() error{
		"a program": func() error { return jfs.handler.Change(jfs).Chmod("clip.mov", 0o777) },
		"an upload": func() error { return d.nsChmodNoFollow(d.nsRoute(), name, 0o777) },
	} {
		_ = os.Remove(name)
		if err := os.WriteFile(name, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		testBeforeChmod = func(string) {
			_ = os.Remove(name)
			if err := os.Symlink(target, name); err != nil {
				t.Error(err)
			}
		}
		if err := chmod(); err == nil {
			t.Errorf("the chmod of %s says done", what)
		}
		if got := rightsOf(t, target); got != 0o600 {
			t.Errorf("the chmod of %s gave the target of the link %v", what, got)
		}
	}
}

// A folder on the way to the file was replaced by a link to another disk of this
// Mac. The app changes nothing outside the volume.
func TestChmodStaysOnTheVolume(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	var here, there unix.Stat_t
	if err := unix.Stat(root, &here); err != nil {
		t.Fatal(err)
	}
	other := ""
	for _, dir := range []string{"/dev/shm", os.Getenv("HOME"), "/var/tmp"} {
		if err := unix.Stat(dir, &there); err != nil || there.Dev == here.Dev {
			continue
		}
		if made, err := os.MkdirTemp(dir, "jm-chmod-"); err == nil {
			other = made
			t.Cleanup(func() { _ = os.RemoveAll(made) })
			break
		}
	}
	if other == "" {
		t.Skip("no second disk here")
	}
	target := filepath.Join(other, "f.txt")
	if err := os.WriteFile(target, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(other, filepath.Join(root, "folder")); err != nil {
		t.Fatal(err)
	}
	if err := jfs.handler.Change(jfs).Chmod("folder/f.txt", 0o777); !errors.Is(err, syscall.EXDEV) {
		t.Errorf("chmod through a folder that is a link: %v", err)
	}
	if got := rightsOf(t, target); got != 0o600 {
		t.Errorf("a file on another disk got %v", got)
	}
}

// Rights that take the reading from everybody can be set and taken back.
func TestChmodOfWhatNobodyMayRead(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	file, folder := filepath.Join(root, "f"), filepath.Join(root, "d")
	if err := errors.Join(os.WriteFile(file, nil, 0o644), os.Mkdir(folder, 0o755)); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []os.FileMode{0, 0o200, 0o300, 0o644, 0, 0o755} {
		for _, name := range []string{"f", "d"} {
			if err := jfs.handler.Change(jfs).Chmod(name, mode); err != nil {
				t.Errorf("chmod %o %s: %v", mode, name, err)
			}
			if got := rightsOf(t, filepath.Join(root, name)); got != mode {
				t.Errorf("%s has %o, want %o", name, got, mode)
			}
		}
	}
}

// A write into a file whose name a teammate gave to a link stops. It does not reach
// what the link points to, and does not empty it.
func TestInPlaceWriteDoesNotFollowALink(t *testing.T) {
	for _, flag := range []int{0, os.O_TRUNC} {
		jfs, _, _, root, _ := startStaleVolume(t)
		name, target := filepath.Join(root, "clip.mov"), filepath.Join(t.TempDir(), "private.txt")
		putListed(t, jfs, name, "clip.mov", []byte("the clip"))
		if err := errors.Join(os.WriteFile(target, []byte("private"), 0o600), os.Remove(name), os.Symlink(target, name)); err != nil {
			t.Fatal(err)
		}
		f, err := jfs.OpenFile("clip.mov", os.O_RDWR|flag, 0o644)
		if err == nil {
			_, err = f.Write([]byte("changed"))
			_ = f.Close()
		}
		if err == nil {
			t.Error("the write says done")
		}
		if got, rerr := os.ReadFile(target); rerr != nil || string(got) != "private" {
			t.Errorf("flag %#x: the target of the link has %q, %v", flag, got, rerr)
		}
	}
}
