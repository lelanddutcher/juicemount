package nfs

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lelanddutcher/juicemount/metadata"
)

// A program that renames or removes a save that only this Mac has, or a folder
// with one, is answered when the change is on disk. A file that is on the server
// needs no flush here: the server has the change.
func TestNamesOfWaitingSavesAreOnDisk(t *testing.T) {
	jfs, _, _, fuseRoot := newSpoolWiredHandlerNoDrain(t)
	n, was := 0, testFlushLog
	testFlushLog = func(s *metadata.Store) error { n++; return was(s) }
	defer func() { testFlushLog = was }()
	step := func(what string, want int, do func() error) {
		t.Helper()
		n = 0
		if err := do(); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if n != want {
			t.Errorf("%s: %d flushes, want %d", what, n, want)
		}
	}
	if err := os.WriteFile(filepath.Join(fuseRoot, "there.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Lstat(filepath.Join(fuseRoot, "there.txt"))
	if err := jfs.handler.store.Insert(metadata.MakeEntry("there.txt", false, 1, fi.ModTime(), statInode(fi))); err != nil {
		t.Fatal(err)
	}
	step("a file on the server", 0, func() error { return jfs.Rename("there.txt", "moved.txt") })
	if err := jfs.MkdirAll("folder", 0o755); err != nil {
		t.Fatal(err)
	}
	simulateNFSCreateThenWrite(t, jfs, "a.tmp", []byte("body"), 4)
	step("a save", 1, func() error { return jfs.Rename("a.tmp", "folder/a.txt") })
	step("a folder with a save", 1, func() error { return jfs.Rename("folder", "other") })
	step("the removal of a save", 1, func() error { return jfs.Remove("other/a.txt") })
}
