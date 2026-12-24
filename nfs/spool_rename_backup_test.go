package nfs

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/metadata"
)

// An editor that keeps a backup (Blender: proj.blend@, then proj.blend to
// proj.blend1, then proj.blend@ to proj.blend) saves again while its last
// version still waits for its upload: after a crash of the service a save waits
// longer than the usual five seconds. The waiting version takes the backup's
// name, where the server has the older backup. It must replace that one. It
// became a conflict copy (found by the kill run of the crash-proof saves).
func TestWaitingSaveBecomesTheBackupWithoutAConflictCopy(t *testing.T) {
	jfs, spool, drainer, fuseRoot := newSpoolWiredHandlerNoDrain(t)
	const name, backup = "proj.blend", "proj.blend1"
	onServer := filepath.Join(fuseRoot, backup)
	if err := os.WriteFile(onServer, []byte("version 1, the backup on the server"), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Lstat(onServer)
	if err := jfs.handler.store.Insert(metadata.MakeEntry(backup, false, fi.Size(), fi.ModTime(), 4242)); err != nil {
		t.Fatal(err)
	}
	old := backendIdentity(t, onServer)

	// Version 2 takes a name that is free: nothing is proved about that name.
	v2 := []byte("version 2, saved and still waiting")
	simulateNFSCreateThenWrite(t, jfs, name+"@", v2, 8)
	if err := jfs.Rename(name+"@", name); err != nil {
		t.Fatalf("first save: %v", err)
	}
	row, err := spool.Meta().LookupByPath(name)
	if err != nil || row == nil {
		t.Fatalf("the waiting save: %v, %v", row, err)
	}
	if got, _ := drainer.rowDrainBase(row); got.Kind != metadata.SpoolBaseAtomicConflict {
		t.Fatalf("the test needs a save with nothing proved at its first name, got %+v", got)
	}

	// Version 3, before version 2 was uploaded.
	v3 := []byte("version 3, the newest")
	simulateNFSCreateThenWrite(t, jfs, name+"@", v3, 8)
	if err := jfs.Rename(name, backup); err != nil {
		t.Fatalf("keep the old one: %v", err)
	}
	if err := jfs.Rename(name+"@", name); err != nil {
		t.Fatalf("move in place: %v", err)
	}
	row, err = spool.Meta().LookupByPath(backup)
	if err != nil || row == nil {
		t.Fatalf("the save at the backup's name: %v, %v", row, err)
	}
	if got, _ := drainer.rowDrainBase(row); got.Kind != metadata.SpoolBaseReplace || got.Ino != old.Ino || got.Len != old.Len {
		t.Fatalf("the waiting save must replace exactly the old backup %+v, got %+v", old, got)
	}

	spool.sweepOnce(0)
	drainAllForTest(t, drainer)
	for file, want := range map[string][]byte{backup: v2, name: v3} {
		if got, err := os.ReadFile(filepath.Join(fuseRoot, file)); err != nil || string(got) != string(want) {
			t.Errorf("%s on the server: %q, %v; want %q", file, got, err, want)
		}
	}
	names, _ := os.ReadDir(fuseRoot)
	for _, n := range names {
		if strings.Contains(n.Name(), "conflict") {
			t.Errorf("a conflict copy was made: %s", n.Name())
		}
	}
}

// The file that could not be proved is moved by the rename to the save's second
// name. There it is not the file the save looked at, and it stays.
func TestWaitingSaveAtASecondNameKeepsAFileItDidNotSee(t *testing.T) {
	jfs, spool, drainer, fuseRoot := newSpoolWiredHandlerNoDrain(t)
	const name, backup = "proj.blend", "proj.blend1"
	onServer := filepath.Join(fuseRoot, backup)
	if err := os.WriteFile(onServer, []byte("version 1, the backup on the server"), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Lstat(onServer)
	if err := jfs.handler.store.Insert(metadata.MakeEntry(backup, false, fi.Size(), fi.ModTime(), 4242)); err != nil {
		t.Fatal(err)
	}
	v2 := []byte("version 2, saved and still waiting")
	simulateNFSCreateThenWrite(t, jfs, name+"@", v2, 8)
	if err := jfs.Rename(name+"@", name); err != nil {
		t.Fatalf("first save: %v", err)
	}
	if err := jfs.Rename(name, backup); err != nil {
		t.Fatalf("keep the old one: %v", err)
	}
	// A teammate's file takes the backup's name before the upload.
	theirs := []byte("a teammate's backup, written after this Mac looked")
	if err := os.Remove(onServer); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(onServer, theirs, 0o644); err != nil {
		t.Fatal(err)
	}
	spool.sweepOnce(0)
	drainAllForTest(t, drainer)
	if got, _ := os.ReadFile(onServer); string(got) != string(theirs) {
		t.Fatalf("the save replaced a file it had not seen: %q", got)
	}
	conflict := false
	names, _ := os.ReadDir(fuseRoot)
	for _, n := range names {
		if strings.Contains(n.Name(), "conflict") {
			got, _ := os.ReadFile(filepath.Join(fuseRoot, n.Name()))
			conflict = string(got) == string(v2)
		}
	}
	if !conflict {
		t.Fatalf("the waiting save must be kept as a conflict copy; folder: %v", names)
	}
}
