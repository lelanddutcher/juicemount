package nfs

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// The handle has the number of an earlier version: our save was uploaded as a
// new file. A teammate then moved the file, and its row comes later. The volume
// and the mirror are asked for the file's present number.
func TestHandleFromBeforeOurSaveWaitsForItsRow(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 20*time.Second)
	v.h.store.NoteFileInode("a.mov", 100, 200)
	v.redis().file(200, 9)
	time.AfterFunc(200*time.Millisecond, func() {
		_ = v.h.store.Insert(metadata.MakeEntry("out/a.mov", false, 4, time.Now(), 200))
	})
	if _, parts, err := v.h.FromHandle(v.h.export.handle(100)); err != nil || filepath.Join(parts...) != "out/a.mov" {
		t.Errorf("the handle resolves to %v, %v, want out/a.mov", parts, err)
	}
}

// The same, and a teammate's new file has the old name: a read through the
// handle never gets that file's bytes.
func TestReadThroughAHandleFromBeforeOurSave(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 150*time.Millisecond)
	first := v.write("a.mov", []byte("first version"))
	v.mirror("a.mov")
	handle := v.h.ToHandle(v.fs, []string{"a.mov"})
	if err := os.Link(filepath.Join(v.root, "a.mov"), filepath.Join(v.root, "keeps the number")); err != nil {
		t.Fatal(err) // the test's folder uses a free number again; the volume does not
	}
	ours := v.replace("a.mov", []byte("our save"))
	v.h.store.NoteFileInode("a.mov", first, ours)
	v.mirror("a.mov")
	if err := os.Rename(filepath.Join(v.root, "a.mov"), filepath.Join(v.root, "b.mov")); err != nil {
		t.Fatal(err)
	}
	redis := v.redis()
	redis.file(ours, 1)
	redis.file(v.write("a.mov", []byte("a teammate's")), 1)
	v.mirror("a.mov")
	if _, at, err := v.h.fromHandle(handle, metadata.WaitRead); !errors.Is(err, errBackendBlip) {
		t.Errorf("before the news of the rename the handle leads to %v, %v, want the retryable status", at, err)
	}
	v.mirror("b.mov")
	if _, at, err := v.h.fromHandle(handle, metadata.WaitRead); err != nil || at[0] != "b.mov" {
		t.Errorf("the handle leads to %v, %v, want b.mov", at, err)
	}
}

// A handle that only names a path has the same number each time. Once a file is
// known for the number, the next file at the path gets another one.
func TestPathNumberOfAFormerFile(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	if err := spool.addPendingDir("x", 4711); err != nil { // waits here, and has no row
		t.Fatal(err)
	}
	number := func() uint64 {
		t.Helper()
		n, err := h.export.inode(h.ToHandle(jfs, []string{"x"}))
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	first := number()
	if !syntheticInode(first) || number() != first {
		t.Fatalf("precondition: number %x is the path's", first)
	}
	h.store.NoteFileInode("x", first, 42)
	if again := number(); again == first || h.store.SameFile(again, 42) {
		t.Errorf("the next file at the name got the former file's number %x", again)
	}
}

// Between the look at the handle and the open this Mac renames the file and
// makes a new one under the old name. Neither is uploaded. The write follows the
// file; it is not told that the file is gone.
func TestOwnRenameBetweenTheHandleAndTheOpen(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	simulateNFSCreateThenWrite(t, jfs, "a.mov", []byte("first file"), 10)
	fs, at, err := h.fromHandle(h.ToHandle(jfs, []string{"a.mov"}), metadata.WaitWrite)
	if err != nil {
		t.Fatal(err)
	}
	if err := jfs.Rename("a.mov", "b.mov"); err != nil {
		t.Fatal(err)
	}
	simulateNFSCreateThenWrite(t, jfs, "a.mov", []byte("second one"), 10)
	f, err := fs.OpenFile(fs.Join(at...), os.O_RDWR, 0o644)
	if err == nil {
		_ = f.Close()
	}
	if !errors.Is(err, errFileReplaced) {
		t.Errorf("the open got %v, want the answer that makes the write follow the rename", err)
	}
}

// Settling after a failed rename while a save waits at the old name: the rename
// has not happened, whatever waits at the new name.
func TestSettledRenameKeepsASaveAtTheOldName(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	store := jfs.handler.store
	simulateNFSCreateThenWrite(t, jfs, "a.mov", []byte("the old name's"), 14)
	simulateNFSCreateThenWrite(t, jfs, "b.mov", []byte("the new"), 7)
	a, b := store.LookupByPath("a.mov"), store.LookupByPath("b.mov")
	var source uint64
	moved, err := jfs.handler.settleRename(a, "a.mov", "b.mov", false, &source)
	if err != nil || moved {
		t.Errorf("settle = %v, %v; want: not moved", moved, err)
	}
	for _, was := range []*metadata.Entry{a, b} {
		if now := store.LookupByPath(was.Path); now == nil || now.Inode != was.Inode || now.Size != was.Size {
			t.Errorf("the row of %s is %+v, want %+v", was.Path, now, was)
		}
	}
}

// Settling the name of a save that waits, whose row is right: the row keeps what
// only it knows.
func TestSettleKeepsTheRowOfASave(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	store := jfs.handler.store
	simulateNFSCreateThenWrite(t, jfs, "run.sh", []byte("#!/bin/sh"), 9)
	row := store.LookupByPath("run.sh")
	row.Mode, row.Mtime, row.MtimeNsecKnown = 0o755, time.Unix(1700000000, 5), true
	if err := store.Insert(row); err != nil {
		t.Fatal(err)
	}
	if err := jfs.handler.settleName("run.sh"); err != nil {
		t.Fatal(err)
	}
	now := store.LookupByPath("run.sh")
	if now == nil || now.Mode != row.Mode || !now.Mtime.Equal(row.Mtime) || now.Inode != row.Inode || !now.LocalOnly {
		t.Errorf("the row is %+v, want mode %v and date %v of %+v", now, row.Mode, row.Mtime, row)
	}
}

// Another client's event brought the row, with a local number. A write that was
// refused and comes again finds the volume's file for it.
func TestResendThroughANumberFromAnEvent(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler
	if err := os.WriteFile(filepath.Join(root, "a.mov"), []byte("on the volume"), 0o644); err != nil {
		t.Fatal(err)
	}
	number := metadata.NewSyntheticInode()
	if err := h.store.Insert(metadata.MakeEntry("a.mov", false, 13, time.Now(), number)); err != nil {
		t.Fatal(err)
	}
	if same, known := (&juiceFS{handler: h, file: metadata.NewSyntheticInode()}).holdsFile("a.mov", 0); same || !known {
		t.Errorf("another handle: same file %v, known %v", same, known)
	}
	if same, known := (&juiceFS{handler: h, file: number}).holdsFile("a.mov", 0); !same || !known {
		t.Errorf("the row's own handle: same file %v, known %v, want true", same, known)
	}
}

// The row is of another file than the handle, and the mount does not say which
// file has the name now. The write waits; it does not go on.
func TestWriteWaitsForTheMountsAnswer(t *testing.T) {
	v := newPeerVolume(t)
	v.write("a.mov", []byte("a teammate's"))
	v.mirror("a.mov")
	old := &juiceFS{handler: v.h, file: v.inode("a.mov") + 1000}
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "20")
	for range cap(nfsLstatGate) { // every call of the mount is taken
		nfsLstatGate <- struct{}{}
	}
	err := old.checkHandleName("a.mov")
	for range cap(nfsLstatGate) {
		<-nfsLstatGate
	}
	if !errors.Is(err, errFUSETimeout) {
		t.Errorf("without an answer: %v, want try later", err)
	}
	if err := old.checkHandleName("a.mov"); err == nil {
		t.Error("the mount says that another file has the name, and the write goes on")
	}
}

// Another client's event brought a row with a local number, and no file is known
// for it. Without a connection that says nothing against the handle.
func TestOfflineWriteWithARowFromAnEvent(t *testing.T) {
	v := newPeerVolume(t)
	ino := v.write("a.mov", []byte("one file"))
	if err := v.h.store.Insert(metadata.MakeEntry("a.mov", false, 8, time.Now(), metadata.NewSyntheticInode())); err != nil {
		t.Fatal(err)
	}
	pin.SetOffline(true)
	defer pin.SetOffline(false)
	if err := (&juiceFS{handler: v.h, file: ino}).checkHandleName("a.mov"); err != nil {
		t.Errorf("the write is refused: %v", err)
	}
}
