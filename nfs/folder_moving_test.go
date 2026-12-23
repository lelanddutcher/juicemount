package nfs

import (
	"errors"
	"os"
	"testing"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// While a teammate's rename of a large folder is applied, a request below it is
// told to come back. It never gets a part of the folder.
func TestARequestBelowAMovingFolderIsRetryable(t *testing.T) {
	h := NewHandler(newMetaPathStore(t), t.TempDir())
	t.Cleanup(func() { h.StopHandler() })
	for _, e := range []*metadata.Entry{
		metadata.MakeEntry("Day1", true, 0, time.Now(), 10),
		metadata.MakeEntry("Day1/a.mov", false, 5, time.Now(), 11),
	} {
		if err := h.store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	fs := &juiceFS{handler: h}
	handle := h.ToHandle(fs, []string{"Day1"})
	if infos, err := fs.ReadDir("Day1"); err != nil || len(infos) != 1 {
		t.Fatalf("listing without a rename: %d names, %v", len(infos), err)
	}

	oldWait, oldMoved := awaitSubtreeMove, movedSince
	defer func() { awaitSubtreeMove, movedSince = oldWait, oldMoved }()
	awaitSubtreeMove = func(*metadata.Store, string, uint64, metadata.WaitKind, time.Duration) (bool, bool) {
		return true, false
	}
	if _, _, err := h.FromHandle(handle); !errors.Is(err, nfslib.ErrBackendBlip) {
		t.Errorf("handle below a moving folder: %v, want the retryable status", err)
	}
	// The rename began after the handle was resolved.
	movedSince = func(*metadata.Store, uint64, string) bool { return true }
	if infos, err := fs.ReadDir("Day1"); !errors.Is(err, nfslib.ErrBackendBlip) || len(infos) != 0 || os.IsNotExist(err) {
		t.Errorf("listing during the rename: %d names, %v, want the retryable status", len(infos), err)
	}
	// It ended while the folder was listed: the listing is made again.
	calls := 0
	movedSince = func(*metadata.Store, uint64, string) bool { calls++; return calls == 1 }
	awaitSubtreeMove = func(*metadata.Store, string, uint64, metadata.WaitKind, time.Duration) (bool, bool) {
		return false, true
	}
	if infos, err := fs.ReadDir("Day1"); err != nil || len(infos) != 1 || calls != 2 {
		t.Errorf("listing after the rename: %d names, %v, %d looks", len(infos), err, calls)
	}
}

// The server says what kind of request waits.
func TestTheKindOfARequestReachesTheWait(t *testing.T) {
	h := NewHandler(newMetaPathStore(t), t.TempDir())
	t.Cleanup(func() { h.StopHandler() })
	if err := h.store.Insert(metadata.MakeEntry("a.mov", false, 5, time.Now(), 11)); err != nil {
		t.Fatal(err)
	}
	handle := h.ToHandle(&juiceFS{handler: h}, []string{"a.mov"})
	defer func(old func(*metadata.Store, string, uint64, metadata.WaitKind, time.Duration) (bool, bool)) {
		awaitSubtreeMove = old
	}(awaitSubtreeMove)
	var file uint64
	var got metadata.WaitKind
	awaitSubtreeMove = func(_ *metadata.Store, _ string, f uint64, kind metadata.WaitKind, _ time.Duration) (bool, bool) {
		file, got = f, kind
		return false, true
	}
	for kind, want := range map[nfslib.RequestKind]metadata.WaitKind{nfslib.RequestName: metadata.WaitName,
		nfslib.RequestRead: metadata.WaitRead, nfslib.RequestWrite: metadata.WaitWrite, nfslib.RequestChange: metadata.WaitChange} {
		if _, _, err := h.ForRequest(kind).FromHandle(handle); err != nil || got != want || file != 11 {
			t.Errorf("request kind %d waits as kind %d for file %d, %v, want kind %d", kind, got, file, err, want)
		}
	}
}

// A save whose upload failed is only on this Mac: it needs its name.
func TestAFailedSaveKeepsItsName(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})
	e := writeSpoolEntry(t, spool, "Day1/new.mov", []byte("only here"))
	if !spool.KeepsName("Day1/new.mov") || spool.KeepsName("Day1/other.mov") {
		t.Fatal("a save that uploads must keep its name, and no other")
	}
	if claimed, err := spool.Meta().MarkDraining(e.ID()); err != nil || !claimed {
		t.Fatal(claimed, err)
	}
	row, err := spool.Meta().Get(e.ID())
	if err != nil {
		t.Fatal(err)
	}
	d.failPermanent(row, "the volume refused it")
	if spool.HasPending("Day1/new.mov") || !spool.KeepsName("Day1/new.mov") {
		t.Error("a save whose upload failed does not keep its name")
	}
}
