package metadata

import (
	"errors"
	"testing"
)

func TestFrontOfASave(t *testing.T) {
	db := openTestDB(t)
	s := NewSpoolStore(db)
	id, err := s.Insert("a/clip.mov", "/spool/clip")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AnnounceFront(id, "/spool/clip", "a/front"); err != nil {
		t.Fatal(err)
	}
	if err := s.AnnounceFront(id, "/spool/clip", "a/other"); err == nil {
		t.Fatal("a save got two fronts")
	}
	if err := s.FrontMade("/spool/clip", 7); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkReady(id, 100, []byte("token")); err != nil {
		t.Fatal(err)
	}
	rows, err := s.ListReady(10)
	if err != nil || len(rows) != 1 || rows[0].PunchedEnd == 0 {
		t.Fatalf("a save with a front does not upload, or an older version would upload it: %+v %v", rows, err)
	}
	if ok, err := s.ReopenReady(id); err != nil || !ok {
		t.Fatalf("a WRITE cannot reopen it: %v %v", ok, err)
	}
	if err := s.MarkReady(id, 100, []byte("token")); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.MarkDraining(id); err != nil || !ok {
		t.Fatalf("no upload: %v %v", ok, err)
	}
	item := DrainCommitItem{SpoolID: id, NFSPath: "a/clip.mov", SpoolFile: "/spool/clip", Size: 100}
	done := func() bool {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		res, err := s.batchMarkDoneTx(tx, []DrainCommitItem{item})
		if err != nil {
			t.Fatal(err)
		}
		return res[0].Done
	}
	if done() {
		t.Fatal("the save counts as uploaded, and its front does not have the name")
	}
	if err := s.FrontPlaced("/spool/clip", true); err != nil {
		t.Fatal(err)
	}
	if !done() {
		t.Fatal("the upload cannot end")
	}
	newID, err := s.TakeBackDraining(id)
	if err != nil || newID == 0 {
		t.Fatalf("take back: %v %v", newID, err)
	}

	// The folder of the save is renamed on the server.
	if err := s.MoveStageDirs("a", "b"); err != nil {
		t.Fatal(err)
	}
	if f, found, err := s.Front("/spool/clip"); err != nil || !found || f.Stage != "b/front" || f.Ino != 7 || !f.Placed {
		t.Fatalf("front %+v %v %v", f, found, err)
	}
	if gone, err := s.FrontsWithoutSave(); err != nil || len(gone) != 0 {
		t.Fatalf("the front of a live save counts as left over: %+v %v", gone, err)
	}

	// Without its front the local copy is a file with holes.
	if err := s.ForgetFront("/spool/clip"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAsideFaults(); err != nil {
		t.Fatal(err)
	}
	if row, err := s.Get(newID); err != nil || row.DrainState != DrainFailed || row.QualificationHold == "" {
		t.Fatalf("a file with holes is not set aside: %+v %v", row, err)
	}
}

func TestFrontIsRefused(t *testing.T) {
	s := NewSpoolStore(openTestDB(t))
	id, _ := s.Insert("clip.mov", "/spool/clip")
	if err := s.AnnounceFront(id, "/spool/other", "front"); !errors.Is(err, ErrMirrorConflict) {
		t.Fatalf("another local copy: %v", err)
	}
	if _, err := s.DeleteActiveByPath("clip.mov"); err != nil {
		t.Fatal(err)
	}
	if err := s.AnnounceFront(id, "/spool/clip", "front"); !errors.Is(err, ErrMirrorConflict) {
		t.Fatalf("a save that is gone: %v", err)
	}
	if left, err := s.Fronts(); err != nil || len(left) != 0 {
		t.Fatalf("left over: %+v %v", left, err)
	}
}

func TestFrontNotNeeded(t *testing.T) {
	s := NewSpoolStore(openTestDB(t))
	id, _ := s.Insert("clip.mov", "/spool/clip")
	if err := s.AnnounceFront(id, "/spool/clip", "front"); err != nil {
		t.Fatal(err)
	}
	if err := s.FrontNotNeeded("/spool/clip", nil); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAsideFaults(); err != nil {
		t.Fatal(err)
	}
	if row, err := s.Get(id); err != nil || row.DrainState != DrainWriting || row.PunchedEnd != 0 {
		t.Fatalf("a save with all its bytes: %+v %v", row, err)
	}
}

func TestFrontsWithoutSave(t *testing.T) {
	s := NewSpoolStore(openTestDB(t))
	id, _ := s.Insert("clip.mov", "/spool/clip")
	if err := s.AnnounceFront(id, "/spool/clip", "front"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeleteActiveByPath("clip.mov"); err != nil {
		t.Fatal(err)
	}
	if left, err := s.FrontsWithoutSave(); err != nil || len(left) != 1 || left[0].Stage != "front" {
		t.Fatalf("the front of a deleted save: %+v %v", left, err)
	}
	// The database came from another Mac: its fronts are that Mac's.
	if _, err := s.HoldRowsCopiedFromOtherMac(); err != nil {
		t.Fatal(err)
	}
	if left, err := s.Fronts(); err != nil || len(left) != 0 {
		t.Fatalf("this Mac would remove the other Mac's file: %+v %v", left, err)
	}
}
