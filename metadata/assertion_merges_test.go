package metadata

import (
	"bytes"
	"reflect"
	"testing"
	"time"
)

func TestAssertionMergeStoreLifecycle(t *testing.T) {
	s, spool := openStoreWithSpool(t)
	rowID := seedReadyRow(t, s, spool, "Project_Foo/clip.mov.logger.json", 120)

	got, err := spool.AssertionMerge(rowID)
	if err != nil || got != nil {
		t.Fatalf("empty merge = %+v, %v", got, err)
	}

	op1 := AssertionMergeOp{
		AssetKey: "xxh3:abc", MediaFilename: "clip.mov",
		Namespace: "rating", Key: "value", ValueJSON: "3",
		AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:40:00Z",
	}
	op2 := AssertionMergeOp{
		AssetKey: "xxh3:abc", MediaFilename: "clip.mov",
		Namespace: "pick", Key: "value", ValueJSON: "true",
		AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:41:00Z",
	}
	op3 := AssertionMergeOp{
		AssetKey: "xxh3:abc", MediaFilename: "clip.mov",
		Namespace: "rating", Key: "value", ValueJSON: "5",
		AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:42:00Z",
	}
	// Equal-timestamp op must keep the earlier value (matching farm.EditAssertionSidecar).
	op3Tie := AssertionMergeOp{
		AssetKey: "xxh3:abc", MediaFilename: "clip.mov",
		Namespace: "rating", Key: "value", ValueJSON: "1",
		AssertedBy: "mac-b", AssertedAt: "2026-06-27T18:42:00Z",
	}
	wantHash := []byte("0123456789abcdef0123456789abcdef")
	if err := spool.PutAssertionMerge(rowID, []AssertionMergeOp{op1, op2, op3, op3Tie}, 0, wantHash); err != nil {
		t.Fatal(err)
	}
	got, err = spool.AssertionMerge(rowID)
	if err != nil || got == nil {
		t.Fatalf("AssertionMerge = %+v, %v", got, err)
	}
	wantOps := []AssertionMergeOp{op3, op2}
	if got.Attempts != 0 || !reflect.DeepEqual(got.Ops, wantOps) || !bytes.Equal(got.ExpectedSHA256, wantHash) {
		t.Fatalf("coalesced = %+v, want attempts=0 ops=%+v hash=%x", got, wantOps, wantHash)
	}

	n, err := spool.BumpAssertionMergeAttempts(rowID)
	if err != nil || n != 1 {
		t.Fatalf("BumpAssertionMergeAttempts = %d, %v", n, err)
	}

	// seedReadyRow already marked rowID draining. ReplaceForAssertionMerge atomically
	// swaps to a new ready row with attempts incremented and new base recorded.
	cur, err := spool.Get(rowID)
	if err != nil {
		t.Fatal(err)
	}
	newBase := SpoolBase{Kind: SpoolBaseReplace, Ino: 42, MtimeNs: 1000, CtimeNs: 2000, Len: 99}
	newID, ok, err := spool.ReplaceForAssertionMerge(rowID, cur.NFSPath, cur.SpoolFile, cur.SpoolFile+".merged", 150, []byte("sha"), newBase, 7)
	if err != nil || !ok || newID == 0 || newID == rowID {
		t.Fatalf("ReplaceForAssertionMerge = %d, %v, %v", newID, ok, err)
	}
	if old, err := spool.AssertionMerge(rowID); err != nil || old != nil {
		t.Fatalf("old row still has merge: %+v, %v", old, err)
	}
	got, err = spool.AssertionMerge(newID)
	if err != nil || got == nil || got.Attempts != 2 || !reflect.DeepEqual(got.Ops, wantOps) || !bytes.Equal(got.ExpectedSHA256, []byte("sha")) {
		t.Fatalf("new row merge = %+v, %v", got, err)
	}
	base, epoch, err := spool.DrainBase(newID)
	if err != nil || base.Kind != SpoolBaseReplace || base.Ino != 42 || base.CtimeNs != 2000 || epoch != 7 {
		t.Fatalf("new row base = %+v epoch=%d err=%v", base, epoch, err)
	}

	// Folder rename preserves assertion merge; renaming the sidecar itself drops it.
	if _, err := spool.MigrateActivePaths("Project_Foo", "Project_Bar"); err != nil {
		t.Fatal(err)
	}
	if got, err := spool.AssertionMerge(newID); err != nil || got == nil {
		t.Fatalf("folder rename dropped assertion merge: %+v, %v", got, err)
	}
	if _, err := spool.MigrateActivePaths("Project_Bar/clip.mov.logger.json", "Project_Bar/renamed.json"); err != nil {
		t.Fatal(err)
	}
	if got, err := spool.AssertionMerge(newID); err != nil || got != nil {
		t.Fatalf("file rename kept assertion merge: %+v, %v", got, err)
	}

	// DeleteSupersededAssertion deletes draining row + merge cleanly.
	row2 := seedReadyRow(t, s, spool, "Project_Foo/clip2.mov.logger.json", 50)
	if err := spool.PutAssertionMerge(row2, []AssertionMergeOp{op1}, 0, wantHash); err != nil {
		t.Fatal(err)
	}
	r2, err := spool.Get(row2)
	if err != nil {
		t.Fatal(err)
	}
	if del, err := spool.DeleteSupersededAssertion(row2, r2.NFSPath, r2.SpoolFile); err != nil || !del {
		t.Fatalf("DeleteSupersededAssertion = %v, %v", del, err)
	}
	if got, err := spool.AssertionMerge(row2); err != nil || got != nil {
		t.Fatalf("superseded row still has merge: %+v, %v", got, err)
	}

	// ReopenReady and TakeBackDraining must atomically clear spool_assertion_merges.
	row3, err := spool.Insert("Project_Foo/clip3.mov.logger.json", "/spool/files/spool3")
	if err != nil {
		t.Fatal(err)
	}
	if err := spool.MarkReady(row3, 64, wantHash); err != nil {
		t.Fatal(err)
	}
	if err := spool.PutAssertionMerge(row3, []AssertionMergeOp{op1}, 0, wantHash); err != nil {
		t.Fatal(err)
	}
	if reopened, err := spool.ReopenReady(row3); err != nil || !reopened {
		t.Fatalf("ReopenReady = %v, %v", reopened, err)
	}
	if got, err := spool.AssertionMerge(row3); err != nil || got != nil {
		t.Fatalf("ReopenReady kept assertion merge: %+v, %v", got, err)
	}

	row4 := seedReadyRow(t, s, spool, "Project_Foo/clip4.mov.logger.json", 64)
	if err := spool.PutAssertionMerge(row4, []AssertionMergeOp{op1}, 0, wantHash); err != nil {
		t.Fatal(err)
	}
	newTakeBackID, err := spool.TakeBackDraining(row4)
	if err != nil || newTakeBackID == 0 {
		t.Fatalf("TakeBackDraining = %d, %v", newTakeBackID, err)
	}
	if got, err := spool.AssertionMerge(row4); err != nil || got != nil {
		t.Fatalf("TakeBackDraining kept old assertion merge: %+v, %v", got, err)
	}
	if got, err := spool.AssertionMerge(newTakeBackID); err != nil || got != nil {
		t.Fatalf("TakeBackDraining attached assertion merge to new row: %+v, %v", got, err)
	}

	if _, err := spool.DeleteDone(time.Now()); err != nil {
		t.Fatal(err)
	}
}
