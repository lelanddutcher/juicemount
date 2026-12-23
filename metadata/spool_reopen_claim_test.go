package metadata

import "testing"

// An upload gave the name its finished file, but could not end. The application
// then writes into the same row: the finished file is no longer this save.
func TestReopenedRowForgetsThatItsFileIsComplete(t *testing.T) {
	s, spool := openStoreWithSpool(t)
	id := seedReadyRow(t, s, spool, "clip.mov", 4096) // its upload runs
	if err := spool.ClaimDrainBaseStaged(id, 77); err != nil {
		t.Fatal(err)
	}
	if ok, err := spool.RequeueUnadmittedDrain(DrainCommitItem{SpoolID: id, NFSPath: "clip.mov", SpoolFile: "/spool/files/clip.mov", Size: 4096}); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if base, _, err := spool.DrainBase(id); err != nil || !base.Staged {
		t.Fatalf("precondition: %+v, %v", base, err)
	}
	if ok, err := spool.ReopenReady(id); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if base, _, err := spool.DrainBase(id); err != nil || base.Kind != SpoolBaseClaimed || base.Ino != 77 || base.Staged {
		t.Errorf("the base is %+v, %v, want the claim of file 77 without the mark", base, err)
	}
}
