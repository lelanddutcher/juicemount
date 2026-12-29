package metadata

import (
	"testing"
	"time"
)

// OwnNameChange updates negative upper-bound ctime_ns rows in hidden_holds
// without clobbering positive exact ctime_ns values.
func TestOwnNameChangePreservesExactCtimeInHiddenHolds(t *testing.T) {
	s := NewSpoolStore(openTestDB(t))
	exact := int64(1700000000_123456789)
	olderBound := -int64(1700000000_000000000)
	now := time.Now().UnixNano()

	recs := []HiddenHold{
		{
			Hidden: ".nfs.exact", Name: "exact",
			File: SpoolBase{Kind: SpoolBaseReplace, Ino: 42, MtimeNs: exact, CtimeNs: exact, Len: 100},
		},
		{
			Hidden: ".nfs.bound", Name: "bound",
			File: SpoolBase{Kind: SpoolBaseReplace, Ino: 42, MtimeNs: exact, CtimeNs: olderBound, Len: 100},
		},
	}
	for _, r := range recs {
		if err := s.PutHiddenHold(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.OwnNameChange(42, now); err != nil {
		t.Fatal(err)
	}
	list, err := s.HiddenHolds()
	if err != nil {
		t.Fatal(err)
	}
	byHidden := map[string]HiddenHold{}
	for _, r := range list {
		byHidden[r.Hidden] = r
	}
	if got := byHidden[".nfs.exact"].File.CtimeNs; got != exact {
		t.Errorf("exact ctime_ns was clobbered: got %d, want %d", got, exact)
	}
	if got := byHidden[".nfs.bound"].File.CtimeNs; got != -now {
		t.Errorf("negative bound ctime_ns was not advanced: got %d, want %d", got, -now)
	}
}
