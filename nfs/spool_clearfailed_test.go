package nfs

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/metadata"
)

// discardAll is a person who agrees to the list as it is.
func discardAll(s *SpoolStore) (int, error) {
	saves, err := s.FailedSaves()
	if err != nil {
		return 0, err
	}
	n, _, err := s.DiscardFailed(FailedListID(saves))
	return n, err
}

func plainSpool(t *testing.T) *SpoolStore {
	t.Helper()
	db := openTestDB(t, filepath.Join(t.TempDir(), "m.db"))
	if err := metadata.InitSpoolSchema(db); err != nil {
		t.Fatal(err)
	}
	spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(db))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(spool.Stop)
	return spool
}

func finishedSave(t *testing.T, s *SpoolStore, name string, body []byte) *metadata.SpoolRow {
	t.Helper()
	e, err := s.OpenWrite(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.WriteAt(body, 0); err != nil {
		t.Fatal(err)
	}
	e.ReleaseHandle()
	s.sweepOnce(0)
	row, err := s.meta.Get(e.ID())
	if err != nil || row.DrainState != metadata.DrainReady {
		t.Fatalf("%s is not finished: %+v %v", name, row, err)
	}
	return row
}

// Nothing is deleted without the list that the person saw. A save that failed
// after the list was shown makes it another list.
func TestDiscardDeletesOnlyTheListThatWasShown(t *testing.T) {
	s := plainSpool(t)
	keep := finishedSave(t, s, "keep.bin", deterministicPayload(2, 2048))
	first := finishedSave(t, s, "first.bin", deterministicPayload(3, 4096))
	fail := func(r *metadata.SpoolRow) {
		if ok, err := s.meta.MarkFailed(r.ID, "link down"); err != nil || !ok {
			t.Fatalf("fail: %v %v", ok, err)
		}
	}
	fail(first)
	shown, err := s.FailedSaves()
	if err != nil || len(shown) != 1 || shown[0].Path != "first.bin" || shown[0].Size != 4096 || shown[0].LastError == "" {
		t.Fatalf("list = %+v, %v", shown, err)
	}
	second := finishedSave(t, s, "second.bin", deterministicPayload(4, 1024))
	fail(second)
	for _, seen := range []string{"", FailedListID(shown), "0123"} {
		if n, _, err := s.DiscardFailed(seen); n != 0 || !errors.Is(err, ErrFailedListChanged) {
			t.Fatalf("with list %q: deleted %d, %v", seen, n, err)
		}
	}
	// The same save with other bytes is another list too.
	shown, _ = s.FailedSaves()
	if err := os.WriteFile(second.SpoolFile, []byte("longer than before? no, but new"), 0o600); err != nil {
		t.Fatal(err)
	}
	if n, _, err := s.DiscardFailed(FailedListID(shown)); n != 0 || !errors.Is(err, ErrFailedListChanged) {
		t.Fatalf("with changed bytes: deleted %d, %v", n, err)
	}
	if n, err := discardAll(s); n != 2 || err != nil {
		t.Fatalf("deleted %d, %v", n, err)
	}
	for _, r := range []*metadata.SpoolRow{first, second} {
		if _, err := os.Stat(r.SpoolFile); !os.IsNotExist(err) {
			t.Fatalf("%s is still there: %v", r.NFSPath, err)
		}
	}
	if _, err := os.Stat(keep.SpoolFile); err != nil {
		t.Fatalf("a waiting save was deleted: %v", err)
	}
	if n, err := discardAll(s); n != 0 || err != nil {
		t.Fatalf("again: %d, %v", n, err)
	}
}

// Each kind of failed save says what is left of it, and only what can be the
// one copy of a save is offered to be moved.
func TestFailedSavesSayWhatIsLeft(t *testing.T) {
	s := plainSpool(t)
	body := deterministicPayload(5, 1<<20)
	mark := func(name, reason string) *metadata.SpoolRow {
		r := finishedSave(t, s, name, body)
		if _, err := s.meta.MarkFailed(r.ID, reason); err != nil {
			t.Fatal(err)
		}
		return r
	}
	mark("retry.mov", "link down")
	mark("conflict.mov", "published as conflict copy conflict (2).mov")
	mark(".juicemount/derivatives/a/b.jpg", DeclinedPrefix+"another producer")
	gone := mark("gone.mov", "link down")
	if err := os.Remove(gone.SpoolFile); err != nil {
		t.Fatal(err)
	}
	held := finishedSave(t, s, "held.mov", body)
	if err := s.meta.SetAside(held.ID, savedButUnproved); err != nil {
		t.Fatal(err)
	}
	holes := finishedSave(t, s, "holes.mov", body)
	if err := os.Truncate(holes.SpoolFile, 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(holes.SpoolFile, 1<<20); err != nil {
		t.Fatal(err)
	}
	if err := s.meta.SetAside(holes.ID, savedButUnproved); err != nil {
		t.Fatal(err)
	}
	// The checksum was wrong at the upload: the bytes are in quarantine/.
	bad := finishedSave(t, s, "bad.mov", body)
	if ok, err := s.meta.MarkDraining(bad.ID); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := s.QuarantineDrain(bad.ID, bad.NFSPath, bad.SpoolFile, bad.Size, "sha mismatch"); err != nil {
		t.Fatal(err)
	}
	unknown := filepath.Join(s.root, SpoolFilesSubdir, "unknown-file")
	if err := os.WriteFile(unknown, []byte("whose?"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.recordAside(asideFile(unknown, unknown, "", "no record")); err != nil {
		t.Fatal(err)
	}
	want := map[string]FailedKind{"retry.mov": FailedRetry, "conflict.mov": FailedElsewhere,
		".juicemount/derivatives/a/b.jpg": FailedElsewhere, "gone.mov": FailedGone, "held.mov": FailedKept,
		"holes.mov": FailedKept, "bad.mov": FailedKept, "unknown-file": FailedNoName}
	saves, err := s.FailedSaves()
	if err != nil || len(saves) != len(want) {
		t.Fatalf("list = %+v, %v", saves, err)
	}
	for _, f := range saves {
		if f.Kind != want[f.Path] {
			t.Errorf("%s: kind %s, want %s", f.Path, f.Kind, want[f.Path])
		}
		if f.Kind == FailedKept && f.Size != 1<<20 {
			t.Errorf("%s: size %d", f.Path, f.Size)
		}
		if f.MaybeIncomplete != (f.Path == "holes.mov") {
			t.Errorf("%s: %d of %d bytes on the disk, may be incomplete = %v", f.Path, f.Allocated, f.Size, f.MaybeIncomplete)
		}
	}
	for _, e := range spoolStatus(t, s).Entries {
		if want[e.Path] == FailedKept && e.Size != 1<<20 {
			t.Errorf("the menu lists %s with %d bytes", e.Path, e.Size)
		}
	}
	// Discard takes the quarantined bytes too, and never a file without a name.
	if n, err := discardAll(s); n != len(want)-1 || err != nil {
		t.Fatalf("deleted %d, %v", n, err)
	}
	if left, _ := os.ReadDir(filepath.Join(s.root, "quarantine")); len(left) != 0 {
		t.Fatalf("quarantine still holds %v", left)
	}
	if got, err := os.ReadFile(unknown); err != nil || !bytes.Equal(got, []byte("whose?")) {
		t.Fatalf("the file without a name: %q %v", got, err)
	}
	if st := spoolStatus(t, s); st.FailedFiles != 1 || !strings.Contains(st.Entries[0].LastError, unknown) {
		t.Fatalf("status: %+v", st.Entries)
	}
}
