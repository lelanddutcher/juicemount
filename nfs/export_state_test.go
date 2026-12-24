package nfs

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"
)

// The export of a run that did not stop is used again in the same boot, for the
// same volume, and only while the mount table shows it.
func TestExportIsKeptOnlyWhileItsMountIsThere(t *testing.T) {
	dir := t.TempDir()
	testBootID.Store(&[16]byte{1})
	t.Cleanup(func() { testBootID.Store(nil) })
	there := exportRun{name: "zpool", volume: ExportVolume("redis://u:secret@nas:6379/1"), mounted: func(string) bool { return true }}
	first, kept, died := loadOrMintExport(dir, there, rand.Reader)
	if kept || died || first.validate() != nil {
		t.Fatalf("first start: kept=%v died=%v err=%v", kept, died, first.validate())
	}
	asked := ""
	there.mounted = func(path string) bool { asked = path; return true }
	again, kept, died := loadOrMintExport(dir, there, rand.Reader)
	if !kept || !died || again.generation != first.generation || asked != first.path() {
		t.Fatalf("a start after a crash: kept=%v died=%v, asked for %q of %q", kept, died, asked, first.path())
	}
	for what, change := range map[string]func(*exportRun){
		"another volume name":             func(r *exportRun) { r.name = "other" },
		"the same name on another server": func(r *exportRun) { r.volume = ExportVolume("redis://u:secret@other:6379/1") },
		"a mount that is gone":            func(r *exportRun) { r.mounted = func(string) bool { return false } },
		"a mount that nobody looked for":  func(r *exportRun) { r.mounted = nil },
	} {
		dir := t.TempDir()
		before, _, _ := loadOrMintExport(dir, there, rand.Reader)
		run := there
		change(&run)
		if after, kept, _ := loadOrMintExport(dir, run, rand.Reader); kept || after.generation == before.generation || after.validate() != nil {
			t.Errorf("%s got the export of the run before", what)
		}
	}
	testBootID.Store(&[16]byte{2})
	if third, kept, died := loadOrMintExport(dir, there, rand.Reader); kept || died || third.generation == first.generation {
		t.Fatal("a start of the machine kept the export")
	}
	// A file that is not ours is not an export.
	if err := os.WriteFile(filepath.Join(dir, exportStateName), []byte(`{"generation":"zz"`), 0o600); err != nil {
		t.Fatal(err)
	}
	if last, kept, _ := loadOrMintExport(dir, there, rand.Reader); kept || last.validate() != nil {
		t.Fatal("a damaged file gave an export")
	}
}

// Another password is the same volume, another database is not.
func TestExportVolume(t *testing.T) {
	a := ExportVolume("redis://u:one@nas:6379/1")
	if a == "" || a != ExportVolume("redis://u:two@nas:6379/1") || a == ExportVolume("redis://u:one@nas:6379/2") {
		t.Fatal("the volume is not named by its address")
	}
}
