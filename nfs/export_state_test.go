package nfs

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"
)

// The export of a run that did not stop is used again in the same boot, and
// never after a start of the machine or under another volume name.
func TestExportIsKeptOverACrashOnly(t *testing.T) {
	dir := t.TempDir()
	testBootID.Store(&[16]byte{1})
	t.Cleanup(func() { testBootID.Store(nil) })
	first, kept := loadOrMintExport(dir, "zpool", rand.Reader)
	if kept || first.validate() != nil {
		t.Fatalf("first start: kept=%v err=%v", kept, first.validate())
	}
	again, kept := loadOrMintExport(dir, "zpool", rand.Reader)
	if !kept || again.generation != first.generation {
		t.Fatal("a start after a crash got another export")
	}
	if other, kept := loadOrMintExport(dir, "other", rand.Reader); kept || other.generation == first.generation {
		t.Fatal("another volume name got the same export")
	}
	second, _ := loadOrMintExport(dir, "zpool", rand.Reader)
	testBootID.Store(&[16]byte{2})
	if third, kept := loadOrMintExport(dir, "zpool", rand.Reader); kept || third.generation == second.generation {
		t.Fatal("a start of the machine kept the export")
	}
	// An orderly stop removes the file (endExport); the next start is new.
	fourth, _ := loadOrMintExport(dir, "zpool", rand.Reader)
	if err := os.Remove(filepath.Join(dir, exportStateName)); err != nil {
		t.Fatal(err)
	}
	if fifth, kept := loadOrMintExport(dir, "zpool", rand.Reader); kept || fifth.generation == fourth.generation {
		t.Fatal("a start after an orderly stop kept the export")
	}
	// A file that is not ours is not an export.
	if err := os.WriteFile(filepath.Join(dir, exportStateName), []byte(`{"generation":"zz"`), 0o600); err != nil {
		t.Fatal(err)
	}
	if sixth, kept := loadOrMintExport(dir, "zpool", rand.Reader); kept || sixth.validate() != nil {
		t.Fatal("a damaged file gave an export")
	}
}
