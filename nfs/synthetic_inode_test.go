package nfs

import (
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A file saved in the last session still uploads when the next one starts.
func TestNewFilesDoNotHideTheLastSessionsUploads(t *testing.T) {
	forceLinkClass(t, netprofile.ClassFast)
	jfs, root, spool, _ := newSymlinkSpoolTestFS(t)
	save := func(fs *juiceFS, name string) {
		t.Helper()
		f, err := fs.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte(name)); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for i, d := range []string{"day1", "day2"} {
		if err := os.Mkdir(filepath.Join(root, d), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := jfs.handler.store.Insert(metadata.MakeEntry(d, true, 0, time.Now(), uint64(100+i))); err != nil {
			t.Fatal(err)
		}
	}
	names := []string{"a.mov", "b.mov", "c.mov"}
	for _, n := range names {
		save(jfs, path.Join("day1", n))
	}
	next, _ := reopenRecoveryFixture(t, jfs, spool, root)
	for _, n := range names {
		save(next, path.Join("day2", n))
	}
	infos, err := next.ReadDir("day1")
	if err != nil || len(infos) != len(names) {
		t.Errorf("day1 lists %d files (%v), want the %d of the last session", len(infos), err, len(names))
	}
}
