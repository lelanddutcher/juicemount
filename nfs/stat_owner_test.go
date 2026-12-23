package nfs

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/metrics"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// Every way to ask for a file's attributes reports the same owner and link
// count: the Mac user's, never the volume's. macOS refuses a "._" companion
// whose owner differs from its file's.
func TestEveryStatPathReportsTheSameOwner(t *testing.T) {
	root := "/etc" // files of another user, unless the tests run as root
	names := []string{"passwd", "ssl"}
	if os.Getuid() == 0 {
		root = t.TempDir()
		names = []string{"clip.mov", "._clip.mov", "day1"}
		for _, n := range names[:2] {
			if err := os.WriteFile(filepath.Join(root, n), []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Mkdir(filepath.Join(root, "day1"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(filepath.Join(root, "clip.mov"), filepath.Join(root, "second-link")); err != nil {
			t.Fatal(err)
		}
		for _, n := range names {
			if err := os.Chown(filepath.Join(root, n), 4242, 4243); err != nil {
				t.Skip("cannot make a file of another user:", err)
			}
		}
	}
	type owner struct{ uid, gid, nlink uint32 }
	want := owner{uint32(os.Getuid()), uint32(os.Getgid()), 1}
	for _, name := range names {
		fi, err := os.Lstat(filepath.Join(root, name))
		if err != nil {
			t.Skip("no fixture:", err)
		}
		if got := nfslib.ToFileAttribute(fi, name); got.UID == want.uid {
			t.Skipf("%s is not a file of another user", name)
		}
		fresh := func() *juiceFS {
			h := NewHandler(newMetaPathStore(t), root)
			t.Cleanup(func() { h.StopHandler() })
			return &juiceFS{handler: h}
		}
		check := func(how string, fi os.FileInfo, err error) {
			t.Helper()
			if err != nil {
				t.Errorf("%s: %s: %v", name, how, err)
				return
			}
			a := nfslib.ToFileAttribute(fi, name)
			if got := (owner{a.UID, a.GID, a.Nlink}); got != want {
				t.Errorf("%s: %s reports %+v, want %+v", name, how, got, want)
			}
		}

		fs := fresh()
		got, err := fs.Stat(name)
		check("stat of a name the mirror does not hold", got, err)
		fs = fresh()
		got, err = fs.Lstat(name)
		check("lstat of a name the mirror does not hold", got, err)
		fs = fresh()
		fs.handler.writeSizes[name] = 1 << 40
		got, err = fs.Stat(name)
		check("stat of a file being written", got, err)
		if err == nil && got.Size() != 1<<40 {
			t.Errorf("%s: a file being written has size %d", name, got.Size())
		}

		fs = fresh()
		if err := fs.handler.store.Insert(entryOf(name, fi)); err != nil {
			t.Fatal(err)
		}
		got, err = fs.Stat(name)
		check("stat of a mirrored name", got, err)
		got, err = fs.Lstat(name)
		check("lstat of a mirrored name", got, err)
		if row := fs.handler.store.LookupByPath(name); !row.IsDir {
			f, err := fs.Open(name)
			if err != nil {
				t.Fatal(err)
			}
			check("read reply", f.(interface{ CachedInfo() os.FileInfo }).CachedInfo(), nil)
			_ = f.Close()
		}
		fs = fresh()
		entries, err := os.ReadDir(root)
		if err != nil {
			t.Fatal(err)
		}
		listed := func(how string, infos []os.FileInfo) {
			t.Helper()
			for _, fi := range infos {
				if fi.Name() == name {
					check(how, fi, nil)
					return
				}
			}
			t.Errorf("%s: the %s does not show it", name, how)
		}
		listed("listing of the volume", fs.coldDirListing(metrics.FUSESrcForeground, ".", entries, nfsLstatGate).infos)
		if err := fs.handler.store.Insert(entryOf(name, fi)); err != nil {
			t.Fatal(err)
		}
		infos, err := fs.ReadDir("")
		if err != nil {
			t.Fatal(err)
		}
		listed("listing of the mirror", infos)
	}
}
