package nfs

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"

	"github.com/lelanddutcher/juicemount/metadata"
)

// listFolder puts a folder of the volume in the mirror.
func listFolder(t *testing.T, jfs *juiceFS, root, name string) {
	t.Helper()
	fi, err := os.Stat(filepath.Join(root, name))
	if err != nil {
		t.Fatal(err)
	}
	if err := jfs.handler.store.Insert(metadata.MakeEntry(name, true, 0, fi.ModTime(), statInode(fi))); err != nil {
		t.Fatal(err)
	}
}

// swapFolder is a teammate who renames the folder at p and puts another one there,
// with a file of the same name in it, at the same depth.
func swapFolder(t *testing.T, p, dest string, theirs []byte, date time.Time) {
	t.Helper()
	if err := os.Rename(p, p+" old"); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dest, theirs, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(dest, date, date); err != nil {
		t.Fatal(err)
	}
}

// A teammate gave the folder another name and made a new one under the old name.
// The mirror does not know it yet. The file in the new folder is theirs, whenever
// it happens and whatever its length and date are, and our save is not lost.
func TestSwappedFolderKeepsTheTeammatesFile(t *testing.T) {
	const name = "film/cut/edit.prproj"
	first, ours, theirs := patternedPayload(900, 1), patternedPayload(900, 2), patternedPayload(900, 7)
	for _, which := range []string{"film/cut", "film"} {
		for _, listed := range []bool{true, false} {
			for _, way := range []string{"by rename", "in place"} {
				for _, when := range []string{"before the upload", "after the look"} {
					t.Run(fmt.Sprintf("%s swapped, listed %v, %s, %s", which, listed, way, when), func(t *testing.T) {
						jfs, spool, d, root, _ := startStaleVolume(t)
						dest, folder := filepath.Join(root, name), filepath.Join(root, which)
						if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
							t.Fatal(err)
						}
						if listed {
							listFolder(t, jfs, root, "film")
							listFolder(t, jfs, root, "film/cut")
						}
						putListed(t, jfs, dest, name, first)
						fi, err := os.Stat(dest)
						if err != nil {
							t.Fatal(err)
						}
						swapped := false
						swap := func() {
							if !swapped {
								swapped = true
								swapFolder(t, folder, dest, theirs, fi.ModTime())
							}
						}
						if way == "by rename" {
							simulateNFSCreateThenWrite(t, jfs, name+".tmp", ours, 1<<20)
							if err := jfs.Rename(name+".tmp", name); err != nil {
								t.Fatal(err)
							}
							spool.sweepOnce(0)
						} else {
							writeSpoolEntry(t, spool, name, ours)
						}
						switch {
						case when == "before the upload":
							swap()
						case way == "by rename":
							replace := drainRenameReplace
							drainRenameReplace = func(from, to string) error { swap(); return replace(from, to) }
							defer func() { drainRenameReplace = replace }()
						default:
							drainCheckedHook = func(string) { swap() }
							defer func() { drainCheckedHook = nil }()
						}
						for range 3 {
							drainAllForTest(t, d)
						}
						if !swapped {
							t.Fatal("precondition: the folder was not swapped")
						}
						if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, theirs) {
							t.Errorf("the teammate's file was written over, %v", err)
						}
						var old, copies int
						_ = filepath.WalkDir(root, func(p string, e os.DirEntry, err error) error {
							if err != nil || e.IsDir() {
								return err
							}
							body, err := os.ReadFile(p)
							switch {
							case err != nil:
								t.Error(err)
							case bytes.Equal(body, ours):
								copies++
							case bytes.Equal(body, first):
								old++
							}
							return nil
						})
						if copies == 0 {
							t.Error("our save is nowhere on the volume")
						}
						if when != "before the upload" {
							return
						}
						if !listed { // nobody knows the folder's number: the save goes beside theirs
							if old != 1 {
								t.Errorf("the file in the renamed folder is there %d times", old)
							}
							return
						}
						// The save is of the file in the renamed folder, and replaces that one.
						renamed := filepath.Join(folder+" old", strings.TrimPrefix(dest, folder))
						if got, err := os.ReadFile(renamed); err != nil || !bytes.Equal(got, ours) || copies != 1 {
							t.Errorf("our save is there %d times, and not at its place in the renamed folder (%v)", copies, err)
						}
					})
				}
			}
		}
	}
}

// The same without a mount: the look and the rename use the folder that was
// resolved once.
func TestSwappedFolderKeepsTheTeammatesFileDirect(t *testing.T) {
	t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
	for _, when := range []string{"before the upload", "after the look", "between the two ends of a rename"} {
		t.Run(when, func(t *testing.T) {
			f := newPubDirectFixture(t, "")
			body := func(n byte) []byte { return patternedPayload(900, n) }
			at := time.Unix(3000, 0).UnixNano()
			put := func(folder uint64, name string, data []byte) wire.Attr {
				a := f.cl.add(folder, name, wire.Attr{Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
					Nlink: 1, Size: uint64(len(data)), Mtime: at, Ctime: at})
				f.cl.data[a.Inode] = data
				return a
			}
			f.cl.mu.Lock()
			a := put(60, "edit.prproj", body(1))
			f.cl.mu.Unlock()
			if err := f.h.store.Insert(metadata.MakeEntry("w/edit.prproj", false, 900, time.Unix(3000, 0), a.Inode)); err != nil {
				t.Fatal(err)
			}
			f.createSpooledFile(t, "w/edit.tmp", body(2), 0o644)
			if err := (&juiceFS{handler: f.h}).Rename("w/edit.tmp", "w/edit.prproj"); err != nil {
				t.Fatal(err)
			}
			looks, swapped := 0, false
			swapLocked := func() {
				swapped = true
				f.cl.attrs[61] = wire.Attr{Inode: 61, Type: 2, Mode: 0o755, Nlink: 2}
				f.cl.children[61] = map[string]uint64{}
				f.cl.children[1]["w old"], f.cl.children[1]["w"] = 60, 61
				put(61, "edit.prproj", body(7))
			}
			f.cl.mu.Lock()
			if when == "before the upload" {
				swapLocked()
			}
			f.cl.lookupHook = func(parent uint64, name string) (wire.Attr, error) {
				f.cl.mu.Lock()
				defer f.cl.mu.Unlock()
				ino, ok := f.cl.children[parent][name]
				if !ok {
					return wire.Attr{}, syscall.ENOENT
				}
				a := f.cl.attrs[ino]
				if name == "edit.prproj" && !swapped {
					if looks++; looks == 2 && when == "after the look" { // the first one is the decision
						swapLocked()
					}
				} else if name == "w" && looks == 2 && !swapped {
					swapLocked()
				}
				return a, nil
			}
			f.cl.mu.Unlock()
			for range 3 {
				drainAllForTest(t, f.drainer)
			}
			f.cl.mu.Lock()
			if !swapped && looks >= 2 && when == "between the two ends of a rename" {
				swapLocked() // nothing asked for the folder again: there is no such moment
			}
			f.cl.mu.Unlock()
			if !swapped {
				t.Fatalf("precondition: the folder was not swapped, %d looks", looks)
			}
			if got, _ := f.cl.fileBytes("w/edit.prproj"); !bytes.Equal(got, body(7)) {
				t.Error("the teammate's file was written over")
			}
			found := 0
			for _, dir := range []string{"w", "w old"} {
				for _, name := range f.cl.listNames(dir) {
					if got, _ := f.cl.fileBytes(dir + "/" + name); bytes.Equal(got, body(2)) && !strings.Contains(name, streamTempPrefix) {
						found++
					}
				}
			}
			if found == 0 {
				t.Errorf("our save is nowhere on the volume: %q, %q", f.cl.listNames("w"), f.cl.listNames("w old"))
			}
		})
	}
}
