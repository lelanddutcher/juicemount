package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

// wentBeside returns the conflict of a save that could not have name.
func wentBeside(t *testing.T, spool *SpoolStore, name string) metadata.FileConflict {
	t.Helper()
	list, err := spool.Meta().ListFileConflicts(10)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range list {
		if c.Path == name {
			return c
		}
	}
	t.Fatalf("no conflict copy was made for %q: %+v", name, list)
	return metadata.FileConflict{}
}

// comparingJuiceFS stands for a juicefs with patch 0048 on a plain folder: its
// rename compares the file at the new name with what the app said before.
type comparingJuiceFS struct {
	want map[uint64][]uint64
	told int
	fail error // the answer to the next message
	// change is a teammate's, after the look and before the rename.
	change func(over metadata.FileNow)
}

func startComparing(t *testing.T) *comparingJuiceFS {
	t.Helper()
	c := &comparingJuiceFS{want: map[uint64][]uint64{}}
	tellRename = func(_ *JuiceMountHandler, what byte, fields ...uint64) error {
		if err := c.fail; err != nil {
			c.fail = nil
			return err
		}
		c.told++
		if delete(c.want, fields[0]); what == renameExpectSet {
			c.want[fields[0]] = fields[1:]
		}
		return nil
	}
	betweenLookAndRename = func(over metadata.FileNow) {
		if change := c.change; change != nil {
			c.change = nil
			change(over)
		}
	}
	replace, mount := drainRenameReplace, mountRename
	compare := func(rename func(string, string) error) func(string, string) error {
		return func(from, to string) error {
			var src, dst unix.Stat_t
			if err := unix.Lstat(from, &src); errors.Is(err, unix.EACCES) {
				return rename(from, to) // the link is cut (offline_save_test.go), which answers in its own way
			} else if err != nil {
				return err
			}
			want, known := c.want[src.Ino]
			delete(c.want, src.Ino)
			if err := unix.Lstat(to, &dst); known && (err != nil || dst.Ino != want[0] || uint64(dst.Mtim.Nano()) != want[1] ||
				want[2] != 0 && uint64(dst.Ctim.Nano()) != want[2] || uint64(dst.Size) != want[3]) {
				return syscall.EBUSY
			}
			return rename(from, to)
		}
	}
	drainRenameReplace, mountRename = compare(replace), compare(mount)
	t.Cleanup(func() {
		tellRename, betweenLookAndRename = (*JuiceMountHandler).tellRename, nil
		drainRenameReplace, mountRename = replace, mount
	})
	return c
}

// twoEditors is this Mac with a document that a teammate has open too.
type twoEditors struct {
	t     *testing.T
	jfs   *juiceFS
	spool *SpoolStore
	d     *Drainer
	k     *staleKernel
	c     *comparingJuiceFS
	name  string
	dest  string
}

func startTwoEditors(t *testing.T, size int) *twoEditors {
	t.Helper()
	fixConflictClock(t)
	jfs, spool, d, root, k := startStaleVolume(t)
	spool.handler.Store(jfs.handler)
	e := &twoEditors{t: t, jfs: jfs, spool: spool, d: d, k: k, c: startComparing(t), name: "edit.prproj"}
	e.dest = filepath.Join(root, e.name)
	putListed(t, jfs, e.dest, e.name, patternedPayload(size, 1))
	return e
}

// save is what a program does: a new file, and a rename over the document.
func (e *twoEditors) save(body []byte) {
	e.t.Helper()
	simulateNFSCreateThenWrite(e.t, e.jfs, e.name+".tmp", body, 1<<20)
	if err := e.jfs.Rename(e.name+".tmp", e.name); err != nil {
		e.t.Fatal(err)
	}
	e.spool.sweepOnce(0)
}

func (e *twoEditors) drain() {
	e.t.Helper()
	e.spool.sweepOnce(0)
	drainAllForTest(e.t, e.d)
}

func (e *twoEditors) read(name string) []byte {
	e.t.Helper()
	f, err := e.jfs.Open(name)
	if err != nil {
		e.t.Fatalf("open %s: %v", name, err)
	}
	defer f.Close()
	info, err := e.jfs.Stat(name)
	if err != nil {
		e.t.Fatal(err)
	}
	body := make([]byte, info.Size())
	if n, err := f.ReadAt(body, 0); err != nil && err != io.EOF || n != len(body) {
		e.t.Fatalf("read %s: %d of %d bytes, %v", name, n, len(body), err)
	}
	return body
}

func (e *twoEditors) shown() (names []string) {
	e.t.Helper()
	infos, err := e.jfs.ReadDir(".")
	if err != nil {
		e.t.Fatal(err)
	}
	for _, i := range infos {
		names = append(names, i.Name())
	}
	return names
}

// ends: the server and this Mac show the same names and bytes, nothing waits and
// nothing counts as failed.
func (e *twoEditors) ends(at []byte, copies ...[]byte) {
	e.t.Helper()
	wantFiles(e.t, e.dest, at, copies...)
	if names := e.shown(); len(names) != 1+len(copies) {
		e.t.Errorf("this Mac shows %q, want the document and %d copies", names, len(copies))
	}
	info, err := e.jfs.Stat(e.name)
	if err != nil || info.Size() != int64(len(at)) {
		e.t.Errorf("this Mac shows %v (%v) at the name, want %d bytes", info, err, len(at))
	}
	if row := e.jfs.handler.store.LookupByPath(e.name); row == nil || row.Size != int64(len(at)) {
		e.t.Errorf("the row of the document: %+v", row)
	}
	rows, err := e.spool.Meta().ListAll()
	if err != nil {
		e.t.Fatal(err)
	}
	for _, r := range rows {
		if r.RetiredBy == 0 && r.DrainState != metadata.DrainDone {
			e.t.Errorf("row %d of %s is %s (%s)", r.ID, r.NFSPath, r.DrainState, r.LastError)
		}
	}
}

// A teammate's version that arrives between the last look and the rename stays,
// and this Mac's version is beside it, once.
func TestVersionBetweenTheLookAndTheRenameStays(t *testing.T) {
	const size = 2 << 20
	ours, theirs := patternedPayload(size, 2), patternedPayload(size, 7)
	changes := teammatesChanges(t, theirs)
	changes["none"] = nil
	changes["removed"] = func(dest string) { _ = os.Remove(dest) }
	ways := map[string]func(e *twoEditors, change func(metadata.FileNow)){
		"an upload": func(e *twoEditors, change func(metadata.FileNow)) {
			e.save(ours)
			e.c.change = change
			e.drain()
		},
		"the rename of an uploaded file": func(e *twoEditors, change func(metadata.FileNow)) {
			simulateNFSCreateThenWrite(e.t, e.jfs, e.name+".tmp", ours, 1<<20)
			e.spool.sweepOnce(0)
			e.drain()
			e.c.change = change
			if err := e.jfs.Rename(e.name+".tmp", e.name); err != nil {
				e.t.Fatal(err)
			}
		},
	}
	for way, run := range ways {
		for what, change := range changes {
			if way != "an upload" && what == "in place, the old date back" {
				continue // the file list has no change time, and the rest is as before
			}
			t.Run(way+", "+what, func(t *testing.T) {
				e := startTwoEditors(t, size)
				if change == nil {
					run(e, nil)
				} else {
					run(e, func(metadata.FileNow) { e.k.change(e.dest, change) })
				}
				if e.c.told == 0 || e.c.change != nil {
					t.Fatalf("the test did not reach the moment before the rename (%d messages)", e.c.told)
				}
				switch what {
				case "none", "removed":
					e.k.forget(e.dest)
					e.ends(ours)
				default:
					e.ends(theirs, ours)
					if got := e.read(path.Base(wentBeside(t, e.spool, e.name).Copy)); !bytes.Equal(got, ours) {
						t.Error("this Mac reads other bytes in its own copy")
					}
				}
			})
		}
	}
}

// juicefs did not confirm the message: nothing is renamed, and the save is not
// lost and not doubled.
func TestNoRenameWithoutTheAnswerToTheMessage(t *testing.T) {
	ours := patternedPayload(900, 2)
	e := startTwoEditors(t, 900)
	e.save(ours)
	e.c.fail = errControlLost
	renames := 0
	replace := drainRenameReplace
	drainRenameReplace = func(a, b string) error { renames++; return replace(a, b) }
	defer func() { drainRenameReplace = replace }()
	drainOnce(t, e.d)
	if renames != 0 {
		t.Fatalf("%d renames without an answer", renames)
	}
	time.Sleep(50 * time.Millisecond)
	e.drain()
	if renames != 1 {
		t.Fatalf("%d renames, want 1", renames)
	}
	e.ends(ours)
}

// A juicefs without the message: as before.
func TestRenameWithAnOldJuiceFS(t *testing.T) {
	e := startTwoEditors(t, 900)
	tellRename = func(*JuiceMountHandler, byte, ...uint64) error { return errControlUnsupported }
	e.save(patternedPayload(900, 2))
	e.drain()
	e.ends(patternedPayload(900, 2))
}

// The rename to the name, or to the conflict name, worked, and its answer did not
// arrive. The save does not become a second file.
func TestLostAnswerMakesNoSecondCopy(t *testing.T) {
	const size = 2 << 20
	ours, theirs := patternedPayload(size, 2), patternedPayload(size, 7)
	for _, conflict := range []bool{false, true} {
		e := startTwoEditors(t, size)
		e.save(ours)
		if conflict {
			e.c.change = func(metadata.FileNow) {
				e.k.change(e.dest, func(dest string) { swapFile(t, dest, theirs) })
			}
		}
		replace, fresh, lost := drainRenameReplace, drainRenameNoReplace, 0
		lose := func(rename func(string, string) error) func(string, string) error {
			return func(a, b string) error {
				if err := rename(a, b); err != nil {
					return err
				}
				lost++
				return syscall.EIO
			}
		}
		drainRenameReplace, drainRenameNoReplace = lose(replace), lose(fresh)
		drainOnce(t, e.d)
		drainRenameReplace, drainRenameNoReplace = replace, fresh
		if lost != 1 {
			t.Fatalf("%d answers lost, want 1", lost)
		}
		time.Sleep(50 * time.Millisecond)
		e.drain()
		if conflict {
			e.ends(theirs, ours)
		} else {
			e.ends(ours)
		}
	}
}

// The program that saved goes on with the file that it has open: its own bytes.
func TestOpenSaveFollowsToTheConflictCopy(t *testing.T) {
	ours, theirs := patternedPayload(900, 2), patternedPayload(700, 7)
	e := startTwoEditors(t, 900)
	e.save(ours)
	handle := e.jfs.handler.ToHandle(e.jfs, []string{e.name})
	e.k.change(e.dest, func(dest string) { swapFile(t, dest, theirs) })
	e.drain()
	e.ends(theirs, ours)
	fs, parts, err := e.jfs.handler.FromHandle(handle)
	if err != nil {
		t.Fatal(err)
	}
	f, err := fs.Open(fs.Join(parts...))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	got := make([]byte, len(ours))
	if n, err := f.ReadAt(got, 0); (err != nil && err != io.EOF) || n != len(got) || !bytes.Equal(got, ours) {
		t.Fatalf("the open file has %d bytes that are not the program's own, %v", n, err)
	}
	if got := e.read(e.name); !bytes.Equal(got, theirs) {
		t.Fatal("the name does not show the teammate's bytes")
	}
}

// The program did not read the teammate's version and saves again: that version
// stays, and there is one copy with the newest save. After somebody opened it, a
// save replaces it.
func TestSaveAgainAfterAConflict(t *testing.T) {
	const size = 2 << 20
	v2, v3, v4, v5 := patternedPayload(size, 2), patternedPayload(size, 3), patternedPayload(size+5, 4), patternedPayload(size, 5)
	theirs := patternedPayload(size, 7)
	conflict := func(t *testing.T) *twoEditors {
		e := startTwoEditors(t, size)
		e.save(v2)
		e.k.change(e.dest, func(dest string) { swapFile(t, dest, theirs) })
		e.drain()
		e.ends(theirs, v2)
		if row := e.jfs.handler.store.LookupByPath(e.name); row.LocalOnly || row.Inode != inodeOfPath(t, e.dest) {
			t.Errorf("the name has not the server's file: %+v", row)
		}
		status, err := BuildSpoolStatus(e.spool, e.d)
		if err != nil || status.Failed != 0 || status.FailedFiles != 0 || len(status.FileConflicts) != 1 || !status.FileConflicts[0].Unread {
			t.Errorf("the app reports %d failed, %d listed, %+v, %v", status.Failed, status.FailedFiles, status.FileConflicts, err)
		}
		return e
	}
	uploadedFirst := func(e *twoEditors, body []byte) {
		simulateNFSCreateThenWrite(e.t, e.jfs, e.name+".tmp", body, 1<<20)
		e.spool.sweepOnce(0)
		e.drain()
		if err := e.jfs.Rename(e.name+".tmp", e.name); err != nil {
			e.t.Fatal(err)
		}
	}
	for way, save := range map[string]func(e *twoEditors, body []byte){
		"saved at once":           func(e *twoEditors, body []byte) { e.save(body); e.drain() },
		"uploaded, then renamed":  uploadedFirst,
		"twice before the upload": func(e *twoEditors, body []byte) { e.save(v2[:100]); e.save(body); e.drain() },
	} {
		t.Run(way, func(t *testing.T) {
			e := conflict(t)
			save(e, v3)
			e.ends(theirs, v3)
			save(e, v4)
			e.ends(theirs, v4)
			e.read(e.name) // somebody opens the document
			save(e, v5)
			e.ends(v5, v4)
		})
	}
	// These write into the server's file at once. Its bytes are in no other file, so
	// somebody must have read them first.
	t.Run("cp over it, and a write inside it", func(t *testing.T) {
		e := conflict(t)
		for _, flag := range []int{os.O_RDWR, os.O_WRONLY | os.O_CREATE | os.O_TRUNC} {
			if f, err := e.jfs.OpenFile(e.name, flag, 0o644); !errors.Is(err, syscall.EROFS) {
				t.Fatalf("a write into a version that nobody read was not refused: %v, %v", f, err)
			}
		}
		e.ends(theirs, v2)
		e.read(e.name)
		simulateNFSCreateThenWrite(t, e.jfs, e.name, v3, 1<<20)
		e.drain()
		e.ends(v3, v2)
		f, err := e.jfs.OpenFile(e.name, os.O_RDWR, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.(io.WriterAt).WriteAt([]byte("written inside"), 100); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		e.drain()
		e.ends(slices.Concat(v3[:100], []byte("written inside"), v3[114:]), v2)
	})
	t.Run("a preview is not a look at the file", func(t *testing.T) {
		e := conflict(t)
		f, err := e.jfs.Open(e.name)
		if err != nil {
			t.Fatal(err)
		}
		for range 100 { // the same head again and again
			if _, err := f.ReadAt(make([]byte, size/4), 0); err != nil {
				t.Fatal(err)
			}
		}
		f.Close()
		save := uploadedFirst
		save(e, v3)
		e.ends(theirs, v3)
	})
	t.Run("after a restart", func(t *testing.T) {
		e := conflict(t)
		e.spool.conflicts = fileConflicts{}
		e.spool.conflicts.reload(e.spool.Meta())
		e.save(v3)
		e.drain()
		e.ends(theirs, v3)
	})
	t.Run("a teammate changed the copy", func(t *testing.T) {
		e := conflict(t)
		copied := filepath.Join(filepath.Dir(e.dest), wentBeside(t, e.spool, e.name).Copy)
		note := []byte("a teammate's note in the copy")
		e.k.change(copied, func(dest string) { overwrite(t, dest, note, false) })
		listAsFeed(t, e.jfs, copied, filepath.Base(copied))
		e.save(v3)
		e.drain()
		if got, _ := os.ReadFile(copied); !bytes.Equal(got, note) {
			t.Error("the teammate's change of the copy is lost")
		}
		if got, _ := os.ReadFile(e.dest); !bytes.Equal(got, theirs) {
			t.Error("the teammate's version is lost")
		}
		if got, _ := os.ReadFile(filepath.Join(filepath.Dir(e.dest), wentBeside(t, e.spool, e.name).Copy)); !bytes.Equal(got, v3) {
			t.Error("the new save is not beside it")
		}
	})
	t.Run("without a link", func(t *testing.T) {
		e := conflict(t)
		withOffline(t, func() { e.save(v3) })
		e.drain()
		e.ends(theirs, v3)
	})
	t.Run("the document got another name", func(t *testing.T) {
		e := conflict(t)
		if err := e.jfs.Rename(e.name, "moved.prproj"); err != nil {
			t.Fatal(err)
		}
		e.name, e.dest = "moved.prproj", filepath.Join(filepath.Dir(e.dest), "moved.prproj")
		e.save(v3)
		e.drain()
		if got, _ := os.ReadFile(e.dest); !bytes.Equal(got, theirs) {
			t.Error("the teammate's version is lost")
		}
	})
	t.Run("a program that moves the old version away and deletes it", func(t *testing.T) {
		e := conflict(t)
		simulateNFSCreateThenWrite(t, e.jfs, e.name+".tmp", v3, 1<<20)
		for _, err := range []error{e.jfs.Rename(e.name, e.name+".old"), e.jfs.Rename(e.name+".tmp", e.name), e.jfs.Remove(e.name + ".old")} {
			if err != nil {
				t.Fatal(err)
			}
		}
		e.drain()
		copied, _ := filepath.Glob(filepath.Join(filepath.Dir(e.dest), "edit (conflict teammate *).prproj"))
		if len(copied) != 1 {
			t.Fatalf("the teammate's version is at %q", copied)
		}
		if got, _ := os.ReadFile(copied[0]); !bytes.Equal(got, theirs) {
			t.Error("the teammate's version is lost")
		}
		if got, _ := os.ReadFile(e.dest); !bytes.Equal(got, v3) {
			t.Error("the name has not the new save")
		}
	})
	t.Run("the user moves the teammate's version and deletes it", func(t *testing.T) {
		e := conflict(t)
		for _, err := range []error{e.jfs.Rename(e.name, "trash.prproj"), e.jfs.Remove("trash.prproj")} {
			if err != nil {
				t.Fatal(err)
			}
		}
		if copied, _ := filepath.Glob(filepath.Join(filepath.Dir(e.dest), "*conflict teammate*")); len(copied) != 0 {
			t.Errorf("the deleted file is back: %q", copied)
		}
	})
	t.Run("the user deletes the own version that waits", func(t *testing.T) {
		e := conflict(t)
		e.save(v3)
		if err := e.jfs.Remove(e.name); err != nil {
			t.Fatal(err)
		}
		e.drain()
		if got, _ := os.ReadFile(e.dest); !bytes.Equal(got, theirs) {
			t.Error("the teammate's version, which nobody saw, is deleted")
		}
	})
	t.Run("the user deletes the teammate's version", func(t *testing.T) {
		e := conflict(t)
		if err := e.jfs.Remove(e.name); err != nil {
			t.Fatal(err)
		}
		if n := e.spool.conflicts.n.Load(); n != 0 {
			t.Errorf("%d conflicts are open", n)
		}
		e.save(v3)
		e.drain()
		if got, _ := os.ReadFile(e.dest); !bytes.Equal(got, v3) {
			t.Error("the save did not get the free name")
		}
	})
}

// A small file is read with one READ that is wider than the file. It is answered from
// this disk by another route than the others, and counts too.
func TestReadPastTheEndIsALook(t *testing.T) {
	x := newBoundCacheFixture(t)
	if _, n, err := readClip(x); n == 0 {
		t.Fatal(err)
	}
	if err := metadata.InitSpoolSchema(x.store.DB()); err != nil {
		t.Fatal(err)
	}
	rows := metadata.NewSpoolStore(x.store.DB())
	x.store.SetSpoolStore(rows)
	spool, err := NewSpoolStore(filepath.Join(t.TempDir(), "spool"), 0, rows)
	if err != nil {
		t.Fatal(err)
	}
	x.jfs.handler.SetSpool(spool, nil)
	f := openBoundCacheFile(t, x)
	if err := spool.Meta().NoteFileConflict(metadata.FileConflict{Path: f.name, Copy: "media/clip (conflict).mov", There: x.ino, Unseen: true}); err != nil {
		t.Fatal(err)
	}
	spool.conflicts.reload(spool.Meta())
	size := len(x.want)
	for _, c := range []struct {
		off  int
		open int64
	}{{size - 100, 1}, {0, 0}} {
		r, err := f.PrepareResidentRead(uint64(c.off), uint32(size+4096)) //nolint:gosec // a test's size
		if err != nil || r == nil || len(r.Data) != size-c.off {
			t.Fatalf("a READ from %d past the end took another route: %v, %v", c.off, r, err)
		}
		if n := spool.conflicts.n.Load(); n != c.open {
			t.Fatalf("after a READ of the last %d of %d bytes %d versions count as not read, want %d", size-c.off, size, n, c.open)
		}
	}
}

// A program moves the old version away, puts the new one at the name and deletes the
// old one. The teammate saved a moment before, and this Mac did not show it yet.
func TestSaveThatMovesTheOldVersionAway(t *testing.T) {
	const size = 5000
	mine, more, theirs := patternedPayload(size, 2), patternedPayload(size, 3), patternedPayload(size, 7)
	swap := func(e *twoEditors, body []byte, between func()) {
		e.t.Helper()
		simulateNFSCreateThenWrite(e.t, e.jfs, e.name+".tmp", body, 1<<20)
		between()
		for _, err := range []error{e.jfs.Rename(e.name, e.name+".old"), e.jfs.Rename(e.name+".tmp", e.name), e.jfs.Remove(e.name + ".old")} {
			if err != nil {
				e.t.Fatal(err)
			}
		}
	}
	folder := func(e *twoEditors) map[string][]byte {
		e.t.Helper()
		found := map[string][]byte{}
		entries, _ := os.ReadDir(filepath.Dir(e.dest))
		for _, f := range entries {
			if f.Type().IsRegular() && !strings.HasPrefix(f.Name(), "._.") {
				found[f.Name()], _ = os.ReadFile(filepath.Join(filepath.Dir(e.dest), f.Name()))
			}
		}
		return found
	}
	copied := filepath.Base(conflictCopyPath("edit.prproj", "teammate", time.Date(2026, 10, 6, 14, 3, 9, 0, time.UTC), 1))
	for _, waiting := range []bool{false, true} {
		for _, change := range []string{"another file", "in place", "none"} {
			t.Run(fmt.Sprintf("%s, a save waits %v", change, waiting), func(t *testing.T) {
				e := startTwoEditors(t, size)
				if waiting {
					e.save(more)
				}
				swap(e, mine, func() {
					switch change {
					case "another file":
						e.k.change(e.dest, func(dest string) { swapFile(t, dest, theirs) })
					case "in place":
						e.k.change(e.dest, func(dest string) { overwrite(t, dest, theirs, false) })
					}
				})
				e.drain()
				want := map[string][]byte{"edit.prproj": mine}
				if change != "none" {
					want[copied] = theirs
				}
				got := folder(e)
				for name, body := range want {
					if !bytes.Equal(got[name], body) {
						t.Errorf("%s has %d bytes that are not the version it should have", name, len(got[name]))
					}
				}
				if len(got) != len(want) {
					t.Errorf("%d files, want %d", len(got), len(want))
				}
			})
		}
	}
	// The list has the teammate's version for a while. The program still has what it
	// read or saved before.
	for _, first := range []string{"read", "saved", "saved by a rename after its upload"} {
		for _, then := range []string{"nobody read it", "somebody read its head"} {
			t.Run("listed already, "+first+", "+then, func(t *testing.T) {
				e := startTwoEditors(t, size)
				switch first {
				case "read":
					e.read(e.name)
				case "saved":
					e.save(more)
					e.drain()
				default:
					simulateNFSCreateThenWrite(t, e.jfs, e.name+".new", more, 1<<20)
					e.drain()
					if err := e.jfs.Rename(e.name+".new", e.name); err != nil {
						t.Fatal(err)
					}
				}
				swapFile(t, e.dest, theirs)
				listAsFeed(t, e.jfs, e.dest, e.name)
				e.jfs.handler.onContentInvalidated(e.name, false)
				want := map[string][]byte{"edit.prproj": mine, copied: theirs}
				if then != "nobody read it" {
					f, err := e.jfs.Open(e.name)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := f.ReadAt(make([]byte, 10), 0); err != nil {
						t.Fatal(err)
					}
					f.Close()
					delete(want, copied)
				}
				swap(e, mine, func() {})
				e.drain()
				if got := folder(e); len(got) != len(want) || !bytes.Equal(got["edit.prproj"], mine) || !bytes.Equal(got[copied], want[copied]) {
					t.Errorf("%d files, want %d; the teammate's version is there: %v", len(got), len(want), bytes.Equal(got[copied], theirs))
				}
			})
		}
	}
	for _, first := range []string{"read", "saved"} {
		for _, then := range []string{"nobody read it", "somebody read its head"} {
			for _, way := range []string{"an upload", "uploaded, then renamed", "cp"} {
				t.Run("listed already, "+first+", "+then+", "+way, func(t *testing.T) {
					e := startTwoEditors(t, size)
					if e.read(e.name); first == "saved" {
						e.save(more)
						e.drain()
					}
					swapFile(t, e.dest, theirs)
					listAsFeed(t, e.jfs, e.dest, e.name)
					e.jfs.handler.onContentInvalidated(e.name, false)
					if then != "nobody read it" {
						f, err := e.jfs.Open(e.name)
						if err != nil {
							t.Fatal(err)
						}
						if _, err := f.ReadAt(make([]byte, 10), 0); err != nil {
							t.Fatal(err)
						}
						f.Close()
					}
					switch way {
					case "an upload":
						e.save(mine)
					case "cp":
						handled, err := e.jfs.TruncateFile(e.name, 0)
						if err != nil || !handled {
							t.Fatalf("TruncateFile(%s, 0): handled=%v err=%v", e.name, handled, err)
						}
						wf, err := e.jfs.OpenFile(e.name, os.O_RDWR, 0o644)
						if err != nil {
							t.Fatal(err)
						}
						if _, err := wf.(io.WriterAt).WriteAt(mine, 0); err != nil {
							t.Fatal(err)
						}
						if err := wf.Close(); err != nil {
							t.Fatal(err)
						}
					default:
						simulateNFSCreateThenWrite(t, e.jfs, e.name+".tmp", mine, 1<<20)
						e.drain()
						if err := e.jfs.Rename(e.name+".tmp", e.name); err != nil {
							t.Fatal(err)
						}
					}
					e.drain()
					if then == "nobody read it" {
						e.ends(theirs, mine)
					} else {
						e.ends(mine)
					}
				})
			}
		}
	}
	t.Run("the user moves a file and deletes it", func(t *testing.T) {
		e := startTwoEditors(t, size)
		e.k.change(e.dest, func(dest string) { swapFile(t, dest, theirs) })
		for _, err := range []error{e.jfs.Rename(e.name, "trash.prproj"), e.jfs.Remove("trash.prproj")} {
			if err != nil {
				t.Fatal(err)
			}
		}
		if got := folder(e); len(got) != 0 {
			t.Errorf("a deleted file is back: %d", len(got))
		}
	})
	t.Run("the server does not answer", func(t *testing.T) {
		e := startTwoEditors(t, size)
		simulateNFSCreateThenWrite(t, e.jfs, e.name+".tmp", mine, 1<<20)
		e.k.change(e.dest, func(dest string) { swapFile(t, dest, theirs) })
		if err := errors.Join(e.jfs.Rename(e.name, e.name+".old"), e.jfs.Rename(e.name+".tmp", e.name)); err != nil {
			t.Fatal(err)
		}
		rc := e.jfs.handler.redisClient.Load()
		away, err := metadata.NewRedisClientDeferred("redis://127.0.0.1:1/1", e.jfs.handler.store)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(away.Stop)
		e.jfs.handler.SetRedisClient(away)
		err = e.jfs.Remove(e.name + ".old")
		e.jfs.handler.SetRedisClient(rc)
		if err == nil {
			t.Error("the file is deleted without a look")
		}
		if got, _ := os.ReadFile(e.dest + ".old"); !bytes.Equal(got, theirs) {
			t.Error("the teammate's version is lost")
		}
		// macOS comes back some seconds later, and the server answers.
		if err := e.jfs.Remove(e.name + ".old"); err != nil {
			t.Error(err)
		}
		if got := folder(e)[copied]; !bytes.Equal(got, theirs) {
			t.Error("the teammate's version is lost at the second try")
		}
	})
}

// The feed changes the row while a save moves to its conflict copy.
func TestRowMovesWhileTheFeedChangesIt(t *testing.T) {
	jfs, _, _, root, _ := startStaleVolume(t)
	h := jfs.handler
	for n := range 40 {
		from, to := fmt.Sprintf("a%d.prproj", n), fmt.Sprintf("b%d.prproj", n)
		putListed(t, jfs, filepath.Join(root, from), from, patternedPayload(900, 1))
		row := h.store.LookupByPath(from)
		var feed sync.WaitGroup
		feed.Add(1)
		go func() {
			defer feed.Done()
			for size := range int64(3) {
				e := metadata.MakeEntry(from, false, size, row.Mtime, row.Inode)
				h.store.InsertToCache(e)
				time.Sleep(time.Duration(n%4) * 100 * time.Microsecond)
				_ = h.store.Insert(e)
			}
		}()
		time.Sleep(time.Duration(n%7) * 50 * time.Microsecond)
		err := h.moveRow(from, to)
		feed.Wait()
		if err != nil {
			t.Fatalf("file %d: %v", n, err)
		}
	}
}

// An older version of the app left a failed row for a conflict copy, and the name
// showed the own version for ever.
func TestNameOfAnOldConflictShowsTheServersFile(t *testing.T) {
	theirs := patternedPayload(700, 7)
	e := startTwoEditors(t, 900)
	e.save(patternedPayload(900, 2))
	row, err := e.spool.Meta().LookupByPath(e.name)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := e.spool.Meta().MarkDraining(row.ID); err != nil || !ok {
		t.Fatal(ok, err)
	}
	e.d.failPermanent(row, "changed; "+conflictCopyMarker+` "edit (conflict).prproj"`)
	swapFile(t, e.dest, theirs)
	again, err := NewSpoolStore(e.spool.root, 0, e.spool.Meta())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := again.RecoverOnBoot(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.jfs.handler.spool.Store(again)
	e.jfs.handler.clearWriteSize(e.name) // as after a start
	listAsFeed(t, e.jfs, e.dest, e.name)
	if got := e.read(e.name); !bytes.Equal(got, theirs) {
		t.Error("the name does not show the server's file")
	}
	if n, err := again.RetryFailed(); n != 0 || err != nil {
		t.Errorf("the old save is sent again: %d %v", n, err)
	}
}

// The app stops after the save has its conflict name in the queue, and before the
// file list knows it.
func TestRestartInTheMiddleOfAConflict(t *testing.T) {
	ours, theirs := patternedPayload(900, 2), patternedPayload(700, 7)
	e := startTwoEditors(t, 900)
	e.save(ours)
	row, _ := e.spool.Meta().LookupByPath(e.name)
	if ok, err := e.spool.Meta().MarkDraining(row.ID); err != nil || !ok {
		t.Fatal(ok, err)
	}
	swapFile(t, e.dest, theirs)
	if _, _, err := e.spool.moveBeside(metadata.FileConflict{Path: e.name, Copy: "edit (conflict).prproj", RowID: row.ID, Unseen: true},
		metadata.SpoolBase{Kind: metadata.SpoolBaseAbsent}, 0); err != nil {
		t.Fatal(err)
	}
	again, err := NewSpoolStore(e.spool.root, 0, e.spool.Meta())
	if err != nil {
		t.Fatal(err)
	}
	report, err := again.RecoverOnBoot(context.Background())
	if err != nil || report.SetAside != 0 {
		t.Fatalf("%+v %v", report, err)
	}
	if !again.HasPending("edit (conflict).prproj") {
		t.Error("the save does not go on")
	}
}

func TestSpansOfARead(t *testing.T) {
	var o openConflict
	for _, s := range []span{{0, 10}, {20, 30}, {5, 25}, {40, 50}, {50, 60}, {0, 1}} {
		o.add(s)
	}
	if len(o.read) != 2 || o.covered() != 50 {
		t.Errorf("%+v covers %d, want 50 in 2 pieces", o.read, o.covered())
	}
}

func TestNameOfAConflictCopy(t *testing.T) {
	now := time.Date(2026, 10, 6, 14, 3, 9, 0, time.UTC)
	for _, name := range []string{"a/edit.prproj", "notes", ".hidden", "a (conflict of interest).txt"} {
		for _, n := range []int{1, 3} {
			if got := withoutConflictTag(conflictCopyPath(name, "Ann's Mac (2)", now, n)); got != name {
				t.Errorf("%q came back as %q", name, got)
			}
		}
	}
}

// SAVE-18: even when juicefs does not support patch 0048 (errControlUnsupported),
// renaming an already-uploaded temp file over a document that a teammate modified
// must check the live destination via lookNow and preserve both versions instead
// of silently overwriting the teammate's file.
func TestSlowTempFileRenameChecksDestinationWithoutPatch0048(t *testing.T) {
	const size = 64 << 10
	ours, theirs := patternedPayload(size, 2), patternedPayload(size+128, 7)
	cases := map[string]func(dest string){
		"by rename": func(dest string) { swapFile(t, dest, theirs) },
		"in place":  func(dest string) { overwrite(t, dest, theirs, false) },
		"none":      nil,
	}
	for what, change := range cases {
		t.Run(what, func(t *testing.T) {
			e := startTwoEditors(t, size)
			tellRename = func(*JuiceMountHandler, byte, ...uint64) error { return errControlUnsupported }

			// Slow temp-file write finishes uploading before the rename.
			simulateNFSCreateThenWrite(t, e.jfs, e.name+".tmp", ours, 1<<20)
			e.spool.sweepOnce(0)
			e.drain()

			if change != nil {
				e.k.change(e.dest, change)
			}
			if err := e.jfs.Rename(e.name+".tmp", e.name); err != nil {
				t.Fatalf("Rename(%s.tmp -> %s): %v", e.name, e.name, err)
			}
			if change == nil {
				e.k.forget(e.dest)
				e.ends(ours)
			} else {
				e.ends(theirs, ours)
				if got := e.read(path.Base(wentBeside(t, e.spool, e.name).Copy)); !bytes.Equal(got, ours) {
					t.Error("conflict copy does not hold our bytes")
				}
			}
		})
	}
}

// SAVE-18 on the direct engine: a slow temp file already uploaded to the server
// checks the destination before renaming over it (both with patch 0048 and without
// it), even when no separate Redis client is attached to the handler.
func TestSlowTempFileRenameDirectEnginePreservesTeammate(t *testing.T) {
	for _, patch0048 := range []bool{true, false} {
		t.Run(fmt.Sprintf("patch0048=%v", patch0048), func(t *testing.T) {
			a := startOfflineDirectApp(t)
			if !patch0048 {
				orig := tellRename
				tellRename = func(*JuiceMountHandler, byte, ...uint64) error { return errControlUnsupported }
				t.Cleanup(func() { tellRename = orig })
			}
			a.onServer("/clip.mov", teamOld)
			a.known("clip.mov")

			// Slow temp-file write completes its upload and is finalized before rename.
			if !a.c.save("/clip.tmp", teamMine) {
				t.Fatal(a.c.log)
			}
			untilTrue(t, "clip.tmp is uploaded", func() bool { a.send(); return a.waiting() == 0 })

			// Teammate modifies clip.mov on the server before this Mac's mirror hears of it.
			a.teammate("clip.mov", teamTheirs)

			if !a.c.rename("/clip.tmp", "/clip.mov") {
				t.Fatalf("rename clip.tmp -> clip.mov failed: %v", a.c.log)
			}
			a.beside("clip.mov", teamTheirs, teamMine)
		})
	}
}

// SAVE-18 false-conflict invariant: a single Mac working alone performing consecutive
// slow temp-file saves (uploaded and finalized before rename) must produce zero
// false conflict copies on both FUSE and direct engines.
func TestSingleMacConsecutiveSlowTempSavesProduceZeroFalseConflicts(t *testing.T) {
	t.Run("fuse/1000_renames_and_20_full_drains", func(t *testing.T) {
		e := startTwoEditors(t, 4096)
		root := filepath.Dir(e.dest)
		var last []byte
		// 20 full end-to-end spool write -> drain -> finalize -> rename cycles.
		for i := range 20 {
			body := patternedPayload(4096+(i%5)*128, byte(i+1))
			simulateNFSCreateThenWrite(t, e.jfs, e.name+".tmp", body, 1<<20)
			e.spool.sweepOnce(0)
			e.drain()
			if err := e.jfs.Rename(e.name+".tmp", e.name); err != nil {
				t.Fatalf("full drain cycle %d: Rename: %v", i, err)
			}
			last = body
		}
		// 1,000 consecutive already-uploaded temp-file renames (alternating exact and coarse mtime).
		for i := range 1000 {
			body := patternedPayload(4096+(i%3)*64, byte(i))
			tmpPath := filepath.Join(root, e.name+".tmp")
			putListed(t, e.jfs, tmpPath, e.name+".tmp", body)
			if i%7 == 0 {
				if row := e.jfs.handler.store.LookupByPath(e.name); row != nil {
					cp := *row
					cp.MtimeNsecKnown = false
					if err := e.jfs.handler.store.Insert(&cp); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := e.jfs.Rename(e.name+".tmp", e.name); err != nil {
				t.Fatalf("rename %d: %v", i, err)
			}
			last = body
		}
		e.k.forget(e.dest)
		e.ends(last)
		if list, err := e.spool.Meta().ListFileConflicts(10); err != nil || len(list) != 0 {
			t.Fatalf("unexpected conflicts on single Mac (fuse): %+v (%v)", list, err)
		}
	})

	t.Run("direct/1000_renames_and_20_full_drains", func(t *testing.T) {
		a := startOfflineDirectApp(t)
		a.onServer("/clip.mov", teamOld)
		a.known("clip.mov")
		var last []byte
		// 20 full end-to-end spool write -> drain -> finalize -> rename cycles over NFS.
		for i := range 20 {
			body := patternedPayload(4096+(i%5)*128, byte(i+1))
			if !a.c.save("/clip.tmp", body) {
				t.Fatalf("full drain cycle %d: save: %v", i, a.c.log)
			}
			untilTrue(t, "clip.tmp uploaded", func() bool { a.send(); return a.waiting() == 0 })
			if !a.c.rename("/clip.tmp", "/clip.mov") {
				t.Fatalf("full drain cycle %d: rename: %v", i, a.c.log)
			}
			last = body
		}
		// 1,000 consecutive already-uploaded temp-file renames on the direct engine.
		jfs := a.fs()
		for i := range 1000 {
			body := patternedPayload(4096+(i%3)*64, byte(i))
			a.teammate("clip.tmp", body)
			a.cl.mu.Lock()
			ino := a.cl.children[1]["clip.tmp"]
			attr := a.cl.attrs[ino]
			a.cl.mu.Unlock()
			row := metadata.MakeEntry("clip.tmp", false, int64(attr.Size), time.Unix(0, attr.Mtime), ino)
			row.MtimeNsecKnown = i%7 != 0
			if err := a.store.Insert(row); err != nil {
				t.Fatal(err)
			}
			if err := jfs.Rename("clip.tmp", "clip.mov"); err != nil {
				t.Fatalf("direct rename %d: %v", i, err)
			}
			last = body
		}
		a.ends(map[string][]byte{"clip.mov": last})
		if list, err := a.spool.Meta().ListFileConflicts(10); err != nil || len(list) != 0 {
			t.Fatalf("unexpected conflicts on single Mac (direct): %+v (%v)", list, err)
		}
	})
}

// SAVE-18 review fix: renaming a server file over a waiting SpoolBasePresent or
// SpoolBaseMoved save without patch 0048 (errControlUnsupported) must validate
// via saveIsAbout — succeeding with zero false conflicts when the server file
// is unchanged, and preserving both versions when a teammate changed it.
func TestServerRenameOverWaitingSaveWithoutPatch0048(t *testing.T) {
	kinds := map[string]metadata.SpoolBaseKind{
		"SpoolBasePresent": metadata.SpoolBasePresent,
		"SpoolBaseMoved":   metadata.SpoolBaseMoved,
	}
	for kindName, kind := range kinds {
		for _, teammate := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/teammate=%v", kindName, teammate), func(t *testing.T) {
				eachEngine(t, func(t *testing.T, a *offlineApp) {
					orig := tellRename
					tellRename = func(*JuiceMountHandler, byte, ...uint64) error { return errControlUnsupported }
					t.Cleanup(func() { tellRename = orig })

					a.onServer("/mine.json", teamMine)
					a.onServer("/x.json", teamOld)
					a.known("mine.json")
					a.known("x.json")

					st, err := a.drainer.lookNow(a.drainer.nsRoute(), a.drainer.backendPath("x.json"))
					if err != nil {
						t.Fatalf("lookNow x.json: %v", err)
					}

					a.uploads(false)
					a.saveByRename("x.json", []byte("notes "))
					row, err := a.spool.Meta().LookupByPath("x.json")
					if err != nil || row == nil {
						t.Fatalf("waiting row missing: %v %v", row, err)
					}
					wantBase := metadata.SpoolBase{
						Kind:    kind,
						Ino:     uint64(st.Ino), //nolint:unconvert // int types differ on Darwin
						MtimeNs: st.Mtim.Nano(),
						Len:     st.Size,
					}
					if kind == metadata.SpoolBasePresent {
						wantBase.CtimeNs = st.Ctim.Nano()
					}
					if err := a.spool.Meta().SetWaitingBase(row.ID, wantBase); err != nil {
						t.Fatalf("SetWaitingBase(%s): %v", kindName, err)
					}
					gotBase, _, err := a.spool.Meta().DrainBase(row.ID)
					if err != nil || gotBase.Kind != kind {
						t.Fatalf("precondition: base=%+v (err=%v), want Kind=%v", gotBase, err, kind)
					}
					if _, known := fileOfBase(gotBase); !known {
						t.Fatalf("precondition: fileOfBase(%+v) not known", gotBase)
					}

					if teammate {
						a.teammate("x.json", teamTheirs)
					}
					if code := a.c.renameStatus("/mine.json", "/x.json"); code != stOK {
						t.Fatalf("rename /mine.json -> /x.json: status %d (%v)", code, a.c.log)
					}
					a.uploads(true)
					if teammate {
						a.beside("x.json", teamTheirs, teamMine)
					} else {
						a.ends(map[string][]byte{"x.json": teamMine})
						if list, err := a.spool.Meta().ListFileConflicts(10); err != nil || len(list) != 0 {
							t.Fatalf("spurious conflict copy on single Mac (%s): %+v (%v)", kindName, list, err)
						}
					}
				})
			})
		}
	}
}
