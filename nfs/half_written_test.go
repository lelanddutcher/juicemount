package nfs

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

const halfFile = "day/final.mov"

// halfUpload is a volume on which an upload stopped while it rewrote the
// server's day/final.mov. With newer, a program then saved the file again: a new
// file, renamed over the name. The app stopped before that save was complete.
func halfUpload(t *testing.T, newer bool) (jfs *juiceFS, spool *SpoolStore, root string, ino uint64) {
	t.Helper()
	jfs, spool, _, root = newSpoolWiredHandlerNoDrain(t)
	if err := jfs.MkdirAll("day", 0o755); err != nil {
		t.Fatal(err)
	}
	simulateNFSCreateThenWrite(t, jfs, halfFile, patternedPayload(64<<10, 1), 64<<10)
	spool.sweepOnce(0)
	row, err := spool.Meta().LookupByPath(halfFile)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := spool.Meta().MarkDraining(row.ID); err != nil || !ok {
		t.Fatal(ok, err)
	}
	server := filepath.Join(root, halfFile)
	if err := os.WriteFile(server, []byte("the older version"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(server, filepath.Join(t.TempDir(), "keeps the number")); err != nil {
		t.Fatal(err) // JuiceFS never uses a number twice, this disk does
	}
	ino = inodeOfPath(t, server)
	if err := spool.Meta().ClaimDrainBaseOver(row.ID, ino, 1, 1, 17); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(server, []byte("half"), 0o644); err != nil {
		t.Fatal(err)
	}
	if newer {
		simulateNFSCreateThenWrite(t, jfs, "day/final.tmp", patternedPayload(80<<10, 3), 64<<10)
		if err := jfs.Rename("day/final.tmp", halfFile); err != nil {
			t.Fatal(err)
		}
	} else if err := os.WriteFile(row.SpoolFile, patternedPayload(64<<10, 2), 0o600); err != nil { // its local copy is damaged
		t.Fatal(err)
	}
	return jfs, spool, root, ino
}

func readsAs(jfs *juiceFS, name string) (string, error) {
	f, err := jfs.OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		return "", err
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	return string(b), err
}

func requireRefused(t *testing.T, jfs *juiceFS, name, when string) {
	t.Helper()
	if got, err := readsAs(jfs, name); !errors.Is(err, syscall.EIO) {
		t.Fatalf("%s: a program reads %q, %v", when, got, err)
	}
	if f, err := jfs.OpenFile(name, os.O_RDWR, 0); !errors.Is(err, syscall.EIO) {
		if err == nil {
			_ = f.Close()
		}
		t.Fatalf("%s: a write into the half file: %v", when, err)
	}
}

func requireReads(t *testing.T, jfs *juiceFS, name, want, when string) {
	t.Helper()
	if got, err := readsAs(jfs, name); err != nil || got != want {
		t.Fatalf("%s: a program reads %.40q (%d bytes), %v", when, got, len(got), err)
	}
}

func requireDamaged(t *testing.T, spool *SpoolStore, want bool, when string) {
	t.Helper()
	saves, err := spool.FailedSaves()
	if err != nil || len(saves) != 1 || saves[0].Kind != FailedKept || saves[0].ServerIncomplete != want {
		t.Fatalf("%s: want server_incomplete %v: %+v %v", when, want, saves, err)
	}
}

// The half file does not open: not under the name of a newer save, not after two
// starts, not when a teammate or a program here gave it or its folder another
// name, and not when its date is set.
func TestHalfWrittenFileNeverOpens(t *testing.T) {
	for _, newer := range []bool{false, true} {
		name := map[bool]string{false: "its own save is set aside", true: "a newer save took the name"}[newer]
		t.Run(name, func(t *testing.T) {
			jfs, spool, root, ino := halfUpload(t, newer)
			for _, start := range []string{"first start", "second start"} {
				var d *Drainer
				jfs, spool, d = relaunch(t, jfs, spool, root)
				if body, err := readsAs(jfs, halfFile); !errors.Is(err, syscall.EAGAIN) || len(body) != 0 {
					t.Fatalf("%s, before the server was asked: a program reads %q, %v", start, body, err)
				}
				if _, err := jfs.OpenFile(halfFile, os.O_RDWR, 0); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("%s, before the server was asked: a write into the half file: %v", start, err)
				}
				requireDamaged(t, spool, true, start+", before the server was asked")
				drainPasses(t, d, 2)
				requireRefused(t, jfs, halfFile, start)
				requireDamaged(t, spool, true, start)
			}
			at := time.Now().Add(-time.Hour)
			_ = (&juiceChange{handler: jfs.handler}).Chtimes(halfFile, at, at)
			requireRefused(t, jfs, halfFile, "after a new date")

			// A teammate renames the folder. The feed brings the new name.
			if err := os.Rename(filepath.Join(root, "day"), filepath.Join(root, "day 2")); err != nil {
				t.Fatal(err)
			}
			store := jfs.handler.store
			for _, e := range []*metadata.Entry{
				metadata.MakeEntry("day 2", true, 0, time.Now(), inodeOfPath(t, filepath.Join(root, "day 2"))),
				metadata.MakeEntry("day 2/final.mov", false, 4, time.Now(), ino),
			} {
				if _, err := store.InsertFromFeed(e); err != nil {
					t.Fatal(err)
				}
			}
			requireRefused(t, jfs, "day 2/final.mov", "after a teammate renamed the folder")
			jfs, spool, d := relaunch(t, jfs, spool, root)
			drainPasses(t, d, 2)
			requireRefused(t, jfs, "day 2/final.mov", "after a teammate renamed the folder, and a start")

			// A program renames the file.
			if err := jfs.Rename("day 2/final.mov", "day 2/old.mov"); err != nil {
				t.Fatal(err)
			}
			requireRefused(t, jfs, "day 2/old.mov", "after a rename here")
			if saves, err := spool.FailedSaves(); err != nil || len(saves) != 1 {
				t.Fatalf("the save left the list: %+v %v", saves, err)
			}
		})
	}
}

// Each way in which the block ends.
func TestHalfWrittenFileOpensAgain(t *testing.T) {
	write := func(t *testing.T, name, body string) {
		t.Helper()
		if err := os.WriteFile(name, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	const whole = "the teammate's whole new version"
	for _, newer := range []bool{false, true} {
		for _, c := range []struct {
			name string
			off  func(t *testing.T, server string) // while the app does not run
			end  func(t *testing.T, jfs *juiceFS, spool *SpoolStore, d *Drainer, server string)
			want string
			told bool // the person was told that the file is damaged
		}{
			{name: "a teammate replaced the file while the app was off", want: whole, off: func(t *testing.T, server string) {
				write(t, server+".new", whole)
				if err := os.Rename(server+".new", server); err != nil {
					t.Fatal(err)
				}
			}},
			{name: "a teammate replaced the file", want: whole, end: func(t *testing.T, _ *juiceFS, _ *SpoolStore, _ *Drainer, server string) {
				write(t, server+".new", whole)
				if err := os.Rename(server+".new", server); err != nil {
					t.Fatal(err)
				}
			}},
			{name: "a teammate wrote the same file again", want: whole, end: func(t *testing.T, _ *juiceFS, _ *SpoolStore, _ *Drainer, server string) {
				write(t, server, whole)
			}},
			{name: "a program saved again over the name", want: "saved again", end: func(t *testing.T, jfs *juiceFS, spool *SpoolStore, d *Drainer, _ string) {
				simulateNFSCreateThenWrite(t, jfs, "day/x.tmp", []byte("saved again"), 64<<10)
				if err := jfs.Rename("day/x.tmp", halfFile); err != nil {
					t.Fatal(err)
				}
				waitUploaded(t, spool, d, 1)
			}},
			{name: "a program wrote the same file again", want: "saved again", end: func(t *testing.T, jfs *juiceFS, spool *SpoolStore, d *Drainer, _ string) {
				f, err := jfs.OpenFile(halfFile, os.O_WRONLY|os.O_EXCL, 0) // SETATTR size=0
				if err != nil {
					t.Fatal(err)
				}
				if err := errors.Join(f.Truncate(0), f.Close()); err != nil {
					t.Fatal(err)
				}
				if err := writeAll(jfs, halfFile, []byte("saved again")); err != nil {
					t.Fatal(err)
				}
				spool.sweepOnce(0)
				waitUploaded(t, spool, d, 1)
			}},
			{name: "a program deleted the file and made a new one", want: "saved again", end: func(t *testing.T, jfs *juiceFS, spool *SpoolStore, d *Drainer, _ string) {
				if err := jfs.Remove(halfFile); err != nil {
					t.Fatal(err)
				}
				if _, err := readsAs(jfs, halfFile); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("after the delete: %v", err)
				}
				simulateNFSCreateThenWrite(t, jfs, halfFile, []byte("saved again"), 64<<10)
				spool.sweepOnce(0)
				waitUploaded(t, spool, d, 1)
			}},
			{name: "a person saved the kept file", want: "half", told: true, end: func(t *testing.T, _ *juiceFS, spool *SpoolStore, _ *Drainer, _ string) {
				res, err := spool.TakeOutKept(t.TempDir(), "Studio", keptAt)
				if err != nil || len(res.Saved) != 1 || !res.Saved[0].ServerIncomplete {
					t.Fatalf("%+v %v", res, err)
				}
			}},
			{name: "a person deleted the kept file", want: "half", told: true, end: func(t *testing.T, _ *juiceFS, spool *SpoolStore, _ *Drainer, _ string) {
				saves, err := spool.FailedSaves()
				if err != nil || len(saves) != 1 || !saves[0].ServerIncomplete {
					t.Fatalf("%+v %v", saves, err)
				}
				if n, _, err := spool.DiscardFailed(FailedListID(saves)); n != 1 || err != nil {
					t.Fatal(n, err)
				}
			}},
		} {
			t.Run(c.name+map[bool]string{false: "", true: ", under a newer save"}[newer], func(t *testing.T) {
				jfs, spool, root, _ := halfUpload(t, newer)
				server := filepath.Join(root, halfFile)
				if c.off != nil {
					c.off(t, server)
				}
				jfs, spool, d := relaunch(t, jfs, spool, root)
				drainPasses(t, d, 2)
				if c.end != nil {
					requireRefused(t, jfs, halfFile, "before")
					c.end(t, jfs, spool, d, server)
					drainPasses(t, d, 2)
				}
				requireReads(t, jfs, halfFile, c.want, "after")
				if !c.told {
					requireDamaged(t, spool, false, "after")
				}
				// It stays so after a start.
				jfs, _, d = relaunch(t, jfs, spool, root)
				drainPasses(t, d, 2)
				requireReads(t, jfs, halfFile, c.want, "after a start")
			})
		}
	}
}

// The stopped upload itself goes on at the next start and finishes the file.
func TestHalfWrittenFileIsFinishedByItsUpload(t *testing.T) {
	jfs, spool, root, ino := halfUpload(t, false)
	row, err := spool.Meta().LookupByPath(halfFile)
	if err != nil {
		t.Fatal(err)
	}
	whole := patternedPayload(64<<10, 1)
	if err := os.WriteFile(row.SpoolFile, whole, 0o600); err != nil {
		t.Fatal(err)
	}
	// The part on the server is the first part of this save.
	if err := os.WriteFile(filepath.Join(root, halfFile), whole[:10<<10], 0o644); err != nil {
		t.Fatal(err)
	}
	next, spool2, d := relaunch(t, jfs, spool, root)
	// The feed brings the number of the server's file.
	if _, err := next.handler.store.InsertFromFeed(metadata.MakeEntry(halfFile, false, 10<<10, time.Now(), ino)); err != nil {
		t.Fatal(err)
	}
	if e := next.handler.store.LookupByPath(halfFile); e == nil || e.Inode != ino {
		t.Fatalf("fixture: %+v", e)
	}
	if got, err := readsAs(next, halfFile); err != nil || got != string(whole) {
		t.Fatalf("while it uploads, the local copy is read: %d bytes, %v", len(got), err)
	}
	waitUploaded(t, spool2, d, 0)
	if inodeOfPath(t, filepath.Join(root, halfFile)) != ino {
		t.Fatal("the upload did not go on in the same file")
	}
	requireReads(t, next, halfFile, string(whole), "after the upload")
	if files, err := spool2.Meta().HalfWrittenFiles(); err != nil || len(files) != 0 {
		t.Fatalf("records left: %v %v", files, err)
	}
}

// The person is told about a save that does not know which file it replaces, while
// another save stays on the list. The block ends with the save that was told.
func TestHalfWrittenFileEndsWithTheSaveThatWasTold(t *testing.T) {
	for _, how := range []string{"saved", "deleted"} {
		t.Run(how, func(t *testing.T) {
			jfs, spool, root, _ := halfUpload(t, true)
			simulateNFSCreateThenWrite(t, jfs, "other.mov", []byte("another save"), 64<<10)
			next, spool2, d := relaunch(t, jfs, spool, root)
			drainPasses(t, d, 2)
			db := next.handler.store.DB()
			if _, err := db.Exec(`UPDATE spool_entries SET base_ino=0,base_mtime_ns=0,base_ctime_ns=0,base_len=0 WHERE nfs_path=?`, halfFile); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`UPDATE spool_entries SET replacement_witness=x'00' WHERE nfs_path='other.mov'`); err != nil {
				t.Fatal(err) // it can be neither moved nor deleted
			}
			requireRefused(t, next, halfFile, "before")
			if how == "saved" {
				if res, err := spool2.TakeOutKept(t.TempDir(), "Studio", keptAt); err != nil || len(res.Saved) != 1 || !res.Saved[0].ServerIncomplete {
					t.Fatalf("%+v %v", res, err)
				}
			} else {
				saves, err := spool2.FailedSaves()
				if err != nil || len(saves) != 2 {
					t.Fatal(saves, err)
				}
				if n, _, err := spool2.DiscardFailed(FailedListID(saves)); n != 1 || err != nil {
					t.Fatal(n, err)
				}
			}
			drainPasses(t, d, 2)
			if saves, err := spool2.FailedSaves(); err != nil || len(saves) != 1 || saves[0].Path != "other.mov" {
				t.Fatalf("fixture: %+v %v", saves, err)
			}
			requireReads(t, next, halfFile, "half", "after")
		})
	}
}

// The menu says "damaged" only of the file that the newest save of the name shows.
func TestHalfWrittenIsSaidOfTheRightSave(t *testing.T) {
	for _, newer := range []bool{false, true} {
		jfs, spool, root, ino := halfUpload(t, newer)
		next, spool2, d := relaunch(t, jfs, spool, root)
		drainPasses(t, d, 2)
		saves, err := spool2.FailedSaves()
		if err != nil || len(saves) != 1 || saves[0].half != ino {
			t.Fatal(saves, err)
		}
		older := *saves[0].row
		older.RetiredBy = older.ID + 1
		if got := spool2.halfWrittenFor(&older); got != 0 {
			t.Errorf("an older save of the name says %d", got)
		}
		// A teammate removed the file. Nothing on the storage is damaged now.
		if err := os.Remove(filepath.Join(root, halfFile)); err != nil {
			t.Fatal(err)
		}
		next, spool2, d = relaunch(t, next, spool2, root)
		drainPasses(t, d, 2)
		if _, err := readsAs(next, halfFile); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("the file that a teammate removed: %v", err)
		}
		requireDamaged(t, spool2, false, "after a teammate removed the file")
	}
}

// The half file has the length and the date of the entry in the file list, and
// that entry still has a temporary number. The file is known all the same.
func TestHalfWrittenFileThatLooksUnchanged(t *testing.T) {
	jfs, spool, root, ino := halfUpload(t, false)
	e := jfs.handler.store.LookupByPath(halfFile)
	if e == nil || !syntheticInode(e.Inode) {
		t.Fatalf("fixture: %+v", e)
	}
	server := filepath.Join(root, halfFile)
	if err := os.WriteFile(server, patternedPayload(int(e.Size), 9), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(server, e.Mtime, e.Mtime); err != nil {
		t.Fatal(err)
	}
	next, spool2, d := relaunch(t, jfs, spool, root)
	drainPasses(t, d, 2)
	requireRefused(t, next, halfFile, "after the start")
	requireDamaged(t, spool2, true, "after the start")
	if e := next.handler.store.LookupByPath(halfFile); e == nil || e.Inode != ino {
		t.Fatalf("the entry has another number: %+v", e)
	}
}

func writeAll(jfs *juiceFS, name string, body []byte) error {
	f, err := jfs.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	_, err = f.(io.WriterAt).WriteAt(body, 0)
	return errors.Join(err, f.Close())
}

// waitUploaded runs the drainer until nothing waits any more, also the last step
// of an upload. failed is how many set-aside saves stay on the list.
func waitUploaded(t *testing.T, spool *SpoolStore, d *Drainer, failed int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		drainAllForTest(t, d)
		st := spoolStatus(t, spool)
		held, err := spool.Meta().HeldCompletions()
		if err != nil {
			t.Fatal(err)
		}
		if st.PendingFiles == 0 && len(held) == 0 && st.FailedFiles == failed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the uploads do not end: %+v, last step open: %v", st, held)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A save is set aside while a program still has its file open. A late WRITE with
// the old handle gets an error. It starts no new local copy and does not change
// the server's file.
func TestLateWriteToASetAsideSave(t *testing.T) {
	for _, over := range []bool{false, true} {
		t.Run(map[bool]string{false: "a new file", true: "over the server's file"}[over], func(t *testing.T) {
			jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
			old := []byte("the version on the server")
			if over {
				simulateNFSCreateThenWrite(t, jfs, "a.mov", old, 64<<10)
				spool.sweepOnce(0)
				requireUploaded(t, jfs, spool, d, root, "a.mov", old)
			}
			simulateNFSCreateThenWrite(t, jfs, "a.tmp", patternedPayload(80<<10, 4), 64<<10)
			handle := jfs.handler.ToHandle(jfs, []string{"a.tmp"})
			if err := jfs.Rename("a.tmp", "a.mov"); err != nil {
				t.Fatal(err)
			}
			next, spool2, d2 := relaunch(t, jfs, spool, root)
			next.handler.export = jfs.handler.export // the mount lives on, with its handles
			late := func(when string) {
				t.Helper()
				fs, parts, err := next.handler.FromHandle(handle)
				if err == nil {
					var f io.Closer
					name := filepath.Join(parts...)
					if f, err = fs.OpenFile(name, os.O_RDWR, 0o644); err == nil {
						_, err = f.(io.WriterAt).WriteAt([]byte("late"), 0)
						_ = f.Close()
						t.Errorf("%s: a WRITE on the old handle went to %q: %v", when, name, err)
					}
				}
				t.Logf("%s: %v", when, err)
				if copies, err := os.ReadDir(filepath.Join(spool2.Root(), SpoolFilesSubdir)); err != nil || len(copies) != 1 {
					t.Errorf("%s: local copies %v, %v", when, copies, err)
				}
				if _, ok := spool2.LookupActive("a.mov"); ok {
					t.Errorf("%s: a new save was started", when)
				}
			}
			late("before the server was asked")
			drainPasses(t, d2, 2)
			late("after the server was asked")
			spool2.sweepOnce(0)
			drainPasses(t, d2, 2)
			got, err := os.ReadFile(filepath.Join(root, "a.mov"))
			if over && (err != nil || !bytes.Equal(got, old)) || !over && !os.IsNotExist(err) {
				t.Errorf("the server's file: %q, %v", got, err)
			}
			if saves, err := spool2.FailedSaves(); err != nil || len(saves) != 1 || saves[0].Size != 80<<10 {
				t.Errorf("the save: %+v, %v", saves, err)
			}
		})
	}
}
