package nfs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// failLastStepOnce runs change and then fails the last step of name's upload,
// as a chmod of a file that is gone does.
func failLastStepOnce(d *Drainer, name string, change func()) (ran *bool) {
	effects, ran := d.onDrainEffects, new(bool)
	d.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
		if *ran || i.NFSPath != name {
			return effects(i, r, f, b)
		}
		*ran = true
		change()
		return &os.PathError{Op: "chmod", Path: f.Name(), Err: syscall.EPERM}
	})
	return ran
}

// keepInode keeps the inode number of p in use for the rest of the test. ext4
// gives the number of a deleted file to the next one; JuiceFS never does.
func keepInode(t *testing.T, p string) {
	t.Helper()
	if f, err := os.Open(p); err == nil {
		t.Cleanup(func() { _ = f.Close() })
	}
}

// swapFile puts other bytes at p as an app saves: a new file is renamed over it.
func swapFile(t *testing.T, p string, body []byte) {
	t.Helper()
	keepInode(t, p)
	if err := os.WriteFile(p+".swap", body, 0o644); err != nil {
		t.Error(err)
	}
	if err := os.Rename(p+".swap", p); err != nil {
		t.Error(err)
	}
}

// ownUploadOver puts a file at p and records it as the drainer does.
func ownUploadOver(t *testing.T, d *Drainer, row int64, p string) {
	t.Helper()
	var over uint64
	if _, err := os.Lstat(p); err == nil {
		over = inodeOfPath(t, p)
	}
	swapFile(t, p, []byte("uploaded by this Mac"))
	d.recordPlacedIdentity(row, 0, inodeOfPath(t, p), over)
}

func removeFile(t *testing.T, p string) {
	t.Helper()
	keepInode(t, p)
	if err := os.Remove(p); err != nil {
		t.Error(err)
	}
}

// untilNothingHeld drains until no upload waits and no local copy is counted.
func untilNothingHeld(t *testing.T, spool *SpoolStore, d *Drainer) {
	t.Helper()
	untilTrue(t, "the held upload", func() bool {
		drainAllForTest(t, d)
		n, _, err := spool.Meta().PendingStats()
		used, _ := spool.Capacity()
		var holds int
		_ = spool.Meta().Owner().DB().QueryRow(`SELECT count(*) FROM spool_completion_holds`).Scan(&holds)
		return err == nil && n == 0 && used == 0 && holds == 0
	})
}

func setAsideCount(t *testing.T, spool *SpoolStore) int {
	t.Helper()
	files, err := spool.Meta().ListSetAsideFiles(100)
	if err != nil {
		t.Fatal(err)
	}
	return len(files)
}

// A file that somebody deleted while the last step of its upload ran must not
// come back. The local copy is kept aside and listed.
func TestDeletedUploadDoesNotComeBack(t *testing.T) {
	for _, tc := range []struct {
		name, file string
		main       string // "clip.mov" on the server before the upload
		during     func(t *testing.T, jfs *juiceFS, d *Drainer, root string)
	}{
		{"a file", "take7.mov", "", nil},
		{"a ._ file, its main file is the same", "._clip.mov", "here", nil},
		{"a ._ file without a main file", "._clip.mov", "", nil},
		{"a ._ file without a main file; a save of that waits here", "._clip.mov", "", func(t *testing.T, jfs *juiceFS, _ *Drainer, _ string) {
			simulateNFSCreateThenWrite(t, jfs, "clip.mov", []byte("my save"), 7) // not closed: it does not upload yet
		}},
		{"a ._ file, the main file was deleted too", "._clip.mov", "here", func(t *testing.T, _ *juiceFS, _ *Drainer, root string) {
			removeFile(t, filepath.Join(root, "clip.mov"))
		}},
		{"a ._ file, this Mac's upload replaced the main file", "._clip.mov", "here", func(t *testing.T, _ *juiceFS, d *Drainer, root string) {
			ownUploadOver(t, d, 999, filepath.Join(root, "clip.mov"))
			ownUploadOver(t, d, 1000, filepath.Join(root, "clip.mov"))
		}},
		{"a ._ file, this Mac uploaded the main file first", "._clip.mov", "", func(t *testing.T, _ *juiceFS, d *Drainer, root string) {
			ownUploadOver(t, d, 999, filepath.Join(root, "clip.mov"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
			d.ns = jfs.handler
			if tc.main != "" {
				seedFile(t, jfs, jfs.handler.store, root, "clip.mov", []byte("the main file"))
			}
			body := patternedPayload(8192, 3)
			ran := failLastStepOnce(d, tc.file, func() {
				if tc.during != nil {
					tc.during(t, jfs, d, root)
				}
				removeFile(t, filepath.Join(root, tc.file))
			})
			simulateNFSCreateThenWrite(t, jfs, tc.file, body, 8192)
			spool.sweepOnce(0)
			active, ok := spool.LookupActive(tc.file)
			if !ok {
				t.Fatal("precondition: no spool entry")
			}
			local := active.SpoolFilePath()
			untilTrue(t, "the held upload", func() bool {
				drainAllForTest(t, d)
				return *ran && !anyHeld(d)
			})
			spool.sweepOnce(0)
			untilNothingHeld(t, spool, d)
			if _, err := os.Lstat(filepath.Join(root, tc.file)); !os.IsNotExist(err) {
				t.Fatalf("the deleted file is on the server again: %v", err)
			}
			requireSetAsideFile(t, spool, local, string(body), true)
			if _, ok := jfs.StatCacheOnly(tc.file); ok {
				t.Error("this Mac still lists the deleted file")
			}
			if held := heldNames(jfs.handler); len(held) != 0 {
				t.Errorf("names held: %q", held)
			}
		})
	}
}

// macOS deletes "._clip.mov" together with a change of "clip.mov". Nobody asked
// for that, so the file comes back by itself.
func TestSidecarThatMacOSDeletedComesBack(t *testing.T) {
	const name = "d/._clip.mov"
	for _, tc := range []struct {
		name  string
		main  bool // "clip.mov" is on the server before
		event bool // the deletion also arrives as an event
		macOS func(t *testing.T, jfs *juiceFS, main string)
		after func(t *testing.T, d *Drainer, main string) // before the first look
	}{
		{"another file was renamed over the main file", true, false, func(t *testing.T, _ *juiceFS, main string) {
			swapFile(t, main, []byte("a teammate's save"))
		}, nil},
		{"the same, and then this Mac uploaded the main file", true, false, func(t *testing.T, _ *juiceFS, main string) {
			swapFile(t, main, []byte("a teammate's save"))
		}, func(t *testing.T, d *Drainer, main string) { ownUploadOver(t, d, 999, main) }},
		{"the main file was removed, and then this Mac uploaded it", true, false, func(t *testing.T, _ *juiceFS, main string) {
			removeFile(t, main)
		}, func(t *testing.T, d *Drainer, main string) { ownUploadOver(t, d, 999, main) }},
		{"the same, and the event took the row", true, true, func(t *testing.T, _ *juiceFS, main string) {
			swapFile(t, main, []byte("a teammate's save"))
		}, nil},
		{"the main file is new", false, false, func(t *testing.T, _ *juiceFS, main string) {
			swapFile(t, main, []byte("a teammate's save"))
		}, nil},
		{"the main file was removed; a save of it waits here", true, true, func(t *testing.T, jfs *juiceFS, main string) {
			removeFile(t, main)
			if err := jfs.handler.store.Delete("d/clip.mov"); err != nil {
				t.Error(err)
			}
			simulateNFSCreateThenWrite(t, jfs, "d/clip.mov", []byte("my save"), 7)
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
			d.ns = jfs.handler
			if err := jfs.MkdirAll("d", 0o755); err != nil {
				t.Fatal(err)
			}
			if tc.main {
				seedFile(t, jfs, jfs.handler.store, root, "d/clip.mov", []byte("the main file"))
			}
			body := patternedPayload(4096, 3)
			ran := failLastStepOnce(d, name, func() {
				tc.macOS(t, jfs, filepath.Join(root, "d/clip.mov"))
				removeFile(t, filepath.Join(root, name))
			})
			simulateNFSCreateThenWrite(t, jfs, name, body, 4096)
			spool.sweepOnce(0)
			drainAllForTest(t, d)
			if tc.event {
				if err := jfs.handler.store.Delete(name); err != nil {
					t.Fatal(err)
				}
			}
			if tc.after != nil {
				tc.after(t, d, filepath.Join(root, "d/clip.mov"))
			}
			untilTrue(t, "the held upload", func() bool { // a save of the main file still waits
				drainAllForTest(t, d)
				return *ran && !anyHeld(d)
			})
			spool.sweepOnce(0)
			untilNothingHeld(t, spool, d)
			requireVolume(t, root, name, body)
			if n := setAsideCount(t, spool); n != 0 {
				t.Errorf("%d files set aside, want none", n)
			}
			if fi, ok := jfs.StatCacheOnly(name); !ok || fi.Size() != 4096 {
				t.Errorf("LOOKUP does not find the file: %v %+v", ok, fi)
			}
			if copies, _ := filepath.Glob(filepath.Join(root, "d/*onflict*")); len(copies) != 0 {
				t.Errorf("conflict copies: %v", copies)
			}
		})
	}
}

// The main file is looked at again while the last step is repeated: a change of
// it that did not take the "._" file says nothing about a later deletion.
func TestSidecarEvidenceIsTheLastLook(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	main, side := filepath.Join(root, "clip.mov"), filepath.Join(root, "._clip.mov")
	seedFile(t, jfs, jfs.handler.store, root, "clip.mov", []byte("the main file"))
	effects, calls := d.onDrainEffects, 0
	d.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
		switch calls++; calls {
		case 1:
			swapFile(t, main, []byte("a teammate's save")) // with native attributes: the "._" file stays
			return syscall.EIO
		case 2:
			removeFile(t, side) // later somebody removes the tag
			return syscall.EIO
		}
		return effects(i, r, f, b)
	})
	simulateNFSCreateThenWrite(t, jfs, "._clip.mov", patternedPayload(4096, 3), 4096)
	spool.sweepOnce(0)
	untilNothingHeld(t, spool, d)
	if _, err := os.Lstat(side); !os.IsNotExist(err) || calls != 2 || setAsideCount(t, spool) != 1 {
		t.Fatalf("lstat %v, calls %d, set aside %d; want the file gone and its local copy kept", err, calls, setAsideCount(t, spool))
	}
}

// The local copy went, and the record of it could not be deleted. When macOS then
// deletes the file on the server, there is nothing left to send.
func TestSidecarWithoutALocalCopyIsNotSentAgain(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	seedFile(t, jfs, jfs.handler.store, root, "clip.mov", []byte("the main file"))
	simulateNFSCreateThenWrite(t, jfs, "._clip.mov", patternedPayload(4096, 3), 4096)
	spool.sweepOnce(0)
	db := jfs.handler.store.DB()
	if _, err := db.Exec(`CREATE TRIGGER one_fault BEFORE DELETE ON spool_completion_holds BEGIN SELECT RAISE(ABORT,'database or disk is full'); END`); err != nil {
		t.Fatal(err)
	}
	drainAllForTest(t, d)
	if _, err := db.Exec(`DROP TRIGGER one_fault`); err != nil {
		t.Fatal(err)
	}
	swapFile(t, filepath.Join(root, "clip.mov"), []byte("a teammate's save"))
	removeFile(t, filepath.Join(root, "._clip.mov"))
	untilNothingHeld(t, spool, d)
	if rows, err := spool.Meta().ListAll(); err != nil || len(rows) != 1 || rows[0].DrainState != metadata.DrainDone {
		t.Fatalf("rows %+v, %v; want the finished upload only", rows, err)
	}
}

// After a restart nothing is known about the main file as it was before.
func TestSidecarDeletedBeforeARestartIsSetAside(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	seedFile(t, jfs, jfs.handler.store, root, "clip.mov", []byte("the main file"))
	body := patternedPayload(4096, 3)
	failLastStepOnce(d, "._clip.mov", func() {
		swapFile(t, filepath.Join(root, "clip.mov"), []byte("a teammate's save"))
		removeFile(t, filepath.Join(root, "._clip.mov"))
	})
	simulateNFSCreateThenWrite(t, jfs, "._clip.mov", body, 4096)
	spool.sweepOnce(0)
	active, _ := spool.LookupActive("._clip.mov")
	local := active.SpoolFilePath()
	drainAllForTest(t, d)
	_, spool2, d2 := relaunch(t, jfs, spool, root)
	untilNothingHeld(t, spool2, d2)
	requireSetAsideFile(t, spool2, local, string(body), true)
}

// The last close of the uploaded file failed. The local copy goes only when the
// server's bytes were read and are the same, also after a restart.
func TestServerCopyIsReadAfterAFailedClose(t *testing.T) {
	for _, damaged := range []bool{false, true} {
		for _, then := range []string{"", ", a restart", ", the database refuses the note once"} {
			t.Run(map[bool]string{false: "whole", true: "damaged"}[damaged]+then, func(t *testing.T) {
				jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
				const name = "final-close.mov"
				dest := filepath.Join(root, name)
				body := patternedPayload(3<<20, 4)
				effects := d.onDrainEffects
				d.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
					if err := effects(i, r, f, b); err != nil {
						return err
					}
					return f.Close() // so the close of the retained descriptor fails
				})
				simulateNFSCreateThenWrite(t, jfs, name, body, 1<<20)
				spool.sweepOnce(0)
				active, _ := spool.LookupActive(name)
				local := active.SpoolFilePath()
				if strings.Contains(then, "database") {
					db := jfs.handler.store.DB()
					if _, err := db.Exec(`CREATE TRIGGER one_fault BEFORE UPDATE OF last_error ON spool_entries WHEN NEW.last_error<>'' BEGIN SELECT RAISE(ABORT,'database or disk is full'); END`); err != nil {
						t.Fatal(err)
					}
				}
				drainAllForTest(t, d)
				if strings.Contains(then, "database") {
					if _, err := jfs.handler.store.DB().Exec(`DROP TRIGGER one_fault`); err != nil {
						t.Fatal(err)
					}
				}
				d.SetOnDrainEffects(effects)
				want := body
				if damaged { // the same inode, size and time
					fi, err := os.Lstat(dest)
					if err != nil {
						t.Fatal(err)
					}
					want = append(append([]byte{}, body[:2<<20]...), make([]byte, 1<<20)...)
					if err := os.WriteFile(dest, want, 0o644); err != nil {
						t.Fatal(err)
					}
					if err := os.Chtimes(dest, fi.ModTime(), fi.ModTime()); err != nil {
						t.Fatal(err)
					}
				}
				if strings.Contains(then, "restart") {
					_, spool, d = relaunch(t, jfs, spool, root)
				}
				untilNothingHeld(t, spool, d)
				requireVolume(t, root, name, want)
				if damaged {
					requireSetAsideFile(t, spool, local, string(body), true)
				} else if n := setAsideCount(t, spool); n != 0 {
					t.Fatalf("%d files set aside, want none", n)
				}
			})
		}
	}
}

// The note that the server's copy is not proven is written again when the
// database refused it, so that the next start knows it too.
func TestUnprovenNoteIsRepeated(t *testing.T) {
	jfs, spool, d, id := failedCloseFixture(t, "clip.mov", 8192)
	if err := jfs.handler.store.DB().QueryRow(`UPDATE spool_entries SET last_error='' WHERE id=? RETURNING id`, id).Scan(&id); err != nil {
		t.Fatal(err)
	}
	untilTrue(t, "the note", func() bool {
		d.finishHeldWork(d.nsRoute())
		row, err := spool.Meta().Get(id)
		return err == nil && (row.LastError == metadata.HeldCopyUnproved || !anyHeld(d))
	})
	if row, err := spool.Meta().Get(id); err != nil || row.LastError != metadata.HeldCopyUnproved {
		t.Fatalf("the note is missing: %+v %v", row, err)
	}
	untilNothingHeld(t, spool, d)
}

// A result of the comparison counts only for the file as it was compared.
func TestCompareCountsForOneStateOfTheFile(t *testing.T) {
	_, spool, d, id := failedCloseFixture(t, "clip.mov", 8192)
	admit, changed := d.onDrainAdmission, false
	d.SetOnDrainAdmission(func(p string) *namespaceOperation {
		d.heldMu.Lock()
		h := d.held[id]
		compared := h != nil && h.own.valid
		d.heldMu.Unlock()
		if compared && !changed {
			changed = true
			if err := os.WriteFile(filepath.Join(d.fuseRoot, p), make([]byte, 8192), 0o644); err != nil {
				t.Error(err)
			}
		}
		return admit(p)
	})
	untilNothingHeld(t, spool, d)
	if n := setAsideCount(t, spool); !changed || n != 1 {
		t.Fatalf("changed=%v, %d files set aside; want the local copy kept", changed, n)
	}
}

// While a comparison runs, nothing else looks at the upload.
func TestOneCompareAtATime(t *testing.T) {
	_, spool, d, id := failedCloseFixture(t, "clip.mov", 8192)
	admit, looks := d.onDrainAdmission, 0
	d.SetOnDrainAdmission(func(p string) *namespaceOperation { looks++; return admit(p) })
	d.noteHeld(id, func(h *heldCompletion) { h.comparing, h.due = true, time.Time{} })
	d.finishHeldWork(d.nsRoute())
	if looks != 0 {
		t.Fatal("the upload was looked at")
	}
	d.noteHeld(id, func(h *heldCompletion) { h.comparing = false })
	untilNothingHeld(t, spool, d)
	if looks == 0 {
		t.Fatal("precondition: a look asks for the name")
	}
}

// A comparison that cannot read the server's copy is a failure: it is tried
// again, later each time.
func TestUnreadableServerCopyIsTriedAgain(t *testing.T) {
	_, spool, d, id := failedCloseFixture(t, "clip.mov", 8192)
	dest, away := filepath.Join(d.fuseRoot, "clip.mov"), filepath.Join(t.TempDir(), "away")
	row, err := spool.Meta().Get(id)
	if err != nil {
		t.Fatal(err)
	}
	st, err := d.nsLstatUnix(d.nsRoute(), dest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dest, away); err != nil {
		t.Fatal(err)
	}
	d.heldMu.Lock()
	before := *d.held[id]
	d.heldMu.Unlock()
	if _, decided, err := d.heldCopyIsWhole(d.nsRoute(), row, before, dest, &st); decided || err != nil {
		t.Fatalf("decided=%v %v, want come back", decided, err)
	}
	untilTrue(t, "the failed comparison", func() bool {
		d.heldMu.Lock()
		defer d.heldMu.Unlock()
		h := d.held[id]
		return !h.comparing && h.tries == before.tries+1 && h.compares == 0
	})
	if err := os.Rename(away, dest); err != nil {
		t.Fatal(err)
	}
	untilNothingHeld(t, spool, d)
}

// failedCloseFixture uploads name and lets the last close of it fail.
func failedCloseFixture(t *testing.T, name string, size int) (*juiceFS, *SpoolStore, *Drainer, int64) {
	t.Helper()
	jfs, spool, d, _ := newSpoolWiredHandlerNoDrain(t)
	effects := d.onDrainEffects
	d.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
		return errors.Join(effects(i, r, f, b), f.Close())
	})
	simulateNFSCreateThenWrite(t, jfs, name, patternedPayload(size, 4), size)
	spool.sweepOnce(0)
	drainAllForTest(t, d)
	d.SetOnDrainEffects(effects)
	return jfs, spool, d, heldRowID(t, d)
}

// Another client that never stops writing keeps its file, and the comparison
// after a failed close ends all the same.
func TestCompareAfterAFailedCloseEnds(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	const name = "clip.mov"
	dest := filepath.Join(root, name)
	body := patternedPayload(8192, 4)
	effects := d.onDrainEffects
	d.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
		return errors.Join(effects(i, r, f, b), f.Close())
	})
	simulateNFSCreateThenWrite(t, jfs, name, body, 8192)
	spool.sweepOnce(0)
	drainAllForTest(t, d)
	admit, n := d.onDrainAdmission, byte(0)
	d.SetOnDrainAdmission(func(p string) *namespaceOperation {
		n++
		if err := os.WriteFile(dest, patternedPayload(8192, 100+n), 0o644); err != nil {
			t.Error(err)
		}
		return admit(p)
	})
	untilNothingHeld(t, spool, d)
	if setAsideCount(t, spool) != 1 {
		t.Fatal("the local copy was not kept")
	}
}

// The step that failed is repeated: the file on the server gets its mode.
func TestRepeatedLastStepSetsTheMode(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	const name = "render.sh"
	ran := failLastStepOnce(d, name, func() {})
	simulateNFSCreateThenWrite(t, jfs, name, []byte("#!/bin/sh\n"), 10)
	if err := jfs.handler.store.UpdateMode(name, 0o755); err != nil {
		t.Fatal(err)
	}
	spool.sweepOnce(0)
	drainAllForTest(t, d)
	if fi, err := os.Lstat(filepath.Join(root, name)); err != nil || !*ran || fi.Mode().Perm() == 0o755 {
		t.Fatalf("precondition: ran=%v, %v %v", *ran, fi, err)
	}
	untilNothingHeld(t, spool, d)
	if fi, err := os.Lstat(filepath.Join(root, name)); err != nil || fi.Mode().Perm() != 0o755 {
		t.Fatalf("mode on the server: %v %v, want 0755", fi, err)
	}
}

// Without a link nobody repeats the last step. A chmod of the file is refused then: "try
// later" held the program until the link was back. Nothing of it reaches the server later.
func TestChmodOfAFileWhoseLastStepIsOpen(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	const name = "render.sh"
	ran := failLastStepOnce(d, name, func() {})
	simulateNFSCreateThenWrite(t, jfs, name, []byte("#!/bin/sh\n"), 10)
	spool.sweepOnce(0)
	drainAllForTest(t, d)
	was := jfs.handler.store.LookupByPath(name).Mode.Perm()
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(false) })
	if err := jfs.handler.Change(jfs).Chmod(name, 0o700); !*ran || !errors.Is(err, pin.ErrOfflineNotAvailable) || errors.Is(err, errFUSETimeout) {
		t.Fatalf("without a link: %v (ran %v)", err, *ran)
	}
	if now := jfs.handler.store.LookupByPath(name).Mode.Perm(); now != was || jfs.handler.store.CountWaitingAttrs() != 0 {
		t.Errorf("after the refusal: %v, was %v, waiting %+v", now, was, jfs.handler.store.ListWaitingAttrs())
	}
	pin.SetOffline(false)
	untilNothingHeld(t, spool, d)
	if err := jfs.handler.Change(jfs).Chmod(name, 0o700); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Lstat(filepath.Join(root, name)); err != nil || fi.Mode().Perm() != 0o700 {
		t.Errorf("the server has %v, %v", fi, err)
	}
}

// deadMount arms the mount check with a folder that is a mount now, and returns
// what makes it a plain folder. The last answer of the check stays "mounted".
func deadMount(t *testing.T) (unmount func()) {
	t.Helper()
	link := filepath.Join(t.TempDir(), "volume")
	if err := os.Symlink("/dev", link); err != nil { // a file system of its own on Linux and macOS
		t.Fatal(err)
	}
	pin.SetFUSEIdentityPath(link)
	t.Cleanup(pin.ResetFUSEIdentityForTest)
	if ok, why := pin.FUSEIdentityState(); !ok {
		t.Skipf("/dev is no file system of its own here: %s", why)
	}
	plain := t.TempDir()
	return func() {
		t.Helper()
		if err := os.Remove(link); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(plain, link); err != nil {
			t.Fatal(err)
		}
		pin.FUSEIdentityOK() // answers from the cache, or looks and sees it
	}
}

// Without the mount every file of the volume is missing. That is no answer.
func TestMissingOnADeadMountIsNoAnswer(t *testing.T) {
	t.Run("settling", func(t *testing.T) {
		jfs, store, root := newIntegrityHarness(t)
		seedFile(t, jfs, store, root, "a.mov", []byte("content"))
		unmount := deadMount(t)
		if fi, err := jfs.handler.volumeLstat("b.mov"); err != nil || fi != nil {
			t.Fatalf("precondition: a missing file on a mounted volume = %v, %v", fi, err)
		}
		removeFile(t, filepath.Join(root, "a.mov"))
		unmount()
		if fi, err := jfs.handler.volumeLstat("a.mov"); err == nil {
			t.Fatalf("a missing file on a dead mount = %v, want an error", fi)
		}
		if err := jfs.handler.settleName("a.mov"); err == nil || store.LookupByPath("a.mov") == nil {
			t.Fatalf("settle = %v; the row must stay", err)
		}
		if st := newWireClient(t, jfs).create("a.mov"); st != nfslib.NFSStatusExist {
			t.Fatalf("CREATE = %v, want exists", st)
		}
		// With the check's own answer "not mounted", a file is no answer either.
		if err := os.WriteFile(filepath.Join(root, "stray.mov"), []byte("on the local disk"), 0o644); err != nil {
			t.Fatal(err)
		}
		if ok, _ := pin.FUSEIdentityFresh(); ok {
			t.Fatal("precondition: the mount is seen as alive")
		}
		if fi, err := jfs.handler.volumeLstat("stray.mov"); err == nil {
			t.Fatalf("a file under a dead mount = %v, want an error", fi)
		}
	})
	t.Run("a held upload", func(t *testing.T) {
		jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
		body := patternedPayload(4096, 3)
		failLastStepOnce(d, "a.mov", func() {})
		simulateNFSCreateThenWrite(t, jfs, "a.mov", body, 4096)
		spool.sweepOnce(0)
		drainAllForTest(t, d)
		unmount := deadMount(t)
		away := filepath.Join(t.TempDir(), "a.mov")
		if err := os.Rename(filepath.Join(root, "a.mov"), away); err != nil {
			t.Fatal(err)
		}
		unmount()
		id := heldRowID(t, d)
		untilTrue(t, "more looks than set a copy aside", func() bool {
			d.finishHeldWork(d.nsRoute())
			d.heldMu.Lock()
			defer d.heldMu.Unlock()
			return d.held[id] == nil || d.held[id].tries > 2*heldCompletionLooks
		})
		if n := setAsideCount(t, spool); n != 0 {
			t.Fatal("the local copy was set aside on the word of a dead mount")
		}
		pin.ResetFUSEIdentityForTest() // mounted again
		if err := os.Rename(away, filepath.Join(root, "a.mov")); err != nil {
			t.Fatal(err)
		}
		untilNothingHeld(t, spool, d)
		requireVolume(t, root, "a.mov", body)
	})
}

// The same for the main file of a "._" file: missing on a dead mount is not "no
// main file".
func TestMainFileOnADeadMountIsNotKnown(t *testing.T) {
	_, _, d, _ := newSpoolWiredHandlerNoDrain(t)
	unmount := deadMount(t)
	if got := d.lookAtMainFile(d.nsRoute(), "clip.mov"); got != (mainFile{known: true}) {
		t.Fatalf("precondition: a free name on a mounted volume = %+v", got)
	}
	unmount()
	if got := d.lookAtMainFile(d.nsRoute(), "clip.mov"); got.known {
		t.Fatalf("a free name on a dead mount = %+v, want not known", got)
	}
	if took, err := d.macOSTookSidecar(d.nsRoute(), "clip.mov", mainFile{known: true, ino: 7}); took || err == nil {
		t.Fatalf("evidence from a dead mount = %v, %v; want a later try", took, err)
	}
}

// The other way an upload gets its name: in one message, without a stage.
func TestSidecarWitnessOfADirectUpload(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	fake := withFakeCreateFiles(t, d)
	seedFile(t, jfs, jfs.handler.store, root, "clip.mov", []byte("the main file"))
	body := patternedPayload(4096, 3)
	ran := failLastStepOnce(d, "._clip.mov", func() {
		swapFile(t, filepath.Join(root, "clip.mov"), []byte("a teammate's save"))
		removeFile(t, filepath.Join(root, "._clip.mov"))
	})
	simulateNFSCreateThenWrite(t, jfs, "._clip.mov", body, 4096)
	spool.sweepOnce(0)
	untilNothingHeld(t, spool, d)
	if !*ran || fake.count() == 0 {
		t.Fatalf("precondition: ran=%v, %d direct uploads", *ran, fake.count())
	}
	requireVolume(t, root, "._clip.mov", body)
	requirePlaced(t, d, filepath.Join(root, "._clip.mov"), 0)
}

// requirePlaced asserts that the drainer knows the file at p as its own, and
// which file had the name before.
func requirePlaced(t *testing.T, d *Drainer, p string, over uint64) {
	t.Helper()
	ino := inodeOfPath(t, p)
	d.installedMu.Lock()
	defer d.installedMu.Unlock()
	for _, id := range d.installed {
		if id.ino == ino && id.placed && id.over == over {
			return
		}
	}
	t.Fatalf("no record of %s as inode %d over %d: %+v", p, ino, over, d.installed)
}

func TestOwnUploadRecordsWhatItReplaced(t *testing.T) {
	_, spool, d, dest, oldIno, body := atomicSaveFixture(t, 8192)
	spool.sweepOnce(0)
	untilNothingHeld(t, spool, d)
	requireVolume(t, filepath.Dir(dest), filepath.Base(dest), body)
	requirePlaced(t, d, dest, oldIno)
}

// Only the exact completion that the caller holds is taken back.
func TestReopenTakesBackOnlyTheExactCompletion(t *testing.T) {
	jfs, spool, d, _ := newSpoolWiredHandlerNoDrain(t)
	failLastStepOnce(d, "a.mov", func() {})
	simulateNFSCreateThenWrite(t, jfs, "a.mov", patternedPayload(4096, 3), 4096)
	spool.sweepOnce(0)
	drainAllForTest(t, d)
	meta := spool.Meta()
	row, err := meta.Get(heldRowID(t, d))
	if err != nil {
		t.Fatal(err)
	}
	item, result, _, found, err := meta.HeldCompletion(row)
	if err != nil || !found {
		t.Fatalf("precondition: found=%v %v", found, err)
	}
	other := item
	other.Size++
	if err := meta.ReopenDrainCompletion(other, result); err == nil {
		t.Fatal("another upload was taken back")
	}
	if now, err := meta.Get(row.ID); err != nil || now.DrainState != metadata.DrainDone {
		t.Fatalf("the row changed: %+v %v", now, err)
	}
	if err := meta.ReopenDrainCompletion(item, result); err != nil {
		t.Fatal(err)
	}
	if now, err := meta.Get(row.ID); err != nil || now.DrainState != metadata.DrainDraining {
		t.Fatalf("the row is not taken back: %+v %v", now, err)
	}
	if err := meta.ResetToReady(row.ID); err != nil {
		t.Fatal(err)
	}
}

func anyHeld(d *Drainer) bool {
	d.heldMu.Lock()
	defer d.heldMu.Unlock()
	return len(d.held) != 0
}

func heldRowID(t *testing.T, d *Drainer) int64 {
	t.Helper()
	d.heldMu.Lock()
	defer d.heldMu.Unlock()
	for id := range d.held {
		return id
	}
	t.Fatal("no upload is held")
	return 0
}

// A save over a name whose last upload is not finished yet waits; it does not
// fail at once and it does not wait for ever.
func TestSaveOverAHeldUploadWaits(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	old, body := patternedPayload(4096, 3), patternedPayload(5000, 4)
	apply, broken := d.onDrainEffects, true
	d.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
		if broken {
			return syscall.EIO
		}
		return apply(i, r, f, b)
	})
	simulateNFSCreateThenWrite(t, jfs, "a.mov", old, 4096)
	spool.sweepOnce(0)
	drainAllForTest(t, d)
	simulateNFSCreateThenWrite(t, jfs, "a.tmp", body, 5000)
	if err := jfs.Rename("a.tmp", "a.mov"); !errors.Is(err, errFUSETimeout) {
		t.Fatalf("a save over a held upload = %v, want try later", err)
	}
	u := &jfs.handler.heldUploads
	u.mu.Lock()
	for id, at := range u.since {
		u.since[id] = at.Add(-settleGrace)
	}
	for i := range 2000 { // uploads that ended long ago
		u.since[fmt.Sprint("old ", i)] = time.Now().Add(-2 * time.Hour)
	}
	u.mu.Unlock()
	if err := jfs.Rename("a.tmp", "a.mov"); !errors.Is(err, syscall.EIO) || errors.Is(err, errFUSETimeout) {
		t.Fatalf("after the grace = %v, want an I/O error", err)
	}
	if len(u.since) > 2 {
		t.Fatalf("%d uploads are remembered", len(u.since))
	}
	broken = false
	untilTrue(t, "the last step", func() bool { drainAllForTest(t, d); return jfs.Rename("a.tmp", "a.mov") == nil })
	deliverAll(t, jfs, spool, d)
	untilNothingHeld(t, spool, d)
	requireVolume(t, root, "a.mov", body)
}

// A save that keeps asking for the name of a held upload does not push the last
// step of that upload back.
func TestBusyNameDoesNotDelayAHeldUpload(t *testing.T) {
	_, spool, d, id := failedCloseFixture(t, "clip.mov", 8192)
	short := d.backoffBase
	d.backoffBase = time.Second
	held := func() heldCompletion {
		d.heldMu.Lock()
		defer d.heldMu.Unlock()
		return *d.held[id]
	}
	before, admit := held(), d.onDrainAdmission
	d.SetOnDrainAdmission(func(string) *namespaceOperation { return nil })
	for range 12 {
		d.noteHeld(id, func(h *heldCompletion) { h.due = time.Time{} })
		d.finishHeldWork(d.nsRoute())
	}
	if h := held(); h.tries != before.tries || h.cause != before.cause || time.Until(h.due) > time.Second {
		t.Fatalf("after 12 busy answers: %d tries (before %d), due in %v, cause %v", h.tries, before.tries, time.Until(h.due), h.cause)
	}
	// Looks that do not show the file wait as long as their own number says.
	d.noteHeld(id, func(h *heldCompletion) { h.tries = 12 })
	d.retryCompletionLater(id, errServerCopyNotSeen)
	if h := held(); h.looks != 1 || time.Until(h.due) > time.Second {
		t.Fatalf("look %d, due in %v", h.looks, time.Until(h.due))
	}
	d.backoffBase = short
	d.SetOnDrainAdmission(admit)
	untilNothingHeld(t, spool, d)
}

// The drainer takes a failed write over only when no settle loop works on it.
func TestReclaimWaitsForTheSettleLoop(t *testing.T) {
	var c namespaceCoordinator
	looks, release := make(chan struct{}, 1), make(chan struct{})
	c.settle = func([]string) error { looks <- struct{}{}; <-release; return errHeldByJournal }
	op := c.begin([]string{"a.mov"})
	op.poison = true
	op.setSettles()
	done := make(chan struct{})
	go func() { op.finish(nil); close(done) }()
	<-looks
	if c.reclaim("a.mov") != nil {
		t.Fatal("handed over while the settle loop works on it")
	}
	close(release)
	<-done
	var got *namespaceOperation
	untilTrue(t, "the hand-over", func() bool { got = c.reclaim("a.mov"); return got != nil })
	got.finish(nil)
	if err := c.servingError("a.mov"); err != nil {
		t.Fatalf("the name stays held: %v", err)
	}
}

// Another file under the name does not prove our upload, also with its length
// and date: the local copy stays.
func TestAnotherFileDoesNotProveAHeldUpload(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	const name = "clip.mov"
	dest := filepath.Join(root, name)
	body, theirs := patternedPayload(8192, 3), patternedPayload(8192, 9)
	ran := failLastStepOnce(d, name, func() {
		was, err := os.Stat(dest)
		if err != nil {
			t.Error(err)
			return
		}
		swapFile(t, dest, theirs)
		if err := os.Chtimes(dest, was.ModTime(), was.ModTime()); err != nil {
			t.Error(err)
		}
	})
	simulateNFSCreateThenWrite(t, jfs, name, body, 8192)
	spool.sweepOnce(0)
	active, ok := spool.LookupActive(name)
	if !ok {
		t.Fatal("precondition: no spool entry")
	}
	local := active.SpoolFilePath()
	untilTrue(t, "the held upload", func() bool {
		drainAllForTest(t, d)
		return *ran && !anyHeld(d)
	})
	untilNothingHeld(t, spool, d)
	requireVolume(t, root, name, theirs)
	requireSetAsideFile(t, spool, local, string(body), true)
}

// The mount can answer "no such file" for a moment, for a file that is there.
// One such answer does not set the local copy aside.
func TestOneMissingLookIsNoProof(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	const name = "clip.mov"
	dest := filepath.Join(root, name)
	body := patternedPayload(8192, 3)
	ran := failLastStepOnce(d, name, func() {
		if err := os.Rename(dest, dest+".gone"); err != nil {
			t.Error(err)
		}
	})
	admit, looks := d.onDrainAdmission, 0
	d.SetOnDrainAdmission(func(p string) *namespaceOperation {
		if *ran {
			if looks++; looks == heldCompletionLooks {
				if err := os.Rename(dest+".gone", dest); err != nil {
					t.Error(err)
				}
			}
		}
		return admit(p)
	})
	simulateNFSCreateThenWrite(t, jfs, name, body, 8192)
	spool.sweepOnce(0)
	untilTrue(t, "the held upload", func() bool {
		drainAllForTest(t, d)
		return *ran && !anyHeld(d)
	})
	untilNothingHeld(t, spool, d)
	requireVolume(t, root, name, body)
	if n := setAsideCount(t, spool); looks < heldCompletionLooks || n != 0 {
		t.Errorf("after %d looks %d files are set aside, want none", looks, n)
	}
}
