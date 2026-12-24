package nfs

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

// uploadsEnd waits for the uploads and returns the conflict copies on the server.
func (a *offlineApp) uploadsEnd() []string {
	a.t.Helper()
	untilTrue(a.t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
	copies, _ := filepath.Glob(filepath.Join(a.nas, "*conflict*"))
	return copies
}

// staysTheirs checks that the server's x has theirs, and one conflict copy mine.
func (a *offlineApp) staysTheirs(theirs, mine []byte) {
	a.t.Helper()
	copies := a.uploadsEnd()
	if got := a.volume("x"); !bytes.Equal(got, theirs) {
		a.t.Errorf("the server's x has %d bytes, not the %d of the other one", len(got), len(theirs))
	}
	if len(copies) != 1 {
		a.t.Fatalf("conflict copies: %q; %s", copies, a.rows())
	}
	if got, _ := os.ReadFile(copies[0]); !bytes.Equal(got, mine) {
		a.t.Errorf("the conflict copy has %d bytes, want %d", len(got), len(mine))
	}
}

// While the save waits, a teammate writes into the file and gives it a second name. A
// new file cannot take the place of a file with two names, but that is no reason to
// write into a teammate's version.
func TestSaveInPlaceNeverWritesIntoAChangedFile(t *testing.T) {
	a := startOfflineApp(t)
	theirs, mine := patternedPayload(6000, 7), patternedPayload(5000, 3)
	a.onServer("/x", patternedPayload(7000, 2))
	a.uploads(false)
	a.saveOver("x", mine)
	file := filepath.Join(a.nas, "x")
	overwrite(t, file, theirs, false)
	second := filepath.Join(a.dir, "second")
	if err := os.Link(file, second); err != nil {
		t.Fatal(err)
	}
	a.uploads(true)
	a.staysTheirs(theirs, mine)
	if got, _ := os.ReadFile(second); !bytes.Equal(got, theirs) {
		t.Errorf("the second name has %d bytes", len(got))
	}
}

// The same when nothing is different to see, but another Mac had the project since.
func TestSaveInPlaceNeverWritesIntoAFileAnotherMacHad(t *testing.T) {
	for _, foreign := range []bool{false, true} {
		t.Run(fmt.Sprint(foreign), func(t *testing.T) {
			a := startOfflineApp(t)
			old, mine := patternedPayload(7000, 2), patternedPayload(5000, 3)
			a.onServer("/x", old)
			a.uploads(false)
			a.saveOver("x", mine)
			a.twoNames("x")
			save, _ := a.spool.LookupActive("x")
			a.spool.sweepOnce(0)
			// The second name moved the change time. After an offline save the row has
			// only the time of the last news.
			if _, err := a.store.DB().Exec(`UPDATE spool_entries SET claim_ctime_ns=? WHERE id=?`, -time.Now().UnixNano(), save.ID()); err != nil {
				t.Fatal(err)
			}
			lease := leaseDecision{held: true}
			if foreign {
				lease.foreignBefore = 1 << 40
			}
			row := a.claimed(save.ID())
			a.uploads(true)
			tgt, _, _, ok := a.drainer.openDrainTargetOnce(a.drainer.nsRoute(), row, filepath.Join(a.nas, "x"),
				lease, time.Now(), &ownBytes{}, nil, "")
			if !ok || tgt == nil {
				t.Fatal("no target")
			}
			_ = tgt.f.Close()
			if conflict := tgt.conflict != ""; conflict != foreign || (tgt.stage != nil) != foreign {
				t.Errorf("a conflict copy: %v (%s), a new file: %v", conflict, tgt.conflict, tgt.stage != nil)
			}
			if got := a.volume("x"); foreign && !bytes.Equal(got, old) {
				t.Errorf("the server's file has %d bytes", len(got))
			}
		})
	}
}

// claimed takes the row for an upload that the test does itself.
func (a *offlineApp) claimed(id int64) *metadata.SpoolRow {
	a.t.Helper()
	untilTrue(a.t, "the upload is claimed", func() bool {
		ok, err := a.spool.Meta().MarkDrainingWithoutProjectLease(id)
		return err == nil && ok
	})
	row, err := a.spool.Meta().Get(id)
	if err != nil {
		a.t.Fatal(err)
	}
	return row
}

// The server fails once while the new file gets what the old one had. The upload tries
// again: the bytes go into the old file only when that can never work.
func TestSaveInPlaceTriesAgainToReplace(t *testing.T) {
	for _, fault := range []error{unix.EIO, unix.ENOSPC, unix.ETIMEDOUT} {
		t.Run(fault.Error(), func(t *testing.T) {
			a := startOfflineApp(t)
			file := filepath.Join(a.nas, "x")
			a.onServer("/x", patternedPayload(7000, 2))
			if err := unix.Setxattr(file, "user.tag", []byte("red"), 0); err != nil {
				t.Fatal(err)
			}
			was, faults := setFileAttr, 0
			t.Cleanup(func() { setFileAttr = was })
			setFileAttr = func(path, name string, value []byte, flags int) error {
				if faults++; faults == 1 {
					return fault
				}
				return was(path, name, value, flags)
			}
			_, before := a.serverFile("x")
			body := patternedPayload(5000, 3)
			a.saveOver("x", body)
			a.ends(map[string][]byte{"x": body})
			if _, now := a.serverFile("x"); now == before || faults < 2 {
				t.Errorf("the bytes went into the old file; %d tries", faults)
			}
			if n, err := unix.Getxattr(file, "user.tag", make([]byte, 10)); err != nil || n != 3 {
				t.Errorf("the tag: %d, %v", n, err)
			}
		})
	}
}

// A finished save waits. A program cuts the file to a part of its length: the part stays.
func TestSaveInPlaceCutToAPartWhileItWaits(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", patternedPayload(7000, 2))
	body := patternedPayload(5000, 3)
	a.uploads(false)
	a.saveOver("x", body)
	untilTrue(t, "the save is finished", func() bool {
		a.send()
		save, ok := a.spool.LookupActive("x")
		return ok && a.spool.leavesUpload(save)
	})
	_, fh := a.c.lookup("/x")
	done := make(chan bool, 1)
	go func() { done <- a.dial().cutAt(fh, 3000) }() // it can wait for the upload
	time.Sleep(300 * time.Millisecond)
	a.uploads(true)
	a.send()
	if !<-done {
		t.Error("the cut was refused")
	}
	a.ends(map[string][]byte{"x": body[:3000]})
}

// Without a mount too, the save compares with the version that this Mac showed. A
// teammate's change that it has not heard of stays.
func TestSaveInPlaceOverAChangeThisMacDidNotShow(t *testing.T) {
	a := startOfflineDirectApp(t)
	theirs, mine := patternedPayload(6000, 7), patternedPayload(5000, 3)
	a.onServer("/x", patternedPayload(7000, 2))
	a.known("x")
	a.cl.mu.Lock()
	ino, ok := a.cl.resolveInoLocked("x")
	attr := a.cl.attrs[ino]
	a.cl.data[ino] = bytes.Clone(theirs)
	attr.Size = uint64(len(theirs))
	attr.Mtime++
	a.cl.attrs[ino] = attr
	a.cl.mu.Unlock()
	if !ok {
		t.Fatal("no file")
	}
	a.saveOver("x", mine)
	untilTrue(t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
	names, read := a.server()
	if got := read("x"); !bytes.Equal(got, theirs) {
		t.Errorf("the server's x has %d bytes, not the teammate's", len(got))
	}
	if len(names) != 2 {
		t.Errorf("no conflict copy: %q", names)
	}
}

// A program changes the server's file in place, so the app holds it open. After a save
// in place the next such change must reach the new file.
func TestChangeAfterASaveInPlaceReachesTheNewFile(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x", patternedPayload(7000, 2))
		_, fh := a.c.lookup("/x")
		if st := a.c.writeOnceAt(fh, 7000, oneLine); st != stOK || a.waiting() != 0 {
			t.Fatalf("a line into the server's file: %d, %d uploads wait", st, a.waiting())
		}
		body := patternedPayload(5000, 3)
		a.saveOver("x", body)
		a.ends(map[string][]byte{"x": body})
		// Until it is closed, the server keeps all blocks of the old file.
		if held := heldOpen(t, filepath.Join(a.nas, "x")); len(held) != 0 {
			t.Errorf("the replaced file is still open: %q", held)
		}
		if st := a.c.writeOnceAt(fh, uint64(len(body)), oneLine); st != stOK {
			t.Fatalf("a line into the new file: %d", st)
		}
		a.ends(map[string][]byte{"x": append(bytes.Clone(body), oneLine...)})
	})
}

// A program has read the file. After the cut it reads only what the save has, also when
// the bytes go into the old file.
func TestReadAfterACutHasNothingOfTheOldFile(t *testing.T) {
	wasServed := memBufServeEnabled
	memBufServeEnabled = true // small files can be served from memory
	t.Cleanup(func() { memBufServeEnabled = wasServed })
	for _, into := range []bool{false, true} {
		for _, known := range []bool{false, true} {
			t.Run(fmt.Sprintf("into the old file %v, known by the server's number %v", into, known), func(t *testing.T) {
				a := startOfflineApp(t)
				old := patternedPayload(7000, 2)
				a.onServer("/x", old)
				if known {
					a.known("x")
				}
				if into {
					if err := unix.Setxattr(filepath.Join(a.nas, "x"), "user.tag", []byte("red"), 0); err != nil {
						t.Fatal(err)
					}
					was := setFileAttr
					t.Cleanup(func() { setFileAttr = was })
					setFileAttr = func(string, string, []byte, int) error { return unix.EPERM }
				}
				buf := a.srv.Handler().memBuf
				buf.Get("x", int64(len(old)), filepath.Join(a.nas, "x"))
				if !bytes.Equal(buf.Get("x", int64(len(old)), ""), old) {
					t.Fatal("the file is not in memory, so this proves nothing")
				}
				a.holds(a.c, "before", "/x", old, false)
				part, ino := patternedPayload(1000, 3), a.store.LookupByPath("x").Inode
				pending := pendingFUSEReadResults.epoch(ino, "x")
				a.saveOver("x", part)
				if pendingFUSEReadResults.epoch(ino, "x") == pending {
					t.Error("a slow read of the old file can still answer a read that is sent again")
				}
				a.holds(a.c, "after the save", "/x", part, false)
				a.ends(map[string][]byte{"x": part})
				a.holds(a.c, "after the upload", "/x", part, false)
				if held := heldOpen(t, filepath.Join(a.nas, "x")); !into && len(held) != 0 {
					t.Errorf("the replaced file is still open: %q", held)
				}
			})
		}
	}
}

// heldOpen lists what this process has open that was at name and is gone from there.
func heldOpen(t *testing.T, name string) (held []string) {
	t.Helper()
	fds, _ := os.ReadDir("/proc/self/fd") // Linux only
	for _, fd := range fds {
		if to, _ := os.Readlink("/proc/self/fd/" + fd.Name()); to == name+" (deleted)" {
			held = append(held, to)
		}
	}
	return held
}

// The room came back, and the missing bytes with it, at the moment that the save was
// to be given up.
func TestSaveInPlaceIsNotGivenUpWhenTheBytesCame(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", patternedPayload(7000, 2))
	body := patternedPayload(5000, 3)
	a.saveOver("x", body)
	save, ok := a.spool.LookupActive("x")
	if !ok {
		t.Fatal("no local copy")
	}
	if a.spool.giveUp(save) {
		t.Error("a whole save was given up")
	}
	a.ends(map[string][]byte{"x": body})
}
