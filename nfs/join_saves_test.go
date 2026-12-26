package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// A save in place (save_in_place.go) that a stop cuts (spool_resume.go), and what the
// person sees of it then (failed_saves.go). The server has the whole old file or the
// whole new one, never a part.

const stNoSpace = 28

// theStop is a way in which the service ends in the middle of its work.
type theStop struct {
	kept    bool // the mount stays, and its client goes on
	machine bool // the machine stops too: another boot
}

var everyStop = map[string]theStop{
	"kill":                    {},
	"kill, the mount is kept": {kept: true},
	"power cut":               {machine: true},
}

func eachStop(t *testing.T, run func(t *testing.T, a *offlineApp, how theStop)) {
	for what, how := range everyStop {
		t.Run(what, func(t *testing.T) {
			a := startStoppableApp(t, false)
			run(t, a, how)
		})
	}
}

// startStoppableApp is an app whose NFS export can live on after a kill.
func startStoppableApp(t *testing.T, direct bool) *offlineApp {
	t.Helper()
	reopenedQuietForTest.Store(1)
	was := capacityWaitDeadline
	capacityWaitDeadline = 50 * time.Millisecond
	t.Cleanup(func() { capacityWaitDeadline = was; reopenedQuietForTest.Store(0); testBootID.Store(nil) })
	a := startOfflineAppOn(t, direct)
	a.stop()
	a.cfg = Config{ExportStateDir: a.dir, ExportMounted: mounted}
	a.run()
	return a
}

// stopAndStart ends the app as how says, without any order, and starts it again.
func (a *offlineApp) stopAndStart(how theStop) {
	a.t.Helper()
	a.cfg.ExportMounted = func(string) bool { return how.kept }
	if how.machine {
		defer testBootID.Store(testBootID.Swap(&[16]byte{0x42}))
	}
	a.kill()
}

// full runs do while this Mac has no room for local copies.
func (a *offlineApp) full(do func()) {
	used := a.spool.used.Load()
	a.spool.used.Store(a.spool.capacity)
	do()
	a.spool.used.Store(used)
}

func (a *offlineApp) write(fh []byte, off int, body []byte, want uint32) {
	a.t.Helper()
	if st, _ := a.c.call("WRITE", writeCallAt(fh, uint64(off), body)); st != want {
		a.t.Fatalf("WRITE at %d: %d, want %d", off, st, want)
	}
}

// emptied starts `cat > name`: the file is cut to 0 bytes.
func (a *offlineApp) emptied(name string) []byte {
	a.t.Helper()
	st, fh := a.c.lookup("/" + name)
	if st != stOK || !a.c.cut(fh) {
		a.t.Fatal(a.c.log)
	}
	return fh
}

// created starts a new file.
func (a *offlineApp) created(name string) []byte {
	a.t.Helper()
	if !a.c.save("/"+name, nil) {
		a.t.Fatal(a.c.log)
	}
	_, fh := a.c.lookup("/" + name)
	return fh
}

// serverHas is ends for a server beside which a save can be set aside.
func (a *offlineApp) serverHas(want map[string][]byte) {
	a.t.Helper()
	untilTrue(a.t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
	names, read := a.server()
	if len(names) != len(want) {
		a.t.Errorf("the server has %q", names)
	}
	for name, body := range want {
		if got := read(name); !bytes.Equal(got, body) {
			a.t.Errorf("the server's %s has %d bytes, want %d; %s", name, len(got), len(body), a.rows())
		}
	}
}

// kept checks that name is set aside with size bytes for this reason, that the person
// can take it, and that the server and the folder have old.
func (a *offlineApp) kept(name, reason string, size int, old []byte) {
	a.t.Helper()
	untilTrue(a.t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 && a.spool.namesToShow.empty() })
	saves, err := a.spool.FailedSaves()
	if err != nil || len(saves) != 1 {
		a.t.Fatalf("set aside: %+v, %v; %s", saves, err, a.rows())
	}
	if f := saves[0]; f.Path != name || f.Kind != FailedKept || f.LastError != reason || f.Size != int64(size) {
		a.t.Errorf("listed as %q, %s, %d bytes, %q; want %q, %d bytes, %q", f.Path, f.Kind, f.Size, f.LastError, name, size, reason)
	}
	if got := a.volume(name); !bytes.Equal(got, old) {
		a.t.Errorf("the server has %d bytes, want the old %d", len(got), len(old))
	}
	a.holds(a.c, "after the stop", "/"+name, old, false)
}

// The program empties a file, writes a part of it and closes nothing yet. Its client
// has sent a COMMIT of its own. That part is small, or ends in the middle of a block,
// which counts as the end of a new file, but here a whole file is on the server.
func TestHalfASaveInPlaceIsNoEnd(t *testing.T) {
	eachStop(t, func(t *testing.T, a *offlineApp, how theStop) {
		old, body := patternedPayload(3<<20, 2), patternedPayload(3<<20, 3)
		a.onServer("/x", old)
		fh := a.emptied("x")
		a.write(fh, 0, body[:200_001], stOK)
		if st := a.c.commit(fh); st != stOK {
			t.Fatal(st)
		}
		a.stopAndStart(how)
		if how.kept { // the program goes on
			if save, ok := a.spool.LookupActive("x"); !ok || !save.over {
				t.Fatalf("the save is open again: %v; %s", ok, a.rows())
			}
			for off := 200_001; off < len(body); off += 256 << 10 {
				a.write(fh, off, body[off:min(off+256<<10, len(body))], stOK)
			}
			if st := a.c.commit(fh); st != stOK {
				t.Fatal(st)
			}
			a.ends(map[string][]byte{"x": body})
			return
		}
		a.kept("x", savedMaybeHalf, 200_001, old)
	})
}

// The same save with a new name before the stop. That a program moves a new file into
// place says that the file is whole. A person who renames a file while it is written
// says nothing.
func TestHalfASaveInPlaceWithANewName(t *testing.T) {
	for _, base := range []metadata.SpoolBase{
		{Kind: metadata.SpoolBaseReplace, Keep: true, Ino: 4242, MtimeNs: 1, CtimeNs: 2, Len: 3 << 20},
		{Kind: metadata.SpoolBasePresent, Ino: 4242, MtimeNs: 1, CtimeNs: 2, Len: 3 << 20},
		{Kind: metadata.SpoolBaseAbsent}, // a new file
	} {
		t.Run(base.Kind.String(), func(t *testing.T) {
			r := newCrashRig(t)
			e := r.createOver("x", base)
			r.write(e, 0, randomBytes(5, 2<<20))
			r.commit(e)
			r.rename(e, "x", "y")
			report := r.start(false)
			if finished := report.WritingResumed == 1; finished != (base.Kind == metadata.SpoolBaseAbsent) {
				t.Errorf("finished: %v, %+v", finished, report)
			}
		})
	}
}

// createOver is create of a save that replaces the file base of the server.
func (r *crashRig) createOver(name string, base metadata.SpoolBase) *SpoolEntry {
	r.t.Helper()
	probe := spoolBaseProbe(func(string) (metadata.SpoolBase, uint64) { return base, 7 })
	r.spool.baseProbe.Store(&probe)
	defer r.spool.baseProbe.Store(nil)
	return r.create(name)
}

// The disk of this Mac gets full in the middle. The program is told, closes its file, and
// the app stops before it gives the save up. No COMMIT, date or name makes it whole.
func TestSaveWithoutRoomIsSetAsideAfterEachStop(t *testing.T) {
	for what, after := range map[string]func(a *offlineApp, fh []byte){
		"nothing": func(*offlineApp, []byte) {},
		"a COMMIT": func(a *offlineApp, fh []byte) {
			if st := a.c.commit(fh); st != stOK {
				a.t.Fatal(st)
			}
		},
		"a COMMIT and a date": func(a *offlineApp, fh []byte) {
			if st := a.c.commit(fh); st != stOK {
				a.t.Fatal(st)
			}
			save, _ := a.spool.LookupActive("x")
			if done, err := save.setDate(time.Unix(1700000000, 0), true); !done || err != nil {
				a.t.Fatal(done, err)
			}
			a.spool.ended.flush()
		},
		"more bytes and a COMMIT": func(a *offlineApp, fh []byte) {
			a.write(fh, 2<<20, patternedPayload(99, 3), stOK)
			if st := a.c.commit(fh); st != stOK {
				a.t.Fatal(st)
			}
		},
	} {
		t.Run(what, func(t *testing.T) {
			eachStop(t, func(t *testing.T, a *offlineApp, how theStop) {
				old, body := patternedPayload(9000, 2), patternedPayload(2<<20, 3)
				a.onServer("/x", old)
				fh := a.emptied("x")
				a.write(fh, 0, body[:1<<20], stOK)
				flushes := countSyncs(t, &testMarkSync)
				a.full(func() { a.write(fh, 1<<20, body[1<<20:], stNoSpace) })
				if *flushes == 0 {
					t.Error("the program was told, and the disk does not know it")
				}
				after(a, fh)
				save, _ := a.spool.LookupActive("x")
				size := int(save.WrittenEnd())
				a.stopAndStart(how)
				a.kept("x", savedNoRoom, size, old)
			})
		})
	}
}

// The bytes come after all: the save is whole again, and a stop does not cost it.
func TestSaveThatFoundRoomLaterIsWhole(t *testing.T) {
	for what, last := range map[string]func(a *offlineApp, fh, body []byte){
		"the bytes come": func(a *offlineApp, fh, body []byte) { a.write(fh, 1<<20, body[1<<20:], stOK) },
		"the file is cut before them": func(a *offlineApp, fh, body []byte) {
			if !a.c.cutAt(fh, 1<<20) {
				a.t.Fatal(a.c.log)
			}
		},
	} {
		t.Run(what, func(t *testing.T) {
			a := startStoppableApp(t, false)
			body := patternedPayload(2<<20, 3)
			a.onServer("/x", patternedPayload(9000, 2))
			fh := a.emptied("x")
			a.write(fh, 0, body[:1<<20], stOK)
			a.full(func() { a.write(fh, 1<<20, body[1<<20:], stNoSpace) })
			last(a, fh, body)
			save, _ := a.spool.LookupActive("x")
			want := body[:save.WrittenEnd()]
			if done, err := save.setDate(time.Unix(1700000000, 0), true); !done || err != nil {
				t.Fatal(done, err)
			}
			if st := a.c.commit(fh); st != stOK {
				t.Fatal(st)
			}
			if done, err := save.setDate(time.Unix(1700000001, 0), true); !done || err != nil {
				t.Fatal(done, err)
			}
			a.spool.ended.flush()
			a.stopAndStart(theStop{})
			a.ends(map[string][]byte{"x": want})
		})
	}
}

// A WRITE can wait for room for hours, without an answer. A COMMIT of what came before
// it must not look like the end meanwhile, and a stop must know that more was coming.
func TestStopWhileAWriteWaitsForRoom(t *testing.T) {
	for _, kept := range []bool{false, true} {
		t.Run(fmt.Sprint("kept ", kept), func(t *testing.T) {
			deadline := capacityWaitDeadline
			capacityWaitDeadline = time.Hour
			t.Cleanup(func() { capacityWaitDeadline = deadline })
			r := newCrashRig(t)
			r.spool.capacity = 1 << 20
			body := randomBytes(6, 900_000)
			e := r.create("new.txt") // a new file of this size is believed after its COMMIT
			r.write(e, 0, body[:500_001])
			r.commit(e)
			r.spool.used.Store(r.spool.capacity)
			done := make(chan error, 1)
			go func() {
				_, err := e.WriteAt(body[500_001:], 500_001)
				done <- err
			}()
			untilTrue(t, "the WRITE waits", func() bool { return r.spool.StallWaiters() == 1 })
			r.commit(e)
			r.dated(e)
			was, spool := e.SpoolFilePath(), r.spool
			t.Cleanup(func() {
				spool.closed.Store(true)
				if err := <-done; err == nil || errors.Is(err, ErrSpoolFull) {
					t.Errorf("a WRITE that a quit ends: %v", err)
				}
			})
			if rec := recordOf(t, was); rec.Flags&recordAsked != 0 {
				t.Error("the COMMIT counts as the end")
			}
			report := r.start(kept)
			if (report.WritingResumed == 1) != kept || (report.SetAside == 1) == kept {
				t.Fatalf("%+v", report)
			}
			if !kept {
				r.wantAside("after the stop", "new.txt", 500_001)
				return
			}
			again, _ := r.spool.LookupActive("new.txt")
			if again.lastWrite.Store(time.Now().Add(-time.Hour)); again.finalizeIfIdle(time.Nanosecond) {
				t.Error("it was closed without the bytes that its client sends again")
			}
		})
	}
}

// Offline a save stays open, and only the word "closed" is written. Not for one that
// misses a part, and it is given up when the link is back.
func TestOfflineSaveWithoutRoom(t *testing.T) {
	for _, stop := range []bool{true, false} {
		t.Run(fmt.Sprint("stop ", stop), func(t *testing.T) {
			a := startStoppableApp(t, false)
			old, body := patternedPayload(9000, 2), patternedPayload(2<<20, 3)
			a.onServer("/x", old)
			fh := a.emptied("x")
			a.write(fh, 0, body[:1<<20], stOK)
			a.full(func() { a.write(fh, 1<<20, body[1<<20:], stNoSpace) }) // offline a WRITE waits
			a.offline()
			if st := a.c.commit(fh); st != stOK {
				t.Fatal(st)
			}
			save, _ := a.spool.LookupActive("x")
			save.lastWrite.Store(time.Now().Add(-time.Hour))
			a.spool.sweepOnce(time.Nanosecond)
			if rec := recordOf(t, save.SpoolFilePath()); rec.Flags&recordClosed != 0 {
				t.Error("the record says that the save was closed")
			}
			if stop {
				a.stopAndStart(theStop{})
				a.online()
				a.kept("x", savedNoRoom, 1<<20, old)
				return
			}
			a.online()
			a.ends(map[string][]byte{"x": old})
			a.holds(a.c, "at the end", "/x", old, true)
		})
	}
}

// Every way in which a save ends asks what it replaces: also when its program had got an
// error, and moved the part over the file all the same, or left its file open.
func TestPartOfAFileNeverReplacesTheWholeOne(t *testing.T) {
	part := patternedPayload(1<<20, 3)
	t.Run("moved over the file", func(t *testing.T) {
		a := startStoppableApp(t, false)
		old := patternedPayload(9000, 2)
		a.onServer("/x", old)
		a.uploads(false)
		fh := a.created("x.tmp")
		a.write(fh, 0, part, stOK)
		a.full(func() { a.write(fh, len(part), part, stNoSpace) })
		if !a.c.rename("/x.tmp", "/x") {
			t.Fatal(a.c.log)
		}
		a.uploads(true)
		a.ends(map[string][]byte{"x": old})
	})
	t.Run("a handle that is never closed", func(t *testing.T) {
		a := startStoppableApp(t, false)
		old := patternedPayload(9000, 2)
		a.onServer("/x", old)
		fh := a.emptied("x")
		a.write(fh, 0, part, stOK)
		a.full(func() { a.write(fh, len(part), part, stNoSpace) })
		save, _ := a.spool.LookupActive("x")
		save.mu.Lock()
		save.refcount++
		save.mu.Unlock()
		save.lastWrite.Store(time.Now().Add(-time.Hour))
		if !save.escalateIfStuck(time.Minute) {
			t.Error("it stays open")
		}
		a.ends(map[string][]byte{"x": old})
	})
	t.Run("a new file", func(t *testing.T) { // as on any disk: what fitted is there
		a := startStoppableApp(t, false)
		fh := a.created("new")
		a.write(fh, 0, part, stOK)
		a.full(func() { a.write(fh, len(part), part, stNoSpace) })
		a.ends(map[string][]byte{"new": part})
	})
}

// A power cut takes the row of a save in place. The row that is made again replaces the
// same file, and the new file still gets what that one had.
func TestLostRowOfASaveInPlace(t *testing.T) {
	base := metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Keep: true, Ino: 4242, MtimeNs: 11, CtimeNs: 22, Len: 3 << 20}
	r := newCrashRig(t)
	body := randomBytes(8, 1<<20)
	e := r.createOver("x", base)
	r.write(e, 0, body)
	r.commit(e)
	r.dated(e)
	r.loseRows(0, "x")
	r.otherBoot()
	if report := r.start(false); report.WritingResumed != 1 {
		t.Fatalf("%+v", report)
	}
	row := r.row("x")
	got, epoch, err := r.spool.Meta().DrainBase(row.ID)
	if err != nil || got != base || epoch != 7 {
		t.Errorf("the new row replaces %+v (epoch %d), %v; want %+v", got, epoch, err, base)
	}
	if again, _ := r.spool.LookupActive("x"); !again.over || !again.base.Keep {
		t.Errorf("the open save: over %v, %+v", again.over, again.base)
	}
	wantRow(t, r.closed("x"), metadata.DrainReady, body)
	// Half of such a save, without its date: not finished.
	r = newCrashRig(t)
	e = r.createOver("x", base)
	r.write(e, 0, body[:200_001])
	r.commit(e)
	r.loseRows(0, "x")
	r.otherBoot()
	r.start(false)
	r.wantAside("half", "x", 200_001)
}

// A program has a file open that this Mac saved in place since, so the file has another
// number on the server. After a crash with the mount still there the program goes on.
func TestOpenFileOfAFormerNumberSurvivesACrash(t *testing.T) {
	for _, direct := range []bool{false, true} {
		t.Run(fmt.Sprint("direct ", direct), func(t *testing.T) {
			a := startStoppableApp(t, direct)
			a.onServer("/x.txt", patternedPayload(9000, 1))
			a.onServer("/other.txt", patternedPayload(100, 9))
			a.known("x.txt")
			a.neverAgain("x.txt")
			number, open := a.c.named("before", "x.txt")
			var body []byte
			for i := range 2 {
				body = patternedPayload(8000+i, byte(i+2))
				a.saveOver("x.txt", body)
				a.ends(map[string][]byte{"x.txt": body, "other.txt": patternedPayload(100, 9)})
				a.neverAgain("x.txt")
			}
			check := func(when string) {
				t.Helper()
				if row := a.store.LookupByPath("x.txt"); row == nil || row.Inode == number {
					t.Fatalf("%s: the row is %+v, so this proves nothing", when, row)
				}
				for call, got := range a.c.numbers(open, false) {
					if got != number {
						t.Errorf("%s: %s says number %d, the file was opened as %d", when, call, got, number)
					}
				}
				if now, fh := a.c.named(when, "x.txt"); now != number || !bytes.Equal(fh, open) {
					t.Errorf("%s: the name has number %d and another handle: %v", when, now, !bytes.Equal(fh, open))
				}
				if got := a.read(open, len(body)); !bytes.Equal(got, body) {
					t.Errorf("%s: the open file has %d other bytes", when, len(got))
				}
			}
			check("before the crash")
			for n := range 2 {
				a.stopAndStart(theStop{kept: true})
				check(fmt.Sprintf("after crash %d", n+1))
			}
			// The program empties its file and writes it again through the old handle.
			last := patternedPayload(700, 7)
			if !a.c.cut(open) || !a.c.fill(open, last) {
				t.Fatal(a.c.log)
			}
			a.stopAndStart(theStop{kept: true}) // while it waits
			if got := a.read(open, len(last)); !bytes.Equal(got, last) {
				t.Errorf("a save that waits: the open file has %d other bytes", len(got))
			}
			a.ends(map[string][]byte{"x.txt": last, "other.txt": patternedPayload(100, 9)})
			// Without the mount every handle is new, and an old one leads nowhere.
			a.stopAndStart(theStop{})
			if fs, _, err := a.srv.Handler().FromHandle(open); err == nil {
				t.Errorf("a handle of a mount that is gone leads to %v", fs)
			}
		})
	}
}

func (a *offlineApp) read(fh []byte, size int) []byte {
	a.t.Helper()
	fs, parts, err := a.srv.Handler().FromHandle(fh)
	if err != nil {
		a.t.Errorf("the open file: %v", err)
		return nil
	}
	f, err := fs.OpenFile(filepath.Join(parts...), os.O_RDONLY, 0)
	if err != nil {
		a.t.Errorf("the open file: %v", err)
		return nil
	}
	defer f.Close()
	b := make([]byte, size+1)
	n, _ := f.ReadAt(b, 0)
	return b[:n]
}

// A save in place ends without its bytes, and its program does not stop: it writes on
// through the handle of the server's file. The old version stays whole. Another program
// can start the file again at once.
func TestProgramThatWritesOnAfterItsSaveEnded(t *testing.T) {
	const stStale = 70
	for what, want := range map[string]uint32{"given up": stNoSpace, "set aside": stStale} {
		t.Run(what, func(t *testing.T) {
			a := startStoppableApp(t, false)
			first := patternedPayload(2<<20, 1)
			a.onServer("/x", first)
			a.known("x")
			a.neverAgain("x")
			old, body := patternedPayload(3<<20, 2), patternedPayload(3<<20, 3)
			_, fh := a.c.lookup("/x")
			a.saveOver("x", old) // so the file has another number on the server than in the handle
			a.ends(map[string][]byte{"x": old})
			if !a.c.cut(fh) {
				t.Fatal(a.c.log)
			}
			a.write(fh, 0, body[:1<<20], stOK)
			a.full(func() { a.write(fh, 1<<20, body[1<<20:2<<20], stNoSpace) })
			if want == stStale {
				a.stopAndStart(theStop{kept: true})
			}
			untilTrue(t, "the save ends", func() bool { a.send(); return a.waiting() == 0 && a.spool.namesToShow.empty() })
			a.write(fh, 2<<20, body[2<<20:], want)
			a.write(fh, 1<<20, body[1<<20:2<<20], want)
			if a.c.cutAt(fh, 5) {
				t.Error("it could cut the old version")
			}
			a.serverHas(map[string][]byte{"x": old})
			if !a.c.cut(fh) || !a.c.fill(fh, body) {
				t.Fatal(a.c.log)
			}
			a.serverHas(map[string][]byte{"x": body})
		})
	}
	// Other files are not touched by it, and it ends.
	o := &endedOver{}
	same := func(a, b uint64) bool { return a == b }
	o.add(7, ErrSpoolFull)
	if o.refuses(8, false, same) != nil || o.refuses(7, false, same) == nil {
		t.Error("the wrong file is refused")
	}
	o.files[7] = endedOverFile{until: time.Now().Add(-time.Second), err: ErrSpoolFull}
	if o.refuses(7, false, same) != nil || o.some.Load() {
		t.Error("it never ends")
	}
}

// #226 with a kept mount: a set-aside save that made a new file, moved over the server's
// one or not. Its old handle leads nowhere, and no new save starts under the name.
func TestLateWriteToASetAsideSaveOfAKeptMount(t *testing.T) {
	for _, over := range []bool{false, true} {
		t.Run(fmt.Sprint("over ", over), func(t *testing.T) {
			a := startStoppableApp(t, false)
			var old []byte
			want := map[string][]byte{}
			if over {
				old = patternedPayload(9000, 2)
				want["a.mov"] = old
				a.onServer("/a.mov", old)
			}
			fh := a.created("a.tmp")
			body := patternedPayload(80<<10, 4)
			a.write(fh, 0, body, stOK)
			a.c.commit(fh)
			if !a.c.rename("/a.tmp", "/a.mov") {
				t.Fatal(a.c.log)
			}
			save, _ := a.spool.LookupActive("a.mov")
			f, err := os.OpenFile(save.SpoolFilePath(), os.O_RDWR, 0)
			if err != nil || setFileAttr(f, spoolRecordAttr, []byte("damaged")) != nil {
				t.Fatal(err)
			}
			f.Close()
			a.stopAndStart(theStop{kept: true})
			for _, when := range []string{"at once", "after the server was asked"} {
				if st, _ := a.c.call("WRITE", writeCallAt(fh, 0, []byte("late"))); st == stOK {
					t.Errorf("%s: a WRITE on the old handle was taken", when)
				}
				if _, ok := a.spool.LookupActive("a.mov"); ok {
					t.Errorf("%s: a new save was started", when)
				}
				untilTrue(t, "the name shows the server's file", func() bool { a.send(); return a.spool.namesToShow.empty() })
			}
			a.serverHas(want)
			if saves, err := a.spool.FailedSaves(); err != nil || len(saves) != 1 || saves[0].Size != int64(len(body)) {
				t.Errorf("set aside: %+v, %v", saves, err)
			}
		})
	}
}

// A database that has the tables of the set-aside files, or those of the begun uploads,
// but not both, opens. Nothing in it is lost, and there is one list of set-aside files:
// each file is in it once, after any number of starts.
func TestDatabaseWithATableMissingOpens(t *testing.T) {
	for what, gone := range map[string][]string{
		"no moves, stages and half-written files": {"TRIGGER half_written_whole", "TRIGGER half_written_told",
			"TABLE server_half_written", "TABLE spool_takeouts", "TABLE spool_takeout_folders", "TABLE drain_stage_dirs"},
		"no begun uploads": {"TABLE spool_sent_files"},
	} {
		t.Run(what, func(t *testing.T) {
			r := newCrashRig(t)
			body := randomBytes(9, 50_001)
			for _, name := range []string{"waits.mov", "writing.mov", "failed.mov"} {
				e := r.create(name)
				r.write(e, 0, body)
				r.commit(e)
				switch name {
				case "waits.mov":
					r.closed(name)
				case "failed.mov":
					if err := r.spool.Meta().SetAside(e.ID(), savedMaybeHalf); err != nil {
						t.Fatal(err)
					}
				}
			}
			nobody := filepath.Join(r.dir, "spool", SpoolFilesSubdir, "nobody")
			if err := os.WriteFile(nobody, body, 0o600); err != nil {
				t.Fatal(err)
			}
			for _, x := range gone {
				if _, err := r.store.DB().Exec("DROP " + x); err != nil {
					t.Fatal(err)
				}
			}
			for start := range 2 {
				r.start(false)
				requireOneList(t, r.spool, start)
			}
		})
	}
}

func requireOneList(t *testing.T, spool *SpoolStore, start int) {
	t.Helper()
	for _, name := range []string{"waits.mov", "writing.mov"} {
		if _, ok := spool.LookupActive(name); !ok {
			t.Errorf("start %d: %s does not wait any more", start, name)
		}
	}
	saves, err := spool.FailedSaves()
	if err != nil || len(saves) != 2 {
		t.Fatalf("start %d: the list has %+v, %v", start, saves, err)
	}
	for _, f := range saves {
		if f.Path != "failed.mov" && f.Path != "nobody" || (f.Kind == FailedKept) != (f.Path == "failed.mov") || f.Size == 0 {
			t.Errorf("start %d: listed %+v", start, f)
		}
	}
	status, err := BuildSpoolStatus(spool, nil)
	if err != nil || status.FailedFiles != 2 {
		t.Errorf("start %d: the menu counts %d failed files, %v", start, status.FailedFiles, err)
	}
}

// An ordinary quit, not a crash: the same save, closed in order. Bytes without a gap are
// not the end of a save over a whole file; the date that its program sets after them is.
func TestQuitInTheMiddleOfASaveInPlace(t *testing.T) {
	for what, tc := range map[string]struct {
		clean, commit, dated bool
		reason               string
		untold               bool // the service stops without a word about its volume
	}{
		"bytes":             {false, false, false, cutNotFinished, false},
		"a COMMIT":          {false, true, false, cutMaybeHalf, false},
		"a COMMIT and date": {false, true, true, "", false},
		"bytes, untold":     {false, false, false, savedNotFinished, true},
		"a COMMIT, untold":  {false, true, false, savedMaybeHalf, true},
		// The volume went away without force, so the program had closed the file.
		"closed": {true, true, false, "", false},
	} {
		t.Run(what, func(t *testing.T) {
			a := startStoppableApp(t, false)
			a.cfg.ExportMounted, a.forced, a.untold = nil, !tc.clean, tc.untold
			old, part := patternedPayload(3<<20, 2), patternedPayload(1<<20, 3)
			a.onServer("/x", old)
			fh := a.emptied("x")
			a.write(fh, 0, part, stOK)
			if tc.commit {
				if st := a.c.commit(fh); st != stOK {
					t.Fatal(st)
				}
			}
			if tc.dated {
				save, _ := a.spool.LookupActive("x")
				if done, err := save.setDate(time.Unix(1700000000, 0), true); !done || err != nil {
					t.Fatal(done, err)
				}
			}
			a.restart()
			if tc.reason == "" {
				a.ends(map[string][]byte{"x": part})
				return
			}
			a.kept("x", tc.reason, len(part), old)
		})
	}
	// A part found no room: also a program that closed its file did not save all of it.
	a := startStoppableApp(t, false)
	a.cfg.ExportMounted = nil
	old, body := patternedPayload(3<<20, 2), patternedPayload(1<<20, 3)
	a.onServer("/x", old)
	fh := a.emptied("x")
	a.write(fh, 0, body, stOK)
	a.full(func() { a.write(fh, 1<<20, body, stNoSpace) })
	a.restart()
	a.kept("x", savedNoRoom, len(body), old)
	// A small new file replaces nothing: it goes up once its program had closed it.
	a = startStoppableApp(t, false)
	a.forced = true
	fh = a.created("new")
	a.write(fh, 0, body, stOK)
	if st := a.c.commit(fh); st != stOK {
		t.Fatal(st)
	}
	a.restart()
	a.ends(map[string][]byte{"new": body})
}

// After a forced eject the app can live on: it asks about the uploads that wait. The part
// of a save in place must not go up then, when it was quiet for the usual time.
func TestForcedEjectWhileTheAppLivesOn(t *testing.T) {
	old, part := patternedPayload(3<<20, 2), patternedPayload(1<<20, 3)
	for what, tc := range map[string]struct {
		more   func(a *offlineApp, fh []byte)
		reason string
	}{
		"bytes": {func(*offlineApp, []byte) {}, cutNotFinished},
		"a COMMIT": {func(a *offlineApp, fh []byte) {
			if st := a.c.commit(fh); st != stOK {
				a.t.Fatal(st)
			}
		}, cutMaybeHalf},
		"no room": {func(a *offlineApp, fh []byte) {
			a.full(func() { a.write(fh, 1<<20, part, stNoSpace) })
		}, savedNoRoom},
	} {
		t.Run(what, func(t *testing.T) {
			a := startStoppableApp(t, false)
			a.onServer("/x", old)
			fh := a.emptied("x")
			a.write(fh, 0, part, stOK)
			tc.more(a, fh)
			a.srv.Handler().VolumeLeft(false)
			if _, ok := a.spool.LookupActive("x"); ok {
				t.Error("the save is still open")
			}
			a.kept("x", tc.reason, len(part), old)
			if used := a.spool.used.Load(); used != 0 {
				t.Errorf("%d bytes still count as waiting", used)
			}
			a.stopAndStart(theStop{})
			a.kept("x", tc.reason, len(part), old)
		})
	}
	// A save that ended, one into a new file, and any save after an eject without force.
	a := startStoppableApp(t, false)
	a.onServer("/dated", old)
	a.onServer("/closed", old)
	fh := a.created("new")
	a.write(fh, 0, part, stOK)
	if st := a.c.commit(fh); st != stOK {
		t.Fatal(st)
	}
	fh = a.emptied("dated")
	a.write(fh, 0, part, stOK)
	if st := a.c.commit(fh); st != stOK {
		t.Fatal(st)
	}
	save, _ := a.spool.LookupActive("dated")
	if done, err := save.setDate(time.Unix(1700000000, 0), true); !done || err != nil {
		t.Fatal(done, err)
	}
	a.srv.Handler().VolumeLeft(false)
	a.write(a.emptied("closed"), 0, part, stOK)
	a.srv.Handler().VolumeLeft(true)
	a.ends(map[string][]byte{"new": part, "dated": part, "closed": part})
}

// A save was set aside, and the server is asked which version its name shows now. A program
// that opens the file in that moment waits. It got an input/output error.
func TestAProgramWaitsForTheNameOfASetAsideSave(t *testing.T) {
	old, part := patternedPayload(200_000, 2), patternedPayload(1<<20, 3)
	for name, tc := range map[string]struct {
		do   func(a *offlineApp, fh []byte) uint32
		long bool // the answer takes longer than one call waits
		open bool // nothing holds the name; the server is only not asked yet
		want uint32
	}{
		"a read": {func(a *offlineApp, fh []byte) uint32 {
			st, body := a.c.readBy(fh)
			if st == stOK && !bytes.Equal(body, old) {
				a.t.Errorf("it read %d bytes, not the old version", len(body))
			}
			return st
		}, false, false, stOK},
		"a read, and a slow answer": {func(a *offlineApp, fh []byte) uint32 { st, _ := a.c.readBy(fh); return st }, true, false, stOK},
		"a save by rename": {func(a *offlineApp, _ []byte) uint32 {
			if !a.c.save("/x.tmp", part) || !a.c.rename("/x.tmp", "/x") {
				return 1
			}
			return stOK
		}, false, true, stOK},
		"a new file at the name": {func(a *offlineApp, _ []byte) uint32 {
			a.c.end = time.Now()
			return map[bool]uint32{true: stOK, false: stJukebox}[a.c.save("/x", part)]
		}, false, true, stJukebox},
		"a write into it": {func(a *offlineApp, fh []byte) uint32 {
			st, _ := a.c.call("WRITE", writeCallAt(fh, 0, []byte("NEW")))
			return st
		}, false, false, stOK},
		"a write, and nobody has asked": {func(a *offlineApp, fh []byte) uint32 { return a.c.writeOnceAt(fh, 0, []byte("NEW")) }, false, true, stJukebox},
		"a read offline": {func(a *offlineApp, fh []byte) uint32 {
			a.offline()
			began := time.Now()
			st, _ := a.c.readBy(fh)
			if took := time.Since(began); took > time.Second {
				a.t.Errorf("offline nobody can answer, and the program waited %v", took)
			}
			return st
		}, true, false, stIO},
	} {
		t.Run(name, func(t *testing.T) {
			a := startStoppableApp(t, false)
			a.onServer("/x", old)
			a.write(a.emptied("x"), 0, part, stOK)
			a.srv.Handler().VolumeLeft(false)
			a.kept("x", cutNotFinished, len(part), old)
			a.srv.Handler().VolumeMounted() // the program has it open on the next mount
			saves, _ := a.spool.FailedSaves()
			_, fh := a.c.lookup("/x")
			// The moment again: the name is blocked, and something else holds it, so the
			// server cannot be asked yet.
			op := a.drainer.onDrainAdmission("x")
			if op == nil {
				t.Fatal("the name is held")
			}
			a.spool.blockHeld("x", saves[0].row.ID)
			a.spool.namesToShow.add("x", saves[0].row.ID)
			free := 300 * time.Millisecond
			if tc.long {
				free = shownWait + 500*time.Millisecond
			}
			if tc.open {
				op.finish(nil)
			}
			answered := make(chan struct{})
			time.AfterFunc(free, func() {
				if !tc.open {
					op.finish(nil)
				}
				a.drainer.showServerNames()
				close(answered)
			})
			st := tc.do(a, fh)
			if tc.want != stIO && slices.ContainsFunc(a.c.log, func(l string) bool { return strings.Contains(l, "-> 5 (") }) {
				t.Errorf("an input/output error: %s", strings.Join(a.c.log, " | "))
			}
			if st != tc.want {
				t.Errorf("the answer is %d, want %d: %s", st, tc.want, strings.Join(a.c.log, " | "))
			}
			<-answered
		})
	}
}

// What else can happen to a save in place around a stop.
func TestSaveInPlaceAndAStop(t *testing.T) {
	old, body := patternedPayload(9000, 2), patternedPayload(2<<20, 3)
	// aside leaves x with its old version and a part of a save that is set aside.
	aside := func(a *offlineApp) {
		a.onServer("/x", old)
		fh := a.emptied("x")
		a.write(fh, 0, body[:1<<20], stOK)
		a.stopAndStart(theStop{})
		a.kept("x", savedNotFinished, 1<<20, old)
	}
	listed := func(a *offlineApp, when string) {
		saves, err := a.spool.FailedSaves()
		if err != nil || len(saves) != 1 || saves[0].Kind != FailedKept || saves[0].Size != 1<<20 || saves[0].Path != "x" {
			a.t.Errorf("%s: set aside: %+v, %v", when, saves, err)
		}
	}
	t.Run("saved again, then deleted", func(t *testing.T) {
		a := startStoppableApp(t, false)
		aside(a)
		again := patternedPayload(7000, 5)
		a.saveOver("x", again)
		a.serverHas(map[string][]byte{"x": again})
		listed(a, "after a new save")
		a.stopAndStart(theStop{})
		a.serverHas(map[string][]byte{"x": again})
		listed(a, "after a start")
		if st := a.c.remove("/x"); st != stOK {
			t.Fatal(st)
		}
		a.serverHas(map[string][]byte{})
		listed(a, "after a delete")
	})
	t.Run("a new save finds no room", func(t *testing.T) {
		a := startStoppableApp(t, false)
		aside(a)
		fh := a.emptied("x")
		a.write(fh, 0, body[:4096], stOK)
		a.full(func() { a.write(fh, 4096, body[4096:9000], stNoSpace) })
		a.serverHas(map[string][]byte{"x": old})
		a.holds(a.c, "given up", "/x", old, true)
		listed(a, "after the new save was given up")
	})
	t.Run("a part is missing and the file gets a new name", func(t *testing.T) {
		a := startStoppableApp(t, false)
		a.onServer("/x", old)
		fh := a.emptied("x")
		a.write(fh, 0, body[:1<<20], stOK)
		a.full(func() { a.write(fh, 1<<20, body[1<<20:], stNoSpace) })
		if !a.c.rename("/x", "/y") {
			t.Fatal(a.c.log)
		}
		a.stopAndStart(theStop{})
		a.kept("y", savedNoRoom, 1<<20, old)
		a.serverHas(map[string][]byte{"y": old})
	})
	t.Run("a teammate changes the file while the app is off", func(t *testing.T) {
		a := startStoppableApp(t, false)
		a.onServer("/x", old)
		a.uploads(false)
		a.saveOver("x", body)
		save, _ := a.spool.LookupActive("x")
		if done, err := save.setDate(time.Unix(1700000000, 0), true); !done || err != nil {
			t.Fatal(done, err)
		}
		a.spool.ended.flush()
		theirs := patternedPayload(6000, 7)
		overwrite(t, filepath.Join(a.nas, "x"), theirs, false)
		a.stopAndStart(theStop{machine: true})
		a.staysTheirs(theirs, body)
	})
	t.Run("finished offline, and killed there", func(t *testing.T) {
		a := startStoppableApp(t, false)
		a.onServer("/x", old)
		a.offline()
		a.saveOver("x", body)
		save, _ := a.spool.LookupActive("x")
		save.lastWrite.Store(time.Now().Add(-time.Hour))
		a.spool.sweepOnce(time.Nanosecond)
		a.stopAndStart(theStop{})
		a.holds(a.c, "offline after the kill", "/x", body, false)
		a.online()
		a.ends(map[string][]byte{"x": body})
	})
}
