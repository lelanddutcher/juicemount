//go:build linux || darwin

package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

// Who may free the blocks of a save, and what the database, the entry and the upload say
// about its hidden file at each moment (front.go).

const (
	fitsRoom = int64(28) << 20
	fits     = 22 << 20 // it fits in fitsRoom, and leaves the room short
)

// room changes the room while the app runs. It is at most 1 GiB.
func (a *offlineApp) room(bytes int64) { a.spool.capCeiling.Store(bytes) }

func roomApp(t *testing.T, direct bool, bytes int64) *offlineApp {
	t.Helper()
	was := roomPatience
	t.Cleanup(func() { roomPatience = was })
	roomPatience = 500 * time.Millisecond
	noFrontSteps(t)
	a := startStoppableApp(t, direct)
	capacityWaitDeadline = time.Minute // startStoppableApp puts it back
	a.room(bytes)
	return a
}

func eachRoom(t *testing.T, bytes int64, run func(t *testing.T, a *offlineApp)) {
	for what, direct := range map[string]bool{"fuse": false, "direct": true} {
		t.Run(what, func(t *testing.T) { run(t, roomApp(t, direct, bytes)) })
	}
}

// allSentSoon is allSent for a save that must not wait for anything but its upload.
func (a *offlineApp) allSentSoon(want map[string][]byte) {
	a.t.Helper()
	for end := time.Now().Add(25 * time.Second); a.waiting() != 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			a.t.Fatalf("the upload does not end, %d bytes of the room are taken; %s", a.spool.used.Load(), a.rows())
		}
		a.send()
	}
	if failed := a.failedRows(); failed != "" {
		a.t.Fatalf("a good save is set aside: %s", failed)
	}
	a.allSent(want)
}

// moverStopsAt holds the mover the first time that it comes to step, until release.
func (a *offlineApp) moverStopsAt(step string) (came *atomic.Bool, release func()) {
	came = new(atomic.Bool)
	goOn := make(chan struct{})
	release = sync.OnceFunc(func() { close(goOn) })
	a.t.Cleanup(release)
	at := func(now string, _ *SpoolEntry) {
		if now == step && !came.Swap(true) {
			select {
			case <-goOn:
			case <-time.After(20 * time.Second):
			}
		}
	}
	testFrontStep.Store(&at)
	return came, release
}

// shortSteps: a save in parts holds its lock in some steps, and then what comes in the step
// can only end after it.
func shortSteps(t *testing.T) {
	was := stepWait
	stepWait = 1500 * time.Millisecond
	t.Cleanup(func() { stepWait = was })
	noUploadSteps(t)
}

// The mover has chosen a save, and waits. The save ends, and its upload reads the local
// copy from the start to the end. The mover must not free a block of it.
func TestSaveEndsWhileItsMoverWaits(t *testing.T) {
	body := patternedPayload(fits, 1)
	for _, step := range []string{"chosen", "announced", "made"} {
		t.Run(step, func(t *testing.T) {
			shortSteps(t)
			eachRoom(t, fitsRoom, func(t *testing.T, a *offlineApp) {
				came, release := a.moverStopsAt(step)
				fh := a.created("x.mov")
				a.uploads(false)
				a.put(fh, 0, body)
				if a.c.commit(fh) != stOK {
					t.Fatal(a.c.log)
				}
				untilTrue(t, "the mover comes to "+step, came.Load)
				e, _ := a.spool.LookupActive("x.mov")
				a.atStep("x.mov", "send", func() {
					release()
					for end := time.Now().Add(time.Second); e.MovedBytes() == 0 && time.Now().Before(end); {
						time.Sleep(5 * time.Millisecond)
					}
				})
				time.AfterFunc(time.Second, release) // an upload can wait for the mover
				a.uploads(true)
				a.allSentSoon(map[string][]byte{"x.mov": body})
			})
		})
	}
}

// The same without a pause: the mover waits for a place among real uploads of other large
// files, and the save ends in that time.
func TestSaveEndsBesideABacklog(t *testing.T) {
	const others, each, late = 5, 18 << 20, 2 << 20
	t.Setenv("JM_FUSE_DATA_GATE", "4") // two places for uploads, and the mover needs one
	body, other := patternedPayload(fits, 1), patternedPayload(each, 2)
	eachRoom(t, fits+others*each+8<<20, func(t *testing.T, a *offlineApp) {
		want := map[string][]byte{"x.mov": body}
		a.uploads(false)
		for i := range others {
			name := fmt.Sprintf("other-%d.mov", i)
			if !a.c.save("/"+name, other) {
				t.Fatal(a.c.log)
			}
			want[name] = other
		}
		a.spool.sweepOnce(0)
		fh := a.created("x.mov")
		a.room(1 << 30) // the room is short from the last WRITEs on
		a.put(fh, 0, body[:fits-late])
		a.uploads(true)
		a.drainer.wakeNonBlocking()
		time.Sleep(20 * time.Millisecond) // the uploads have their places
		a.room(fits + others*each + 8<<20)
		a.spool.wakeFronts()
		a.put(fh, fits-late, body[fits-late:])
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.allSentSoon(want)
	})
}

// The hidden file is announced, and then it is not made, or its number is not noted. The
// save ends before the mover tries again. It fits in the room, so all of it is here.
func TestHiddenFileIsNotMadeAtOnce(t *testing.T) {
	body := patternedPayload(fits, 1)
	for i, how := range []string{"no link", "the number is not noted"} {
		for k, order := range []string{"in order", "a block again"} { // the second has no running checksum
			if raceEnabled && i != k {
				continue
			}
			t.Run(how+"/"+order, func(t *testing.T) {
				eachRoom(t, fitsRoom, func(t *testing.T, a *offlineApp) {
					var failed, back atomic.Bool
					sql := func(q string) {
						if _, err := a.store.DB().Exec(q); err != nil {
							t.Error(err)
						}
					}
					at := func(step string, _ *SpoolEntry) {
						if step != "announced" || failed.Swap(true) {
							return
						}
						if how == "no link" {
							a.link(false)
							time.AfterFunc(150*time.Millisecond, func() { a.link(true); back.Store(true) })
							return
						}
						sql(`CREATE TRIGGER no_number BEFORE UPDATE OF ino ON spool_fronts BEGIN SELECT RAISE(FAIL,'the disk is busy'); END`)
						time.AfterFunc(700*time.Millisecond, func() { sql(`DROP TRIGGER no_number`); back.Store(true) })
					}
					testFrontStep.Store(&at)
					fh := a.created("x.mov")
					a.uploads(false)
					a.put(fh, 0, body)
					if order != "in order" {
						a.put(fh, 0, body[:4096])
					}
					if a.c.commit(fh) != stOK {
						t.Fatal(a.c.log)
					}
					untilTrue(t, "the hidden file is not made", failed.Load)
					a.spool.sweepOnce(0) // the save ends
					untilTrue(t, "the fault is over", back.Load)
					a.uploads(true)
					a.allSentSoon(map[string][]byte{"x.mov": body})
				})
			})
		}
	}
}

// The same faults while the program goes on: the next try of the mover works. In between a
// teammate can have renamed the folder, and then the name of the hidden file is no good.
func TestHiddenFileIsMadeAtTheNextTry(t *testing.T) {
	body := patternedPayload(testLarge, 1)
	for _, how := range []string{"no link", "the number is not noted", "another folder"} {
		t.Run(how, func(t *testing.T) {
			eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
				was := frontRetryWait
				frontRetryWait = 50 * time.Millisecond
				defer func() { a.stop(); a.run(); frontRetryWait = was }()
				var failed atomic.Bool
				at := func(step string, _ *SpoolEntry) {
					if step != "announced" || failed.Swap(true) {
						return
					}
					db := a.store.DB()
					var err error
					switch how {
					case "no link":
						a.link(false)
						time.AfterFunc(100*time.Millisecond, func() { a.link(true) })
					case "the number is not noted":
						_, err = db.Exec(`CREATE TRIGGER no_number BEFORE UPDATE OF ino ON spool_fronts BEGIN SELECT RAISE(FAIL,'the disk is busy'); END`)
						time.AfterFunc(200*time.Millisecond, func() { _, _ = db.Exec(`DROP TRIGGER no_number`) })
					default: // as a rename of the folder that this Mac does not know of yet
						_, err = db.Exec(`UPDATE spool_fronts SET stage='gone/'||stage`)
					}
					if err != nil {
						t.Error(err)
					}
				}
				testFrontStep.Store(&at)
				fh := a.created("x.mov")
				if !a.c.fill(fh, body) { // more than the room: it ends only when the mover goes on
					t.Fatal(a.c.log)
				}
				if !failed.Load() {
					t.Fatal("the hidden file was made at once")
				}
				untilTrue(t, "the upload ends", func() bool { a.send(); return a.waiting() == 0 })
				if got, _ := a.serverFile("x.mov"); !bytes.Equal(got, body) {
					t.Errorf("the server has %d bytes, want %d", len(got), len(body))
				}
			})
		})
	}
}

// Everything that can happen to a save while the mover waits for the server is looked at
// again in the step that gives it its hidden file.
func TestWhoGetsAHiddenFile(t *testing.T) {
	a := roomApp(t, false, 1<<30)
	a.uploads(false)
	fh := a.created("x.mov")
	a.put(fh, 0, patternedPayload(20<<20, 1))
	e, ok := a.spool.LookupActive("x.mov")
	if !ok {
		t.Fatal(a.rows())
	}
	id, name := e.ID(), e.NFSPath()
	refused := func(what string) {
		t.Helper()
		if _, err := e.announceFront(id, name, "front"); !errors.Is(err, errSaveChanged) {
			t.Errorf("%s: %v", what, err)
		}
		if f, err := a.spool.meta.Fronts(); err != nil || len(f) != 0 || e.frontNow() != nil {
			t.Errorf("%s: it has a hidden file: %+v, %v, %v", what, f, e.frontNow(), err)
		}
	}
	set := func(what *bool, to bool) {
		e.mu.Lock()
		defer e.mu.Unlock()
		*what = to
	}
	for what, state := range map[string]*bool{"it has ended": &e.closed, "the app quits": &e.shutdownSealed} {
		set(state, true)
		refused(what)
		set(state, false)
	}
	e.retired.Store(true)
	refused("it is gone")
	e.retired.Store(false)
	done := a.spool.fronts.whole.add(e.spoolFile)
	refused("an upload reads it")
	done()
	id++
	refused("it has another number")
	id--
	name = "y.mov"
	refused("it has another name")
	name = "x.mov"
	if _, err := e.announceFront(id, name, "front"); err != nil {
		t.Fatal(err)
	}
	if f, found, err := a.spool.meta.Front(e.spoolFile); err != nil || !found || e.frontNow() == nil || f.Ino != 0 {
		t.Fatalf("no hidden file: %+v, %v, %v", f, found, err)
	}

	// It has one now, and ends: the rest is for its upload.
	a.spool.sweepOnce(0)
	if !e.IsClosed() {
		t.Fatal("the save is open")
	}
	if n, err := a.drainer.movePiece(a.drainer.nsRoute(), e, frontAlign, nil); n != 0 || !errors.Is(err, errSaveChanged) {
		t.Errorf("the mover took %d bytes of a save that has ended, %v", n, err)
	}
}

// The hidden file is announced, the program cuts the file to nothing, and the app dies
// before the record of the local copy is written. The save goes on, and its upload ends.
func TestEmptiedSaveKeepsItsNote(t *testing.T) {
	body := patternedPayload(1<<20, 1)
	eachRoom(t, fitsRoom, func(t *testing.T, a *offlineApp) {
		dead := a.diesAt("announced 1")
		fh := a.created("x.mov")
		a.uploads(false)
		a.put(fh, 0, patternedPayload(fits, 2))
		untilTrue(t, "the mover has stopped", dead.Load)
		if !a.c.cutAt(fh, 0) {
			t.Fatal(a.c.log)
		}
		e, _ := a.spool.LookupActive("x.mov")
		if err := unix.Removexattr(e.spoolFile, spoolRecordAttr); err != nil {
			t.Fatal(err)
		}
		a.stopAndStart(theStop{kept: true})
		a.put(fh, 0, body)
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.uploads(true)
		a.allSentSoon(map[string][]byte{"x.mov": body})
	})
}

// The program was not done: a WRITE comes for a large save while its upload is at step. It
// changes the start, which is only in the hidden file, and adds an end, which the mover
// sends up at once.
func TestWriteAtEachStepOfTheEndOfALargeSave(t *testing.T) {
	const more = 6 << 20
	first := patternedPayload(testLarge, 1)
	final := append(bytes.Clone(first), patternedPayload(more, 3)...)
	copy(final, patternedPayload(300_000, 4))
	for i, step := range []string{"begin", "opening", "send", "sent", "dated", "naming", "named", "ending"} {
		t.Run(step, func(t *testing.T) {
			shortSteps(t)
			for k, direct := range []bool{false, true} {
				if raceEnabled && (i+k)%2 != 0 {
					continue
				}
				t.Run(fmt.Sprintf("direct=%v", direct), func(t *testing.T) {
					a := smallRoomApp(t, direct)
					fh := a.created("x.mov")
					a.uploads(false)
					a.put(fh, 0, first)
					a.movedAlready("x.mov")
					came, done := a.atStep("x.mov", step, func() {
						c := a.dial()
						_, _, start := c.writeAt(fh, 0, final[:300_000])
						_, _, end := c.writeAt(fh, testLarge, final[testLarge:])
						if !start || !end {
							t.Errorf("WRITE: %v", c.log)
						}
						e, ok := a.spool.LookupActive("x.mov")
						for end := time.Now().Add(1500 * time.Millisecond); ok && time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
							e.mu.RLock()
							up := sharedBytes(e.movedLocked(), testLarge, testLarge+more)
							e.mu.RUnlock()
							if up == more {
								break
							}
						}
					})
					a.uploads(true)
					a.send()
					untilTrue(t, "the upload comes to "+step, came.Load)
					<-done
					if a.c.commit(fh) != stOK {
						t.Fatal(a.c.log)
					}
					a.allSent(map[string][]byte{"x.mov": final})
				})
			}
		})
	}
}

// The upload of a large save has begun, and waits for its place. A WRITE takes the save
// back, into a range whose blocks were freed. The old upload comes to its place, and must
// not free the blocks again.
func TestLateUploadOfALargeSave(t *testing.T) {
	first := patternedPayload(testLarge, 1)
	final := append(patternedPayload(300_000, 4), first[300_000:]...)
	noUploadSteps(t)
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		fh := a.created("x.mov")
		a.uploads(false)
		a.put(fh, 0, first)
		a.movedAlready("x.mov")
		came, done := a.atStep("x.mov", "begin", func() { a.put(fh, 0, final[:300_000]) })
		a.uploads(true)
		a.send()
		untilTrue(t, "the upload has begun", came.Load)
		<-done
		time.Sleep(200 * time.Millisecond)
		a.holds(a.c, "after the old upload", "/x.mov", final, false)
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.allSent(map[string][]byte{"x.mov": final})
	})
}

// An ordinary upload reads the local copy when the save gets another name, and a WRITE
// comes. The save goes on, and the room is short. No block may go before the old upload
// has stopped to read.
func TestNoBlockGoesUnderAnUpload(t *testing.T) {
	body := patternedPayload(fits, 1)
	final := append(bytes.Clone(body), patternedPayload(1<<20, 3)...)
	noUploadSteps(t)
	eachRoom(t, 1<<30, func(t *testing.T, a *offlineApp) {
		fh := a.created("x.mov")
		a.uploads(false)
		a.put(fh, 0, body)
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		var under atomic.Int64
		came, done := a.atStep("x.mov", "send", func() {
			c := a.dial()
			if !c.rename("/x.mov", "/y.mov") {
				t.Errorf("rename: %v", c.log)
			}
			if _, _, ok := c.writeAt(fh, fits, final[fits:]); !ok {
				t.Errorf("WRITE: %v", c.log)
			}
			a.room(fitsRoom)
			if e, ok := a.spool.LookupActive("y.mov"); ok && !e.IsClosed() {
				time.Sleep(4 * frontPoll)
				under.Store(e.MovedBytes())
			} else {
				t.Error("the save does not go on")
			}
		})
		a.uploads(true)
		a.send()
		untilTrue(t, "the upload reads the local copy", came.Load)
		<-done
		if n := under.Load(); n != 0 {
			t.Errorf("%d bytes of the local copy were freed under its upload", n)
		}
		a.c.commit(fh)
		a.allSentSoon(map[string][]byte{"y.mov": final})
	})
}

// A save gets its hidden file only while it is written, for the database too.
func TestEndedSaveGetsNoHiddenFile(t *testing.T) {
	a := roomApp(t, false, 1<<30)
	fh := a.created("x.mov")
	a.uploads(false)
	a.put(fh, 0, patternedPayload(1<<20, 1))
	a.c.commit(fh)
	a.spool.sweepOnce(0)
	rows, err := a.spool.Meta().ListAll()
	if err != nil || len(rows) != 1 || rows[0].DrainState != metadata.DrainReady {
		t.Fatalf("%v; %s", err, a.rows())
	}
	if err := a.spool.Meta().AnnounceFront(rows[0].ID, rows[0].SpoolFile, "front"); err == nil {
		t.Error("a save that waits for its upload got a hidden file")
	}
}

// The power takes the number of the hidden file from the database. The record of the local
// copy has it, and "Save to this Mac" goes by that.
func TestNumberOfTheHiddenFileIsLost(t *testing.T) {
	body := patternedPayload(testLarge, 1)
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		size := a.halfUp(body)
		if _, err := a.store.DB().Exec(`UPDATE spool_fronts SET ino=0`); err != nil {
			t.Fatal(err)
		}
		if f, err := a.spool.FailedSaves(); err != nil || len(f) != 1 || f[0].OnServer == 0 {
			t.Errorf("the list does not know the part on the server: %+v, %v", f, err)
		}
		res, err := a.spool.TakeOutKept(t.TempDir(), "Studio", keptAt)
		if err != nil || len(res.Saved) != 1 {
			t.Fatalf("%+v, %v", res, err)
		}
		if got, err := os.ReadFile(res.Saved[0].File); err != nil || !bytes.Equal(got, body[:size]) {
			t.Errorf("the file on this Mac has %d bytes and is not the save, %v", len(got), err)
		}
	})
}
