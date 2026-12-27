//go:build linux || darwin

package nfs

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// The tests of front_early.go run the app with the times of the product: a save ends 5 s
// after a COMMIT, and one that waits for its name after 45 s. They do not wait so long.
// They move the last WRITE of a save into the past (silentFor).

const (
	usualIdle = 30 * time.Second
	early     = 6 * time.Second  // more than the 5 s after a COMMIT
	notYet    = 44 * time.Second // less than the 45 s
	nameTime  = 46 * time.Second
)

func pauseApp(t *testing.T, direct bool) *offlineApp {
	t.Helper()
	noFrontSteps(t)
	a := startStoppableApp(t, direct)
	a.stop()
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "30")
	a.run()
	return a
}

func eachPauseApp(t *testing.T, run func(t *testing.T, a *offlineApp)) {
	for what, direct := range map[string]bool{"fuse": false, "direct": true} {
		t.Run(what, func(t *testing.T) { run(t, pauseApp(t, direct)) })
	}
}

func (a *offlineApp) save(name string) *SpoolEntry {
	a.t.Helper()
	e, ok := a.spool.LookupActive(name)
	if !ok {
		a.t.Fatalf("%s does not wait on this Mac; %s", name, a.rows())
	}
	return e
}

// silentFor: the last WRITE of the save came so long ago.
func silentFor(e *SpoolEntry, d time.Duration) { e.lastWrite.Store(time.Now().Add(-d)) }

// committed writes body at off and sends the COMMIT that a flush of the program brings.
func (a *offlineApp) committed(fh []byte, off int, body []byte) {
	a.t.Helper()
	a.put(fh, off, body)
	if a.c.commit(fh) != stOK {
		a.t.Fatal(a.c.log)
	}
}

// teammateSees looks at name on the server all the time, as a second Mac does. It fails the
// test when that Mac sees anything but one of the versions. None: no file. It returns the
// sizes that were seen.
func (a *offlineApp) teammateSees(name string, versions ...[]byte) (stop func() []int) {
	done, end := make(chan struct{}), make(chan struct{})
	var seen []int
	go func() {
		defer close(done)
		for {
			if got, there := a.atName(name); there {
				if !slices.Contains(seen, len(got)) {
					seen = append(seen, len(got))
				}
				if !slices.ContainsFunc(versions, func(v []byte) bool { return bytes.Equal(v, got) }) {
					if _, there := a.atName(name); there { // else it went between the two looks
						a.t.Errorf("a teammate sees %d bytes of %s that are no version of it", len(got), name)
						return
					}
				}
			}
			select {
			case <-end:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	over := sync.OnceFunc(func() { close(end); <-done })
	a.t.Cleanup(over)
	return func() []int { over(); return seen }
}

// atName reads the server's file at name. While the link is cut nobody sees it change.
func (a *offlineApp) atName(name string) (body []byte, there bool) {
	if a.cl != nil {
		if !slices.Contains(a.cl.listNames(""), name) {
			return nil, false
		}
		body, _ = a.cl.fileBytes(name)
		return body, true
	}
	if a.cut.Load() {
		return nil, false
	}
	body, err := os.ReadFile(filepath.Join(a.nas, name))
	return body, err == nil
}

// sentBytes counts what goes into hidden files.
func (a *offlineApp) sentBytes() *atomic.Int64 {
	var n atomic.Int64
	count := func(step string, e *SpoolEntry) {
		if step == "sent" { // f.step is held, e.mu is not
			e.mu.RLock()
			n.Add(extentBytes(e.front.sending))
			e.mu.RUnlock()
		}
	}
	testFrontStep.Store(&count)
	return &n
}

// allUp waits until all that the save has is in its hidden file.
func (a *offlineApp) allUp(e *SpoolEntry) {
	a.t.Helper()
	untilTrue(a.t, "the bytes of the save go up ahead of its name", func() bool { return e.MovedBytes() == e.WrittenEnd() })
}

// wholeHere checks that this Mac has every block of the save, so that a read needs no link.
func (a *offlineApp) wholeHere(e *SpoolEntry) {
	a.t.Helper()
	e.mu.RLock()
	away, freed := extentBytes(e.awayLocked()), extentBytes(e.freed)
	e.mu.RUnlock()
	if away != 0 || freed != 0 {
		a.t.Errorf("%d bytes of the save are only on the server, and %d have no block here, though there is room", away, freed)
	}
	f, err := os.Open(e.spoolFile)
	if err != nil {
		a.t.Fatal(err)
	}
	defer f.Close()
	if holes := holesOf(f, e.WrittenEnd()); len(holes) != 0 {
		a.t.Errorf("the local copy has holes: %v", holes)
	}
}

// readHere checks that no read of the save opened its hidden file: the bytes that went up
// ahead are here too. (The stand-in of the server answers such a read without a link.)
func (a *offlineApp) readHere(e *SpoolEntry) {
	a.t.Helper()
	f := e.frontNow()
	if f == nil {
		a.t.Fatal("the save has no hidden file")
	}
	f.readMu.Lock()
	defer f.readMu.Unlock()
	if f.r != nil {
		a.t.Error("a read went to the server for bytes that are on this Mac")
	}
}

// flushes are the two places at which a program can flush its file before it pauses. In the
// middle of a block macOS sends that block half full, as it does at a close.
var flushes = map[string]int{"at the end of a block": testHalf, "in the middle of a block": testHalf - 1000}

// A program writes half of a large new file, flushes it, pauses for 40 s and writes the
// rest. No teammate sees the half. The bytes go up in the pause, and none goes up twice.
// This Mac shows the file all the time and reads it from its own disk.
func TestPauseInALargeSaveShowsNoHalfFile(t *testing.T) {
	for where, testHalf := range flushes {
		t.Run(where, func(t *testing.T) { pauseInALargeSave(t, testHalf) })
	}
}

func pauseInALargeSave(t *testing.T, testHalf int) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(testLarge, 1)
		sent := a.sentBytes()
		stop := a.teammateSees("x.mov", body)
		fh := a.created("x.mov")
		a.committed(fh, 0, body[:testHalf])
		e := a.save("x.mov")

		silentFor(e, 4*time.Second)
		time.Sleep(3 * frontPoll)
		if n := e.MovedBytes(); n != 0 || len(a.fronts()) != 0 {
			t.Errorf("%d bytes went up before the usual silence was over", n)
		}
		silentFor(e, early)
		a.allUp(e)
		a.wholeHere(e)
		a.holds(a.c, "in the pause", "/x.mov", body[:testHalf], false)
		// Also without the link: no read of it goes to the server.
		a.offline()
		a.quick("a read in the pause, without a link", func() bool { return a.holds(a.c, "without a link", "/x.mov", body[:testHalf], false) })
		a.link(true) // not online(): that ends every save at once
		pin.SetOffline(false)
		a.readHere(e)
		silentFor(e, notYet)
		a.spool.sweepOnce(usualIdle)
		if e.IsClosed() {
			t.Fatal("the save ended after 44 s of silence")
		}

		a.committed(fh, testHalf, body[testHalf:]) // the program goes on
		a.holds(a.c, "after the pause", "/x.mov", body, false)
		// Nothing goes up while it writes, or before the usual silence: the mover would flush
		// the local copy under the WRITEs. After a pause that silence is twice as long.
		silentFor(e, early)
		time.Sleep(3 * frontPoll)
		if n := e.MovedBytes(); n != int64(testHalf) {
			t.Errorf("%d bytes are up 6 s after the program went on, want the %d of the pause", n, testHalf)
		}
		silentFor(e, 2*early)
		a.allUp(e)
		a.wholeHere(e)
		if names, _ := a.server(); slices.Contains(names, "x.mov") {
			t.Error("the file has its name before the 45 s are over")
		}
		silentFor(e, nameTime)
		untilTrue(t, "the save ends after 45 s of silence", func() bool { return e.IsClosed() })
		a.allSent(map[string][]byte{"x.mov": body})
		if seen := stop(); !slices.Equal(seen, []int{len(body)}) {
			t.Errorf("a teammate saw the sizes %v, want only %d", seen, len(body))
		}
		if n := sent.Load(); n != int64(len(body)) {
			t.Errorf("%d bytes went up for a file of %d: some went twice, or not ahead", n, len(body))
		}
		a.holds(a.c, "at the end", "/x.mov", body, false)
	})
}

// A large save with a sign of its end gets its name after the usual silence, as before:
// nothing of it goes into a hidden file, and it does not wait 45 s.
func TestLargeSaveWithASignOfItsEndDoesNotWait(t *testing.T) {
	body := patternedPayload(testLarge, 1)
	for sign, save := range map[string]func(a *offlineApp) []byte{
		"a date": func(a *offlineApp) []byte {
			fh := a.created("x.mov")
			a.committed(fh, 0, body)
			if _, err := a.c.v.SetAttr(fh, dateAttr(1e18+5)); err != nil {
				a.t.Fatal(err)
			}
			return body
		},
		"a new name": func(a *offlineApp) []byte {
			a.committed(a.created("x.mov.tmp"), 0, body)
			if !a.c.rename("/x.mov.tmp", "/x.mov") {
				a.t.Fatal(a.c.log)
			}
			return body
		},
		"an ordinary unmount": func(a *offlineApp) []byte {
			a.committed(a.created("x.mov"), 0, body)
			a.srv.Handler().VolumeLeft(true)
			return body
		},
	} {
		t.Run(sign, func(t *testing.T) {
			eachPauseApp(t, func(t *testing.T, a *offlineApp) {
				sent := a.sentBytes()
				want := save(a)
				e := a.save("x.mov")
				silentFor(e, early)
				untilTrue(t, "the save ends after the usual silence", e.IsClosed)
				a.allSent(map[string][]byte{"x.mov": want})
				if n := sent.Load(); n != 0 {
					t.Errorf("%d bytes went into a hidden file", n)
				}
			})
		})
	}
}

// The same when the save has a hidden file from a pause before: the sign ends it after
// the usual silence, and the hidden file gets the name.
func TestLargeSaveThatPausedEndsWithASign(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(testLarge-100, 1)
		sent := a.sentBytes()
		stop := a.teammateSees("x.mov", body)
		fh := a.created("x.mov")
		a.committed(fh, 0, body[:testHalf])
		e := a.save("x.mov")
		silentFor(e, early)
		a.allUp(e)
		a.committed(fh, testHalf, body[testHalf:])
		if _, err := a.c.v.SetAttr(fh, dateAttr(1e18+5)); err != nil { // the program is done
			t.Fatal(err)
		}
		// The usual silence is twice as long after a pause, as it was after a wrong end
		// (quietTime): 10 s.
		silentFor(e, early)
		a.spool.sweepOnce(usualIdle)
		if e.IsClosed() {
			t.Error("the save ended 6 s after its COMMIT, though it had paused once")
		}
		silentFor(e, 2*early)
		untilTrue(t, "the save ends after the usual silence", e.IsClosed)
		a.allSent(map[string][]byte{"x.mov": body})
		stop()
		if n := sent.Load(); n != int64(len(body)) {
			t.Errorf("%d bytes went up for a file of %d", n, len(body))
		}
	})
}

// A file of 16 MiB or less ends as before, and never waits for its name.
func TestSmallSaveDoesNotWaitForItsName(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(largeSaveBytes, 1)
		sent := a.sentBytes()
		a.committed(a.created("x.mov"), 0, body)
		e := a.save("x.mov")
		e.mu.RLock()
		waits := e.waitsForNameLocked()
		e.mu.RUnlock()
		if waits {
			t.Error("a save of 16 MiB waits for its name")
		}
		silentFor(e, early)
		untilTrue(t, "the save ends after the usual silence", e.IsClosed)
		a.allSent(map[string][]byte{"x.mov": body})
		if n := sent.Load(); n != 0 {
			t.Errorf("%d bytes went into a hidden file", n)
		}
	})
}

// The person quits the app while a save waits for its name. Its program had closed the
// file, or macOS would not have let the volume go. So the name comes at the next start,
// without the 45 s, and what is on the server already is not sent again.
func TestQuitEndsASaveThatWaitsForItsName(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(testLarge, 1)
		stop := a.teammateSees("x.mov", body)
		a.committed(a.created("x.mov"), 0, body)
		e := a.save("x.mov")
		silentFor(e, early)
		a.allUp(e)
		a.restart()
		sent := a.sentBytes()
		a.allSent(map[string][]byte{"x.mov": body})
		stop()
		if n := sent.Load(); n != 0 {
			t.Errorf("%d bytes went up again after the start", n)
		}
		a.holds(a.c, "after the start", "/x.mov", body, false)
	})
}

// The room gets short while a save waits for its name. The blocks that it kept go at once,
// without a byte sent, and another save goes on. The file is still right on this Mac.
func TestShortRoomTakesTheKeptBlocks(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		a.room(64 << 20)
		body, other := patternedPayload(testLarge, 1), patternedPayload(24<<20, 2)
		stop := a.teammateSees("x.mov", body)
		fh := a.created("x.mov")
		a.committed(fh, 0, body)
		e := a.save("x.mov")
		silentFor(e, early)
		a.allUp(e)
		a.wholeHere(e)
		if used := a.spool.used.Load(); used != testLarge {
			t.Fatalf("%d bytes of the room are taken, want %d", used, testLarge)
		}
		sent := a.sentBytes()
		a.committed(a.created("y.mov"), 0, other[:len(other)-100]) // less than a quarter of the room is left
		untilTrue(t, "the kept blocks go", func() bool {
			e.mu.RLock()
			defer e.mu.RUnlock()
			return extentBytes(e.awayLocked()) == testLarge && extentBytes(e.freed) == testLarge
		})
		if n := sent.Load(); n != 0 {
			t.Errorf("%d bytes went up to make room", n)
		}
		if used := a.spool.used.Load(); used > int64(len(other)) {
			t.Errorf("%d bytes of the room are taken, want the %d of the other save", used, len(other))
		}
		a.holds(a.c, "from the server", "/x.mov", body, false)
		// The program changes a part that is only on the server: this Mac shows the new bytes
		// at once, and they go up before the name comes.
		copy(body[1<<20:], patternedPayload(1<<20, 7))
		stop()
		stop = a.teammateSees("x.mov", body)
		a.committed(fh, 1<<20, body[1<<20:2<<20])
		a.holds(a.c, "after a change", "/x.mov", body, false)
		silentFor(e, nameTime)
		untilTrue(t, "the save ends after 45 s of silence", e.IsClosed)
		a.allSent(map[string][]byte{"x.mov": body, "y.mov": other[:len(other)-100]})
		stop()
	})
}

// A teammate saves a file under the name while the save waits for it. Both stay.
func TestTeammateTakesTheNameOfASaveThatWaits(t *testing.T) {
	a := pauseApp(t, false)
	body, theirs := patternedPayload(testLarge, 1), patternedPayload(4096, 9)
	a.committed(a.created("x.mov"), 0, body)
	e := a.save("x.mov")
	silentFor(e, early)
	a.allUp(e)
	a.teammate("x.mov", theirs)
	silentFor(e, nameTime)
	untilTrue(t, "the save ends after 45 s of silence", e.IsClosed)
	a.serverHasBoth("x.mov", theirs, body)
}

// The date of a save that waits for its name is the one of its last WRITE, to the
// nanosecond: in the pause, when the hidden file has all of it, and under the name.
func TestSaveThatWaitsForItsNameKeepsItsDate(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(testLarge, 1)
		fh := a.created("x.mov")
		a.committed(fh, 0, body)
		date := func(when string) int64 {
			at, err := a.c.v.GetAttr(fh)
			if err != nil {
				t.Fatalf("%s: %v", when, err)
			}
			return nfsDate(at.Mtime)
		}
		first := date("after the last WRITE")
		e := a.save("x.mov")
		silentFor(e, early)
		a.allUp(e)
		if at := date("when all of it is up"); at != first {
			t.Errorf("the date moved by %d ns while the save went up", at-first)
		}
		silentFor(e, nameTime)
		untilTrue(t, "the save ends after 45 s of silence", e.IsClosed)
		a.allSent(map[string][]byte{"x.mov": body})
		_, named, err := a.c.v.Lookup("/x.mov")
		if err != nil {
			t.Fatal(err)
		}
		if at, err := a.c.v.GetAttr(named); err != nil || nfsDate(at.Mtime) != first {
			t.Errorf("the date under the name differs by %d ns (%v)", nfsDate(at.Mtime)-first, err)
		}
		if a.cl == nil {
			fi, err := os.Stat(filepath.Join(a.nas, "x.mov"))
			if err != nil || fi.ModTime().UnixNano() != first {
				t.Errorf("the server's file has another date: %v, %v, want %d", fi.ModTime().UnixNano(), err, first)
			}
		}
	})
}

// The app stops while a save waits for its name: a kill, a kill with the mount still there,
// a power cut. No teammate ever sees the half. A program whose mount is still there goes on,
// and what went up ahead is not sent again. Otherwise the save is in the list with all of it.
func TestStopWhileASaveWaitsForItsName(t *testing.T) {
	for where, testHalf := range flushes {
		t.Run(where, func(t *testing.T) { stopWhileASaveWaits(t, testHalf) })
	}
}

func stopWhileASaveWaits(t *testing.T, testHalf int) {
	for what, direct := range map[string]bool{"fuse": false, "direct": true} {
		for stopName, how := range everyStop {
			t.Run(what+"/"+stopName, func(t *testing.T) {
				a := pauseApp(t, direct)
				body := patternedPayload(testLarge, 1)
				stop := a.teammateSees("x.mov", body)
				fh := a.created("x.mov")
				a.committed(fh, 0, body[:testHalf])
				e := a.save("x.mov")
				silentFor(e, early)
				a.allUp(e)
				a.stopAndStart(how)
				if names, _ := a.server(); slices.Contains(names, "x.mov") {
					t.Fatal("the half file has the name after the start")
				}
				if !how.kept {
					// Its program is gone, and nothing says that the file was whole: in the list,
					// with what is on the server and what is here.
					untilTrue(t, "the save is in the list", func() bool { a.send(); return a.waiting() == 0 && a.spool.namesToShow.empty() })
					saves, err := a.spool.FailedSaves()
					if err != nil || len(saves) != 1 || saves[0].Path != "x.mov" || saves[0].Size != int64(testHalf) || saves[0].LastError != savedNoName {
						t.Fatalf("the list: %+v, %v; %s", saves, err, a.rows())
					}
					res, err := a.spool.TakeOutKept(t.TempDir(), "Studio", keptAt)
					if err != nil || len(res.Saved) != 1 || len(res.Left) != 0 {
						t.Fatalf("Save to this Mac: %+v, %v", res, err)
					}
					if got, err := os.ReadFile(res.Saved[0].File); err != nil || !bytes.Equal(got, body[:testHalf]) {
						t.Errorf("the file on this Mac has %d bytes, %v", len(got), err)
					}
					a.allSent(nil)
					if seen := stop(); len(seen) != 0 {
						t.Errorf("a teammate saw a file of %v bytes", seen)
					}
					return
				}
				sent := a.sentBytes()
				a.committed(fh, testHalf, body[testHalf:])
				a.holds(a.c, "after the start", "/x.mov", body, false)
				a.allSent(map[string][]byte{"x.mov": body})
				stop()
				if n := sent.Load(); n != int64(testLarge-testHalf) {
					t.Errorf("%d bytes went up after the start, want only the second part (%d)", n, testLarge-testHalf)
				}
			})
		}
	}
}

// The link dies while a save goes up ahead of its name. Nothing gets the name, and with
// the link back the save goes on and ends.
func TestLinkDiesWhileASaveGoesUpAhead(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(testLarge, 1)
		stop := a.teammateSees("x.mov", body)
		var once sync.Once
		cut := func(step string, e *SpoolEntry) {
			if step == "written" {
				once.Do(a.offline)
			}
		}
		testFrontStep.Store(&cut)
		fh := a.created("x.mov")
		a.committed(fh, 0, body[:testHalf])
		e := a.save("x.mov")
		a.spool.fronts.rate.Store(1) // small pieces: the link dies after the first
		silentFor(e, early)
		untilTrue(t, "the link dies in the upload", pin.IsOffline)
		a.committed(fh, testHalf, body[testHalf:]) // offline, the program goes on
		a.holds(a.c, "offline", "/x.mov", body, false)
		testFrontStep.Store(nil)
		a.online()
		silentFor(e, early)
		a.allUp(e)
		silentFor(e, nameTime)
		untilTrue(t, "the save ends after 45 s of silence", e.IsClosed)
		a.allSent(map[string][]byte{"x.mov": body})
		stop()
	})
}

// A sign of an end counts until the next byte. A program that goes on after it has not
// ended, so the save waits for its name again.
func TestSignOfAnEndCountsUntilTheNextByte(t *testing.T) {
	body := patternedPayload(testLarge, 1)
	for sign, give := range map[string]func(a *offlineApp, fh []byte){
		"a date": func(a *offlineApp, fh []byte) {
			if _, err := a.c.v.SetAttr(fh, dateAttr(1e18+5)); err != nil {
				a.t.Fatal(err)
			}
		},
		"a new name": func(a *offlineApp, _ []byte) {
			if !a.c.rename("/x.mov.tmp", "/x.mov") {
				a.t.Fatal(a.c.log)
			}
		},
		"an ordinary unmount": func(a *offlineApp, _ []byte) { a.srv.Handler().VolumeLeft(true) },
	} {
		t.Run(sign, func(t *testing.T) {
			a := pauseApp(t, false)
			name := "x.mov"
			if sign == "a new name" {
				name = "x.mov.tmp"
			}
			stop := a.teammateSees("x.mov", body)
			fh := a.created(name)
			a.committed(fh, 0, body[:testHalf])
			give(a, fh)
			e := a.save("x.mov")
			signed := func() bool {
				e.mu.RLock()
				defer e.mu.RUnlock()
				return e.endSignLocked()
			}
			if !signed() {
				t.Fatal("the save has no sign of its end")
			}
			if left := a.spool.fronts.left.Load(); left != nil {
				// silentFor moves the last WRITE into the past. The unmount was before it.
				at := left.Add(-time.Hour)
				a.spool.fronts.left.Store(&at)
			}
			a.committed(fh, testHalf, body[testHalf:])
			if signed() {
				t.Error("the sign of its end still counts after more bytes")
			}
			silentFor(e, early)
			a.allUp(e)
			silentFor(e, notYet)
			a.spool.sweepOnce(usualIdle)
			if e.IsClosed() {
				t.Fatal("the save ended after 44 s of silence")
			}
			silentFor(e, nameTime)
			untilTrue(t, "the save ends after 45 s of silence", e.IsClosed)
			a.allSent(map[string][]byte{"x.mov": body})
			stop()
		})
	}
}

// A save that got "no space left" for a part of it is not finished by anybody. Nothing of
// it goes up ahead.
func TestSaveThatLostBytesDoesNotGoUpAhead(t *testing.T) {
	a := pauseApp(t, false)
	fh := a.created("x.mov")
	a.committed(fh, 0, patternedPayload(testHalf, 1))
	e := a.save("x.mov")
	e.lost.add(testHalf, testHalf+4096, syscall.ENOSPC)
	silentFor(e, early)
	time.Sleep(4 * frontPoll)
	if n := e.MovedBytes(); n != 0 || len(a.fronts()) != 0 {
		t.Errorf("%d bytes of a save with a hole went up", n)
	}
	e.lost.came(0, 1<<62)
	silentFor(e, early)
	a.allUp(e)
}

// A program changes many small places of a large file whose bytes went up in a pause: a
// new database, a project file with an index. The note on the local copy holds 128 ranges.
// No WRITE waits for the server because of that, and the file is right at the end.
func TestScatteredWritesAfterAPauseDoNotWait(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(testLarge, 1)
		stop := a.teammateSees("x.db", body)
		fh := a.created("x.db")
		a.committed(fh, 0, body)
		e := a.save("x.db")
		silentFor(e, early)
		a.allUp(e)
		page := patternedPayload(4096, 9)
		var longest time.Duration
		for n := 0; n < 3*frontMaxParts; n++ {
			off := 8192 + n*(64<<10)
			copy(body[off:], page)
			began := time.Now()
			if st := a.c.writeOnceAt(fh, uint64(off), page); st != stOK {
				t.Fatalf("WRITE %d at %d: status %d", n, off, st)
			}
			longest = max(longest, time.Since(began))
		}
		if longest > time.Second {
			t.Errorf("a WRITE took %v", longest)
		}
		// A WRITE that waits for the mover counts as one that waits for room, and then
		// every kept block leaves this Mac.
		a.wholeHere(e)
		e.mu.RLock()
		parts := len(e.front.moved)
		e.mu.RUnlock()
		if parts > frontMaxParts {
			t.Errorf("%d ranges are on the server, and the note holds %d", parts, frontMaxParts)
		}
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.holds(a.c, "after the changes", "/x.db", body, false)
		silentFor(e, nameTime)
		untilTrue(t, "the save ends after 45 s of silence", e.IsClosed)
		a.allSent(map[string][]byte{"x.db": body})
		stop()
	})
}
