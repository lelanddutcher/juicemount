//go:build linux || darwin

package nfs

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/willscott/go-nfs-client/nfs/rpc"

	"github.com/lelanddutcher/juicemount/internal/openfiles"
)

// The tests of who_writes.go run the app of front_early_test.go, with the kernel's answer
// played by fakeKernel: which program has which file open for writing. The calls of the
// test client carry the uid 0, and the looks of these tests read the programs of uid 0.

// fakeKernel is OpenFiles.
type fakeKernel struct {
	mu        sync.Mutex
	open      map[uint64][]openfiles.Holder
	mount     int32              // how often the volume was mounted again
	opened    int32              // how often a program opened a file
	all       []*program         // that have not closed their file
	ended     []int32            // programs that are not there any more
	partial   bool               // a walk cannot read every program
	secret    []openfiles.Holder // files of macOS's own programs that it does not describe
	away      bool               // the volume is not mounted
	takes     time.Duration      // a walk takes so long
	exactTook bool               // report takes as look.Took so host sleep jitter does not skew budget
	// stuck, when set, makes each walk wait until it is closed: the kernel stands still.
	stuck chan struct{}
	// before, when set, runs at the begin of each walk, after its picture is taken.
	before func(n int)
	// asked, when set, runs before the answer to each short question. An error is its answer.
	asked         func() error
	walks, shorts int
}

func (k *fakeKernel) Mount() [2]int32 {
	k.mu.Lock()
	defer k.mu.Unlock()
	return [2]int32{7, k.mount}
}

// remount: the volume goes by force and is mounted again. That takes the file away from
// every program. Each one opens it again after a while, unless it has closed it by then
// (never: after 0).
func (k *fakeKernel) remount(after func() time.Duration) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.mount++
	k.open = map[uint64][]openfiles.Holder{}
	for _, p := range k.all {
		if d := after(); d != 0 {
			time.AfterFunc(d, func() {
				k.mu.Lock()
				defer k.mu.Unlock()
				if slices.Contains(k.all, p) && !slices.Contains(k.open[p.h.File], p.h) {
					k.open[p.h.File] = append(k.open[p.h.File], p.h)
				}
			})
		}
	}
}

func (k *fakeKernel) Writers() (openfiles.Look, error) {
	look := openfiles.Look{Began: time.Now(), Whole: true}
	k.mu.Lock()
	k.walks++
	n, stuck, before, takes, exactTook := k.walks, k.stuck, k.before, k.takes, k.exactTook
	if k.away {
		k.mu.Unlock()
		return look, openfiles.ErrNoVolume
	}
	look.Whole, look.Skipped = !k.partial, k.secret
	for _, hs := range k.open {
		look.Writers = append(look.Writers, hs...)
	}
	k.mu.Unlock()
	if before != nil {
		before(n)
	}
	if stuck != nil {
		<-stuck
	}
	time.Sleep(takes)
	if exactTook && takes > 0 {
		look.Took = takes
	} else {
		look.Took = time.Since(look.Began)
	}
	return look, nil
}

func (k *fakeKernel) Holds(h openfiles.Holder) (bool, error) {
	k.mu.Lock()
	k.shorts++
	asked := k.asked
	k.mu.Unlock()
	if asked != nil {
		if err := asked(); err != nil {
			return false, err
		}
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.away {
		return false, openfiles.ErrNoVolume
	}
	return slices.Contains(k.open[h.File], h), nil
}

func (k *fakeKernel) Ended(pids []int32) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return !slices.ContainsFunc(pids, func(pid int32) bool { return !slices.Contains(k.ended, pid) }), nil
}

// ends: the program is not there any more. Its files are closed, with all their WRITEs.
func (p *program) ends() {
	p.closes()
	p.k.mu.Lock()
	defer p.k.mu.Unlock()
	p.k.ended = append(p.k.ended, p.h.PID)
}

func (k *fakeKernel) counts() (walks, shorts int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.walks, k.shorts
}

// program is one that has a file open for writing.
type program struct {
	k *fakeKernel
	h openfiles.Holder
}

// opens: a program opens file for writing.
func (k *fakeKernel) opens(file uint64) *program {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.open == nil {
		k.open = map[uint64][]openfiles.Holder{}
	}
	k.opened++
	p := &program{k, openfiles.Holder{PID: 1000 + k.opened, FD: 3, File: file, Program: "export"}}
	k.open[file] = append(k.open[file], p.h)
	k.all = append(k.all, p)
	return p
}

// closes: the kernel takes the file away from the program. Its last WRITEs come after this.
func (p *program) closes() {
	p.k.mu.Lock()
	defer p.k.mu.Unlock()
	p.k.all = slices.DeleteFunc(p.k.all, func(q *program) bool { return q == p })
	p.k.open[p.h.File] = slices.DeleteFunc(p.k.open[p.h.File], func(h openfiles.Holder) bool { return h == p.h })
}

// withKernel gives the app a kernel that can be asked, and makes the looks read uid 0.
func (a *offlineApp) withKernel() *fakeKernel {
	a.t.Helper()
	was, wait := seesUser, whoCommitWait
	seesUser = func(uid uint32) bool { return uid == 0 }
	whoCommitWait = 5 * time.Second // a slow machine must not turn a close into a flush
	a.t.Cleanup(func() { seesUser, whoCommitWait = was, wait })
	k := &fakeKernel{}
	a.asksKernel(k)
	return k
}

// whoQuietFor: nothing came for d, and no program can have had the file open since then.
func whoQuietFor(e *SpoolEntry, d time.Duration) {
	silentFor(e, d)
	e.mu.Lock()
	defer e.mu.Unlock()
	e.who.told, e.who.maybe, e.who.signed = e.who.told.Add(-d), e.who.maybe.Add(-d), e.who.signed.Add(-d)
}

// testSettle lies between the two looks that must both see nobody, where a test does not need
// the five seconds of the app.
const testSettle = 500 * time.Millisecond

// asksKernel: the app that runs now asks k. After a.run() it is another app.
func (a *offlineApp) asksKernel(k OpenFiles) {
	a.spool.who.settle.Store(int64(testSettle))
	a.spool.SetOpenFiles(func() OpenFiles { return k })
}

// fileOf is the number that the kernel has for an open file: the one in its handle.
func (a *offlineApp) fileOf(fh []byte) uint64 {
	a.t.Helper()
	file, err := a.srv.Handler().export.inode(fh)
	if err != nil {
		a.t.Fatal(err)
	}
	return file
}

func whoOf(e *SpoolEntry) (says whoSays, state whoState) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.whoLocked(), e.who
}

// begun: a program made name, has it open for writing, and wrote the first part of body
// with the COMMIT that a flush brings.
func (a *offlineApp) begun(k *fakeKernel, name string, part []byte) (fh []byte, e *SpoolEntry, p *program) {
	a.t.Helper()
	fh = a.created(name)
	p = k.opens(a.fileOf(fh))
	a.committed(fh, 0, part)
	e = a.save(name)
	untilTrue(a.t, "a look sees the program", func() bool { says, _ := whoOf(e); return says == whoOpen })
	return fh, e, p
}

// endsSoon: the save ends without any silence of the old rules: within 3 s.
func endsSoon(t *testing.T, e *SpoolEntry, what string) time.Duration {
	t.Helper()
	began := time.Now()
	for !e.IsClosed() {
		if time.Since(began) > 3*time.Second {
			says, state := whoOf(e)
			t.Fatalf("%s: the save did not end within 3 s; the answer is %d, %+v", what, says, state)
		}
		time.Sleep(5 * time.Millisecond)
	}
	return time.Since(began)
}

// staysOpen: the save does not end for d of real time, and not after 44 s of silence.
func (a *offlineApp) staysOpen(e *SpoolEntry, d time.Duration, what string) {
	a.t.Helper()
	for began := time.Now(); time.Since(began) < d; time.Sleep(20 * time.Millisecond) {
		if e.IsClosed() {
			a.t.Fatalf("%s: the save ended", what)
		}
	}
	silentFor(e, notYet)
	a.spool.sweepOnce(usualIdle)
	if e.IsClosed() {
		a.t.Fatalf("%s: the save ended after 44 s of silence", what)
	}
}

// RULE 1. A program writes a part of a large new file, flushes it, and is silent for five
// minutes with the file open. No teammate sees the part, however long that lasts. Its bytes
// go up meanwhile. When the program has written the rest and closes the file, the save
// ends at once.
func TestSaveThatAProgramHasOpenDoesNotEnd(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		body := patternedPayload(testLarge, 1)
		sent := a.sentBytes()
		stop := a.teammateSees("x.mov", body)
		fh, e, p := a.begun(k, "x.mov", body[:testHalf])

		silentFor(e, early)
		a.allUp(e) // the bytes go up after the usual silence, as for each save that waits
		for _, pause := range []time.Duration{nameTime, 5 * time.Minute, 9 * time.Minute} {
			silentFor(e, pause)
			a.spool.sweepOnce(usualIdle)
			if e.IsClosed() {
				t.Fatalf("the save ended after %v of silence, with its file open", pause)
			}
		}
		if names, _ := a.server(); slices.Contains(names, "x.mov") {
			t.Fatal("the half file has its name")
		}

		a.put(fh, testHalf, body[testHalf:]) // the program goes on
		p.closes()                           // macOS takes the file away, and then sends the COMMIT
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		took := endsSoon(t, e, "after the close")
		a.allSent(map[string][]byte{"x.mov": body})
		onlyWhole(t, stop(), len(body))
		if n := sent.Load(); n != int64(len(body)) {
			t.Errorf("%d bytes went up for a file of %d: some went twice, or not ahead", n, len(body))
		}
		t.Logf("the save ended %v after the COMMIT of the close", took.Round(10*time.Millisecond))
	})
}

// RULE 0, the way it is met. A program writes a whole large file and closes it: the save
// ends at the second look after the COMMIT, not after 45 s.
func TestSaveEndsWhenItsProgramClosesIt(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		body := patternedPayload(testLarge, 1)
		stop := a.teammateSees("x.mov", body)
		fh, e, p := a.begun(k, "x.mov", body)
		a.staysOpen(e, 300*time.Millisecond, "while the program has the file open")
		p.closes()
		if a.c.commit(fh) != stOK { // the COMMIT of the close
			t.Fatal(a.c.log)
		}
		took := endsSoon(t, e, "after the close")
		if took < testSettle {
			t.Errorf("the save ended %v after the COMMIT: the last WRITEs of a close can come within %v", took, testSettle)
		}
		a.allSent(map[string][]byte{"x.mov": body})
		stop()
		t.Logf("the save ended %v after the COMMIT of the close", took.Round(10*time.Millisecond))
	})
}

// onlyWhole: the teammate saw the file with all its bytes, or not yet, and never a part.
func onlyWhole(t *testing.T, seen []int, size int) {
	t.Helper()
	if slices.ContainsFunc(seen, func(n int) bool { return n != size }) {
		t.Errorf("a teammate saw the sizes %v, want only %d", seen, size)
	}
}

// notKnown: the save has no answer, so it ends as before: not 6 s after its COMMIT, and not
// after 44 s, but after 45 s of silence.
func (a *offlineApp) notKnown(e *SpoolEntry, what string, body []byte) {
	a.t.Helper()
	a.endsBySilence(e, what)
	a.allSent(map[string][]byte{"x.mov": body})
}

func (a *offlineApp) endsBySilence(e *SpoolEntry, what string) {
	a.t.Helper()
	time.Sleep(testSettle + 4*whoPoll) // time enough for a look and its wait
	if says, state := whoOf(e); says == whoClosed {
		a.t.Fatalf("%s: the save counts as closed: %+v", what, state)
	}
	if e.IsClosed() {
		a.t.Fatalf("%s: the save ended at once", what)
	}
	whoQuietFor(e, early)
	a.spool.sweepOnce(usualIdle)
	whoQuietFor(e, notYet-early-2*time.Second)
	silentFor(e, notYet)
	a.spool.sweepOnce(usualIdle)
	if e.IsClosed() {
		a.t.Fatalf("%s: the save ended before 45 s of silence", what)
	}
	whoQuietFor(e, nameTime)
	untilTrue(a.t, what+": the save ends after 45 s of silence", e.IsClosed)
}

// RULE 0, what it refuses. Each of these looks like a close to a rule that is too simple.
func TestNobodySeenIsNotAClose(t *testing.T) {
	body := patternedPayload(testLarge, 1)
	none := rpc.AuthNull
	other := rpc.NewAuthUnix("", 502, 20).Auth()
	for what, run := range map[string]func(a *offlineApp, k *fakeKernel) *SpoolEntry{
		// Finder copies through a helper of root. A look of the person never sees it.
		"no program was ever seen": func(a *offlineApp, k *fakeKernel) *SpoolEntry {
			a.committed(a.created("x.mov"), 0, body)
			e := a.save("x.mov")
			untilTrue(a.t, "a look was made", func() bool { _, s := whoOf(e); return !s.looked.IsZero() })
			return e
		},
		// A program of the person had it open, and a WRITE came from another user.
		"a WRITE of another user": func(a *offlineApp, k *fakeKernel) *SpoolEntry {
			fh, e, p := a.begun(k, "x.mov", body[:testHalf])
			testCred = other
			a.put(fh, testHalf, body[testHalf:])
			testCred = rpc.NewAuthUnix("t", 0, 0).Auth()
			p.closes()
			a.c.commit(fh)
			return e
		},
		// A mount that was made before the export offered AUTH_SYS names no user.
		"a WRITE that names no user": func(a *offlineApp, k *fakeKernel) *SpoolEntry {
			fh, e, p := a.begun(k, "x.mov", body[:testHalf])
			testCred = none
			a.put(fh, testHalf, body[testHalf:])
			testCred = rpc.NewAuthUnix("t", 0, 0).Auth()
			p.closes()
			a.c.commit(fh)
			return e
		},
		// The walk could not read every program of the person.
		"a walk that did not read every program": func(a *offlineApp, k *fakeKernel) *SpoolEntry {
			fh, e, p := a.begun(k, "x.mov", body)
			k.mu.Lock()
			k.partial = true
			k.mu.Unlock()
			p.closes()
			a.c.commit(fh)
			return e
		},
		// A walk that took too long saw its first program and its last at different times.
		"a walk that took too long": func(a *offlineApp, k *fakeKernel) *SpoolEntry {
			fh, e, p := a.begun(k, "x.mov", body)
			k.mu.Lock()
			k.takes = whoLookLimit + 100*time.Millisecond
			k.mu.Unlock()
			p.closes()
			a.c.commit(fh)
			return e
		},
		// The volume is not mounted, so nobody can be asked.
		"no volume": func(a *offlineApp, k *fakeKernel) *SpoolEntry {
			fh, e, p := a.begun(k, "x.mov", body)
			k.mu.Lock()
			k.away = true
			k.mu.Unlock()
			p.closes()
			a.c.commit(fh)
			return e
		},
	} {
		t.Run(what, func(t *testing.T) {
			eachPauseApp(t, func(t *testing.T, a *offlineApp) {
				defer func() { testCred = rpc.NewAuthUnix("t", 0, 0).Auth() }()
				k := a.withKernel()
				stop := a.teammateSees("x.mov", body)
				a.notKnown(run(a, k), what, body)
				stop()
			})
		})
	}
}

// RULE 0, the look must begin after the last WRITE and its COMMIT. The last WRITEs of a
// close arrive while a look runs that began before them. That look saw nobody, and it
// does not count: here a program has the file again when the next look comes.
func TestALookBeforeTheLastWriteDoesNotCount(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		body := patternedPayload(testLarge, 1)
		stop := a.teammateSees("x.mov", body)
		fh, e, p := a.begun(k, "x.mov", body[:testHalf])
		kernel := a.dial() // it sends at the same time as the test
		first, _ := k.counts()
		var again *program
		k.mu.Lock()
		k.before = func(n int) {
			if n == first+1 { // the walk after the close: its picture has nobody
				if _, _, ok := kernel.writeAt(fh, testHalf, body[testHalf:testHalf+1<<20]); !ok || kernel.commit(fh) != stOK {
					t.Errorf("the last WRITEs: %v", kernel.log)
				}
				again = k.opens(a.fileOf(fh))
			}
		}
		k.mu.Unlock()
		p.closes()
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		untilTrue(t, "the walk after the close ran", func() bool { walks, _ := k.counts(); return walks > first })
		a.staysOpen(e, 2*testSettle+4*whoPoll, "after a look that began before the last WRITE")
		if _, state := whoOf(e); !state.nobody.IsZero() {
			t.Errorf("the look counts as one that saw nobody: %+v", state)
		}
		// The WRITE in the walk made it a long one, and the next one waits until that is paid for.
		untilTrue(t, "a look sees the program again", func() bool { says, _ := whoOf(e); return says == whoOpen })
		a.put(fh, testHalf+1<<20, body[testHalf+1<<20:])
		again.closes()
		silentFor(e, 0)
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		endsSoon(t, e, "after the real close")
		a.allSent(map[string][]byte{"x.mov": body})
		stop()
	})
}

// RULE 0, the COMMIT must be the one of the close. macOS takes the file away from its program
// before it sends the last WRITEs. A look in that moment sees nobody, and an older COMMIT
// covers all bytes that the server has. That is no close: the save waits for the COMMIT that
// comes after the program let go of the file.
func TestTheLastWritesOfACloseComeAfterTheLook(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		body := patternedPayload(testLarge, 1)
		stop := a.teammateSees("x.mov", body)
		fh, e, p := a.begun(k, "x.mov", body[:testHalf]) // with a COMMIT of macOS's own
		p.closes()
		untilTrue(t, "a question finds it closed", func() bool { _, s := whoOf(e); return !s.left.IsZero() })
		time.Sleep(2 * testSettle)
		if says, s := whoOf(e); says == whoClosed || s.ofClose || e.IsClosed() {
			t.Fatalf("the save counts as closed (%d) before the last WRITEs: %+v", says, s)
		}
		a.put(fh, testHalf, body[testHalf:]) // the last WRITEs
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		if took := endsSoon(t, e, "after the COMMIT of the close"); took < testSettle {
			t.Errorf("the save ended %v after the COMMIT; the second look comes after %v", took, testSettle)
		}
		a.allSent(map[string][]byte{"x.mov": body})
		onlyWhole(t, stop(), len(body))
	})
}

// RULE 3. A WRITE that follows the COMMIT of a close comes from no program that was seen (a
// memory map, or a writer that no look reads). The save ends by silence, as before.
func TestAWriteAfterTheCommitOfTheCloseEndsTheTrust(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		body := patternedPayload(testLarge, 1)
		stop := a.teammateSees("x.mov", body)
		fh, e, p := a.begun(k, "x.mov", body[:testHalf])
		p.closes()
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		untilTrue(t, "a look sees nobody", func() bool { _, s := whoOf(e); return !s.nobody.IsZero() })
		a.committed(fh, testHalf, body[testHalf:])
		if says, s := whoOf(e); says != whoNotKnown || !s.seen.IsZero() {
			t.Fatalf("after a WRITE that followed the close the answer is %d, %+v", says, s)
		}
		a.notKnown(e, "after a WRITE that followed the close", body)
		stop()
	})
}

// RULE 3. A program closes the file and goes on to write it through a memory map. The
// first close is one that a look saw. What comes after is a new change, and no look sees a
// program for it: it ends by silence, as before, and not half a second after each COMMIT.
func TestAWriteAfterTheCloseIsANewChange(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		body := patternedPayload(testLarge, 1)
		stop := a.teammateSees("x.mov", body)
		fh, e, p := a.begun(k, "x.mov", body[:testHalf])
		a.link(false) // so that the first end names nothing before the next WRITE
		p.closes()
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		endsSoon(t, e, "after the close")
		a.committed(fh, testHalf, body[testHalf:]) // through the memory map
		e = a.save("x.mov")
		if says, s := whoOf(e); says != whoNotKnown || !s.seen.IsZero() {
			t.Fatalf("after a WRITE that followed the close the answer is %d, %+v", says, s)
		}
		a.link(true)
		a.notKnown(e, "a change after the close", body)
		stop()
	})
}

// RULE 2. A file that stays open must reach the server. After ten minutes of silence, with
// the Mac awake, the save ends as it did by silence. A Mac that slept has not been silent.
func TestSaveThatStaysOpenEndsAfterTenMinutes(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		body := patternedPayload(testLarge, 1)
		half := body[:testHalf]
		stop := a.teammateSees("x.mov", half, body)
		fh, e, p := a.begun(k, "x.mov", half)
		silentFor(e, early)
		a.allUp(e)

		silentFor(e, 3*time.Hour) // the lid was closed for three hours
		a.spool.sweepOnce(usualIdle)
		if e.IsClosed() {
			t.Fatal("the save ended after a sleep of the Mac")
		}
		a.spool.who.awake.Add(int64(whoLongest - time.Second))
		a.spool.sweepOnce(usualIdle)
		if e.IsClosed() {
			t.Fatal("the save ended before ten minutes of silence")
		}
		a.spool.who.awake.Add(int64(2 * time.Second))
		untilTrue(t, "the save ends after ten minutes of silence", e.IsClosed)
		a.allSent(map[string][]byte{"x.mov": half})

		// The program goes on. The file has its name now, so its bytes go into the
		// server's file, as for every file that is changed after its upload.
		stop()
		a.put(fh, testHalf, body[testHalf:])
		p.closes()
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.allSent(map[string][]byte{"x.mov": body})
	})
}

// RULE 1 is for a file of any size from 1 MiB on: a program writes 8 of 20 MiB, flushes
// them and is silent. The part gets no name, though it is a small save by its size.
func TestPauseInTheFirstMegabytesShowsNoHalfFile(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		body := patternedPayload(20<<20, 1)
		const part = 8 << 20
		stop := a.teammateSees("x.mov", body)
		fh, e, p := a.begun(k, "x.mov", body[:part])
		for _, pause := range []time.Duration{early, nameTime, 9 * time.Minute} {
			silentFor(e, pause)
			a.spool.sweepOnce(usualIdle)
			if e.IsClosed() {
				t.Fatalf("the save of 8 MiB ended after %v of silence, with its file open", pause)
			}
		}
		a.put(fh, part, body[part:])
		p.closes()
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		endsSoon(t, e, "after the close")
		a.allSent(map[string][]byte{"x.mov": body})
		onlyWhole(t, stop(), len(body))
	})
}

// A file of less than 1 MiB ends as before, also when a program keeps it open: a lock or a
// marker must get its name at once. So does a file with a name that other programs look
// at while it changes, of any size. No look is made for either.
func TestLocksAndLogsEndAsBefore(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		want := map[string][]byte{"project.lock": patternedPayload(900<<10, 1), "render.log": patternedPayload(3<<20, 2)}
		for name, body := range want {
			fh := a.created(name)
			k.opens(a.fileOf(fh))
			a.committed(fh, 0, body)
		}
		time.Sleep(4 * whoPoll)
		if walks, shorts := k.counts(); walks != 0 || shorts != 0 {
			t.Errorf("%d looks and %d short questions for a lock and a log", walks, shorts)
		}
		for name := range want {
			e := a.save(name)
			if says, _ := whoOf(e); says != whoNotKnown {
				t.Errorf("%s has the answer %d", name, says)
			}
			silentFor(e, early)
		}
		a.allSent(want)
	})
}

// RULE 4. The kernel stands still in the middle of a look. No WRITE waits for it, no second
// look begins, the save ends by silence as before, and the app stops at once.
func TestALookThatStandsStillHoldsNothingUp(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		k.stuck = make(chan struct{})
		t.Cleanup(func() { close(k.stuck) })
		body := patternedPayload(testLarge, 1)
		fh := a.created("x.mov")
		p := k.opens(a.fileOf(fh))
		began := time.Now()
		a.committed(fh, 0, body)
		if took := time.Since(began); took > 5*time.Second {
			t.Errorf("the WRITEs of 28 MiB took %v while a look stood still", took)
		}
		e := a.save("x.mov")
		untilTrue(t, "a look began", func() bool { walks, _ := k.counts(); return walks == 1 })
		p.closes()
		a.c.commit(fh)
		time.Sleep(4 * whoPoll)
		if walks, _ := k.counts(); walks != 1 {
			t.Errorf("%d looks began while the first one stood still", walks)
		}
		a.notKnown(e, "while a look stands still", body)
		began = time.Now()
		a.stop()
		if took := time.Since(began); took > 5*time.Second {
			t.Errorf("the stop of the app took %v while a look stood still", took)
		}
		a.run() // for the cleanup of the test
	})
}

// RULE 4. No look is made while no save waits for an answer: not for small files, and not
// after the last large save has ended.
func TestNoLookWithoutASaveThatWaits(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		want := map[string][]byte{}
		for n := range 20 {
			name := "small" + string(rune('a'+n)) + ".txt"
			want[name] = patternedPayload(100<<10, byte(n))
			a.committed(a.created(name), 0, want[name])
		}
		time.Sleep(4 * whoPoll)
		if walks, shorts := k.counts(); walks != 0 || shorts != 0 {
			t.Errorf("%d looks and %d short questions for small files", walks, shorts)
		}
		body := patternedPayload(testLarge, 1)
		fh, e, p := a.begun(k, "x.mov", body)
		p.closes()
		a.c.commit(fh)
		endsSoon(t, e, "after the close")
		time.Sleep(4 * whoPoll)
		walks, shorts := k.counts()
		time.Sleep(6 * whoPoll)
		if after, afterShorts := k.counts(); after != walks || afterShorts != shorts {
			t.Errorf("%d looks and %d short questions after the last save had ended", after-walks, afterShorts-shorts)
		}
		for _, e := range a.spool.index.Snapshot() {
			silentFor(e, early)
		}
		want["x.mov"] = body
		a.allSent(want)
	})
}

// RULE 5. The looks pay for themselves: a program that makes a look necessary all the time
// gets the looks that 1 % of one processor buys, and what was saved before.
func TestLooksTakeOnePercentAtMost(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	k.takes = 20 * time.Millisecond // a Mac with 1,500 programs
	body := patternedPayload(testLarge, 1)
	fh, e, p := a.begun(k, "x.mov", body[:testHalf])
	p.closes()
	const each, during = 256 << 10, 3 * time.Second
	began, off, writes := time.Now(), testHalf, 0
	for time.Since(began) < during { // each COMMIT makes a new look necessary
		a.committed(fh, off, body[off:off+each])
		off, writes = testHalf+(off-testHalf+each)%(testLarge-testHalf), writes+1
		time.Sleep(20 * time.Millisecond)
		e.mu.Lock()
		e.who.seen, e.who.ofClose = time.Now(), true // keep it a save that asks, whatever the looks said
		e.mu.Unlock()
	}
	over := time.Since(began)
	looks, _, spent, _ := a.spool.WhoCost()
	// One budget for every look. The last ones may begin just before it is used up: the
	// goroutine's and those of COMMITs that run beside it. A look takes longer than k.takes
	// when the computer is busy, so what it really took counts.
	allowed := whoBank + over/whoShare + 3*max(k.takes, spent/time.Duration(max(looks, 1)))
	if spent > allowed {
		t.Errorf("%d looks took %v in %v; allowed are %v (what was saved, and 1 %%)", looks, spent, over, allowed)
	}
	if looks < 3 {
		t.Errorf("only %d looks: the test did not make them necessary", looks)
	}
	t.Logf("%d COMMITs in %v wanted a look each; %d looks were made, %v in all", writes, over.Round(time.Millisecond), looks, spent.Round(time.Millisecond))
}

// RULES 1 AND 5 TOGETHER. One program is silent with its file open. Another makes a walk
// necessary all the time, so the looks use up their share, and each walk waits for its
// turn. The first save stays "open" the whole time: the short question about it does not
// wait for a walk. If it did, the save would be "not known" after three seconds, and the
// silence would end it with half a file.
func TestOpenSaveStaysOpenWhileTheWalksWait(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	k.takes = 80 * time.Millisecond // the longest walk that was measured: the next one is 8 s away
	body := patternedPayload(testLarge, 1)
	stop := a.teammateSees("held.mov", body)
	_, held, _ := a.begun(k, "held.mov", body[:testHalf])
	fh, e, p := a.begun(k, "busy.mov", body[:testHalf])
	p.closes()
	const each, during = 256 << 10, 2 * whoFresh
	began, off, late := time.Now(), testHalf, time.Duration(0)
	for time.Since(began) < during { // each COMMIT makes a new walk necessary
		a.committed(fh, off, body[off:off+each])
		off = testHalf + (off-testHalf+each)%(testLarge-testHalf)
		time.Sleep(20 * time.Millisecond)
		e.mu.Lock()
		e.who.seen, e.who.ofClose = time.Now(), true // keep it a save that asks, whatever the walks said
		e.mu.Unlock()
		says, state := whoOf(held)
		if says != whoOpen {
			t.Fatalf("after %v the save whose program has it open is no longer \"open\": the kernel said so last %v ago",
				time.Since(began).Round(10*time.Millisecond), time.Since(state.told).Round(10*time.Millisecond))
		}
		late = max(late, time.Since(state.told))
		silentFor(held, notYet)
		a.spool.sweepOnce(usualIdle)
		if held.IsClosed() {
			t.Fatal("the save ended by silence, with its file open")
		}
	}
	if seen := stop(); len(seen) != 0 {
		t.Errorf("a teammate saw a file of %v bytes", seen)
	}
	if walks, _ := k.counts(); walks > int((whoBank+during/whoShare)/k.takes)+4 {
		t.Errorf("%d walks in %v: they did not wait for their share, so the test proved nothing", walks, during)
	}
	t.Logf("the oldest answer about the open save was %v old", late.Round(10*time.Millisecond))
}

// RULE 6. The app is killed while a program has the save open, or just after a look saw
// that it was closed. Nothing on disk says that it was closed: after the start the half
// is not on the server under its name, and the person finds the save in the list.
func TestKillLeavesNoCloseThatNobodySaw(t *testing.T) {
	for what, closed := range map[string]bool{"its program has it open": false, "a look saw the close a moment ago": true} {
		t.Run(what, func(t *testing.T) {
			eachPauseApp(t, func(t *testing.T, a *offlineApp) {
				k := a.withKernel()
				body := patternedPayload(testLarge, 1)
				stop := a.teammateSees("x.mov", body)
				fh, e, p := a.begun(k, "x.mov", body[:testHalf])
				silentFor(e, early)
				a.allUp(e)
				if closed {
					p.closes()
					a.c.commit(fh)
					untilTrue(t, "a look sees nobody", func() bool { _, s := whoOf(e); return !s.nobody.IsZero() })
				}
				a.stopAndStart(everyStop["kill"])
				a.asksKernel(k)
				_ = fh
				if names, _ := a.server(); slices.Contains(names, "x.mov") {
					t.Fatal("the half file has the name after the start")
				}
				untilTrue(t, "the save is in the list", func() bool { a.send(); return a.waiting() == 0 && a.spool.namesToShow.empty() })
				saves, err := a.spool.FailedSaves()
				if err != nil || len(saves) != 1 || saves[0].Path != "x.mov" || saves[0].Size != int64(testHalf) || saves[0].LastError != savedNoName {
					t.Fatalf("the list: %+v, %v; %s", saves, err, a.rows())
				}
				if seen := stop(); len(seen) != 0 {
					t.Errorf("a teammate saw a file of %v bytes", seen)
				}
			})
		})
	}
}

// Two mounts at one server: one made with AUTH_SYS, and one that the app has kept from
// before, with AUTH_NONE. The save of the first ends when its program closes it. For the
// save of the second nothing changes: it ends after 45 s of silence.
func TestBothKindsOfMountAtOneServer(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		defer func() { testCred = rpc.NewAuthUnix("t", 0, 0).Auth() }()
		k := a.withKernel()
		body := patternedPayload(testLarge, 1)

		testCred = rpc.AuthNull
		old := a.created("x.mov")
		oldProgram := k.opens(a.fileOf(old))
		a.committed(old, 0, body)

		testCred = rpc.NewAuthUnix("", 0, 20).Auth()
		fh, e, p := a.begun(k, "new.mov", body)
		p.closes()
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		endsSoon(t, e, "the save of the mount with AUTH_SYS, after its close")

		testCred = rpc.AuthNull
		oldProgram.closes()
		a.c.commit(old)
		oldSave := a.save("x.mov")
		if says, s := whoOf(oldSave); says != whoNotKnown || !s.hidden || s.watched {
			t.Errorf("the save of the mount with AUTH_NONE has the answer %d, %+v", says, s)
		}
		a.endsBySilence(oldSave, "the save of the mount with AUTH_NONE")
		a.allSent(map[string][]byte{"x.mov": body, "new.mov": body})
	})
}

// modelProgram is a program on a Mac, with the kernel between it and the server. What the
// program has written lies in the kernel until that sends it: at once, at a flush, or at
// the close. At a close the kernel takes the file away from the program first, and then
// sends the rest and one COMMIT.
type modelProgram struct {
	a       *offlineApp
	c       *macClient
	k       *fakeKernel
	rng     *rand.Rand
	n       int
	name    string // as the folder shows it now
	names   []string
	fh      []byte
	body    []byte
	wrote   int // what the program wrote
	sent    int // what the server has
	p       *program
	open    atomic.Bool // the program has the file, or bytes of its close are on their way
	far     atomic.Bool // it stayed away for so long that its file could count as closed
	late    int         // WRITEs of a close that came late
	again   int         // how often it opened the file again
	removed bool
	steps   []string
	failed  string
}

func (m *modelProgram) fail(format string, args ...any) {
	if m.failed == "" {
		m.failed = fmt.Sprintf(format, args...)
	}
}

func (m *modelProgram) send() {
	if m.sent < m.wrote {
		if _, _, ok := m.c.writeAt(m.fh, m.sent, m.body[m.sent:m.wrote]); !ok {
			m.fail("WRITE: %v", m.c.log)
		}
		m.sent = m.wrote
	}
}

func (m *modelProgram) flush() {
	m.send()
	if m.c.commit(m.fh) != stOK {
		m.fail("COMMIT: %v", m.c.log)
	}
}

func (m *modelProgram) nap(longest time.Duration) {
	time.Sleep(time.Duration(m.rng.Int64N(int64(longest))))
}

// close: the kernel takes the file away, sends what it holds, and one COMMIT. A look can come
// between any two of these, and the last WRITEs can stand still for up to four seconds.
func (m *modelProgram) close() (shut time.Time) {
	m.p.closes()
	if m.sent < m.wrote && m.rng.IntN(2) == 0 {
		m.late++
		m.nap(4 * time.Second)
	} else {
		m.nap(100 * time.Millisecond)
	}
	m.send()
	m.nap(100 * time.Millisecond)
	shut = time.Now()
	m.open.Store(false)
	if m.c.commit(m.fh) != stOK {
		m.fail("the COMMIT of the close: %v", m.c.log)
	}
	return shut
}

// run does a random order of steps, and closes the file at its end, or is killed before.
func (m *modelProgram) run() {
	rng := m.rng
	if !m.c.save("/"+m.name, nil) {
		m.fail("CREATE: %v", m.c.log)
		return
	}
	_, m.fh = m.c.lookup("/" + m.name)
	m.p = m.k.opens(m.a.fileOf(m.fh))
	m.open.Store(true)
	killAt := len(m.body) + 1
	if rng.IntN(8) == 0 {
		killAt = largeSaveBytes + 1 + rng.IntN(len(m.body)-largeSaveBytes-1)
	}
	// A program that makes a large file writes at once. (A file of less than 1 MiB is a
	// small file to the app, and one that is open and silent gets its name: it can be a lock.)
	m.wrote = (1 + rng.IntN(4)) << 20
	m.send()
	m.steps = append(m.steps, fmt.Sprintf("write to %d", m.wrote))
	for m.wrote < len(m.body) && m.wrote < killAt && m.failed == "" {
		if m.again < 2 && rng.IntN(10) == 0 { // it closes the file, and opens it again within half a second
			shut := m.close()
			m.nap(testSettle)
			m.p = m.k.opens(m.a.fileOf(m.fh))
			m.c.size(m.fh) // macOS forgot the attributes at the close, so the open asks for them
			if m.again++; time.Since(shut) > whoSettle {
				m.far.Store(true) // the machine was slow: this was a real close
			}
			m.open.Store(true)
			m.steps = append(m.steps, "close and open again")
		}
		switch step := rng.IntN(12); {
		case step < 5: // it writes, and the kernel sends that at once, or keeps it
			m.wrote = min(m.wrote+(1+rng.IntN(8))<<20, len(m.body), killAt)
			if rng.IntN(3) != 0 {
				m.send()
			}
			m.steps = append(m.steps, fmt.Sprintf("write to %d", m.wrote))
		case step < 7: // a flush of the program, or macOS writes the file out
			m.flush()
			m.steps = append(m.steps, "flush")
		case step < 10: // the program is silent, with the file open
			pause := []time.Duration{2 * time.Second, early, 20 * time.Second, notYet, nameTime, 3 * time.Minute, 9 * time.Minute}[rng.IntN(7)]
			m.steps = append(m.steps, "pause "+pause.String())
			if e, ok := m.a.spool.LookupActive(m.name); ok {
				// The looks go on meanwhile. A real pause gives them the five seconds
				// that a silence needs before it counts; this one is made up, so it
				// waits for the answer of one question after the last WRITE instead.
				time.Sleep(whoPoll + 50*time.Millisecond)
				known := false
				for end := time.Now().Add(1500 * time.Millisecond); !known && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
					_, state := whoOf(e)
					known = state.hidden || state.told.After(state.wrote)
				}
				if !known { // its volume went away: it opened the file again, and writes on
					m.wrote = min(m.wrote+1<<20, len(m.body), killAt)
					m.send()
					break
				}
				silentFor(e, pause)
				m.a.spool.sweepOnce(usualIdle)
				m.a.drainer.wakeNonBlocking()
				m.nap(3 * frontPoll)
			}
		case step == 10 && len(m.names) == 1 && !m.removed: // it gives its file another name
			to := m.name + ".named"
			if !m.c.rename("/"+m.name, "/"+to) {
				m.fail("RENAME: %v", m.c.log)
			}
			m.name, m.names = to, append(m.names, to)
			m.steps = append(m.steps, "rename")
		case step == 11 && !m.removed && rng.IntN(3) == 0: // it deletes its open file: macOS hides it under another name
			to := fmt.Sprintf(".nfs.%08x", 0x20000000+m.n)
			if !m.c.rename("/"+m.name, "/"+to) {
				m.fail("RENAME of a deleted file: %v", m.c.log)
			}
			m.name, m.names, m.removed = to, append(m.names, to), true
			m.steps = append(m.steps, "delete")
		}
	}
	if m.wrote >= killAt {
		m.steps = append(m.steps, "kill")
	}
	// The close, or the end of a program that was killed: the kernel takes the file away,
	// sends what it holds, and one COMMIT. A look can come between any two of these.
	m.close()
	if m.rng.IntN(2) == 0 {
		m.p.ends()
	}
	if m.removed {
		if st := m.c.remove("/" + m.name); st != stOK {
			m.fail("REMOVE: %d", st)
		}
	}
	m.steps = append(m.steps, "close")
}

// The challenge of the work: 200 programs, each with its own random order of writes,
// flushes, pauses up to nine minutes, a new name, a delete, a kill and a close, 20 at a
// time, with the looks of the server falling where they fall. Some close the file and open it
// again within half a second, the last WRITEs of some closes come up to four seconds late, and
// three times the volume goes by force and is mounted again. A teammate lists the folder
// all the time and never sees a file of a program that has it open. At the end the server
// has every file whole, as its program left it.
func TestRandomOrdersShowNoHalfFile(t *testing.T) {
	orders, atOnce := 100, 20 // on each of the two engines
	if raceEnabled {
		// The files of 100 programs are 2 GB. With the race detector the test then took
		// 22 GB of memory, more than a test machine has.
		orders, atOnce = 24, 8
	}
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		// Twenty programs at once fill the room for local copies faster than a slow machine
		// uploads. Their WRITEs wait and come again then, as those of a Mac do. With the
		// limit of the other tests (50 ms without an upload) they got "no space".
		capacityWaitDeadline = time.Minute // startStoppableApp puts it back
		a.spool.who.settle.Store(0)        // the five seconds of the app: last WRITEs come up to four late
		seed := uint64(time.Now().UnixNano())
		if s := os.Getenv("JM_TEST_SEED"); s != "" {
			seed, _ = strconv.ParseUint(s, 10, 64)
		}
		t.Logf("JM_TEST_SEED=%d", seed)
		rng := rand.New(rand.NewPCG(seed, 69))
		programs := make([]*modelProgram, orders)
		clients := make([]*macClient, atOnce)
		for i := range clients {
			clients[i] = a.dial()
		}
		for n := range programs {
			size := largeSaveBytes + 1<<20 + rng.IntN(6<<20)
			programs[n] = &modelProgram{a: a, k: k, n: n, name: fmt.Sprintf("order-%03d.mov", n), body: patternedPayload(size, byte(n)),
				rng: rand.New(rand.NewPCG(seed, uint64(n)))}
			programs[n].names = []string{programs[n].name}
		}
		// The teammate.
		var half sync.Map // name: what was seen
		stop, done := make(chan struct{}), make(chan struct{})
		byName := func(name string) *modelProgram {
			var n int
			if _, err := fmt.Sscanf(name, "order-%03d.mov", &n); err == nil && n < len(programs) {
				return programs[n]
			}
			if _, err := fmt.Sscanf(name, ".nfs.%08x", &n); err == nil && n-0x20000000 < len(programs) && n >= 0x20000000 {
				return programs[n-0x20000000]
			}
			return nil
		}
		go func() {
			defer close(done)
			for {
				names, _ := a.server()
				for _, name := range names {
					if m := byName(name); m != nil && m.open.Load() && !m.far.Load() {
						half.LoadOrStore(name, "the server shows it while its program has it open")
					} else if m != nil && strings.HasPrefix(name, ".nfs.") {
						half.LoadOrStore(name, "the server shows a file that its program deleted")
					}
				}
				select {
				case <-stop:
					return
				case <-time.After(20 * time.Millisecond):
				}
			}
		}()
		slots := make(chan *macClient, atOnce)
		for _, c := range clients {
			slots <- c
		}
		var wg sync.WaitGroup
		for _, m := range programs {
			m.c = <-slots
			wg.Add(1)
			go func() {
				defer func() { slots <- m.c; wg.Done() }()
				m.run()
			}()
		}
		ran := make(chan struct{})
		go func() {
			for n := range uint64(3) {
				rng := rand.New(rand.NewPCG(seed, 1000+n))
				select {
				case <-ran:
					return
				case <-time.After(3 * time.Second):
					k.remount(func() time.Duration { return time.Duration(1 + rng.Int64N(int64(time.Second))) })
				}
			}
		}()
		wg.Wait()
		close(ran)
		// Every save ends by itself: its program was seen, and it closed the file. One that
		// a look caught twice in the middle of its close ends by silence.
		want := map[string][]byte{}
		for _, m := range programs {
			if m.failed != "" {
				t.Errorf("order %d (%s): %s", m.n, strings.Join(m.steps, ", "), m.failed)
			}
			if !m.removed {
				want[m.name] = m.body[:m.wrote]
			}
		}
		slow := 0
		for deadline := time.Now().Add(12 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			left := 0
			for _, e := range a.spool.index.Snapshot() {
				if !e.IsClosed() {
					if left++; time.Now().After(deadline) {
						slow++
						whoQuietFor(e, nameTime)
					}
				}
			}
			if left == 0 {
				break
			}
			if time.Now().After(deadline) {
				a.spool.sweepOnce(usualIdle)
				deadline, slow = time.Now().Add(time.Second), 0
			}
		}
		for end := time.Now().Add(3 * time.Minute); a.waiting() != 0 && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			a.send() // 2 GB go up: a slow machine needs more than the time of allSent
		}
		a.allSent(want)
		time.Sleep(100 * time.Millisecond)
		close(stop)
		<-done
		half.Range(func(name, what any) bool {
			m := byName(name.(string))
			t.Errorf("%s: %s (order %d: %s)", name, what, m.n, strings.Join(m.steps, ", "))
			return true
		})
		walks, shorts := k.counts()
		late, again, far := 0, 0, 0
		for _, m := range programs {
			late, again = late+m.late, again+m.again
			if m.far.Load() {
				far++
			}
		}
		t.Logf("%d orders, %d closes with late WRITEs, %d opened again (%d after more than %v), %d remounts; %d walks, %d short questions",
			orders, late, again, far, whoSettle, k.Mount()[1], walks, shorts)
	})
}
