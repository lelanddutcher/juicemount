//go:build linux || darwin

package nfs

import (
	"slices"
	"sync"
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
	mu      sync.Mutex
	open    map[uint64][]openfiles.Holder
	partial bool          // a walk cannot read every program
	away    bool          // the volume is not mounted
	takes   time.Duration // a walk takes so long
	// stuck, when set, makes each walk wait until it is closed: the kernel stands still.
	stuck chan struct{}
	// before, when set, runs at the begin of each walk, after its picture is taken.
	before        func(n int)
	walks, shorts int
}

func (k *fakeKernel) Writers() (openfiles.Look, error) {
	look := openfiles.Look{Began: time.Now(), Whole: true}
	k.mu.Lock()
	k.walks++
	n, stuck, before, takes := k.walks, k.stuck, k.before, k.takes
	if k.away {
		k.mu.Unlock()
		return look, openfiles.ErrNoVolume
	}
	look.Whole = !k.partial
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
	look.Took = time.Since(look.Began)
	return look, nil
}

func (k *fakeKernel) Holds(h openfiles.Holder) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.shorts++
	if k.away {
		return false, openfiles.ErrNoVolume
	}
	return slices.Contains(k.open[h.File], h), nil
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
	p := &program{k, openfiles.Holder{PID: int32(1000 + len(k.open)), FD: 3, File: file, Program: "export"}}
	k.open[file] = append(k.open[file], p.h)
	return p
}

// closes: the kernel takes the file away from the program. Its last WRITEs come after this.
func (p *program) closes() {
	p.k.mu.Lock()
	defer p.k.mu.Unlock()
	p.k.open[p.h.File] = slices.DeleteFunc(p.k.open[p.h.File], func(h openfiles.Holder) bool { return h == p.h })
}

// withKernel gives the app a kernel that can be asked, and makes the looks read uid 0.
func (a *offlineApp) withKernel() *fakeKernel {
	a.t.Helper()
	was := seesUser
	seesUser = func(uid uint32) bool { return uid == 0 }
	a.t.Cleanup(func() { seesUser = was })
	k := &fakeKernel{}
	a.asksKernel(k)
	return k
}

// asksKernel: the app that runs now asks k. After a.run() it is another app.
func (a *offlineApp) asksKernel(k *fakeKernel) { a.spool.SetOpenFiles(func() OpenFiles { return k }) }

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
		if seen := stop(); !slices.Equal(seen, []int{len(body)}) {
			t.Errorf("a teammate saw the sizes %v, want only %d", seen, len(body))
		}
		if n := sent.Load(); n != int64(len(body)) {
			t.Errorf("%d bytes went up for a file of %d: some went twice, or not ahead", n, len(body))
		}
		t.Logf("the save ended %v after the COMMIT of the close", took.Round(10*time.Millisecond))
	})
}

// RULE 0, the way it is met. A program writes a whole large file and closes it: the save
// ends about half a second after the COMMIT, not after 5 or 45 s.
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
		if took < whoSettle {
			t.Errorf("the save ended %v after the COMMIT: the last WRITEs of a close can come within %v", took, whoSettle)
		}
		a.allSent(map[string][]byte{"x.mov": body})
		stop()
		t.Logf("the save ended %v after the COMMIT of the close", took.Round(10*time.Millisecond))
	})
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
	time.Sleep(whoSettle + 4*whoPoll) // time enough for a look and its wait
	if says, state := whoOf(e); says == whoClosed {
		a.t.Fatalf("%s: the save counts as closed: %+v", what, state)
	}
	if e.IsClosed() {
		a.t.Fatalf("%s: the save ended at once", what)
	}
	silentFor(e, early)
	a.spool.sweepOnce(usualIdle)
	silentFor(e, notYet)
	a.spool.sweepOnce(usualIdle)
	if e.IsClosed() {
		a.t.Fatalf("%s: the save ended before 45 s of silence", what)
	}
	silentFor(e, nameTime)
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
		first, _ := k.counts()
		var again *program
		k.mu.Lock()
		k.before = func(n int) {
			if n == first+1 { // the walk after the close: its picture has nobody
				a.committed(fh, testHalf, body[testHalf:])
				again = k.opens(a.fileOf(fh))
			}
		}
		k.mu.Unlock()
		p.closes()
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		untilTrue(t, "the walk after the close ran", func() bool { walks, _ := k.counts(); return walks > first })
		a.staysOpen(e, 2*whoSettle+4*whoPoll, "after a look that began before the last WRITE")
		if _, state := whoOf(e); !state.nobody.IsZero() {
			t.Errorf("the look counts as one that saw nobody: %+v", state)
		}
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

// RULE 0, the wait after the look. macOS takes the file away from its program before it
// sends the last WRITEs. A look in that moment sees nobody, and an older COMMIT covers all
// bytes that the server has. The save waits half a second, the WRITEs come, and it ends
// only after the COMMIT of the close, with a wait twice as long.
func TestTheLastWritesOfACloseComeAfterTheLook(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		body := patternedPayload(testLarge, 1)
		stop := a.teammateSees("x.mov", body)
		fh, e, p := a.begun(k, "x.mov", body[:testHalf]) // with a COMMIT of macOS's own
		p.closes()
		a.spool.whoWake()
		untilTrue(t, "a look sees nobody", func() bool { _, s := whoOf(e); return !s.nobody.IsZero() })
		a.put(fh, testHalf, body[testHalf:]) // the last WRITEs
		if e.IsClosed() {
			t.Fatal("the save ended between the look and the last WRITEs")
		}
		if _, s := whoOf(e); s.wrong != 1 || !s.nobody.IsZero() {
			t.Fatalf("after a WRITE that followed the look: %+v", s)
		}
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		if took := endsSoon(t, e, "after the COMMIT of the close"); took < 2*whoSettle {
			t.Errorf("the save ended %v after the COMMIT; after one look that was too early the wait is %v", took, 2*whoSettle)
		}
		a.allSent(map[string][]byte{"x.mov": body})
		if seen := stop(); !slices.Equal(seen, []int{len(body)}) {
			t.Errorf("a teammate saw the sizes %v, want only %d", seen, len(body))
		}
	})
}

// RULE 3. A program that writes after nobody has the file open (a memory map, or a writer
// that no look reads) is caught twice. Then no look is believed any more, and the save
// ends by silence, as before.
func TestTwoWrongLooksEndTheTrust(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		const step = 2 << 20
		body := patternedPayload(testLarge, 1)
		stop := a.teammateSees("x.mov", body)
		fh, e, p := a.begun(k, "x.mov", body[:testHalf])
		p.closes()
		for n := 1; n <= whoWrongLooks; n++ {
			a.spool.whoWake()
			untilTrue(t, "a look sees nobody", func() bool { _, s := whoOf(e); return !s.nobody.IsZero() })
			off := testHalf + (n-1)*step
			a.committed(fh, off, body[off:off+step])
			if e.IsClosed() {
				t.Fatalf("the save ended before WRITE %d that followed a look", n)
			}
		}
		if says, s := whoOf(e); says != whoNotKnown || !s.seen.IsZero() {
			t.Fatalf("after two looks that a WRITE followed the answer is %d, %+v", says, s)
		}
		rest := testHalf + whoWrongLooks*step
		a.committed(fh, rest, body[rest:])
		a.notKnown(e, "after two wrong looks", body)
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

// A small file ends as before, also when a program keeps it open: a lock or a marker must
// get its name at once.
func TestSmallSaveThatStaysOpenEndsAsBefore(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		body := patternedPayload(largeSaveBytes, 1)
		fh := a.created("x.lock")
		k.opens(a.fileOf(fh))
		a.committed(fh, 0, body)
		e := a.save("x.lock")
		untilTrue(t, "a look was made", func() bool { _, s := whoOf(e); return !s.looked.IsZero() })
		if says, _ := whoOf(e); says != whoNotKnown {
			t.Errorf("a save of 16 MiB has the answer %d", says)
		}
		silentFor(e, early)
		untilTrue(t, "the save ends after the usual silence", e.IsClosed)
		a.allSent(map[string][]byte{"x.lock": body})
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
		e.who.seen, e.who.wrong = time.Now(), 0 // keep it a save that asks, whatever the looks said
		e.mu.Unlock()
	}
	over := time.Since(began)
	looks, _, spent, _ := a.spool.WhoCost()
	allowed := whoBank + over/whoShare + 2*k.takes
	if spent > allowed {
		t.Errorf("%d looks took %v in %v; allowed are %v (what was saved, and 1 %%)", looks, spent, over, allowed)
	}
	if looks < 3 {
		t.Errorf("only %d looks: the test did not make them necessary", looks)
	}
	t.Logf("%d COMMITs in %v wanted a look each; %d looks were made, %v in all", writes, over.Round(time.Millisecond), looks, spent.Round(time.Millisecond))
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
					a.spool.whoWake()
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
				if err != nil || len(saves) != 1 || saves[0].Path != "x.mov" || saves[0].Size != int64(testHalf) || saves[0].LastError != savedHalfUp {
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
