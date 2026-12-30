//go:build linux || darwin

package nfs

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/openfiles"
)

// "Closed" must be true. Each test here has an order of events in which a rule that is too
// simple gave half a file its name.

// shownWithin: how long until the server shows name, and how many bytes it has then. Zero:
// not within d.
func (a *offlineApp) shownWithin(name string, d time.Duration) (after time.Duration, bytes int) {
	for began := time.Now(); time.Since(began) < d; time.Sleep(10 * time.Millisecond) {
		if got, there := a.atName(name); there {
			return time.Since(began), len(got)
		}
	}
	return 0, 0
}

// noHalfFile: the server does not show x.mov within d.
func (a *offlineApp) noHalfFile(e *SpoolEntry, d time.Duration, what string) {
	a.t.Helper()
	if took, n := a.shownWithin("x.mov", d); n != 0 {
		says, state := whoOf(e)
		a.t.Errorf("%s: half a file has its name: %d of %d bytes after %v; the answer is %d, %+v",
			what, n, testLarge, took.Round(10*time.Millisecond), says, state)
	}
}

// A program pauses with its half file open. The volume goes away by force, and it is mounted
// again, at once or after a while. No program has a file open on the new mount, and nobody
// closed one.
func TestRemountIsNotAClose(t *testing.T) {
	oldIdle := testSmallSpoolFinalizeIdle.Swap(int64(time.Second))
	t.Cleanup(func() { testSmallSpoolFinalizeIdle.Store(oldIdle) })
	for _, gone := range []time.Duration{0, 400 * time.Millisecond} {
		for _, committed := range []bool{false, true} {
			name := "gone for " + gone.String()
			if committed { // a COMMIT comes over the new mount, as when macOS or another program opens the file
				name += ", then a COMMIT"
			}
			t.Run(name, func(t *testing.T) {
				a := pauseApp(t, true)
				k := a.withKernel()
				body := patternedPayload(testLarge, 1)
				fh, e, _ := a.begun(k, "x.mov", body[:testHalf])
				k.mu.Lock()
				k.away = gone > 0
				k.mu.Unlock()
				k.remount(func() time.Duration { return 0 })
				time.Sleep(gone)
				k.mu.Lock()
				k.away = false
				k.mu.Unlock()
				if committed {
					a.c.commit(fh)
				}
				a.noHalfFile(e, 1800*time.Millisecond, "after the volume was mounted again")
			})
		}
	}
}

// The volume leaves between the two looks that must see nobody. The close was real, but the
// second look is about another mount: "not known".
func TestRemountBetweenTheTwoLooks(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	fh, e, p := a.begun(k, "x.mov", patternedPayload(testLarge, 1))
	p.closes()
	a.c.commit(fh)
	untilTrue(t, "a look sees nobody", func() bool { _, s := whoOf(e); return !s.nobody.IsZero() })
	k.remount(func() time.Duration { return 0 })
	time.Sleep(2 * testSettle)
	if says, s := whoOf(e); says != whoNotKnown || !s.seen.IsZero() || e.IsClosed() {
		t.Errorf("two looks at two mounts gave the answer %d: %+v", says, s)
	}
}

// An older COMMIT covers what came. The program writes the rest and closes the file, and its
// last WRITEs reach the server late. Also after a pause that was longer than every silence:
// the silence begins at the close, not at the last WRITE.
func TestLastWritesOfACloseComeLate(t *testing.T) {
	for _, late := range []time.Duration{300 * time.Millisecond, 2 * time.Second, 4 * time.Second} {
		for _, pause := range []time.Duration{0, 9 * time.Minute} {
			t.Run(late.String()+" after a pause of "+pause.String(), func(t *testing.T) {
				a := pauseApp(t, true)
				k := a.withKernel()
				body := patternedPayload(testLarge, 1)
				stop := a.teammateSees("x.mov", body)
				fh, e, p := a.begun(k, "x.mov", body[:testHalf])
				time.Sleep(600 * time.Millisecond) // the kernel says "open" after that COMMIT
				silentFor(e, pause)
				p.closes()
				a.noHalfFile(e, late, "before the last WRITEs")
				a.committed(fh, testHalf, body[testHalf:])
				endsSoon(t, e, "after the COMMIT of the close")
				a.allSent(map[string][]byte{"x.mov": body})
				onlyWhole(t, stop(), len(body))
			})
		}
	}
}

// A program flushes its file, writes the rest and closes it, all within a millisecond. No look
// and no question of the goroutine falls between the flush and the close, so by the times
// alone the COMMIT of the flush looks like the one of the close. The question that is
// asked before the answer to the COMMIT tells them apart.
func TestFlushJustBeforeTheCloseIsNotTheClose(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	body := patternedPayload(testLarge, 1)
	fh, e, p := a.begun(k, "x.mov", body[:testHalf])
	if a.c.commit(fh) != stOK { // the program waits for this answer
		t.Fatal(a.c.log)
	}
	p.closes() // and then writes the rest, and closes; its WRITEs stand still
	a.noHalfFile(e, 4*time.Second, "after a flush just before the close")
	a.committed(fh, testHalf, body[testHalf:])
	endsSoon(t, e, "after the COMMIT of the close")
}

// A program flushes the whole file and closes it without a change: no COMMIT follows the close.
// While the program runs, the save ends by silence. When it has ended, all of its closes are
// over, and the save ends at once.
func TestProgramThatEndedHasClosedItsFile(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		body := patternedPayload(testLarge, 1)
		_, e, p := a.begun(k, "x.mov", body)
		p.closes()
		a.noHalfFile(e, 2*time.Second, "while the program runs") // it is whole, but nobody knows that
		p.ends()
		if took := endsSoon(t, e, "after the end of the program"); took < testSettle {
			t.Errorf("the save ended %v after its program, before the second look", took)
		}
		a.allSent(map[string][]byte{"x.mov": body})
	})
}

// Two programs had the file. One of them has ended. The other one runs, and its last WRITEs can
// still be on their way.
func TestOneOfTwoProgramsEnded(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	fh, e, first := a.begun(k, "x.mov", patternedPayload(testLarge, 1)[:testHalf])
	second := k.opens(a.fileOf(fh))
	first.closes()
	untilTrue(t, "a look sees the second program", func() bool { _, s := whoOf(e); return len(s.pids) == 2 })
	second.ends()
	a.noHalfFile(e, 3*time.Second, "while the first program runs")
	first.ends()
	endsSoon(t, e, "after the end of both")
}

// A program closes the file and opens it again 200 ms after the look that saw nobody, to
// write its header, and computes. The second look sees it.
func TestOpenedAgainWithinTheWait(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	body := patternedPayload(testLarge, 1)
	fh, e, p := a.begun(k, "x.mov", body[:testHalf])
	p.closes()
	a.c.commit(fh)
	untilTrue(t, "a look sees nobody", func() bool { _, s := whoOf(e); return !s.nobody.IsZero() })
	time.Sleep(200 * time.Millisecond)
	p = k.opens(a.fileOf(fh))
	a.noHalfFile(e, 4*time.Second, "while a program has it open again")
	if says, _ := whoOf(e); says != whoOpen {
		t.Errorf("the answer is %d while a program has it open again", says)
	}
	a.put(fh, testHalf, body[testHalf:])
	p.closes()
	a.c.commit(fh)
	endsSoon(t, e, "after the second close")
}

// The same, but the program has closed the file again before the second look, and its last WRITE
// stands still. No look saw it. The five seconds between the looks are for this, too.
func TestOpenedAndClosedAgainWithinTheWait(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	a.spool.who.settle.Store(0)
	body := patternedPayload(testLarge, 1)
	fh, e, p := a.begun(k, "x.mov", body[:testHalf])
	p.closes()
	a.c.commit(fh)
	untilTrue(t, "a look sees nobody", func() bool { _, s := whoOf(e); return !s.nobody.IsZero() })
	time.Sleep(200 * time.Millisecond)
	p = k.opens(a.fileOf(fh))
	a.c.size(fh) // the GETATTR of the open
	p.closes()
	a.noHalfFile(e, 4*time.Second, "while the last WRITE of the second close is on its way")
	a.committed(fh, testHalf, body[testHalf:])
	a.notKnown(e, "a change that no look saw a program for", body)
}

// The second look comes five seconds after the first one, whether somebody looks at the file
// or not: macOS itself asks for the attributes after each close.
func TestSaveEndsFiveSecondsAfterItsClose(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	a.spool.who.settle.Store(0)
	fh, e, p := a.begun(k, "x.mov", patternedPayload(testLarge, 1))
	p.closes()
	a.c.commit(fh)
	began := time.Now()
	for !e.IsClosed() && time.Since(began) < 9*time.Second {
		a.c.size(fh)
		time.Sleep(50 * time.Millisecond)
	}
	if took := time.Since(began); took < smallSpoolFinalizeIdle || took > smallSpoolFinalizeIdle+2*time.Second {
		t.Errorf("the save ended after %v, want %v", took, smallSpoolFinalizeIdle)
	}
}

// lateKernel is a kernel whose walk reaches the program in question 20 ms after it began, as
// a real one does: it is asked for one program after the other.
type lateKernel struct{ *fakeKernel }

func (k lateKernel) Writers() (openfiles.Look, error) {
	began := time.Now()
	time.Sleep(20 * time.Millisecond)
	look, err := k.fakeKernel.Writers()
	look.Began, look.Took = began, time.Since(began)
	return look, err
}

// No look has seen a program that opened the file a moment ago. It flushes, writes its last
// part and closes, and these WRITEs stand still. The question at the COMMIT must find it.
func TestFlushOfAProgramThatNoLookSawIsNotAClose(t *testing.T) {
	const more = 4 << 20
	for _, withCommit := range []bool{false, true} {
		t.Run(fmt.Sprintf("closed before with a COMMIT %v", withCommit), func(t *testing.T) {
			a := pauseApp(t, true)
			k := a.withKernel()
			a.asksKernel(lateKernel{k})
			body := patternedPayload(testLarge, 1)
			fh, e, p := a.begun(k, "x.mov", body[:testHalf])
			sent := testHalf
			p.closes()
			if withCommit {
				a.c.commit(fh)
				untilTrue(t, "a look sees nobody", func() bool { _, s := whoOf(e); return !s.nobody.IsZero() })
				time.Sleep(100 * time.Millisecond)
				p = k.opens(a.fileOf(fh))
			} else { // nothing new since its flush: macOS sends no COMMIT, and the program runs on
				untilTrue(t, "a question finds the file closed", func() bool { _, s := whoOf(e); return !s.left.IsZero() })
				time.Sleep(300 * time.Millisecond)
				p = k.opens(a.fileOf(fh))
				a.put(fh, sent, body[sent:sent+more])
				sent += more
			}
			if a.c.commit(fh) != stOK { // the flush: the program has the file, and waits for this answer
				t.Fatal(a.c.log)
			}
			p.closes()
			a.noHalfFile(e, 3*time.Second, "after the flush of a program that no look saw")
			a.committed(fh, sent, body[sent:])
			endsSoon(t, e, "after the COMMIT of the close")
		})
	}
}

// Threads of the macOS kernel send a COMMIT of their own while a close still sends its last
// WRITEs. Nobody has the file then. The five seconds between the two looks are for that.
func TestCommitOfTheKernelDuringAClose(t *testing.T) {
	const more = 4 << 20
	a := pauseApp(t, true)
	k := a.withKernel()
	a.spool.who.settle.Store(0)
	body := patternedPayload(testLarge, 1)
	fh, e, p := a.begun(k, "x.mov", body[:testHalf])
	a.put(fh, testHalf, body[testHalf:testHalf+more])
	p.closes()
	if a.c.commit(fh) != stOK {
		t.Fatal(a.c.log)
	}
	a.noHalfFile(e, 4*time.Second, "after a COMMIT in the middle of the close")
	a.committed(fh, testHalf+more, body[testHalf+more:])
	a.notKnown(e, "last WRITEs that came after the COMMIT", body)
}

// The question of a COMMIT found the file closed. While the COMMIT writes to the disk, a
// second program opens it and a look sees that. The older answer must not count.
func TestAnswerOfACommitThatIsOlderThanALook(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	fh, e, first := a.begun(k, "x.mov", patternedPayload(testLarge, 1)[:testHalf])
	first.closes()
	q := e.askAtCommit()
	if q == nil {
		t.Fatal("the COMMIT asks nothing")
	}
	untilTrue(t, "its question finds the file closed", func() bool { _, s := whoOf(e); return !s.left.IsZero() })
	second := k.opens(a.fileOf(fh))
	untilTrue(t, "a look sees the second program", func() bool {
		_, s := whoOf(e)
		return len(s.holders) == 1 && s.holders[0] == second.h
	})
	e.markCommitted(q.closedNow(a.spool))
	if _, s := whoOf(e); s.ofClose {
		t.Error("a program has the file open, and the COMMIT counts as the one of a close")
	}
	second.closes() // its WRITEs and its COMMIT stand still
	a.noHalfFile(e, 2*time.Second, "after the close of the second program")
}

// The walks of COMMITs are paid for as those of the goroutine: when they have used up their
// share, a COMMIT asks none, and counts as a flush.
func TestWalksOfCommitsAreLimited(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	fh, e, p := a.begun(k, "x.mov", patternedPayload(testLarge, 1))
	p.closes()
	untilTrue(t, "a question finds the file closed", func() bool { _, s := whoOf(e); return !s.left.IsZero() })
	a.spool.who.paid.Store(whoClock(time.Now().Add(whoBank*whoShare + time.Minute)))
	if e.askAtCommit() != nil {
		t.Error("a COMMIT asks for a walk that is not paid for")
	}
	a.c.commit(fh)
	if _, s := whoOf(e); s.ofClose {
		t.Error("a COMMIT that asked nobody counts as the one of a close")
	}
	// The walk of the COMMIT takes longer than it was booked at: what it took counts.
	const takes = 300 * time.Millisecond
	k.mu.Lock()
	k.takes = takes
	k.mu.Unlock()
	a.spool.who.paid.Store(0)
	before := whoClock(time.Now())
	a.c.commit(fh)
	if _, s := whoOf(e); !s.ofClose {
		t.Errorf("the COMMIT of the close does not count: %+v", s)
	}
	if moved := time.Duration(a.spool.who.paid.Load() - before); moved < takes*whoShare {
		t.Errorf("a walk of %v for a COMMIT moved the budget by %v, not by %v", takes, moved, takes*whoShare)
	}
}

// Each walk of a COMMIT books what it is likely to cost before it begins. Eight COMMITs at
// once, with walks of 80 ms, may not book more than the bank holds and one walk: the look
// at a new save would wait for that debt.
func TestWalksOfCommitsAtOnceBookTheirCost(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	_, e, p := a.begun(k, "x.mov", patternedPayload(testLarge, 1))
	p.closes()
	untilTrue(t, "a question finds the file closed", func() bool { _, s := whoOf(e); return !s.left.IsZero() })
	time.Sleep(300 * time.Millisecond) // the goroutine's walk after that is over
	const takes = 80 * time.Millisecond
	k.mu.Lock()
	k.takes = takes
	k.mu.Unlock()
	w := &a.spool.who
	w.walkTook.Store(int64(takes)) // the last walk took as long
	w.paid.Store(0)
	before, _ := k.counts()
	var asks []*commitAsk
	for range whoCommitAsks {
		if q := e.askAtCommit(); q != nil {
			asks = append(asks, q)
		}
	}
	for _, q := range asks {
		q.closedNow(a.spool)
	}
	walks, _ := k.counts()
	bank := w.bankAt(time.Now())
	t.Logf("%d of %d COMMITs walked, %d walks in all; the bank is %v", len(asks), whoCommitAsks, walks-before, bank.Round(time.Millisecond))
	if want := int(whoBank/takes) + 1; len(asks) > want {
		t.Errorf("%d COMMITs walked at once; the bank pays for %d", len(asks), want)
	}
	if bank < -2*takes {
		t.Errorf("after the walks the bank is %v: more than one walk beyond it was booked", bank.Round(time.Millisecond))
	}
}

// A walk of the goroutine books its cost when it begins: a COMMIT that comes while it runs
// sees it, and the two together take no more than the bank holds and one walk.
func TestWalkThatRunsIsBooked(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	_, e, p := a.begun(k, "x.mov", patternedPayload(testLarge, 1))
	p.closes()
	untilTrue(t, "a question finds the file closed", func() bool { _, s := whoOf(e); return !s.left.IsZero() })
	time.Sleep(300 * time.Millisecond)
	const takes = 150 * time.Millisecond
	w := &a.spool.who
	w.walkTook.Store(int64(takes))
	w.paid.Store(0)
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	k.mu.Lock()
	k.takes = takes
	walks := k.walks
	k.before = func(n int) {
		if n == walks+1 { // the goroutine's walk, after the COMMIT below
			once.Do(func() { close(held) })
			<-release
		}
	}
	k.mu.Unlock()
	e.mu.Lock()
	e.who.looked = time.Time{} // a walk is due
	e.mu.Unlock()
	a.spool.whoWake()
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("the goroutine did not walk")
	}
	q := e.askAtCommit()
	second := e.askAtCommit()
	close(release)
	if q != nil {
		q.closedNow(a.spool)
	}
	if second != nil {
		second.closedNow(a.spool)
		t.Errorf("two COMMITs walked beside a walk of the goroutine of %v: the bank of %v pays for two walks", takes, whoBank)
	}
}

// A short question costs microseconds, and it is paid for all the same.
func TestShortQuestionsArePaid(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	_, e, _ := a.begun(k, "x.mov", patternedPayload(testLarge, 1)[:testHalf])
	const takes = 50 * time.Millisecond
	k.mu.Lock()
	k.asked = func() error { time.Sleep(takes); return nil }
	k.mu.Unlock()
	w := &a.spool.who
	w.paid.Store(0)
	before := whoClock(time.Now())
	e.mu.RLock()
	want := whoWant{e: e, holders: e.who.holders}
	e.mu.RUnlock()
	a.spool.whoShort(k, want)
	if moved := time.Duration(w.paid.Load() - before); moved < takes*whoShare {
		t.Errorf("a short question of %v moved the budget by %v, not by %v", takes, moved, takes*whoShare)
	}
}

// The looks of COMMITs have used up the budget for a minute. A program begins a new file,
// flushes half of it and pauses with the file open. Its first look comes after whoFirstWait
// all the same, and only one walk goes beyond the budget in that time.
func TestFirstLookAtANewSaveWaitsTenSecondsAtMost(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	body := patternedPayload(testLarge, 1)
	w := &a.spool.who
	w.paid.Store(whoClock(time.Now().Add(whoBank*whoShare + time.Minute)))
	before, _ := k.counts()
	stop := a.teammateSees("next.mov", body)
	fh := a.created("next.mov")
	k.opens(a.fileOf(fh))
	a.committed(fh, 0, body[:testHalf])
	e := a.save("next.mov")
	began := time.Now()
	for time.Since(began) < whoFirstWait+3*time.Second {
		if _, s := whoOf(e); !s.seen.IsZero() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	waited := time.Since(began)
	_, s := whoOf(e)
	if s.seen.IsZero() {
		t.Fatalf("no look saw the program of the new save in %v", waited.Round(time.Second))
	}
	if waited < whoFirstWait-time.Second {
		t.Errorf("the first look came after %v, with a minute of looks not paid for", waited.Round(time.Millisecond))
	}
	time.Sleep(2 * time.Second)
	if walks, _ := k.counts(); walks-before > 1 {
		t.Errorf("%d walks in %v with the budget used up; one is allowed", walks-before, time.Since(began).Round(time.Second))
	}
	silentFor(e, notYet)
	a.spool.sweepOnce(usualIdle)
	if e.IsClosed() {
		t.Error("the save ended while its program has the file open")
	}
	if seen := stop(); len(seen) != 0 {
		t.Errorf("a teammate saw a file of %v bytes", seen)
	}
}

// The kernel does not say whether the program still has the file (an error of the volume, for
// one). That is no close, for the question at a COMMIT and for that of the goroutine: here
// the program has the file at the COMMIT, and closes it after that with its last WRITEs late.
func TestNoAnswerIsNotAClose(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	fh, e, p := a.begun(k, "x.mov", patternedPayload(testLarge, 1)[:testHalf])
	k.mu.Lock()
	k.asked = func() error { return syscall.EIO }
	k.mu.Unlock()
	a.c.commit(fh)
	if says, s := whoOf(e); s.ofClose || !s.left.IsZero() {
		t.Errorf("an error counts as a close: %d, %+v", says, s)
	}
	p.closes()
	a.noHalfFile(e, 3*time.Second, "after a question without an answer")
	for want, asked := range map[holds]func() error{
		holdsUnknown:  func() error { return syscall.EIO },
		holdsNoVolume: func() error { return openfiles.ErrNoVolume },
		holdsNone:     nil,
	} {
		k.mu.Lock()
		k.asked = asked
		k.mu.Unlock()
		if got := a.spool.whoHolds(k, []openfiles.Holder{p.h}); got != want {
			t.Errorf("the answer to a short question is %d, want %d", got, want)
		}
	}
}

// The question at a COMMIT stands still in the kernel. The COMMIT gets its answer after
// whoCommitWait, and the ones behind it do not wait at all for a while.
func TestCommitDoesNotWaitForAKernelThatStandsStill(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	fh, e, _ := a.begun(k, "x.mov", patternedPayload(testLarge, 1)[:testHalf])
	whoCommitWait = 300 * time.Millisecond // withKernel puts it back
	stuck := make(chan struct{})
	t.Cleanup(func() { close(stuck) })
	k.mu.Lock()
	k.asked = func() error { <-stuck; return errors.New("late") }
	k.mu.Unlock()
	for n, limit := range []time.Duration{2 * time.Second, 250 * time.Millisecond, 250 * time.Millisecond} {
		began := time.Now()
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		if took := time.Since(began); took > limit {
			t.Errorf("COMMIT %d took %v", n+1, took)
		}
	}
	if says, _ := whoOf(e); says == whoClosed {
		t.Error("no answer counts as a close")
	}
}

// A WRITE that the server has read and not begun holds the save, although the save has not
// heard of it.
func TestWriteInLineHoldsTheSave(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	fh, e, p := a.begun(k, "x.mov", patternedPayload(testLarge, 1))
	done := a.srv.Handler().WriteArrived(fh)
	p.closes()
	a.c.commit(fh)
	time.Sleep(3 * testSettle)
	if says, s := whoOf(e); says != whoOpen || e.IsClosed() {
		t.Errorf("a WRITE waits in line, and the answer is %d: %+v", says, s)
	}
	done()
	endsSoon(t, e, "when the WRITE has ended")
	if n := len(a.spool.who.inLine); n != 0 {
		t.Errorf("%d files are left in the list of WRITEs in line", n)
	}
}

// A save by rename is whole, and its program keeps the file open, as an editor does with its
// project. It ends after 45 s of silence, not after ten minutes, and the status names the program.
func TestRenamedFileThatStaysOpenEndsAfter45Seconds(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		body := patternedPayload(4<<20, 1)
		_, e, _ := a.begun(k, "p.tmp", body)
		if why := a.statusOf("p.tmp"); !strings.Contains(why, `"export" has this file open`) || !strings.Contains(why, "10 minutes") {
			t.Errorf("the status says %q", why)
		}
		silentFor(e, 9*time.Minute)
		if !a.c.rename("/p.tmp", "/project.prproj") {
			t.Fatal(a.c.log)
		}
		if why := a.statusOf("project.prproj"); !strings.Contains(why, `"export" has this file open`) || !strings.Contains(why, "45 seconds") {
			t.Errorf("after the new name the status says %q", why)
		}
		// silent for 44 s since its new name
		at := func(d time.Duration) {
			e.mu.Lock()
			e.who.signed = time.Now().Add(-d)
			e.mu.Unlock()
			silentFor(e, d)
			a.spool.sweepOnce(usualIdle)
		}
		a.spool.sweepOnce(usualIdle)
		at(notYet)
		if e.IsClosed() {
			t.Fatal("the save ended before 45 s of silence")
		}
		at(nameTime)
		if !e.IsClosed() {
			says, s := whoOf(e)
			t.Fatalf("the save did not end after 45 s of silence: %d, %+v", says, s)
		}
		a.allSent(map[string][]byte{"project.prproj": body})
	})
}

// The same for a date: the 45 s begin at the date, also when the last WRITE is long ago.
func TestDatedFileThatStaysOpenEndsAfter45Seconds(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	fh, e, _ := a.begun(k, "x.mov", patternedPayload(4<<20, 1))
	silentFor(e, 9*time.Minute)
	if _, err := a.c.v.SetAttr(fh, nfsc.Sattr3{Mtime: nfsc.SetTime{SetIt: nfsc.SetToClientTime, Time: nfsc.NFS3Time{Seconds: 1700000000}}}); err != nil {
		t.Fatal(err)
	}
	e.mu.Lock()
	sign := e.endSignLocked()
	e.mu.Unlock()
	if !sign {
		t.Fatal("a date is no sign of the end")
	}
	a.spool.sweepOnce(usualIdle)
	if e.IsClosed() {
		t.Fatal("the save ended at its date")
	}
	e.mu.Lock()
	e.who.signed = time.Now().Add(-nameTime)
	e.mu.Unlock()
	a.spool.sweepOnce(usualIdle)
	if !e.IsClosed() {
		t.Error("the save did not end 45 s after its date")
	}
}

// statusOf is what the status says about a save that waits. It is not stalled.
func (a *offlineApp) statusOf(name string) string {
	a.t.Helper()
	st, err := BuildSpoolStatus(a.spool, a.drainer)
	if err != nil {
		a.t.Fatal(err)
	}
	for _, v := range st.Entries {
		if v.Path == name {
			if v.Stalled {
				a.t.Errorf("%s counts as stalled while its program has it open", name)
			}
			return v.LastError
		}
	}
	a.t.Fatalf("%s is not in the status: %+v", name, st.Entries)
	return ""
}

// questionLog is a log that a test reads while others write to it.
type questionLog struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (l *questionLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *questionLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// A question that stands still is in the log, once.
func TestSlowQuestionIsInTheLog(t *testing.T) {
	was := whoSlow
	whoSlow = 20 * time.Millisecond
	defer func() { whoSlow = was }()
	var lines questionLog
	if err := jmlog.Init(jmlog.Config{Stderr: &lines}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = jmlog.Init(jmlog.Config{Stderr: os.Stderr}) }()
	fast := whoTimed("fast")
	fast()
	slow := whoTimed("does a program still still have a file open: export")
	untilTrue(t, "the line", func() bool { return strings.Contains(lines.String(), "still have a file open: export") })
	slow()
	if strings.Contains(lines.String(), "fast") {
		t.Error("a fast question is in the log")
	}
}

// Four rules, each with the state in which it alone decides.

// "Open" gets old: whoFresh after the kernel said it last, nothing is known.
func TestOpenGetsOld(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	_, e, _ := a.begun(k, "x.mov", patternedPayload(testLarge, 1)[:testHalf])
	k.mu.Lock()
	k.asked = func() error { return syscall.EIO }
	k.partial = true
	k.mu.Unlock()
	e.mu.Lock()
	e.who.told = time.Now().Add(-whoFresh + 500*time.Millisecond)
	e.mu.Unlock()
	if says, _ := whoOf(e); says != whoOpen {
		t.Errorf("just before %v the answer is %d", whoFresh, says)
	}
	time.Sleep(700 * time.Millisecond)
	if says, _ := whoOf(e); says != whoNotKnown {
		t.Errorf("after %v the answer is %d", whoFresh, says)
	}
}

// heard gives a save that its program closed the answer of one walk.
func heard(e *SpoolEntry, began time.Time, took time.Duration, whole bool) whoState {
	e.store.whoHeard([]*SpoolEntry{e}, openfiles.Look{Began: began, Whole: whole}, took, e.who.mount)
	return e.who
}

// closedSave is a save whose last WRITE came 3 s ago and whose close sent its COMMIT 2 s ago.
func closedSave() *SpoolEntry {
	s := &SpoolStore{}
	ask := func() OpenFiles { return &fakeKernel{} }
	s.who.ask.Store(&ask)
	s.who.settle.Store(int64(testSettle))
	e := &SpoolEntry{store: s, nfsPath: "x.mov", committed: true}
	e.setEndLocked(testLarge)
	ago := func(d time.Duration) time.Time { return time.Now().Add(-d) }
	e.who = whoState{file: 5, seen: ago(10 * time.Second), looked: ago(10 * time.Second), told: ago(4 * time.Second),
		left: ago(3500 * time.Millisecond), wrote: ago(3 * time.Second), commit: ago(2 * time.Second), ofClose: true}
	return e
}

// Every Mac has agents of macOS with files that it keeps secret. The look says so (Skipped, and
// nothing missed), and a save still ends at its close. The log names each program once,
// however many looks see it.
func TestSecretFilesOfMacOSDoNotHoldASave(t *testing.T) {
	var lines questionLog
	if err := jmlog.Init(jmlog.Config{Stderr: &lines}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = jmlog.Init(jmlog.Config{Stderr: os.Stderr}) }()
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		k := a.withKernel()
		k.secret = []openfiles.Holder{{PID: 500, FD: 7, Program: "routined"}, {PID: 501, FD: 3, Program: "lsd"}}
		before := strings.Count(lines.String(), "of its own programs secret")
		body := patternedPayload(testLarge, 1)
		stop := a.teammateSees("x.mov", body)
		fh, e, p := a.begun(k, "x.mov", body)
		a.staysOpen(e, 300*time.Millisecond, "while the program has the file open")
		p.closes()
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		endsSoon(t, e, "after the close, with secret files of macOS")
		a.allSent(map[string][]byte{"x.mov": body})
		stop()
		if n := strings.Count(lines.String(), "of its own programs secret") - before; n != len(k.secret) {
			t.Errorf("the log says %d times that macOS keeps files secret, for %d programs", n, len(k.secret))
		}
		if !strings.Contains(lines.String(), "routined") || !strings.Contains(lines.String(), "lsd") {
			t.Error("the log does not name each program")
		}
	})
}

// The descriptor that the save was seen with is secret now: its program can still write.
func TestSecretFileOfTheProgramThatHadTheSave(t *testing.T) {
	now, had := time.Now(), openfiles.Holder{PID: 9, FD: 3, File: 5, Program: "export"}
	for what, c := range map[string]struct {
		secret openfiles.Holder
		holds  bool
	}{
		"its descriptor":                  {openfiles.Holder{PID: 9, FD: 3}, true},
		"another one of its program":      {openfiles.Holder{PID: 9, FD: 4}, false},
		"the same one of another program": {openfiles.Holder{PID: 8, FD: 3}, false},
	} {
		e := closedSave()
		e.who.holders, e.who.left, e.who.ofClose = []openfiles.Holder{had}, time.Time{}, false
		e.store.whoHeard([]*SpoolEntry{e}, openfiles.Look{Began: now, Whole: true, Skipped: []openfiles.Holder{c.secret}}, 0, e.who.mount)
		if holds := len(e.who.holders) != 0 && e.who.left.IsZero(); holds != c.holds {
			t.Errorf("%s is secret: the save counts as held: %v, want %v", what, holds, c.holds)
		}
	}
}

func TestWhichWalksCount(t *testing.T) {
	now := time.Now()
	if s := heard(closedSave(), now.Add(-time.Second), 0, true); s.nobody.IsZero() || !s.sure.IsZero() {
		t.Errorf("a walk after the COMMIT does not count as the first one: %+v", s)
	}
	if s := heard(closedSave(), now.Add(-2500*time.Millisecond), 0, true); !s.nobody.IsZero() {
		t.Error("a walk that began before the COMMIT counts")
	}
	if s := heard(closedSave(), now.Add(-time.Second), whoLookLimit+time.Millisecond, true); !s.nobody.IsZero() || s.ofClose {
		t.Error("a walk that took too long counts")
	}
	if s := heard(closedSave(), now.Add(-time.Second), 0, false); !s.nobody.IsZero() || s.ofClose {
		t.Error("a walk that did not read everything counts")
	}
	e := closedSave()
	heard(e, now.Add(-1900*time.Millisecond), 0, true)
	if s := heard(e, now.Add(-1900*time.Millisecond+testSettle/2), 0, true); !s.sure.IsZero() {
		t.Errorf("a second walk counts before %v have passed", testSettle)
	}
	if s := heard(e, now.Add(-1900*time.Millisecond+testSettle), 0, true); s.sure.IsZero() {
		t.Error("the second walk does not count")
	}
	if says, _ := whoOf(e); says != whoClosed {
		t.Errorf("after two walks the answer is %d", says)
	}
	e = closedSave()
	e.who.since = now.Add(-500 * time.Millisecond)
	if s := heard(e, now.Add(-time.Second), 0, true); !s.nobody.IsZero() {
		t.Error("a walk counts that began before the rest was forgotten")
	}
}

// A WRITE through another file number is about another open file.
func TestAnotherFileNumberForgetsTheProgram(t *testing.T) {
	was := seesUser
	seesUser = func(uint32) bool { return true }
	defer func() { seesUser = was }()
	e := closedSave()
	e.who.ofClose, e.who.holders = false, []openfiles.Holder{{PID: 9, FD: 3, File: 5}}
	e.writtenByLocked(writeSender{file: 5, named: true})
	if e.who.seen.IsZero() || len(e.who.holders) != 1 {
		t.Errorf("a WRITE through the same number forgot the program: %+v", e.who)
	}
	e.writtenByLocked(writeSender{file: 6, named: true})
	if e.who.file != 6 || !e.who.seen.IsZero() || e.who.holders != nil || !e.who.looked.IsZero() {
		t.Errorf("what was seen of file 5 is known about file 6: %+v", e.who)
	}
}

// The sweeper did not run for an hour, because the Mac slept: the awake clock moves by one step.
func TestSleepIsNotSilence(t *testing.T) {
	s := &SpoolStore{}
	now := time.Now()
	s.whoTick(now)
	s.whoTick(now.Add(time.Second))
	if got := time.Duration(s.who.awake.Load()); got != time.Second {
		t.Errorf("a second awake counts as %v", got)
	}
	s.whoTick(now.Add(time.Hour))
	if got := time.Duration(s.who.awake.Load()); got > time.Second+whoAwakeStep {
		t.Errorf("an hour asleep counts as %v of silence", got-time.Second)
	}
}

// A save about which there is nothing to ask leaves the list. The next WRITE brings it back,
// so the work of a step does not grow with the saves that wait.
func TestSaveWithItsAnswerLeavesTheList(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	listed := func() int {
		a.spool.who.mu.Lock()
		defer a.spool.who.mu.Unlock()
		return len(a.spool.who.saves)
	}
	body := patternedPayload(3<<20, 1)
	a.link(false)
	for _, name := range []string{"a.jpg", "b.jpg", "c.jpg"} { // nobody is ever seen with them
		a.committed(a.created(name), 0, body[:2<<20])
	}
	untilTrue(t, "the three leave the list", func() bool { return listed() == 0 })
	fh, e, p := a.begun(k, "x.mov", body[:2<<20])
	if n := listed(); n != 1 {
		t.Errorf("%d saves are in the list while one is open", n)
	}
	p.closes()
	a.c.commit(fh)
	untilTrue(t, "the closed save leaves the list", func() bool { _, s := whoOf(e); return !s.sure.IsZero() && listed() == 0 })
	a.put(fh, 2<<20, body[2<<20:]) // a new change of a file that was closed
	e = a.save("x.mov")
	untilTrue(t, "the save is asked about again", func() bool { _, s := whoOf(e); return s.looked.After(s.since) })
}

// A COMMIT asks beside the goroutine. The older of two answers can come last: it says nothing.
func TestAnOlderAnswerDoesNotReplaceANewerOne(t *testing.T) {
	was := []openfiles.Holder{{PID: 9, FD: 3, File: 5}}
	now := time.Now()
	for _, newer := range []string{"a walk", "a short question"} {
		e := closedSave()
		e.who.ofClose, e.who.left, e.who.holders = false, time.Time{}, was
		if newer == "a walk" {
			e.who.looked = now.Add(-time.Second)
		} else {
			e.who.told = now.Add(-time.Second)
		}
		if s := heard(e, now.Add(-2*time.Second), 0, true); len(s.holders) != 1 || !s.left.IsZero() {
			t.Errorf("%s saw the program, and an older walk made it closed: %+v", newer, s)
		}
	}
	e := closedSave()
	e.who.ofClose, e.who.left, e.who.holders = false, time.Time{}, was
	if e.whoToldLocked([]openfiles.Holder{{PID: 8, FD: 3, File: 5}}, holdsNone, now) || len(e.who.holders) != 1 {
		t.Errorf("an answer about another program closed the save: %+v", e.who)
	}
}

// endedKernel says that the programs have ended, and a WRITE comes while it is asked.
type endedKernel struct {
	*fakeKernel
	e *SpoolEntry
}

func (k endedKernel) Ended([]int32) (bool, error) {
	if k.e != nil {
		k.e.who.wrote = time.Now()
	}
	return true, nil
}

func TestAWriteWhileTheProgramsAreAskedForIsNotCovered(t *testing.T) {
	for _, wrote := range []bool{false, true} {
		e := closedSave()
		e.who.ofClose, e.who.pids = false, []int32{9}
		k := endedKernel{fakeKernel: &fakeKernel{}}
		if wrote {
			k.e = e
		}
		e.store.whoShort(k, whoWant{e: e, pids: e.who.pids})
		if e.who.ofClose == wrote {
			t.Errorf("a WRITE during the question %v, and its closes count as over: %v", wrote, e.who.ofClose)
		}
	}
}

// The volume was gone for a moment and has the same number again. That is another mount.
func TestTheSameMountNumberAgainIsAnotherMount(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	fh, e, p := a.begun(k, "x.mov", patternedPayload(testLarge, 1)[:testHalf])
	p.closes()
	a.spool.whoNoVolume(nil) // a question about another save found that
	a.c.commit(fh)
	if _, s := whoOf(e); s.ofClose {
		t.Error("a COMMIT counts as the one of a close that nobody saw on this mount")
	}
	a.noHalfFile(e, 2*time.Second, "after the volume was gone")
}

// A COMMIT books a walk, and then finds the volume mounted anew: no walk runs, and what it
// booked goes back to the budget.
func TestBookedWalkThatDoesNotRunIsGivenBack(t *testing.T) {
	a := pauseApp(t, true)
	k := a.withKernel()
	_, e, p := a.begun(k, "x.mov", patternedPayload(testLarge, 1))
	p.closes()
	untilTrue(t, "a question finds the file closed", func() bool { _, s := whoOf(e); return !s.left.IsZero() })
	time.Sleep(300 * time.Millisecond)
	w := &a.spool.who
	w.walkTook.Store(int64(whoBank / 2)) // what the COMMIT books
	w.paid.Store(0)
	e.mu.Lock()
	e.who.mount.gone-- // the program was seen on a mount that is gone
	e.mu.Unlock()
	q := e.askAtCommit()
	if q == nil {
		t.Fatal("the COMMIT asks nothing")
	}
	if q.closedNow(a.spool) {
		t.Error("a COMMIT on another mount counts as the one of a close")
	}
	time.Sleep(50 * time.Millisecond) // a walk of the goroutine books and gives back too
	if bank := w.bankAt(time.Now()); bank < whoBank-20*time.Millisecond {
		t.Errorf("no walk ran, and the bank is %v, not %v", bank.Round(time.Millisecond), whoBank)
	}
}
