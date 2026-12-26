package nfs

import (
	"bytes"
	"io"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/willscott/go-nfs-client/nfs/rpc"
)

// roundsApp is an app on the engine without a mount, with a file of 256 KiB on the
// server, and a bound of eight small WRITEs for one round. The first round of a turn
// is half a round: four.
type roundsApp struct {
	*timeoutApp
	t    *testing.T
	c    *macClient
	fh   []byte
	want []byte
	ops  *atomic.Int32
}

const roundPiece = 4 << 10

func rounds(t *testing.T) *roundsApp {
	t.Helper()
	onFolderHelper.Store(true)
	t.Cleanup(func() { onFolderHelper.Store(false) })
	a, c := startQuietApp(t)
	r := &roundsApp{timeoutApp: a, t: t, c: c, want: patternedPayload(256<<10, 3)}
	r.fh = a.onVolume(c, "/x", r.want)
	r.bound(8 * roundPiece)
	r.ops = a.operations()
	return r
}

// bound sets the bytes of one round, below the smallest bound of the app.
func (r *roundsApp) bound(room int64) {
	pace := &r.srv.Handler().gatherPace
	pace.mu.Lock()
	pace.room = room
	pace.mu.Unlock()
}

// send puts n WRITEs of roundPiece in the line, one after the other, each at place(i).
func (r *roundsApp) send(n int, place func(i int) int) (answers []chan uint32) {
	r.t.Helper()
	for i := range n {
		piece := bytes.Repeat([]byte{byte('a' + i%26)}, roundPiece)
		copy(r.want[place(i)*roundPiece:], piece)
		answers = append(answers, r.inLine(r.c, r.fh, uint64(place(i)*roundPiece), piece))
	}
	return answers
}

func inFileOrder(i int) int { return i }

// done waits for the answers, and sends a WRITE again that was told "try later".
func (r *roundsApp) done(answers []chan uint32, place func(i int) int) {
	r.t.Helper()
	for i, answer := range answers {
		piece := bytes.Repeat([]byte{byte('a' + i%26)}, roundPiece)
		if st := r.resend(r.c, r.fh, uint64(place(i)*roundPiece), piece, <-answer); st != stOK {
			r.t.Errorf("WRITE %d: status %d", i, st)
		}
	}
}

func (r *roundsApp) same() {
	r.t.Helper()
	if got := r.volume("x"); !bytes.Equal(got, r.want) {
		r.t.Errorf("the server does not have the bytes that were written: the first other byte is at %d", firstOther(got, r.want))
	}
	r.lineIsEmpty()
}

// answered reports which of the answers are there, without taking them.
func haveAnswer(answers []chan uint32) (n int) {
	for _, a := range answers {
		n += len(a)
	}
	return n
}

// holdRound makes the helper wait before it says that the server has the nth round:
// four WRITEs in the first one, eight in each one after it. held is closed when it
// waits, and let lets it go on.
func (r *roundsApp) holdRound(nth uint64) (held chan struct{}, let func()) {
	held = make(chan struct{})
	hold := make(chan struct{})
	var once atomic.Bool
	f := func(mark uint64) error {
		if mark == 8*nth-4 && once.CompareAndSwap(false, true) {
			close(held)
			<-hold
		}
		return nil
	}
	r.helper().onKept.Store(&f)
	return held, func() { close(hold) }
}

// While the server commits the bytes of one round, the bytes of the next one are on
// their way to it. Nobody is answered before the server has its bytes.
func TestTheNextRoundGoesWhileTheServerCommits(t *testing.T) {
	r := rounds(t)
	held, let := r.holdRound(1)
	free := r.holdLine("x")
	answers := r.send(48, inFileOrder)
	writes, flushes := r.helper().count("write"), r.helper().count("fsync")
	free()
	<-held
	untilTrue(t, "the bytes of the second round wait for the commit of the first", func() bool {
		return r.helper().count("write")-writes >= 12
	})
	time.Sleep(50 * time.Millisecond)
	if n := haveAnswer(answers); n != 0 {
		t.Errorf("%d WRITEs are answered before the server has any byte", n)
	}
	let()
	r.done(answers, inFileOrder)
	if got := r.ops.Load(); got != 1 {
		t.Errorf("%d operations for 48 WRITEs that waited together, want 1 of several rounds", got)
	}
	if marks := r.helper().count("marksofar"); marks < 2 {
		t.Errorf("%d rounds, want more than one", marks)
	}
	if n := r.helper().count("fsync") - flushes; n != 0 {
		t.Errorf("%d flushes that hold the next bytes, want none", n)
	}
	if n := r.helper().count("write") - writes; n != 48 {
		t.Errorf("the helper got %d pieces for 48 WRITEs: each one goes to the server once", n)
	}
	r.same()
}

// The upload of the next round does not begin while the blocks of the round before are
// uploaded: two uploads side by side end together, and the link then waits for both
// commits. Its bytes are in the helper by then, so that it can begin at once.
func TestTheNextRoundWaitsForTheUpload(t *testing.T) {
	r := rounds(t)
	held, hold := make(chan struct{}), make(chan struct{})
	var once atomic.Bool
	upload := func(mark uint64) {
		if mark == 4 && once.CompareAndSwap(false, true) {
			close(held)
			<-hold
		}
	}
	r.helper().onSent.Store(&upload)
	free := r.holdLine("x")
	answers := r.send(48, inFileOrder)
	writes := r.helper().count("write")
	free()
	<-held
	untilTrue(t, "the second round is not loaded while the first one is uploaded", func() bool {
		return r.helper().count("write")-writes == 12
	})
	time.Sleep(100 * time.Millisecond)
	if n := r.helper().count("marksofar"); n != 1 {
		t.Errorf("%d uploads began while the first round is uploaded, want that one", n)
	}
	if n := r.helper().count("write") - writes; n != 12 {
		t.Errorf("the helper has %d pieces while the first round is uploaded, want its 4 and the 8 of the next", n)
	}
	close(hold)
	r.done(answers, inFileOrder)
	if got := r.ops.Load(); got != 1 {
		t.Errorf("%d operations for 48 WRITEs that waited together, want 1 of several rounds", got)
	}
	r.same()
}

// The WRITEs of a round get their answers when the server has that round, and not at
// the end of the turn: also the WRITE that has the turn, whose bytes are in the first
// round. Its operation goes on with the bytes of the others.
func TestARoundIsAnsweredBeforeTheTurnEnds(t *testing.T) {
	r := rounds(t)
	held, let := r.holdRound(2)
	free := r.holdLine("x")
	answers := r.send(48, inFileOrder)
	free()
	<-held
	untilTrue(t, "the WRITEs of the first round have no answer while the second round is on its way", func() bool {
		return haveAnswer(answers[:4]) == 4
	})
	time.Sleep(50 * time.Millisecond)
	if n := haveAnswer(answers[4:]); n != 0 {
		t.Errorf("%d WRITEs of later rounds are answered before the server has their bytes", n)
	}
	if got := r.ops.Load(); got != 1 {
		t.Errorf("%d operations while the second round is on its way, want the one that goes on", got)
	}
	let()
	r.done(answers, inFileOrder)
	if got := r.ops.Load(); got != 1 {
		t.Errorf("%d operations for 48 WRITEs that waited together, want 1 of several rounds", got)
	}
	r.same()
}

// A WRITE that must be durable when it is answered (FILE_SYNC) gets its answer at the
// end of its turn, as before: that answer says more than "the server has the bytes".
func TestADurableWriteIsAnsweredAtTheEndOfItsTurn(t *testing.T) {
	r := rounds(t)
	held, let := r.holdRound(2)
	free := r.holdLine("x")
	piece := bytes.Repeat([]byte{'S'}, roundPiece)
	copy(r.want[47*roundPiece:], piece)
	durable := writeCallAt(r.fh, 47*roundPiece, piece).(*struct {
		rpc.Header
		FH            []byte
		Offset        uint64
		Count, Stable uint32
		Data          []byte
	})
	durable.Stable = 2
	first := r.callInLine(r.c, durable)
	answers := r.send(40, inFileOrder)
	free()
	<-held
	untilTrue(t, "the WRITEs of the first round have no answer while the second round is on its way", func() bool {
		return haveAnswer(answers[:3]) == 3
	})
	time.Sleep(50 * time.Millisecond)
	if len(first) != 0 {
		t.Error("the durable WRITE that has the turn is answered before the turn ends")
	}
	let()
	if st := <-first; st != stOK {
		t.Errorf("the durable WRITE: status %d", st)
	}
	r.done(answers, inFileOrder)
	r.same()
}

// Bytes that are written over the same place in a later round win.
func TestRoundsKeepTheOrder(t *testing.T) {
	r := rounds(t)
	place := func(i int) int { return i % 8 } // each round writes the same eight places
	free := r.holdLine("x")
	answers := r.send(32, place)
	free()
	r.done(answers, place)
	if marks := r.helper().count("marksofar"); marks < 2 {
		t.Errorf("%d rounds, want more than one", marks)
	}
	r.same()
}

// A round fails: the server refuses its bytes. It and the rounds after it are not
// answered, whatever the server did with them, and their WRITEs are written again,
// one by one. The rounds before it are answered. No answered byte is missing.
func TestARoundThatFailsIsNotAnswered(t *testing.T) {
	for name, no := range map[string]syscall.Errno{"an error": syscall.EIO, "no room": syscall.ENOSPC} {
		t.Run(name, func(t *testing.T) {
			r := rounds(t)
			hp := r.helper()
			var once atomic.Bool
			refuse := func(mark uint64) error {
				if mark != 12 || !once.CompareAndSwap(false, true) {
					return nil
				}
				hp.lose(no) // the second round
				return no
			}
			hp.onKept.Store(&refuse)
			free := r.holdLine("x")
			answers := r.send(40, inFileOrder)
			free()
			r.done(answers, inFileOrder)
			if got := r.ops.Load(); got < 2 {
				t.Errorf("%d operations: the WRITEs of the round that failed were not written again", got)
			}
			r.same()
		})
	}
}

// The helper dies while two rounds are on their way. The bytes of the first round go
// to the next helper, the others are written again from the line. None is lost.
func TestAHelperThatDiesBetweenRoundsLosesNone(t *testing.T) {
	for _, op := range []string{"keptsofar", "marksofar", "write"} {
		t.Run(op, func(t *testing.T) {
			r := rounds(t)
			old := r.helper()
			nth := int64(2)
			if op == "write" {
				nth = 12 // in the second round
			}
			old.at(op, nth, func() error {
				again := old.die()
				old.onCall.Store(nil)
				time.AfterFunc(50*time.Millisecond, again)
				return io.EOF
			})
			free := r.holdLine("x")
			answers := r.send(40, inFileOrder)
			free()
			r.done(answers, inFileOrder)
			r.same()
		})
	}
}

// A look that waits ends the turn: the rounds that are on their way are finished, and
// no further one begins.
func TestALookEndsTheRounds(t *testing.T) {
	r := rounds(t)
	held, let := r.holdRound(1)
	free := r.holdLine("x")
	answers := r.send(48, inFileOrder)
	free()
	<-held
	untilTrue(t, "the second round did not begin", func() bool { return r.helper().count("marksofar") >= 2 })
	// A READ waits for the bytes. (A GETATTR does not: the file keeps its length,
	// and it gets the attributes of before the operation at once.)
	look := make(chan uint32, 1)
	reader := r.dial()
	go func() { st, _ := reader.readBy(r.fh); look <- st }()
	g := &r.srv.Handler().writeTurns
	untilTrue(t, "the look did not come to the line", func() bool { return g.lookWaits("x") })
	let()
	if st := <-look; st != stOK {
		t.Errorf("the look: status %d", st)
	}
	r.done(answers, inFileOrder)
	if got := r.ops.Load(); got < 2 {
		t.Errorf("%d operation for 48 WRITEs and a look that waited: the turn did not end for the look", got)
	}
	r.same()
}

// A file that grows is one round for each operation, as before: a WRITE that is
// answered during an operation would show the old length.
func TestAFileThatGrowsHasNoRounds(t *testing.T) {
	r := rounds(t)
	end := len(r.want) / roundPiece
	r.want = append(r.want, make([]byte, 40*roundPiece)...)
	place := func(i int) int { return end + i }
	free := r.holdLine("x")
	answers := r.send(40, place)
	free()
	r.done(answers, place)
	if marks := r.helper().count("marksofar"); marks != 0 {
		t.Errorf("%d rounds for a file that grows, want none", marks)
	}
	if got := r.ops.Load(); got < 2 {
		t.Errorf("%d operation for 40 WRITEs with room for 8", got)
	}
	r.same()
}

// The second round needs a second lane to the server. When other files have them all,
// the operation is one round, as before.
func TestRoundsLeaveTheLanesToOtherFiles(t *testing.T) {
	r := rounds(t)
	lanes := r.srv.Handler().inPlaceLanes
	for range cap(lanes) - 1 {
		lanes <- struct{}{}
	}
	free := r.holdLine("x")
	answers := r.send(40, inFileOrder)
	free()
	r.done(answers, inFileOrder)
	for range cap(lanes) - 1 {
		<-lanes
	}
	if marks, ops := r.helper().count("marksofar"), int64(r.ops.Load()); marks > ops {
		t.Errorf("%d rounds in %d operations without a free lane, want one in each", marks, ops)
	}
	r.same()
}

// A helper that cannot flush what is written so far: each operation is one round.
func TestAHelperWithoutMarksHasNoRounds(t *testing.T) {
	r := rounds(t)
	r.helper().noMarks.Store(true)
	free := r.holdLine("x")
	answers := r.send(40, inFileOrder)
	free()
	r.done(answers, inFileOrder)
	if marks := r.helper().count("marksofar"); marks != 0 {
		t.Errorf("%d marks from a helper that has none", marks)
	}
	if got := r.ops.Load(); got < 2 {
		t.Errorf("%d operation for 40 WRITEs with room for 8", got)
	}
	r.same()
}

// The turn of rounds has an end in time: the WRITE that has it waits for its answer.
func TestTheTurnOfRoundsEnds(t *testing.T) {
	was, long := roundsFor, roundsLong
	roundsFor, roundsLong = 0, 0
	defer func() { roundsFor, roundsLong = was, long }()
	r := rounds(t)
	free := r.holdLine("x")
	answers := r.send(40, inFileOrder)
	free()
	r.done(answers, inFileOrder)
	if marks, ops := r.helper().count("marksofar"), int64(r.ops.Load()); marks > ops {
		t.Errorf("%d rounds in %d operations after the time of a turn, want one in each", marks, ops)
	}
	r.same()
}

// One WRITE alone asks the helper for what it asked before WRITEs went together: the
// file once, its bytes once, one flush that waits, and no round. Twice, so that the
// second one shows what a WRITE costs after an operation before it.
func TestOneWriteAloneCostsWhatItDid(t *testing.T) {
	r := rounds(t)
	place := func(i int) int { return 5 }
	for range 2 {
		calls := map[string]int64{}
		for _, op := range []string{"lookup", "openwrite", "write", "fsync", "release", "marksofar", "sentsofar", "keptsofar"} {
			calls[op] = r.helper().count(op)
		}
		ops := r.ops.Load()
		r.done(r.send(1, place), place)
		for op, want := range map[string]int64{"openwrite": 1, "write": 1, "fsync": 1, "release": 1, "marksofar": 0, "sentsofar": 0, "keptsofar": 0} {
			if got := r.helper().count(op) - calls[op]; got != want {
				t.Errorf("one WRITE alone: %d calls %q to the helper, want %d", got, op, want)
			}
		}
		if got := r.helper().count("lookup") - calls["lookup"]; got > 3 {
			t.Errorf("one WRITE alone: %d looks at the server", got)
		}
		if got := r.ops.Load() - ops; got != 1 {
			t.Errorf("one WRITE alone: %d operations", got)
		}
	}
	r.same()
}

// A teammate puts another file at the name while the rounds are on their way. No WRITE
// is told "done": its bytes went into a file that has no name any more. The
// teammate's file keeps its bytes.
func TestATeammatesFileAtTheNameEndsTheRounds(t *testing.T) {
	r := rounds(t)
	theirs := patternedPayload(len(r.want), 9) // as long as ours: only the file's number tells them apart
	held, let := r.holdRound(1)
	free := r.holdLine("x")
	answers := r.send(40, inFileOrder)
	free()
	<-held
	r.replaceThere("x", theirs)
	let()
	for i, answer := range answers {
		piece := bytes.Repeat([]byte{byte('a' + i%26)}, roundPiece)
		if st := r.resend(r.c, r.fh, uint64(i*roundPiece), piece, <-answer); st == stOK {
			t.Errorf("WRITE %d is told as done", i)
		}
	}
	if got := r.volume("x"); !bytes.Equal(got, theirs) {
		t.Errorf("the teammate's file is not what the teammate wrote: the first other byte is at %d", firstOther(got, theirs))
	}
}

// A round fails for a reason that is over at once, and the server keeps the round
// after it. That one is not answered either: the WRITEs of the round that failed are
// written again, and the bytes of the later round at the same places must still win.
func TestARoundBehindAFailedOneIsNotAnswered(t *testing.T) {
	r := rounds(t)
	hp := r.helper()
	var once atomic.Bool
	refuse := func(mark uint64) error {
		if mark != 12 || !once.CompareAndSwap(false, true) {
			return nil
		}
		for n := 0; n < 400 && hp.count("marksofar") < 3; n++ { // the third round is on its way
			time.Sleep(5 * time.Millisecond)
		}
		return syscall.EIO // the second round; the helper keeps its bytes
	}
	hp.onKept.Store(&refuse)
	place := func(i int) int { // the third round writes over the second
		if i < 4 {
			return i
		}
		return 4 + (i-4)%8
	}
	free := r.holdLine("x")
	answers := r.send(20, place)
	free()
	r.done(answers, place)
	if marks := hp.count("marksofar"); marks < 3 {
		t.Fatalf("%d rounds: the round behind the failed one was not on its way", marks)
	}
	r.same()
}

// The first round of a turn is half a round, so that the first answers of a turn come
// soon after the last ones of the turn before. A file that grows is one round, and
// that one is whole.
func TestTheFirstRoundIsHalfARound(t *testing.T) {
	r := rounds(t)
	held, hold := make(chan struct{}), make(chan struct{})
	var first atomic.Uint64
	kept := func(mark uint64) error {
		if first.CompareAndSwap(0, mark) {
			close(held)
			<-hold
		}
		return nil
	}
	r.helper().onKept.Store(&kept)
	free := r.holdLine("x")
	answers := r.send(48, inFileOrder)
	free()
	<-held
	if got := first.Load(); got != 4 {
		t.Errorf("the first round has %d WRITEs, want 4 of the 8 that fit", got)
	}
	close(hold)
	r.done(answers, inFileOrder)
	r.same()

	r.helper().onKept.Store(nil)
	r.bound(8 * roundPiece) // the operation before was fast, and made it larger
	end := len(r.want) / roundPiece
	r.want = append(r.want, make([]byte, 8*roundPiece)...)
	place := func(i int) int { return end + i }
	ops, writes := r.ops.Load(), r.helper().count("write")
	free = r.holdLine("x")
	answers = r.send(8, place)
	free()
	r.done(answers, place)
	if got := r.ops.Load() - ops; got != 1 {
		t.Errorf("%d operations for 8 WRITEs that make the file longer, want 1: a whole round (the helper got %d pieces)",
			got, r.helper().count("write")-writes)
	}
	r.same()
}
