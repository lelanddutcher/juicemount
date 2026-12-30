package nfs

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/willscott/go-nfs-client/nfs/rpc"
)

// roundsApp is an app on the engine without a mount, with a file of 256 KiB on the
// server, and a bound of eight small WRITEs for one round.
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

// holdRound makes the helper wait before it says that the server has the nth round
// of eight WRITEs. held is closed when it waits, and let lets it go on.
func (r *roundsApp) holdRound(nth uint64) (held chan struct{}, let func()) {
	held = make(chan struct{})
	hold := make(chan struct{})
	var once atomic.Bool
	f := func(mark uint64) error {
		if mark == 8*nth && once.CompareAndSwap(false, true) {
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
		return r.helper().count("write")-writes >= 16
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
		if mark == 8 && once.CompareAndSwap(false, true) {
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
		return r.helper().count("write")-writes == 16
	})
	time.Sleep(100 * time.Millisecond)
	if n := r.helper().count("marksofar"); n != 1 {
		t.Errorf("%d uploads began while the first round is uploaded, want that one", n)
	}
	if n := r.helper().count("write") - writes; n != 16 {
		t.Errorf("the helper has %d pieces while the first round is uploaded, want its 8 and the 8 of the next", n)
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
		return haveAnswer(answers[:8]) == 8
	})
	time.Sleep(50 * time.Millisecond)
	if n := haveAnswer(answers[8:]); n != 0 {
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
		return haveAnswer(answers[:7]) == 7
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
				if mark != 16 || !once.CompareAndSwap(false, true) {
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

// lookWaits reports whether a look waits at path for the turn to end.
func (g *continuationGate) lookWaits(path string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	lane := g.lanes[path]
	return lane != nil && len(lane.queue) > 0 && lane.queue[0].look
}

// A change of another file that finds no lane to the server ends the turn too. Four
// files that are changed over a slow link hold all of the lanes, and one line in a fifth
// one took a minute.
func TestAnotherFileEndsTheRounds(t *testing.T) {
	r := rounds(t)
	other := r.onVolume(r.c, "/small", patternedPayload(8<<10, 5))
	h := r.srv.Handler()
	for range cap(h.inPlaceLanes) - roundsAtOnce {
		h.inPlaceLanes <- struct{}{}
	}
	held, let := r.holdRound(1)
	free := r.holdLine("x")
	answers := r.send(48, inFileOrder)
	free()
	<-held
	untilTrue(t, "the second round did not begin", func() bool { return r.helper().count("marksofar") >= 2 })
	small := make(chan uint32, 1)
	writer := r.dial()
	go func() { small <- writer.writeOnceAt(other, 0, []byte("hello")) }()
	untilTrue(t, "the change of the other file does not wait for a lane", func() bool { return h.inPlaceWaits.Load() == 1 })
	let()
	if st := <-small; st != stOK {
		t.Errorf("the change of the other file: status %d", st)
	}
	r.done(answers, inFileOrder)
	for range cap(h.inPlaceLanes) - roundsAtOnce {
		<-h.inPlaceLanes
	}
	if got := r.ops.Load(); got < 3 { // one of them for the other file
		t.Errorf("%d operations for 48 WRITEs and a change of another file that waited: the turn did not end for it", got)
	}
	if n := h.inPlaceWaits.Load(); n != 0 {
		t.Errorf("%d changes still wait for a lane", n)
	}
	r.same()
}

// A WRITE through the handle of the file that had the name before stands in the line
// where the second round would take it. It must not go into the file of today.
func TestALaterRoundTakesNoWriteOfAnotherHandle(t *testing.T) {
	r := rounds(t)
	old := r.fh
	if !r.c.save("/next", r.want) || !r.c.rename("/next", "/x") || r.finish() != 0 {
		t.Fatal(r.c.log)
	}
	st, fh := r.c.lookup("/x")
	if st != stOK || bytes.Equal(fh, old) {
		t.Fatalf("status %d, the same handle: %v", st, bytes.Equal(fh, old))
	}
	r.fh = fh
	r.bound(8 * roundPiece)
	free := r.holdLine("x")
	answers := r.send(10, inFileOrder)
	theirs := bytes.Repeat([]byte{'!'}, roundPiece)
	stale := r.inLine(r.c, old, 60*roundPiece, theirs)
	more := r.send(20, inFileOrder)
	free()
	if got := <-stale; got == stOK {
		t.Error("the WRITE of the old file is told as done")
	}
	r.done(answers, inFileOrder)
	r.done(more, inFileOrder)
	if bytes.Contains(r.volume("x"), theirs) {
		t.Error("the bytes of the old file's WRITE are in the new file")
	}
	r.same()
}

// A teammate makes the file longer while the rounds are on their way. The turn ends: its
// WRITEs would be answered with a length that is no longer true. Nobody loses a byte.
func TestAnotherLengthEndsTheRounds(t *testing.T) {
	r := rounds(t)
	held, let := r.holdRound(1)
	free := r.holdLine("x")
	answers := r.send(48, inFileOrder)
	free()
	<-held
	more := []byte("a line of a teammate")
	f, err := os.OpenFile(filepath.Join(r.dir, "nas", "x"), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(more); err != nil || f.Close() != nil {
		t.Fatal(err)
	}
	r.want = append(r.want, more...)
	let()
	r.done(answers, inFileOrder)
	if got := r.ops.Load(); got < 2 {
		t.Errorf("%d operation: the turn went on with a length that is not the file's", got)
	}
	r.same()
}

// One turn sends less than what makes JuiceFS take the writer for a large upload.
func TestTheBytesOfOneTurnHaveABound(t *testing.T) {
	if roundsMostBytes+gatherMostBytes > writerOfAnUpload {
		t.Errorf("one turn can send %d bytes, want %d at most", roundsMostBytes+gatherMostBytes, writerOfAnUpload)
	}
	was := roundsMostBytes
	roundsMostBytes = 16 * roundPiece
	defer func() { roundsMostBytes = was }()
	r := rounds(t)
	free := r.holdLine("x")
	answers := r.send(48, inFileOrder)
	free()
	r.done(answers, inFileOrder)
	if got := r.ops.Load(); got < 2 {
		t.Errorf("%d operation for 48 WRITEs with room for 16 in one turn", got)
	}
	r.same()
}

// The helper says that the time of the call is over, for the round of a WRITE that leads
// alone and a moment before the app's own clock does. That is "try later": an I/O error
// would make macOS throw the bytes away.
func TestARoundThatRanOutOfTimeIsTriedLater(t *testing.T) {
	r := rounds(t)
	r.bound(roundPiece) // the first WRITE fills its round
	var once atomic.Bool
	over := func(uint64) error {
		if once.CompareAndSwap(false, true) {
			return syscall.ETIMEDOUT
		}
		return nil
	}
	r.helper().onKept.Store(&over)
	free := r.holdLine("x")
	answers := r.send(6, inFileOrder)
	free()
	for i, answer := range answers {
		st := <-answer
		if answer <- st; st != stOK && st != stJukebox {
			t.Errorf("WRITE %d: status %d", i, st)
		}
	}
	if !once.Load() {
		t.Error("no round ran out of time")
	}
	r.done(answers, inFileOrder)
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
		if mark != 16 || !once.CompareAndSwap(false, true) {
			return nil
		}
		for n := 0; n < 400 && hp.count("marksofar") < 3; n++ { // the third round is on its way
			time.Sleep(5 * time.Millisecond)
		}
		return syscall.EIO // the second round; the helper keeps its bytes
	}
	hp.onKept.Store(&refuse)
	place := func(i int) int { // the third round writes over the second
		if i < 8 {
			return i
		}
		return 8 + i%8
	}
	free := r.holdLine("x")
	answers := r.send(24, place)
	free()
	r.done(answers, place)
	if marks := hp.count("marksofar"); marks < 3 {
		t.Fatalf("%d rounds: the round behind the failed one was not on its way", marks)
	}
	r.same()
}

// WRITEs that ask to be durable went along in rounds. Each is told "done" at its first
// try: "try later" would cost a program on a Mac 4 to 30 s for each. They do nothing
// after their answer (the operation, or the next one, has the name then), so the turn
// shows the date of the file for them when it ends, as a COMMIT would.
func TestADurableWriteThatWentAlongIsDone(t *testing.T) {
	r := rounds(t)
	// A change just before, of a file that is a second old: the file has a new date, and
	// the date of the next change within a second waits for the end of a save
	// (in_place_date.go).
	time.Sleep(time.Until(r.srv.Handler().store.LookupByPath("x").Mtime.Add(time.Second)))
	last := func(int) int { return 63 }
	r.done(r.send(1, last), last)
	// The disk below the test dates a change with a clock that ticks every few
	// milliseconds. Bytes that reach it in the tick in which their operation began
	// have a date before that beginning, and then no date waits.
	var first sync.Once
	late := func(uint64, int) error {
		first.Do(func() { time.Sleep(10 * time.Millisecond) })
		return nil
	}
	r.helper().refuse.Store(&late)
	held, let := r.holdRound(2)
	free := r.holdLine("x")
	r.bound(8 * roundPiece)           // the WRITE before measured the link, and the bound followed it
	answers := r.send(1, inFileOrder) // the WRITE that leads asks for nothing
	for i := 1; i < 40; i++ {
		piece := bytes.Repeat([]byte{byte('a' + i%26)}, roundPiece)
		copy(r.want[i*roundPiece:], piece)
		durable := writeCallAt(r.fh, uint64(i*roundPiece), piece).(*struct {
			rpc.Header
			FH            []byte
			Offset        uint64
			Count, Stable uint32
			Data          []byte
		})
		durable.Stable = 2
		answers = append(answers, r.callInLine(r.c, durable))
	}
	free()
	<-held
	untilTrue(t, "the WRITEs of the first round have no answer while the operation has the name", func() bool {
		return haveAnswer(answers[:8]) == 8
	})
	let()
	for i, answer := range answers {
		if st := <-answer; st != stOK {
			t.Errorf("WRITE %d: status %d, want done at the first try", i, st)
		}
	}
	r.lineIsEmpty()
	h := r.srv.Handler()
	if row := h.store.LookupByPath("x"); !h.shownDate(row).Equal(row.Mtime) {
		t.Error("the date of the file is not shown after durable WRITEs: nobody did what a COMMIT does")
	}
	r.same()
}

// The answers to the last WRITEs of a turn bring the date of the file, so that the COMMIT
// behind them moves nothing.
func TestTheLastRoundBringsTheDate(t *testing.T) {
	r := rounds(t)
	h := r.srv.Handler()
	// The date that JuiceFS gives the change. The disk below the test has a clock that
	// ticks every few milliseconds.
	var dated atomic.Int64
	h.testAfterInPlaceMutation = func(string, string) { dated.Store(time.Now().UnixNano()) }
	h.testOwnRun = func(uint64) ownRun {
		return ownRun{process: 1, id: 1, born: true, end: ownFileState{dated.Load(), 1}}
	}
	free := r.holdLine("x")
	answers := r.send(48, inFileOrder)
	free()
	r.done(answers, inFileOrder)
	row := h.store.LookupByPath("x")
	d := &h.inPlaceDates
	d.mu.Lock()
	defer d.mu.Unlock()
	if f := d.files[row.Inode]; f == nil || f.waits() || f.before.IsZero() {
		t.Errorf("no answer brought the date of the file: %+v", f)
	}
	if marks := r.helper().count("marksofar"); marks < 2 {
		t.Errorf("%d rounds, want more than one", marks)
	}
	r.same()
}
