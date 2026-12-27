package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// bothEngines runs a test with the mount (a plain folder stands for it) and with the
// engine without a mount (a helper over that folder).
func bothEngines(t *testing.T, run func(t *testing.T, direct bool)) {
	for _, direct := range []bool{false, true} {
		t.Run(map[bool]string{false: "fuse", true: "direct"}[direct], func(t *testing.T) {
			onFolderHelper.Store(direct)
			defer onFolderHelper.Store(false)
			run(t, direct)
		})
	}
}

// operations counts the operations in place of the app from now on: each one makes
// one row in the journal and one flush.
func (a *timeoutApp) operations() *atomic.Int32 {
	var n atomic.Int32
	a.srv.Handler().testBeforeInPlaceMutation = func(string, string) error { n.Add(1); return nil }
	return &n
}

// holdLine takes the turn of name, so that the WRITEs that come stand in line.
func (a *timeoutApp) holdLine(name string) (free func()) {
	a.t.Helper()
	done, err := a.srv.Handler().writeTurns.acquire(name, time.Now().Add(time.Minute), nil)
	if err != nil {
		a.t.Fatal(err)
	}
	return done
}

func (a *timeoutApp) entered() uint64 {
	g := &a.srv.Handler().writeTurns
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.entered
}

// inLine sends one WRITE, once, and returns when it has the turn or a place in the
// line: the WRITEs of a test come in the order in which the test sends them. The NFS
// status comes on the channel; 1<<31 is a lost connection.
func (a *timeoutApp) inLine(c *macClient, fh []byte, off uint64, body []byte) chan uint32 {
	a.t.Helper()
	return a.callInLine(c, writeCallAt(fh, off, body))
}

// callInLine is inLine for any WRITE call.
func (a *timeoutApp) callInLine(c *macClient, call any) chan uint32 {
	a.t.Helper()
	before, status := a.entered(), make(chan uint32, 1)
	go func() {
		r, err := c.v.Call(call)
		if err != nil {
			status <- 1 << 31
			return
		}
		st, err := xdr.ReadUint32(r)
		if err != nil {
			st = 1 << 31
		}
		status <- st
	}()
	for end := time.Now().Add(20 * time.Second); a.entered() == before; time.Sleep(200 * time.Microsecond) {
		select {
		case st := <-status: // refused before the line
			status <- st
			return status
		default:
		}
		if time.Now().After(end) {
			a.t.Fatal("the WRITE did not come to the line")
		}
	}
	return status
}

func (a *timeoutApp) lineIsEmpty() {
	a.t.Helper()
	g := &a.srv.Handler().writeTurns
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		g.mu.Lock()
		lanes, waiters, inFlight := len(g.lanes), g.waiters, g.inFlight
		g.mu.Unlock()
		if lanes == 0 && waiters == 0 && inFlight == 0 {
			return
		}
		if time.Now().After(end) {
			a.t.Fatalf("something is left in the line: %d lanes, %d waiters, %d in flight", lanes, waiters, inFlight)
		}
	}
}

// Many WRITEs into a file of the server are one operation: one row, one flush, and
// each gets its answer.
func TestWritesInsideAFileGoTogether(t *testing.T) {
	bothEngines(t, func(t *testing.T, direct bool) {
		const n, size = 40, 4 << 10
		a, c := startQuietApp(t)
		want := patternedPayload(256<<10, 3)
		fh := a.onVolume(c, "/x", want)
		ops, free := a.operations(), a.holdLine("x")
		var flushes int64
		if direct {
			flushes = a.helper().count("fsync")
		}
		var answers []chan uint32
		for i := range n {
			piece := bytes.Repeat([]byte{byte('a' + i%26)}, size)
			copy(want[i*size:], piece)
			answers = append(answers, a.inLine(c, fh, uint64(i*size), piece))
		}
		free()
		for i, answer := range answers {
			if st := <-answer; st != stOK {
				t.Errorf("WRITE %d: status %d", i, st)
			}
		}
		if got := ops.Load(); got != 1 {
			t.Errorf("%d operations for %d WRITEs that waited together, want 1", got, n)
		}
		if direct {
			if got := a.helper().count("fsync") - flushes; got != 1 {
				t.Errorf("%d flushes, want 1", got)
			}
		}
		if got := a.volume("x"); !bytes.Equal(got, want) {
			t.Error("the server does not have the bytes that were written")
		}
		if got := c.size(fh); got != uint64(len(want)) {
			t.Errorf("this Mac shows %d bytes, want %d", got, len(want))
		}
		a.lineIsEmpty()
	})
}

// WRITEs that go together and have bytes in common leave what they would have left
// one after the other. One of them makes the file longer.
func TestWritesThatOverlapKeepTheirOrder(t *testing.T) {
	bothEngines(t, func(t *testing.T, direct bool) {
		a, c := startQuietApp(t)
		want := patternedPayload(1000, 3)
		fh := a.onVolume(c, "/x", want)
		ops, free := a.operations(), a.holdLine("x")
		var answers []chan uint32
		for i, w := range []struct{ off, n int }{{0, 100}, {50, 100}, {0, 60}, {140, 20}, {900, 300}, {990, 20}, {300, 10}} {
			piece := bytes.Repeat([]byte{byte('a' + i)}, w.n)
			if end := w.off + w.n; end > len(want) {
				want = append(want, make([]byte, end-len(want))...)
			}
			copy(want[w.off:], piece)
			answers = append(answers, a.inLine(c, fh, uint64(w.off), piece))
		}
		free()
		for i, answer := range answers {
			if st := <-answer; st != stOK {
				t.Errorf("WRITE %d: status %d", i, st)
			}
		}
		if got := ops.Load(); got != 1 {
			t.Errorf("%d operations, want 1", got)
		}
		if got := a.volume("x"); !bytes.Equal(got, want) {
			t.Errorf("the server has other bytes than the WRITEs leave in their order (%d bytes, want %d)", len(got), len(want))
		}
		if got := c.size(fh); got != uint64(len(want)) {
			t.Errorf("this Mac shows %d bytes, want %d", got, len(want))
		}
		a.lineIsEmpty()
	})
}

// Parts that do not overlap are written in the order of the file, so that pieces
// beside each other become one piece on the server. Parts that overlap are not sorted.
func TestThePartsOfOneOperation(t *testing.T) {
	part := func(off, n int64) *gatherPart { return &gatherPart{off: off, data: make([]byte, n)} }
	offsets := func(parts []*gatherPart) (at []int64) {
		for _, p := range parts {
			at = append(at, p.off)
		}
		return at
	}
	apart := []*gatherPart{part(300, 100), part(0, 100), part(100, 100), part(200, 100)}
	if got := fmt.Sprint(offsets(inOrder(apart))); got != "[0 100 200 300]" {
		t.Errorf("parts that do not overlap are written at %s", got)
	}
	if got := fmt.Sprint(offsets(apart)); got != "[300 0 100 200]" {
		t.Errorf("the list itself changed: %s", got)
	}
	over := []*gatherPart{part(300, 100), part(0, 100), part(50, 100)}
	if got := fmt.Sprint(offsets(inOrder(over))); got != "[300 0 50]" {
		t.Errorf("parts that overlap are written at %s, want the order in which they came", got)
	}
}

// The bound of one operation: 40 WRITEs wait and 16 fit. The first operation takes 16.
// It was fast and more waited, so the bound is twice as large then, and the second
// one takes the other 24. A helper that can flush what is written so far goes on
// with the others in the same operation (write_rounds.go).
func TestOneOperationHasABound(t *testing.T) {
	bothEngines(t, func(t *testing.T, direct bool) {
		const n, size = 40, 4 << 10
		a, c := startQuietApp(t)
		want := patternedPayload(256<<10, 3)
		fh := a.onVolume(c, "/x", want)
		pace := &a.srv.Handler().gatherPace
		pace.mu.Lock()
		pace.room = 16 * size // below the smallest bound of the app, for this test
		pace.mu.Unlock()
		ops, free := a.operations(), a.holdLine("x")
		var answers []chan uint32
		for i := range n {
			piece := bytes.Repeat([]byte{byte('a' + i%26)}, size)
			copy(want[i*size:], piece)
			answers = append(answers, a.inLine(c, fh, uint64(i*size), piece))
		}
		free()
		for i, answer := range answers {
			if st := <-answer; st != stOK {
				t.Errorf("WRITE %d: status %d", i, st)
			}
		}
		if got, want := ops.Load(), map[bool]int32{false: 2, true: 1}[direct]; got != want {
			t.Errorf("%d operations for %d WRITEs with room for 16 in the first one, want %d", got, n, want)
		}
		if got := a.volume("x"); !bytes.Equal(got, want) {
			t.Error("the server does not have the bytes that were written")
		}
		a.lineIsEmpty()
	})
}

// resend sends a WRITE again while the answer is "try later", as macOS does (with
// shorter pauses), and returns the last status.
func (a *timeoutApp) resend(c *macClient, fh []byte, off uint64, body []byte, first uint32) uint32 {
	st := first
	for n := 0; st == stJukebox && n < 400; n++ {
		time.Sleep(50 * time.Millisecond)
		st = c.writeOnceAt(fh, off, body)
	}
	return st
}

// An operation of many WRITEs fails in its flush, and the server has none of the
// bytes. Nobody is told "done" for bytes that are not there: each WRITE gets through
// by itself, or is sent again by the client.
func TestAFailedFlushOfManyWritesLosesNone(t *testing.T) {
	for name, no := range map[string]syscall.Errno{"an error": syscall.EIO, "no room": syscall.ENOSPC} {
		t.Run(name, func(t *testing.T) { failedFlushOfMany(t, no) })
	}
}

func failedFlushOfMany(t *testing.T, no syscall.Errno) {
	{
		bothEngines(t, func(t *testing.T, direct bool) {
			const n, size = 12, 4 << 10
			a, c := startQuietApp(t)
			want := patternedPayload(128<<10, 3)
			fh := a.onVolume(c, "/x", want)
			h := a.srv.Handler()
			var failed atomic.Bool
			if direct {
				a.helper().at("fsync", 1, func() error {
					failed.Store(true)
					a.helper().mu.Lock()
					for _, f := range a.helper().files { // JuiceFS gives up the bytes
						f.pending = nil
					}
					a.helper().mu.Unlock()
					return no
				})
			} else {
				old := bytes.Clone(want)
				h.testSyncOnlineMutation = func(f *os.File) error {
					if failed.CompareAndSwap(false, true) {
						// The bytes did not reach the server.
						if err := os.WriteFile(filepath.Join(a.dir, "nas/x"), old, 0o644); err != nil {
							t.Error(err)
						}
						return no
					}
					return f.Sync()
				}
			}
			ops, free := a.operations(), a.holdLine("x")
			var answers []chan uint32
			pieces := make([][]byte, n)
			for i := range n {
				pieces[i] = bytes.Repeat([]byte{byte('a' + i)}, size)
				copy(want[i*size:], pieces[i])
				answers = append(answers, a.inLine(c, fh, uint64(i*size), pieces[i]))
			}
			free()
			var wg sync.WaitGroup
			var hard atomic.Int32
			for i, answer := range answers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if st := a.resend(a.dial(), fh, uint64(i*size), pieces[i], <-answer); st != stOK {
						hard.Add(1)
						t.Logf("WRITE %d: status %d", i, st)
					}
				}()
			}
			wg.Wait()
			if !failed.Load() {
				t.Fatal("no flush failed")
			}
			if got := hard.Load(); got != 0 {
				t.Errorf("%v: %d of %d WRITEs gave the program an error; the flush failed once, for all of them", no, got, n)
			}
			if got := ops.Load(); got < n {
				t.Errorf("%v: %d operations; after the failure each of the %d WRITEs gets its own", no, got, n)
			}
			if got := a.volume("x"); !bytes.Equal(got, want) {
				t.Errorf("%v: the server does not have the bytes of the WRITEs that were told as done", no)
			}
			a.lineIsEmpty()
		})
	}
}

// The server refuses the bytes of one WRITE (no room at that place), again and
// again. That one hears it. The others that waited with it are written.
func TestOneRefusedWriteDoesNotTakeTheOthersAlong(t *testing.T) {
	const n, size, bad = 10, 4 << 10, 3
	a, c, fh := folderApp(t, patternedPayload(128<<10, 3))
	want := bytes.Clone(a.volume("x"))
	refuse := func(off uint64, _ int) error {
		if off == bad*size {
			return syscall.ENOSPC
		}
		return nil
	}
	a.helper().refuse.Store(&refuse)
	free := a.holdLine("x")
	var answers []chan uint32
	for i := range n {
		piece := bytes.Repeat([]byte{byte('a' + i)}, size)
		if i != bad {
			copy(want[i*size:], piece)
		}
		answers = append(answers, a.inLine(c, fh, uint64(i*size), piece))
	}
	free()
	const noSpace = 28
	for i, answer := range answers {
		st := <-answer
		if i == bad && st != noSpace {
			t.Errorf("the WRITE that the server refuses: status %d, want %d (no space)", st, noSpace)
		}
		if i != bad && st != stOK {
			t.Errorf("WRITE %d, which the server takes: status %d", i, st)
		}
	}
	if got := a.volume("x"); !bytes.Equal(got, want) {
		t.Error("the server does not have the bytes of the WRITEs that were told as done, and only those")
	}
	a.lineIsEmpty()
	a.closed()
}

// The helper dies in the middle of an operation of many WRITEs. The next helper gets
// all of them again; no program hears of it.
func TestAHelperThatDiesInAnOperationOfManyLosesNone(t *testing.T) {
	for _, op := range []string{"write", "fsync"} {
		for _, done := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, done %v", op, done), func(t *testing.T) {
				const n, size = 10, 4 << 10
				a, c, fh := folderApp(t, patternedPayload(128<<10, 3))
				want := bytes.Clone(a.volume("x"))
				old := a.helper()
				old.at(op, map[string]int64{"write": 4, "fsync": 1}[op], func() error {
					if done && op == "fsync" { // the bytes arrive, and the answer does not
						old.mu.Lock()
						for _, h := range old.files {
							_ = old.flushLocked(h.ino)
						}
						old.mu.Unlock()
					}
					again := old.die()
					old.onCall.Store(nil)
					time.AfterFunc(100*time.Millisecond, again)
					return io.EOF
				})
				free := a.holdLine("x")
				var answers []chan uint32
				for i := range n {
					piece := bytes.Repeat([]byte{byte('a' + i)}, size)
					copy(want[i*size:], piece)
					answers = append(answers, a.inLine(c, fh, uint64(i*size), piece))
				}
				free()
				for i, answer := range answers {
					if st := <-answer; st != stOK {
						t.Errorf("WRITE %d: status %d", i, st)
					}
				}
				if got := a.volume("x"); !bytes.Equal(got, want) {
					t.Error("the server does not have the bytes that were written")
				}
				a.lineIsEmpty()
				a.closed()
			})
		}
	}
}

// A WRITE through the handle of another file, which had the name before, stands
// between two WRITEs of the file. Nobody takes it along: it is refused by itself, and
// the WRITE behind it is not written before it.
func TestAWriteOfAnotherHandleGoesByItself(t *testing.T) {
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		x.uploadedFile()
		old := x.c.handleOf(x.T, x.name)
		want := bytes.Clone(x.replaced(150000))
		x.fed(x.name)
		x.keep()
		now := x.c.handleOf(x.T, x.name)
		if bytes.Equal(old, now) {
			x.Fatal("the new file has the handle of the old one")
		}
		h := x.p.srv.Handler()
		var ops atomic.Int32
		h.testBeforeInPlaceMutation = func(string, string) error { ops.Add(1); return nil }
		defer func() { h.testBeforeInPlaceMutation = nil }()
		free, err := h.writeTurns.acquire(x.name[1:], time.Now().Add(time.Minute), nil)
		if err != nil {
			x.Fatal(err)
		}
		entered := func() uint64 { h.writeTurns.mu.Lock(); defer h.writeTurns.mu.Unlock(); return h.writeTurns.entered }
		send := func(fh []byte, off int64, piece []byte) chan uint32 {
			before, answer := entered(), make(chan uint32, 1)
			go func() {
				st, err := x.p.dial().writeOnce(fh, off, piece)
				if err != nil {
					st = 1 << 31
				}
				answer <- st
			}()
			for end := time.Now().Add(20 * time.Second); entered() == before; time.Sleep(time.Millisecond) {
				if time.Now().After(end) {
					x.Fatal("the WRITE did not come to the line")
				}
			}
			return answer
		}
		first, second, third := bytes.Repeat([]byte{'1'}, 3000), bytes.Repeat([]byte{'2'}, 3000), bytes.Repeat([]byte{'3'}, 3000)
		a1 := send(now, 0, first)
		a2 := send(old, 1000, second)
		a3 := send(now, 2000, third)
		copy(want, first)
		copy(want[2000:], third)
		free()
		if st := <-a1; st != 0 {
			x.Errorf("the first WRITE of the file: status %d", st)
		}
		if st := <-a2; st == 0 {
			x.Error("the WRITE through the handle of the file that had the name before was told as done")
		}
		if st := <-a3; st != 0 {
			x.Errorf("the WRITE behind it: status %d", st)
		}
		if got := ops.Load(); got != 2 {
			x.Errorf("%d operations, want 2: the two WRITEs of the file do not go together past the other one", got)
		}
		if got := x.onVolume(x.name); !bytes.Equal(got, want) {
			x.Error("the file has other bytes than the two WRITEs of its own handle leave")
		}
		x.nothingInTheLine()
	}})
}

// The line: the holder takes the first WRITEs along, not a look, and nothing behind a
// WRITE that cannot go along. A WRITE that is taken along does not give up; one that
// is let go again does.
func TestTheHolderTakesTheFirstWritesOfTheLine(t *testing.T) {
	g := &continuationGate{}
	far := time.Now().Add(time.Minute)
	turn, err := g.acquireAs("a", gateWait{deadline: far})
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		who   string
		taken bool
		err   error
	}
	results := make(chan result, 16)
	wait := func(who string, w gateWait) {
		queued := make(chan struct{})
		w.onQueued = func() { close(queued) }
		if w.patience == 0 {
			w.deadline = far
		}
		go func() {
			turn, err := g.acquireAs("a", w)
			results <- result{who, turn.taken, err}
			if err == nil && !turn.taken {
				turn.done()
			}
		}()
		<-queued
	}
	part := func(file uint64, n int) *gatherPart { return &gatherPart{file: file, data: make([]byte, n)} }
	gone, leave := context.WithCancel(context.Background())
	wait("w1", gateWait{part: part(1, 100)})
	wait("w2", gateWait{part: part(1, 100), gone: gone.Done()})
	wait("look", gateWait{look: true})
	wait("w3", gateWait{part: part(1, 100)})
	wait("other file", gateWait{part: part(2, 100)})
	wait("w4", gateWait{part: part(1, 100)})
	same := func(p *gatherPart) bool { return p.file == 1 }
	if claimed, full, _ := g.claim("a", same, 250, 10, false); len(claimed) != 2 || !full {
		t.Fatalf("with room for 250 bytes %d are taken along (full: %v), want 2 and more that wait", len(claimed), full)
	} else {
		g.settle("a", claimed, false, true)
	}
	for range 2 { // each of the two that were let go has a turn of its own first
		if claimed, _, alone := g.claim("a", same, 1000, 10, false); len(claimed) != 0 || !alone {
			t.Fatalf("after a failure %d are taken along, want none", len(claimed))
		}
	}
	claimed, full, _ := g.claim("a", same, 1000, 10, false)
	if len(claimed) != 3 || full {
		t.Fatalf("%d are taken along (full: %v), want the 3 before the WRITE of another file", len(claimed), full)
	}
	leave() // the client of w2 goes away while its bytes are written
	select {
	case r := <-results:
		t.Fatalf("%s left the line while the holder writes its bytes: %+v", r.who, r)
	case <-time.After(2 * gatherLook):
	}
	g.settle("a", claimed, true, false)
	for range 3 {
		if r := <-results; !r.taken || r.err != nil || r.who == "look" || r.who == "other file" || r.who == "w4" {
			t.Errorf("%s: taken %v, %v", r.who, r.taken, r.err)
		}
	}
	turn.done()
	for _, want := range []string{"look", "other file", "w4"} { // in this order, each with its own turn
		if r := <-results; r.who != want || r.taken || r.err != nil {
			t.Errorf("%+v, want the turn of %s", r, want)
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.lanes) != 0 || g.waiters != 0 || g.inFlight != 0 {
		t.Errorf("something is left in the line: %d lanes, %d waiters, %d in flight", len(g.lanes), g.waiters, g.inFlight)
	}
}

// A WRITE that was taken along and let go again gives up as before: when its client
// has left, and when the line stands still for too long.
func TestAWriteThatIsLetGoGivesUpAsBefore(t *testing.T) {
	g := &continuationGate{}
	turn, err := g.acquireAs("a", gateWait{deadline: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	gone, leave := context.WithCancel(context.Background())
	for _, w := range []gateWait{
		{patience: time.Minute, gone: gone.Done(), part: &gatherPart{file: 1, data: make([]byte, 10)}},
		{patience: 3 * gatherLook / 2, part: &gatherPart{file: 1, data: make([]byte, 10)}},
	} {
		queued := make(chan struct{})
		w.onQueued = func() { close(queued) }
		go func() {
			_, err := g.acquireAs("a", w)
			results <- err
		}()
		<-queued
	}
	claimed, _, _ := g.claim("a", func(*gatherPart) bool { return true }, 100, 10, false)
	if len(claimed) != 2 {
		t.Fatalf("%d are taken along, want 2", len(claimed))
	}
	leave()
	time.Sleep(2 * gatherLook) // past the patience of the second one
	select {
	case err := <-results:
		t.Fatalf("a WRITE whose bytes the holder writes gave up: %v", err)
	default:
	}
	g.settle("a", claimed, false, false)
	for range 2 {
		select {
		case err := <-results:
			if !errors.Is(err, errFUSETimeout) {
				t.Errorf("a WRITE that was let go: %v, want try later", err)
			}
		case <-time.After(3 * gatherLook):
			t.Fatal("a WRITE that was let go waits on, though its client left or its patience is over")
		}
	}
	turn.giveUp()
	if !g.stop(time.Second) {
		t.Error("the line does not end")
	}
}

// The bound follows the time of the operations.
func TestTheBoundFollowsTheLink(t *testing.T) {
	var p gatherPace
	if got := p.most(); got != gatherFirstBytes {
		t.Fatalf("the first bound is %d", got)
	}
	p.note(1<<20, gatherAim/10, true) // fast, and more waited
	if got := p.most(); got != 2<<20 {
		t.Errorf("after a fast full operation the bound is %d, want twice the first", got)
	}
	p.note(100, time.Millisecond, false) // a small write alone says nothing
	if got := p.most(); got != 2<<20 {
		t.Errorf("after a small write the bound is %d", got)
	}
	p.note(2<<20, 2*gatherAim, true) // too slow
	if got := p.most(); got != 1<<20 {
		t.Errorf("after an operation of twice the aim the bound is %d, want half", got)
	}
	for range 20 {
		p.note(p.most(), gatherAim/100, true)
	}
	if got := p.most(); got != gatherMostBytes {
		t.Errorf("the bound grows to %d, want %d at most", got, gatherMostBytes)
	}
	for range 20 {
		p.note(64<<10, 10*gatherAim, false)
	}
	if got := p.most(); got != gatherLeastBytes {
		t.Errorf("the bound falls to %d, want %d at least", got, gatherLeastBytes)
	}
}

// The Mac left the fast link some time ago. The first operation on the slow one must not have
// the size that was right before: 8 MB took 13 s, and a look at the file waits that long. A
// bound that was small already stays.
func TestTheBoundIsForgottenAfterAPause(t *testing.T) {
	was := gatherForget
	defer func() { gatherForget = was }()
	gatherForget = time.Hour
	var fast, slow gatherPace
	for range 20 {
		fast.note(fast.most(), gatherAim/100, true)
		slow.note(64<<10, 10*gatherAim, false)
	}
	if got := fast.most(); got != gatherMostBytes {
		t.Fatalf("the bound is %d", got)
	}
	gatherForget = time.Nanosecond
	time.Sleep(time.Millisecond)
	if got := fast.most(); got != gatherFirstBytes {
		t.Errorf("after a pause the bound is %d, want the first one", got)
	}
	if got := slow.most(); got != gatherLeastBytes {
		t.Errorf("after a pause the small bound is %d", got)
	}
	fast.note(gatherFirstBytes, gatherAim/100, true)
	gatherForget = time.Hour
	if got := fast.most(); got != 2*gatherFirstBytes {
		t.Errorf("after the first operation on a fast link the bound is %d, want twice the first", got)
	}
}

// A random run: WRITEs that overlap, new lengths, looks, and failures of the server
// in the middle, against a plain slice of bytes as the truth. The client sends a
// WRITE again when the answer is not "done", as a program that wants its bytes
// written must. After each round the server and this Mac have exactly the truth.
func TestRandomWritesInsideAFile(t *testing.T) {
	rounds := 220
	if testing.Short() {
		rounds = 40
	}
	bothEngines(t, func(t *testing.T, direct bool) {
		seed := uint64(time.Now().UnixNano())
		t.Logf("seed %d", seed)
		rng := rand.New(rand.NewPCG(seed, 7))
		var rmu sync.Mutex // the WRITEs that come again and the faults ask too
		intn := func(n int) int {
			rmu.Lock()
			defer rmu.Unlock()
			return rng.IntN(n)
		}
		a, c := startQuietApp(t)
		truth := patternedPayload(200<<10, 3)
		fh := a.onVolume(c, "/x", truth)
		h := a.srv.Handler()
		var failures, together atomic.Int32
		var failNext atomic.Int32 // the next flush of the mount fails so often
		if !direct {
			h.testSyncOnlineMutation = func(f *os.File) error {
				if failNext.Load() > 0 && failNext.Add(-1) >= 0 {
					failures.Add(1)
					return syscall.EIO
				}
				return f.Sync()
			}
		}
		marks := folderMarks.Load()
		for round := range rounds {
			for direct && a.helper() == nil {
				time.Sleep(time.Millisecond)
			}
			// The bound of one operation, below the smallest one of the app: with a
			// small one the WRITEs of a round go to the server in several rounds
			// (write_rounds.go).
			h.gatherPace.mu.Lock()
			h.gatherPace.room = []int64{8 << 10, 24 << 10, 64 << 10}[intn(3)]
			h.gatherPace.mu.Unlock()
			// What fails in this round.
			switch fault := intn(10); {
			case fault == 0 && direct:
				op := []string{"write", "fsync", "lookup", "openwrite", "marksofar", "keptsofar"}[intn(6)]
				old := a.helper()
				old.at(op, int64(1+intn(6)), func() error {
					failures.Add(1)
					again := old.die()
					old.onCall.Store(nil)
					time.AfterFunc(time.Duration(20+intn(60))*time.Millisecond, again)
					return io.EOF
				})
			case fault == 1 && direct && intn(2) == 0:
				// The server refuses the bytes of a round, and of those after it.
				old, no := a.helper(), []syscall.Errno{syscall.EIO, syscall.ENOSPC}[intn(2)]
				from, once := uint64(1+intn(12)), new(atomic.Bool)
				refuse := func(mark uint64) error {
					if mark < from || !once.CompareAndSwap(false, true) {
						return nil
					}
					failures.Add(1)
					old.lose(no)
					return no
				}
				old.onKept.Store(&refuse)
			case fault == 1 && direct:
				old, no := a.helper(), []syscall.Errno{syscall.EIO, syscall.ENOSPC}[intn(2)]
				old.at("fsync", int64(1+intn(3)), func() error {
					failures.Add(1)
					old.mu.Lock()
					for _, f := range old.files {
						f.pending = nil
					}
					old.mu.Unlock()
					old.onCall.Store(nil)
					return no
				})
			case fault <= 1:
				failNext.Store(1)
			}
			// The WRITEs of this round, in the order in which they come to the line. One
			// that is not told as done comes again, behind the others.
			type write struct {
				off   uint64
				piece []byte
			}
			var free func()
			if intn(3) > 0 {
				free = a.holdLine("x") // they wait together
			}
			n := 1 + intn(16)
			var mu sync.Mutex // one WRITE comes to the line at a time, and the truth has its order
			var wg sync.WaitGroup
			send := func(w write) {
				mu.Lock()
				answer := a.inLine(c, fh, w.off, w.piece)
				mu.Unlock()
				wg.Add(1)
				go func() {
					defer wg.Done()
					for tries := 0; ; tries++ {
						st := <-answer
						if st == stOK {
							return
						}
						if tries == 200 {
							t.Errorf("round %d: a WRITE at %d was never told as done: status %d", round, w.off, st)
							return
						}
						time.Sleep(time.Duration(5+intn(30)) * time.Millisecond)
						mu.Lock()
						answer = a.inLine(c, fh, w.off, w.piece)
						apply(&truth, w.off, w.piece)
						mu.Unlock()
					}
				}()
			}
			for i := 0; i < n; i++ {
				w := write{off: uint64(intn(220 << 10)), piece: make([]byte, 1+intn(12<<10))}
				if intn(4) == 0 && len(truth) > 0 { // beside the last one, or over it
					w.off = uint64(max(0, len(truth)/2+intn(8<<10)-4<<10))
				}
				for j := range w.piece {
					w.piece[j] = byte(round*31 + i*7 + j)
				}
				mu.Lock()
				apply(&truth, w.off, w.piece)
				mu.Unlock()
				send(w)
				if intn(8) == 0 {
					go func() { _, _ = c.v.GetAttr(fh) }() // a look
				}
			}
			if free != nil {
				if g := &h.writeTurns; true {
					g.mu.Lock()
					if g.waiters > 1 {
						together.Add(1)
					}
					g.mu.Unlock()
				}
				free()
			}
			wg.Wait()
			if !direct {
				failNext.Store(0)
			} else if hp := a.helper(); hp != nil {
				hp.onCall.Store(nil)
				hp.onKept.Store(nil)
			}
			// A new length, as a program sets it: when its WRITEs are answered.
			if intn(5) == 0 {
				size := uint64(intn(260 << 10))
				for tries := 0; !c.cutAt(fh, size); tries++ {
					if tries == 100 {
						t.Fatalf("round %d: the new length %d was refused", round, size)
					}
					time.Sleep(20 * time.Millisecond)
				}
				if int(size) <= len(truth) {
					truth = truth[:size]
				} else {
					truth = append(truth, make([]byte, int(size)-len(truth))...)
				}
			}
			var got []byte
			for end := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				if got = a.volume("x"); bytes.Equal(got, truth) || time.Now().After(end) {
					break
				}
			}
			if !bytes.Equal(got, truth) {
				t.Fatalf("round %d: the server has %d bytes, the truth %d; the first other byte is at %d", round, len(got), len(truth), firstOther(got, truth))
			}
			if shown := c.size(fh); shown != uint64(len(truth)) {
				t.Fatalf("round %d: this Mac shows %d bytes, the truth has %d", round, shown, len(truth))
			}
		}
		t.Logf("RESULT random run | %d rounds | %d failures of the server | %d rounds with WRITEs that waited together | %d flushes of what was written so far | not one difference",
			rounds, failures.Load(), together.Load(), folderMarks.Load()-marks)
		if direct && folderMarks.Load()-marks < int64(rounds/10) {
			t.Errorf("only %d operations had rounds", folderMarks.Load()-marks)
		}
		if together.Load() < int32(rounds/4) {
			t.Errorf("only %d of %d rounds had WRITEs that waited together", together.Load(), rounds)
		}
		a.lineIsEmpty()
	})
}

// apply writes piece at off into the truth.
func apply(truth *[]byte, off uint64, piece []byte) {
	if end := int(off) + len(piece); end > len(*truth) {
		*truth = append(*truth, make([]byte, end-len(*truth))...)
	}
	copy((*truth)[off:], piece)
}

func firstOther(a, b []byte) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}
