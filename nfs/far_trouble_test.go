package nfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// What a far read does when something is wrong: the file was replaced, the helper is
// away, a read hangs, the volume stops.

func onBothFarEngines(t *testing.T, fn func(t *testing.T, usesFUSE bool)) {
	for _, usesFUSE := range []bool{false, true} {
		t.Run(fmt.Sprintf("macFUSE %v", usesFUSE), func(t *testing.T) { fn(t, usesFUSE) })
	}
}

// replaceFiles makes every file of the fixture one that another client has replaced: an
// open of the old number says so, and names the new one (its number + 100,000).
func (e *farEngine) replaceFiles() {
	open := e.openFn
	e.openFn = func(ctx context.Context, ref NodeRef, flags int) (ReadHandle, EngineAttr, error) {
		if ref.Ino < 100_000 {
			time.Sleep(e.openTook)
			return nil, EngineAttr{}, &replacedNodeError{attr: EngineAttr{Ino: ref.Ino + 100_000, Size: farFileSize, Mode: 0o644, Mtime: time.Unix(1_700_000_100, 0)}}
		}
		return open(ctx, ref, flags)
	}
}

func (e *farEngine) failOpens(cause error) (asked *atomic.Int64) {
	asked = new(atomic.Int64)
	e.openFn = func(context.Context, NodeRef, int) (ReadHandle, EngineAttr, error) {
		asked.Add(1)
		time.Sleep(e.openTook)
		return nil, EngineAttr{}, cause
	}
	return asked
}

// setFor changes a time limit for one test.
func setFor(t *testing.T, limit *time.Duration, d time.Duration) {
	old := *limit
	*limit = d
	t.Cleanup(func() { *limit = old })
}

// The open is a part of the turn. When it fails, the READ ends as it did when the open was
// before the lane: at once and with the meaning of the error, not after four tries on a file
// that was never open, which is "input/output error" for the program.
func TestAnOpenThatFailsInItsTurnKeepsItsMeaning(t *testing.T) {
	parts := map[string]int64{"small": 0, "long": 8192}
	onBothFarEngines(t, func(t *testing.T, usesFUSE bool) {
		for part, off := range parts {
			t.Run(part+" of a replaced file", func(t *testing.T) {
				h, e := farFixture(t, 1, usesFUSE)
				e.replaceFiles()
				a := farReadAt(t, h, farName(0), off, 4096)
				if a.err != nil || !slices.Equal(a.bytes, farBytes(101_000, farFileSize)[off:off+4096]) {
					t.Fatalf("%d bytes, %v; want the bytes of the new file", a.n, a.err)
				}
			})
			for name, c := range map[string]struct{ cause, want error }{
				"the helper is away":      {errBackendBlip, errBackendBlip},
				"the open takes too long": {errFUSETimeout, errFUSETimeout},
				"no helper":               {errNoHelper, syscall.EIO},
				"too many open files":     {syscall.EMFILE, syscall.EMFILE},
				"not allowed":             {syscall.EACCES, syscall.EACCES},
				"a deleted file":          {syscall.ENOENT, errBackendBlip}, // comes again, and the name is gone
			} {
				t.Run(part+", "+name, func(t *testing.T) {
					h, e := farFixture(t, 1, usesFUSE)
					asked := e.failOpens(c.cause)
					start := time.Now()
					a := farReadAt(t, h, farName(0), off, 4096)
					if a.n != 0 || !errors.Is(a.err, c.want) || errors.Is(a.err, os.ErrClosed) {
						t.Fatalf("%d bytes, %v; want %v", a.n, a.err, c.want)
					}
					if took := time.Since(start); took > fuseReadRetryBackoff*fuseReadMaxRetries {
						t.Errorf("the READ ended after %v: it tried again on a file that is not open", took)
					}
					if got := asked.Load(); got != 1 {
						t.Errorf("the server was asked %d times for a file that it cannot open", got)
					}
					if len(defaultReadQoS.bulk) != 0 || h.farLine.running != 0 {
						t.Error("the place was not given back")
					}
				})
			}
		}
	})
}

// For some seconds after the server was away, an open that fails with an error of the
// connection means "come again", as it does outside a turn. "Input/output error" would end
// the program's work.
func TestAnOpenThatFailsInAShortOutageComesAgain(t *testing.T) {
	onBothFarEngines(t, func(t *testing.T, usesFUSE bool) {
		for part, off := range map[string]int64{"small": 0, "long": 8192} {
			for _, away := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s, outage %v", part, away), func(t *testing.T) {
					h, e := farFixture(t, 1, usesFUSE)
					h.blipHook = func() bool { return away }
					e.failOpens(syscall.ENOTCONN)
					if a := farReadAt(t, h, farName(0), off, 4096); a.n != 0 || errors.Is(a.err, errBackendBlip) != away {
						t.Fatalf("%d bytes, %v; come again: want %v", a.n, a.err, away)
					}
				})
			}
		}
	})
}

// The open fails after its READ was told to come again. The READ that comes again joins
// that turn, and the error means the same to it.
func TestTheReadThatComesAgainGetsTheErrorOfTheOpen(t *testing.T) {
	h, e := farFixture(t, 1, false)
	farSilence = 60 * time.Millisecond
	e.openTook = 200 * time.Millisecond
	e.replaceFiles()
	if a := farRead(t, h, 0); !errors.Is(a.err, errFUSETimeout) {
		t.Fatalf("the first READ: %v", a.err)
	}
	farSilence = 5 * time.Second
	a := farRead(t, h, 0)
	if a.n != farFileSize || !slices.Equal(a.bytes, farBytes(101_000, farFileSize)) {
		t.Fatalf("the READ that came again: %d bytes, %v; want the new file", a.n, a.err)
	}
}

// The read of the READ before fails when its helper dies. The READ that joined it has no
// open file yet: it opens it and tries again.
func TestTheReadThatJoinedAFailedReadOpensTheFile(t *testing.T) {
	h, e := farFixture(t, 1, false)
	farSilence = 60 * time.Millisecond
	open := e.openFn
	var opens atomic.Int64
	e.openFn = func(ctx context.Context, ref NodeRef, flags int) (ReadHandle, EngineAttr, error) {
		if opens.Add(1) == 1 {
			return &brokenHandle{poolMockHandle{ino: ref.Ino}}, EngineAttr{Ino: ref.Ino, Size: farFileSize}, nil
		}
		return open(ctx, ref, flags)
	}
	if a := farRead(t, h, 0); !errors.Is(a.err, errFUSETimeout) {
		t.Fatalf("the first READ: %v", a.err)
	}
	farSilence = 5 * time.Second
	h.reads.invalidateInode(1000) // the pool forgets the broken file: the helper is a new one
	if a := farRead(t, h, 0); !a.good(0) {
		t.Fatalf("the READ that came again: %d bytes, %v", a.n, a.err)
	}
}

// The same, and the helper is still away when that READ opens the file: it comes again.
func TestTheReadThatJoinedAFailedReadComesAgainInAnOutage(t *testing.T) {
	h, e := farFixture(t, 1, false)
	h.blipHook = func() bool { return true }
	farSilence = 60 * time.Millisecond
	var opens atomic.Int64
	e.openFn = func(_ context.Context, ref NodeRef, _ int) (ReadHandle, EngineAttr, error) {
		if opens.Add(1) == 1 {
			return &brokenHandle{poolMockHandle{ino: ref.Ino}}, EngineAttr{Ino: ref.Ino, Size: farFileSize}, nil
		}
		return nil, EngineAttr{}, syscall.ENOTCONN
	}
	if a := farRead(t, h, 0); !errors.Is(a.err, errFUSETimeout) {
		t.Fatalf("the first READ: %v", a.err)
	}
	farSilence = 5 * time.Second
	h.reads.invalidateInode(1000)
	if a := farRead(t, h, 0); a.n != 0 || !errors.Is(a.err, errBackendBlip) || opens.Load() != 2 {
		t.Fatalf("the READ that came again: %d bytes, %v after %d opens; want \"come again\" after 2", a.n, a.err, opens.Load())
	}
}

type brokenHandle struct{ poolMockHandle }

func (*brokenHandle) ReadAt(context.Context, []byte, int64) (int, error) {
	time.Sleep(200 * time.Millisecond)
	return 0, syscall.EIO
}

// Reads hang (their connections are dead). Their places go back, and another file is read,
// also when all places were taken. Four long ones shut the lane for every film before.
func TestReadsThatHangDoNotStopTheOthers(t *testing.T) {
	for part, c := range map[string]struct {
		off   int64
		hang  int
		limit *time.Duration
	}{"small": {0, farWidthStart, &farHoldSmall}, "long": {8192, 4, &farHoldLong}} {
		t.Run(part, func(t *testing.T) {
			h, e := farFixture(t, c.hang+1, false)
			setFor(t, c.limit, 100*time.Millisecond)
			letGo := e.holdReads()
			defer letGo()
			e.fast.Store(uint64(1000 + c.hang))
			var wg sync.WaitGroup
			for i := range c.hang {
				wg.Add(1)
				go func() { defer wg.Done(); farReadAt(t, h, farName(i), c.off, 4096) }()
			}
			farWaitFor(t, "all places taken by reads that hang", func() bool { return e.inRead.Load() == int64(c.hang) })
			start := time.Now()
			a := farReadAt(t, h, farName(c.hang), c.off, 4096)
			if a.err != nil || a.n != 4096 || time.Since(start) > 2*time.Second {
				t.Fatalf("a READ beside %d that hang: %d bytes, %v after %v", c.hang, a.n, a.err, time.Since(start))
			}
			if e.inRead.Load() != int64(c.hang) {
				t.Fatalf("%d reads go on, want %d: a place that goes back ends no read", e.inRead.Load(), c.hang)
			}
			letGo()
			wg.Wait()
			farWaitFor(t, "nothing left", func() bool {
				_, running, waiting, _ := h.farLine.state()
				return running+waiting+h.farLine.overdueNow() == 0 && farLongOverdue.Load() == 0 && len(defaultReadQoS.bulk) == 0
			})
		})
	}
}

// Long reads that hang one after the other do not add up without an end: four with a place
// and four without, as many as the gate let through before. When one of them ends, the
// next place goes back.
func TestLongReadsThatHangAreEightAtMost(t *testing.T) {
	const n = 14
	h, e := farFixture(t, n, false)
	setFor(t, &farHoldLong, 30*time.Millisecond)
	letGo := e.holdReads()
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() { defer wg.Done(); farReadAt(t, h, farName(i), 8192, 4096) }()
	}
	farWaitFor(t, "8 reads that hang", func() bool { return e.inRead.Load() == 8 })
	time.Sleep(300 * time.Millisecond)
	if got := e.inRead.Load(); got != 8 || farLongOverdue.Load() != farLongOverdueMax || len(defaultReadQoS.bulk) != 4 {
		t.Fatalf("%d long reads hang, %d without a place, %d with one; want 8, 4 and 4", got, farLongOverdue.Load(), len(defaultReadQoS.bulk))
	}
	letGo()
	wg.Wait()
	farWaitFor(t, "nothing left", func() bool { return farLongOverdue.Load() == 0 && len(defaultReadQoS.bulk) == 0 })
	if e.most.Load() > 8 {
		t.Fatalf("%d opens and reads at once", e.most.Load())
	}
}

// With macFUSE the gate is the limit, also for reads whose place went back: they keep their
// slot until they end. Two kernel panics came from more reads than that at the same moment.
func TestThePlaceThatGoesBackDoesNotOpenTheGateForMacFUSE(t *testing.T) {
	const small, long = 20, 12
	h, e := farFixture(t, small+long, true)
	setFor(t, &farHoldSmall, 30*time.Millisecond)
	setFor(t, &farHoldLong, 30*time.Millisecond)
	letGo := e.holdReads()
	var most atomic.Int64
	stop, watched := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(watched)
		for {
			most.Store(max(most.Load(), e.inRead.Load()))
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	var wg sync.WaitGroup
	for i := range small + long {
		off := int64(0)
		if i >= small {
			off = 8192
		}
		wg.Add(1)
		go func() { defer wg.Done(); farReadAt(t, h, farName(i), off, 4096) }()
	}
	farWaitFor(t, "a full gate", func() bool { return e.inRead.Load() == 8 })
	time.Sleep(400 * time.Millisecond) // more than ten times the hold
	if m := metrics.Default().Snapshot().FarLine; m.Overdue+m.LongOverdue == 0 {
		t.Errorf("/metrics says %+v; want the reads that go on without a place", m)
	}
	if got := int(fuseDataInFlight.Load()); got != 8 {
		t.Errorf("%d slots of the gate are taken by 8 reads that hang", got)
	}
	letGo()
	wg.Wait()
	close(stop)
	<-watched
	if most.Load() > 8 {
		t.Fatalf("%d reads at macFUSE at once, want at most 8", most.Load())
	}
	farWaitFor(t, "an empty gate", func() bool { return fuseDataInFlight.Load() == 0 })
}

// With macFUSE a far read keeps to the width of the link, and not only to the ceiling of 16:
// 8 on a slow link and 2 on a metered one, with the reads of others in it.
func TestAFarReadKeepsToTheGateOfItsLink(t *testing.T) {
	for _, c := range []struct {
		class  netprofile.LinkClass
		others int64
		want   int64
	}{{netprofile.ClassSlow, 4, 4}, {netprofile.ClassSlow, 0, 8}, {netprofile.ClassMetered, 0, 2}} {
		t.Run(fmt.Sprintf("%v with %d others", c.class, c.others), func(t *testing.T) {
			h, e := farFixture(t, 12, true)
			netprofile.Default().ForceClass(&c.class)
			fuseDataInFlight.Add(c.others)
			defer fuseDataInFlight.Add(-c.others)
			letGo := e.holdReads()
			var wg sync.WaitGroup
			for i := range 12 {
				wg.Add(1)
				go func() { defer wg.Done(); farReadAt(t, h, farName(i), int64(i%2)*8192, 4096) }()
			}
			farWaitFor(t, "the gate is used", func() bool { return e.inRead.Load() >= c.want })
			time.Sleep(100 * time.Millisecond)
			if got := e.inRead.Load(); got != c.want {
				t.Errorf("%d reads at macFUSE beside %d others, want %d", got, c.others, c.want)
			}
			letGo()
			wg.Wait()
		})
	}
}

// With macFUSE a turn may come long after its READ (a folder takes half a minute). It waits
// for the gate as long as every other turn, or it is lost, and the file goes to the end.
func TestALateTurnWaitsForTheGateAsLongAsAnother(t *testing.T) {
	h, e := farFixture(t, 1, true)
	farSilence = 300 * time.Millisecond
	film := int64(effectiveFUSEDataWidth())
	fuseDataInFlight.Add(film)
	turns := make([]*farTurn, farWidthMaxFUSE)
	for i := range turns {
		turns[i] = mustEnter(t, h.farLine, nil, 1)
	}
	if a := farRead(t, h, 0); !errors.Is(a.err, errFUSETimeout) {
		t.Fatalf("the READ: %v", a.err)
	}
	time.Sleep(2 * farSilence) // later than twice farSilence after the READ
	for _, turn := range turns {
		turn.end(0, nil)
	}
	time.Sleep(fuseDataGateWait + 100*time.Millisecond) // the film goes on
	fuseDataInFlight.Add(-film)
	farWaitFor(t, "the file is read in its turn", func() bool { return e.reads(1000) == 1 })
}

// A read that finds no slot in the gate gives its open file back.
func TestARefusedFarReadGivesItsFileBack(t *testing.T) {
	h, e := farFixture(t, 1, true)
	farSilence = 100 * time.Millisecond
	full := int64(fuseDataGateWidth())
	fuseDataInFlight.Add(full)
	defer fuseDataInFlight.Add(-full)
	if a := farRead(t, h, 0); !errors.Is(a.err, errFUSETimeout) {
		t.Fatalf("the READ: %v", a.err)
	}
	farWaitFor(t, "the end of the turn", func() bool {
		_, running, _, _ := h.farLine.state()
		return e.opens.Load() == 1 && running == 0
	})
	farWaitFor(t, "the file is given back", func() bool { return !h.reads.HasOpenInode(1000) })
	if len(h.farLine.passes) != 0 {
		t.Error("a READ without its bytes has a pass: it would not wait in the line again")
	}
}

// A teammate's sync tool replaces a folder, and a program opens it. More READs than there are
// places for questions find a new file each, and ask again for that one.
func TestAFolderOfReplacedFilesIsReadAtOnce(t *testing.T) {
	const n = 100
	h, e := farFixture(t, n, false)
	e.openTook = 10 * time.Millisecond
	e.replaceFiles()
	start := time.Now()
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			opened, err := (&juiceFS{handler: h}).OpenFile(farName(i), os.O_RDONLY, 0)
			if err != nil {
				t.Errorf("file %d: %v", i, err)
				return
			}
			defer opened.Close()
			f := opened.(*cachedFile)
			var left atomic.Int64
			f.GiveReadPlace(func() { left.Add(1) })
			size, err := f.AuthoritativeSize()
			if err != nil {
				t.Errorf("the size of file %d: %v", i, err)
				return
			}
			if s := f.successor.Load(); s == nil || !s.farArrived.Equal(f.farArrived) || s.leavePlace == nil {
				t.Errorf("file %d: the read of the new file is not the same READ", i)
			}
			buf := make([]byte, size)
			if got, err := f.ReadAt(buf, 0); got != farFileSize || err != nil && !errors.Is(err, io.EOF) || !slices.Equal(buf, farBytes(uint64(101_000+i), farFileSize)) {
				t.Errorf("file %d: %d bytes, %v", i, got, err)
			}
		}()
	}
	wg.Wait()
	if took := time.Since(start); took > 4*time.Second {
		t.Errorf("%d replaced files took %v: the READs waited for each other", n, took)
	}
	if len(farAsks) != 0 {
		t.Errorf("%d places for questions are taken after all", len(farAsks))
	}
}

// waitingFar fills the line with reads that hang and puts READ i behind them, told to
// come again.
func waitingFar(t *testing.T, h *JuiceMountHandler, e *farEngine, i int) (letGo func()) {
	t.Helper()
	farSilence = 80 * time.Millisecond
	letGo = e.holdReads()
	var wg sync.WaitGroup
	for k := range farWidthStart {
		wg.Add(1)
		go func() { defer wg.Done(); farRead(t, h, i+1+k) }()
	}
	farWaitFor(t, "a full line", func() bool { return e.inRead.Load() == farWidthStart })
	if a := farRead(t, h, i); !errors.Is(a.err, errFUSETimeout) {
		t.Fatalf("the READ behind them: %v", a.err)
	}
	wg.Wait()
	return letGo
}

func (h *JuiceMountHandler) farWaiting() int { _, _, waiting, _ := h.farLine.state(); return waiting }

// Nobody can take the bytes of a turn that waits: the helper is a new one, the file was
// changed, or the volume stops. The turn leaves the line, and nothing is fetched for it.
func TestATurnForNobodyLeavesTheLine(t *testing.T) {
	for name, ends := range map[string]func(h *JuiceMountHandler){
		"a new helper":     func(h *JuiceMountHandler) { h.flushStaleReads(99) },
		"the file changed": func(h *JuiceMountHandler) { pendingFUSEReadResults.forgetIno(1000) },
		"the name changed": func(h *JuiceMountHandler) { pendingFUSEReadResults.forget(farName(0), false) },
		"the volume stops": func(h *JuiceMountHandler) { h.StopHandler() },
	} {
		t.Run(name, func(t *testing.T) {
			h, e := farFixture(t, farWidthStart+1, false)
			letGo := waitingFar(t, h, e, 0)
			if h.farWaiting() != 1 {
				t.Fatalf("%d in the line", h.farWaiting())
			}
			ended := make(chan struct{})
			go func() { ends(h); close(ended) }()
			farWaitFor(t, "an empty line", func() bool { return h.farWaiting() == 0 })
			letGo()
			<-ended
			farWaitFor(t, "all turns ended", func() bool { _, running, _, _ := h.farLine.state(); return running == 0 })
			if got := e.reads(1000); got != 0 {
				t.Errorf("the file was read %d times for nobody", got)
			}
		})
	}
}

// The same at the very moment when the turn begins: it cannot leave the line any more, but
// it fetches nothing.
func TestATurnForNobodyThatBeginsFetchesNothing(t *testing.T) {
	h, e := farFixture(t, farWidthStart+1, false)
	letGo := waitingFar(t, h, e, 0)
	l := h.farLine
	l.mu.Lock() // the turn cannot leave before it begins
	pendingFUSEReadResults.forgetIno(1000)
	l.width++
	l.next(l.now())
	l.mu.Unlock()
	letGo()
	farWaitFor(t, "all turns ended", func() bool { _, running, waiting, _ := l.state(); return running+waiting == 0 })
	if got := e.reads(1000); got != 0 {
		t.Errorf("the file was read %d times for nobody", got)
	}
}

// A read that takes longer than pendingReadJoinMaxAge is taken for one that hangs, and the
// READ that comes again starts its own. The wait in the line is no part of that time: a READ
// that came again after 150 s went to the end of a long line, and its file was read twice.
func TestAReadThatWaitsLongKeepsItsTurn(t *testing.T) {
	h, e := farFixture(t, farWidthStart+1, false)
	letGo := waitingFar(t, h, e, 0)
	defer letGo()
	setFor(t, &pendingReadJoinMaxAge, 100*time.Millisecond) // 150 s in the app
	farSilence = 20 * time.Millisecond
	time.Sleep(150 * time.Millisecond)
	if a := farRead(t, h, 0); !errors.Is(a.err, errFUSETimeout) || h.farWaiting() != 1 {
		t.Fatalf("the READ came again while its turn waits: %v, %d turns in the line, want 1", a.err, h.farWaiting())
	}
	if a := farRead(t, h, 1); !errors.Is(a.err, errFUSETimeout) || h.farWaiting() != 2 {
		t.Fatalf("the READ came again and its read hangs: %v, %d turns in the line, want 2", a.err, h.farWaiting())
	}
	letGo()
	farWaitFor(t, "an empty line", func() bool { _, running, waiting, _ := h.farLine.state(); return running+waiting == 0 })
	if got := e.reads(1000); got != 1 {
		t.Errorf("the file was read %d times, want once", got)
	}
}

// When the volume stops, a READ that waits for a long place or for its question is told so
// at once.
func TestAVolumeThatStopsKeepsNoReadWaiting(t *testing.T) {
	h, _ := farFixture(t, 2, false)
	for range cap(defaultReadQoS.bulk) {
		defaultReadQoS.bulk <- struct{}{}
	}
	for range farAsksMax {
		farAsks <- struct{}{}
	}
	defer func() {
		for range cap(defaultReadQoS.bulk) {
			<-defaultReadQoS.bulk
		}
		for range farAsksMax {
			<-farAsks
		}
	}()
	answers := make(chan error, 2)
	go func() { answers <- farReadAt(t, h, farName(0), 8192, 100).err }()
	go func() {
		opened, err := (&juiceFS{handler: h}).OpenFile(farName(1), os.O_RDONLY, 0)
		if err == nil {
			_, err = opened.(*cachedFile).AuthoritativeSize()
			opened.Close()
		}
		answers <- err
	}()
	farWaitFor(t, "both wait", func() bool { return farLongWaiting.Load() == 1 && farAsking.Load() == 1 })
	if m := metrics.Default().Snapshot().FarLine; m == nil || m.Asking != farAsksMax || m.AskWaiting != 1 || m.LongWaiting != 1 {
		t.Errorf("/metrics says %+v; want %d that ask, one that waits to ask and one long READ that waits", m, farAsksMax)
	}
	stopped := make(chan struct{})
	go func() { h.StopHandler(); close(stopped) }()
	defer func() { <-stopped }()
	for range 2 {
		select {
		case err := <-answers:
			if !errors.Is(err, errFUSETimeout) {
				t.Errorf("a READ that waited: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("a READ still waits")
		}
	}
}

// Offline nothing goes to the far server: no READ waits for a place for its question, and a
// turn that comes then fetches nothing.
func TestOfflineNothingWaitsForTheFarServer(t *testing.T) {
	h, e := farFixture(t, farWidthStart+1, false)
	letGo := waitingFar(t, h, e, 0)
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(false) })
	if (&cachedFile{name: "a.pek", handler: h, reads: h.reads}).farRoute(0, 4096) {
		t.Error("offline a READ takes the way to the far server")
	}
	letGo()
	farWaitFor(t, "the turn has been", func() bool {
		_, running, waiting, _ := h.farLine.state()
		return running+waiting == 0
	})
	if got := e.reads(1000); got != 0 {
		t.Errorf("the file was read %d times at the far server while offline", got)
	}
}

// The file changes after its READ came and before the READ is told to come again. The turn
// may hold old bytes: the READ that comes again must not get them.
func TestAChangeWhileAFarReadWaitsIsSeen(t *testing.T) {
	h, e := farFixture(t, 1, false)
	farSilence = 200 * time.Millisecond
	letGo := e.holdReads()
	defer letGo()
	done := make(chan farAnswer, 1)
	go func() { done <- farRead(t, h, 0) }()
	farWaitFor(t, "the read is under way", func() bool { return e.inRead.Load() == 1 })
	pendingFUSEReadResults.forgetIno(1000) // what every change of a file does
	if a := <-done; !errors.Is(a.err, errFUSETimeout) {
		t.Fatalf("the READ: %v", a.err)
	}
	if n := pendingFUSEReadResults.len(); n != 0 {
		t.Fatalf("%d reads from before the change wait for the READ that comes again", n)
	}
}

// A READ joins only the read of the same version of the file.
func TestAFarReadJoinsOnlyTheSameVersion(t *testing.T) {
	h, _ := farFixture(t, 1, false)
	opened, err := (&juiceFS{handler: h}).OpenFile(farName(0), os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	f := opened.(*cachedFile)
	key := func(change func(f *cachedFile, i *snapshotFileInfo)) pendingReadKey {
		info := *f.cachedInfo
		g := &cachedFile{name: f.name, inode: f.inode, cacheIdentity: f.cacheIdentity, cachedInfo: &info}
		change(g, &info)
		return g.farKey(0, 4096).id()
	}
	same := key(func(*cachedFile, *snapshotFileInfo) {})
	if same != f.farKey(0, 4096).id() {
		t.Fatal("two READs of the same file have two names")
	}
	for name, change := range map[string]func(f *cachedFile, i *snapshotFileInfo){
		"size":    func(_ *cachedFile, i *snapshotFileInfo) { i.size++ },
		"date":    func(_ *cachedFile, i *snapshotFileInfo) { i.mtime = i.mtime.Add(1) },
		"version": func(f *cachedFile, _ *snapshotFileInfo) { f.cacheIdentity.Version.Revision++ },
		"number":  func(f *cachedFile, _ *snapshotFileInfo) { f.inode++ },
	} {
		if key(change) == same {
			t.Errorf("a READ of a file with another %s joins the read of the old one", name)
		}
	}
}

// The wait in the line says nothing about the link: a READ that was told to come again
// before its turn began does not make the link look slow.
func TestTheWaitInTheLineIsNoSlowLink(t *testing.T) {
	h, e := farFixture(t, 1, false)
	farSilence = 60 * time.Millisecond
	old := demandJukeboxAt.Swap(0)
	defer demandJukeboxAt.Store(old)
	turns := make([]*farTurn, farWidthStart)
	for i := range turns {
		turns[i] = mustEnter(t, h.farLine, nil, 1)
	}
	if a := farRead(t, h, 0); !errors.Is(a.err, errFUSETimeout) || demandJukeboxAt.Load() != 0 {
		t.Fatalf("a READ that waited: %v; the link looks slow: %v", a.err, demandJukeboxAt.Load() != 0)
	}
	for _, turn := range turns {
		turn.end(0, nil)
	}
	farWaitFor(t, "the turn", func() bool { return e.reads(1000) == 1 })
	// The time of the read is without the wait, too.
	farSilence = 5 * time.Second
	h2, _ := farFixture(t, 1, false)
	for i := range turns {
		turns[i] = mustEnter(t, h2.farLine, nil, 1)
	}
	time.AfterFunc(200*time.Millisecond, func() {
		for _, turn := range turns {
			turn.end(0, nil)
		}
	})
	opened, err := (&juiceFS{handler: h2}).OpenFile(farName(0), os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	start := time.Now()
	if n, took, _ := opened.(*cachedFile).farRead(make([]byte, farFileSize), 0, true); n != farFileSize || took > 100*time.Millisecond || time.Since(start) < 200*time.Millisecond {
		t.Fatalf("%d bytes; the read took %v of %v", n, took, time.Since(start))
	}
}

// --- the line itself, with a clock that the test moves

// All 64 reads of a line hang: the link was cut. After farHoldSmall eight others begin, and
// no more until one of them comes back. Then the link works, and the line is wide again.
func TestFarLineAfterAllItsReadsHang(t *testing.T) {
	l, c := testLine(64)
	l.width, l.best, l.bestAt = 64, 400*time.Millisecond, c.at
	var hang, next []*farTurn
	for range 64 {
		hang = append(hang, mustEnter(t, l, nil, 1))
	}
	for range 100 {
		next = append(next, mustEnter(t, l, nil, 1))
	}
	under := func() (n int) {
		for _, turn := range next {
			if began(turn) && !turn.ended {
				n++
			}
		}
		return n
	}
	c.at = c.at.Add(farHoldSmall)
	for _, turn := range hang {
		turn.back(0)
	}
	if under() != farBlindMax || l.overdueNow() != 64 {
		t.Fatalf("%d began beside %d that hang, want %d", under(), l.overdueNow(), farBlindMax)
	}
	// One that had its bytes on this machine is no sign of the link: the next one begins.
	next[0].end(0, nil)
	if under() != farBlindMax {
		t.Fatalf("%d under way, want %d", under(), farBlindMax)
	}
	// These hang too: nothing more begins.
	for _, turn := range next[1 : farBlindMax+1] {
		turn.back(0)
	}
	if under() != farBlindMax || l.running != 0 {
		t.Fatalf("%d under way and %d with a place, want %d and 0", under(), l.running, farBlindMax)
	}
	// Two of the 72 end late: two begin. One of these is in time: the link works.
	hang[0].end(20*time.Second, nil)
	hang[1].end(20*time.Second, nil)
	if l.running != 2 {
		t.Fatalf("%d with a place after two ended, want 2", l.running)
	}
	next[farBlindMax+1].end(400*time.Millisecond, nil)
	if want := l.max() + farOverdueRoom - l.overdue; l.running != want || want < 2 {
		t.Fatalf("%d with a place beside %d overdue, want %d", l.running, l.overdue, want)
	}
	for _, turn := range hang[2:] {
		turn.end(60*time.Second, nil)
	}
	if l.running != 64 {
		t.Fatalf("%d with a place after the ones that hung ended, want 64", l.running)
	}
	for _, turn := range next {
		turn.end(0, nil)
	}
	if l.running != 0 || l.overdue != 0 || l.blind != 0 {
		t.Fatalf("after all: %d with a place, %d overdue, %d blind", l.running, l.overdue, l.blind)
	}
}

// A link so slow that every read is overdue does not get more and more of them.
func TestFarLineOnALinkWhereEveryReadIsOverdue(t *testing.T) {
	l, _ := testLine(64)
	l.width = farWidthMin
	var all []*farTurn
	for range 300 {
		all = append(all, mustEnter(t, l, nil, 1))
	}
	most := 0
	for range 40 {
		for _, turn := range all {
			if began(turn) && !turn.late {
				turn.back(0) // each is overdue as soon as it began
			}
		}
		most = max(most, l.running+l.overdue)
	}
	if most > farWidthMin+farBlindMax {
		t.Fatalf("%d reads under way at once on a line of %d", most, farWidthMin)
	}
}

// The line learns from a read when its place goes back, once, and with macFUSE an overdue
// read counts among the 8: its slot in the gate is taken.
func TestFarLineLearnsFromAnOverdueReadOnce(t *testing.T) {
	l, _ := testLine(64)
	turn := mustEnter(t, l, nil, 1)
	turn.back(5 * time.Second)
	turn.back(6 * time.Second)
	turn.end(20*time.Second, nil)
	turn.end(21*time.Second, nil)
	if !slices.Equal(l.turns, []time.Duration{5 * time.Second}) || l.running != 0 || l.overdue != 0 {
		t.Fatalf("learned %v, %d with a place, %d overdue", l.turns, l.running, l.overdue)
	}
	withFUSE, _ := testLine(farWidthMaxFUSE)
	var turns []*farTurn
	for range farWidthMaxFUSE + 3 {
		turns = append(turns, mustEnter(t, withFUSE, nil, 1))
	}
	turns[0].back(0)
	if began(turns[farWidthMaxFUSE]) {
		t.Fatal("with macFUSE a ninth file began beside 8 under way")
	}
	turns[0].end(0, nil)
	if !began(turns[farWidthMaxFUSE]) {
		t.Fatal("the next file did not begin when the overdue one ended")
	}
}

// Some reads hang and the link works. Beside them eight begin; one that had its bytes on this
// machine is no sign of the link, and one trip that ends in time is: eight more begin for
// each, until the line has its whole width beside those that hang.
func TestFarLineBesideAFewReadsThatHang(t *testing.T) {
	l, _ := testLine(64)
	const hang = 20
	l.width = hang
	var turns, next []*farTurn
	for range hang {
		turns = append(turns, mustEnter(t, l, nil, 1))
	}
	for range 100 {
		next = append(next, mustEnter(t, l, nil, 1))
	}
	l.width = 64
	for _, turn := range turns {
		turn.back(0)
	}
	if l.running != farBlindMax {
		t.Fatalf("%d began beside %d that hang, want %d", l.running, hang, farBlindMax)
	}
	next[0].end(0, nil)
	if l.running != farBlindMax {
		t.Fatalf("%d with a place after one from this machine, want %d", l.running, farBlindMax)
	}
	next[1].end(400*time.Millisecond, nil)
	if want := farBlindMax - 1 + farBlindMax; l.running != want {
		t.Fatalf("%d with a place after one in time, want %d", l.running, want)
	}
	for _, turn := range next[2:10] {
		turn.end(400*time.Millisecond, nil)
	}
	if want := 64 + farOverdueRoom - hang; l.running != want {
		t.Fatalf("%d with a place after nine in time, want %d", l.running, want)
	}
}

// Four long reads go on without a place already. The fifth keeps its place until one of
// them ends, and gives it back then.
func TestALongPlaceGoesBackWhenThereIsRoom(t *testing.T) {
	farLongOverdue.Add(farLongOverdueMax)
	place := &bulkPlace{q: newReadQoS(1, 1, func() netprofile.LinkClass { return netprofile.ClassSlow })}
	place.q.bulk <- struct{}{}
	ended := farHold(place, time.Millisecond, false)
	time.Sleep(50 * time.Millisecond)
	if len(place.q.bulk) != 1 {
		t.Fatal("a fifth long read goes on without a place")
	}
	farLongOverdue.Add(-farLongOverdueMax)
	farWaitFor(t, "the place goes back", func() bool { return len(place.q.bulk) == 0 })
	ended()
	place.end(0, nil)
	if farLongOverdue.Load() != 0 {
		t.Fatalf("%d long reads are counted as overdue after all", farLongOverdue.Load())
	}
}
