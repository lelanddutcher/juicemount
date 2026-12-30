package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

// farEngine stands in for an engine behind a far link. Every file has its own
// bytes; opens and reads are counted, and a test can hold the reads.
type farEngine struct {
	*poolMockEngine
	hold     atomic.Pointer[chan struct{}] // reads wait until it is closed
	fast     atomic.Uint64                 // the inode whose reads are not held
	inRead   atomic.Int64
	most     atomic.Int64 // opens and reads under way at the same moment
	under    atomic.Int64
	readOf   sync.Map // inode -> *atomic.Int64
	openTook time.Duration
	readTook time.Duration
}

type farHandle struct {
	poolMockHandle
	e *farEngine
}

func farBytes(ino uint64, n int) []byte {
	return bytes.Repeat([]byte{byte(ino), byte(ino >> 8), 0x33}, n/3+1)[:n]
}

const farFileSize = 40_000

func (h *farHandle) ReadAt(_ context.Context, p []byte, off int64) (int, error) {
	e := h.e
	e.enter()
	defer e.under.Add(-1)
	count, _ := e.readOf.LoadOrStore(h.ino, new(atomic.Int64))
	count.(*atomic.Int64).Add(1)
	e.inRead.Add(1)
	defer e.inRead.Add(-1)
	if hold := e.hold.Load(); hold != nil && e.fast.Load() != h.ino {
		<-*hold
	}
	time.Sleep(e.readTook)
	data := farBytes(h.ino, farFileSize)
	if off >= int64(len(data)) {
		return 0, io.EOF
	}
	n := copy(p, data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (h *farHandle) Stat(context.Context) (EngineAttr, error) {
	return EngineAttr{Ino: h.ino, Size: farFileSize, Mode: 0o644, Mtime: time.Unix(1_700_000_000, 0)}, nil
}

func (e *farEngine) enter() {
	if now := e.under.Add(1); now > e.most.Load() {
		e.most.Store(now)
	}
}

func (e *farEngine) reads(ino uint64) int64 {
	if c, ok := e.readOf.Load(ino); ok {
		return c.(*atomic.Int64).Load()
	}
	return 0
}

// holdReads makes every read wait; the returned func lets them go.
func (e *farEngine) holdReads() (letGo func()) {
	hold := make(chan struct{})
	e.hold.Store(&hold)
	var once sync.Once
	return func() { once.Do(func() { e.hold.Store(nil); close(hold) }) }
}

// farFixture is a handler over a farEngine on a far link, with n files.
func farFixture(t *testing.T, n int, usesFUSE bool) (*JuiceMountHandler, *farEngine) {
	t.Helper()
	slow := netprofile.ClassSlow
	netprofile.Default().ForceClass(&slow)
	t.Cleanup(func() { netprofile.Default().ForceClass(nil) })
	e := &farEngine{poolMockEngine: newPoolMockEngine()}
	e.caps.UsesFUSE = usesFUSE
	e.openFn = func(_ context.Context, ref NodeRef, _ int) (ReadHandle, EngineAttr, error) {
		e.enter()
		defer e.under.Add(-1)
		time.Sleep(e.openTook)
		return &farHandle{poolMockHandle{ino: ref.Ino}, e}, EngineAttr{Ino: ref.Ino, Size: farFileSize}, nil
	}
	h, store := engineHandler(t, e, t.TempDir())
	// With a reader of the block cache (as the app has one) a file is opened by
	// its first read, not before it. The reader knows no volume: every read
	// misses and goes to the engine.
	reader := cache.NewReader(t.TempDir(), 4096, nil)
	t.Cleanup(reader.Stop)
	h.SetCacheReader(reader)
	for i := range n {
		if err := store.Insert(metadata.MakeEntry(farName(i), false, farFileSize, time.Unix(1_700_000_000, 0), uint64(1000+i))); err != nil {
			t.Fatal(err)
		}
	}
	// No open ahead of the turn, unless a test turns it on: the tests count
	// the opens of the turns.
	oldSilence, oldAhead := farSilence, openOverlapOff
	openOverlapOff = true
	t.Cleanup(func() {
		farSilence, openOverlapOff = oldSilence, oldAhead
		pendingFUSEReadResults.forgetAll()
	})
	return h, e
}

func farName(i int) string { return fmt.Sprintf("peaks/f%03d.pek", i) }

type farAnswer struct {
	n     int
	err   error
	left  bool // the READ gave its place back
	bytes []byte
}

// farReadAt is one READ of n bytes at off, as the NFS server makes it.
func farReadAt(t *testing.T, h *JuiceMountHandler, name string, off int64, n int) farAnswer {
	t.Helper()
	opened, err := (&juiceFS{handler: h}).OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		return farAnswer{err: err}
	}
	defer opened.Close()
	var a farAnswer
	opened.(*cachedFile).GiveReadPlace(func() { a.left = true })
	a.bytes = make([]byte, n)
	a.n, a.err = opened.(*cachedFile).ReadAt(a.bytes, off)
	return a
}

func farRead(t *testing.T, h *JuiceMountHandler, i int) farAnswer {
	return farReadAt(t, h, farName(i), 0, farFileSize)
}

func (a farAnswer) good(i int) bool {
	return (a.err == nil || errors.Is(a.err, io.EOF)) && a.n == farFileSize && bytes.Equal(a.bytes, farBytes(uint64(1000+i), farFileSize))
}

func farWaitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("after 5 s: %s", what)
		}
	}
}

// Thirty small files are asked for at the same moment on a far link. Eight are
// at the server at once, the open of each file is inside its turn, every READ
// gives its place in the NFS server back, and all get their bytes.
func TestFarReadsWaitInTheLineWithoutAPlace(t *testing.T) {
	for _, usesFUSE := range []bool{false, true} {
		t.Run(fmt.Sprintf("macFUSE %v", usesFUSE), func(t *testing.T) {
			const n = 30
			h, e := farFixture(t, n, usesFUSE)
			letGo := e.holdReads()
			answers := make([]farAnswer, n)
			var wg sync.WaitGroup
			for i := range n {
				wg.Add(1)
				go func() { defer wg.Done(); answers[i] = farRead(t, h, i) }()
			}
			farWaitFor(t, "8 READs at the server and 22 in the line", func() bool {
				_, running, waiting, _ := h.farLine.state()
				return running == farWidthStart && waiting == n-farWidthStart && e.inRead.Load() == farWidthStart
			})
			if opens := e.opens.Load(); opens != farWidthStart {
				t.Errorf("%d files were opened at the server, want %d: the open is a part of the turn", opens, farWidthStart)
			}
			letGo()
			wg.Wait()
			for i, a := range answers {
				if !a.good(i) {
					t.Fatalf("file %d: %d bytes, %v", i, a.n, a.err)
				}
				if !a.left {
					t.Errorf("READ %d kept its place in the NFS server while it waited", i)
				}
			}
			if most := e.most.Load(); most > farWidthStart {
				t.Errorf("%d opens and reads at the server at once, want at most %d", most, farWidthStart)
			}
			if _, running, waiting, _ := h.farLine.state(); running != 0 || waiting != 0 {
				t.Errorf("after all: %d under way, %d in the line", running, waiting)
			}
		})
	}
}

// The reader of this fixture has no list of blocks, as the app has none when the server does
// not answer that question in time. The line learns nothing from such reads, and a
// measurement must not wait for them.
func TestReadsWithoutABlockListEndTheMeasurement(t *testing.T) {
	const files = 24
	h, e := farFixture(t, files, false)
	e.readTook = 20 * time.Millisecond
	l := h.farLine
	l.mu.Lock()
	l.best, l.bestAt = 10*time.Millisecond, l.now()
	l.probing, l.after, l.width = true, farWidthStart, farProbeWidth // as learn leaves it
	l.probeSince = l.now().Add(50*time.Millisecond - farProbeMost)
	l.mu.Unlock()
	var wg sync.WaitGroup
	for i := range files {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if a := farRead(t, h, i); !a.good(i) {
				t.Errorf("file %d: %d bytes, %v", i, a.n, a.err)
			}
		}()
	}
	wg.Wait()
	if width, _, _, _ := l.state(); l.probing || width != farWidthStart || e.most.Load() < farWidthMin {
		t.Errorf("still measuring: %v, width %d, at most %d files at the server at once", l.probing, width, e.most.Load())
	}
}

// On a near link nothing changes: no line, and the READ keeps its place.
func TestNearReadsDoNotUseTheLine(t *testing.T) {
	h, _ := farFixture(t, 1, false)
	fast := netprofile.ClassFast
	netprofile.Default().ForceClass(&fast)
	a := farRead(t, h, 0)
	if !a.good(0) || a.left {
		t.Fatalf("a read on a near link: good %v, gave its place back %v", a.good(0), a.left)
	}
	if _, _, _, best := h.farLine.state(); best != 0 || h.farLine.lastEnd != (time.Time{}) {
		t.Fatal("the read went through the line")
	}
}

// The small files of metadata ("._name", .DS_Store) keep their route: their
// bytes also go into a cache that needs the open file.
func TestMetadataFilesKeepTheirRoute(t *testing.T) {
	h, _ := farFixture(t, 1, false)
	for name, far := range map[string]bool{"peaks/f000.pek": true, "peaks/._f000.pek": false, "peaks/.DS_Store": false} {
		f := &cachedFile{name: name, handler: h, reads: h.reads}
		if got := f.farRoute(0, 4096); got != far {
			t.Errorf("%s: far route %v, want %v", name, got, far)
		}
	}
	t.Setenv("JM_READ_QOS", "0")
	if (&cachedFile{name: "a.pek", handler: h, reads: h.reads}).farRoute(0, 4096) != (defaultReadQoS.active()) {
		t.Error("the line is on although the lanes are off")
	}
}

// A READ that waits longer than farSilence is told to come again. Its turn
// stays: the READ that comes again waits for the same turn, the file is read
// once, and the bytes answer it.
func TestAFarReadThatComesAgainKeepsItsTurn(t *testing.T) {
	const late = farWidthStart // the ninth file: it waits
	h, e := farFixture(t, late+1, false)
	farSilence = 100 * time.Millisecond
	letGo := e.holdReads()
	var wg sync.WaitGroup
	first := make([]farAnswer, late)
	for i := range late {
		wg.Add(1)
		go func() { defer wg.Done(); first[i] = farRead(t, h, i) }()
	}
	farWaitFor(t, "8 READs at the server", func() bool { return e.inRead.Load() == late })

	began := time.Now()
	a := farRead(t, h, late)
	if !errors.Is(a.err, errFUSETimeout) || time.Since(began) < farSilence || time.Since(began) > 5*farSilence {
		t.Fatalf("the ninth READ: %v after %v, want to be told to come again after %v", a.err, time.Since(began), farSilence)
	}
	if !a.left {
		t.Error("the ninth READ kept its place while it waited")
	}
	time.Sleep(20 * time.Millisecond) // a turn that is given up leaves the line in this time
	if _, _, waiting, _ := h.farLine.state(); waiting != 1 {
		t.Fatalf("%d in the line, want the turn of the ninth READ", waiting)
	}
	// It comes again, and waits for the same turn.
	if a = farRead(t, h, late); !errors.Is(a.err, errFUSETimeout) {
		t.Fatalf("the READ that came again: %v, want to be told to come again once more", a.err)
	}
	if _, _, waiting, _ := h.farLine.state(); waiting != 1 {
		t.Fatalf("%d in the line: the READ that came again took a second turn", waiting)
	}
	if e.reads(1000+late) != 0 {
		t.Fatal("the ninth file was read before its turn")
	}
	// The third time it is there when the turn comes.
	farSilence = 5 * time.Second
	done := make(chan farAnswer, 1)
	go func() { done <- farRead(t, h, late) }()
	time.Sleep(20 * time.Millisecond)
	letGo()
	wg.Wait()
	if a = <-done; !a.good(late) {
		t.Fatalf("the READ that came again: %d bytes, %v", a.n, a.err)
	}
	if got := e.reads(1000 + late); got != 1 {
		t.Fatalf("the ninth file was read %d times at the server, want once", got)
	}
	for i, a := range first {
		if !errors.Is(a.err, errFUSETimeout) && !a.good(i) {
			t.Fatalf("file %d: %d bytes, %v", i, a.n, a.err)
		}
	}
}

// The turn of a READ that was told to come again has been, and nobody waited
// for the bytes. The READ that comes again does not wait in the line a second
// time, however long the line is.
func TestAFarReadWhoseTurnHasBeenDoesNotWaitAgain(t *testing.T) {
	const late = farWidthStart
	h, e := farFixture(t, late+1+farWidthMaxDirect+3, false)
	farSilence = 100 * time.Millisecond
	letGo := e.holdReads()
	var wg sync.WaitGroup
	for i := range late {
		wg.Add(1)
		go func() { defer wg.Done(); farRead(t, h, i) }()
	}
	farWaitFor(t, "8 READs at the server", func() bool { return e.inRead.Load() == late })
	if a := farRead(t, h, late); !errors.Is(a.err, errFUSETimeout) {
		t.Fatalf("the ninth READ: %v", a.err)
	}
	letGo()
	wg.Wait()
	farWaitFor(t, "the turn of the ninth READ", func() bool {
		_, running, waiting, _ := h.farLine.state()
		return e.reads(1000+late) == 1 && running == 0 && waiting == 0
	})
	// The line is full again, with READs that are held.
	letGo = e.holdReads()
	width, _, _, _ := h.farLine.state()
	for i := range width + 3 {
		wg.Add(1)
		go func() { defer wg.Done(); farRead(t, h, late+1+i) }()
	}
	farWaitFor(t, "a full line", func() bool {
		_, running, waiting, _ := h.farLine.state()
		return running == width && waiting == 3 && int(e.inRead.Load()) == width
	})
	// The engine has the bytes of the ninth file on this machine: that read
	// is not held.
	e.fast.Store(1000 + late)
	farSilence = 5 * time.Second
	began := time.Now()
	if a := farRead(t, h, late); !a.good(late) || time.Since(began) > time.Second {
		t.Fatalf("the READ that came again: %d bytes, %v, after %v", a.n, a.err, time.Since(began))
	}
	letGo()
	wg.Wait()
}

// A READ that nobody can join (the join is off) leaves the line when it is told
// to come again: its bytes would answer nobody.
func TestAFarReadThatNobodyCanJoinLeavesTheLine(t *testing.T) {
	const late = farWidthStart
	t.Setenv("JM_FUSE_READ_JOIN", "0")
	h, e := farFixture(t, late+1, false)
	farSilence = 100 * time.Millisecond
	letGo := e.holdReads()
	var wg sync.WaitGroup
	for i := range late {
		wg.Add(1)
		go func() { defer wg.Done(); farRead(t, h, i) }()
	}
	farWaitFor(t, "8 READs at the server", func() bool { return e.inRead.Load() == late })
	if a := farRead(t, h, late); !errors.Is(a.err, errFUSETimeout) {
		t.Fatalf("the ninth READ: %v", a.err)
	}
	farWaitFor(t, "the ninth READ out of the line", func() bool {
		_, _, waiting, _ := h.farLine.state()
		return waiting == 0
	})
	letGo()
	wg.Wait()
	time.Sleep(20 * time.Millisecond)
	if e.reads(1000+late) != 0 {
		t.Fatal("the ninth file was read for nobody")
	}
}

// The gate for FUSE calls protects macFUSE. Without macFUSE a far read does not
// ask it. With macFUSE it does, and waits for a slot: it is not told to come
// again after a quarter of a second.
func TestFarReadAndTheGateForMacFUSE(t *testing.T) {
	if !fuseDataGateEnabled {
		t.Skip("the gate is off")
	}
	full := int64(fuseDataGateWidth())
	t.Run("without macFUSE", func(t *testing.T) {
		h, _ := farFixture(t, 1, false)
		farSilence = 200 * time.Millisecond // a read that asks the gate fails soon
		fuseDataInFlight.Add(full)
		defer fuseDataInFlight.Add(-full)
		if a := farRead(t, h, 0); !a.good(0) {
			t.Fatalf("with a full gate: %d bytes, %v", a.n, a.err)
		}
	})
	t.Run("with macFUSE", func(t *testing.T) {
		h, e := farFixture(t, 1, true)
		fuseDataInFlight.Add(full)
		freed := make(chan struct{})
		go func() {
			time.Sleep(2 * fuseDataGateWait)
			if e.inRead.Load() != 0 || e.reads(1000) != 0 {
				t.Error("the file was read through a full gate")
			}
			fuseDataInFlight.Add(-full)
			close(freed)
		}()
		began := time.Now()
		a := farRead(t, h, 0)
		<-freed
		if !a.good(0) || time.Since(began) < 2*fuseDataGateWait {
			t.Fatalf("with a gate that is full for %v: %d bytes, %v, after %v", 2*fuseDataGateWait, a.n, a.err, time.Since(began))
		}
	})
}

// A long read (not from the start of a file, or longer than 256 KiB) waits for
// one of the four bulk places, as before. It waits without a place in the NFS
// server, and at most 256 of them wait.
func TestLongFarReadsWaitForABulkPlaceWithoutAPlace(t *testing.T) {
	h, e := farFixture(t, 1, false)
	for range cap(defaultReadQoS.bulk) {
		defaultReadQoS.bulk <- struct{}{}
	}
	var once sync.Once
	free := func() { // the four that the test took, and no other
		once.Do(func() {
			for range cap(defaultReadQoS.bulk) {
				<-defaultReadQoS.bulk
			}
		})
	}
	defer free()
	done := make(chan farAnswer, 1)
	go func() { done <- farReadAt(t, h, farName(0), 4096, 1000) }()
	farWaitFor(t, "a long READ that waits", func() bool { return farLongWaiting.Load() == 1 })
	if e.opens.Load() != 0 {
		t.Fatal("the file was opened before the long READ had a bulk place")
	}
	farLongWaiting.Add(farLongWaitingMax - 1)
	if a := farReadAt(t, h, farName(0), 8192, 1000); !errors.Is(a.err, errFUSETimeout) {
		t.Fatalf("long READ %d that waits: %v, want to be told to come again", farLongWaitingMax+1, a.err)
	}
	farLongWaiting.Add(1 - farLongWaitingMax)
	free()
	a := <-done
	if a.n != 1000 || a.err != nil || !bytes.Equal(a.bytes, farBytes(1000, farFileSize)[4096:5096]) || !a.left {
		t.Fatalf("the long READ: %d bytes, %v, gave its place back %v", a.n, a.err, a.left)
	}
	if farLongWaiting.Load() != 0 || len(defaultReadQoS.bulk) != 0 {
		t.Fatalf("%d long READs wait and %d bulk places are taken after the read", farLongWaiting.Load(), len(defaultReadQoS.bulk))
	}
	if _, running, waiting, _ := h.farLine.state(); running+waiting != 0 || h.farLine.lastEnd != (time.Time{}) {
		t.Fatal("a long read went through the line of the small ones")
	}
}

// A full line: the READ is told to come again at once.
func TestAFullFarLineTellsTheReadToComeAgain(t *testing.T) {
	h, e := farFixture(t, farWidthStart+1, false)
	letGo := e.holdReads()
	var wg sync.WaitGroup
	for i := range farWidthStart {
		wg.Add(1)
		go func() { defer wg.Done(); farRead(t, h, i) }()
	}
	farWaitFor(t, "8 READs at the server", func() bool { return e.inRead.Load() == farWidthStart })
	h.farLine.mu.Lock()
	h.farLine.bytes = farWaitingBytes
	h.farLine.mu.Unlock()
	began := time.Now()
	if a := farRead(t, h, farWidthStart); !errors.Is(a.err, errFUSETimeout) || time.Since(began) > time.Second {
		t.Fatalf("a READ at a full line: %v after %v", a.err, time.Since(began))
	}
	h.farLine.mu.Lock()
	h.farLine.bytes = 0
	h.farLine.mu.Unlock()
	letGo()
	wg.Wait()
}

// The open of a file may begin ahead of the turn of its READ, while the app
// asks for the lists of blocks: that saves one file a trip. Only a few such
// opens are under way (farOpensAheadMax); hundreds at once took every place
// of the helper.
func TestOnlyAFewOpensBeginAheadOfTheTurn(t *testing.T) {
	const n = 60
	h, e := farFixture(t, n, false)
	openOverlapOff = false
	hold := make(chan struct{})
	var held atomic.Int64
	open := e.openFn
	e.openFn = func(ctx context.Context, ref NodeRef, seq int) (ReadHandle, EngineAttr, error) {
		held.Add(1)
		<-hold
		return open(ctx, ref, seq)
	}
	var wg sync.WaitGroup
	answers := make([]farAnswer, n)
	for i := range n {
		wg.Add(1)
		go func() { defer wg.Done(); answers[i] = farRead(t, h, i) }()
	}
	// Those ahead, and the 8 turns that open their own file (a turn joins the open
	// ahead of its file when there is one).
	farWaitFor(t, "the opens ahead and the turns", func() bool {
		_, running, waiting, _ := h.farLine.state()
		return running == farWidthStart && waiting == n-farWidthStart && farOpensAhead.Load() == farOpensAheadMax
	})
	time.Sleep(20 * time.Millisecond)
	if got := held.Load(); got > farOpensAheadMax+farWidthStart {
		t.Errorf("%d opens at the server at once, want at most %d ahead and %d in their turns", got, farOpensAheadMax, farWidthStart)
	}
	close(hold)
	wg.Wait()
	for i, a := range answers {
		if !a.good(i) {
			t.Fatalf("file %d: %d bytes, %v", i, a.n, a.err)
		}
	}
	if farOpensAhead.Load() != 0 {
		t.Errorf("%d opens ahead are counted after all ended", farOpensAhead.Load())
	}
}

// The line learns from a read only when the block is known not to be on this
// machine. A read of bytes that the engine has here says nothing about the
// link, also when it takes some milliseconds on a busy machine.
func TestBytesOnThisMachineTeachTheLineNothing(t *testing.T) {
	h, e := farFixture(t, 2*farWidthMin, false)
	e.readTook = 3 * coldSubreadDur
	read := func(i int, notHere bool) {
		t.Helper()
		opened, err := (&juiceFS{handler: h}).OpenFile(farName(i), os.O_RDONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer opened.Close()
		buf := make([]byte, farFileSize)
		if n, _, err := opened.(*cachedFile).farRead(buf, 0, notHere); n != farFileSize || (err != nil && !errors.Is(err, io.EOF)) {
			t.Fatalf("read: %d bytes, %v", n, err)
		}
	}
	// The line looks at what it learned after farWidthMin trips.
	for i := range farWidthMin {
		read(i, false)
	}
	if _, _, _, best := h.farLine.state(); best != 0 {
		t.Fatalf("reads of bytes on this machine taught the line %v", best)
	}
	for i := range farWidthMin {
		read(farWidthMin+i, true)
	}
	if _, _, _, best := h.farLine.state(); best < e.readTook || best > 50*e.readTook {
		t.Fatalf("trips of %v taught the line %v", e.readTook, best)
	}
}

// The upper limit of the line is that of the engine: 64 without macFUSE, 8
// with it. And the list of reads that were told to come again has room for
// every READ of the line.
func TestTheLimitsOfTheFarLine(t *testing.T) {
	direct, _ := farFixture(t, 0, false)
	withFUSE, _ := farFixture(t, 0, true)
	if got := direct.farLineWidth(); got != 64 {
		t.Errorf("without macFUSE the line may get %d wide, want 64", got)
	}
	if got := withFUSE.farLineWidth(); got != 8 {
		t.Errorf("with macFUSE the line may get %d wide, want 8", got)
	}
	slow := netprofile.ClassSlow
	netprofile.Default().ForceClass(&slow)
	if gate := int(effectiveFUSEDataWidth()); farWidthMaxFUSE > gate {
		t.Errorf("with macFUSE the line may get %d wide, and the gate lets %d through", farWidthMaxFUSE, gate)
	}
	if pendingFUSEReadResults.max < farWaitingMax+farLongWaitingMax {
		t.Errorf("%d reads can wait for the READ that comes again; the lines hold %d", pendingFUSEReadResults.max, farWaitingMax+farLongWaitingMax)
	}
	if farWidthMaxDirect+farOpensAheadMax+farAsksMax+cap(defaultReadQoS.bulk) > 96 {
		t.Errorf("the line, the opens ahead, the questions for a size and the long reads are more than the 96 places of the helper")
	}
}

// sizeQuestions asks for the true size of n files at the same moment, as the
// READs of n small files do. The opens wait until letGo. under and most count
// the opens, left the READs that gave their place back.
func sizeQuestions(t *testing.T, h *JuiceMountHandler, e *farEngine, n int) (under, most, left *atomic.Int64, letGo func(), answers func() []error) {
	t.Helper()
	under, most, left = new(atomic.Int64), new(atomic.Int64), new(atomic.Int64)
	gate := make(chan struct{})
	open := e.openFn
	e.openFn = func(ctx context.Context, ref NodeRef, flags int) (ReadHandle, EngineAttr, error) {
		if now := under.Add(1); now > most.Load() {
			most.Store(now)
		}
		defer under.Add(-1)
		<-gate
		return open(ctx, ref, flags)
	}
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			opened, err := (&juiceFS{handler: h}).OpenFile(farName(i), os.O_RDONLY, 0)
			if err != nil {
				errs[i] = err
				return
			}
			defer opened.Close()
			f := opened.(*cachedFile)
			var once sync.Once
			f.GiveReadPlace(func() { once.Do(func() { left.Add(1) }) })
			_, errs[i] = f.AuthoritativeSize()
		}()
	}
	var once sync.Once
	letGo = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(letGo)
	return under, most, left, letGo, func() []error { wg.Wait(); return errs }
}

// Every READ of a small file asks the far server for the true size of the file
// before it reads: an open and a stat, one trip. The READ gives its place in
// the NFS server back before that trip, and at most farAsksMax ask at once.
func TestTheSizeQuestionOfAFarReadHoldsNoPlace(t *testing.T) {
	const n = 3 * farAsksMax
	h, e := farFixture(t, n, false)
	under, most, left, letGo, answers := sizeQuestions(t, h, e, n)
	farWaitFor(t, "every READ gave its place back while the first opens were under way", func() bool {
		return left.Load() == n && under.Load() == farAsksMax
	})
	time.Sleep(20 * time.Millisecond)
	if got := under.Load(); got != farAsksMax {
		t.Fatalf("%d opens are under way, want %d", got, farAsksMax)
	}
	letGo()
	for i, err := range answers() {
		if err != nil {
			t.Fatalf("file %d: %v", i, err)
		}
	}
	if got := most.Load(); got != farAsksMax {
		t.Fatalf("at most %d opens were under way at once, want %d", got, farAsksMax)
	}
	if len(farAsks) != 0 || farAsking.Load() != 0 {
		t.Fatalf("after the questions %d are counted as under way and %d as waiting", len(farAsks), farAsking.Load())
	}
}

// The question for the size is a small trip to the far server. The line
// learns from it what such a trip costs: it leaves room for them (far_line.go).
func TestTheSizeQuestionTellsTheLineWhatASmallTripCosts(t *testing.T) {
	h, e := farFixture(t, farWidthMin, false)
	e.openTook = 30 * time.Millisecond
	h.farLine.mu.Lock()
	h.farLine.best = 40 * time.Millisecond // the line knows what the bytes of a file cost
	h.farLine.mu.Unlock()
	for i := range farWidthMin {
		opened, err := (&juiceFS{handler: h}).OpenFile(farName(i), os.O_RDONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := opened.(*cachedFile).AuthoritativeSize(); err != nil {
			t.Fatal(err)
		}
		opened.Close()
	}
	h.farLine.mu.Lock()
	got := slices.Clone(h.farLine.asks)
	h.farLine.mu.Unlock()
	if len(got) != farWidthMin || slices.Min(got) < e.openTook || slices.Max(got) > 50*e.openTook {
		t.Fatalf("%d questions of %v: the line has %v", farWidthMin, e.openTook, got)
	}
}

// A READ that waits for its question longer than farSilence is told to come
// again. It was not silent for longer.
func TestASizeQuestionThatWaitsTooLongComesAgain(t *testing.T) {
	const n = farAsksMax + 3
	h, e := farFixture(t, n, false)
	farSilence = 60 * time.Millisecond
	under, _, _, letGo, answers := sizeQuestions(t, h, e, n)
	farWaitFor(t, "the first opens are under way", func() bool { return under.Load() == farAsksMax })
	time.Sleep(4 * farSilence)
	letGo()
	late := 0
	for i, err := range answers() {
		switch {
		case errors.Is(err, errFUSETimeout):
			late++
		case err != nil:
			t.Fatalf("file %d: %v", i, err)
		}
	}
	if late != n-farAsksMax {
		t.Fatalf("%d READs were told to come again, want %d", late, n-farAsksMax)
	}
	if len(farAsks) != 0 || farAsking.Load() != 0 {
		t.Fatalf("after the questions %d are counted as under way and %d as waiting", len(farAsks), farAsking.Load())
	}
}

// The time that a READ may be silent runs from its first wait for the far
// server: the question for the size and the read have farSilence together, not
// each.
func TestTheSilenceOfAFarReadRunsFromItsFirstWait(t *testing.T) {
	h, e := farFixture(t, 1, false)
	farSilence = 400 * time.Millisecond
	defer e.holdReads()()
	opened, err := (&juiceFS{handler: h}).OpenFile(farName(0), os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	f := opened.(*cachedFile)
	if _, err := f.AuthoritativeSize(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond) // as if the question had taken that long
	start := time.Now()
	_, _, err = f.farRead(make([]byte, farFileSize), 0, true)
	if took := time.Since(start); !errors.Is(err, errFUSETimeout) || took > 250*time.Millisecond {
		t.Fatalf("the read after a question of 300 ms: %v after %v, want \"come again\" after about 100 ms", err, took)
	}
}

// On a near link the question keeps its place, and all ask at once, as before.
func TestTheSizeQuestionOnANearLinkKeepsItsPlace(t *testing.T) {
	const n = 2 * farAsksMax
	h, e := farFixture(t, n, false)
	fast := netprofile.ClassFast
	netprofile.Default().ForceClass(&fast)
	under, _, left, letGo, answers := sizeQuestions(t, h, e, n)
	farWaitFor(t, "all opens are under way at once", func() bool { return under.Load() == n })
	letGo()
	for i, err := range answers() {
		if err != nil {
			t.Fatalf("file %d: %v", i, err)
		}
	}
	if left.Load() != 0 {
		t.Fatalf("%d READs gave their place back on a near link", left.Load())
	}
}
