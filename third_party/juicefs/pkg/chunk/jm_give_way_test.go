package chunk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
)

// trickleStorage hands out the large blocks piece by piece, each piece when the
// test (or its clock) says so, and notes each GET of them.
type trickleStorage struct {
	object.ObjectStorage
	step time.Duration // the time of 64 KiB; 0: at once
	min  int           // objects of at least this many bytes are slow

	mu   sync.Mutex
	gets []trickleGet
	sent atomic.Int64 // bytes handed out
	open atomic.Int32 // large blocks on their way now
	held chan struct{}

	trip   time.Duration  // each GET waits this long for its first byte
	fast   atomic.Bool    // from now on every byte comes at once
	coming map[string]int // the large blocks on their way
	late   time.Duration  // after this long a GET of a large block sets what it knows about the answer
}

type trickleGet struct {
	key string
	off int64
}

func (s *trickleStorage) Get(key string, off, limit int64, getters ...object.AttrGetter) (io.ReadCloser, error) {
	in, err := s.ObjectStorage.Get(key, off, limit, getters...)
	time.Sleep(s.trip)
	if err != nil || parseObjOrigSize(key) < s.min {
		if s.held != nil {
			<-s.held // a small file waits for the server
		}
		return in, err
	}
	s.mu.Lock()
	s.gets = append(s.gets, trickleGet{key: key, off: off})
	if s.coming == nil {
		s.coming = map[string]int{}
	}
	s.coming[key]++
	s.mu.Unlock()
	s.open.Add(1)
	if s.late > 0 {
		time.Sleep(s.late) // and no channel: it would put the caller's reads in order with this
		var attrs object.ResponseAttrs
		for _, get := range getters {
			get(&attrs)
		}
		attrs.SetRequestID("a request").SetStorageClass("a class")
	}
	return &trickleBody{ReadCloser: in, s: s, key: key}, nil
}

func (s *trickleStorage) seen() []trickleGet {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]trickleGet(nil), s.gets...)
}

// only is the one large block that is on its way.
func (s *trickleStorage) only(t *testing.T) string {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.coming) != 1 {
		t.Fatalf("on their way: %v", s.coming)
	}
	for key := range s.coming {
		return key
	}
	return ""
}

type trickleBody struct {
	io.ReadCloser
	key  string
	s    *trickleStorage
	once sync.Once
}

func (b *trickleBody) Close() error {
	b.once.Do(func() {
		b.s.mu.Lock()
		if b.s.coming[b.key]--; b.s.coming[b.key] == 0 {
			delete(b.s.coming, b.key)
		}
		b.s.mu.Unlock()
		b.s.open.Add(-1)
	})
	return b.ReadCloser.Close()
}

func (b *trickleBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p[:min(len(p), jmGiveWayPiece)])
	if !b.s.fast.Load() {
		time.Sleep(b.s.step * time.Duration(n) / jmGiveWayPiece)
	}
	b.s.sent.Add(int64(n))
	return n, err
}

// giveWayStore has a slow file of n blocks (id 700) and a small one (id 701).
func giveWayStore(t *testing.T, blocks int, step time.Duration) (store *cachedStore, ss *trickleStorage, big, small []byte) {
	t.Helper()
	mem, _ := object.CreateStorage("mem", "", "", "", "")
	big = writeBlocks(t, mem, 700, blocks)
	w := NewCachedStore(mem, pinConf(t, 64), nil).NewWriter(701)
	small = bytes.Repeat([]byte("waveform"), 5000)
	if _, err := w.WriteAt(small, 0); err != nil {
		t.Fatal(err)
	}
	if err := w.Finish(len(small)); err != nil {
		t.Fatal(err)
	}
	ss = &trickleStorage{ObjectStorage: mem, step: step, min: 1 << 20}
	store = pinStoreFor(t, ss, 256)
	store.JMPinSetWorkers(1)
	t.Cleanup(func() { jmPinDownloads.setLimit(jmPinMaxDownloads) })
	return store, ss, big, small
}

// fillInBackground starts a fetch as one that was asked for on the near link (four
// workers): the width of JMPinSetWorkers holds all the same.
func fillInBackground(ctx context.Context, store *cachedStore, big []byte) chan error {
	done := make(chan error, 1)
	go func() { done <- store.JMPinFill(ctx, 1, whole(700, big), JMPinAttr{}, 4, nil) }()
	return done
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("never: " + what)
		}
	}
}

func finished(t *testing.T, done chan error, within time.Duration) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(within):
		t.Fatalf("the fetch did not end within %s", within)
	}
}

func pinnedRight(t *testing.T, store *cachedStore, big []byte) {
	t.Helper()
	known, _, missing, _, err := store.JMPinCheck(1)
	if err != nil || !known || missing != 0 {
		t.Fatalf("known %v, missing %d, %v", known, missing, err)
	}
	p := NewPage(make([]byte, len(big)))
	if n, err := store.NewReader(700, len(big)).ReadAt(context.Background(), p, 0); err != nil || n != len(big) || !bytes.Equal(p.Data, big) {
		t.Fatalf("the pinned file reads wrong: %d bytes, %v", n, err)
	}
}

// A small file is read whole, not as a range of a block. While it is under way
// the running download stops, keeps what it has, and goes on from there.
func TestJMGiveWayRunningDownloadStopsForASmallFile(t *testing.T) {
	store, ss, big, small := giveWayStore(t, 2, 20*time.Millisecond)
	ss.held = make(chan struct{})
	done := fillInBackground(context.Background(), store, big)
	eventually(t, "the fetch runs", func() bool { return ss.sent.Load() > 200<<10 })
	read := make(chan error, 1)
	go func() {
		p := NewPage(make([]byte, len(small)))
		n, err := store.NewReader(701, len(small)).ReadAt(context.Background(), p, 0)
		if err == nil && !bytes.Equal(p.Data[:n], small) {
			err = io.ErrUnexpectedEOF
		}
		read <- err
	}()
	time.Sleep(200 * time.Millisecond) // it stops at the end of a piece
	at := ss.sent.Load()
	time.Sleep(300 * time.Millisecond)
	if now := ss.sent.Load(); now > at+jmGiveWayPiece || now >= int64(len(big))/2 {
		t.Fatalf("the fetch went on beside the read: %d bytes, then %d", at, now)
	}
	close(ss.held)
	if err := <-read; err != nil {
		t.Fatal(err)
	}
	ended := time.Now()
	eventually(t, "the fetch goes on", func() bool { return ss.sent.Load() > at+jmGiveWayPiece })
	if gap := time.Since(ended); gap < 400*time.Millisecond {
		t.Fatalf("the fetch went on %s after the read, before the next read of the program can come", gap)
	}
	finished(t, done, 20*time.Second)
	gets := ss.seen()
	if len(gets) != 3 || gets[0].off != 0 || gets[1].off <= 0 || gets[1].key != gets[0].key || gets[2].off != 0 {
		t.Fatalf("want the block, its rest, and the second block: %+v", gets)
	}
	if sent := ss.sent.Load(); sent > int64(len(big))+2*jmGiveWayPiece {
		t.Fatalf("%d bytes came for %d", sent, len(big))
	}
	pinnedRight(t, store, big)
}

// A program that always reads cannot hold a fetch for ever.
func TestJMGiveWayFetchEndsBesideAProgramThatAlwaysReads(t *testing.T) {
	store, ss, big, _ := giveWayStore(t, 4, time.Millisecond) // 64 ms for a block
	store.giveWay.most, store.giveWay.patience = 600*time.Millisecond, 600*time.Millisecond
	defer store.giveWay.read("another block")()
	start := time.Now()
	done := fillInBackground(context.Background(), store, big)
	time.Sleep(200 * time.Millisecond)
	if gets := ss.seen(); len(gets) != 0 {
		t.Fatalf("the fetch asked the server for a block beside a read that was there first: %+v", gets)
	}
	finished(t, done, 10*time.Second)
	took := time.Since(start)
	if took < 600*time.Millisecond {
		t.Fatalf("the fetch gave no way: %s", took)
	}
	if took > 3*time.Second {
		t.Fatalf("the fetch took %s for its patience of 0.6 s and 0.3 s of downloads", took)
	}
	pinnedRight(t, store, big)
}

// Patience comes back while the fetch downloads, up to the most, and is spent
// once when several fetches stand aside together.
func TestJMGiveWayPatience(t *testing.T) {
	g := newJMGiveWay()
	now := time.Now()
	g.at, g.patience = now, 10*time.Second
	g.aside = 3
	g.settle(now.Add(4 * time.Second))
	if g.patience != 6*time.Second {
		t.Fatalf("three fetches aside for 4 s cost %s", 10*time.Second-g.patience)
	}
	g.aside, g.running = 0, 1
	g.settle(now.Add(9 * time.Second))
	if g.patience != 8500*time.Millisecond {
		t.Fatalf("5 s of downloading gave %s, want half of it", g.patience-6*time.Second)
	}
	g.settle(now.Add(time.Hour))
	if g.patience != jmGiveWayMost {
		t.Fatalf("patience %s, the most is %s", g.patience, jmGiveWayMost)
	}
	g.running = 0
	g.settle(now.Add(2 * time.Hour))
	if g.patience != jmGiveWayMost {
		t.Fatalf("patience changed with nothing under way: %s", g.patience)
	}
}

// Beside a program that always reads, a fetch that needs 65 s alone (100 MB at
// 13 Mbit/s, blocks of 2.6 s) takes at most twice as long.
func TestJMGiveWayAtMostTwiceAsLong(t *testing.T) {
	was := jmPinDownloads.limit
	jmPinDownloads.setLimit(1)
	defer jmPinDownloads.setLimit(was)
	const step, alone, block = 100 * time.Millisecond, 65 * time.Second, 2600 * time.Millisecond
	g := newJMGiveWay()
	g.reads = 1
	start := time.Now()
	now, came, inBlock := start, time.Duration(0), false
	for came < alone {
		g.settle(now)
		hold := g.hold("a block", now) > 0
		if inBlock { // as stop does
			hold = hold && g.patience >= jmGiveWayWorth
		}
		g.aside, g.running = 0, 0
		if hold {
			g.aside, inBlock = 1, false
		} else {
			g.running, inBlock = 1, true
			if came += step; came%block == 0 {
				inBlock = false
			}
		}
		now = now.Add(step)
	}
	took := now.Sub(start)
	t.Logf("%s for %s of downloads", took, alone)
	if took > 2*alone {
		t.Fatalf("the fetch took %s, alone %s", took, alone)
	}
	if took < alone+jmGiveWayMost {
		t.Fatalf("the fetch gave hardly any way: %s, alone %s", took, alone)
	}
}

// A read of the block that the fetch downloads waits for that download. The
// fetch must not wait for the read.
func TestJMGiveWayNotForTheOwnBlock(t *testing.T) {
	store, ss, big, _ := giveWayStore(t, 1, 10*time.Millisecond)
	other := store.giveWay.read("another block")
	defer other()
	store.giveWay.mu.Lock()
	store.giveWay.reads = 0 // the fetch begins before the other read
	store.giveWay.mu.Unlock()
	done := fillInBackground(context.Background(), store, big)
	eventually(t, "the fetch runs", func() bool { return ss.sent.Load() > 100<<10 })
	store.giveWay.mu.Lock()
	store.giveWay.reads = 1
	store.giveWay.mu.Unlock()
	eventually(t, "the fetch stands aside", func() bool {
		store.giveWay.mu.Lock()
		defer store.giveWay.mu.Unlock()
		return store.giveWay.aside == 1
	})
	start := time.Now()
	p := NewPage(make([]byte, len(big)))
	if n, err := store.NewReader(700, len(big)).ReadAt(context.Background(), p, 0); err != nil || n != len(big) || !bytes.Equal(p.Data, big) {
		t.Fatalf("%d bytes, %v", n, err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("the read waited %s for a fetch that waited for it", took)
	}
	finished(t, done, 5*time.Second)
}

// On a near link nothing waits, and a fetch that began there follows when the
// link becomes a far one, and back.
func TestJMGiveWayFollowsTheLink(t *testing.T) {
	store, ss, big, _ := giveWayStore(t, 3, 5*time.Millisecond)
	store.JMPinSetWorkers(4)
	defer store.giveWay.read("another block")()
	done := fillInBackground(context.Background(), store, big)
	eventually(t, "the fetch runs on the near link", func() bool { return ss.sent.Load() > 1<<20 })
	store.JMPinSetWorkers(1)
	time.Sleep(200 * time.Millisecond)
	at := ss.sent.Load()
	time.Sleep(300 * time.Millisecond)
	if now := ss.sent.Load(); now > at+jmGiveWayPiece {
		t.Fatalf("the fetch that began on the near link gives no way on the far one: %d bytes, then %d", at, now)
	}
	store.JMPinSetWorkers(4)
	finished(t, done, 5*time.Second)
	pinnedRight(t, store, big)
}

// A fetch that is canceled while it stands aside ends at once: the pin was
// removed, or the volume stops.
func TestJMGiveWayEndsOnCancel(t *testing.T) {
	store, _, big, _ := giveWayStore(t, 1, 0)
	defer store.giveWay.read("another block")()
	ctx, cancel := context.WithCancel(context.Background())
	done := fillInBackground(ctx, store, big)
	eventually(t, "the fetch stands aside", func() bool {
		store.giveWay.mu.Lock()
		defer store.giveWay.mu.Unlock()
		return store.giveWay.aside == 1
	})
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("the canceled fetch still stands aside")
	}
}

// Without patience for it a running download is not cut into small pieces.
func TestJMGiveWayDoesNotCutForALittlePatience(t *testing.T) {
	store, ss, big, _ := giveWayStore(t, 1, 5*time.Millisecond)
	store.giveWay.patience = 2 * time.Second
	done := fillInBackground(context.Background(), store, big)
	eventually(t, "the fetch runs", func() bool { return ss.sent.Load() > 100<<10 })
	defer store.giveWay.read("another block")()
	finished(t, done, 5*time.Second)
	if n := len(ss.seen()); n != 1 {
		t.Fatalf("%d GETs for one block", n)
	}
}

// The counts are at zero when everything has ended, whatever the order.
func TestJMGiveWayCountsEndAtZero(t *testing.T) {
	store, _, big, small := giveWayStore(t, 6, 200*time.Microsecond)
	store.giveWay.grace = 5 * time.Millisecond
	done := fillInBackground(context.Background(), store, big)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 30 {
				p := NewPage(make([]byte, len(small)))
				if _, err := store.NewReader(701, len(small)).ReadAt(context.Background(), p, 0); err != nil {
					t.Error(err)
				}
				store.bcache.remove(sliceForRead(701, len(small), store).key(0), false)
				time.Sleep(3 * time.Millisecond)
			}
		}()
	}
	wg.Wait()
	finished(t, done, 20*time.Second)
	g := store.giveWay
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.reads != 0 || len(g.perKey) != 0 || g.aside != 0 || g.running != 0 {
		t.Fatalf("reads %d, blocks %d, aside %d, running %d", g.reads, len(g.perKey), g.aside, g.running)
	}
}

// fetchOnALinkThatBecameSlow is a fetch of four blocks at once that began on the near link, on a link
// that has become slow. The app has not noticed. It returns when one block is left
// on its way.
func fetchOnALinkThatBecameSlow(t *testing.T, ctx context.Context, blocks int) (*cachedStore, *trickleStorage, []byte, chan error) {
	t.Helper()
	jmPinSlowAfter = 200 * time.Millisecond
	t.Cleanup(func() { jmPinSlowAfter = jmPinSlowAfterDefault })
	store, ss, big, _ := giveWayStore(t, blocks, 40*time.Millisecond) // 0.64 s for a block of 1 MiB
	store.JMPinSetWorkers(4)
	done := fillInBackground(ctx, store, big)
	eventually(t, "four blocks are on their way", func() bool { return ss.open.Load() == 4 })
	eventually(t, "one block is left on its way", func() bool { return ss.open.Load() == 1 })
	store.giveWay.mu.Lock()
	defer store.giveWay.mu.Unlock()
	if sent := ss.sent.Load(); !store.giveWay.slow || sent > 3<<20 {
		t.Fatalf("slow %v, and %d bytes came: the blocks ended before they had to leave", store.giveWay.slow, sent)
	}
	return store, ss, big, done
}

// The fetch notices a slow link by itself: the app cannot, when the fetch fills the
// link. All downloads but one stop, and no byte comes twice.
func TestJMGiveWayFetchFindsTheSlowLink(t *testing.T) {
	store, ss, big, done := fetchOnALinkThatBecameSlow(t, context.Background(), 5)
	for range 60 {
		if n := ss.open.Load(); n > 1 {
			t.Fatalf("%d blocks on their way on a slow link", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	other := store.giveWay.read("another block") // and now it gives way, too
	time.Sleep(100 * time.Millisecond)
	at := ss.sent.Load()
	time.Sleep(200 * time.Millisecond)
	if now := ss.sent.Load(); now > at+jmGiveWayPiece {
		t.Fatalf("the fetch goes on beside a read: %d bytes, then %d", at, now)
	}
	other()
	finished(t, done, 20*time.Second)
	if sent := ss.sent.Load(); sent > int64(len(big))+6*jmGiveWayPiece {
		t.Fatalf("%d bytes came for %d", sent, len(big))
	}
	pinnedRight(t, store, big)
	placesFree(t)
}

// One quick block, alone: the link is a near one again.
func TestJMGiveWayFetchFindsTheNearLink(t *testing.T) {
	store, _, big, _ := giveWayStore(t, 8, 0) // one is enough, but not on a busy machine
	store.JMPinSetWorkers(4)
	store.giveWay.found(true)
	if !jmPinDownloads.one() {
		t.Fatal("a slow link has more than one download")
	}
	finished(t, fillInBackground(context.Background(), store, big), 10*time.Second)
	if jmPinDownloads.one() {
		t.Fatal("a near link still has one download")
	}
	store.giveWay.found(true)
	store.JMPinSetWorkers(1)
	store.JMPinSetWorkers(4)
	if jmPinDownloads.one() {
		t.Fatal("the app saw the link change, and the fetch still calls it slow")
	}
}

// A read of a block whose download has left its place brings it back.
func TestJMGiveWayReadOfABlockThatLeftItsPlace(t *testing.T) {
	store, ss, big, done := fetchOnALinkThatBecameSlow(t, context.Background(), 4)
	var wg sync.WaitGroup
	for i := range 4 { // three of them have no place
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := NewPage(make([]byte, store.conf.BlockSize))
			start := time.Now()
			n, err := store.NewReader(700, len(big)).ReadAt(context.Background(), p, i*store.conf.BlockSize)
			if err != nil || !bytes.Equal(p.Data[:n], big[i*store.conf.BlockSize:(i+1)*store.conf.BlockSize]) {
				t.Errorf("block %d: %d bytes, %v", i, n, err)
			}
			if took := time.Since(start); took > 1100*time.Millisecond { // one after the other they need 1.7 s
				t.Errorf("the read of block %d waited %s for a download without a place", i, took)
			}
		}()
	}
	// Without a word from the reads they would wait until the first block is here,
	// and then only three are on their way.
	eventually(t, "all four blocks are on their way again", func() bool { return ss.open.Load() == 4 })
	wg.Wait()
	finished(t, done, 5*time.Second)
	if n := len(ss.seen()); n > 4+3 {
		t.Fatalf("%d GETs for 4 blocks", n)
	}
	placesFree(t)
}

// A canceled fetch gives back what it has, and only that.
func TestJMGiveWayCancelWithoutAPlace(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	_, _, _, done := fetchOnALinkThatBecameSlow(t, ctx, 4)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the canceled fetch waits for a place")
	}
	placesFree(t)
}

// A canceled fetch does not wait for a place, and takes none that is free.
func TestJMGiveWayCanceledTakesNoPlace(t *testing.T) {
	store, _, _, _ := giveWayStore(t, 1, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, taken := range []int{0, 1} {
		for range taken {
			if err := jmPinDownloads.acquire(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer jmPinDownloads.release()
		}
		ended := make(chan error, 1)
		go func() { ended <- (&jmPlace{g: store.giveWay, key: "a block"}).take(ctx) }()
		select {
		case err := <-ended:
			if err != context.Canceled {
				t.Fatalf("with %d taken: %v", taken, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("with %d taken it waits for a place", taken)
		}
	}
}

// A GET that runs into its time limit goes on without its caller for a moment. It
// must not give a place back that is not its own any more.
func TestJMGiveWayTimeLimitKeepsTheCount(t *testing.T) {
	retry := jmPinRetryWait
	jmPinRetryWait = time.Millisecond
	defer func() { jmPinRetryWait = retry }()
	store, _, big, _ := giveWayStore(t, 2, 40*time.Millisecond)
	store.JMPinSetWorkers(4)
	store.link.getNS.Store(int64(100 * time.Millisecond))
	done := fillInBackground(context.Background(), store, big)
	time.Sleep(110 * time.Millisecond)
	store.giveWay.found(true)
	if err := <-done; err == nil {
		t.Fatal("no time limit")
	}
	time.Sleep(200 * time.Millisecond)
	placesFree(t)
}

func placesFree(t *testing.T) {
	t.Helper()
	jmPinDownloads.mu.Lock()
	defer jmPinDownloads.mu.Unlock()
	if jmPinDownloads.n != 0 {
		t.Fatalf("%d places are taken after the last download", jmPinDownloads.n)
	}
}

// Two pinned files can share a block (a copy in the Finder does). Both fetches
// want it, one downloads it, and the other must not hold the only place when the
// link becomes slow: then neither would go on, and no other fetch either.
func TestJMGiveWayTwoFetchesOfOneBlock(t *testing.T) {
	for _, on := range []bool{true, false} {
		t.Run(fmt.Sprintf("give way %v", on), func(t *testing.T) {
			giveWaySwitch(t, on)
			store, ss, big, _ := giveWayStore(t, 1, 20*time.Millisecond)
			store.JMPinSetWorkers(4)
			var done []chan error
			for owner := range uint64(2) {
				end := make(chan error, 1)
				go func() { end <- store.JMPinFill(context.Background(), 1+owner, whole(700, big), JMPinAttr{}, 4, nil) }()
				done = append(done, end)
			}
			eventually(t, "the second fetch waits for the first", func() bool { return joined(store, 700, big) == 1 })
			store.JMPinSetWorkers(1)
			for _, end := range done {
				finished(t, end, 5*time.Second)
			}
			if n := len(ss.seen()); n != 1 {
				t.Fatalf("%d GETs for one block", n)
			}
			pinnedRight(t, store, big)
			placesFree(t)
		})
	}
}

// Fetches that share their blocks also share the write to the disk: with a write each,
// one of two at the same time fails.
func TestJMGiveWayFetchesOfOneFileWriteItOnce(t *testing.T) {
	retries := jmPinRetries
	jmPinRetries = 1 // a write that fails is not hidden
	defer func() { jmPinRetries = retries }()
	for range 5 {
		store, _, big, _ := giveWayStore(t, 4, 2*time.Millisecond)
		store.JMPinSetWorkers(4)
		var wg sync.WaitGroup
		for owner := range uint64(8) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := store.JMPinFill(context.Background(), 1+owner, whole(700, big), JMPinAttr{}, 4, nil); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		pinnedRight(t, store, big)
		placesFree(t)
	}
}

// joined is how many wait for the download of the first block of id by another.
func joined(store *cachedStore, id uint64, data []byte) int {
	store.group.Lock()
	defer store.group.Unlock()
	if c := store.group.rs[sliceForRead(id, len(data), store).key(0)]; c != nil {
		return c.dups
	}
	return 0
}

func giveWaySwitch(t *testing.T, on bool) {
	was := jmGiveWayOn
	jmGiveWayOn = on
	t.Cleanup(func() { jmGiveWayOn = was })
}

func slowNow(store *cachedStore) bool {
	store.giveWay.mu.Lock()
	defer store.giveWay.mu.Unlock()
	return store.giveWay.slow
}

// smallFiles pins files of 40 KB, each a new one. (They are written through another
// store: this one would still be writing them to its cache when the pin comes.)
func smallFiles(t *testing.T, store *cachedStore, ss *trickleStorage, small []byte) (fill func(n int)) {
	t.Helper()
	writer, id := NewCachedStore(ss.ObjectStorage, pinConf(t, 64), nil), uint64(900)
	return func(n int) {
		t.Helper()
		for range n {
			id++
			w := writer.NewWriter(id)
			if _, err := w.WriteAt(small, 0); err != nil {
				t.Fatal(err)
			}
			if err := w.Finish(len(small)); err != nil {
				t.Fatal(err)
			}
			if err := store.JMPinFill(context.Background(), id, whole(id, small), JMPinAttr{}, 4, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// In the office one moment of more than a second must not leave the fetch of small
// files with one download for ever. On a far link they say nothing of the kind.
func TestJMGiveWaySmallFilesFindTheNearLink(t *testing.T) {
	store, ss, _, small := giveWayStore(t, 1, 0)
	fillSmall := smallFiles(t, store, ss, small)
	store.JMPinSetWorkers(4)
	store.giveWay.found(true)
	ss.trip = 40 * time.Millisecond
	fillSmall(12)
	if !slowNow(store) {
		t.Fatal("small files behind trips of 40 ms made the link a near one")
	}
	ss.trip = 0
	fillSmall(7)
	if !slowNow(store) {
		t.Fatal("a few small files are enough for a near link")
	}
	ss.trip = 40 * time.Millisecond
	fillSmall(1)
	ss.trip = 0
	fillSmall(7)
	if !slowNow(store) {
		t.Fatal("they were not in a row")
	}
	for range 200 { // one is enough, but on a busy machine a file can take longer than it should
		if fillSmall(1); !slowNow(store) {
			break
		}
	}
	if slowNow(store) || jmPinDownloads.one() {
		t.Fatal("small files that come at once do not make the link a near one again")
	}
}

// Blocks that left their place during that moment say it as well.
func TestJMGiveWayTheRestOfABlockFindsTheNearLink(t *testing.T) {
	for range 5 { // a busy machine can be too slow for it
		store, ss, big, done := fetchOnALinkThatBecameSlow(t, context.Background(), 4)
		ss.fast.Store(true)
		finished(t, done, 5*time.Second)
		pinnedRight(t, store, big)
		placesFree(t)
		if !slowNow(store) && !jmPinDownloads.one() {
			return
		}
	}
	t.Fatal("the rest of three blocks came at once, and the link is still a slow one")
}

// The size of a block does not matter, only its rate: 1 MiB in 0.1 s is a link of 10 MiB/s.
// And behind a trip the rate is low, however fast the bytes are.
func TestJMGiveWayAFarLinkIsNotNear(t *testing.T) {
	for name, set := range map[string]func(*trickleStorage){
		"10 MiB/s":         func(ss *trickleStorage) { ss.step = 6250 * time.Microsecond },
		"a trip of 100 ms": func(ss *trickleStorage) { ss.trip = 100 * time.Millisecond },
	} {
		t.Run(name, func(t *testing.T) {
			store, ss, big, _ := giveWayStore(t, 10, 0)
			set(ss)
			store.JMPinSetWorkers(4)
			store.giveWay.found(true)
			finished(t, fillInBackground(context.Background(), store, big), 10*time.Second)
			if !slowNow(store) || !jmPinDownloads.one() {
				t.Fatal("the link is a near one")
			}
		})
	}
}

// A block without a place gets one while a program waits for something else. It asks
// the server for nothing until that has ended.
func TestJMGiveWayNoGetForNothing(t *testing.T) {
	store, ss, big, done := fetchOnALinkThatBecameSlow(t, context.Background(), 4)
	before := len(ss.seen())
	// Somebody reads the block that is on its way, so that one goes on.
	read := store.giveWay.read(ss.only(t))
	eventually(t, "that block is here", func() bool { return ss.open.Load() == 0 })
	time.Sleep(300 * time.Millisecond)
	if gets := ss.seen(); len(gets) != before {
		t.Fatalf("the fetch asked for a block beside a read: %+v", gets[before:])
	}
	read()
	finished(t, done, 10*time.Second)
	if n := len(ss.seen()); n != 4+3 {
		t.Fatalf("%d GETs for 4 blocks, of which three came in two parts", n)
	}
	pinnedRight(t, store, big)
	placesFree(t)
}

// A GET that brought nothing before it stopped does not count as one that may not be
// stopped again.
func TestJMGiveWayStopsAgainAfterNothing(t *testing.T) {
	store, ss, big, _ := giveWayStore(t, 1, 20*time.Millisecond)
	ss.trip = 100 * time.Millisecond
	store.giveWay.grace = 50 * time.Millisecond
	done := fillInBackground(context.Background(), store, big)
	for i := range 2 { // a read begins during the trip of the GET
		eventually(t, "a GET is on its way", func() bool {
			store.giveWay.mu.Lock()
			defer store.giveWay.mu.Unlock()
			return store.giveWay.running == 1
		})
		read := store.giveWay.read("another block")
		time.Sleep(300 * time.Millisecond)
		if sent := ss.sent.Load(); sent > 0 {
			t.Fatalf("GET %d brought %d bytes beside a read", i+1, sent)
		}
		read()
	}
	finished(t, done, 5*time.Second)
	pinnedRight(t, store, big)
}

// An encrypted block cannot be stopped, but its fetch learns the link all the same.
func TestJMGiveWayEncryptedFindsTheLink(t *testing.T) {
	jmPinSlowAfter = 100 * time.Millisecond
	t.Cleanup(func() { jmPinSlowAfter = jmPinSlowAfterDefault })
	store, ss, big, _ := giveWayStore(t, 14, 20*time.Millisecond) // 0.32 s for a block
	store.conf.Encrypted = true
	store.JMPinSetWorkers(4)
	done := fillInBackground(context.Background(), store, big)
	eventually(t, "the fetch finds the slow link", func() bool { return slowNow(store) })
	eventually(t, "the four blocks are here", func() bool { return ss.open.Load() <= 1 })
	time.Sleep(50 * time.Millisecond)
	for range 20 {
		if n := ss.open.Load(); n > 1 {
			t.Fatalf("%d encrypted blocks on their way on a slow link", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	ss.fast.Store(true)
	finished(t, done, 10*time.Second)
	if slowNow(store) {
		t.Fatal("encrypted blocks came at once, and the link is still a slow one")
	}
	if n := len(ss.seen()); n != 14 {
		t.Fatalf("%d GETs for 14 encrypted blocks", n)
	}
	pinnedRight(t, store, big)
	placesFree(t)
}

// Nor does the next one begin while a program waits.
func TestJMGiveWayEncryptedWaitsBeforeABlock(t *testing.T) {
	store, ss, big, _ := giveWayStore(t, 2, time.Millisecond)
	store.conf.Encrypted = true
	store.giveWay.grace = 10 * time.Millisecond
	read := store.giveWay.read("another block")
	done := fillInBackground(context.Background(), store, big)
	time.Sleep(200 * time.Millisecond)
	if gets := ss.seen(); len(gets) != 0 {
		t.Errorf("the fetch asked for a block beside a read: %+v", gets)
	}
	read()
	finished(t, done, 5*time.Second)
	pinnedRight(t, store, big)
	placesFree(t)
}

// A GET that ran into its time limit can still learn the number of the request and the
// class. It must not write them where the caller reads (-race).
func TestJMGiveWayLateAnswerOfAGet(t *testing.T) {
	retries := jmPinRetries
	jmPinRetries = 1
	defer func() { jmPinRetries = retries }()
	store, ss, big, _ := giveWayStore(t, 1, 0)
	ss.late = 150 * time.Millisecond
	store.link.getNS.Store(int64(50 * time.Millisecond))
	if err := <-fillInBackground(context.Background(), store, big); err == nil {
		t.Fatal("no time limit")
	}
	eventually(t, "the late GET ends", func() bool { return ss.open.Load() == 0 })
	placesFree(t)
}

// Patience stays between nothing and the most when the clock of one goroutine is behind.
func TestJMGiveWayPatienceAndALateClock(t *testing.T) {
	g := newJMGiveWay()
	now := time.Now()
	g.at, g.aside = now, 1
	g.settle(now.Add(-5 * time.Second))
	if g.patience != g.most || !g.at.Equal(now) {
		t.Fatalf("patience %s of at most %s, counted up to %s", g.patience, g.most, g.at.Sub(now))
	}
	g.aside, g.running, g.patience = 0, 1, 0
	g.settle(now.Add(-5 * time.Second))
	if g.patience != 0 {
		t.Fatalf("patience %s", g.patience)
	}
}

// A canceled fetch ends with the piece that comes, not with the block.
func TestJMGiveWayCancelEndsARunningBlock(t *testing.T) {
	store, ss, big, _ := giveWayStore(t, 2, 60*time.Millisecond) // 1 s for a block
	ctx, cancel := context.WithCancel(context.Background())
	done := fillInBackground(ctx, store, big)
	eventually(t, "the fetch runs", func() bool { return ss.sent.Load() > 0 })
	cancel()
	start := time.Now()
	if err := <-done; err != context.Canceled {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 400*time.Millisecond {
		t.Fatalf("the canceled fetch went on for %s", took)
	}
	if n := len(ss.seen()); n != 1 {
		t.Fatalf("%d GETs", n)
	}
	placesFree(t)
}

// But a program that waits for that block gets it, from the same download.
func TestJMGiveWayCancelKeepsTheBlockOfARead(t *testing.T) {
	store, ss, big, _ := giveWayStore(t, 1, 20*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := fillInBackground(ctx, store, big)
	eventually(t, "the fetch runs", func() bool { return ss.sent.Load() > 0 })
	read := make(chan error, 1)
	go func() {
		p := NewPage(make([]byte, len(big)))
		_, err := store.NewReader(700, len(big)).ReadAt(context.Background(), p, 0)
		if err == nil && !bytes.Equal(p.Data, big) {
			err = errors.New("wrong bytes")
		}
		read <- err
	}()
	eventually(t, "the read waits for the download", func() bool { return joined(store, 700, big) == 1 })
	cancel()
	if err := <-read; err != nil {
		t.Fatal(err)
	}
	<-done
	if n := len(ss.seen()); n != 1 {
		t.Fatalf("%d GETs for one block", n)
	}
	placesFree(t)
}

// Who joined a fetch that gave up just then downloads the block after all.
func TestJMGiveWayReadAfterAFetchThatGaveUp(t *testing.T) {
	store, _, big, _ := giveWayStore(t, 1, 0)
	key := sliceForRead(700, len(big), store).key(0)
	began, end := make(chan struct{}), make(chan struct{})
	go func() {
		block, _ := store.group.Execute(key, func() (*Page, error) {
			close(began)
			<-end
			return NewPage(nil), fmt.Errorf("%w: %w", errJMPinGaveUp, context.Canceled)
		})
		block.Release()
	}()
	<-began
	read := make(chan error, 1)
	go func() {
		p := NewPage(make([]byte, len(big)))
		_, err := store.NewReader(700, len(big)).ReadAt(context.Background(), p, 0)
		if err == nil && !bytes.Equal(p.Data, big) {
			err = errors.New("wrong bytes")
		}
		read <- err
	}()
	eventually(t, "the read has joined", func() bool { return joined(store, 700, big) == 1 })
	close(end)
	if err := <-read; err != nil {
		t.Fatal(err)
	}
}

// A film plays from the folder that is being fetched. The app reads ahead of it, and
// that joins a download without a place: the block comes at once.
func TestJMGiveWayReadAheadOfABlockThatLeftItsPlace(t *testing.T) {
	store, ss, big, done := fetchOnALinkThatBecameSlow(t, context.Background(), 4)
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := store.PrefetchRange(context.Background(), 700, len(big), i*store.conf.BlockSize, (i+1)*store.conf.BlockSize); err != nil {
				t.Error(err)
			}
		}()
	}
	eventually(t, "all four blocks are on their way again", func() bool { return ss.open.Load() == 4 })
	store.giveWay.mu.Lock()
	reads := store.giveWay.reads
	store.giveWay.mu.Unlock()
	if reads != 0 {
		t.Errorf("read-ahead counts as %d reads of a person", reads)
	}
	wg.Wait()
	finished(t, done, 5*time.Second)
	placesFree(t)
}

// JM_PIN_GIVE_WAY=0: no read counts, no block is stopped, and the fetch says nothing
// about the link.
func TestJMGiveWaySwitchedOff(t *testing.T) {
	giveWaySwitch(t, false)
	jmPinSlowAfter = 50 * time.Millisecond
	t.Cleanup(func() { jmPinSlowAfter = jmPinSlowAfterDefault })
	store, ss, big, _ := giveWayStore(t, 4, 20*time.Millisecond) // 0.32 s for a block
	store.JMPinSetWorkers(4)
	defer store.giveWay.read("another block")()
	store.giveWay.mu.Lock()
	if g := store.giveWay; g.reads != 0 || len(g.perKey) != 0 {
		t.Errorf("%d reads count", g.reads)
	}
	store.giveWay.mu.Unlock()
	done := fillInBackground(context.Background(), store, big)
	eventually(t, "four blocks are on their way", func() bool { return ss.open.Load() == 4 })
	time.Sleep(100 * time.Millisecond)
	if n := ss.open.Load(); n != 4 || slowNow(store) || jmPinDownloads.one() {
		t.Errorf("%d blocks on their way, slow %v", n, slowNow(store))
	}
	store.JMPinSetWorkers(1) // the app's word: for the next blocks only
	store.giveWay.mu.Lock()
	store.giveWay.reads, store.giveWay.lastEnd = 1, time.Now() // even if one counted
	store.giveWay.mu.Unlock()
	finished(t, done, 5*time.Second)
	if n := len(ss.seen()); n != 4 {
		t.Errorf("%d GETs for 4 blocks: a running one was stopped", n)
	}
	pinnedRight(t, store, big)
	placesFree(t)
}

// Everything at once: fetches that share their blocks and are canceled, reads, the
// app's read-ahead, and a link that changes. Each read gets the right bytes, the
// fetches end, and nothing is left over.
func TestJMGiveWayAllAtOnce(t *testing.T) {
	store, _, big, small := giveWayStore(t, 6, 200*time.Microsecond)
	store.giveWay.grace = 2 * time.Millisecond
	until := time.Now().Add(1500 * time.Millisecond)
	bs := store.conf.BlockSize
	forget := func() {
		for _, k := range sliceForRead(700, len(big), store).keys() {
			store.bcache.remove(k, false)
		}
		store.bcache.remove(sliceForRead(701, len(small), store).key(0), false)
	}
	var wg sync.WaitGroup
	loop := func(n int, do func(who, i int)) {
		for who := range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; time.Now().Before(until); i++ {
					do(who, i)
				}
			}()
		}
	}
	loop(4, func(who, i int) {
		ctx, cancel := context.WithCancel(context.Background())
		stop := time.AfterFunc(time.Duration(1+(7*i+3*who)%40)*time.Millisecond, cancel)
		if err := store.JMPinFill(ctx, uint64(1+who), whole(700, big), JMPinAttr{}, 4, nil); err != nil && err != context.Canceled {
			t.Error(err)
		}
		stop.Stop()
		cancel()
		store.JMPinDrop(uint64(1 + who))
	})
	loop(4, func(who, i int) {
		id, data, off, n := uint64(700), big, (who+i)%6*bs, bs
		if i%3 == 0 {
			id, data, off, n = 701, small, 0, len(small)
		}
		p := NewPage(make([]byte, n))
		got, err := store.NewReader(id, len(data)).ReadAt(context.Background(), p, off)
		if err != nil || !bytes.Equal(p.Data[:got], data[off:off+n]) {
			t.Errorf("a read: %d bytes, %v", got, err)
		}
	})
	loop(1, func(_, i int) {
		if err := store.PrefetchRange(context.Background(), 700, len(big), i%6*bs, len(big)); err != nil {
			t.Error(err)
		}
	})
	loop(1, func(_, i int) {
		store.JMPinSetWorkers(1 + i%2*3)
		store.giveWay.found(i%3 == 0)
		forget()
		time.Sleep(3 * time.Millisecond)
	})
	ended := make(chan struct{})
	go func() { wg.Wait(); close(ended) }()
	select {
	case <-ended:
	case <-time.After(30 * time.Second):
		t.Fatal("somebody waits for ever")
	}
	finished(t, fillInBackground(context.Background(), store, big), 10*time.Second)
	pinnedRight(t, store, big)
	placesFree(t)
	g := store.giveWay
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.reads != 0 || len(g.perKey) != 0 || g.aside != 0 || g.parked != 0 || g.running != 0 || g.patience < 0 || g.patience > g.most {
		t.Fatalf("reads %d, blocks %d, aside %d, parked %d, running %d, patience %s", g.reads, len(g.perKey), g.aside, g.parked, g.running, g.patience)
	}
}
