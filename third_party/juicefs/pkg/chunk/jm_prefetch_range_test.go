package chunk

// JuiceMount patch 0038: PrefetchRange warms only the blocks that overlap a
// range, skips cached blocks, stops when its context ends, and reports a
// failed download.

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
)

type countingStorage struct {
	object.ObjectStorage
	mu   sync.Mutex
	gets map[string]int
	fail bool
}

func (c *countingStorage) Get(key string, off, limit int64, getters ...object.AttrGetter) (io.ReadCloser, error) {
	c.mu.Lock()
	c.gets[key]++
	fail := c.fail
	c.mu.Unlock()
	if fail {
		return nil, errors.New("injected get failure")
	}
	return c.ObjectStorage.Get(key, off, limit, getters...)
}

func (c *countingStorage) total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, v := range c.gets {
		n += v
	}
	return n
}

func TestJMPrefetchRange(t *testing.T) {
	mem, _ := object.CreateStorage("mem", "", "", "", "")
	const id = 7
	bs := rangedConf(t, 0).BlockSize
	data := writeBlocks(t, mem, id, 5)
	length := len(data) // 5 full blocks
	cs := &countingStorage{ObjectStorage: mem, gets: map[string]int{}}
	store := NewCachedStore(cs, rangedConf(t, 0), nil).(*cachedStore)
	keys := sliceForRead(id, length, store).keys()
	cached := func() (out []int) {
		for i, k := range keys {
			if _, ok := store.bcache.exist(k); ok {
				out = append(out, i)
			}
		}
		return out
	}
	ctx := context.Background()

	// [1.5, 3.2) blocks overlaps blocks 1, 2 and 3 only.
	if err := store.PrefetchRange(ctx, id, length, bs+bs/2, 3*bs+bs/5); err != nil {
		t.Fatal(err)
	}
	if got := cached(); len(got) != 3 || got[0] != 1 || got[2] != 3 || cs.total() != 3 {
		t.Fatalf("cached %v after %d gets, want blocks 1-3 after 3", got, cs.total())
	}
	// Again: every block is cached, nothing is downloaded.
	if err := store.PrefetchRange(ctx, id, length, bs, 4*bs); err != nil || cs.total() != 3 {
		t.Fatalf("repeat: err %v gets %d", err, cs.total())
	}
	// A demand read of a warmed block is served from the cache, bytes intact.
	p := NewPage(make([]byte, 4096))
	if n, err := store.NewReader(id, length).ReadAt(ctx, p, 2*bs+100); err != nil || n != 4096 ||
		string(p.Data) != string(data[2*bs+100:2*bs+100+4096]) || cs.total() != 3 {
		t.Fatalf("read after prefetch: n %d err %v gets %d", n, err, cs.total())
	}
	// An end past the slice is clamped; empty ranges and holes do nothing.
	for _, r := range [][3]int{{id, 0, 0}, {id, length, length + 10}, {id, 3 * bs, bs}, {0, 0, bs}, {id, -1, bs}} {
		if err := store.PrefetchRange(ctx, uint64(r[0]), length, r[1], r[2]); err != nil || cs.total() != 3 {
			t.Fatalf("empty range %v: err %v gets %d", r, err, cs.total())
		}
	}
	// A cancelled context stops before any download.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.PrefetchRange(cctx, id, length, 0, length); !errors.Is(err, context.Canceled) || cs.total() != 3 {
		t.Fatalf("cancelled: err %v gets %d", err, cs.total())
	}
	// A failed download is reported and caches nothing.
	cs.mu.Lock()
	cs.fail = true
	cs.mu.Unlock()
	if err := store.PrefetchRange(ctx, id, length, 0, bs); err == nil {
		t.Fatal("a failed download was not reported")
	}
	if got := cached(); len(got) != 3 {
		t.Fatalf("cached %v after a failed download", got)
	}
	cs.mu.Lock()
	cs.fail = false
	cs.mu.Unlock()
	// The clamp reaches the last block.
	if err := store.PrefetchRange(ctx, id, length, 4*bs+1, 1<<40); err != nil {
		t.Fatal(err)
	}
	if got := cached(); len(got) != 4 || got[3] != 4 {
		t.Fatalf("cached %v, want block 4 added", got)
	}
}

func TestJMPrefetchRangeSharesDownloads(t *testing.T) {
	mem, _ := object.CreateStorage("mem", "", "", "", "")
	const id = 9
	data := writeBlocks(t, mem, id, 4)
	cs := &countingStorage{ObjectStorage: mem, gets: map[string]int{}}
	store := NewCachedStore(cs, rangedConf(t, 0), nil).(*cachedStore)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := store.PrefetchRange(context.Background(), id, len(data), 0, len(data)); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	// Eight warmers of four blocks: without the cache check and the shared
	// download this would be up to 32 downloads.
	if n := cs.total(); n < 4 || n > 8 {
		t.Fatalf("%d downloads for 4 blocks and 8 warmers", n)
	}
}

func TestJMPrefetchRangeCacheDisabledIsNoOp(t *testing.T) {
	mem, _ := object.CreateStorage("mem", "", "", "", "")
	const id = 11
	data := writeBlocks(t, mem, id, 3)
	cs := &countingStorage{ObjectStorage: mem, gets: map[string]int{}}
	conf := rangedConf(t, 0)
	conf.CacheSize = 0
	store := NewCachedStore(cs, conf, nil).(*cachedStore)
	if err := store.PrefetchRange(context.Background(), id, len(data), 0, len(data)); err != nil || cs.total() != 0 {
		t.Fatalf("cache disabled: err %v, %d object GETs (want none)", err, cs.total())
	}
}

// holdStorage holds every Get until gate is closed.
type holdStorage struct {
	object.ObjectStorage
	started chan struct{}
	gate    chan struct{}
}

func (g *holdStorage) Get(key string, off, limit int64, getters ...object.AttrGetter) (io.ReadCloser, error) {
	g.started <- struct{}{}
	<-g.gate
	return g.ObjectStorage.Get(key, off, limit, getters...)
}

func TestJMPrefetchRangeIsVisibleToDemandFirst(t *testing.T) {
	mem, _ := object.CreateStorage("mem", "", "", "", "")
	const id = 12
	data := writeBlocks(t, mem, id, 2)
	gs := &holdStorage{ObjectStorage: mem, started: make(chan struct{}, 1), gate: make(chan struct{})}
	store := NewCachedStore(gs, rangedConf(t, 0), nil).(*cachedStore)
	store.demand.on.Store(true)
	key := sliceForRead(id, len(data), store).key(0)
	done := make(chan error, 1)
	go func() { done <- store.PrefetchRange(context.Background(), id, len(data), 0, 1) }()
	<-gs.started
	store.demand.mu.Lock()
	_, tracked := store.demand.fullAt[key]
	store.demand.mu.Unlock()
	if !tracked {
		t.Fatal("a ranged read cannot see the whole-block prefetch in flight")
	}
	close(gs.gate)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("prefetch hung")
	}
	store.demand.mu.Lock()
	left := len(store.demand.fullAt)
	store.demand.mu.Unlock()
	if _, ok := store.bcache.exist(key); !ok || left != 0 {
		t.Fatalf("after the download: cached %v, %d downloads still tracked", ok, left)
	}
}
