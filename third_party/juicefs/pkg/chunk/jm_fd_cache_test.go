package chunk

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestFDStore(t *testing.T) *cacheStore {
	t.Helper()
	dir := t.TempDir()
	conf := defaultConf
	conf.CacheDir = dir
	conf.CacheSize = 256 << 20
	conf.FreeSpace = 0.0001
	conf.CacheScanInterval = -1
	conf.CacheChecksum = CsExtend
	s := newCacheStore(newCacheManagerMetrics(nil), dir+string(filepath.Separator), int64(conf.CacheSize), 0, 16, &conf, nil)
	t.Cleanup(s.close)
	return s
}

func writeTestBlock(t *testing.T, s *cacheStore, idx int, size int) (string, []byte) {
	t.Helper()
	key := fmt.Sprintf("chunks/0/0/%d_0_%d", idx+1, size)
	data := make([]byte, size)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	if err := s.flushPage(s.cachePath(key), data, false); err != nil {
		t.Fatal(err)
	}
	s.add(key, int32(size), uint32(time.Now().Unix()))
	return key, data
}

func hookOpenCacheFile(t *testing.T) *atomic.Int32 {
	t.Helper()
	var opens atomic.Int32
	orig := jmOpenCacheFile
	jmOpenCacheFile = func(name string, length int, level string) (*cacheFile, error) {
		opens.Add(1)
		return orig(name, length, level)
	}
	t.Cleanup(func() { jmOpenCacheFile = orig })
	return &opens
}

func TestJMFDCacheHitReuseAndDoubleClose(t *testing.T) {
	opens := hookOpenCacheFile(t)
	s := newTestFDStore(t)
	key, data := writeTestBlock(t, s, 1, 64<<10)

	for i := 0; i < 8; i++ {
		rc, err := s.load(key)
		if err != nil {
			t.Fatalf("load %d: %v", i, err)
		}
		buf := make([]byte, 8192)
		off := int64(i * 4096)
		n, err := rc.ReadAt(buf, off)
		if err != nil || n != len(buf) {
			t.Fatalf("ReadAt %d: n=%d err=%v", i, n, err)
		}
		if !bytes.Equal(buf, data[off:off+int64(n)]) {
			t.Fatalf("ReadAt %d: data mismatch", i)
		}
		if err := rc.Close(); err != nil {
			t.Fatalf("first Close %d: %v", i, err)
		}
		// Double-Close must be an idempotent no-op.
		if err := rc.Close(); err != nil {
			t.Fatalf("second Close %d: %v", i, err)
		}
		// ReadAt after Close must fail cleanly.
		if _, err := rc.ReadAt(buf, 0); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("ReadAt after Close: got %v, want ErrClosed", err)
		}
	}
	if got := opens.Load(); got != 1 {
		t.Fatalf("openCacheFile called %d times across 8 loads, want 1", got)
	}
}

func TestJMFDCacheLRUBoundAndEviction(t *testing.T) {
	opens := hookOpenCacheFile(t)
	s := newTestFDStore(t)

	keys := make([]string, jmFDCacheCap+1)
	datas := make([][]byte, jmFDCacheCap+1)
	for i := range keys {
		keys[i], datas[i] = writeTestBlock(t, s, i+10, 4096)
	}

	// Fill all 64 slots. key[0] is LRU, key[63] is MRU.
	for i := 0; i < jmFDCacheCap; i++ {
		rc, err := s.load(keys[i])
		if err != nil {
			t.Fatalf("load %d: %v", i, err)
		}
		_ = rc.Close()
	}
	if got := opens.Load(); got != jmFDCacheCap {
		t.Fatalf("opens=%d, want %d", got, jmFDCacheCap)
	}

	// Touch key[0] so key[1] becomes the LRU entry.
	rc0, err := s.load(keys[0])
	if err != nil {
		t.Fatal(err)
	}
	_ = rc0.Close()
	if got := opens.Load(); got != jmFDCacheCap {
		t.Fatalf("touch key[0] reopened (%d)", got)
	}

	// Grab underlying *cacheFile for key[1] to prove eviction closes it.
	s.fdLRU.mu.Lock()
	cf1 := s.fdLRU.entries[keys[1]].cf
	s.fdLRU.mu.Unlock()

	// Load 65th entry -> must evict key[1] (LRU) and stay bounded at 64.
	rc64, err := s.load(keys[jmFDCacheCap])
	if err != nil {
		t.Fatal(err)
	}
	_ = rc64.Close()
	if got := opens.Load(); got != jmFDCacheCap+1 {
		t.Fatalf("opens=%d, want %d", got, jmFDCacheCap+1)
	}

	s.fdLRU.mu.Lock()
	lruLen := s.fdLRU.lru.Len()
	_, key1Present := s.fdLRU.entries[keys[1]]
	s.fdLRU.mu.Unlock()
	if lruLen != jmFDCacheCap {
		t.Fatalf("lru.Len()=%d, want %d", lruLen, jmFDCacheCap)
	}
	if key1Present {
		t.Fatal("key[1] still in LRU after 65th insert")
	}
	var probe [16]byte
	if _, err := cf1.ReadAt(probe[:], 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("evicted cacheFile not closed: err=%v", err)
	}

	// key[0] must still hit cache; key[1] must miss and reopen.
	rc0Again, err := s.load(keys[0])
	if err != nil {
		t.Fatal(err)
	}
	_ = rc0Again.Close()
	if got := opens.Load(); got != jmFDCacheCap+1 {
		t.Fatalf("key[0] did not hit LRU after touch: opens=%d", got)
	}

	rc1Again, err := s.load(keys[1])
	if err != nil {
		t.Fatal(err)
	}
	gotBuf := make([]byte, len(datas[1]))
	if _, err := rc1Again.ReadAt(gotBuf, 0); err != nil || !bytes.Equal(gotBuf, datas[1]) {
		t.Fatalf("reloaded key[1] mismatch: err=%v", err)
	}
	_ = rc1Again.Close()
	if got := opens.Load(); got != jmFDCacheCap+2 {
		t.Fatalf("key[1] reload did not reopen: opens=%d", got)
	}
}

func TestJMFDCacheRemoveAndCloseDeferUntilLeaseRelease(t *testing.T) {
	s := newTestFDStore(t)
	k1, d1 := writeTestBlock(t, s, 200, 16<<10)
	k2, d2 := writeTestBlock(t, s, 201, 16<<10)

	r1, err := s.load(k1)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := s.load(k2)
	if err != nil {
		t.Fatal(err)
	}

	s.fdLRU.mu.Lock()
	cf1 := s.fdLRU.entries[k1].cf
	cf2 := s.fdLRU.entries[k2].cf
	s.fdLRU.mu.Unlock()

	// Remove k1 while r1 is leased: file on disk is unlinked and k1 leaves LRU,
	// but cf1 stays open until r1.Close().
	s.remove(k1, false)
	if _, err := os.Stat(s.cachePath(k1)); !os.IsNotExist(err) {
		t.Fatalf("removed file still exists: err=%v", err)
	}
	s.fdLRU.mu.Lock()
	_, k1InLRU := s.fdLRU.entries[k1]
	s.fdLRU.mu.Unlock()
	if k1InLRU {
		t.Fatal("removed key still present in fdLRU")
	}

	buf := make([]byte, len(d1))
	if n, err := r1.ReadAt(buf, 0); err != nil || n != len(d1) || !bytes.Equal(buf, d1) {
		t.Fatalf("ReadAt on active lease after remove failed: n=%d err=%v", n, err)
	}
	if err := r1.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := cf1.ReadAt(buf[:16], 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("underlying cf1 not closed after last lease closed: %v", err)
	}

	// close() invalidates remaining LRU entries while keeping active lease r2 readable.
	s.close()
	s.fdLRU.mu.Lock()
	rem := len(s.fdLRU.entries)
	s.fdLRU.mu.Unlock()
	if rem != 0 {
		t.Fatalf("fdLRU not empty after close(): %d entries remain", rem)
	}
	buf2 := make([]byte, len(d2))
	if n, err := r2.ReadAt(buf2, 0); err != nil || n != len(d2) || !bytes.Equal(buf2, d2) {
		t.Fatalf("ReadAt on active lease after store.close() failed: n=%d err=%v", n, err)
	}
	if err := r2.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := cf2.ReadAt(buf2[:16], 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("underlying cf2 not closed after r2.Close(): %v", err)
	}

	// cleanupFull (2-random eviction, needs >= 2 keys) must also evict unlinked blocks from fdLRU.
	s2 := newTestFDStore(t)
	k3, _ := writeTestBlock(t, s2, 202, 16<<10)
	k4, _ := writeTestBlock(t, s2, 203, 16<<10)
	r3, err := s2.load(k3)
	if err != nil {
		t.Fatal(err)
	}
	_ = r3.Close()
	r4, err := s2.load(k4)
	if err != nil {
		t.Fatal(err)
	}
	_ = r4.Close()

	s2.Lock()
	s2.keys[s2.getCacheKey(k3)] = cacheItem{size: 16 << 10, atime: 1}
	s2.fdLRU.mu.Lock()
	cf3 := s2.fdLRU.entries[k3].cf
	s2.fdLRU.mu.Unlock()
	s2.capacity = 1
	s2.cleanupFull()
	s2.Unlock()

	s2.fdLRU.mu.Lock()
	_, k3InLRU := s2.fdLRU.entries[k3]
	s2.fdLRU.mu.Unlock()
	if k3InLRU {
		t.Fatal("cleanupFull left evicted key in fdLRU")
	}
	if _, err := cf3.ReadAt(buf[:16], 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("cleanupFull did not close evicted cf3: %v", err)
	}
}

func TestJMFDCacheConcurrentRaceStress(t *testing.T) {
	s := newTestFDStore(t)
	const numKeys = 96
	keys := make([]string, numKeys)
	datas := make([][]byte, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i], datas[i] = writeTestBlock(t, s, 500+i, 8192)
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			buf := make([]byte, 4096)
			for step := 0; step < 120; step++ {
				idx := (gid*17 + step) % numKeys
				k := keys[idx]
				if step%29 == 0 && gid == 0 {
					s.remove(k, false)
					continue
				}
				rc, err := s.load(k)
				if err != nil {
					continue
				}
				off := int64((step % 2) * 4096)
				n, rerr := rc.ReadAt(buf, off)
				if rerr == nil && (n != len(buf) || !bytes.Equal(buf, datas[idx][off:off+int64(n)])) {
					t.Errorf("key %s data mismatch", k)
				}
				_ = rc.Close()
				_ = rc.Close()
			}
		}(g)
	}
	wg.Wait()

	s.fdLRU.mu.Lock()
	n := s.fdLRU.lru.Len()
	s.fdLRU.mu.Unlock()
	if n > jmFDCacheCap {
		t.Fatalf("LRU exceeded bound %d: %d", jmFDCacheCap, n)
	}
}

func TestJMFDCachePinFreeUnpinnedAndCacheSync(t *testing.T) {
	dir := t.TempDir()
	conf := defaultConf
	conf.CacheDir = dir
	conf.CacheSize = 64 << 20
	conf.FreeSpace = 0.0001
	conf.CacheScanInterval = -1
	conf.CacheChecksum = CsExtend
	cm := newCacheManager(&conf, nil, nil).(*cacheManager)
	s := cm.stores[0]
	t.Cleanup(s.close)

	k1, _ := writeTestBlock(t, s, 601, 16<<10)
	k2, _ := writeTestBlock(t, s, 602, 16<<10)
	for _, k := range []string{k1, k2} {
		rc, err := s.load(k)
		if err != nil {
			t.Fatal(err)
		}
		_ = rc.Close()
	}

	// jmFreeUnpinned must evict unlinked blocks from fdLRU and close their FDs.
	s.Lock()
	s.keys[s.getCacheKey(k1)] = cacheItem{size: 16 << 10, atime: 1}
	s.fdLRU.mu.Lock()
	cf1 := s.fdLRU.entries[k1].cf
	s.fdLRU.mu.Unlock()
	s.Unlock()

	if freed := s.jmFreeUnpinned(1); freed == 0 {
		t.Fatal("jmFreeUnpinned freed 0 bytes")
	}
	s.fdLRU.mu.Lock()
	_, k1InLRU := s.fdLRU.entries[k1]
	s.fdLRU.mu.Unlock()
	if k1InLRU {
		t.Fatal("jmFreeUnpinned left unlinked key in fdLRU")
	}
	var probe [16]byte
	if _, err := cf1.ReadAt(probe[:], 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("jmFreeUnpinned did not close evicted cf1: %v", err)
	}

	// jmCacheSync overwriting k2 must evict k2 so subsequent load reads new bytes.
	newData := bytes.Repeat([]byte{0x5a}, 16<<10)
	p := NewPage(newData)
	defer p.Release()
	if err := cm.jmCacheSync(k2, p); err != nil {
		t.Fatalf("jmCacheSync: %v", err)
	}
	rc2, err := s.load(k2)
	if err != nil {
		t.Fatal(err)
	}
	defer rc2.Close()
	got := make([]byte, len(newData))
	if n, err := rc2.ReadAt(got, 0); err != nil || n != len(newData) || !bytes.Equal(got, newData) {
		t.Fatalf("after jmCacheSync overwrite: n=%d err=%v matched=%v", n, err, bytes.Equal(got, newData))
	}
}

func TestJMFDCacheLoadVsRemoveRace(t *testing.T) {
	s := newTestFDStore(t)
	s.Lock()
	s.scanned = true
	s.Unlock()

	const iters = 450
	for i := 0; i < iters; i++ {
		k, _ := writeTestBlock(t, s, 1000+i, 4096)

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			if rc, err := s.load(k); err == nil {
				var buf [64]byte
				_, _ = rc.ReadAt(buf[:], 0)
				_ = rc.Close()
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			s.remove(k, false)
		}()
		close(start)
		wg.Wait()

		s.fdLRU.mu.Lock()
		_, leaked := s.fdLRU.entries[k]
		s.fdLRU.mu.Unlock()
		if leaked {
			t.Fatalf("iter %d: unlinked key %s retained in fdLRU after remove", i, k)
		}
	}
}
