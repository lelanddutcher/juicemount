package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// fakeMappingRemote stands in for Redis: it serves each chunk key's slice list
// and inode attribute and counts the fetches. Tests change it WITHOUT calling
// InvalidateSliceCache — the dropped peer hook of Issue #120 item 4.
type fakeMappingRemote struct {
	mu      sync.Mutex
	slices  map[string][]SliceInfo // key "c<inode>_<chunk>"
	attr    ResidentAttr
	fail    error
	fetches map[string]int
}

func newFakeMappingRemote(r *Reader) *fakeMappingRemote {
	f := &fakeMappingRemote{slices: map[string][]SliceInfo{}, fetches: map[string]int{}}
	r.testFetchMapping = f.fetch
	return f
}

func (f *fakeMappingRemote) fetch(key string, _ uint64) ([]string, ResidentAttr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fetches[key]++
	if f.fail != nil {
		return nil, ResidentAttr{}, f.fail
	}
	items := make([]string, 0, len(f.slices[key]))
	for _, s := range f.slices[key] {
		items = append(items, encodeSliceRecord(s))
	}
	return items, f.attr, nil
}

func (f *fakeMappingRemote) set(key string, s SliceInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.slices[key] = []SliceInfo{s}
}

func (f *fakeMappingRemote) count(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fetches[key]
}

// writeSlice puts a one-block slice of n bytes filled with b on the SSD.
func writeSlice(t *testing.T, r *Reader, id uint64, n int, b byte) SliceInfo {
	t.Helper()
	writeVerifiedCacheFile(t, r.blockPath(id, 0, int64(n)), bytes.Repeat([]byte{b}, n))
	return SliceInfo{Pos: 0, SliceID: id, Size: uint32(n), Len: uint32(n)}
}

func readByte(t *testing.T, r *Reader, inode uint64, off int64) (byte, error) {
	t.Helper()
	buf := make([]byte, 64)
	_, err := r.ReadBlock(context.Background(), inode, off, buf)
	return buf[0], err
}

func TestResidentMappingDefaultMaxAge(t *testing.T) {
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	defer r.Stop()
	if got := time.Duration(r.mappingMaxAge.Load()); got != 30*time.Second {
		t.Fatalf("default mapping max age = %v, want 30s (one reconcile interval)", got)
	}
}

// C2: a teammate rewrites a file; the peer hook that would call
// InvalidateSliceCache is lost. Both slices' blocks are on the SSD and pass
// their checksums. Before the max age, the next read after the expiry kept
// serving the OLD slice forever. Now it re-reads the slice list once the
// mapping is older than the max age, and serves the new bytes.
func TestResidentSliceMapExpiresAfterDroppedHook(t *testing.T) {
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	defer r.Stop()
	const maxAge = 40 * time.Millisecond
	r.SetMappingMaxAge(maxAge)
	remote := newFakeMappingRemote(r)
	const inode = 501
	key := fmt.Sprintf("c%d_0", inode)
	oldSlice := writeSlice(t, r, 9001, 8192, 'O')
	newSlice := writeSlice(t, r, 9002, 8192, 'N')

	remote.set(key, oldSlice)
	if b, err := readByte(t, r, inode, 100); err != nil || b != 'O' {
		t.Fatalf("first read = %q, %v; want 'O'", b, err)
	}
	// The teammate's save lands in Redis; no InvalidateSliceCache arrives.
	remote.set(key, newSlice)
	if b, err := readByte(t, r, inode, 100); err != nil || b != 'O' {
		t.Fatalf("read inside the max age = %q, %v; want the cached 'O'", b, err)
	}
	if n := remote.count(key); n != 1 {
		t.Fatalf("%d fetches inside the max age, want 1 (the hot path must not ask Redis)", n)
	}
	time.Sleep(maxAge + 20*time.Millisecond)
	if b, err := readByte(t, r, inode, 100); err != nil || b != 'N' {
		t.Fatalf("read after the max age = %q, %v; want the new 'N' (stale bytes served after a dropped hook)", b, err)
	}
	if n := remote.count(key); n != 2 {
		t.Fatalf("%d fetches, want 2 (one re-read of the slice list)", n)
	}
	// The re-read mapping is fresh again: no fetch per read.
	for i := 0; i < 10; i++ {
		if b, err := readByte(t, r, inode, 100); err != nil || b != 'N' {
			t.Fatalf("read %d = %q, %v", i, b, err)
		}
	}
	if n := remote.count(key); n != 2 {
		t.Fatalf("%d fetches after the refresh, want 2", n)
	}
}

// A failed re-read misses (the NFS layer reads through FUSE) rather than
// serving the expired mapping.
func TestResidentSliceMapExpiredFetchFailureMisses(t *testing.T) {
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	defer r.Stop()
	r.SetMappingMaxAge(time.Hour)
	remote := newFakeMappingRemote(r)
	const inode = 502
	key := fmt.Sprintf("c%d_0", inode)
	remote.set(key, writeSlice(t, r, 9011, 4096, 'O'))
	if b, err := readByte(t, r, inode, 0); err != nil || b != 'O' {
		t.Fatalf("first read = %q, %v", b, err)
	}
	r.SetMappingMaxAge(time.Nanosecond)
	remote.mu.Lock()
	remote.fail = errors.New("redis: i/o timeout")
	remote.mu.Unlock()
	if _, err := readByte(t, r, inode, 0); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("expired mapping with a failing remote: err %v, want ErrCacheMiss", err)
	}
}

// When no remote read is possible (offline, or no Redis client) the expired
// mapping is still served: nothing fresher exists, and offline reads of
// cached clips must keep working. A max age <= 0 disables the expiry.
func TestResidentSliceMapServedWhenRemoteUnavailable(t *testing.T) {
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	defer r.Stop()
	r.SetMappingMaxAge(time.Nanosecond)
	remote := newFakeMappingRemote(r)
	const inode = 503
	key := fmt.Sprintf("c%d_0", inode)
	remote.set(key, writeSlice(t, r, 9021, 4096, 'O'))
	if _, err := readByte(t, r, inode, 0); err != nil {
		t.Fatal(err)
	}
	r.SetRemoteAvailable(false)
	for i := 0; i < 3; i++ {
		if b, err := readByte(t, r, inode, 0); err != nil || b != 'O' {
			t.Fatalf("offline read = %q, %v; want the cached mapping", b, err)
		}
	}
	if n := remote.count(key); n != 1 {
		t.Fatalf("offline reads fetched %d times, want 1", n)
	}
	r.SetRemoteAvailable(true)
	r.SetMappingMaxAge(0)
	if _, err := readByte(t, r, inode, 0); err != nil {
		t.Fatal(err)
	}
	if n := remote.count(key); n != 1 {
		t.Fatalf("max age 0 fetched again (%d), want expiry disabled", n)
	}

	// A reader without a Redis client (and no remote) serves what it has.
	plain := NewReader(t.TempDir(), DefaultBlockSize, nil)
	defer plain.Stop()
	plain.SetMappingMaxAge(time.Nanosecond)
	plain.sliceCache["504_0"] = []SliceInfo{writeSlice(t, plain, 9031, 4096, 'P')}
	if b, err := readByte(t, plain, 504, 0); err != nil || b != 'P' {
		t.Fatalf("no-Redis read = %q, %v", b, err)
	}
}

// When a re-read shows the file's attributes changed, the inode's other
// chunk mappings are due for a re-read too: they may be old as well.
func TestResidentSliceMapAttrChangeExpiresSiblingChunks(t *testing.T) {
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	defer r.Stop()
	r.SetMappingMaxAge(time.Hour)
	remote := newFakeMappingRemote(r)
	const inode = 505
	k0, k1 := fmt.Sprintf("c%d_0", inode), fmt.Sprintf("c%d_1", inode)
	remote.attr = ResidentAttr{Size: ChunkSize + 4096, MtimeNS: 1, Valid: true}
	remote.set(k0, writeSlice(t, r, 9041, 4096, 'A'))
	remote.set(k1, writeSlice(t, r, 9042, 4096, 'B'))
	if _, err := readByte(t, r, inode, 0); err != nil {
		t.Fatal(err)
	}
	if b, err := readByte(t, r, inode, ChunkSize); err != nil || b != 'B' {
		t.Fatalf("chunk 1 = %q, %v", b, err)
	}
	// The teammate rewrites chunk 1; chunk 0's mapping is re-read first (its
	// own expiry) and carries the new attributes.
	remote.mu.Lock()
	remote.attr = ResidentAttr{Size: ChunkSize + 4096, MtimeNS: 2, Valid: true}
	remote.mu.Unlock()
	remote.set(k1, writeSlice(t, r, 9043, 4096, 'C'))
	r.sliceMu.Lock()
	r.sliceFetched[fmt.Sprintf("%d_0", inode)] = time.Now().Add(-2 * time.Hour)
	r.sliceMu.Unlock()
	// The read whose re-read sees the new attributes misses once (the inode's
	// generation moved under it; the NFS layer reads that one through FUSE).
	if _, err := readByte(t, r, inode, 0); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("read that observed the attr change: %v, want one ErrCacheMiss", err)
	}
	if b, err := readByte(t, r, inode, 0); err != nil || b != 'A' {
		t.Fatalf("chunk 0 after the attr change = %q, %v", b, err)
	}
	if b, err := readByte(t, r, inode, ChunkSize); err != nil || b != 'C' {
		t.Fatalf("chunk 1 after the attr change = %q, %v; want the new 'C'", b, err)
	}
	if n := remote.count(k1); n != 2 {
		t.Fatalf("chunk 1 fetched %d times, want 2", n)
	}
}
