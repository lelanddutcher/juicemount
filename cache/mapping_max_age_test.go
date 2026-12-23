package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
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
	r.SetMappingMaxAge(time.Hour)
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
	// Two hours pass. A real wait needs a short max age, and a slow machine
	// then passes that age again in the ten reads below.
	r.sliceMu.Lock()
	r.sliceFetched[fmt.Sprintf("%d_0", inode)] = time.Now().Add(-2 * time.Hour)
	r.sliceMu.Unlock()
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

// An unchanged TTL re-read refreshes sliceFetched (timestamped before the
// round trip) without scheduling a snapshot rewrite; a changed slice list or
// attribute does schedule persistence.
func TestResidentSliceMapUnchangedRefreshSkipsPersist(t *testing.T) {
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	defer r.Stop()
	persistCh := make(chan struct{}, 1)
	r.mappingPersist = persistCh
	r.SetMappingMaxAge(time.Hour)

	const inode = 506
	cacheKey := fmt.Sprintf("%d_0", inode)
	redisKey := "c" + cacheKey
	sliceA := writeSlice(t, r, 9101, 4096, 'A')
	sliceB := writeSlice(t, r, 9102, 4096, 'B')

	var mu sync.Mutex
	curSlice := sliceA
	curAttr := ResidentAttr{Size: 4096, MtimeNS: 100, Valid: true}
	var fetchDelay time.Duration
	var fetchDoneAt time.Time
	var fetches int
	r.testFetchMapping = func(key string, _ uint64) ([]string, ResidentAttr, error) {
		mu.Lock()
		delay := fetchDelay
		s := curSlice
		a := curAttr
		fetches++
		mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		mu.Lock()
		fetchDoneAt = time.Now()
		mu.Unlock()
		return []string{encodeSliceRecord(s)}, a, nil
	}
	drainPersist := func() bool {
		select {
		case <-persistCh:
			return true
		default:
			return false
		}
	}

	// Initial miss inserts a new entry and MUST schedule persistence.
	if b, err := readByte(t, r, inode, 0); err != nil || b != 'A' {
		t.Fatalf("initial read = %q, %v; want 'A'", b, err)
	}
	if !drainPersist() {
		t.Fatal("initial mapping insert did not schedule snapshot persistence")
	}

	// Expire the entry and simulate a slow round trip with identical slices+attr.
	staleAt := time.Now().Add(-2 * time.Hour)
	r.sliceMu.Lock()
	r.sliceFetched[cacheKey] = staleAt
	r.sliceMu.Unlock()
	mu.Lock()
	fetchDelay = 25 * time.Millisecond
	mu.Unlock()

	beforeRefresh := time.Now()
	if b, err := readByte(t, r, inode, 0); err != nil || b != 'A' {
		t.Fatalf("unchanged refresh read = %q, %v; want 'A'", b, err)
	}
	if drainPersist() {
		t.Fatal("unchanged TTL refresh scheduled a snapshot rewrite")
	}
	r.sliceMu.RLock()
	refreshedAt := r.sliceFetched[cacheKey]
	r.sliceMu.RUnlock()
	mu.Lock()
	doneAt := fetchDoneAt
	nFetches := fetches
	fetchDelay = 0
	mu.Unlock()
	if nFetches != 2 {
		t.Fatalf("fetches = %d, want 2", nFetches)
	}
	if !refreshedAt.After(staleAt) || refreshedAt.Before(beforeRefresh) {
		t.Fatalf("sliceFetched = %v, want refreshed after %v", refreshedAt, beforeRefresh)
	}
	if refreshedAt.After(doneAt) {
		t.Fatalf("sliceFetched (%v) recorded after fetch completed (%v); want before round trip", refreshedAt, doneAt)
	}
	_ = redisKey

	// Changed slice list MUST schedule persistence.
	mu.Lock()
	curSlice = sliceB
	mu.Unlock()
	r.sliceMu.Lock()
	r.sliceFetched[cacheKey] = staleAt
	r.sliceMu.Unlock()
	if b, err := readByte(t, r, inode, 0); err != nil || b != 'B' {
		t.Fatalf("changed slice read = %q, %v; want 'B'", b, err)
	}
	if !drainPersist() {
		t.Fatal("changed slice list did not schedule snapshot persistence")
	}

	// Changed attr with identical slices MUST schedule persistence.
	mu.Lock()
	curAttr = ResidentAttr{Size: 4096, MtimeNS: 200, Valid: true}
	mu.Unlock()
	r.sliceMu.Lock()
	r.sliceFetched[cacheKey] = staleAt
	r.sliceMu.Unlock()
	if _, err := readByte(t, r, inode, 0); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("attr-change read = %v, want one ErrCacheMiss", err)
	}
	if !drainPersist() {
		t.Fatal("changed attr did not schedule snapshot persistence")
	}
}

// Snapshot-restored mappings start with zero sliceFetched, so online reads
// re-read the slice list immediately rather than trusting a pre-restart map
// for another mappingMaxAge, while offline reads still serve the snapshot.
func TestResidentSnapshotRestoredMappingsExpireOnline(t *testing.T) {
	cacheDir := t.TempDir()
	snapshotPath := filepath.Join(t.TempDir(), "cache-mappings.gob")
	const inode = 510
	cacheKey := fmt.Sprintf("%d_0", inode)
	redisKey := "c" + cacheKey

	first := NewReader(cacheDir, DefaultBlockSize, nil)
	if err := first.SetMappingSnapshotPath(snapshotPath); err != nil {
		t.Fatalf("configure first snapshot: %v", err)
	}
	oldSlice := writeSlice(t, first, 9201, 4096, 'O')
	newSlice := writeSlice(t, first, 9202, 4096, 'N')
	first.sliceMu.Lock()
	first.sliceCache[cacheKey] = []SliceInfo{oldSlice}
	first.sliceMu.Unlock()
	first.scheduleMappingPersist()
	first.Stop()

	// Offline: restored snapshot still serves the cached bytes without a remote.
	offline := NewReader(cacheDir, DefaultBlockSize, nil)
	if err := offline.SetMappingSnapshotPath(snapshotPath); err != nil {
		t.Fatalf("restore offline snapshot: %v", err)
	}
	defer offline.Stop()
	offline.SetRemoteAvailable(false)
	if b, err := readByte(t, offline, inode, 0); err != nil || b != 'O' {
		t.Fatalf("offline restored read = %q, %v; want 'O'", b, err)
	}

	// Online: restored snapshot starts expired and fetches the fresh mapping immediately.
	online := NewReader(cacheDir, DefaultBlockSize, nil)
	if err := online.SetMappingSnapshotPath(snapshotPath); err != nil {
		t.Fatalf("restore online snapshot: %v", err)
	}
	defer online.Stop()
	online.sliceMu.RLock()
	restoredFetched := online.sliceFetched[cacheKey]
	online.sliceMu.RUnlock()
	if !restoredFetched.IsZero() {
		t.Fatalf("restored sliceFetched = %v, want zero (due for remote re-read)", restoredFetched)
	}
	remote := newFakeMappingRemote(online)
	remote.set(redisKey, newSlice)
	if b, err := readByte(t, online, inode, 0); err != nil || b != 'N' {
		t.Fatalf("online restored read = %q, %v; want fresh 'N'", b, err)
	}
	if n := remote.count(redisKey); n != 1 {
		t.Fatalf("online restored fetch count = %d, want 1", n)
	}
}

// Local-only resident paths (ReadResidentRange, ResidentEOF, ExportContentGraph)
// are authorized by the mirror's expected attribute witness and continue serving
// past mappingMaxAge without hitting Redis.
func TestResidentReadPathsIgnoreMappingMaxAge(t *testing.T) {
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	defer r.Stop()
	r.binding = VolumeBinding{
		Version:   1,
		Backend:   strings.Repeat("a", 64),
		UUID:      "ttl-resident-test",
		BlockSize: DefaultBlockSize,
	}
	r.SetMappingMaxAge(time.Nanosecond)
	remote := newFakeMappingRemote(r)
	const inode = 511
	cacheKey := fmt.Sprintf("%d_0", inode)
	redisKey := "c" + cacheKey
	attr := ResidentAttr{Size: 4096, MtimeNS: 555, Valid: true}
	remote.attr = attr
	remote.set(redisKey, writeSlice(t, r, 9301, 4096, 'R'))

	if b, err := readByte(t, r, inode, 0); err != nil || b != 'R' {
		t.Fatalf("warm read = %q, %v; want 'R'", b, err)
	}
	r.sliceMu.Lock()
	r.sliceFetched[cacheKey] = time.Now().Add(-time.Hour)
	r.sliceMu.Unlock()

	buf := make([]byte, 4096)
	tok, err := r.ReadResidentRange(inode, 0, buf, attr)
	if err != nil || !tok.Valid() || buf[0] != 'R' {
		t.Fatalf("ReadResidentRange past max age: err=%v valid=%v b=%q", err, tok.Valid(), buf[0])
	}
	eofTok, err := r.ResidentEOF(inode, attr)
	if err != nil || !eofTok.Valid() {
		t.Fatalf("ResidentEOF past max age: err=%v valid=%v", err, eofTok.Valid())
	}
	graph, err := r.ExportContentGraph(inode, attr)
	if err != nil || !graph.Token.Valid() {
		t.Fatalf("ExportContentGraph past max age: err=%v valid=%v", err, graph.Token.Valid())
	}
	if n := remote.count(redisKey); n != 1 {
		t.Fatalf("local resident paths triggered %d remote fetches, want 1 (warm only)", n)
	}
}

type revalidateStubHook struct {
	mu      sync.Mutex
	lists   map[string][]string
	batches atomic.Int32
	single  atomic.Int32
}

func (h *revalidateStubHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *revalidateStubHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.single.Add(1)
		if ssc, ok := cmd.(*redis.StringSliceCmd); ok && cmd.Name() == "lrange" && len(cmd.Args()) >= 2 {
			key, _ := cmd.Args()[1].(string)
			h.mu.Lock()
			vals := append([]string(nil), h.lists[key]...)
			h.mu.Unlock()
			ssc.SetVal(vals)
			return nil
		}
		return next(ctx, cmd)
	}
}

func (h *revalidateStubHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.batches.Add(1)
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, cmd := range cmds {
			if ssc, ok := cmd.(*redis.StringSliceCmd); ok && cmd.Name() == "lrange" && len(cmd.Args()) >= 2 {
				key, _ := cmd.Args()[1].(string)
				ssc.SetVal(append([]string(nil), h.lists[key]...))
			}
		}
		return nil
	}
}

// RevalidateMappings confirms cached entries against Redis and refreshes
// sliceFetched so the next read serves from RAM without an extra round trip.
func TestResidentRevalidateMappingsRefreshesFetchedAt(t *testing.T) {
	const inode = 512
	cacheKey := fmt.Sprintf("%d_0", inode)
	redisKey := "c" + cacheKey

	hook := &revalidateStubHook{lists: map[string][]string{}}
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	rdb.AddHook(hook)
	t.Cleanup(func() { _ = rdb.Close() })

	r := NewReader(t.TempDir(), DefaultBlockSize, rdb)
	defer r.Stop()
	r.SetMappingMaxAge(time.Hour)
	slice := writeSlice(t, r, 9401, 4096, 'V')
	hook.lists[redisKey] = []string{encodeSliceRecord(slice)}

	// Simulate an expired / snapshot-restored entry (missing sliceFetched).
	r.sliceMu.Lock()
	r.sliceCache[cacheKey] = []SliceInfo{slice}
	if _, ok := r.servableSlicesLocked(cacheKey, time.Now()); ok {
		r.sliceMu.Unlock()
		t.Fatal("precondition: entry without sliceFetched should be expired online")
	}
	r.sliceMu.Unlock()

	before := time.Now()
	kept, discarded, err := r.RevalidateMappings(context.Background())
	if err != nil {
		t.Fatalf("RevalidateMappings: %v", err)
	}
	if kept != 1 || discarded != 0 {
		t.Fatalf("RevalidateMappings = kept %d discarded %d, want 1/0", kept, discarded)
	}
	r.sliceMu.RLock()
	fetched := r.sliceFetched[cacheKey]
	_, servable := r.servableSlicesLocked(cacheKey, time.Now())
	r.sliceMu.RUnlock()
	if fetched.IsZero() || fetched.Before(before) {
		t.Fatalf("sliceFetched after RevalidateMappings = %v, want >= %v", fetched, before)
	}
	if !servable {
		t.Fatal("revalidated mapping should be servable from RAM")
	}
	if b, err := readByte(t, r, inode, 0); err != nil || b != 'V' {
		t.Fatalf("read after RevalidateMappings = %q, %v; want 'V'", b, err)
	}
	if got := hook.single.Load(); got != 0 {
		t.Fatalf("read after RevalidateMappings made %d single Redis fetches, want 0", got)
	}
}
