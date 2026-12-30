package cache

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func noPins() (map[uint64]struct{}, error) { return nil, nil }

// readerWithLists has two lists for each of n files, the first read longest ago.
func readerWithLists(t *testing.T, n int) *Reader {
	t.Helper()
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	t.Cleanup(r.Stop)
	r.used = map[uint64]int64{}
	start := time.Now().Add(-time.Hour)
	for i := range n {
		for c := range 2 {
			r.sliceCache[fmt.Sprintf("%d_%d", 100+i, c)] = []SliceInfo{{SliceID: 1, Size: 1, Len: 1}}
			r.sliceFetched[fmt.Sprintf("%d_%d", 100+i, c)] = time.Now() // a reconnect just compared them all
		}
		ns := start.Add(time.Duration(i) * time.Millisecond).UnixNano()
		r.used[uint64(100+i)] = ns
		if ns > r.maxUsedNS {
			r.maxUsedNS = ns
		}
	}
	return r
}

func hasFile(r *Reader, i int) bool {
	return r.HasChunkMapping(uint64(100+i), 0) && r.HasChunkMapping(uint64(100+i), 1)
}

// Only the lists of files that are not pinned are dropped, the ones that were
// read longest ago first, with the promises that rest on them. Not knowing the
// pins drops nothing.
func TestTrimMappingsKeepsPinnedAndRecentFiles(t *testing.T) {
	r := readerWithLists(t, 40)
	delete(r.used, 100) // restored from the snapshot, and not read since
	token := func(inode uint64) ResidentToken {
		return ResidentToken{reader: r, inode: inode, generation: r.generationLocked(inode)}
	}
	pinned, old, recent := token(100), token(103), token(139)
	r.trimMappings(20)
	if len(r.sliceCache) != 80 {
		t.Fatal("dropped without knowing the pins")
	}
	fail := errors.New("pin list")
	r.SetPinnedInodes(func() (map[uint64]struct{}, error) { return map[uint64]struct{}{100: {}}, fail }) // half a list
	r.trimMappings(20)
	if len(r.sliceCache) != 80 {
		t.Fatal("dropped although the pins could not be read")
	}
	fail = nil
	r.SetPinnedInodes(func() (map[uint64]struct{}, error) { return map[uint64]struct{}{100: {}, 101: {}, 102: {}}, nil })
	r.trimMappings(74)
	if len(r.sliceCache) != 80 {
		t.Fatal("dropped below the limit")
	}
	r.SetRemoteAvailable(false)
	r.trimMappings(20)
	if len(r.sliceCache) != 80 {
		t.Fatal("dropped lists that cannot be fetched again without a server")
	}
	r.SetRemoteAvailable(true)
	r.trimMappings(20)
	for i := range 40 {
		if want := i < 3 || i >= 33; hasFile(r, i) != want {
			t.Fatalf("file %d: %v, want %v", i, hasFile(r, i), want)
		}
	}
	if !pinned.Valid() || old.Valid() || !recent.Valid() {
		t.Fatalf("promises: pinned %v, old %v, recent %v", pinned.Valid(), old.Valid(), recent.Valid())
	}
}

// A file that is being read keeps its lists: one that was read a moment ago in
// any case, and before all others every file that was read later.
func TestTrimMappingsKeepsOpenFiles(t *testing.T) {
	r := readerWithLists(t, 40)
	r.SetPinnedInodes(func() (map[uint64]struct{}, error) { r.touch(100); return nil, nil })
	r.trimMappings(20)
	if !hasFile(r, 0) || hasFile(r, 1) || !hasFile(r, 39) {
		t.Fatalf("read just now %v, read long ago %v, read last %v", hasFile(r, 0), hasFile(r, 1), hasFile(r, 39))
	}
	// All of them are being read: the bound waits, the reads do not.
	r = readerWithLists(t, 40)
	for i := range 40 {
		r.touch(uint64(100 + i))
	}
	r.SetPinnedInodes(noPins)
	if r.trimMappings(20); r.mappingCount() != 80 {
		t.Fatalf("%d of 80 lists left while all files are being read", r.mappingCount())
	}
	// Reads mark their file, by both routes that use a list.
	r = readerWithLists(t, 40)
	r.binding = VolumeBinding{Version: 1}
	attr := ResidentAttr{Size: 1, MtimeNS: 1, Valid: true}
	r.attrWitness["100_0"] = attr
	if _, err := r.ResidentEOF(100, attr); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadResidentRange(101, 0, make([]byte, 1), attr); err == nil {
		t.Fatal("there is no block")
	}
	r.SetPinnedInodes(noPins)
	r.trimMappings(20)
	if !hasFile(r, 0) || !hasFile(r, 1) || hasFile(r, 2) {
		t.Fatalf("lists: %v %v %v", hasFile(r, 0), hasFile(r, 1), hasFile(r, 2))
	}
}

// The bound holds while new files keep coming, with no quiet second. Pinned lists
// do not count, and do not make each new list look at the pins again.
func TestMappingBoundHoldsWhileNewFilesKeepComing(t *testing.T) {
	keep := mappingTrimKeep
	mappingTrimKeep = 0
	t.Cleanup(func() { mappingTrimKeep = keep })
	_, attr := fileAttr(1700000000, 4096)
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	t.Cleanup(r.Stop)
	r.testFetchMapping = func(string, uint64) ([]string, ResidentAttr, error) { return []string{listOf(9)}, attr, nil }
	pins, asked := map[uint64]struct{}{}, 0
	for i := range 3000 {
		pins[uint64(1000+i)] = struct{}{}
	}
	r.SetPinnedInodes(func() (map[uint64]struct{}, error) { asked++; return pins, nil })
	const limit, files = 1024, 20000
	bound := mappingBound{limit: limit}
	for i := range files {
		if _, err := r.getSlices(t.Context(), uint64(1000+i), 0); err != nil {
			t.Fatal(err)
		}
		bound.apply(r, false)
		if n := r.mappingCount(); n > limit+len(pins)+limit/16 {
			t.Fatalf("%d lists after %d files", n, i+1)
		}
	}
	if most := files/(limit/4) + len(pins)/(limit/16); asked > most {
		t.Fatalf("looked at the pins %d times, at most %d are useful", asked, most)
	}
	for i := range 3000 {
		if !r.HasChunkMapping(uint64(1000+i), 0) {
			t.Fatal("a pin lost its list")
		}
	}
}

// The running reader applies the bound too, without waiting for a quiet second.
func TestPersistLoopTrimsUnderAStreamOfNewFiles(t *testing.T) {
	keep := mappingTrimKeep
	mappingTrimKeep = 0
	t.Cleanup(func() { mappingTrimKeep = keep })
	_, attr := fileAttr(1700000000, 4096)
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	t.Cleanup(r.Stop)
	r.testFetchMapping = func(string, uint64) ([]string, ResidentAttr, error) { return []string{listOf(9)}, attr, nil }
	r.SetPinnedInodes(noPins)
	if err := r.SetMappingSnapshotPath(filepath.Join(t.TempDir(), "mappings.snapshot")); err != nil {
		t.Fatal(err)
	}
	inode := uint64(1000)
	for ; inode < 1000+mappingMaxLists; inode++ {
		if _, err := r.getSlices(t.Context(), inode, 0); err != nil {
			t.Fatal(err)
		}
	}
	for end := time.Now().Add(20 * time.Second); r.mappingCount() > mappingMaxLists*7/8; inode++ {
		if time.Now().After(end) {
			t.Fatalf("%d lists while new files keep coming", r.mappingCount())
		}
		if _, err := r.getSlices(t.Context(), inode, 0); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond) // never a quiet second
	}
}

// Reads get in between the groups that a trim drops.
func TestTrimMappingsLetsReadersIn(t *testing.T) {
	r := readerWithLists(t, 20000)
	r.SetPinnedInodes(noPins)
	seen, started, stop, done := map[int]bool{}, make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for first := true; ; first = false {
			seen[r.mappingCount()] = true
			if first {
				close(started)
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	<-started
	r.trimMappings(8192)
	close(stop)
	<-done
	if len(seen) < 5 {
		t.Fatalf("a reader saw only these numbers of lists: %v", seen)
	}
}

// Last-use ordering survives restarts so relaunch trims cold mappings rather
// than evicting hot working-set entries at random, independent of inode order
// and immediately after relaunch (without waiting mappingTrimKeep).
func TestTrimMappingsPersistsLRUAcrossRestart(t *testing.T) {
	snap := filepath.Join(t.TempDir(), "mappings.gob")
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	r.used = map[uint64]int64{}
	// Assign timestamps in REVERSE inode order (highest inode 4099 is coldest,
	// lowest inode 100 is hottest) and within the last 500ms (< mappingTrimKeep)
	// so neither inode tie-breaking nor wall-clock age can mask the persisted
	// LRU order or the restored-not-live rule.
	start := time.Now().Add(-500 * time.Millisecond)
	for rank := range 4000 { // rank 0 = coldest, rank 3999 = hottest
		inode := uint64(4099 - rank)
		key := fmt.Sprintf("%d_0", inode)
		r.sliceCache[key] = []SliceInfo{{SliceID: inode, Size: 4096, Len: 4096}}
		r.sliceFetched[key] = time.Now()
		ns := start.Add(time.Duration(rank) * 100 * time.Microsecond).UnixNano()
		r.used[inode] = ns
		if ns > r.maxUsedNS {
			r.maxUsedNS = ns
		}
	}
	if err := r.SetMappingSnapshotPath(snap); err != nil {
		t.Fatal(err)
	}
	r.Stop() // final persist writes LastUsed

	// Relaunch immediately (with default mappingTrimKeep = 2s intact):
	// restored timestamps must order eviction without falsely marking idle
	// restored files as actively open.
	r2 := NewReader(r.cacheDir, DefaultBlockSize, nil)
	if err := r2.SetMappingSnapshotPath(snap); err != nil {
		t.Fatal(err)
	}
	// Touch cold file (rank 5 -> inode 4094) after restart -> jumps ahead.
	coldTouched := uint64(4099 - 5)
	r2.touch(coldTouched)
	// Add 100 new files -> total 4100 > 4096, trims down to 3072.
	for i := range 100 {
		inode := uint64(5000 + i)
		key := fmt.Sprintf("%d_0", inode)
		r2.sliceMu.Lock()
		r2.sliceCache[key] = []SliceInfo{{SliceID: inode, Size: 4096, Len: 4096}}
		r2.sliceFetched[key] = time.Now()
		r2.sliceMu.Unlock()
		r2.touch(inode)
	}
	r2.SetPinnedInodes(noPins)
	r2.trimMappings(4096)

	coldKept, hotKept, newKept := 0, 0, 0
	for rank := range 1000 {
		if r2.HasChunkMapping(uint64(4099-rank), 0) {
			coldKept++
		}
	}
	for rank := 3000; rank < 4000; rank++ {
		if r2.HasChunkMapping(uint64(4099-rank), 0) {
			hotKept++
		}
	}
	for i := range 100 {
		if r2.HasChunkMapping(uint64(5000+i), 0) {
			newKept++
		}
	}
	t.Logf("AFTER_B(restart_lru): total_left=%d cold_kept=%d/1000 hot_kept=%d/1000 new_kept=%d/100 touched_cold=%v",
		r2.mappingCount(), coldKept, hotKept, newKept, r2.HasChunkMapping(coldTouched, 0))
	if r2.mappingCount() != 3072 {
		t.Fatalf("total_left = %d, want 3072 (restored idle files must trim immediately)", r2.mappingCount())
	}
	if !r2.HasChunkMapping(coldTouched, 0) {
		t.Fatalf("cold file %d touched after restart was evicted", coldTouched)
	}
	if coldKept != 1 { // only touched cold file among coldest 1000
		t.Fatalf("cold_kept = %d, want 1 (only touched file)", coldKept)
	}
	if hotKept != 1000 || newKept != 100 {
		t.Fatalf("hot_kept=%d/1000 new_kept=%d/100", hotKept, newKept)
	}
	// Second restart must preserve ordering of surviving entries too.
	r2.Stop()
	r3 := NewReader(r.cacheDir, DefaultBlockSize, nil)
	t.Cleanup(r3.Stop)
	if err := r3.SetMappingSnapshotPath(snap); err != nil {
		t.Fatal(err)
	}
	hottestInode, midInode := uint64(4099-3999), uint64(4099-1500)
	if !r3.lastUse(hottestInode).After(r3.lastUse(midInode)) {
		t.Fatalf("ordering lost across second restart: hot=%v mid=%v", r3.lastUse(hottestInode), r3.lastUse(midInode))
	}
}

// Legacy v2 snapshots without LastUsed load cleanly, and backward wall-clock
// jumps across a restart preserve relative LRU ordering without stalling trim.
func TestTrimMappingsLegacyMigrationAndClockSkew(t *testing.T) {
	t.Run("legacy v2 without LastUsed", func(t *testing.T) {
		cacheDir := t.TempDir()
		snap := filepath.Join(t.TempDir(), "legacy-v2.gob")
		s := mappingSnapshot{
			Version:  mappingVersion,
			CacheDir: cacheDir,
			Entries: map[string][]SliceInfo{
				"100_0": {{SliceID: 1, Size: 4096, Len: 4096}},
				"101_0": {{SliceID: 2, Size: 4096, Len: 4096}},
				"102_0": {{SliceID: 3, Size: 4096, Len: 4096}},
				"103_0": {{SliceID: 4, Size: 4096, Len: 4096}},
			},
		}
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(s); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(snap, buf.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		r := NewReader(cacheDir, DefaultBlockSize, nil)
		t.Cleanup(r.Stop)
		if err := r.SetMappingSnapshotPath(snap); err != nil {
			t.Fatalf("legacy v2 snapshot failed to load: %v", err)
		}
		r.touch(101)
		r.SetPinnedInodes(noPins)
		r.trimMappings(2) // trims down to 1 (or keeps touched 101 + highest inode)
		if !r.HasChunkMapping(101, 0) {
			t.Fatal("touched file 101 was evicted from migrated legacy snapshot")
		}
		if r.HasChunkMapping(100, 0) {
			t.Fatal("coldest legacy file 100 was not evicted deterministically")
		}
	})

	t.Run("backward clock jump preserves order", func(t *testing.T) {
		cacheDir := t.TempDir()
		snap := filepath.Join(t.TempDir(), "skew.gob")
		future := time.Now().Add(2 * time.Hour)
		s := mappingSnapshot{
			Version:  mappingVersion,
			CacheDir: cacheDir,
			Entries:  make(map[string][]SliceInfo, 20),
			LastUsed: make(map[uint64]int64, 20),
		}
		for i := range 20 {
			s.Entries[fmt.Sprintf("%d_0", 200+i)] = []SliceInfo{{SliceID: uint64(i + 1), Size: 4096, Len: 4096}}
			s.LastUsed[uint64(200+i)] = future.Add(time.Duration(i) * time.Second).UnixNano()
		}
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(s); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(snap, buf.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		r := NewReader(cacheDir, DefaultBlockSize, nil)
		t.Cleanup(r.Stop)
		if err := r.SetMappingSnapshotPath(snap); err != nil {
			t.Fatal(err)
		}
		r.SetPinnedInodes(noPins)
		r.trimMappings(12) // target 9 left -> drops 200..210, keeps 211..219
		for i := range 20 {
			want := i >= 11
			if got := r.HasChunkMapping(uint64(200+i), 0); got != want {
				t.Fatalf("skew file %d: kept=%v, want=%v", 200+i, got, want)
			}
		}
	})
}

// Read-only touches bound snapshot write amplification: sequential reads of one
// file cause zero extra writes, and rapid reads across many files flush at most
// once per mappingTouchPersistInterval.
func TestTouchPersistBoundedWriteAmplification(t *testing.T) {
	oldInterval := mappingTouchPersistInterval
	mappingTouchPersistInterval = 80 * time.Millisecond
	t.Cleanup(func() { mappingTouchPersistInterval = oldInterval })

	snap := filepath.Join(t.TempDir(), "lru-amp.gob")
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	t.Cleanup(r.Stop)
	r.sliceMu.Lock()
	for i := range 200 {
		r.sliceCache[fmt.Sprintf("%d_0", 100+i)] = []SliceInfo{{SliceID: uint64(i + 1), Size: 4096, Len: 4096}}
	}
	r.sliceMu.Unlock()
	if err := r.SetMappingSnapshotPath(snap); err != nil {
		t.Fatal(err)
	}
	// First, many reads of the SAME file (playback) should cause at most 1 flush.
	for range 500 {
		r.touch(100)
	}
	time.Sleep(150 * time.Millisecond)
	writesAfterSame := r.mappingSnapshotWrites.Load()
	if writesAfterSame > 1 {
		t.Fatalf("sequential reads of one file caused %d snapshot writes, want <= 1", writesAfterSame)
	}
	// Next, rapid reads of 200 different files over 120 ms must still coalesce
	// into at most 2 bounded flushes, never per-touch writes.
	beforeBurst := r.mappingSnapshotWrites.Load()
	for i := range 200 {
		r.touch(uint64(100 + i))
		if i%50 == 0 {
			time.Sleep(30 * time.Millisecond)
		}
	}
	time.Sleep(120 * time.Millisecond)
	burstWrites := r.mappingSnapshotWrites.Load() - beforeBurst
	if burstWrites < 1 || burstWrites > 4 {
		t.Fatalf("200-file touch burst caused %d snapshot writes, want 1..4", burstWrites)
	}
	r.Stop()

	// Reload and confirm the burst's final ordering reached disk.
	r2 := NewReader(r.cacheDir, DefaultBlockSize, nil)
	t.Cleanup(r2.Stop)
	if err := r2.SetMappingSnapshotPath(snap); err != nil {
		t.Fatal(err)
	}
	if !r2.lastUse(299).After(r2.lastUse(100)) {
		t.Fatalf("persisted LRU missed burst order: 299=%v 100=%v", r2.lastUse(299), r2.lastUse(100))
	}
}

// settleCompared drops r.used when a file's last cached mapping is discarded,
// keeping the LRU map free of stale entries.
func TestSettleComparedCleansUpDroppedUsedEntry(t *testing.T) {
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	t.Cleanup(r.Stop)
	r.sliceCache["100_0"] = []SliceInfo{{SliceID: 1, Size: 4096, Len: 4096}}
	r.sliceCache["101_0"] = []SliceInfo{{SliceID: 2, Size: 4096, Len: 4096}}
	r.sliceCache["101_1"] = []SliceInfo{{SliceID: 3, Size: 4096, Len: 4096}}
	r.touch(100)
	r.touch(101)
	batch := []comparedMapping{
		{key: "100_0", inode: 100, slices: []SliceInfo{{SliceID: 1, Size: 4096, Len: 4096}}, differs: true},
		{key: "101_0", inode: 101, slices: []SliceInfo{{SliceID: 2, Size: 4096, Len: 4096}}, differs: true},
	}
	r.settleCompared(batch, time.Now())
	if !r.lastUse(100).IsZero() {
		t.Fatalf("discarded inode 100 kept stale used entry: %v", r.lastUse(100))
	}
	if r.lastUse(101).IsZero() {
		t.Fatal("inode 101 with remaining chunk 101_1 lost its used entry")
	}
}

// legacyV2MappingSnapshot matches the original v2 mappingSnapshot layout
// without LastUsed to verify forward/backward gob wire compatibility.
type legacyV2MappingSnapshot struct {
	Version  uint32
	Binding  VolumeBinding
	CacheDir string
	Entries  map[string][]SliceInfo
	Attrs    map[string]ResidentAttr
}

func TestMappingSnapshotCorruptTruncatedAndDowngrade(t *testing.T) {
	t.Run("corrupt bytes fail closed and delete snapshot", func(t *testing.T) {
		snap := filepath.Join(t.TempDir(), "corrupt.gob")
		if err := os.WriteFile(snap, []byte("not-a-valid-gob-\xff\xfe\xfd"), 0o600); err != nil {
			t.Fatal(err)
		}
		r := NewReader(t.TempDir(), DefaultBlockSize, nil)
		t.Cleanup(r.Stop)
		err := r.SetMappingSnapshotPath(snap)
		if err == nil || errors.Is(err, ErrMappingIdentity) {
			t.Fatalf("corrupt gob error = %v, want non-identity decode error", err)
		}
		if _, statErr := os.Stat(snap); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("corrupt snapshot was not removed: statErr=%v", statErr)
		}
	})

	t.Run("truncated snapshot fails closed at multiple cut offsets", func(t *testing.T) {
		cacheDir := t.TempDir()
		snap := filepath.Join(t.TempDir(), "good.gob")
		r := NewReader(cacheDir, DefaultBlockSize, nil)
		r.sliceCache["100_0"] = []SliceInfo{{SliceID: 1, Size: 4096, Len: 4096}}
		r.sliceCache["101_0"] = []SliceInfo{{SliceID: 2, Size: 4096, Len: 4096}}
		r.touch(100)
		r.touch(101)
		if err := r.SetMappingSnapshotPath(snap); err != nil {
			t.Fatal(err)
		}
		r.Stop()
		raw, err := os.ReadFile(snap)
		if err != nil {
			t.Fatal(err)
		}
		for _, cut := range []int{1, len(raw) / 3, len(raw) / 2, len(raw) - 1} {
			trunc := filepath.Join(t.TempDir(), fmt.Sprintf("trunc-%d.gob", cut))
			if err := os.WriteFile(trunc, raw[:cut], 0o600); err != nil {
				t.Fatal(err)
			}
			r2 := NewReader(cacheDir, DefaultBlockSize, nil)
			err := r2.SetMappingSnapshotPath(trunc)
			r2.Stop()
			if err == nil {
				t.Fatalf("truncated snapshot (cut=%d/%d) unexpectedly loaded", cut, len(raw))
			}
		}
	})

	t.Run("v1 snapshot rejected with ErrMappingIdentity and preserved", func(t *testing.T) {
		cacheDir := t.TempDir()
		snap := filepath.Join(t.TempDir(), "v1.gob")
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(legacyV2MappingSnapshot{
			Version:  1,
			CacheDir: cacheDir,
			Entries:  map[string][]SliceInfo{"100_0": {{SliceID: 1, Size: 4096, Len: 4096}}},
		}); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(snap, buf.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		r := NewReader(cacheDir, DefaultBlockSize, nil)
		t.Cleanup(r.Stop)
		err := r.SetMappingSnapshotPath(snap)
		if !errors.Is(err, ErrMappingIdentity) {
			t.Fatalf("v1 snapshot err = %v, want ErrMappingIdentity", err)
		}
		if _, statErr := os.Stat(snap); statErr != nil {
			t.Fatalf("v1 snapshot was deleted despite ErrMappingIdentity: %v", statErr)
		}
	})

	t.Run("v2-with-LastUsed downgrades cleanly to legacy v2 decoder", func(t *testing.T) {
		cacheDir := t.TempDir()
		snap := filepath.Join(t.TempDir(), "v2-new.gob")
		r := NewReader(cacheDir, DefaultBlockSize, nil)
		attr := ResidentAttr{Size: 4096, MtimeNS: 1700000000, Valid: true}
		r.sliceCache["100_0"] = []SliceInfo{{SliceID: 1, Size: 4096, Len: 4096}}
		r.attrWitness["100_0"] = attr
		r.touch(100)
		if err := r.SetMappingSnapshotPath(snap); err != nil {
			t.Fatal(err)
		}
		r.Stop()

		raw, err := os.ReadFile(snap)
		if err != nil {
			t.Fatal(err)
		}
		var downgraded legacyV2MappingSnapshot
		if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(&downgraded); err != nil {
			t.Fatalf("legacy v2 decoder failed on snapshot with LastUsed: %v", err)
		}
		if downgraded.Version != 2 || len(downgraded.Entries["100_0"]) != 1 || downgraded.Attrs["100_0"] != attr {
			t.Fatalf("downgraded snapshot mismatch: %+v", downgraded)
		}
	})
}

func TestMappingSnapshotExtremeClockValuesAndGhostInodes(t *testing.T) {
	cacheDir := t.TempDir()
	snap := filepath.Join(t.TempDir(), "extreme.gob")
	s := mappingSnapshot{
		Version:  mappingVersion,
		CacheDir: cacheDir,
		Entries: map[string][]SliceInfo{
			"100_0": {{SliceID: 1, Size: 4096, Len: 4096}},
			"101_0": {{SliceID: 2, Size: 4096, Len: 4096}},
			"102_0": {{SliceID: 3, Size: 4096, Len: 4096}},
		},
		LastUsed: map[uint64]int64{
			100: -500,
			101: 0,
			102: math.MaxInt64 - 10,
			999: time.Now().UnixNano(),
		},
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(s); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(snap, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	r := NewReader(cacheDir, DefaultBlockSize, nil)
	t.Cleanup(r.Stop)
	if err := r.SetMappingSnapshotPath(snap); err != nil {
		t.Fatal(err)
	}
	if !r.lastUse(999).IsZero() {
		t.Fatalf("ghost inode 999 leaked into r.used: %v", r.lastUse(999))
	}
	if !r.lastUse(100).IsZero() || !r.lastUse(101).IsZero() {
		t.Fatalf("invalid timestamps restored: 100=%v 101=%v", r.lastUse(100), r.lastUse(101))
	}
	if r.lastUse(102).After(time.Now().Add(time.Second)) {
		t.Fatalf("future timestamp not shifted: %v", r.lastUse(102))
	}
}

// A runtime backward wall-clock jump (e.g. NTP step after restore) must keep
// trimMappings strictly ordered so newly read hot files are never evicted ahead
// of older restored entries.
func TestTrimMappingsRuntimeBackwardClockStepPreservesHotFile(t *testing.T) {
	now := time.Now()
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	t.Cleanup(r.Stop)
	r.sliceMu.Lock()
	for _, ino := range []uint64{100, 101, 102, 103} {
		r.sliceCache[fmt.Sprintf("%d_0", ino)] = []SliceInfo{{SliceID: ino, Size: 4096, Len: 4096}}
	}
	// Simulate restored entries whose wall clock is 5 minutes ahead of a later
	// backward NTP jump (as happens when restoreLastUsedLocked ran before NTP).
	r.usedMu.Lock()
	r.used = map[uint64]int64{
		100: now.Add(5 * time.Minute).UnixNano(),
		101: now.Add(5*time.Minute + time.Second).UnixNano(),
		102: now.Add(5*time.Minute + 2*time.Second).UnixNano(),
	}
	r.maxUsedNS = r.used[102]
	r.usedMu.Unlock()
	r.sliceMu.Unlock()

	oldKeep := mappingTrimKeep
	mappingTrimKeep = 0
	t.Cleanup(func() { mappingTrimKeep = oldKeep })

	r.touch(103)
	if r.lastUseNS(103) <= r.lastUseNS(102) {
		t.Fatalf("live touch 103 (%d) did not sort newer than restored 102 (%d) after backward clock step",
			r.lastUseNS(103), r.lastUseNS(102))
	}
	r.SetPinnedInodes(noPins)
	r.trimMappings(2) // target 1 left -> must keep newly touched 103
	if !r.HasChunkMapping(103, 0) {
		t.Fatalf("newly touched hot file 103 was evicted ahead of restored 102 (103=%d, 102=%d)",
			r.lastUseNS(103), r.lastUseNS(102))
	}
	if r.HasChunkMapping(102, 0) {
		t.Fatalf("older restored file 102 survived over newly touched 103")
	}
}

func TestMappingTrimConcurrentTouchTrimInvalidatePersistRace(t *testing.T) {
	oldInterval := mappingTouchPersistInterval
	mappingTouchPersistInterval = 10 * time.Millisecond
	t.Cleanup(func() { mappingTouchPersistInterval = oldInterval })
	oldKeep := mappingTrimKeep
	mappingTrimKeep = 5 * time.Millisecond
	t.Cleanup(func() { mappingTrimKeep = oldKeep })

	snap := filepath.Join(t.TempDir(), "race.gob")
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	t.Cleanup(r.Stop)
	r.SetPinnedInodes(func() (map[uint64]struct{}, error) {
		return map[uint64]struct{}{100: {}, 101: {}}, nil
	})
	if err := r.SetMappingSnapshotPath(snap); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				ino := uint64(100 + (id*100+i)%300)
				key := fmt.Sprintf("%d_0", ino)
				r.sliceMu.Lock()
				r.publishMappingLockedWithTouch(ino, key, []SliceInfo{{SliceID: ino, Size: 4096, Len: 4096}}, ResidentAttr{Size: 4096, MtimeNS: 1, Valid: true}, time.Now(), i%2 == 0)
				r.sliceMu.Unlock()
			}
		}(g)
	}
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				r.touch(uint64(100 + (id*50+i)%300))
			}
		}(g)
	}
	wg.Add(3)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			r.trimMappings(80)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			r.InvalidateSliceCache(uint64(105 + i%200))
			time.Sleep(time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = r.FlushMappingSnapshot()
			time.Sleep(5 * time.Millisecond)
		}
	}()

	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()
	r.Stop()

	r2 := NewReader(r.cacheDir, DefaultBlockSize, nil)
	t.Cleanup(r2.Stop)
	if err := r2.SetMappingSnapshotPath(snap); err != nil {
		t.Fatalf("final snapshot after race stress failed to reload: %v", err)
	}
}
