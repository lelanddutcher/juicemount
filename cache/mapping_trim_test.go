package cache

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func noPins() (map[uint64]struct{}, error) { return nil, nil }

// readerWithLists has two lists for each of n files, the first read longest ago.
func readerWithLists(t *testing.T, n int) *Reader {
	t.Helper()
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	t.Cleanup(r.Stop)
	r.used = map[uint64]time.Time{}
	start := time.Now().Add(-time.Hour)
	for i := range n {
		for c := range 2 {
			r.sliceCache[fmt.Sprintf("%d_%d", 100+i, c)] = []SliceInfo{{SliceID: 1, Size: 1, Len: 1}}
			r.sliceFetched[fmt.Sprintf("%d_%d", 100+i, c)] = time.Now() // a reconnect just compared them all
		}
		r.used[uint64(100+i)] = start.Add(time.Duration(i) * time.Millisecond)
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
