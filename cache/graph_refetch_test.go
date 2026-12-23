package cache

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

// Only the lists of files that are not pinned are dropped, the oldest first,
// with the promises that rest on them. Not knowing the pins drops nothing.
func TestTrimMappingsKeepsPinnedAndRecentFiles(t *testing.T) {
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	defer r.Stop()
	now := time.Now()
	for i := range 40 { // file i: two lists, read i seconds after the start
		for c := range 2 {
			key := fmt.Sprintf("%d_%d", 100+i, c)
			r.sliceCache[key] = []SliceInfo{{SliceID: 1, Size: 1, Len: 1}}
			r.sliceFetched[key] = now.Add(time.Duration(i) * time.Second)
		}
	}
	delete(r.sliceFetched, "100_0") // restored from the snapshot: no time at all
	delete(r.sliceFetched, "100_1")
	token := func(inode uint64) ResidentToken {
		return ResidentToken{reader: r, inode: inode, generation: r.generationLocked(inode)}
	}
	pinned, old, recent := token(100), token(103), token(139)
	r.trimMappings(20)
	if len(r.sliceCache) != 80 {
		t.Fatal("dropped without knowing the pins")
	}
	fail := errors.New("pin list")
	r.SetPinnedInodes(func() (map[uint64]struct{}, error) { return nil, fail })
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
	r.trimMappings(20)
	for i := range 40 {
		_, first := r.sliceCache[fmt.Sprintf("%d_0", 100+i)]
		_, second := r.sliceCache[fmt.Sprintf("%d_1", 100+i)]
		if want := i < 3 || i >= 33; first != want || second != want {
			t.Fatalf("file %d: lists %v %v, want %v", i, first, second, want)
		}
	}
	if !pinned.Valid() || old.Valid() || !recent.Valid() {
		t.Fatalf("promises: pinned %v, old %v, recent %v", pinned.Valid(), old.Valid(), recent.Valid())
	}
}
