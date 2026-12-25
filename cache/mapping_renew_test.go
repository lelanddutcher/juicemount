package cache

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

// dueReader has one list for each of n small files, read in this order more than
// 30 s ago. The server has slice 10 for file 100+i.
func dueReader(t *testing.T, n int) (*Reader, *answerHook, map[string]string) {
	t.Helper()
	raw, attr := fileAttr(1700000000, 4096)
	server := map[string]string{}
	h := &answerHook{}
	h.answer = func(key string, _ int) (string, string) { return server[key], listOf(10) }
	r := boundReader(t, h)
	for i := range n {
		key := fmt.Sprintf("%d_0", 100+i)
		server[key] = raw
		r.sliceCache[key] = []SliceInfo{{SliceID: 9, Size: 4096, Len: 4096}}
		r.sliceFetched[key] = time.Now().Add(-time.Hour + time.Duration(i)*time.Second)
		r.attrWitness[key] = attr
		r.inodeAttr[uint64(100+i)] = attr
	}
	return r, h, server
}

// A folder of small files that is opened again costs a few round trips, not one
// for each file, in whatever order.
func TestRenewMappingsAsksForNeighboursToo(t *testing.T) {
	for name, file := range map[string]func(int) int{
		"the same order":   func(i int) int { return i },
		"from the end":     func(i int) int { return 99 - i },
		"in some disorder": func(i int) int { return i * 37 % 100 },
	} {
		t.Run(name, func(t *testing.T) {
			r, h, server := dueReader(t, 100)
			h.answer = func(key string, _ int) (string, string) { return server[key], listOf(9) }
			for i := range 100 {
				if err := r.RenewMappings(uint64(100+file(i)), 0, 0, time.Second); err != nil {
					t.Fatal(err)
				}
				if r.mappingsDue(uint64(100+file(i)), 0, 0) {
					t.Fatalf("file %d still has the old list", file(i))
				}
			}
			if h.trips > 4 || len(h.asked) != 100 {
				t.Fatalf("%d round trips, %d lists", h.trips, len(h.asked))
			}
		})
	}
}

// What the answer does to each list.
func TestRenewMappingsPublishesOnlyWhatItKnows(t *testing.T) {
	changed, _ := fileAttr(1700000500, 4096)
	r, h, server := dueReader(t, 7)
	server["101_0"] = changed // a neighbour that a teammate wrote again
	server["102_0"] = ""      // and one that is gone
	h.answer = func(key string, _ int) (string, string) {
		if key == "106_0" {
			return server[key], listOf(9) // nothing changed
		}
		return server[key], listOf(10) // 100 and 105: a compaction, the date stays
	}
	token := func(inode uint64) ResidentToken {
		return ResidentToken{reader: r, inode: inode, generation: r.generationLocked(inode)}
	}
	read, other, gone, compacted, same := token(100), token(101), token(102), token(105), token(106)
	h.during = func() { // while the answer is under way
		r.InvalidateSliceCache(103)
		r.sliceMu.Lock()
		r.publishMappingLocked(104, "104_0", []SliceInfo{{SliceID: 11, Size: 4096, Len: 4096}}, r.inodeAttr[104], time.Now())
		r.sliceMu.Unlock()
	}
	if err := r.RenewMappings(100, 0, 0, time.Second); err != nil {
		t.Fatal(err)
	}
	if read.Valid() || other.Valid() || gone.Valid() || !compacted.Valid() || !same.Valid() {
		t.Fatalf("promises: read %v, changed %v, gone %v, compacted %v, same %v",
			read.Valid(), other.Valid(), gone.Valid(), compacted.Valid(), same.Valid())
	}
	if r.HasChunkMapping(103, 0) {
		t.Fatal("a list that was dropped meanwhile came back")
	}
	for key, want := range map[string]uint64{"100_0": 10, "104_0": 11, "105_0": 9, "106_0": 9} {
		if got := r.sliceCache[key][0].SliceID; got != want {
			t.Fatalf("%s: slice %d, want %d", key, got, want)
		}
	}
	if r.mappingsDue(106, 0, 0) || !r.mappingsDue(105, 0, 0) {
		t.Fatal("the unchanged list must be young, and the neighbour's former list still due")
	}
	if err := r.RenewMappings(100, 0, 0, time.Second); err != nil || h.trips != 1 {
		t.Fatalf("asked again about a young list: %d trips, %v", h.trips, err)
	}
	// Its own read takes the new list.
	if err := r.RenewMappings(105, 0, 0, time.Second); err != nil || r.sliceCache["105_0"][0].SliceID != 10 || compacted.Valid() {
		t.Fatalf("the compacted file's own read: slice %d, promise %v, %v", r.sliceCache["105_0"][0].SliceID, compacted.Valid(), err)
	}
	// A list that is not there is the read's own miss, and no question.
	if err := r.RenewMappings(4242, 0, 0, time.Second); err != nil || h.trips != 2 {
		t.Fatalf("%d trips, %v", h.trips, err)
	}
}

// With no usable answer the old list is not vouched for; with no server at all
// there is nothing better, and the read goes on as before.
func TestRenewMappingsWithoutAnAnswer(t *testing.T) {
	r, h, _ := dueReader(t, 1)
	h.answer = func(string, int) (string, string) { return "", "not a list" }
	if err := r.RenewMappings(100, 0, 0, time.Second); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("an answer that makes no sense: %v", err)
	}
	r, h, _ = dueReader(t, 1)
	h.during = func() { r.SetRemoteAvailable(false); r.SetRemoteAvailable(true) }
	if err := r.RenewMappings(100, 0, 0, time.Second); err == nil || r.sliceCache["100_0"][0].SliceID != 9 {
		t.Fatalf("an answer from before the link was lost: %v", err)
	}
	r, h, _ = dueReader(t, 1)
	hang := make(chan struct{})
	defer close(hang)
	h.answer = func(string, int) (string, string) { <-hang; return "", listOf(9) }
	if err := r.RenewMappings(100, 0, 0, 20*time.Millisecond); err == nil {
		t.Fatal("waited for ever, or used the old list")
	}
	r.SetRemoteAvailable(false)
	if err := r.RenewMappings(100, 0, 0, 20*time.Millisecond); err != nil {
		t.Fatalf("without a server: %v", err)
	}
}
