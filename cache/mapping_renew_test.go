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
			r, h, _ := dueReader(t, 100)
			for i := range 100 {
				if err := r.RenewMappings(uint64(100+file(i)), 0, 0, time.Second); err != nil {
					t.Fatal(err)
				}
				if list := r.sliceCache[fmt.Sprintf("%d_0", 100+file(i))]; list[0].SliceID != 10 {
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
	r, h, server := dueReader(t, 6)
	server["101_0"] = changed // a neighbour that a teammate wrote again
	server["102_0"] = ""      // and one that is gone
	token := func(inode uint64) ResidentToken {
		return ResidentToken{reader: r, inode: inode, generation: r.generationLocked(inode)}
	}
	same, other, gone := token(100), token(101), token(102)
	h.during = func() { // while the answer is under way
		r.InvalidateSliceCache(103)
		r.sliceMu.Lock()
		r.publishMappingLocked(104, "104_0", []SliceInfo{{SliceID: 11, Size: 4096, Len: 4096}}, r.inodeAttr[104], time.Now())
		r.sliceMu.Unlock()
	}
	if err := r.RenewMappings(100, 0, 0, time.Second); err != nil {
		t.Fatal(err)
	}
	if !same.Valid() || other.Valid() || gone.Valid() {
		t.Fatalf("promises: same %v, changed %v, gone %v", same.Valid(), other.Valid(), gone.Valid())
	}
	if r.HasChunkMapping(103, 0) {
		t.Fatal("a list that was dropped meanwhile came back")
	}
	if got := r.sliceCache["104_0"][0].SliceID; got != 11 {
		t.Fatalf("slice %d replaced the newer list", got)
	}
	if err := r.RenewMappings(100, 0, 0, time.Second); err != nil || h.trips != 1 {
		t.Fatalf("asked again about a young list: %d trips, %v", h.trips, err)
	}
	// A list that is not there is the read's own miss, and no question.
	if err := r.RenewMappings(4242, 0, 0, time.Second); err != nil || h.trips != 1 {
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
	r, _, _ = dueReader(t, 1)
	r.renewSlot <- struct{}{} // another question hangs
	if err := r.RenewMappings(100, 0, 0, 20*time.Millisecond); err == nil {
		t.Fatal("waited for ever, or used the old list")
	}
	r.SetRemoteAvailable(false)
	if err := r.RenewMappings(100, 0, 0, 20*time.Millisecond); err != nil {
		t.Fatalf("without a server: %v", err)
	}
}
