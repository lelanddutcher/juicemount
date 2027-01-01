package metadata

import (
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// A library above the RAM bound opens with exactly the directories, the pinned
// files and the newest files in RAM, and serves the others from SQLite.
func TestOpenReadsOnlyWhatFitsInRAM(t *testing.T) {
	db := filepath.Join(t.TempDir(), "mirror.db")
	s, err := Open(db)
	if err != nil {
		t.Fatal(err)
	}
	// f0..f3 share one time, which is where the cut falls; f9 is the newest.
	entries := []*Entry{MakeEntry("d", true, 0, time.Unix(1, 0), 2)}
	for i := 0; i < 10; i++ {
		at := time.Unix(1_700_000_000+int64(max(i, 3)), 0)
		entries = append(entries, MakeEntry(fmt.Sprintf("d/f%d", i), false, 7, at, uint64(10+i)))
	}
	if err := s.BulkInsert(entries, len(entries)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenWithMaxCacheSize(db, 9) // the folder and 8 files
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	s.mu.RLock()
	resident, shadows := len(s.pathCache), len(s.recentlyEvicted)
	newer := 0
	for i := 4; i < 10; i++ {
		if s.pathCache[fmt.Sprintf("d/f%d", i)] != nil {
			newer++
		}
	}
	s.mu.RUnlock()
	if resident != 9 || newer != 6 || shadows != 0 {
		t.Fatalf("resident=%d newer=%d shadows=%d, want 9, 6 and 0", resident, newer, shadows)
	}
	for i := 0; i < 10; i++ {
		p := fmt.Sprintf("d/f%d", i)
		if e := s.LookupByPath(p); e == nil || s.LookupByInode(uint64(10+i)) == nil {
			t.Fatalf("%s is not served after the bounded open", p)
		}
	}
	if kids, err := s.ListChildrenForReadDir("d"); err != nil || len(kids) != 10 {
		t.Fatalf("listing has %d of 10 files: %v", len(kids), err)
	}

	// A pinned file that is older than the cut takes one of the places.
	var got []string
	partial, err := s.residentEntries(map[string]struct{}{"d/f0": {}}, false, func(e *Entry) { got = append(got, e.Path) })
	if err != nil || !partial {
		t.Fatalf("partial=%v err=%v", partial, err)
	}
	slices.Sort(got)
	if len(got) != 9 || !slices.Contains(got, "d/f0") || !slices.Contains(got, "d/f4") || len(slices.Compact(got)) != 9 {
		t.Fatalf("with a pin: %v", got)
	}
}
