package metadata

import (
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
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

}

// The order of the app: Open knows no pins, and the pin store, whose paths are
// below the mount point, is wired afterwards. Pinned files end up in RAM within
// the bound, also the newest one and one of several with the same time.
func TestPinnedFilesReturnToRAMWhenThePinStoreIsWired(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "mirror.db")
	s, err := Open(db)
	if err != nil {
		t.Fatal(err)
	}
	// old0..old2 share the oldest time; new is the newest.
	entries := []*Entry{MakeEntry("d", true, 0, time.Unix(1, 0), 2)}
	for i, name := range []string{"old0", "old1", "old2", "mid0", "mid1", "new"} {
		at := time.Unix(1_700_000_000+int64(max(i, 2)), 0)
		entries = append(entries, MakeEntry("d/"+name, false, 7, at, uint64(10+i)))
	}
	if err := s.BulkInsert(entries, len(entries)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	pins, err := pin.Open(filepath.Join(dir, "pins.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer pins.Close()
	for _, name := range []string{"new", "old1", "gone"} {
		if err := pins.Pin("/Volumes/x/d/"+name, 7, "/Volumes/x/d"); err != nil {
			t.Fatal(err)
		}
	}

	s, err = OpenWithMaxCacheSize(db, 5) // the folder and 4 files
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.SetPinChecker(MirrorPins(pins, "/Volumes/x"))

	s.mu.RLock()
	defer s.mu.RUnlock()
	var resident []string
	for p := range s.pathCache {
		resident = append(resident, p)
	}
	slices.Sort(resident)
	if want := []string{"d", "d/mid0", "d/mid1", "d/new", "d/old1"}; !slices.Equal(resident, want) {
		t.Fatalf("resident %v, want %v", resident, want)
	}
	if bytes, files := s.subtreeBytes["d"], s.subtreeFiles["d"]; s.subtreeOn && (files != 4 || bytes != 28) {
		t.Fatalf("folder totals %d files, %d bytes", files, bytes)
	}
}

// A pass that began without the pins is between two chunks of removals when the
// pin store is wired. The file that it still has to drop stays.
func TestPinRecallWaitsForARunningEviction(t *testing.T) {
	s := newBoundedEvictionFixture(t, 1024, 200, true)
	const pinned = "known/file-0800" // in the last chunk
	paused, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	s.evictionAfterApplyChunkHook = func() { once.Do(func() { close(paused); <-release }) }
	var running sync.WaitGroup
	running.Add(2)
	go func() { defer running.Done(); s.evictWithPinnedSet() }()
	<-paused
	go func() { defer running.Done(); s.SetPinChecker(&fakePinChecker{paths: map[string]struct{}{pinned: {}}}) }()
	//tier0:allow test-sleep: a recall that waits for the lock gives no signal; one that does not has looked by now
	time.Sleep(100 * time.Millisecond)
	close(release)
	running.Wait()
	if s.lookupByPathRAM(pinned) == nil {
		t.Fatal("the running eviction dropped the pinned file")
	}
}
