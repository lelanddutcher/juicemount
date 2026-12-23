package metadata

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// scopedPrune judges a "._" row by what was known before the server was asked.
func TestScopedPruneJudgesSidecars(t *testing.T) {
	pin.ResetFUSEIdentityForTest()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	rc := &RedisClient{store: store, fuseRoot: root, connected: true}
	add := func(name string, ino uint64, localOnly bool) {
		t.Helper()
		e := MakeEntry("d/"+name, false, 4096, time.Now(), ino)
		e.LocalOnly = localOnly
		if err := store.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	for i, name := range []string{"a.mov", "._a.mov", "._own.mov", "._waits.mov", "._written.mov"} {
		add(name, uint64(10+i), name == "._own.mov" || name == "._waits.mov")
	}
	rows, err := store.ListChildren("d")
	if err != nil {
		t.Fatal(err)
	}
	from := map[string]MirrorToken{}
	for _, e := range rows {
		from[e.Path] = e.Version
	}
	// Meanwhile a save ends, and another one begins.
	if err := store.SetSizeExact("d/._written.mov", 8192, time.Now()); err != nil {
		t.Fatal(err)
	}
	add("._new.mov", 20, false)

	listing := map[string]struct{}{"a.mov": {}} // from before both
	left := func(when string, want ...string) {
		t.Helper()
		token := rc.scanToken()
		if _, err := rc.scopedPruneOwned("d", listing, &token, from); err != nil {
			t.Fatal(err)
		}
		kids, err := store.ListChildren("d")
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]bool{}
		for _, e := range kids {
			got[e.Name] = true
		}
		if len(got) != len(want) {
			t.Errorf("%s: rows %v, want %v", when, got, want)
		}
		for _, n := range want {
			if !got[n] {
				t.Errorf("%s: %s was dropped", when, n)
			}
		}
	}
	t.Run("switched off", func(t *testing.T) {
		t.Setenv("JM_PRUNE_APPLEDOUBLE", "0")
		left("switched off", "a.mov", "._a.mov", "._own.mov", "._waits.mov", "._written.mov", "._new.mov")
	})
	// Before the spool is there nobody knows which local rows wait.
	left("no spool yet", "a.mov", "._own.mov", "._waits.mov", "._written.mov", "._new.mov")
	rc.SetSpoolGuard(func(p string) bool { return p == "d/._waits.mov" })
	left("with the spool", "a.mov", "._waits.mov", "._written.mov", "._new.mov")
}

// Thousands of ghosts over a tunnel must not start one full SCAN after another.
func TestGhostSidecarsStartNoChainOfScansOverATunnel(t *testing.T) {
	t.Setenv("JM_WAN_MODE", "1")
	pin.ResetFUSEIdentityForTest()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	absent := map[string]int{}
	entries := make([]*Entry, 0, 2100)
	for i := range 2100 { // more than one pass looks at
		e := MakeEntry("d/._f"+time.Duration(i).String(), false, 4096, time.Now(), uint64(100+i))
		entries = append(entries, e)
		absent[e.Path] = 1
	}
	if err := store.BulkInsert(entries, 500); err != nil {
		t.Fatal(err)
	}
	rc := &RedisClient{store: store, fuseRoot: t.TempDir(), connected: true, pruneAbsent: absent}
	gone, capped := rc.collectFastPathPrunes(false)
	if len(gone) == 0 || len(gone) == 2100 {
		t.Fatalf("setup: %d of 2100 looked at", len(gone))
	}
	if capped {
		t.Error("the pass asks for the next full SCAN at once")
	}
}

// Uploads end while old listings are judged. The mount gives no help here: it
// says "not there" of every file, as with the engine that reads no mount. No row
// of a file that waits or was uploaded may go.
//
// JM_JUDGED=100000 judges that many rows.
func TestUploadsThatEndUnderAnOldListingKeepTheirRows(t *testing.T) {
	want := 4000
	if v := os.Getenv("JM_JUDGED"); v != "" {
		var err error
		if want, err = strconv.Atoi(v); err != nil {
			t.Fatal(err)
		}
	}
	pin.ResetFUSEIdentityForTest()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rc := &RedisClient{store: store, fuseRoot: t.TempDir(), connected: true}
	var mu sync.Mutex
	waits, server := map[string]bool{}, map[string]struct{}{}
	rc.SetSpoolGuard(func(p string) bool { mu.Lock(); defer mu.Unlock(); return waits[p] })

	const files = 100
	judged, underAnOldListing := 0, 0
	for round := 0; judged < want; round++ {
		dir := "d" + strconv.Itoa(round)
		clear(server)
		names := make([]string, files)
		for i := range names {
			names[i] = "._f" + strconv.Itoa(i)
			e := MakeEntry(dir+"/"+names[i], false, 0, time.Now(), uint64(1000+round*files+i))
			e.LocalOnly = true
			mu.Lock()
			waits[e.Path] = true
			mu.Unlock()
			if err := store.Insert(e); err != nil {
				t.Fatal(err)
			}
		}
		done := make(chan struct{})
		go func() { // the drainer: the server has the file, the row changes, the save lets go
			defer close(done)
			for _, n := range names {
				mu.Lock()
				server[n] = struct{}{}
				mu.Unlock()
				if err := store.SetSizeExact(dir+"/"+n, 4096, time.Now()); err != nil {
					t.Error(err)
				}
				mu.Lock()
				delete(waits, dir+"/"+n)
				mu.Unlock()
			}
		}()
		for ended := false; !ended; {
			select {
			case <-done:
				ended = true
			default:
			}
			rows, err := store.ListChildren(dir)
			if err != nil {
				t.Fatal(err)
			}
			from := make(map[string]MirrorToken, len(rows))
			for _, e := range rows {
				from[e.Path] = e.Version
			}
			mu.Lock()
			listing := maps.Clone(server)
			mu.Unlock()
			judged += len(rows) - len(listing)
			time.Sleep(200 * time.Microsecond) // the answer is on its way
			mu.Lock()
			underAnOldListing += len(server) - len(listing)
			mu.Unlock()
			token := rc.scanToken()
			if _, err := rc.scopedPruneOwned(dir, listing, &token, from); err != nil && !errors.Is(err, ErrMirrorConflict) {
				t.Fatal(err)
			}
		}
		if rows, _ := store.ListChildren(dir); len(rows) != files {
			t.Fatalf("round %d: %d of %d rows were dropped by mistake", round, files-len(rows), files)
		}
	}
	t.Logf("JUDGED rows=%d dropped=0, uploads that ended under an old listing=%d", judged, underAnOldListing)
	if underAnOldListing == 0 {
		t.Error("no upload ended while a listing was on its way")
	}
}
