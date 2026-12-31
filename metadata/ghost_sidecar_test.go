package metadata

import (
	"errors"
	"fmt"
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
		if _, _, err := rc.scopedPruneOwned("d", listing, &token, from); err != nil {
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
			if _, _, err := rc.scopedPruneOwned(dir, listing, &token, from); err != nil && !errors.Is(err, ErrMirrorConflict) {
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

// Files first: a pass that is full of ghosts would leave deleted folders listed.
func TestAScanLooksAtSidecarsLast(t *testing.T) {
	pin.ResetFUSEIdentityForTest()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	const pass = 2048 // names that one pass looks at
	absent := map[string]int{}
	var entries []*Entry
	for i := range pass + 100 {
		name := fmt.Sprintf("d/f%d", i)
		if i >= pass {
			name = fmt.Sprintf("d/._f%d", i)
		}
		entries = append(entries, MakeEntry(name, false, 4096, time.Now(), uint64(100+i)))
		absent[name] = 1
	}
	if err := store.BulkInsert(entries, 500); err != nil {
		t.Fatal(err)
	}
	rc := &RedisClient{store: store, fuseRoot: t.TempDir(), connected: true, pruneAbsent: absent}
	gone, _ := rc.collectFastPathPrunes(false)
	for p := range gone {
		if AppleDouble(p) {
			t.Fatalf("%s took the place of a file", p)
		}
	}
	if len(gone) != pass {
		t.Errorf("%d files went, want %d", len(gone), pass)
	}
}

// A folder whose name starts with "._" is a folder: the mark "local only" keeps
// its row, for a listing can come before the folder is on the server.
func TestAFolderNamedLikeASidecarIsNone(t *testing.T) {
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
	rc.SetSpoolGuard(func(string) bool { return false })
	from := map[string]MirrorToken{}
	for i, dir := range []bool{true, false} {
		e := MakeEntry(fmt.Sprintf("d/._%v", dir), dir, 0, time.Now(), uint64(10+i))
		e.LocalOnly = true
		if err := store.Insert(e); err != nil {
			t.Fatal(err)
		}
		from[e.Path] = store.LookupByPath(e.Path).Version
	}
	token := rc.scanToken()
	if _, _, err := rc.scopedPruneOwned("d", map[string]struct{}{}, &token, from); err != nil {
		t.Fatal(err)
	}
	if store.LookupByPath("d/._true") == nil {
		t.Error("the folder went")
	}
	if store.LookupByPath("d/._false") != nil {
		t.Error("the file stayed")
	}
}

// Only the handle of a "._" file is stale at once. A folder and a main file keep
// the answer that they had (evictedShadow).
func TestOnlySidecarsAreMarkedLost(t *testing.T) {
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var rows []*Entry
	for i, name := range []string{"clip.mov", "._folder", "._clip.mov"} {
		if err := store.Insert(MakeEntry(name, name == "._folder", 1, time.Now(), uint64(10+i))); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, store.LookupByPath(name))
	}
	if err := store.DeleteLost(rows); err != nil {
		t.Fatal(err)
	}
	for _, e := range rows {
		shadow, ok := store.LookupRecentlyEvicted(e.Inode)
		if want := e.Path == "._clip.mov"; !ok || shadow.Lost != want {
			t.Errorf("%s: known %v, lost %v, want %v", e.Path, ok, shadow.Lost, want)
		}
	}
}

// Many folders with ghosts: they are read some at a time, all of them, and only
// while a push session is there.
func TestFoldersOfGhostsAreReadInParts(t *testing.T) {
	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	const folders = ghostFoldersAtOnce + 10
	absent := map[string]int{}
	add := func(name string, dir bool, inode uint64) {
		if err := store.Insert(MakeEntry(name, dir, 1, time.Now(), inode)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range folders {
		add(fmt.Sprintf("d%d", i), true, uint64(1000+i))
		for j := range 2 {
			name := fmt.Sprintf("d%d/._f%d", i, j)
			add(name, false, uint64(2000+10*i+j))
			absent[name] = 1
		}
	}
	add("plain", true, 10) // nothing to heal: no "._" file, a folder that is gone, a save that waits
	add("plain/a.mov", false, 11)
	add("gone", true, 12)
	add("gone/._b", false, 13)
	add("saves", true, 14)
	add("saves/._c", false, 15)
	absent["plain/a.mov"], absent["gone"], absent["gone/._b"], absent["saves/._c"] = 1, 1, 1, 1
	rc := &RedisClient{store: store, connected: true, pruneAbsent: absent}
	rc.SetSpoolGuard(func(p string) bool { return p == "saves/._c" })
	rc.readFoldersOfGhosts()
	if !rc.readSomeGhostFolders() {
		t.Fatal("without a push session the folders must wait")
	}
	asked := map[uint64]int{}
	ask := requeueFunc(func(inode uint64) { asked[inode]++ })
	rc.keyspaceRequeue.Store(&ask)
	if more := rc.readSomeGhostFolders(); !more || len(asked) != ghostFoldersAtOnce {
		t.Errorf("the first part: %d folders, more %v", len(asked), more)
	}
	if more := rc.readSomeGhostFolders(); more || len(asked) != folders {
		t.Errorf("both parts: %d folders of %d, more %v", len(asked), folders, more)
	}
	for inode, n := range asked {
		if inode < 1000 || n != 1 {
			t.Errorf("folder %d was asked for %d times", inode, n)
		}
	}
	clear(rc.pruneAbsent)
	rc.readFoldersOfGhosts()
	if rc.readSomeGhostFolders() || len(asked) != folders {
		t.Error("a SCAN without ghosts asks for a folder")
	}
}
