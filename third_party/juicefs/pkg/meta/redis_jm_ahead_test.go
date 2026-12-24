/*
 * JuiceMount-owned test (patch 0046). Not part of upstream JuiceFS.
 *
 * Needs JM_WATCH_BATCH_TEST_REDIS_URL, as redis_watch_batch_test.go.
 */

package meta

import (
	"context"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/replaceguard"
	"github.com/redis/go-redis/v9"
)

func aheadDir(t *testing.T, m *redisMeta, parent Ino, name string, ino Ino) Ino {
	t.Helper()
	attr := &Attr{Typ: TypeDirectory, Mode: 0755, Nlink: 2, Parent: parent, Full: true}
	if st := m.doMknod(Background(), parent, name, TypeDirectory, 0755, 022, "", &ino, attr); st != 0 {
		t.Fatalf("mkdir %s: %v", name, st)
	}
	return ino
}

func aheadFile(t *testing.T, m *redisMeta, parent Ino, name string, ino Ino) Ino {
	t.Helper()
	attr := &Attr{Typ: TypeFile, Mode: 0644, Nlink: 1, Parent: parent, Full: true}
	if st := m.doMknod(Background(), parent, name, TypeFile, 0644, 022, "", &ino, attr); st != 0 {
		t.Fatalf("mknod %s: %v", name, st)
	}
	return ino
}

// aheadSecondName gives ino one more name. A file that loses its last name
// has its data deleted in the background, and those questions to Redis would
// be counted with the rename's now and then.
func aheadSecondName(t *testing.T, m *redisMeta, ino, folder Ino, name string) {
	t.Helper()
	var a Attr
	if st := m.doLink(Background(), ino, folder, name, &a); st != 0 {
		t.Fatalf("link %s: %v", name, st)
	}
}

func aheadAt(t *testing.T, m *redisMeta, parent Ino, name string) Ino {
	t.Helper()
	buf, err := m.rdb.HGet(Background(), m.entryKey(parent), name).Bytes()
	if err != nil {
		return 0
	}
	_, ino := m.parseEntry(buf)
	return ino
}

// With the two inodes guessed right, a rename takes 2 round trips: every WATCH
// and read, then the write. Without a guess it takes 3, and 4 over a file.
func TestJMRenameGuessRoundTrips(t *testing.T) {
	m, wc := countedMeta(t)
	setWatchBatch(t, true)
	ctx := Background()
	a := aheadFile(t, m, RootInode, "a", 3001)
	old := aheadFile(t, m, RootInode, "old", 3002)
	victim := aheadFile(t, m, RootInode, "victim", 3003)
	sub := aheadDir(t, m, RootInode, "sub", 3004)
	folder := aheadDir(t, m, RootInode, "folder", 3005)
	empty := aheadDir(t, m, RootInode, "empty", 3006)
	full := aheadDir(t, m, RootInode, "full", 3007)
	aheadFile(t, m, full, "inside", 3008)
	aheadSecondName(t, m, victim, full, "victim-too")

	rename := func(ps Ino, ns string, pd Ino, nd string, src, dst Ino, dstDir bool, want int64, wantSt syscall.Errno) {
		t.Helper()
		var ino, tino Ino
		var attr, tattr Attr
		m.JMRenameGuess(ps, ns, src, pd, nd, dst, dstDir)
		wc.n.Store(0)
		if st := m.doRename(ctx, ps, ns, pd, nd, 0, &ino, &tino, &attr, &tattr); st != wantSt {
			t.Fatalf("rename %s -> %s: %v, want %v", ns, nd, st, wantSt)
		}
		if got := wc.n.Load(); got != want {
			t.Errorf("rename %s -> %s took %d round trips, want %d", ns, nd, got, want)
		}
		if wantSt == 0 && ino != src {
			t.Fatalf("rename %s -> %s moved inode %d, want %d", ns, nd, ino, src)
		}
		assertNoWatches(t, m)
	}
	// A free name, in the folder.
	rename(RootInode, "a", RootInode, "b", a, 0, false, 2, 0)
	// Over a file.
	rename(RootInode, "old", RootInode, "victim", old, victim, false, 2, 0)
	if got := aheadAt(t, m, RootInode, "victim"); got != old {
		t.Fatalf("victim is inode %d, want %d", got, old)
	}
	var left Attr
	if st := m.doGetAttr(ctx, victim, &left); st != 0 || left.Nlink != 1 {
		t.Fatalf("the replaced file: %v, %d names in its attribute, want 1 (its other name)", st, left.Nlink)
	}
	// Into another folder.
	rename(RootInode, "b", sub, "b", a, 0, false, 2, 0)
	// A folder, to a free name and over an empty folder.
	rename(RootInode, "folder", RootInode, "folder2", folder, 0, false, 2, 0)
	rename(RootInode, "folder2", RootInode, "empty", folder, empty, true, 2, 0)
	// Over a folder that is not empty: refused from the same round trip (and
	// one more to end the WATCH).
	rename(RootInode, "empty", RootInode, "full", folder, full, true, 2, syscall.ENOTEMPTY)
	if aheadAt(t, m, RootInode, "empty") != folder || aheadAt(t, m, RootInode, "full") != full {
		t.Fatal("a refused rename changed a name")
	}
}

// A wrong guess never changes what the rename does. It costs round trips.
func TestJMRenameWrongGuess(t *testing.T) {
	m, _ := countedMeta(t)
	setWatchBatch(t, true)
	ctx := Background()
	a := Ino(3101)
	// "a" is not like "other": the attribute that the rename writes back
	// shows whose it was.
	if st := m.doMknod(ctx, RootInode, "a", TypeFile, 0600, 0, "", &a, &Attr{Typ: TypeFile, Mode: 0600, Nlink: 1, Parent: RootInode, Full: true}); st != 0 {
		t.Fatalf("mknod a: %v", st)
	}
	other := aheadFile(t, m, RootInode, "other", 3102)
	there := aheadFile(t, m, RootInode, "there", 3103)
	bystander := aheadFile(t, m, RootInode, "bystander", 3104)
	dir := aheadDir(t, m, RootInode, "dir", 3105)

	var ino, tino Ino
	var attr, tattr Attr
	// The old name has another file than guessed: that file moves.
	m.JMRenameGuess(RootInode, "a", other, RootInode, "a2", 0, false)
	if st := m.doRename(ctx, RootInode, "a", RootInode, "a2", 0, &ino, &tino, &attr, &tattr); st != 0 || ino != a {
		t.Fatalf("rename with a wrong source guess: %v, inode %d", st, ino)
	}
	if aheadAt(t, m, RootInode, "other") != other || aheadAt(t, m, RootInode, "a2") != a {
		t.Fatal("the guessed file moved instead of the one at the name")
	}
	var moved Attr
	if st := m.doGetAttr(ctx, a, &moved); st != 0 || moved.Mode != 0600 {
		t.Fatalf("the moved file has the attribute of the guessed one: %v, mode %o, want 600", st, moved.Mode)
	}
	assertNoWatches(t, m)

	// The guess says the new name is free, but a file is there: it is replaced.
	m.JMRenameGuess(RootInode, "a2", a, RootInode, "there", 0, false)
	if st := m.doRename(ctx, RootInode, "a2", RootInode, "there", 0, &ino, &tino, &attr, &tattr); st != 0 || tino != there {
		t.Fatalf("rename over an unguessed file: %v, replaced %d", st, tino)
	}
	if n, _ := m.rdb.Exists(ctx, m.inodeKey(there)).Result(); n != 0 {
		t.Fatal("the replaced file still has its attribute")
	}
	assertNoWatches(t, m)

	// The guess names another file than the one at the new name: the one at
	// the name is replaced, and the guessed one is not touched.
	aheadFile(t, m, RootInode, "real", 3106)
	m.JMRenameGuess(RootInode, "there", a, RootInode, "real", bystander, false)
	if st := m.doRename(ctx, RootInode, "there", RootInode, "real", 0, &ino, &tino, &attr, &tattr); st != 0 || tino != 3106 {
		t.Fatalf("rename over another file than guessed: %v, replaced %d", st, tino)
	}
	if aheadAt(t, m, RootInode, "bystander") != bystander {
		t.Fatal("the guessed file lost its name")
	}
	if n, _ := m.rdb.Exists(ctx, m.inodeKey(bystander)).Result(); n != 1 {
		t.Fatal("the guessed file lost its attribute")
	}
	assertNoWatches(t, m)

	// The guess says a file, a folder is there: the type rule holds.
	m.JMRenameGuess(RootInode, "real", a, RootInode, "dir", dir, false)
	if st := m.doRename(ctx, RootInode, "real", RootInode, "dir", 0, &ino, &tino, &attr, &tattr); st != syscall.EISDIR {
		t.Fatalf("a file over a folder: %v, want EISDIR", st)
	}
	// The guess names a file that is gone: no such name, as without a guess.
	m.JMRenameGuess(RootInode, "gone", a, RootInode, "x", 0, false)
	if st := m.doRename(ctx, RootInode, "gone", RootInode, "x", 0, &ino, &tino, &attr, &tattr); st != syscall.ENOENT {
		t.Fatalf("a name that does not exist: %v, want ENOENT", st)
	}
	// No-replace keeps its answer.
	aheadFile(t, m, RootInode, "keep", 3107)
	m.JMRenameGuess(RootInode, "real", a, RootInode, "keep", 3107, false)
	if st := m.doRename(ctx, RootInode, "real", RootInode, "keep", RenameNoReplace, &ino, &tino, &attr, &tattr); st != syscall.EEXIST {
		t.Fatalf("no-replace over a file: %v, want EEXIST", st)
	}
	assertNoWatches(t, m)
}

// A teammate's change between the rename's one read and its write makes the
// write fail at Redis, and the rename runs again on what is there then. The
// keys of the guessed inodes are WATCHed before they are read. The teammate
// changes each of them without touching the two folders, which the transaction
// watches anyway.
func TestJMRenameGuessIsWatched(t *testing.T) {
	nlink := func(t *testing.T, m *redisMeta, ino Ino) uint32 {
		t.Helper()
		var a Attr
		if st := m.doGetAttr(Background(), ino, &a); st != 0 {
			t.Fatalf("inode %d has no attribute: %v", ino, st)
		}
		return a.Nlink
	}
	link := func(t *testing.T, other *redisMeta, ino, folder Ino) {
		t.Helper()
		var a Attr
		if st := other.doLink(Background(), ino, folder, "second", &a); st != 0 {
			t.Fatalf("link: %v", st)
		}
	}
	const (
		srcIno, dstIno, asideIno = Ino(3201), Ino(3202), Ino(3203)
	)
	for _, tc := range []struct {
		name   string
		dirs   bool // rename a folder over an empty folder
		dst    bool // the new name is taken
		change func(t *testing.T, other *redisMeta)
		want   syscall.Errno
		check  func(t *testing.T, m *redisMeta, tino Ino)
	}{
		{"a file appears at the new name", false, false, func(t *testing.T, other *redisMeta) {
			aheadFile(t, other, RootInode, "dst", 3210)
		}, 0, func(t *testing.T, m *redisMeta, tino Ino) {
			if tino != 3210 {
				t.Fatalf("the rename replaced inode %d, want the file that appeared (3210)", tino)
			}
			if n, _ := m.rdb.Exists(Background(), m.inodeKey(3210)).Result(); n != 0 {
				t.Fatal("the file that appeared was left without a name")
			}
		}},
		{"the guessed destination gets a link in another folder", false, true, func(t *testing.T, other *redisMeta) {
			link(t, other, dstIno, asideIno)
		}, 0, func(t *testing.T, m *redisMeta, tino Ino) {
			// With the attribute from before the link (one name) the file
			// would be deleted while "aside/second" still names it.
			if n, _ := m.rdb.Exists(Background(), m.inodeKey(dstIno)).Result(); n != 1 {
				t.Fatal("a file that still has a name lost its attribute")
			}
			if got := nlink(t, m, dstIno); got != 1 {
				t.Fatalf("the replaced file has %d names in its attribute, want 1", got)
			}
		}},
		{"the renamed file gets a link in another folder", false, false, func(t *testing.T, other *redisMeta) {
			link(t, other, srcIno, asideIno)
		}, 0, func(t *testing.T, m *redisMeta, tino Ino) {
			// The rename writes the attribute of the file back. With the one
			// from before the link, the second name would not be counted.
			if got := nlink(t, m, srcIno); got != 2 {
				t.Fatalf("the renamed file has %d names in its attribute, want 2", got)
			}
		}},
		{"a file appears in the empty folder that is replaced", true, true, func(t *testing.T, other *redisMeta) {
			aheadFile(t, other, dstIno, "inside", 3211)
		}, syscall.ENOTEMPTY, func(t *testing.T, m *redisMeta, tino Ino) {
			if aheadAt(t, m, dstIno, "inside") != 3211 {
				t.Fatal("the file that appeared is gone")
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, _ := countedMeta(t)
			setWatchBatch(t, true)
			otherStore, err := newRedisMeta("redis", strings.TrimPrefix(watchBatchURL(t), "redis://"), testConfig())
			if err != nil {
				t.Fatal(err)
			}
			other := otherStore.(*redisMeta) // a teammate's client
			defer other.rdb.Close()
			if _, err := other.Load(false); err != nil {
				t.Fatal(err)
			}
			create := aheadFile
			if tc.dirs {
				create = aheadDir
			}
			src := create(t, m, RootInode, "src", srcIno)
			dst := Ino(0)
			if tc.dst {
				dst = create(t, m, RootInode, "dst", dstIno)
			}
			aheadDir(t, m, RootInode, "aside", asideIno)
			done := false
			jmRenamePrefetched = func() {
				if !done {
					done = true
					tc.change(t, other)
				}
			}
			t.Cleanup(func() { jmRenamePrefetched = nil })
			var ino, tino Ino
			var attr, tattr Attr
			m.JMRenameGuess(RootInode, "src", src, RootInode, "dst", dst, tc.dirs)
			if st := m.doRename(Background(), RootInode, "src", RootInode, "dst", 0, &ino, &tino, &attr, &tattr); st != tc.want {
				t.Fatalf("rename: %v, want %v", st, tc.want)
			}
			if !done {
				t.Fatal("the rename did not read ahead")
			}
			if tc.want == 0 && aheadAt(t, m, RootInode, "dst") != src {
				t.Fatal("the new name does not have the renamed file")
			}
			if tc.want != 0 && (aheadAt(t, m, RootInode, "src") != src || aheadAt(t, m, RootInode, "dst") != dst) {
				t.Fatal("a refused rename changed a name")
			}
			tc.check(t, m, tino)
			assertNoWatches(t, m)
		})
	}
}

// What JMAskAhead keeps answers the questions that follow, with no round
// trip, and only within its rules.
func TestJMAskAhead(t *testing.T) {
	m, wc := countedMeta(t)
	setWatchBatch(t, true)
	ctx := Background()
	now := time.Now()
	jmAheadNow = func() time.Time { return now }
	t.Cleanup(func() { jmAheadNow = time.Now })
	d1 := aheadDir(t, m, RootInode, "d1", 3301)
	d2 := aheadDir(t, m, d1, "d2", 3302)
	f := aheadFile(t, m, d2, "f", 3303)
	wrong := aheadFile(t, m, d2, "wrong", 3304)
	aheadFile(t, m, d2, "surprise", 3305)

	links := []JMAheadLink{
		{RootInode, "d1", d1}, {d1, "d2", d2}, {d2, "f", f}, {d2, "new", 0},
		{d2, "wrong", f},    // the app has another inode for the name
		{d2, "surprise", 0}, // the app thinks the name is free
	}
	ask := func() {
		t.Helper()
		wc.n.Store(0)
		kept, st := m.JMAskAhead(ctx, append([]JMAheadLink(nil), links...))
		if st != 0 || wc.n.Load() != 1 {
			t.Fatalf("ask ahead: %v, %d round trips, want 1", st, wc.n.Load())
		}
		// 4 names as expected, and the folders root, d1 and d2.
		if kept != 7 {
			t.Fatalf("ask ahead kept %d answers, want 7", kept)
		}
		wc.n.Store(0)
	}
	// lookup and getattr report whether Redis was asked (1) or not (0).
	asked := func(before int64) int64 {
		if wc.n.Load() > before {
			return 1
		}
		return 0
	}
	lookup := func(parent Ino, name string) (Ino, syscall.Errno, int64) {
		var ino Ino
		var a Attr
		before := wc.n.Load()
		st := m.doLookup(ctx, parent, name, &ino, &a)
		if st == 0 && a.Typ == 0 {
			t.Fatalf("lookup %s: no attribute", name)
		}
		return ino, st, asked(before)
	}
	getattr := func(ino Ino) (syscall.Errno, int64) {
		var a Attr
		before := wc.n.Load()
		st := m.doGetAttr(ctx, ino, &a)
		return st, asked(before)
	}

	ask()
	for _, c := range []struct {
		parent Ino
		name   string
		ino    Ino
		st     syscall.Errno
		trips  int64
	}{
		{RootInode, "d1", d1, 0, 0}, {d1, "d2", d2, 0, 0}, {d2, "f", f, 0, 0}, {d2, "new", 0, syscall.ENOENT, 0},
		{d2, "wrong", wrong, 0, 1},   // not as expected: Redis is asked
		{d2, "surprise", 3305, 0, 1}, // not as expected: Redis is asked
		{d2, "unasked", 0, syscall.ENOENT, 1},
	} {
		if ino, st, trips := lookup(c.parent, c.name); ino != c.ino || st != c.st || trips != c.trips {
			t.Errorf("lookup %s: inode %d, %v, asked Redis %d; want %d, %v, %d", c.name, ino, st, trips, c.ino, c.st, c.trips)
		}
	}
	for _, ino := range []Ino{RootInode, d1, d2} {
		if st, trips := getattr(ino); st != 0 || trips != 0 {
			t.Errorf("getattr of folder %d: %v, %d round trips, want 0", ino, st, trips)
		}
	}
	// The attributes of a file are never given to GETATTR.
	if st, trips := getattr(f); st != 0 || trips != 1 {
		t.Errorf("getattr of a file: %v, %d round trips, want 1", st, trips)
	}

	// At most 8 times.
	ask()
	for i := 0; i < 8; i++ {
		if _, _, trips := lookup(d2, "f"); trips != 0 {
			t.Fatalf("use %d of an answer took %d round trips", i+1, trips)
		}
		if _, trips := getattr(d1); trips != 0 {
			t.Fatalf("use %d of a folder's attributes took %d round trips", i+1, trips)
		}
	}
	if _, _, trips := lookup(d2, "f"); trips != 1 {
		t.Fatal("an answer was given out more than 8 times")
	}
	if _, trips := getattr(d1); trips != 1 {
		t.Fatal("a folder's attributes were given out more than 8 times")
	}

	// For 2 s, and not after.
	ask()
	now = now.Add(2*time.Second - time.Millisecond)
	if _, _, trips := lookup(d2, "f"); trips != 0 {
		t.Fatal("an answer was gone before its 2 s")
	}
	now = now.Add(time.Millisecond)
	if _, _, trips := lookup(d2, "f"); trips != 1 {
		t.Fatal("an answer was given out after its life")
	}
	if _, trips := getattr(d1); trips != 1 {
		t.Fatal("a folder's attributes were given out after their life")
	}

	// A change of this client drops what it makes old, and nothing else. A
	// new file in the top folder changes that folder's attributes; the other
	// names in it stay.
	ask()
	aheadFile(t, m, RootInode, "elsewhere", 3306)
	wc.n.Store(0)
	if _, _, trips := lookup(RootInode, "d1"); trips != 0 {
		t.Fatal("a new name in a folder dropped the answer for another name in it")
	}
	if _, _, trips := lookup(d1, "d2"); trips != 0 {
		t.Fatal("a change in another folder dropped the answer for a name")
	}
	if _, trips := getattr(d2); trips != 0 {
		t.Fatal("a change in another folder dropped a folder's attributes")
	}
	if _, trips := getattr(RootInode); trips != 1 {
		t.Fatal("the changed folder's attributes were answered from before the change")
	}

	// A new file in d1 changes d1's attributes. The name that leads to d1
	// carries them, so it goes with them.
	ask()
	aheadFile(t, m, d1, "beside", 3307)
	wc.n.Store(0)
	if _, _, trips := lookup(RootInode, "d1"); trips != 1 {
		t.Fatal("the name of a changed folder was answered with its attributes from before the change")
	}
	if _, trips := getattr(d1); trips != 1 {
		t.Fatal("the changed folder's attributes were answered from before the change")
	}
	if _, _, trips := lookup(d1, "d2"); trips != 0 {
		t.Fatal("a new name in a folder dropped the answer for another name in it")
	}
	if _, _, trips := lookup(d2, "f"); trips != 0 {
		t.Fatal("a change in the folder above dropped the answer for a name")
	}

	// Not after a change of this client: here it removes the file itself.
	ask()
	var a Attr
	if st := m.doUnlink(ctx, d2, "f", &a, false); st != 0 {
		t.Fatalf("unlink: %v", st)
	}
	wc.n.Store(0)
	if _, st, trips := lookup(d2, "f"); st != syscall.ENOENT || trips != 1 {
		t.Fatalf("lookup of a file this client removed: %v, %d round trips; want ENOENT from Redis", st, trips)
	}
	if _, trips := getattr(d2); trips != 1 {
		t.Fatal("a folder's attributes outlived a change of this client")
	}
	if _, _, trips := lookup(d1, "d2"); trips != 1 {
		t.Fatal("the name of a changed folder was answered with its attributes from before the change")
	}
	if _, st, trips := lookup(d2, "new"); st != syscall.ENOENT || trips != 0 {
		t.Fatalf("the answer for a name that the change left alone: %v, %d round trips", st, trips)
	}
	// "No such name" goes when this client puts a file there.
	created := aheadFile(t, m, d2, "new", 3308)
	wc.n.Store(0)
	if ino, st, trips := lookup(d2, "new"); ino != created || st != 0 || trips != 1 {
		t.Fatalf("lookup of a file this client created: inode %d, %v, %d round trips; want %d from Redis", ino, st, trips, created)
	}
}

// Without the hook on the transaction the writes are not seen: every answer
// goes when this client changes anything.
func TestJMAskAheadWithoutTheHook(t *testing.T) {
	m, wc := countedMeta(t)
	setWatchBatch(t, false)
	ctx := Background()
	d := aheadDir(t, m, RootInode, "d", 3351)
	f := aheadFile(t, m, d, "f", 3352)
	aheadDir(t, m, RootInode, "other", 3353)
	if kept, st := m.JMAskAhead(ctx, []JMAheadLink{{RootInode, "d", d}, {d, "f", f}}); st != 0 || kept != 4 {
		t.Fatalf("ask ahead: %v, kept %d answers, want 4", st, kept)
	}
	var ino Ino
	var a Attr
	wc.n.Store(0)
	if st := m.doLookup(ctx, d, "f", &ino, &a); st != 0 || wc.n.Load() != 0 {
		t.Fatalf("lookup after the question: %v, %d round trips, want 0", st, wc.n.Load())
	}
	aheadFile(t, m, 3353, "g", 3354)
	wc.n.Store(0)
	if st := m.doLookup(ctx, d, "f", &ino, &a); st != 0 || wc.n.Load() == 0 {
		t.Fatalf("lookup after a change that nothing describes: %v, and Redis was not asked", st)
	}
	wc.n.Store(0)
	if st := m.doGetAttr(ctx, d, &a); st != 0 || wc.n.Load() == 0 {
		t.Fatalf("getattr after a change that nothing describes: %v, and Redis was not asked", st)
	}
}

// What each write command makes old. The volume's key prefix is taken off.
func TestJMAskAheadDropsOf(t *testing.T) {
	ctx := context.Background()
	cmd := func(args ...interface{}) redis.Cmder { return redis.NewCmd(ctx, args...) }
	got := jmDropsOf("vol:", []redis.Cmder{
		cmd("multi"),
		cmd("hset", "vol:d5", "g", []byte{1}, "h", "v"),
		cmd("hsetnx", "vol:d5", "n", "v"),
		cmd("hdel", "vol:d6", "x", []byte("y")),
		cmd("set", "vol:i5", "attr"),
		cmd("del", "vol:i7", "vol:d7", "vol:c7_0"),
		cmd("hincrby", "vol:d8", "field", 1),
		cmd("incrby", "vol:usedSpace", 4096),
		cmd("hset", "vol:dirDataLength", "5", 1),
		cmd("rpush", "vol:c5_0", "slice"),
		cmd("hset", "vol:x5", "name", "value"),
		cmd("get", "vol:i9"),
		cmd("hget", "vol:d9", "name"),
		cmd("watch", "vol:i10", "vol:d10"),
		cmd("exec"),
	})
	want := []jmAheadDrop{
		{jmDropName, 5, "g"}, {jmDropName, 5, "h"}, {jmDropName, 5, "n"},
		{jmDropName, 6, "x"}, {jmDropName, 6, "y"},
		{jmDropInode, 5, ""},
		{jmDropInode, 7, ""}, {jmDropFolder, 7, ""},
		{jmDropFolder, 8, ""},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("drops:\n got %v\nwant %v", got, want)
	}
	if got := jmDropsOf("", []redis.Cmder{cmd("get", "i1"), cmd("watch", "d1")}); got != nil {
		t.Fatalf("commands that only read drop %v", got)
	}
}

// A question that is on its way while this client writes stores nothing that
// the write made old, whichever of the two reaches Redis first.
func TestJMAskAheadWriteOnTheWay(t *testing.T) {
	brought := func() (map[jmAheadName]*jmAheadEntry, map[Ino]*jmAheadAttr) {
		return map[jmAheadName]*jmAheadEntry{
				{1, "d"}: {ino: 5, attr: []byte("a")},
				{5, "f"}: {ino: 6, attr: []byte("a")},
				{5, "g"}: {},
			}, map[Ino]*jmAheadAttr{
				1: {attr: []byte("a")},
				5: {attr: []byte("a")},
			}
	}
	// The write puts a file at "g" in folder 5: the name and the folder's
	// attributes are old. The file "f" in the folder is not.
	write := []jmAheadDrop{{jmDropName, 5, "g"}, {jmDropInode, 5, ""}}
	held := func(a *jmAhead) string {
		var out []string
		for k := range a.names {
			out = append(out, fmt.Sprintf("%d/%s", k.parent, k.name))
		}
		for ino := range a.folders {
			out = append(out, fmt.Sprintf("folder %d", ino))
		}
		sort.Strings(out)
		return strings.Join(out, ", ")
	}
	const without, all = "5/f, folder 1", "1/d, 5/f, 5/g, folder 1, folder 5"
	for _, c := range []struct {
		name string
		run  func(a *jmAhead)
		want string
	}{
		{"the write began before the question and is still out", func(a *jmAhead) {
			done := a.writing(write)
			a.ask()(brought())
			done()
		}, without},
		{"the write began before the question and ended during it", func(a *jmAhead) {
			done := a.writing(write)
			store := a.ask()
			done()
			store(brought())
		}, without},
		{"the write began and ended during the question", func(a *jmAhead) {
			store := a.ask()
			a.writing(write)()
			store(brought())
		}, without},
		{"the write began during the question and is still out", func(a *jmAhead) {
			store := a.ask()
			done := a.writing(write)
			store(brought())
			done()
		}, without},
		{"the write came after the answers", func(a *jmAhead) {
			a.ask()(brought())
			a.writing(write)()
		}, without},
		{"the write ended before the question left", func(a *jmAhead) {
			a.writing(write)()
			a.ask()(brought())
		}, all},
		{"a write during an earlier question", func(a *jmAhead) {
			store := a.ask()
			a.writing(write)()
			store(brought())
			a.ask()(brought())
		}, all},
		{"a write during the first of two questions", func(a *jmAhead) {
			first := a.ask()
			a.writing(write)()
			second := a.ask()
			first(brought())
			second(brought())
		}, all},
		{"a write during both of two questions", func(a *jmAhead) {
			first := a.ask()
			second := a.ask()
			a.writing(write)()
			first(nil, nil)
			second(brought())
		}, without},
		{"a question that failed leaves the earlier answers", func(a *jmAhead) {
			a.ask()(brought())
			a.ask()(nil, nil)
		}, all},
		{"a write that names nothing takes every answer", func(a *jmAhead) {
			store := a.ask()
			a.writing([]jmAheadDrop{{what: jmDropAll}})()
			store(brought())
		}, ""},
		{"more writes than the list holds: the question stores nothing", func(a *jmAhead) {
			store := a.ask()
			for i := 0; i <= jmAheadMaxMissed; i++ {
				a.writing([]jmAheadDrop{{jmDropName, 99, "other"}})()
			}
			store(brought())
		}, ""},
		{"and the next question stores again", func(a *jmAhead) {
			store := a.ask()
			for i := 0; i <= jmAheadMaxMissed; i++ {
				a.writing([]jmAheadDrop{{jmDropName, 99, "other"}})()
			}
			store(brought())
			a.ask()(brought())
		}, all},
	} {
		t.Run(c.name, func(t *testing.T) {
			var a jmAhead
			c.run(&a)
			if got := held(&a); got != c.want {
				t.Errorf("held: %q, want %q", got, c.want)
			}
			if a.asking != 0 || len(a.open) != 0 || a.missed != nil || a.flood {
				t.Errorf("left over: asking %d, open %d, missed %d, flood %v", a.asking, len(a.open), len(a.missed), a.flood)
			}
			if int(a.n.Load()) != len(a.names)+len(a.folders) {
				t.Errorf("count %d, held %d", a.n.Load(), len(a.names)+len(a.folders))
			}
		})
	}
}

// After the app asked ahead, the kernel's rename finds both names and takes 2
// round trips; the answers are gone when it starts to write.
func TestJMAskAheadThenRename(t *testing.T) {
	m, wc := countedMeta(t)
	setWatchBatch(t, true)
	ctx := Background()
	d := aheadDir(t, m, RootInode, "d", 3401)
	f := aheadFile(t, m, d, "f", 3402)
	if _, st := m.JMAskAhead(ctx, []JMAheadLink{{RootInode, "d", d}, {d, "f", f}, {d, "g", 0}}); st != 0 {
		t.Fatalf("ask ahead: %v", st)
	}
	var ino, tino Ino
	var attr, tattr Attr
	wc.n.Store(0)
	if st := m.doRename(ctx, d, "f", d, "g", 0, &ino, &tino, &attr, &tattr); st != 0 || ino != f {
		t.Fatalf("rename: %v, inode %d", st, ino)
	}
	if got := wc.n.Load(); got != 2 {
		t.Errorf("the rename after ask ahead took %d round trips, want 2", got)
	}
	wc.n.Store(0)
	var got Ino
	var a Attr
	if st := m.doLookup(ctx, d, "g", &got, &a); st != 0 || got != f || wc.n.Load() == 0 {
		t.Fatalf("lookup of the new name: %v, inode %d, %d round trips; the answer \"no such name\" must be gone", st, got, wc.n.Load())
	}
	if st := m.doLookup(ctx, d, "f", &got, &a); st != syscall.ENOENT {
		t.Fatalf("lookup of the old name: %v, want ENOENT", st)
	}
	assertNoWatches(t, m)
}

// The rename reads in one round trip whatever the kernel did with the answers:
// when it asked so often that none is left, and when the server had other
// files at the names than the app expected.
func TestJMAskAheadGuessDoesNotDependOnTheKernel(t *testing.T) {
	m, wc := countedMeta(t)
	setWatchBatch(t, true)
	ctx := Background()
	d := aheadDir(t, m, RootInode, "d", 3451)
	f := aheadFile(t, m, d, "f", 3452)
	over := aheadFile(t, m, d, "over", 3453)
	aheadSecondName(t, m, over, RootInode, "over-too")
	var ino, tino Ino
	var attr, tattr Attr

	// The kernel asks for both names more often than an answer serves.
	if _, st := m.JMAskAhead(ctx, []JMAheadLink{{d, "f", f}, {d, "g", 0}}); st != 0 {
		t.Fatalf("ask ahead: %v", st)
	}
	for i := 0; i < jmAheadUses+2; i++ {
		var got Ino
		var a Attr
		if st := m.doLookup(ctx, d, "f", &got, &a); st != 0 || got != f {
			t.Fatalf("lookup %d: %v, inode %d", i, st, got)
		}
		if st := m.doLookup(ctx, d, "g", &got, &a); st != syscall.ENOENT {
			t.Fatalf("lookup %d of the free name: %v", i, st)
		}
	}
	wc.n.Store(0)
	if st := m.doRename(ctx, d, "f", d, "g", 0, &ino, &tino, &attr, &tattr); st != 0 || ino != f {
		t.Fatalf("rename: %v, inode %d", st, ino)
	}
	if got := wc.n.Load(); got != 2 {
		t.Errorf("the rename after many lookups took %d round trips, want 2", got)
	}

	// The app has an old number for the file and thinks the new name is free.
	// No LOOKUP is answered from that, and the rename still reads once.
	kept, st := m.JMAskAhead(ctx, []JMAheadLink{{d, "g", 9999}, {d, "over", 0}})
	if st != 0 || kept != 1 { // only the folder's attributes
		t.Fatalf("ask ahead with wrong numbers: %v, kept %d, want 1", st, kept)
	}
	wc.n.Store(0)
	var got Ino
	var a Attr
	if st := m.doLookup(ctx, d, "g", &got, &a); st != 0 || got != f || wc.n.Load() == 0 {
		t.Fatalf("lookup of a name with a wrong number: %v, inode %d, %d round trips; Redis must be asked", st, got, wc.n.Load())
	}
	wc.n.Store(0)
	if st := m.doLookup(ctx, d, "over", &got, &a); st != 0 || got != over || wc.n.Load() == 0 {
		t.Fatalf("lookup of a name the app took for free: %v, inode %d, %d round trips; Redis must be asked", st, got, wc.n.Load())
	}
	wc.n.Store(0)
	if st := m.doRename(ctx, d, "g", d, "over", 0, &ino, &tino, &attr, &tattr); st != 0 || ino != f || tino != over {
		t.Fatalf("rename over the file: %v, moved %d over %d", st, ino, tino)
	}
	if got := wc.n.Load(); got != 2 {
		t.Errorf("the rename with the server's own numbers took %d round trips, want 2", got)
	}
	if aheadAt(t, m, d, "over") != f || aheadAt(t, m, d, "g") != 0 {
		t.Fatal("the names are wrong after the rename")
	}
	assertNoWatches(t, m)
}

// Without a folder quota on the volume, no rename, create or delete asks the
// server for the parents of its folder. With one, the walk finds it as before.
func TestJMNoDirQuotas(t *testing.T) {
	m, wc := countedMeta(t)
	m.Lock()
	m.fmt.DirStats = true
	m.Unlock()
	ctx := Background()
	d1 := aheadDir(t, m, RootInode, "q1", 3501)
	d2 := aheadDir(t, m, d1, "q2", 3502)
	d3 := aheadDir(t, m, d2, "q3", 3503)
	// doMknod leaves no parent in the client's map, as a path that was
	// resolved in one request leaves none.
	wc.n.Store(0)
	if ino, q := m.getQuotaParent(ctx, d3); ino != 0 || q != nil {
		t.Fatalf("a quota from nowhere: folder %d %+v", ino, q)
	}
	if m.checkDirQuota(ctx, d3, 1<<40, 1<<20) {
		t.Fatal("a quota that does not exist is full")
	}
	m.updateDirQuota(ctx, d3, 4096, 1)
	if got := wc.n.Load(); got != 0 {
		t.Fatalf("%d round trips for quotas that do not exist", got)
	}

	q := &Quota{MaxSpace: 1 << 20, MaxInodes: 10}
	m.quotaMu.Lock()
	m.dirQuotas[d1] = q
	m.quotaMu.Unlock()
	if ino, got := m.getQuotaParent(ctx, d3); ino != d1 || got != q {
		t.Fatalf("the quota of q1 was not found: folder %d %+v", ino, got)
	}
	if wc.n.Load() == 0 {
		t.Fatal("the walk did not ask for the parents")
	}
	if !m.checkDirQuota(ctx, d3, 2<<20, 1) || m.checkDirQuota(ctx, d3, 4096, 1) {
		t.Fatal("the quota of q1 does not count for a folder below it")
	}
	m.updateDirQuota(ctx, d3, 4096, 1)
	if q.newSpace != 4096 || q.newInodes != 1 {
		t.Fatalf("the use of q1 did not change: %+v", q)
	}
}

// A link that fails during a lookup or a resolve does not turn the script
// off: the next one takes one round trip again. A refusal by the server does.
func TestJMScriptStaysAfterALinkError(t *testing.T) {
	m, wc := countedMeta(t)
	bg := Background()
	var err error
	if m.shaLookup, err = m.rdb.ScriptLoad(bg, scriptLookup).Result(); err != nil {
		t.Fatal(err)
	}
	if m.shaResolve, err = m.rdb.ScriptLoad(bg, scriptResolve).Result(); err != nil {
		t.Fatal(err)
	}
	dir := aheadDir(t, m, RootInode, "sd", 3601)
	file := aheadFile(t, m, dir, "sf", 3602)

	gone := NewContext(1, 0, []uint32{0})
	gone.Cancel()
	var ino Ino
	var attr Attr
	if st := m.doLookup(gone, dir, "sf", &ino, &attr); st == 0 {
		t.Fatal("a lookup on a context that ended gave an answer")
	}
	if st := m.Resolve(gone, RootInode, "sd/sf", &ino, &attr); st == 0 || st == syscall.ENOTSUP {
		t.Fatalf("a resolve on a context that ended: %v; the caller must not walk", st)
	}
	if m.shaLookup == "" || m.shaResolve == "" {
		t.Fatal("one failed call turned a script off")
	}
	wc.n.Store(0)
	if st := m.doLookup(bg, dir, "sf", &ino, &attr); st != 0 || ino != file {
		t.Fatalf("lookup: %v, inode %d", st, ino)
	}
	if st := m.Resolve(bg, RootInode, "sd/sf", &ino, &attr); st != 0 || ino != file || attr.Typ != TypeFile {
		t.Fatalf("resolve: %v, inode %d", st, ino)
	}
	if got := wc.n.Load(); got != 2 {
		t.Fatalf("a lookup and a resolve took %d round trips, want 2", got)
	}

	// The server's own "no" (here: a script that answers with an error) ends
	// the use of the script, and the caller goes the plain way.
	refuses, err := m.rdb.ScriptLoad(bg, `return redis.error_reply("JMDENY not this script")`).Result()
	if err != nil {
		t.Fatal(err)
	}
	m.shaResolve = refuses
	if st := m.Resolve(bg, RootInode, "sd/sf", &ino, &attr); st != syscall.ENOTSUP {
		t.Fatalf("a refused resolve: %v, want ENOTSUP", st)
	}
	if m.shaResolve != "" {
		t.Fatal("a refused script stays in use")
	}
}

// aheadPeer is another client on the volume of countedMeta: it has no answers
// of the first one, and the first one does not see its writes.
func aheadPeer(t *testing.T) *redisMeta {
	t.Helper()
	store, err := newRedisMeta("redis", strings.TrimPrefix(watchBatchURL(t), "redis://"), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	m := store.(*redisMeta)
	t.Cleanup(func() { _ = m.rdb.Close() })
	if _, err := m.Load(false); err != nil {
		t.Fatal(err)
	}
	return m
}

// Another client's change reaches this one as a refresh (JMRefreshOpenFile).
// A LOOKUP after it gets the new attributes, not the ones asked ahead before.
func TestJMAskAheadThenRefresh(t *testing.T) {
	m, _ := countedMeta(t)
	setWatchBatch(t, true)
	ctx := Background()
	d := aheadDir(t, m, RootInode, "d", 5001)
	f := aheadFile(t, m, d, "clip", 5002)
	mate := aheadPeer(t)
	links := func() []JMAheadLink { return []JMAheadLink{{RootInode, "d", d}, {d, "clip", f}, {d, "clip2", 0}} }
	grow := func(size uint64) {
		t.Helper()
		var delta dirStat
		var a Attr
		if st := mate.doTruncate(ctx, f, 0, size, &delta, &a, true); st != 0 {
			t.Fatalf("the other client's change: %v", st)
		}
	}
	look := func() uint64 {
		t.Helper()
		var ino Ino
		var a Attr
		if st := m.doLookup(ctx, d, "clip", &ino, &a); st != 0 || ino != f {
			t.Fatalf("lookup: inode %d, %v", ino, st)
		}
		return a.Length
	}
	refresh := func() {
		t.Helper()
		var a Attr
		if st := m.JMRefreshOpenFile(ctx, f, &a); st != 0 {
			t.Fatalf("refresh: %v", st)
		}
	}

	if kept, st := m.JMAskAhead(ctx, links()); st != 0 || kept == 0 {
		t.Fatalf("ask ahead: kept %d, %v", kept, st)
	}
	grow(1 << 20)
	if got := look(); got != 0 {
		t.Fatalf("the answer asked ahead was not used (length %d): the test proves nothing", got)
	}
	refresh()
	if got := look(); got != 1<<20 {
		t.Fatalf("lookup after the refresh: length %d, want %d", got, 1<<20)
	}

	// The refresh runs while the question is on its way: the question may
	// come back with the state before the change.
	var stale string
	h := &jmAfterPipeline{}
	m.rdb.AddHook(h)
	stale = m.rdb.Get(ctx, m.inodeKey(f)).Val()
	h.f = func(cmds []redis.Cmder) {
		mget, ok := cmds[len(cmds)-1].(*redis.SliceCmd)
		if !ok {
			t.Errorf("the question ends with %s", cmds[len(cmds)-1].Name())
			return
		}
		grow(2 << 20)
		refresh()
		v := mget.Val()
		for i, arg := range mget.Args()[1:] {
			if arg == m.inodeKey(f) {
				v[i] = stale // what Redis said before the change
			}
		}
	}
	if _, st := m.JMAskAhead(ctx, links()); st != 0 {
		t.Fatalf("ask ahead: %v", st)
	}
	if got := look(); got != 2<<20 {
		t.Fatalf("lookup after a refresh during the question: length %d, want %d", got, 2<<20)
	}
}

// jmAfterPipeline runs f once, when the reply of the next pipeline that asks
// for entries is in and before the caller sees it.
type jmAfterPipeline struct{ f func(cmds []redis.Cmder) }

func (h *jmAfterPipeline) DialHook(n redis.DialHook) redis.DialHook          { return n }
func (h *jmAfterPipeline) ProcessHook(n redis.ProcessHook) redis.ProcessHook { return n }
func (h *jmAfterPipeline) ProcessPipelineHook(n redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		err := n(ctx, cmds)
		if f := h.f; f != nil && len(cmds) > 0 && cmds[0].Name() == "hget" {
			h.f = nil
			f(cmds)
		}
		return err
	}
}

// jmBeforeExecHook runs f once, right before a transaction is sent.
type jmBeforeExecHook struct{ f func() }

func (h *jmBeforeExecHook) DialHook(n redis.DialHook) redis.DialHook          { return n }
func (h *jmBeforeExecHook) ProcessHook(n redis.ProcessHook) redis.ProcessHook { return n }
func (h *jmBeforeExecHook) ProcessPipelineHook(n redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if f := h.f; f != nil && len(cmds) > 0 && cmds[0].Name() == "multi" {
			h.f = nil
			f()
		}
		return n(ctx, cmds)
	}
}

// jmLostAnswer lets the server do a transaction and loses the answer.
type jmLostAnswer struct{ on bool }

func (h *jmLostAnswer) DialHook(n redis.DialHook) redis.DialHook          { return n }
func (h *jmLostAnswer) ProcessHook(n redis.ProcessHook) redis.ProcessHook { return n }
func (h *jmLostAnswer) ProcessPipelineHook(n redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		err := n(ctx, cmds)
		if h.on && len(cmds) > 0 && cmds[0].Name() == "multi" {
			for _, c := range cmds {
				c.SetErr(io.EOF)
			}
			return io.EOF
		}
		return err
	}
}

// oncePrefetched runs f once, after the rename has read everything in one
// round trip and before it writes.
func oncePrefetched(t *testing.T, f func()) (ran func() bool) {
	t.Helper()
	done := false
	jmRenamePrefetched = func() {
		if !done {
			done = true
			f()
		}
	}
	t.Cleanup(func() { jmRenamePrefetched = nil })
	return func() bool { return done }
}

// A rename that replaces an empty folder fails when another client puts a file
// into that folder in the meantime. The other client's write is reduced to the
// entry alone, so that only the WATCH of the folder's entries can see it.
func TestJMRenameGuessWatchesTheReplacedFolder(t *testing.T) {
	for _, tc := range []struct {
		name       string
		dstDir     bool // the caller said that the new name is a folder
		beforeExec bool // the file arrives after the last read
	}{
		{"guessed as a folder, after the reads", true, false},
		{"guessed as a file, after the reads", false, false},
		{"guessed as a file, before the write", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, _ := countedMeta(t)
			setWatchBatch(t, true)
			src := aheadDir(t, m, RootInode, "src", 6001)
			dst := aheadDir(t, m, RootInode, "dst", 6002)
			c := uncounted(m)
			defer c.Close()
			fill := func() { c.HSet(Background(), m.entryKey(dst), "saved", m.packEntry(TypeFile, 6003)) }
			ran := func() bool { return true }
			if tc.beforeExec {
				m.rdb.AddHook(&jmBeforeExecHook{fill})
			} else {
				ran = oncePrefetched(t, fill)
			}
			m.JMRenameGuess(RootInode, "src", src, RootInode, "dst", dst, tc.dstDir)
			var i, ti Ino
			var a, ta Attr
			if st := m.doRename(Background(), RootInode, "src", RootInode, "dst", 0, &i, &ti, &a, &ta); st != syscall.ENOTEMPTY {
				t.Fatalf("rename over a folder that got a file: %v, want ENOTEMPTY", st)
			}
			if !ran() {
				t.Fatal("the rename did not read in one round trip")
			}
		})
	}
}

// A guard record that appears between the reads and the write stops the rename.
func TestJMRenameGuessWatchesTheGuard(t *testing.T) {
	m, _ := countedMeta(t)
	setWatchBatch(t, true)
	src := aheadFile(t, m, RootInode, "src", 6101)
	c := uncounted(m)
	defer c.Close()
	ran := oncePrefetched(t, func() { c.Set(Background(), replaceguard.Key(uint64(src)), "not a record", 0) })
	m.JMRenameGuess(RootInode, "src", src, RootInode, "dst", 0, false)
	var i, ti Ino
	var a, ta Attr
	if st := m.doRename(Background(), RootInode, "src", RootInode, "dst", 0, &i, &ti, &a, &ta); st != syscall.EIO {
		t.Fatalf("rename of a file that got a guard: %v, want EIO", st)
	}
	if !ran() {
		t.Fatal("the rename did not read in one round trip")
	}
}

// Another file than the guessed one is at the new name: its own attributes
// count, not those of the guessed file.
func TestJMRenameGuessOtherFileKeepsItsAttributes(t *testing.T) {
	m, _ := countedMeta(t)
	setWatchBatch(t, true)
	src := aheadFile(t, m, RootInode, "src", 6201)
	guessed := aheadFile(t, m, RootInode, "by", 6202)
	there := aheadFile(t, m, RootInode, "dst", 6203)
	var d dirStat
	var a, ta Attr
	if st := m.doTruncate(Background(), there, 0, 7777, &d, &a, true); st != 0 {
		t.Fatal(st)
	}
	m.JMRenameGuess(RootInode, "src", src, RootInode, "dst", guessed, false)
	var i, ti Ino
	st := m.doRename(Background(), RootInode, "src", RootInode, "dst", 0, &i, &ti, &a, &ta)
	if st != 0 || ti != there || ta.Length != 7777 {
		t.Fatalf("%v, replaced %d with length %d, want %d with length 7777", st, ti, ta.Length, there)
	}
}

// The server did the rename and the answer is lost: the rename says "unknown"
// (EIO), and both names are asked at the server after it.
func TestJMRenameLostAnswerIsUnknown(t *testing.T) {
	m, _ := countedMeta(t)
	setWatchBatch(t, true)
	ctx := Background()
	f := aheadFile(t, m, RootInode, "old", 6501)
	h := &jmLostAnswer{on: true}
	m.rdb.AddHook(h)
	if _, st := m.JMAskAhead(ctx, []JMAheadLink{{RootInode, "old", f}, {RootInode, "new", 0}}); st != 0 {
		t.Fatalf("ask ahead: %v", st)
	}
	var i, ti, ino Ino
	var a, ta Attr
	st := m.doRename(ctx, RootInode, "old", RootInode, "new", 0, &i, &ti, &a, &ta)
	h.on = false
	if st != syscall.EIO {
		t.Fatalf("a rename with a lost answer: %v, want EIO", st)
	}
	if st := m.doLookup(ctx, RootInode, "old", &ino, &a); st != syscall.ENOENT {
		t.Fatalf("the old name after it: %v, want ENOENT", st)
	}
	if st := m.doLookup(ctx, RootInode, "new", &ino, &a); st != 0 || ino != f {
		t.Fatalf("the new name after it: inode %d, %v, want %d", ino, st, f)
	}
}
