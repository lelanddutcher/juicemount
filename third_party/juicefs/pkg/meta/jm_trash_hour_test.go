/*
 * JuiceMount-owned test (patch 0050). Not part of upstream JuiceFS.
 *
 * Needs JM_WATCH_BATCH_TEST_REDIS_URL, as redis_watch_batch_test.go.
 */

package meta

import (
	"hash/fnv"
	"syscall"
	"testing"
	"time"
)

func jmLockOf(key string) uint32 {
	h := fnv.New32()
	_, _ = h.Write([]byte(key))
	return h.Sum32() % nlocks
}

func withTrash(t *testing.T, m *redisMeta) {
	t.Helper()
	format := *m.getFormat()
	format.TrashDays = 1
	if err := m.Init(&format, false); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Load(false); err != nil {
		t.Fatal(err)
	}
}

// The first rename of an hour that replaces a file makes the trash folder of
// the hour. In a folder that has the same lock as the trash it waited for
// itself for ever.
func TestJMFirstReplaceOfAnHour(t *testing.T) {
	for _, withGuess := range []bool{false, true} {
		first, _ := countedMeta(t)
		withTrash(t, first)
		m := aheadPeer(t) // not first: its one connection is a second reason to wait
		setWatchBatch(t, true)
		ctx := Background()
		folder := Ino(3000)
		for jmLockOf(m.inodeKey(folder)) != jmLockOf(m.inodeKey(TrashInode)) {
			folder++
		}
		d := aheadDir(t, m, RootInode, "d", folder)
		forget := func() {
			m.Lock()
			m.subTrash.name, m.subTrash.inode = "", 0
			m.Unlock()
		}
		// Round 0: nobody has made the folder of this hour. Round 1: another
		// client has, and this one does not know it. Round 2: known.
		for round := 0; round < 3; round++ {
			if round < 2 {
				forget()
			}
			old := aheadFile(t, m, d, "old", 900001+Ino(10*round))
			replaced := aheadFile(t, m, d, "new", 900002+Ino(10*round))
			if withGuess {
				m.JMRenameGuess(d, "old", old, d, "new", replaced, false)
			}
			type result struct {
				st       syscall.Errno
				ino, was Ino
			}
			done := make(chan result, 1)
			go func() {
				var i, ti Ino
				var a, ta Attr
				st := m.doRename(ctx, d, "old", d, "new", 0, &i, &ti, &a, &ta)
				done <- result{st, i, ti}
			}()
			select {
			case r := <-done:
				if r.st != 0 || r.ino != old || r.was != replaced {
					t.Fatalf("guess %v, round %d: %v, inode %d over %d, want %d over %d", withGuess, round, r.st, r.ino, r.was, old, replaced)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("guess %v, round %d: the rename waits for itself", withGuess, round)
			}
			hour := time.Now().UTC().Format("2006-01-02-15")
			var trash, kept Ino
			if st := m.doLookup(ctx, TrashInode, hour, &trash, nil); st != 0 {
				t.Fatalf("round %d: the trash folder of the hour: %v", round, st)
			}
			if st := m.doLookup(ctx, trash, m.trashEntry(d, replaced, "new"), &kept, nil); st != 0 || kept != replaced {
				t.Fatalf("round %d: the replaced file is not in the trash: inode %d, %v", round, kept, st)
			}
			if st := m.doUnlink(ctx, d, "new", &Attr{}); st != 0 {
				t.Fatal(st)
			}
		}
	}
}

// A rename that replaces nothing makes no trash folder, and one whose folder
// is known asks for it no more.
func TestJMTrashFolderOnlyForAReplace(t *testing.T) {
	m, wc := countedMeta(t)
	setWatchBatch(t, true)
	ctx := Background()
	withTrash(t, m)
	d := aheadDir(t, m, RootInode, "d", 5001)
	aheadFile(t, m, d, "a", 900001)
	mv := func(from, to string) int {
		t.Helper()
		var i, ti Ino
		var a, ta Attr
		before := int(wc.n.Load())
		if st := m.doRename(ctx, d, from, d, to, 0, &i, &ti, &a, &ta); st != 0 {
			t.Fatalf("%s to %s: %v", from, to, st)
		}
		return int(wc.n.Load()) - before
	}
	mv("a", "b")
	if m.subTrash.name != "" {
		t.Fatal("a rename over nothing asked for the trash folder")
	}
	var first, later int
	for n := 0; n < 3; n++ {
		aheadFile(t, m, d, "a", 900010+Ino(n))
		trips := mv("a", "b")
		if n == 0 {
			first = trips
		} else if later = trips; later >= first {
			t.Fatalf("replace %d: %d round trips, the first of the hour %d", n, later, first)
		}
	}
	t.Logf("round trips: first replace of an hour %d, later %d", first, later)
}
