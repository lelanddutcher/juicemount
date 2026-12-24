/*
 * JuiceMount-owned test (patches 0046, 0047, 0048 and 0050
 * together). Not part of upstream JuiceFS.
 *
 * Needs JM_WATCH_BATCH_TEST_REDIS_URL, as redis_watch_batch_test.go.
 */

package meta

import (
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// jmSized makes a file with that many bytes, and returns what a rename over it expects.
func jmSized(t *testing.T, m *redisMeta, folder Ino, name string, ino Ino, size uint64) JMRenameExpectation {
	t.Helper()
	aheadFile(t, m, folder, name, ino)
	if st := m.doTruncate(Background(), ino, 0, size, &dirStat{}, &Attr{}, true); st != 0 {
		t.Fatal(st)
	}
	return (&expectTest{T: t, m: m}).state(ino)
}

// Three rules meet in one rename: the caller guesses which files are at the two names
// (0046), it says what may be replaced (0048), and the trash folder of the hour can be
// missing (0050). A wrong guess must not decide what is compared, and a rename that
// starts again for the trash folder must still compare. The folder has the lock of the
// trash.
func TestJMRenameThreeRules(t *testing.T) {
	first, _ := countedMeta(t)
	withTrash(t, first)
	m := aheadPeer(t) // more than one connection: see TestJMFirstReplaceOfAnHour
	setWatchBatch(t, true)
	folder := Ino(3000)
	for jmLockOf(m.inodeKey(folder)) != jmLockOf(m.inodeKey(TrashInode)) {
		folder++
	}
	d := aheadDir(t, m, RootInode, "d", folder)
	next := Ino(700000)
	for _, guess := range []string{"no guess", "right", "another file", "nothing there"} {
		for _, expect := range []string{"nothing said", "met", "another file", "a former state", "the other file's state"} {
			for _, hour := range []string{"missing", "known"} {
				next += 10
				name := fmt.Sprintf("guess %s, expect %s, hour %s", guess, expect, hour)
				old := next + 1
				aheadFile(t, m, d, "new", old)
				there := jmSized(t, m, d, "x", next+2, 300)
				other := jmSized(t, m, d, "other", next+3, 700)
				if hour == "missing" {
					m.Lock()
					m.subTrash.name, m.subTrash.inode = "", 0
					m.Unlock()
				}
				switch guess {
				case "right":
					m.JMRenameGuess(d, "new", old, d, "x", there.Inode, false)
				case "another file":
					m.JMRenameGuess(d, "new", old, d, "x", other.Inode, false)
				case "nothing there":
					m.JMRenameGuess(d, "new", old, d, "x", 0, false)
				}
				want := syscall.EBUSY
				switch expect {
				case "nothing said":
					want = 0
				case "met":
					m.JMRenameExpect(old, there)
					want = 0
				case "another file":
					m.JMRenameExpect(old, other)
				case "a former state":
					was := there
					was.CtimeNs--
					m.JMRenameExpect(old, was)
				case "the other file's state":
					was := other
					was.Inode = there.Inode
					m.JMRenameExpect(old, was)
				}
				var ino, tino Ino
				done := make(chan syscall.Errno, 1)
				go func() { done <- m.doRename(Background(), d, "new", d, "x", 0, &ino, &tino, &Attr{}, &Attr{}) }()
				select {
				case st := <-done:
					if st != want {
						t.Errorf("%s: %v, want %v", name, st, want)
					}
				case <-time.After(10 * time.Second):
					t.Fatalf("%s: the rename waits for itself", name)
				}
				e := &expectTest{T: t, m: m}
				if e.kept() != 0 {
					t.Errorf("%s: what was said outlived its rename", name)
				}
				at := aheadAt(t, m, d, "x")
				if want != 0 {
					if at != there.Inode || aheadAt(t, m, d, "new") != old || e.state(at) != there {
						t.Errorf("%s: refused, and x is %d, want %d as it was", name, at, there.Inode)
					}
				} else {
					var trash, kept Ino
					if st := m.doLookup(Background(), TrashInode, time.Now().UTC().Format("2006-01-02-15"), &trash, nil); st != 0 {
						t.Fatalf("%s: the trash folder of the hour: %v", name, st)
					}
					if st := m.doLookup(Background(), trash, m.trashEntry(d, there.Inode, "x"), &kept, nil); st != 0 || kept != there.Inode {
						t.Errorf("%s: the replaced file is not in the trash: %d, %v", name, kept, st)
					}
					if at != old || tino != there.Inode {
						t.Errorf("%s: x is %d over %d, want %d over %d", name, at, tino, old, there.Inode)
					}
				}
				if aheadAt(t, m, d, "other") != other.Inode || e.state(other.Inode) != other {
					t.Errorf("%s: the other file changed", name)
				}
				for _, n := range []string{"new", "x", "other"} {
					if st := m.doUnlink(Background(), d, n, &Attr{}); st != 0 && st != syscall.ENOENT {
						t.Fatal(st)
					}
				}
			}
		}
	}
}

// All three cost no round trip more than the guess alone.
func TestJMRenameThreeRulesRoundTrips(t *testing.T) {
	m, wc := countedMeta(t)
	setWatchBatch(t, true)
	withTrash(t, m)
	d := aheadDir(t, m, RootInode, "d", 5001)
	for n := Ino(0); n < 2; n++ { // the first one makes the trash folder
		old := 900001 + 10*n
		aheadFile(t, m, d, "new", old)
		there := jmSized(t, m, d, fmt.Sprint("x", n), old+1, 300)
		m.JMRenameGuess(d, "new", old, d, fmt.Sprint("x", n), there.Inode, false)
		m.JMRenameExpect(old, there)
		wc.n.Store(0)
		if st := m.doRename(Background(), d, "new", d, fmt.Sprint("x", n), 0, new(Ino), new(Ino), &Attr{}, &Attr{}); st != 0 {
			t.Fatal(st)
		}
		if got := wc.n.Load(); n == 1 && got != 2 {
			t.Errorf("%d round trips, want 2", got)
		}
	}
}

// A program hides an open file over a name that somebody took (0047 with the others). The
// name is written down only by the rename that happens. When the server refuses the
// attribute, the rename runs again without it, and it still compares.
func TestJMRenameToAHiddenNameWithTheRules(t *testing.T) {
	first, _ := countedMeta(t)
	withTrash(t, first)
	first.rdb.Do(Background(), "ACL", "SETUSER", "jmnoxattr", "reset", "on", ">pw", "~[^x]*", "&*", "+@all")
	free := uncounted(first)
	t.Cleanup(func() { free.Do(Background(), "ACL", "DELUSER", "jmnoxattr"); _ = free.Close() })
	setWatchBatch(t, true)
	next := Ino(800000)
	for _, refused := range []bool{false, true} {
		m := aheadPeer(t)
		if refused {
			opt := *free.Options()
			opt.PoolSize, opt.MaxIdleConns = 8, 8
			opt.Username, opt.Password = "jmnoxattr", "pw"
			m.rdb = redis.NewClient(&opt)
			t.Cleanup(func() { _ = m.rdb.Close() })
		}
		for _, met := range []bool{true, false} {
			next += 10
			d := aheadDir(t, m, RootInode, fmt.Sprint("d", next), next)
			aheadFile(t, m, d, "shot.png", next+1)
			there := jmSized(t, m, d, ".nfs.20051234", next+2, 300)
			if !met {
				there.Length++
			}
			m.Lock()
			m.subTrash.name, m.subTrash.inode = "", 0
			m.Unlock()
			m.JMRenameGuess(d, "shot.png", next+1, d, ".nfs.20051234", there.Inode, false)
			m.JMRenameExpect(next+1, there)
			st := m.doRename(Background(), d, "shot.png", d, ".nfs.20051234", 0, new(Ino), new(Ino), &Attr{}, &Attr{})
			at, want, name := there.Inode, syscall.EBUSY, ""
			if met {
				at, want = next+1, 0
				if !refused {
					name = d.String() + "/shot.png"
				}
			}
			if st != want || aheadAt(t, m, d, ".nfs.20051234") != at {
				t.Errorf("refused %v, met %v: %v, the name has %d", refused, met, st, aheadAt(t, m, d, ".nfs.20051234"))
			}
			got, err := free.HGet(Background(), "x"+Ino(next+1).String(), JMFormerNameAttr).Result()
			if (err != nil && err != redis.Nil) || got != name {
				t.Errorf("refused %v, met %v: the former name is %q, %v, want %q", refused, met, got, err, name)
			}
			if e := (&expectTest{T: t, m: m}); e.kept() != 0 {
				t.Error("what was said outlived its rename")
			}
		}
	}
}
