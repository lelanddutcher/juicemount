/*
 * JuiceMount-owned test (patch 0058). Not part of upstream JuiceFS.
 *
 * Needs JM_WATCH_BATCH_TEST_REDIS_URL, as redis_watch_batch_test.go.
 */

package meta

import (
	"syscall"
	"testing"
	"time"
)

func (e *expectTest) unlink(name string) syscall.Errno {
	return e.m.doUnlink(Background(), RootInode, name, &Attr{})
}

func (e *expectTest) unlinksKept() int {
	e.m.jmUnlink.Lock()
	defer e.m.jmUnlink.Unlock()
	return len(e.m.jmUnlink.byName)
}

// The unlink removes the file that its caller looked at, in as many round trips
// as one without an expectation, and the expectation ends with it.
func TestJMUnlinkExpectRemoves(t *testing.T) {
	// An unlink takes 3 or 4 round trips (the trash folder is looked up now and then).
	e := newExpectTest(t, "x", "a", "b", "c")
	before := int64(0)
	for _, name := range []string{"a", "b", "c"} {
		e.wc.n.Store(0)
		if st := e.unlink(name); st != 0 {
			t.Fatal(st)
		}
		before = max(before, e.wc.n.Load())
	}
	e.m.JMUnlinkExpect(RootInode, "x", e.state(e.inos["x"]))
	e.wc.n.Store(0)
	if st := e.unlink("x"); st != 0 {
		t.Fatal(st)
	}
	if got := e.wc.n.Load(); got > before {
		t.Errorf("%d round trips, want at most %d as without an expectation", got, before)
	}
	if e.at("x") != 0 || e.unlinksKept() != 0 {
		t.Errorf("x=%d kept=%d", e.at("x"), e.unlinksKept())
	}
	assertNoWatches(t, e.m)
}

// Everything that a teammate can do to the file between the look and the unlink
// makes the unlink fail, and nothing has changed.
func TestJMUnlinkExpectRefuses(t *testing.T) {
	bg := Background()
	for name, change := range map[string]func(e *expectTest, x Ino) syscall.Errno{
		"replaced": func(e *expectTest, x Ino) syscall.Errno {
			return e.m.doRename(bg, RootInode, "theirs", RootInode, "x", 0, new(Ino), new(Ino), new(Attr), new(Attr))
		},
		"longer": func(e *expectTest, x Ino) syscall.Errno {
			return e.m.doTruncate(bg, x, 0, 5, &dirStat{}, &Attr{}, true)
		},
		"written": func(e *expectTest, x Ino) syscall.Errno {
			return e.m.doWrite(bg, x, 0, 0, Slice{Id: 77, Size: 4, Len: 4}, time.Now(), new(int), &dirStat{}, &Attr{})
		},
		"another date": func(e *expectTest, x Ino) syscall.Errno {
			a := Attr{Mtime: 1000, Mtimensec: 7}
			return e.m.doSetAttr(bg, x, SetAttrMtime, 0, &a)
		},
		"another mode, with the change time": func(e *expectTest, x Ino) syscall.Errno {
			return e.m.doSetAttr(bg, x, SetAttrMode, 0, &Attr{Mode: 0600})
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newExpectTest(t, "x", "theirs")
			e.m.JMUnlinkExpect(RootInode, "x", e.state(e.inos["x"]))
			time.Sleep(time.Millisecond) // another change time
			if st := change(e, e.inos["x"]); st != 0 {
				t.Fatal(st)
			}
			there := e.at("x")
			if st := e.unlink("x"); st != syscall.EBUSY {
				t.Errorf("unlink: %v, want EBUSY", st)
			}
			if e.at("x") != there {
				t.Errorf("x=%d, want %d", e.at("x"), there)
			}
			if e.unlinksKept() != 0 {
				t.Error("the expectation outlived its unlink")
			}
			if st := e.unlink("x"); st != 0 {
				t.Errorf("the next unlink, without one: %v", st)
			}
			assertNoWatches(t, e.m)
		})
	}
}

// A change that lands inside the transaction, after its reads, restarts it, and
// the comparison is made again.
func TestJMUnlinkExpectInsideTheTransaction(t *testing.T) {
	e := newExpectTest(t, "x", "theirs")
	other, _ := newRedisMeta("redis", watchBatchURL(t)[len("redis://"):], testConfig())
	theirs := other.(*redisMeta)
	defer theirs.rdb.Close()
	if _, err := theirs.Load(false); err != nil {
		t.Fatal(err)
	}
	e.m.JMUnlinkExpect(RootInode, "x", e.state(e.inos["x"]))
	once := false
	jmBeforeUnlinkExec = func() {
		if !once {
			once = true
			if st := theirs.doRename(Background(), RootInode, "theirs", RootInode, "x", 0, new(Ino), new(Ino), new(Attr), new(Attr)); st != 0 {
				t.Error(st)
			}
		}
	}
	defer func() { jmBeforeUnlinkExec = nil }()
	if st := e.unlink("x"); st != syscall.EBUSY || !once {
		t.Errorf("unlink: %v (%v), want EBUSY", st, once)
	}
	if e.at("x") != e.inos["theirs"] {
		t.Error("the teammate's file is not at the name")
	}
}

func TestJMUnlinkExpectEdges(t *testing.T) {
	// Without the change time the other values decide: a mode or a tag of this
	// Mac's own moves only that.
	e := newExpectTest(t, "x")
	want := e.state(e.inos["x"])
	want.CtimeNs = 0
	e.m.JMUnlinkExpect(RootInode, "x", want)
	time.Sleep(time.Millisecond)
	if st := e.m.doSetAttr(Background(), e.inos["x"], SetAttrMode, 0, &Attr{Mode: 0600}); st != 0 {
		t.Fatal(st)
	}
	if st := e.unlink("x"); st != 0 {
		t.Errorf("without a change time: %v", st)
	}

	// Taken back; for another name; for another folder; a name that is gone.
	e = newExpectTest(t, "x", "y")
	e.m.JMUnlinkExpect(RootInode, "x", JMRenameExpectation{Inode: 1 << 40})
	e.m.JMUnlinkForget(RootInode, "x")
	e.m.JMUnlinkExpect(RootInode, "other", JMRenameExpectation{Inode: 1 << 40})
	e.m.JMUnlinkExpect(RootInode+1000, "y", JMRenameExpectation{Inode: 1 << 40})
	if st := e.unlink("x"); st != 0 {
		t.Errorf("taken back: %v", st)
	}
	if st := e.unlink("y"); st != 0 {
		t.Errorf("an expectation for another folder: %v", st)
	}
	e.m.JMUnlinkExpect(RootInode, "x", JMRenameExpectation{Inode: e.inos["x"]})
	if st := e.unlink("x"); st != syscall.ENOENT {
		t.Errorf("gone: %v", st)
	}
	if e.unlinksKept() != 2 { // other and the one of the other folder
		t.Errorf("%d kept, want 2", e.unlinksKept())
	}

	// One that no unlink met for a minute is not used any more.
	e = newExpectTest(t, "x")
	e.m.JMUnlinkExpect(RootInode, "x", JMRenameExpectation{Inode: 1 << 40})
	e.m.jmUnlink.Lock()
	old := e.m.jmUnlink.byName[jmUnlinkKey{RootInode, "x"}]
	old.at = old.at.Add(-2 * jmUnlinkExpectAge)
	e.m.jmUnlink.byName[jmUnlinkKey{RootInode, "x"}] = old
	e.m.jmUnlink.Unlock()
	if st := e.unlink("x"); st != 0 {
		t.Errorf("an old expectation: %v", st)
	}

	// One file under two names: each name goes by its own unlink.
	e = newExpectTest(t, "x")
	if st := e.m.doLink(Background(), e.inos["x"], RootInode, "x2", &Attr{}); st != 0 {
		t.Fatal(st)
	}
	want = e.state(e.inos["x"])
	want.CtimeNs = 0
	e.m.JMUnlinkExpect(RootInode, "x2", want)
	if st := e.unlink("x2"); st != 0 {
		t.Errorf("a second name: %v", st)
	}
	if e.at("x") != e.inos["x"] {
		t.Error("the first name went with the second")
	}

	// A folder is not a file: rmdir does not look at it, and an unlink refuses it as before.
	e = newExpectTest(t)
	var dir Ino
	if st := e.m.Mkdir(Background(), RootInode, "d", 0755, 022, 0, &dir, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	e.m.JMUnlinkExpect(RootInode, "d", JMRenameExpectation{Inode: dir})
	if st := e.unlink("d"); st != syscall.EPERM {
		t.Errorf("unlink of a folder: %v, want EPERM", st)
	}
}

func TestJMUnlinkExpectsDoNotPileUp(t *testing.T) {
	m := &redisMeta{}
	for i := 0; i < jmExpectsMax; i++ {
		m.JMUnlinkExpect(Ino(i+10), "x", JMRenameExpectation{})
	}
	for k, was := range m.jmUnlink.byName {
		was.at = was.at.Add(-2 * jmExpectAge)
		m.jmUnlink.byName[k] = was
	}
	if m.JMUnlinkExpect(5, "x", JMRenameExpectation{}); len(m.jmUnlink.byName) != 1 {
		t.Errorf("%d kept", len(m.jmUnlink.byName))
	}
}

// JMUnlinkIf (what=3) removes only the exact expected file atomically without
// process-local expectation state, and returns EBUSY on any change or replacement
// including a directory or an in-transaction race.
func TestJMUnlinkIfAtomic(t *testing.T) {
	bg := Background()
	t.Run("removes matching file without leaving expectation state", func(t *testing.T) {
		e := newExpectTest(t, "x")
		want := e.state(e.inos["x"])
		if st := e.m.JMUnlinkIf(bg, RootInode, "x", want); st != 0 {
			t.Fatalf("JMUnlinkIf match: %v", st)
		}
		if e.at("x") != 0 || e.unlinksKept() != 0 {
			t.Errorf("x=%d kept=%d", e.at("x"), e.unlinksKept())
		}
		if st := e.m.JMUnlinkIf(bg, RootInode, "x", want); st != syscall.ENOENT {
			t.Errorf("JMUnlinkIf missing: %v, want ENOENT", st)
		}
		assertNoWatches(t, e.m)
	})

	t.Run("refuses changed, replaced, and directory entries", func(t *testing.T) {
		e := newExpectTest(t, "x", "theirs")
		want := e.state(e.inos["x"])
		time.Sleep(time.Millisecond)
		if st := e.m.doSetAttr(bg, e.inos["x"], SetAttrMode, 0, &Attr{Mode: 0600}); st != 0 {
			t.Fatal(st)
		}
		if st := e.m.JMUnlinkIf(bg, RootInode, "x", want); st != syscall.EBUSY {
			t.Errorf("changed ctime: %v, want EBUSY", st)
		}
		if e.at("x") != e.inos["x"] {
			t.Error("changed file was deleted")
		}
		if st := e.m.doRename(bg, RootInode, "theirs", RootInode, "x", 0, new(Ino), new(Ino), new(Attr), new(Attr)); st != 0 {
			t.Fatal(st)
		}
		if st := e.m.JMUnlinkIf(bg, RootInode, "x", want); st != syscall.EBUSY {
			t.Errorf("replaced: %v, want EBUSY", st)
		}
		if e.at("x") != e.inos["theirs"] {
			t.Error("replaced file was deleted")
		}
		var dir Ino
		if st := e.m.Mkdir(bg, RootInode, "d", 0755, 022, 0, &dir, &Attr{}); st != 0 {
			t.Fatal(st)
		}
		if st := e.m.JMUnlinkIf(bg, RootInode, "d", want); st != syscall.EBUSY {
			t.Errorf("directory: %v, want EBUSY", st)
		}
		assertNoWatches(t, e.m)
	})

	t.Run("restarts and refuses on concurrent replacement inside transaction", func(t *testing.T) {
		e := newExpectTest(t, "x", "theirs")
		other, _ := newRedisMeta("redis", watchBatchURL(t)[len("redis://"):], testConfig())
		theirs := other.(*redisMeta)
		defer theirs.rdb.Close()
		if _, err := theirs.Load(false); err != nil {
			t.Fatal(err)
		}
		want := e.state(e.inos["x"])
		once := false
		jmBeforeUnlinkExec = func() {
			if !once {
				once = true
				if st := theirs.doRename(bg, RootInode, "theirs", RootInode, "x", 0, new(Ino), new(Ino), new(Attr), new(Attr)); st != 0 {
					t.Error(st)
				}
			}
		}
		defer func() { jmBeforeUnlinkExec = nil }()
		if st := e.m.JMUnlinkIf(bg, RootInode, "x", want); st != syscall.EBUSY || !once {
			t.Errorf("JMUnlinkIf race: %v (%v), want EBUSY", st, once)
		}
		if e.at("x") != e.inos["theirs"] {
			t.Error("concurrent replacement was deleted")
		}
		assertNoWatches(t, e.m)
	})
}
