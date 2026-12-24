/*
 * JuiceMount-owned test (patch 0048). Not part of upstream JuiceFS.
 *
 * Needs JM_WATCH_BATCH_TEST_REDIS_URL, as redis_watch_batch_test.go.
 */

package meta

import (
	"syscall"
	"testing"
	"time"
)

type expectTest struct {
	*testing.T
	m    *redisMeta
	wc   *writeCounter
	inos map[string]Ino
}

func newExpectTest(t *testing.T, names ...string) *expectTest {
	m, wc := countedMeta(t)
	setWatchBatch(t, true)
	return &expectTest{T: t, m: m, wc: wc, inos: renameFixture(t, m, names...)}
}

// state is what an application that looks at the file now expects of it.
func (e *expectTest) state(ino Ino) JMRenameExpectation {
	e.Helper()
	var a Attr
	if st := e.m.doGetAttr(Background(), ino, &a); st != 0 {
		e.Fatalf("getattr %d: %v", ino, st)
	}
	return JMRenameExpectation{Inode: ino, Length: a.Length,
		MtimeNs: a.Mtime*1e9 + int64(a.Mtimensec), CtimeNs: a.Ctime*1e9 + int64(a.Ctimensec)}
}

func (e *expectTest) rename(from, to string, flags uint32) syscall.Errno {
	return e.m.doRename(Background(), RootInode, from, RootInode, to, flags, new(Ino), new(Ino), new(Attr), new(Attr))
}

func (e *expectTest) at(name string) (ino Ino) {
	e.Helper()
	if st := e.m.doLookup(Background(), RootInode, name, &ino, &Attr{}); st != 0 && st != syscall.ENOENT {
		e.Fatalf("lookup %s: %v", name, st)
	}
	return ino
}

func (e *expectTest) kept() int {
	e.m.jmExpect.Lock()
	defer e.m.jmExpect.Unlock()
	return len(e.m.jmExpect.bySrc)
}

// The rename takes the name from the file that its caller looked at, at the
// cost of a rename without an expectation, and the expectation ends with it.
func TestJMRenameExpectReplaces(t *testing.T) {
	e := newExpectTest(t, "new", "old")
	e.m.JMRenameExpect(e.inos["new"], e.state(e.inos["old"]))
	e.wc.n.Store(0)
	if st := e.rename("new", "old", 0); st != 0 {
		t.Fatal(st)
	}
	if got := e.wc.n.Load(); got != 4 {
		t.Errorf("%d round trips, want 4 as before", got)
	}
	if e.at("old") != e.inos["new"] || e.at("new") != 0 || e.kept() != 0 {
		t.Errorf("old=%d new=%d kept=%d", e.at("old"), e.at("new"), e.kept())
	}
	assertNoWatches(t, e.m)
}

// Everything that a teammate can do to the file between the look and the rename
// makes the rename fail, and nothing has changed.
func TestJMRenameExpectRefuses(t *testing.T) {
	bg := Background()
	for name, change := range map[string]func(e *expectTest, old Ino) syscall.Errno{
		"replaced": func(e *expectTest, old Ino) syscall.Errno { return e.rename("theirs", "old", 0) },
		"gone":     func(e *expectTest, old Ino) syscall.Errno { return e.m.doUnlink(bg, RootInode, "old", &Attr{}) },
		"moved":    func(e *expectTest, old Ino) syscall.Errno { return e.rename("old", "elsewhere", 0) },
		"longer": func(e *expectTest, old Ino) syscall.Errno {
			return e.m.doTruncate(bg, old, 0, 5, &dirStat{}, &Attr{}, true)
		},
		"written": func(e *expectTest, old Ino) syscall.Errno {
			return e.m.doWrite(bg, old, 0, 0, Slice{Id: 77, Size: 4, Len: 4}, time.Now(), new(int), &dirStat{}, &Attr{})
		},
		"another date": func(e *expectTest, old Ino) syscall.Errno {
			a := Attr{Mtime: 1000, Mtimensec: 7}
			return e.m.doSetAttr(bg, old, SetAttrMtime, 0, &a)
		},
		"another mode": func(e *expectTest, old Ino) syscall.Errno {
			return e.m.doSetAttr(bg, old, SetAttrMode, 0, &Attr{Mode: 0600})
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newExpectTest(t, "new", "old", "theirs")
			e.m.JMRenameExpect(e.inos["new"], e.state(e.inos["old"]))
			time.Sleep(time.Millisecond) // another change time
			if st := change(e, e.inos["old"]); st != 0 {
				t.Fatal(st)
			}
			there := e.at("old")
			if st := e.rename("new", "old", 0); st != syscall.EBUSY {
				t.Errorf("rename: %v, want EBUSY", st)
			}
			if e.at("old") != there || e.at("new") != e.inos["new"] {
				t.Errorf("old=%d want %d, new=%d want %d", e.at("old"), there, e.at("new"), e.inos["new"])
			}
			if e.kept() != 0 {
				t.Error("the expectation outlived its rename")
			}
			assertNoWatches(t, e.m)
		})
	}
}

// A change that lands inside the transaction, after its reads, restarts it, and
// the comparison is made again.
func TestJMRenameExpectInsideTheTransaction(t *testing.T) {
	e := newExpectTest(t, "new", "old", "theirs")
	other, _ := newRedisMeta("redis", watchBatchURL(t)[len("redis://"):], testConfig())
	theirs := other.(*redisMeta)
	defer theirs.rdb.Close()
	if _, err := theirs.Load(false); err != nil {
		t.Fatal(err)
	}
	want := e.state(e.inos["old"])
	e.m.JMRenameExpect(e.inos["new"], want)
	once := false
	jmBeforeExec = func() {
		if !once {
			once = true
			if st := theirs.doRename(Background(), RootInode, "theirs", RootInode, "old", 0, new(Ino), new(Ino), new(Attr), new(Attr)); st != 0 {
				t.Error(st)
			}
		}
	}
	defer func() { jmBeforeExec = nil }()
	if st := e.rename("new", "old", 0); st != syscall.EBUSY || !once {
		t.Errorf("rename: %v (%v), want EBUSY", st, once)
	}
	if e.at("old") != e.inos["theirs"] {
		t.Error("the teammate's file is not at the name")
	}
}

func TestJMRenameExpectEdges(t *testing.T) {
	stage := jmStagePrefix + "0123456789abcdef-1-2-3-old"
	// The name of an upload replaces nothing that the app did not name: this
	// process may have started after the app said it.
	e := newExpectTest(t, stage, "old", "plain")
	if st := e.rename(stage, "old", 0); st != syscall.EBUSY {
		t.Errorf("a stage without an expectation: %v, want EBUSY", st)
	}
	if st := e.rename("plain", "old", 0); st != 0 {
		t.Errorf("an ordinary rename: %v", st)
	}
	if st := e.rename(stage, "free", 0); st != 0 {
		t.Errorf("a stage to a free name: %v", st)
	}

	// Without the change time the other values decide.
	e = newExpectTest(t, "new", "old")
	want := e.state(e.inos["old"])
	want.CtimeNs = 0
	e.m.JMRenameExpect(e.inos["new"], want)
	if st := e.rename("new", "old", 0); st != 0 {
		t.Errorf("without a change time: %v", st)
	}

	// Taken back; for another file; for a rename that replaces nothing.
	e = newExpectTest(t, "new", "old", "other")
	want = JMRenameExpectation{Inode: 1 << 40}
	e.m.JMRenameExpect(e.inos["new"], want)
	e.m.JMRenameForget(e.inos["new"])
	e.m.JMRenameExpect(e.inos["other"], want)
	if st := e.rename("new", "old", 0); st != 0 {
		t.Errorf("taken back: %v", st)
	}
	if st := e.rename("other", "conflict", RenameNoReplace); st != 0 {
		t.Errorf("no-replace: %v", st)
	}
}

func TestJMRenameExpectsDoNotPileUp(t *testing.T) {
	m := &redisMeta{}
	for i := 0; i < jmExpectsMax; i++ {
		m.JMRenameExpect(Ino(i+10), JMRenameExpectation{})
	}
	for ino, was := range m.jmExpect.bySrc {
		was.at = was.at.Add(-2 * jmExpectAge)
		m.jmExpect.bySrc[ino] = was
	}
	if m.JMRenameExpect(5, JMRenameExpectation{}); len(m.jmExpect.bySrc) != 1 {
		t.Errorf("%d kept", len(m.jmExpect.bySrc))
	}
}
