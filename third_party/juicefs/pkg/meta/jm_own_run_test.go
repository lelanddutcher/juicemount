/*
 * JuiceMount-owned test (patch 0056). Not part of upstream JuiceFS.
 *
 * The tests with an engine need JM_WATCH_BATCH_TEST_REDIS_URL, as
 * redis_watch_batch_test.go.
 */

package meta

import (
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func (e *expectTest) run(ino Ino) JMOwnRun {
	r, _ := e.m.JMOwnRun(ino)
	return r
}

func (e *expectTest) now(ino Ino) JMFileState {
	s := e.state(ino)
	return JMFileState{Mtime: s.MtimeNs, Ctime: s.CtimeNs}
}

func writeAs(m *redisMeta, ino Ino) syscall.Errno {
	time.Sleep(time.Millisecond) // another change time
	return m.doWrite(Background(), ino, 0, 0, Slice{Id: 77, Size: 4, Len: 4}, time.Now(), new(int), &dirStat{}, &Attr{})
}

// Whatever another client does to the file ends the run, and the next one starts with
// what that client left. Its own changes of every kind go on with it.
func TestJMOwnRunEndsWithAnotherClientsChange(t *testing.T) {
	bg := Background()
	changes := map[string]func(m *redisMeta, ino Ino) syscall.Errno{
		"written": writeAs,
		"a new length": func(m *redisMeta, ino Ino) syscall.Errno {
			return m.doTruncate(bg, ino, 0, 9, &dirStat{}, &Attr{}, true)
		},
		"another date": func(m *redisMeta, ino Ino) syscall.Errno {
			return m.doSetAttr(bg, ino, SetAttrMtime, 0, &Attr{Mtime: 1000, Mtimensec: 7})
		},
		"the date it had": func(m *redisMeta, ino Ino) syscall.Errno {
			var a Attr
			if st := m.doGetAttr(bg, ino, &a); st != 0 {
				return st
			}
			was := Attr{Mtime: a.Mtime, Mtimensec: a.Mtimensec}
			if st := writeAs(m, ino); st != 0 {
				return st
			}
			return m.doSetAttr(bg, ino, SetAttrMtime, 0, &was)
		},
		"another name": func(m *redisMeta, ino Ino) syscall.Errno {
			return m.doRename(bg, RootInode, "f", RootInode, "g", 0, new(Ino), new(Ino), new(Attr), new(Attr))
		},
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			e := newExpectTest(t, "f")
			f := e.inos["f"]
			other := &redisMeta{baseMeta: e.m.baseMeta, rdb: e.m.rdb, prefix: e.m.prefix}
			first := e.now(f)
			if st := writeAs(e.m, f); st != 0 {
				t.Fatal(st)
			}
			mine := e.run(f)
			if mine.ID == 0 || mine.End != e.now(f) {
				t.Fatalf("after a write: %+v, the file has %+v", mine, e.now(f))
			}
			if !mine.Born && mine.Start != first {
				t.Errorf("the run starts with %+v, the file had %+v", mine.Start, first)
			}
			time.Sleep(time.Millisecond)
			if st := change(e.m, f); st != 0 {
				t.Fatal(st)
			}
			if got := e.run(f); got.ID != mine.ID || got.End != e.now(f) {
				t.Errorf("after a change of its own: %+v, want the run %d up to %+v", got, mine.ID, e.now(f))
			}

			e = newExpectTest(t, "f")
			f = e.inos["f"]
			other = &redisMeta{baseMeta: e.m.baseMeta, rdb: e.m.rdb, prefix: e.m.prefix}
			if st := writeAs(e.m, f); st != 0 {
				t.Fatal(st)
			}
			mine = e.run(f)
			time.Sleep(time.Millisecond)
			if st := change(other, f); st != 0 {
				t.Fatal(st)
			}
			theirs := e.now(f)
			if got := e.run(f); got.End == theirs {
				t.Error("the run has a change of another client")
			}
			if st := writeAs(e.m, f); st != 0 {
				t.Fatal(st)
			}
			if got := e.run(f); got.ID == mine.ID || got.Born || got.Start != theirs || got.End != e.now(f) {
				t.Errorf("after another client: %+v, want a new run from %+v to %+v", got, theirs, e.now(f))
			}
		})
	}
}

// A file that this process made has a run from its birth.
func TestJMOwnRunOfANewFile(t *testing.T) {
	e := newExpectTest(t)
	var ino Ino = 4711
	attr := Attr{Typ: TypeFile, Mode: 0644, Nlink: 1, Parent: RootInode}
	if st := e.m.doMknod(Background(), RootInode, "new", TypeFile, 0644, 0, "", &ino, &attr); st != 0 {
		t.Fatal(st)
	}
	if st := writeAs(e.m, ino); st != 0 {
		t.Fatal(st)
	}
	if st := e.rename("new", "clip", 0); st != 0 {
		t.Fatal(st)
	}
	if got := e.run(ino); !got.Born || got.End != e.now(ino) {
		t.Errorf("%+v, want a run from the birth to %+v", got, e.now(ino))
	}
}

func TestJMOwnRunKeepsTheLastFiles(t *testing.T) {
	var r jmOwnRuns
	for i := range 3 * jmOwnRunsMax {
		r.note(Ino(i+1), nil, &Attr{Mtime: int64(i)})
		r.note(7, &Attr{Mtime: 7}, &Attr{Mtime: 7})
	}
	if len(r.files) > jmOwnRunsMax+1 {
		t.Errorf("%d files", len(r.files))
	}
	for _, ino := range []Ino{7, 3 * jmOwnRunsMax} {
		if _, ok := r.of(ino); !ok {
			t.Errorf("the file %d, used a moment ago, is gone", ino)
		}
	}
}

// JuiceFS commits the parts of a file in different chunks at the same time. Their notes
// come in the order in which the server has them: no part is committed before the one
// before it is noted.
func TestJMOwnRunOfPartsAtTheSameTime(t *testing.T) {
	e := newExpectTest(t, "f")
	f := e.inos["f"]
	if st := writeAs(e.m, f); st != 0 {
		t.Fatal(st)
	}
	mine := e.run(f)
	was := e.now(f)
	opt := *e.m.rdb.(*redis.Client).Options() // the test looks while a part has a connection
	opt.PoolSize, opt.MaxIdleConns = 8, 8
	_ = e.m.rdb.Close()
	e.m.rdb = redis.NewClient(&opt)
	e.m.jmOwn.Lock() // the first note waits here
	var parts sync.WaitGroup
	part := func(i int) {
		parts.Go(func() {
			slice := Slice{Id: uint64(100 + i), Size: 4, Len: 4}
			if st := e.m.doWrite(Background(), f, uint32(i), 0, slice, time.Now(), new(int), &dirStat{}, &Attr{}); st != 0 {
				t.Error(st)
			}
		})
	}
	part(0)
	first := was
	for end := time.Now().Add(5 * time.Second); first == was && time.Now().Before(end); time.Sleep(time.Millisecond) {
		first = e.now(f)
	}
	part(1)
	time.Sleep(100 * time.Millisecond)
	if got := e.now(f); first == was || got != first {
		t.Errorf("the second part is on the server and the first one is not noted: %+v, %+v, %+v", was, first, got)
	}
	e.m.jmOwn.Unlock()
	parts.Wait()
	if got := e.run(f); got.ID != mine.ID || got.End != e.now(f) {
		t.Errorf("%+v, want the run %d up to %+v", got, mine.ID, e.now(f))
	}
}
