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

// Patch 0060: JuiceFS proves whether the first transaction replaces the exact
// (Mtime, Ctime) this process saw when opening/listing the file, and fails safe
// whenever a teammate edits the file in between (including with the same Mtime).
func TestJMOwnRunSeenBeforeFirstWrite(t *testing.T) {
	fileAttr := func(mtimeSec, ctimeSec int64) *Attr {
		return &Attr{Typ: TypeFile, Mtime: mtimeSec, Ctime: ctimeSec}
	}

	t.Run("seen_matches_first_write", func(t *testing.T) {
		var r jmOwnRuns
		r.see(10, fileAttr(100, 100))
		r.note(10, fileAttr(100, 100), fileAttr(200, 200))
		got, ok := r.of(10)
		if !ok || !got.Seen || got.Born || got.Start != (JMFileState{100e9, 100e9}) {
			t.Fatalf("got %+v, ok=%v; want Seen=true from (100,100)", got, ok)
		}
		// Subsequent own writes keep the same run with Seen=true.
		r.note(10, fileAttr(200, 200), fileAttr(300, 300))
		got2, _ := r.of(10)
		if got2.ID != got.ID || !got2.Seen || got2.End != (JMFileState{300e9, 300e9}) {
			t.Fatalf("second write: %+v, want same run %d Seen=true", got2, got.ID)
		}
	})

	t.Run("never_seen_fails_safe", func(t *testing.T) {
		var r jmOwnRuns
		r.note(11, fileAttr(100, 100), fileAttr(200, 200))
		if got, ok := r.of(11); !ok || got.Seen {
			t.Fatalf("unseen file: got %+v, ok=%v; want Seen=false", got, ok)
		}
	})

	t.Run("teammate_edit_with_same_mtime_caught_without_reopen", func(t *testing.T) {
		var r jmOwnRuns
		r.see(12, fileAttr(100, 100))
		// Teammate edited file keeping Mtime=100, moving Ctime to 105.
		r.note(12, fileAttr(100, 105), fileAttr(200, 200))
		if got, ok := r.of(12); !ok || got.Seen {
			t.Fatalf("same-mtime teammate edit: got %+v, ok=%v; want Seen=false", got, ok)
		}
	})

	t.Run("teammate_edit_with_same_mtime_caught_even_if_reopened_before_write", func(t *testing.T) {
		var r jmOwnRuns
		r.see(13, fileAttr(100, 100))
		// Teammate edits keeping Mtime=100, moving Ctime to 105; our WRITE opens/looks up first.
		r.see(13, fileAttr(100, 105))
		r.note(13, fileAttr(100, 105), fileAttr(200, 200))
		if got, ok := r.of(13); !ok || got.Seen {
			t.Fatalf("same-mtime teammate edit with reopen: got %+v, ok=%v; want Seen=false", got, ok)
		}
	})

	t.Run("teammate_edit_with_new_mtime_caught", func(t *testing.T) {
		var r jmOwnRuns
		r.see(14, fileAttr(100, 100))
		r.note(14, fileAttr(150, 150), fileAttr(200, 200))
		if got, ok := r.of(14); !ok || got.Seen {
			t.Fatalf("new-mtime teammate edit: got %+v, ok=%v; want Seen=false", got, ok)
		}
	})

	t.Run("stale_read_of_own_run_start_does_not_mark_conflict", func(t *testing.T) {
		var r jmOwnRuns
		r.see(15, fileAttr(100, 100))
		// Own chmod keeps Mtime=100 and moves Ctime to 101.
		r.note(15, fileAttr(100, 100), fileAttr(100, 101))
		// Out-of-order concurrent GetAttr returns pre-chmod state (100, 100).
		r.see(15, fileAttr(100, 100))
		// Own write extends the run and keeps Seen=true.
		r.note(15, fileAttr(100, 101), fileAttr(200, 200))
		if got, ok := r.of(15); !ok || !got.Seen {
			t.Fatalf("stale read of own run start broke Seen: %+v", got)
		}
	})

	t.Run("directory_ignored_and_seen_map_bounded", func(t *testing.T) {
		var r jmOwnRuns
		r.see(16, &Attr{Typ: TypeDirectory, Mtime: 100, Ctime: 100})
		if len(r.seen) != 0 {
			t.Fatalf("directory recorded in seen: %d", len(r.seen))
		}
		for i := range 3 * jmOwnRunsMax {
			r.see(Ino(i+1), fileAttr(int64(i+1), int64(i+1)))
			r.see(7, fileAttr(7, 7))
		}
		if len(r.seen) > jmOwnRunsMax+1 {
			t.Fatalf("seen map grew to %d", len(r.seen))
		}
		r.note(7, fileAttr(7, 7), fileAttr(99, 99))
		if got, ok := r.of(7); !ok || !got.Seen {
			t.Fatalf("hot seen inode 7 evicted: %+v", got)
		}
	})

	t.Run("conflict_survives_clean_eviction", func(t *testing.T) {
		var r jmOwnRuns
		const ino Ino = 100
		r.see(ino, fileAttr(100, 100))
		r.see(ino, fileAttr(100, 105)) // latches conflict on Mtime=100
		for i := range jmOwnRunsMax + 100 {
			r.see(Ino(1000+i), fileAttr(int64(i+1), int64(i+1)))
		}
		// Write-open sees (100, 105) again before write: must stay conflicted.
		r.see(ino, fileAttr(100, 105))
		r.note(ino, fileAttr(100, 105), fileAttr(200, 200))
		if got, ok := r.of(ino); !ok || got.Seen {
			t.Fatalf("conflict wiped by clean eviction: got %+v, ok=%v; want Seen=false", got, ok)
		}
	})

	t.Run("mtime_bounce_caught", func(t *testing.T) {
		var r jmOwnRuns
		const ino Ino = 101
		r.see(ino, fileAttr(100, 100))
		r.see(ino, fileAttr(150, 150)) // teammate moved to M2
		r.see(ino, fileAttr(100, 105)) // teammate bounced back to M1 with new Ctime
		r.note(ino, fileAttr(100, 105), fileAttr(200, 200))
		if got, ok := r.of(ino); !ok || got.Seen {
			t.Fatalf("mtime bounce wiped conflict: got %+v, ok=%v; want Seen=false", got, ok)
		}
	})

	t.Run("prev_own_run_catches_same_mtime_after_seen_eviction", func(t *testing.T) {
		var r jmOwnRuns
		const ino Ino = 102
		r.note(ino, nil, fileAttr(100, 100)) // our own run left End=(100,100)
		// Heavy read traffic evicts r.seen[102] while r.files[102] stays intact.
		for i := range 2 * jmOwnRunsMax {
			r.see(Ino(2000+i), fileAttr(int64(i+1), int64(i+1)))
		}
		// Teammate edited keeping Mtime=100 (Ctime=105); write-open observes it first.
		r.see(ino, fileAttr(100, 105))
		r.note(ino, fileAttr(100, 105), fileAttr(200, 200))
		if got, ok := r.of(ino); !ok || got.Seen {
			t.Fatalf("prev own run ignored after seen eviction: got %+v, ok=%v; want Seen=false", got, ok)
		}
	})
}

// Patch 0060: Redis meta lookup/getattr/open/readdir feed jmOwn.see so the first write
// after a teammate's edit proves exact state match, while a teammate edit in between
// clears Seen.
func TestJMOwnRunSeenViaRedisMeta(t *testing.T) {
	bg := Background()
	for name, observe := range map[string]func(m *redisMeta, ino Ino) syscall.Errno{
		"lookup": func(m *redisMeta, _ Ino) syscall.Errno {
			var ino Ino
			var a Attr
			return m.doLookup(bg, RootInode, "f", &ino, &a)
		},
		"getattr": func(m *redisMeta, ino Ino) syscall.Errno {
			var a Attr
			return m.doGetAttr(bg, ino, &a)
		},
		"open_first_chunk": func(m *redisMeta, ino Ino) syscall.Errno {
			var a Attr
			_, st := m.doGetAttrFirstChunk(bg, ino, &a)
			return st
		},
		"readdir_plus": func(m *redisMeta, _ Ino) syscall.Errno {
			var es []*Entry
			return m.doReaddir(bg, RootInode, 1, &es, 0)
		},
	} {
		t.Run(name, func(t *testing.T) {
			// 1. Teammate edits f; this process observes f, then writes with no teammate edit in between.
			e := newExpectTest(t, "f")
			f := e.inos["f"]
			other := &redisMeta{baseMeta: e.m.baseMeta, rdb: e.m.rdb, prefix: e.m.prefix}
			if st := writeAs(other, f); st != 0 {
				t.Fatal(st)
			}
			theirs := e.now(f)
			if st := observe(e.m, f); st != 0 {
				t.Fatal(st)
			}
			if st := writeAs(e.m, f); st != 0 {
				t.Fatal(st)
			}
			if got := e.run(f); !got.Seen || got.Born || got.Start != theirs {
				t.Fatalf("after %s + first write: got %+v, want Seen=true Start=%+v", name, got, theirs)
			}

			// 2. Teammate edits f keeping the SAME mtime between our observe and our first write.
			e = newExpectTest(t, "f")
			f = e.inos["f"]
			other = &redisMeta{baseMeta: e.m.baseMeta, rdb: e.m.rdb, prefix: e.m.prefix}
			if st := writeAs(other, f); st != 0 {
				t.Fatal(st)
			}
			var saved Attr
			if st := other.doGetAttr(bg, f, &saved); st != 0 {
				t.Fatal(st)
			}
			if st := observe(e.m, f); st != 0 {
				t.Fatal(st)
			}
			// Teammate modifies f and restores its exact prior mtime (only ctime moves).
			if st := writeAs(other, f); st != 0 {
				t.Fatal(st)
			}
			if st := other.doSetAttr(bg, f, SetAttrMtime, 0, &Attr{Mtime: saved.Mtime, Mtimensec: saved.Mtimensec}); st != 0 {
				t.Fatal(st)
			}
			// Even if our WRITE re-observes before writing, Seen must stay false.
			if st := observe(e.m, f); st != 0 {
				t.Fatal(st)
			}
			if st := writeAs(e.m, f); st != 0 {
				t.Fatal(st)
			}
			if got := e.run(f); got.Seen {
				t.Fatalf("after %s + same-mtime teammate edit + write: got Seen=true (%+v), want false", name, got)
			}
		})
	}
}
