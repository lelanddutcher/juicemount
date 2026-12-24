package nfs

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"

	"github.com/lelanddutcher/juicemount/metadata"
)

// Saves beside a teammate's version (save_beside.go) that are saves in place
// (save_in_place.go), and the stops between them.

const stRofs = 30

var (
	teamOld    = patternedPayload(7000, 1)
	teamMine   = patternedPayload(5000, 2)
	teamAgain  = patternedPayload(5500, 3)
	teamTheirs = patternedPayload(6000, 7)
)

// teammate puts another file with body at name on the server. This Mac hears nothing.
func (a *offlineApp) teammate(name string, body []byte) {
	a.t.Helper()
	if a.cl == nil {
		swapFile(a.t, filepath.Join(a.nas, name), body)
		return
	}
	a.cl.mu.Lock()
	defer a.cl.mu.Unlock()
	now := time.Now().UnixNano()
	made := a.cl.add(1, name, wire.Attr{Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()), Nlink: 1, //nolint:gosec // a test's user
		Mtime: now, Ctime: now, Atime: now, Size: uint64(len(body))})
	a.cl.data[made.Inode] = bytes.Clone(body)
}

// unread leaves name with a teammate's version that nobody here has read, and this
// Mac's version, mine, in one conflict copy.
func (a *offlineApp) unread(name string, mine []byte) {
	a.t.Helper()
	a.onServer("/"+name, teamOld)
	a.known(name)
	a.uploads(false)
	a.saveOver(name, mine)
	a.teammate(name, teamTheirs)
	a.uploads(true)
	a.beside(name, teamTheirs, mine)
	if a.spool.conflicts.unseen(name, nil) == nil {
		a.t.Fatal("the version counts as read")
	}
}

// beside waits for the uploads and checks that the server and this Mac have want at
// name, and copies beside it, and nothing else.
func (a *offlineApp) beside(name string, want []byte, copies ...[]byte) {
	a.t.Helper()
	untilTrue(a.t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
	names, read := a.server()
	var got [][]byte
	for _, n := range names {
		if strings.Contains(n, " (conflict ") {
			got = append(got, read(n))
			a.holds(a.c, "beside", "/"+n, read(n), false)
		}
	}
	if len(names) != 1+len(copies) || len(got) != len(copies) {
		a.t.Fatalf("the server has %q, want %s and %d copies; %s", names, name, len(copies), a.rows())
	}
	for _, body := range copies {
		if !slices.ContainsFunc(got, func(b []byte) bool { return bytes.Equal(b, body) }) {
			a.t.Errorf("no copy has the %d bytes of this save; %s", len(body), a.rows())
		}
	}
	if b := read(name); !bytes.Equal(b, want) {
		a.t.Errorf("the server's %s has %d bytes, want %d; %s", name, len(b), len(want), a.rows())
	}
	infos, err := (&juiceFS{handler: a.srv.Handler()}).ReadDir("")
	if err != nil || len(infos) != len(names) {
		a.t.Errorf("this Mac lists %d names, the server has %d; %v", len(infos), len(names), err)
	}
	if info, err := (&juiceFS{handler: a.srv.Handler()}).Stat(name); err != nil || info.Size() != int64(len(want)) {
		a.t.Errorf("this Mac shows %v at %s, %v; want %d bytes", info, name, err, len(want))
	}
}

// A program empties a teammate's version that nobody here has read, and writes the file
// again. The save goes beside it, in place of the copy of this Mac's save before. A
// write into the middle has no other place for its bytes, and is refused.
func TestSaveInPlaceOverAnUnreadVersion(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.unread("x", teamMine)
		_, fh := a.c.lookup("/x")
		if st := a.c.writeOnceAt(fh, 100, []byte("in the middle")); st != stRofs {
			t.Errorf("a write into the middle: %d, want %d", st, stRofs)
		}
		a.saveOver("x", teamAgain)
		a.beside("x", teamTheirs, teamAgain)
		a.uploads(false) // two saves, and one upload
		a.saveOver("x", teamMine)
		a.spool.sweepOnce(0)
		a.saveOver("x", teamAgain[:4000])
		a.holds(a.c, "while it waits", "/x", teamAgain[:4000], false)
		a.uploads(true)
		a.beside("x", teamTheirs, teamAgain[:4000])
		a.offline()
		a.saveOver("x", teamMine)
		a.online()
		a.beside("x", teamTheirs, teamMine)
		if st := a.c.writeOnceAt(fh, 100, []byte("in the middle")); st == stOK {
			t.Error("the finished saves of this Mac made the version count as read")
		}
		a.holds(a.c, "opened", "/x", teamTheirs, false)
		a.saveOver("x", teamAgain)
		a.beside("x", teamAgain, teamMine)
	})
}

// Half of such a save must not take the place of the whole copy that this Mac made
// before.
func TestHalfASaveInPlaceBesideAVersion(t *testing.T) {
	eachStop(t, func(t *testing.T, a *offlineApp, how theStop) {
		if how.kept {
			t.Skip("the program goes on")
		}
		a.unread("x", teamMine)
		body := patternedPayload(3<<20, 4)
		fh := a.emptied("x")
		a.write(fh, 0, body[:200_001], stOK)
		if st := a.c.commit(fh); st != stOK {
			t.Fatal(st)
		}
		a.stopAndStart(how)
		a.kept("x", savedMaybeHalf, 200_001, teamTheirs)
		if names, read := a.server(); len(names) != 2 || !bytes.Equal(read(names[1]), teamMine) {
			t.Errorf("the copy of the save before: %q, %d bytes", names, len(read(names[1])))
		}
	})
}

// The base of such a save, in the database and in the record of the local copy.
func TestBaseOfASaveBesideAVersion(t *testing.T) {
	base := metadata.SpoolBase{Kind: metadata.SpoolBaseAtomicConflict, Keep: true}
	r := newCrashRig(t)
	body := randomBytes(8, 1<<20)
	e := r.createOver("x", base)
	r.write(e, 0, body)
	r.commit(e)
	r.dated(e)
	r.loseRows(0, "x")
	r.otherBoot()
	if report := r.start(false); report.WritingResumed != 1 {
		t.Fatalf("%+v", report)
	}
	if got, _, err := r.spool.Meta().DrainBase(r.row("x").ID); err != nil || got != base {
		t.Errorf("the new row has the base %+v, %v; want %+v", got, err, base)
	}
	if again, _ := r.spool.LookupActive("x"); !again.over {
		t.Error("the open save counts as one of a new file")
	}
}

// The new name of a save that goes beside another version is on disk before the server
// has the copy. Else a power cut takes it back, and the save makes a second copy.
func TestConflictNameIsOnDiskBeforeTheServerHasIt(t *testing.T) {
	flushed := false
	flush, fresh := testFlushLog, drainRenameNoReplace
	t.Cleanup(func() { testFlushLog, drainRenameNoReplace = flush, fresh })
	e := startTwoEditors(t, 2<<20)
	e.save(patternedPayload(2<<20, 2))
	testFlushLog = func(s *metadata.Store) error { flushed = true; return flush(s) }
	drainRenameNoReplace = func(from, to string) error {
		if strings.Contains(to, " (conflict ") && !flushed {
			t.Error("the server has the copy, and the disk does not know its name")
		}
		return fresh(from, to)
	}
	theirs := patternedPayload(2<<20, 7)
	e.c.change = func(metadata.FileNow) { e.k.change(e.dest, func(dest string) { swapFile(t, dest, theirs) }) }
	e.drain()
	e.ends(theirs, patternedPayload(2<<20, 2))
	if !flushed {
		t.Error("no flush")
	}
}
