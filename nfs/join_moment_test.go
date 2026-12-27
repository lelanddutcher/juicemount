package nfs

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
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

// endsAs waits until nothing waits, and checks the names and bytes on the server and the
// names on this Mac. "(conflict)" and "(teammate)" stand for the tag of a conflict copy.
func (a *offlineApp) endsAs(want map[string][]byte) {
	a.t.Helper()
	tag := func(name string) string {
		if strings.Contains(name, " (conflict teammate ") {
			return conflictTag.ReplaceAllString(name, " (teammate)")
		}
		return conflictTag.ReplaceAllString(name, " (conflict)")
	}
	untilTrue(a.t, "the changes and uploads end", func() bool {
		a.send()
		return a.waiting() == 0 && a.spool.moves.n.Load() == 0
	})
	names, read := a.server()
	got := map[string][]byte{}
	for _, name := range names {
		if _, twice := got[tag(name)]; twice {
			a.t.Errorf("two files are %s: %q", tag(name), names)
		}
		got[tag(name)] = read(name)
	}
	for name, body := range want {
		if b, there := got[name]; !there || !bytes.Equal(b, body) {
			a.t.Errorf("the server's %s: there %v, %d bytes, want %d; it has %q; %s", name, there, len(b), len(body), names, a.rows())
		}
	}
	if len(got) != len(want) {
		a.t.Errorf("the server has %q, want %d files", names, len(want))
	}
	var here []string
	untilTrue(a.t, "this Mac lists what the server has", func() bool {
		infos, err := (&juiceFS{handler: a.srv.Handler()}).ReadDir("")
		here = nil
		for _, fi := range infos {
			here = append(here, fi.Name())
		}
		slices.Sort(here)
		return err == nil && slices.Equal(here, names)
	})
	status, err := BuildSpoolStatus(a.spool, a.drainer)
	if err != nil || status.Failed != 0 {
		a.t.Errorf("%d failed saves, %v", status.Failed, err)
	}
	for _, name := range names {
		if strings.Contains(name, " (conflict ") && !slices.ContainsFunc(status.FileConflicts, func(c FileConflictView) bool { return c.ConflictPath == name }) {
			a.t.Errorf("%s is not in the list of conflict copies: %+v", name, status.FileConflicts)
		}
	}
}

// Nobody here has read the teammate's version, and programs save offline: over it, or by
// moving it away. It stays, whatever they do with its name.
func TestUnreadVersionStaysThroughOfflineSaves(t *testing.T) {
	type files = map[string][]byte
	next := patternedPayload(4400, 6)
	inPlace := moveStep{"cp over x", func(a *offlineApp) bool { _, fh := a.c.lookup("/x"); return a.c.cut(fh) && a.c.fill(fh, teamAgain) }}
	for what, tc := range map[string]struct {
		steps []moveStep
		want  files
	}{
		"by rename":         {[]moveStep{stepSave("x.tmp", teamAgain), stepMove("x.tmp", "x")}, files{"x": teamTheirs, "x (conflict)": teamAgain}},
		"in place":          {[]moveStep{inPlace}, files{"x": teamTheirs, "x (conflict)": teamAgain}},
		"as TextEdit does":  {textEditSaves("x", teamAgain, false), files{"x": teamTheirs, "x (conflict)": teamAgain}},
		"as Preview does":   {previewSaves("x", teamAgain), files{"x": teamTheirs, "x (conflict)": teamAgain}},
		"as Blender does":   {blenderSaves("x", teamAgain), files{"x": teamAgain, "x1": teamTheirs, "x (conflict)": teamMine}},
		"twice, as Blender": {append(blenderSaves("x", teamAgain), blenderSaves("x", next)...), files{"x": teamTheirs, "x1": teamAgain, "x (conflict)": next}},
		"in place, then as TextEdit": {append([]moveStep{inPlace}, textEditSaves("x", next, false)...),
			files{"x": teamTheirs, "x (conflict)": next}},
		"another file is moved over it":     {[]moveStep{stepMove("y", "x")}, files{"x": teamTheirs, "x (conflict)": moveBackup}},
		"the user moves it":                 {[]moveStep{stepMove("x", "z")}, files{"z": teamTheirs, "x (conflict)": teamMine}},
		"in place, and the user moves that": {[]moveStep{inPlace, stepMove("x", "z")}, files{"x": teamTheirs, "z": teamAgain, "x (conflict)": teamMine}},
	} {
		t.Run(what, func(t *testing.T) {
			onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
				a := start(t)
				a.unread("x", teamMine)
				if strings.Contains(what, "another file") {
					a.onServer("/y", moveBackup)
					a.known("y")
				}
				a.offline()
				a.steps(tc.steps...)
				a.restart()
				a.online()
				if _, there := tc.want["x"]; there {
					untilTrue(t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 && a.spool.moves.n.Load() == 0 })
					if err := a.srv.Handler().settleName("x"); err != nil { // the feed does it, and there is no Redis here
						t.Fatal(err)
					}
				}
				a.endsAs(tc.want)
			})
		})
	}
}

// A teammate puts a new file at the name in the moment between the look and the rename
// that the server still has to do. The rename takes that file, so it goes back.
func TestFileThatChangesWhileTheServerFollows(t *testing.T) {
	for what, tc := range map[string]struct {
		steps []moveStep
		swap  bool
		want  map[string][]byte
	}{
		"mv, another file":          {[]moveStep{stepMove("x", "z")}, true, map[string][]byte{"x": teamTheirs}},
		"mv, other bytes":           {[]moveStep{stepMove("x", "z")}, false, map[string][]byte{"z": teamTheirs}},
		"as Blender, another file":  {blenderSaves("x", teamAgain), true, map[string][]byte{"x": teamTheirs, "x (conflict)": teamAgain}},
		"as Blender, changed bytes": {blenderSaves("x", teamAgain), false, map[string][]byte{"x": teamTheirs, "x (conflict)": teamAgain}},
	} {
		t.Run(what, func(t *testing.T) {
			a := startOfflineApp(t)
			a.onServer("/x", teamOld)
			a.known("x")
			a.offline()
			a.steps(tc.steps...)
			fresh, once := drainRenameNoReplace, false
			t.Cleanup(func() { drainRenameNoReplace = fresh })
			drainRenameNoReplace = func(from, to string) error {
				if !once && filepath.Base(from) == "x" {
					once = true
					if tc.swap {
						swapFile(t, from, teamTheirs)
					} else {
						overwrite(t, from, teamTheirs, false)
					}
				}
				return fresh(from, to)
			}
			a.online()
			a.endsAs(tc.want)
			if !once {
				t.Error("the test did not reach the rename")
			}
		})
	}
}

// idle is the pause after which a save counts as ended, also offline.
func (a *offlineApp) idle() {
	for _, e := range a.spool.index.Snapshot() {
		e.lastWrite.Store(time.Now().Add(-time.Hour))
	}
	a.spool.sweepOnce(time.Nanosecond)
}

// The app is killed offline after each step of a program that moves the old file away. The
// save and the record of the move are in one database, the record first; the program goes
// on after the start as if nothing had happened.
func TestKillBetweenTheStepsOfAnOfflineSave(t *testing.T) {
	for what, tc := range map[string]struct {
		steps []moveStep
		want  map[string][]byte
	}{
		"TextEdit":                    {textEditSaves("x", teamAgain, false), map[string][]byte{"x": teamAgain}},
		"Blender":                     {blenderSaves("x", teamAgain), map[string][]byte{"x": teamAgain, "x1": teamOld}},
		"in place, then as Blender":   {append([]moveStep{stepSave("x", teamMine)}, blenderSaves("x", teamAgain)...), map[string][]byte{"x": teamAgain, "x1": teamMine}},
		"moved, and saved over there": {[]moveStep{stepMove("x", "y"), stepSave("y", teamAgain)}, map[string][]byte{"y": teamAgain}},
	} {
		for stop := range tc.steps {
			t.Run(what+" "+tc.steps[stop].what, func(t *testing.T) {
				onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
					a := start(t)
					a.onServer("/x", teamOld)
					a.known("x")
					a.offline()
					a.steps(tc.steps[:stop+1]...)
					a.idle()
					a.kill()
					a.steps(tc.steps[stop+1:]...)
					a.online()
					a.endsAs(tc.want)
				})
			})
		}
	}
}

// The app is killed in the middle of a rename that moves a waiting save and the server's
// file below it: the record and the save's row have the new name, the list has the old one.
func TestKillInTheMiddleOfAMoveWithItsFile(t *testing.T) {
	for _, half := range []bool{false, true} {
		t.Run(map[bool]string{false: "only the record", true: "the record and the row"}[half], func(t *testing.T) {
			a := startOfflineApp(t)
			a.onServer("/x", teamOld)
			a.known("x")
			a.offline()
			a.saveOver("x", teamAgain)
			a.idle()
			h := a.srv.Handler()
			save := h.localSave("x")
			c, err := h.moveAlone("x", "z", a.store.LookupByPath("x"), nil, save)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := c.record("z"); err != nil {
				t.Fatal(err)
			}
			want := map[string][]byte{"x": teamAgain}
			if half {
				known := &knownFile{base: metadata.SpoolBase{Kind: metadata.SpoolBaseAbsent}, epoch: save.epoch, waits: true, offline: true, own: c.own}
				if n, _, err := a.spool.migrateForRename("x", "z", known); n != 1 || err != nil {
					t.Fatal(n, err)
				}
				want = map[string][]byte{"z": teamAgain}
			}
			a.kill()
			a.online()
			a.endsAs(want)
		})
	}
}

// Nobody here has read the version, and somebody renames it offline. It is still unread
// under its new name on the server: a save over it goes beside it.
func TestUnreadVersionThatIsRenamedOffline(t *testing.T) {
	a := startOfflineApp(t)
	a.unread("x", teamMine)
	a.offline()
	a.steps(stepMove("x", "y"))
	a.online()
	untilTrue(t, "the server has the new name", func() bool { a.send(); return a.waiting() == 0 && a.spool.moves.n.Load() == 0 })
	a.saveOver("y", teamAgain)
	untilTrue(t, "the upload ends", func() bool { a.send(); return a.waiting() == 0 })
	names, read := a.server()
	if got := read("y"); !bytes.Equal(got, teamTheirs) {
		t.Errorf("y has %d bytes, not the teammate's version; the server has %q", len(got), names)
	}
	if !slices.ContainsFunc(names, func(n string) bool { return strings.Contains(n, " (conflict ") && bytes.Equal(read(n), teamAgain) }) {
		t.Errorf("the save is not beside it: %q", names)
	}
}

// What the server is still to be told is on disk before the program gets its answer.
func TestNamesThatWaitAreOnDisk(t *testing.T) {
	n, flush := 0, testFlushLog
	t.Cleanup(func() { testFlushLog = flush })
	testFlushLog = func(s *metadata.Store) error { n++; return flush(s) }
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.offline()
	for _, step := range []moveStep{stepMove("x", "y"), stepMove("y", "z"), stepRemove("z")} {
		n = 0
		a.steps(step)
		if n == 0 {
			t.Errorf("%s: answered without a flush", step.what)
		}
	}
	a.online()
	a.treeIs(map[string][]byte{})
}

// The link dies, and the app does not know it yet. A rename looks at its file first, and
// gets no answer. Nothing was sent, so the names are not held: as soon as the app knows
// that it is offline, the rename goes on here.
func TestLinkDiesDuringTheLookBeforeARename(t *testing.T) {
	t.Run("at the folder", func(t *testing.T) { linkDiesDuringTheLook(t, false) })
	t.Run("at the file", func(t *testing.T) { linkDiesDuringTheLook(t, true) })
}

func linkDiesDuringTheLook(t *testing.T, known bool) {
	a := startOfflineDirectApp(t)
	a.onServer("/x", moveOld)
	a.onServer("/y", moveBackup)
	h := a.srv.Handler()
	if known { // with Redis the app says which file it replaces, and looks at both first
		rc, err := metadata.NewRedisClientDeferred("redis://127.0.0.1:1/1", h.store)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(rc.Stop)
		h.store.NoteHeard(time.Now()) // the app has had its link until now
		h.SetRedisClient(rc)
		t.Cleanup(func() { h.SetRedisClient(nil) })
	}
	a.link(false)
	done := make(chan uint32, 1)
	go func() { done <- a.c.renameStatus("/x", "/y") }()
	time.Sleep(3 * time.Second)
	pin.SetOffline(true)
	select {
	case st := <-done:
		if st != stOK {
			t.Errorf("the rename answers %d", st)
		}
	case <-time.After(15 * time.Second):
		t.Error("the rename waits still")
	}
	for _, name := range []string{"x", "y"} {
		if err := h.namespace.servingError(name); err != nil {
			t.Errorf("%s is held: %v", name, err)
		}
	}
	h.SetRedisClient(nil)
	a.online()
	a.endsAs(map[string][]byte{"y": moveOld})
}

// A teammate's version that nobody here has read, moved away while the link was there
// and deleted without it, becomes a conflict copy. A stop in the middle, when it has its
// name in between, does not make it a file that this Mac may delete.
func TestUnreadVersionStaysAfterAStopInBetween(t *testing.T) {
	for _, again := range []bool{false, true} {
		t.Run(map[bool]string{false: "the version of the conflict", true: "the teammate saved once more"}[again], func(t *testing.T) {
			a := startStoppableApp(t, false)
			a.unread("x", teamMine)
			theirs := teamTheirs
			if again {
				theirs = newerTheirs
				a.teammate("x", theirs)
				if err := a.srv.Handler().settleName("x"); err != nil {
					t.Fatal(err)
				}
			}
			steps := textEditSaves("x", moveSaves[0], false)
			for _, step := range steps[:len(steps)-1] {
				if !step.run(a) {
					t.Fatal(step.what, a.c.log)
				}
			}
			a.offline()
			a.steps(steps[len(steps)-1])
			var aside atomic.Bool
			onSettle(t, func(after bool, call, name string) error {
				if aside.Load() {
					return syscall.EIO
				}
				aside.Store(after && call == "rename")
				return nil
			})
			a.online()
			untilTrue(t, "it has its name in between", func() bool { a.send(); return aside.Load() })
			a.stopAndStart(theStop{})
			settleHook.Store(nil)
			untilTrue(t, "the changes end", func() bool { a.send(); return a.waiting() == 0 && a.spool.moves.n.Load() == 0 })
			names, read := a.server()
			if !slices.ContainsFunc(names, func(n string) bool { return bytes.Equal(read(n), theirs) && !isAside(n) }) {
				t.Errorf("the teammate's version is gone: %q", names)
			}
			if c := a.spool.conflicts.unseen("x.sb-1a2b", nil); c != nil {
				t.Errorf("a name that is free counts as unread: %+v", c)
			}
		})
	}
}

// `mv x y` over y offline. When the server follows, y has its name in between, and a
// teammate makes a new y. That one is unread here, and the old y is not: it goes away.
func TestReplacedFileIsNotUnreadForTheNewOne(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.onServer("/y", moveBackup)
	a.offline()
	a.steps(stepMove("x", "y"))
	n := 0
	onSettle(t, func(after bool, call, name string) error {
		if !after && call == "rename" {
			if n++; n == 2 {
				if err := os.WriteFile(filepath.Join(a.nas, "y"), teamTheirs, 0o644); err != nil {
					t.Error(err)
				}
			}
		}
		return nil
	})
	a.online()
	a.nothingWaits(20 * time.Second)
	a.endsAs(map[string][]byte{"y": teamTheirs, "y (conflict)": moveOld})
}

// A metered link has one slot for all uploads. The upload that meets a teammate's
// version gives it back before the conflict copy is sent, or no save leaves this Mac
// any more, until the app starts again.
func TestConflictCopyDoesNotWaitForItsOwnSlot(t *testing.T) {
	for _, size := range []int{900, 3 << 20} {
		t.Run(fmt.Sprint(size, " bytes"), func(t *testing.T) {
			defer forceNetClassForTest(t, netprofile.ClassMetered)()
			if n := backgroundFUSEDataWidth(); n != 1 {
				t.Fatalf("%d slots on a metered link, this test needs 1", n)
			}
			ours, theirs := patternedPayload(size, 2), patternedPayload(700, 7)
			e := startTwoEditors(t, 900)
			e.save(ours)
			swapFile(t, e.dest, theirs)
			ended := make(chan struct{})
			go func() { defer close(ended); e.drain() }()
			select {
			case <-ended:
			case <-time.After(20 * time.Second):
				t.Error("the upload waits for its own slot")
				go e.d.Stop(time.Second) // ends the wait, so that the test can clean up
				<-ended
				return
			}
			if used, _ := fuseDataGateDepth(); used != 0 {
				t.Errorf("%d slots are still held", used)
			}
			e.ends(theirs, ours)
		})
	}
}
