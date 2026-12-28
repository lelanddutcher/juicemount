package nfs

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// hears is the feed's word about the server's file at name.
func (a *offlineApp) hears(name string) {
	a.t.Helper()
	var row *metadata.Entry
	if a.cl != nil {
		at, ok := a.cl.fileAttr(name)
		if !ok {
			a.t.Fatalf("the server has no %s", name)
		}
		row = metadata.MakeEntry(name, false, int64(at.Size), time.Unix(0, at.Mtime), at.Inode) //nolint:gosec // a test's size
	} else {
		fi, err := os.Stat(filepath.Join(a.nas, name))
		if err != nil {
			a.t.Fatal(err)
		}
		row = metadata.MakeEntry(name, false, fi.Size(), fi.ModTime(), inodeOnVolume(fi))
	}
	row.MtimeNsecKnown = true
	if err := a.store.Insert(row); err != nil {
		a.t.Fatal(err)
	}
}

// serverKeeps reports whether one of the server's files has body.
func (a *offlineApp) serverKeeps(body []byte) bool {
	names, read := a.server()
	return slices.ContainsFunc(names, func(n string) bool { return bytes.Equal(read(n), body) })
}

// uploadHas lets the upload of name begin, and holds it with its name until free is called.
func (a *offlineApp) uploadHas(name string) (free func()) {
	a.t.Helper()
	has, busy := make(chan struct{}), make(chan struct{})
	first := sync.OnceFunc(func() { close(has) })
	a.admission(func(admit func(string) *namespaceOperation, now string) *namespaceOperation {
		op := admit(now)
		if now == name && op != nil {
			first()
			<-busy
		}
		return op
	})
	free = sync.OnceFunc(func() { close(busy); a.atAdmission.Store(nil) })
	a.t.Cleanup(free)
	a.send()
	select {
	case <-has:
	case <-time.After(10 * time.Second):
		a.t.Fatalf("no upload of %s", name)
	}
	return free
}

// lateRename renames from to to while something else has the name from, so that the program
// hears "try later". meanwhile happens after the first of these answers, and then the name
// is free.
func (a *offlineApp) lateRename(from, to string, free func(), meanwhile func()) {
	a.t.Helper()
	free = sync.OnceFunc(free)
	a.t.Cleanup(free) // or the app cannot stop after a failure
	c, done := a.dial(), make(chan uint32, 1)
	c.dir("/" + from)
	asked := func() int {
		a.srv.Handler().firstTries.mu.Lock()
		defer a.srv.Handler().firstTries.mu.Unlock()
		return len(a.srv.Handler().firstTries.all)
	}
	go func() { done <- c.renameStatus("/"+from, "/"+to) }()
	untilTrue(a.t, "the first try", func() bool { return asked() > 0 })
	time.Sleep(60 * time.Millisecond) // a try or two
	meanwhile()
	time.Sleep(120 * time.Millisecond) // tries that see it
	free()
	if st := <-done; st != stOK || c.later() == 0 {
		a.t.Fatalf("the rename: %d after %d times \"try later\"", st, c.later())
	}
	if n := asked(); n != 0 {
		a.t.Errorf("%d renames are still remembered", n)
	}
}

// keeps waits for the uploads and checks that the server and this Mac have want, and one
// listed conflict copy for each of copies, and nothing else.
func (a *offlineApp) keeps(want map[string][]byte, copies ...[]byte) {
	a.t.Helper()
	untilTrue(a.t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
	status, err := BuildSpoolStatus(a.spool, a.drainer)
	if err != nil {
		a.t.Fatal(err)
	}
	names, read := a.server()
	var others []string
	for _, n := range names {
		if _, ok := want[n]; !ok {
			others = append(others, n)
			if !slices.ContainsFunc(status.FileConflicts, func(c FileConflictView) bool { return c.ConflictPath == n }) {
				a.t.Errorf("%s is not in the menu's list: %+v", n, status.FileConflicts)
			}
		}
	}
	for name, body := range want {
		if b := read(name); !bytes.Equal(b, body) {
			a.t.Errorf("the server's %s has %d bytes, want %d; %s", name, len(b), len(body), a.rows())
		}
		// After a change that waited for the link the list is read again beside it.
		shown := func() bool { _, got, err := a.c.read("/" + name); return err == nil && bytes.Equal(got, body) }
		for end := time.Now().Add(3 * time.Second); !shown() && time.Now().Before(end); {
			time.Sleep(10 * time.Millisecond)
		}
		a.holds(a.c, "at the end", "/"+name, body, false)
	}
	for _, body := range copies {
		if !slices.ContainsFunc(others, func(n string) bool { return strings.Contains(n, " (conflict ") && bytes.Equal(read(n), body) }) {
			a.t.Errorf("no conflict copy has the %d bytes; the server has %q; %s", len(body), names, a.rows())
		}
	}
	if len(others) != len(copies) {
		a.t.Errorf("the server also has %q, want %d copies", others, len(copies))
	}
	if infos, err := a.fs().ReadDir(""); err != nil || len(infos) != len(names) {
		a.t.Errorf("this Mac lists %d names, the server has %q; %v", len(infos), names, err)
	}
}

// arrive puts a teammate's file at name, and this Mac hears of it.
func (a *offlineApp) arrive(name string, body []byte) { a.teammate(name, body); a.hears(name) }

// halfSent makes name with body, whose upload has put the file on the server and did not
// end. No upload goes on until uploads(true).
func (a *offlineApp) halfSent(name string, body []byte) {
	a.t.Helper()
	commit, sent := a.drainer.onDrainCommit, &atomic.Bool{}
	a.drainer.onDrainCommit = func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
		if item.NFSPath != name || sent.Load() {
			return commit(item)
		}
		row, err := a.spool.Meta().Get(item.SpoolID)
		if err != nil {
			a.t.Error(err)
		}
		a.uploads(false)
		a.drainer.failTransient(row, syscall.EIO)
		sent.Store(true)
		return metadata.DrainCommitResult{SpoolID: item.SpoolID}, nil
	}
	if !a.c.save("/"+name, body) {
		a.t.Fatal(strings.Join(a.c.log, "\n"))
	}
	a.send()
	untilTrue(a.t, "the upload has sent its bytes", sent.Load)
	if !a.serverKeeps(body) || !strings.Contains(a.rows(), name+" ready claimed") {
		a.t.Fatalf("the upload has not begun, or it ended: %s", a.rows())
	}
}

// How far the upload of the program's new file is when its rename comes through.
const (
	fileSent = iota // it ended, while the rename heard "try later"
	fileHalf        // it began and did not end
	fileHere        // it did not begin
)

var fileStates = map[string]int{"the upload ended": fileSent, "the upload did not end": fileHalf, "no upload": fileHere}

// newFile writes a program's new file. Its name is taken until free is called.
func (a *offlineApp) newFile(name string, body []byte, state int) (free func()) {
	a.t.Helper()
	if state == fileHalf {
		a.halfSent(name, body)
		op := a.own(name)
		return func() { op.finish(nil) }
	}
	if !a.c.save("/"+name, body) {
		a.t.Fatal(strings.Join(a.c.log, "\n"))
	}
	if state == fileSent {
		return a.uploadHas(name)
	}
	a.uploads(false)
	op := a.own(name)
	return func() { op.finish(nil) }
}

// TextEdit saves: it moves the document away and gives its new file the name. The upload of
// the new file is under way on a slow link, so the second rename hears "try later" again and
// again. A teammate puts a file at the name meanwhile, and this Mac hears of it. The program
// decided before that, so the rename that comes through at last must not replace that file.
// A second save follows, in the way of Blender.
func TestALateRenameKeepsTheTeammatesFile(t *testing.T) {
	second := patternedPayload(7000, 9)
	for state, sent := range fileStates {
		t.Run(state, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", teamOld)
				a.known("x")
				free := a.newFile("x.sb-new", teamMine, sent)
				if !a.c.rename("/x", "/x.sb-old") {
					t.Fatal(strings.Join(a.c.log, "\n"))
				}
				var told []metadata.MetadataEvent
				var mu sync.Mutex
				var theirs uint64
				hear := func(e metadata.MetadataEvent) { mu.Lock(); told = append(told, e); mu.Unlock() }
				a.srv.Handler().hearEvent.Store(&hear)
				a.lateRename("x.sb-new", "x", free, func() { a.arrive("x", teamTheirs); theirs = a.store.LookupByPath("x").Inode })
				mu.Lock()
				if slices.ContainsFunc(told, func(e metadata.MetadataEvent) bool { return e.Path == "x" }) {
					t.Errorf("teammates hear that x is another file now: %+v", told)
				}
				mu.Unlock()
				a.srv.Handler().hearEvent.Store(nil)
				if a.srv.Handler().endedInodes.has(theirs) {
					t.Error("the teammate's file counts as one whose name this Mac took away")
				}
				a.uploads(true)
				a.keeps(map[string][]byte{"x": teamTheirs, "x.sb-old": teamOld}, teamMine)
				if !a.c.save("/x@", second) || !a.c.rename("/x", "/x-1") || !a.c.rename("/x@", "/x") {
					t.Fatal(strings.Join(a.c.log, "\n"))
				}
				a.keeps(map[string][]byte{"x": second, "x-1": teamTheirs, "x.sb-old": teamOld}, teamMine)
			})
		})
	}
}

// The same for a program that renames its new file over the document. The teammate's
// version is another file, or it was written into the one that is there.
func TestALateRenameOverADocument(t *testing.T) {
	for state, sent := range fileStates {
		for _, into := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, written into the old file %v", state, into), func(t *testing.T) {
				askingApps(t, func(t *testing.T, a *offlineApp) {
					a.onServer("/x", teamOld)
					a.known("x")
					free := a.newFile("x.tmp", teamMine, sent)
					a.lateRename("x.tmp", "x", free, func() {
						if !into {
							a.arrive("x", teamTheirs)
							return
						}
						a.writtenInto("x", teamTheirs)
						a.hears("x")
					})
					a.uploads(true)
					a.keeps(map[string][]byte{"x": teamTheirs}, teamMine)
				})
			})
		}
	}
}

// writtenInto changes the server's file at name as a teammate does who writes into it.
func (a *offlineApp) writtenInto(name string, body []byte) {
	a.t.Helper()
	if a.cl == nil {
		overwrite(a.t, filepath.Join(a.nas, name), body, false)
		return
	}
	a.cl.mu.Lock()
	defer a.cl.mu.Unlock()
	ino, ok := a.cl.resolveInoLocked(name)
	if !ok {
		a.t.Fatalf("the server has no %s", name)
	}
	at := a.cl.attrs[ino]
	at.Size, at.Mtime, at.Ctime = uint64(len(body)), time.Now().UnixNano(), time.Now().UnixNano()
	a.cl.attrs[ino], a.cl.data[ino] = at, bytes.Clone(body)
}

// The first rename of the save is the late one: it takes the teammate's version away, and
// the program deletes what it took for its own old version.
func TestALateRenameTakesTheTeammatesFileAway(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x", teamOld)
		a.known("x")
		if !a.c.save("/x.sb-new", teamMine) {
			t.Fatal(strings.Join(a.c.log, "\n"))
		}
		op := a.own("x")
		a.lateRename("x", "x.sb-old", func() { op.finish(nil) }, func() { a.arrive("x", teamTheirs) })
		if !a.c.rename("/x.sb-new", "/x") || a.c.remove("/x.sb-old") != stOK {
			t.Fatal(strings.Join(a.c.log, "\n"))
		}
		names, _ := a.server()
		for _, name := range names {
			a.hears(name) // the Redis of the test tells nothing by itself
		}
		a.keeps(map[string][]byte{"x": teamMine}, teamTheirs)
	})
}

// The link goes before the rename comes through, and is back later.
func TestALateRenameWithoutALink(t *testing.T) {
	for state, sent := range fileStates {
		t.Run(state, func(t *testing.T) {
			onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
				a := start(t)
				a.onServer("/x", teamOld)
				a.known("x")
				var free func()
				if sent == fileSent {
					a.onServer("/x.tmp", teamMine)
					a.known("x.tmp")
					op := a.own("x.tmp")
					free = func() { op.finish(nil) }
				} else {
					free = a.newFile("x.tmp", teamMine, sent)
				}
				a.lateRename("x.tmp", "x", free, func() { a.arrive("x", teamTheirs); a.offline() })
				a.uploads(true)
				a.online()
				a.keeps(map[string][]byte{"x": teamTheirs}, teamMine)
			})
		})
	}
}

// What this Mac itself puts at the name while a rename waits is no teammate's: the rename
// replaces it, as rename does, and there is no conflict copy.
func TestALateRenameReplacesWhatThisMacPutThere(t *testing.T) {
	between := patternedPayload(5500, 5)
	for name, put := range map[string]func(t *testing.T, a *offlineApp){
		"nothing":              func(*testing.T, *offlineApp) {},
		"the word of the feed": func(_ *testing.T, a *offlineApp) { a.hears("x") },
		"a save that arrived": func(_ *testing.T, a *offlineApp) {
			a.saveOver("x", between)
			untilTrue(a.t, "it arrives", func() bool { a.send(); return a.serverKeeps(between) && !a.spool.waitsForUpload("x") })
			time.Sleep(60 * time.Millisecond) // the client looks at it
			a.hears("x")
		},
		"a save that waits": func(_ *testing.T, a *offlineApp) { a.uploads(false); a.saveOver("x", between) },
		"a file by a rename": func(t *testing.T, a *offlineApp) {
			a.onServer("/y", between)
			a.known("y")
			if !a.c.rename("/y", "/x") {
				t.Error(strings.Join(a.c.log, "\n"))
			}
			a.hears("x")
		},
	} {
		t.Run(name, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", teamOld)
				a.known("x")
				a.onServer("/x.tmp", teamMine)
				a.known("x.tmp")
				op := a.own("x.tmp")
				a.lateRename("x.tmp", "x", func() { op.finish(nil) }, func() { put(t, a) })
				a.uploads(true)
				a.keeps(map[string][]byte{"x": teamMine})
			})
		})
	}
}

// macOS waits up to 30 s between two tries. A save of this Mac can begin and arrive in that
// time, and no try has seen it wait.
func TestASaveBetweenTwoTriesIsNoTeammates(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		h := a.srv.Handler()
		a.onServer("/x", teamOld)
		a.known("x")
		arrived := func() {
			untilTrue(t, "the save arrives", func() bool { a.send(); return a.waiting() == 0 && !a.spool.waitsForUpload("x") })
			a.hears("x")
		}
		for what, save := range map[string]func(){
			"over the file": func() { a.saveOver("x", teamMine) },
			"its date":      func() { a.setDate("x", time.Now().Add(-time.Hour)) },
			"by a rename":   func() { a.uploads(false); a.saveByRename("x", patternedPayload(3300, 6)); a.uploads(true) },
		} {
			first := h.shownRow("x")
			save()
			arrived()
			if now := h.shownRow("x"); h.byTeammate("x", first, now) || h.sinceFirst("x", first, now) != now {
				t.Errorf("%s: the save of this Mac counts as a teammate's: %+v, before %+v", what, now, first)
			}
			first = h.shownRow("x")
			a.arrive("x", teamTheirs)
			if now := h.shownRow("x"); !h.byTeammate("x", first, now) || h.sinceFirst("x", first, now) != first {
				t.Errorf("%s: the teammate's file counts as this Mac's", what)
			}
		}
		first := h.shownRow("x")
		other := *first
		other.Inode += 1000
		if err := a.store.Insert(&other); err != nil {
			t.Fatal(err)
		}
		if !h.byTeammate("x", first, h.shownRow("x")) {
			t.Error("another file with the same length and date counts as the one that was there")
		}
	})
}

// A rename is remembered until its answer, or for a while after the last "try later".
func TestARenameIsRememberedUntilItsAnswer(t *testing.T) {
	now := time.Now()
	f := firstTries{now: func() time.Time { return now }}
	row := metadata.MakeEntry("x", false, 5, now, 7)
	key := func(from, to string) completedMutationKey {
		return completedMutationKey{op: "rename", from: from, to: to}
	}
	has := func(k completedMutationKey, want bool) {
		t.Helper()
		if _, ok := f.of(k); ok != want {
			t.Errorf("%v is remembered: %v, want %v", k, ok, want)
		}
	}
	a, b := key("a", "x"), key("b", "x")
	f.put(a, firstTry{dest: row})
	f.put(b, firstTry{dest: row})
	for _, later := range []error{errFUSETimeout, errNotSent, nfslib.ErrBackendBlip, syscall.EAGAIN, fmt.Errorf("x: %w", errFUSETimeout)} {
		now = now.Add(firstTryKept - time.Second)
		f.answered(a, later)
		has(a, true)
	}
	has(b, false)
	f.answered(a, os.ErrNotExist)
	has(a, false)
	f.put(a, firstTry{dest: row})
	f.answered(a, nil)
	has(a, false)

	f.put(a, firstTry{dest: row})
	f.moved("x", "z", nil)
	if was, _ := f.of(a); was.dest != nil {
		t.Error("the file that this Mac moved away counts as there")
	}
	f.moved("y", "x", row)
	if was, _ := f.of(a); was.dest != row {
		t.Error("the file that this Mac put there is not known")
	}

	f = firstTries{now: f.now}
	for i := range firstTryMax + 10 {
		f.put(key(fmt.Sprint(i), "x"), firstTry{})
	}
	if len(f.all) != firstTryMax {
		t.Errorf("%d renames are remembered", len(f.all))
	}
	now = now.Add(firstTryKept)
	f.put(a, firstTry{})
	if len(f.all) != 1 {
		t.Errorf("%d renames are remembered after their time", len(f.all))
	}
}
