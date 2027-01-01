package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/liveness"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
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
	untilTrue(a.t, "the first try", func() bool { return asked() > 0 && c.jukeboxes.Load() > 0 })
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
	dir := path.Dir(name)
	var hasBody bool
	if dir == "." || dir == "" {
		hasBody = a.serverKeeps(body)
	} else {
		names, read := a.serverIn(dir)
		hasBody = slices.ContainsFunc(names, func(n string) bool { return bytes.Equal(read(n), body) })
	}
	if !hasBody || !strings.Contains(a.rows(), name+" ready claimed") {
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
		// A change of the file where it is: the server has it at once.
		"a cut": func(t *testing.T, a *offlineApp) {
			if st, fh := a.c.lookup("/x"); st != stOK || !a.c.cutAt(fh, 1000) {
				t.Error("cut")
			}
			a.hears("x")
		},
		"a write into it": func(t *testing.T, a *offlineApp) {
			if st, fh := a.c.lookup("/x"); st != stOK || !a.c.fill(fh, patternedPayload(len(teamOld), 5)) {
				t.Error("write")
			}
			a.hears("x")
		},
		"a date, and the feed is behind": func(_ *testing.T, a *offlineApp) { a.setDate("x", time.Now().Add(-time.Hour)) },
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

// macOS waits up to 30 s between two tries. What this Mac does at the name in that time
// is no teammate's, also when no try has seen it: a save that begins and arrives, and a
// change of the file where it is. What a teammate puts there after it is one, and stays
// one when this Mac changes that file where it is.
func TestAChangeBetweenTwoTriesIsNoTeammates(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		h, jfs := a.srv.Handler(), a.fs()
		a.onServer("/x", teamOld)
		a.known("x")
		key := jfs.lateRenameKey("x.tmp", "x")
		// asks: a program asks for the rename and hears "try later".
		asks := func() { h.firstTries.put(key, firstTry{dest: h.shownRow("x")}, 0, true) }
		theirs := func() bool { _, yes, _ := jfs.teammateSince("x.tmp", "x", "x"); return yes }
		arrived := func() {
			untilTrue(t, "the save arrives", func() bool { a.send(); return a.waiting() == 0 && !a.spool.waitsForUpload("x") })
			a.hears("x")
		}
		handle := func() []byte {
			st, fh := a.c.lookup("/x")
			if st != stOK {
				t.Fatalf("lookup: %d", st)
			}
			return fh
		}
		did := func(what string, ok bool) {
			if !ok {
				t.Errorf("%s: %s", what, strings.Join(a.c.log[max(0, len(a.c.log)-6):], "\n"))
			}
		}
		inPlace := []struct {
			what string
			do   func()
		}{
			{"its rights", func() { a.setMode("x", 0o600) }},
			{"its date", func() { a.setDate("x", time.Now().Add(-time.Hour)) }},
			{"its date, five times", func() {
				for i := range 5 {
					a.setDate("x", time.Now().Add(-time.Duration(i+2)*time.Hour))
				}
			}},
			{"cut shorter", func() { did("cut", a.c.cutAt(handle(), 1000)) }},
			{"written into, the same length", func() { did("write", a.c.fill(handle(), patternedPayload(1000, 5))) }},
			{"written into, longer", func() { did("write", a.c.fill(handle(), patternedPayload(1500, 4))) }},
		}
		whole := []struct {
			what string
			do   func()
		}{
			{"saved over the file", func() { a.saveOver("x", teamMine) }},
			{"saved over twice", func() { a.saveOver("x", teamMine); arrived(); a.saveOver("x", patternedPayload(5100, 8)) }},
			{"cut to nothing", func() { did("cut", a.c.cut(handle())) }},
			{"saved by a rename", func() { a.uploads(false); a.saveByRename("x", patternedPayload(3300, 6)); a.uploads(true) }},
			{"saved by a rename, then its rights", func() {
				a.saveByRename("x", patternedPayload(3400, 6))
				arrived()
				a.setMode("x", 0o640)
			}},
			{"deleted and made anew", func() { did("anew", a.c.remove("/x") == stOK && a.c.save("/x", patternedPayload(2000, 3))) }},
			{"moved away and back", func() { did("moves", a.c.rename("/x", "/y") && a.c.rename("/y", "/x")) }},
		}
		for _, s := range append(inPlace, whole...) {
			// Open the current version (e.g. after the previous iteration's teammate arrival)
			// so this Mac's own atomic rename replacement is not held aside as an unopened file.
			a.c.read("/x")
			asks()
			s.do()
			arrived()
			if theirs() {
				t.Errorf("%s: the change of this Mac counts as a teammate's: %+v", s.what, h.shownRow("x"))
			}
			asks()
			a.arrive("x", teamTheirs)
			if !theirs() {
				t.Errorf("after %q: the teammate's file counts as this Mac's", s.what)
			}
		}
		// The program has not seen the teammate's version. A change of that file by another
		// program of this Mac does not make it one that it has seen.
		for _, s := range inPlace {
			asks()
			a.arrive("x", teamTheirs)
			s.do()
			arrived()
			if !theirs() {
				t.Errorf("%s, on a teammate's version: it counts as this Mac's: %+v", s.what, h.shownRow("x"))
			}
		}
		// A whole new file of this Mac ends that.
		a.saveOver("x", teamMine)
		arrived()
		if theirs() {
			t.Error("this Mac's save over the teammate's version counts as a teammate's")
		}

		a.arrive("x", teamTheirs)
		first := h.shownRow("x")
		for what, change := range map[string]func(*metadata.Entry){
			"another file with the same length and date": func(e *metadata.Entry) { e.Inode += 1000 },
			"the same file and date with another length": func(e *metadata.Entry) { e.Size++ },
			"the same file and length, a millisecond later": func(e *metadata.Entry) {
				e.Mtime = e.Mtime.Add(time.Millisecond)
			},
		} {
			other := *first
			change(&other)
			if !first.MtimeNsecKnown || !h.byTeammate("x", first, &other) {
				t.Errorf("%s counts as the version that was there", what)
			}
		}
		note := *first // this Mac's note of a change, before the server's word about it
		note.Mtime, note.MtimeNsecKnown = first.Mtime.Add(time.Second), false
		if h.byTeammate("x", first, &note) {
			t.Error("this Mac's note of the same version, a second off, counts as a teammate's")
		}
		local := *first
		local.Inode, local.Size, local.LocalOnly = first.Inode+1000, 1, true
		if h.byTeammate("x", first, &local) {
			t.Error("a row that only this Mac has counts as a teammate's")
		}
		folder := *first
		folder.Inode, folder.IsDir, folder.Mode = first.Inode+1000, true, os.ModeDir|0o755
		if h.byTeammate("x", first, &folder) {
			t.Error("a folder at the name counts as a teammate's version")
		}
	})
}

// A teammate writes into the document and keeps its length. This Mac uploaded that file
// some minutes ago, so its number and its length are those of this Mac's upload. Only the
// date says that it is another version.
func TestALateRenameKeepsAChangeOfTheSameLength(t *testing.T) {
	same := patternedPayload(len(teamOld), 7)
	for state, sent := range fileStates {
		t.Run(state, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", teamOld)
				a.known("x")
				free := a.newFile("x.tmp", teamMine, sent)
				a.lateRename("x.tmp", "x", free, func() {
					a.writtenInto("x", same)
					a.dated("x", time.Now().Add(time.Hour))
					a.hears("x")
				})
				a.uploads(true)
				a.keeps(map[string][]byte{"x": same}, teamMine)
			})
		})
	}
}

// The same at the old name: the first rename of TextEdit's save is the late one.
func TestALateRenameTakesAChangeOfTheSameLengthAway(t *testing.T) {
	same := patternedPayload(len(teamOld), 7)
	askingApps(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x", teamOld)
		a.known("x")
		if !a.c.save("/x.sb-new", teamMine) {
			t.Fatal(strings.Join(a.c.log, "\n"))
		}
		op := a.own("x")
		a.lateRename("x", "x.sb-old", func() { op.finish(nil) }, func() {
			a.writtenInto("x", same)
			a.dated("x", time.Now().Add(time.Hour))
			a.hears("x")
		})
		if !a.c.rename("/x.sb-new", "/x") || a.c.remove("/x.sb-old") != stOK {
			t.Fatal(strings.Join(a.c.log, "\n"))
		}
		names, _ := a.server()
		for _, name := range names {
			a.hears(name)
		}
		a.keeps(map[string][]byte{"x": teamMine}, same)
	})
}

// dated gives the server's file another date, as a teammate's later write does.
func (a *offlineApp) dated(name string, at time.Time) {
	a.t.Helper()
	if a.cl == nil {
		if err := os.Chtimes(filepath.Join(a.nas, name), at, at); err != nil {
			a.t.Fatal(err)
		}
		return
	}
	a.cl.mu.Lock()
	defer a.cl.mu.Unlock()
	ino, ok := a.cl.resolveInoLocked(name)
	if !ok {
		a.t.Fatalf("the server has no %s", name)
	}
	at3 := a.cl.attrs[ino]
	at3.Mtime, at3.Ctime = at.UnixNano(), time.Now().UnixNano()
	a.cl.attrs[ino] = at3
}

// The teammate's version came, and then a program of this Mac changes that file where it
// is: touch, a sync tool, chmod, a cut. The bytes that the renaming program has never
// seen are still there, so the version keeps the name. The table is small: the file
// server's tests have little time left in CI.
func TestALateRenameAfterThisMacChangedTheTeammatesFile(t *testing.T) {
	date := func(a *offlineApp) { a.setDate("x", time.Now().Add(-time.Hour)) }
	cut := func(a *offlineApp) {
		if st, fh := a.c.lookup("/x"); st != stOK || !a.c.cutAt(fh, 1000) {
			a.t.Error("cut")
		}
	}
	for _, c := range []struct {
		what string
		own  func(a *offlineApp)
		into bool // the teammate wrote into the old file
		seen bool // a try came between the teammate's change and this Mac's
		left int  // bytes of the teammate's version that are left
	}{
		{"nothing", func(*offlineApp) {}, false, true, len(teamTheirs)},
		{"its rights", func(a *offlineApp) { a.setMode("x", 0o600) }, false, true, len(teamTheirs)},
		{"its date", date, false, true, len(teamTheirs)},
		{"its date", date, false, false, len(teamTheirs)},
		{"its date", date, true, true, len(teamTheirs)},
		{"its date", date, true, false, len(teamTheirs)},
		{"a cut", cut, false, false, 1000},
		{"a cut", cut, true, false, 1000},
	} {
		t.Run(fmt.Sprintf("%s, written into the old file %v, a try between %v", c.what, c.into, c.seen), func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", teamOld)
				a.known("x")
				a.onServer("/x.tmp", teamMine)
				a.known("x.tmp")
				op := a.own("x.tmp")
				a.lateRename("x.tmp", "x", func() { op.finish(nil) }, func() {
					if c.into {
						a.writtenInto("x", teamTheirs)
						a.hears("x")
					} else {
						a.arrive("x", teamTheirs)
					}
					if c.seen {
						time.Sleep(120 * time.Millisecond)
					}
					c.own(a)
					a.hears("x")
				})
				a.uploads(true)
				a.keeps(map[string][]byte{"x": teamTheirs[:c.left]}, teamMine)
			})
		})
	}
}

// asksOnce asks once for the rename while something else has the name from: "try later".
func (a *offlineApp) asksOnce(from, to string) (free func()) {
	a.t.Helper()
	op := a.own(from)
	if err := a.fs().Rename(from, to); !errors.Is(err, errFUSETimeout) {
		op.finish(nil)
		a.t.Fatalf("the first try: %v, want try later", err)
	}
	return func() { op.finish(nil) }
}

// Two programs rename two files to one name, and both hear "try later". A teammate's file
// comes. The first rename puts its file beside it. That must not tell the second one that
// this Mac put the teammate's file there. As with rename itself, the second file takes
// the place of the first: one copy.
func TestTwoLateRenamesToOneName(t *testing.T) {
	other := patternedPayload(4100, 9)
	const onServer, read, wait = 0, 1, 2
	for what, how := range map[string]int{
		"the files are on the server": onServer,
		// A person opens the teammate's version after the first rename. The program of
		// the second rename still has not seen it.
		"the files are on the server, and the teammate's version is read between": read,
		"the files wait": wait,
	} {
		sent := how != wait
		t.Run(what, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", teamOld)
				a.known("x")
				if sent {
					a.onServer("/a.tmp", teamMine)
					a.known("a.tmp")
					a.onServer("/b.tmp", other)
					a.known("b.tmp")
				} else {
					a.uploads(false)
					if !a.c.save("/a.tmp", teamMine) || !a.c.save("/b.tmp", other) {
						t.Fatal(strings.Join(a.c.log, "\n"))
					}
				}
				freeA := a.asksOnce("a.tmp", "x")
				freeB := a.asksOnce("b.tmp", "x")
				a.arrive("x", teamTheirs)
				freeA()
				freeB()
				for _, from := range []string{"a.tmp", "b.tmp"} {
					if err := a.asksAgain(func() error { return a.fs().Rename(from, "x") }); err != nil && !os.IsNotExist(err) {
						t.Fatalf("%s: %v", from, err)
					}
					if how != read {
						continue
					}
					if _, got, err := a.c.read("/x"); err != nil || !bytes.Equal(got, teamTheirs) {
						t.Fatalf("x after the rename of %s: %d bytes, %v", from, len(got), err)
					}
				}
				a.uploads(true)
				if how == read {
					a.keeps(map[string][]byte{"x": teamTheirs}, teamMine, other)
					return
				}
				a.keeps(map[string][]byte{"x": teamTheirs}, other)
				if !a.srv.Handler().firstTries.none() {
					t.Error("renames are still remembered")
				}
			})
		})
	}
}

// A rename is remembered until its answer, or for a while after the last "try later".
func TestARenameIsRememberedUntilItsAnswer(t *testing.T) {
	now := time.Now()
	f := firstTries{now: func() time.Time { return now }}
	row := metadata.MakeEntry("x", false, 5, now, 7)
	end := func(name string) lateRenameEnd {
		return lateRenameEnd{parentIno: 1, name: name}
	}
	key := func(from, to string) lateRenameKey {
		return lateRenameKey{from: end(from), to: end(to)}
	}
	has := func(k lateRenameKey, want bool) {
		t.Helper()
		if _, ok := f.of(k); ok != want {
			t.Errorf("%v is remembered: %v, want %v", k, ok, want)
		}
	}
	a, b := key("a", "x"), key("b", "x")
	f.put(a, firstTry{dest: row}, 0, true)
	f.put(b, firstTry{dest: row}, 0, true)
	for _, later := range []error{errFUSETimeout, errNotSent, nfslib.ErrBackendBlip, syscall.EAGAIN, fmt.Errorf("x: %w", errFUSETimeout)} {
		now = now.Add(firstTryKept - time.Second)
		f.answered(a, later)
		has(a, true)
	}
	has(b, false)
	f.answered(a, os.ErrNotExist)
	has(a, false)
	f.put(a, firstTry{dest: row}, 0, true)
	f.answered(a, nil)
	has(a, false)

	f.put(a, firstTry{dest: row}, 0, true)
	f.moved(end("x"), end("z"), nil)
	if was, _ := f.of(a); was.dest != nil {
		t.Error("the file that this Mac moved away counts as there")
	}
	f.moved(end("y"), end("x"), row)
	if was, _ := f.of(a); was.dest != row {
		t.Error("the file that this Mac put there is not known")
	}
	f.moved(end("y"), end("a"), row)
	if was, _ := f.of(a); was.source != row {
		t.Error("the file that this Mac put at the old name is not known")
	}
	// A try that read the rows before this Mac told of its own change writes nothing down.
	told := f.words()
	f.moved(end("x"), end("z"), nil)
	if f.put(a, firstTry{dest: row}, told, false) {
		t.Error("a row from before this Mac's own rename is written down")
	}
	if was, _ := f.of(a); was.dest != nil || !f.put(a, firstTry{source: row, dest: row}, f.words(), false) {
		t.Error("the row of a new look is not written down")
	}
	other := metadata.MakeEntry("x", false, 6, now, 8)
	f.follow(end("x"), func(was *metadata.Entry) *metadata.Entry {
		if was != row {
			t.Errorf("follow got %+v", was)
		}
		return other
	})
	if was, _ := f.of(a); was.dest != other || was.source != row || f.words() == told+1 {
		t.Errorf("after this Mac's change of the file: %+v", was)
	}
	f.follow(end("a"), func(*metadata.Entry) *metadata.Entry { return nil })
	if was, _ := f.of(a); was.dest != other || was.source != nil {
		t.Errorf("after this Mac's change at the old name: %+v", was)
	}

	f = firstTries{now: f.now}
	for i := range firstTryMax + 10 {
		f.put(key(fmt.Sprint(i), "x"), firstTry{}, 0, true)
	}
	if len(f.all) != firstTryMax {
		t.Errorf("%d renames are remembered", len(f.all))
	}
	now = now.Add(firstTryKept)
	f.put(a, firstTry{}, 0, true)
	if len(f.all) != 1 {
		t.Errorf("%d renames are remembered after their time", len(f.all))
	}
}

// TestAbsentSource checks that a rename whose source first appears between the
// initial "try later" and the retry does not panic in noteMovedAway and keeps
// the teammate's version.
func TestAbsentSource(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		a.teammate("x", teamTheirs)
		if a.store.LookupByPath("x") != nil {
			t.Fatal("source visible early")
		}
		op := a.own("x.sb-old")
		release := sync.OnceFunc(func() { op.finish(nil) })
		t.Cleanup(release)
		if err := a.fs().Rename("x", "x.sb-old"); !errors.Is(err, errFUSETimeout) {
			t.Fatalf("first answer=%v", err)
		}
		a.hears("x")
		release()
		if err := a.asksAgain(func() error { return a.fs().Rename("x", "x.sb-old") }); err != nil {
			t.Fatal(err)
		}
		if !a.serverKeeps(teamTheirs) {
			t.Fatal("missing peer")
		}
	})
}

// TestWall verifies that a teammate's later same-length write (even within 2 s
// after a local write or cut) and a racing teammate edit during a local cut are
// never lost when a delayed rename retries.
func TestWall(t *testing.T) {
	for _, kind := range []string{"write", "cut", "between", "noPeer"} {
		t.Run(kind, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", teamOld)
				a.known("x")
				a.hears("x")
				a.onServer("/x.tmp", teamMine)
				a.known("x.tmp")
				h := a.srv.Handler()
				st, fh := a.c.lookup("/x")
				if st != stOK {
					t.Fatal(st)
				}
				free := sync.OnceFunc(a.asksOnce("x.tmp", "x"))
				t.Cleanup(free)
				want := patternedPayload(len(teamOld), 7)
				if kind == "between" {
					want = want[:1000]
					h.testAfterInPlaceMutation = func(name, op string) {
						a.writtenInto("x", want)
						a.dated("x", time.Now())
					}
				}
				if kind == "write" || kind == "noPeer" {
					if !a.c.fill(fh, patternedPayload(1000, 5)) {
						t.Fatal("write")
					}
				} else {
					if !a.c.cutAt(fh, 1000) {
						t.Fatal("cut")
					}
					want = want[:1000]
				}
				h.testAfterInPlaceMutation = nil
				if kind == "write" || kind == "cut" {
					_, at, _ := a.has("x")
					time.Sleep(250 * time.Millisecond)
					a.writtenInto("x", want)
					_, after, _ := a.has("x")
					if !after.After(at) {
						t.Fatal("teammate date did not advance")
					}
				}
				a.hears("x")
				if kind != "noPeer" && !a.serverKeeps(want) {
					t.Fatal("peer never arrived")
				}
				free()
				if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
					t.Fatal(err)
				}
				names, read := a.server()
				if kind == "noPeer" {
					if len(names) != 1 || !bytes.Equal(read("x"), teamMine) {
						t.Error("control failed")
					}
					return
				}
				if !a.serverKeeps(want) || !a.serverKeeps(teamMine) {
					t.Errorf("missing version: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(want), a.serverKeeps(teamMine), names)
				}
			})
		})
	}
}

// TestSecond covers restored timestamps, latched divergence, stale upload notes,
// racing in-place writes/cuts, and advancing waiting renames after own upload
// followed by local touch, cut, or write.
func TestSecond(t *testing.T) {
	for _, what := range []string{
		"newDate", "restore", "touchBack", "reuseNote",
		"ownUpload", "ownTouch", "ownCut", "ownWrite", "ownTriple", "ownRename",
		"failedCut", "failedWrite", "racingCut", "racingWrite", "storm",
	} {
		t.Run(what, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", teamOld)
				a.known("x")
				a.hears("x")
				a.onServer("/x.tmp", teamMine)
				a.known("x.tmp")
				h := a.srv.Handler()
				original := h.shownRow("x")
				if what == "reuseNote" {
					a.setDate("x", original.Mtime.Add(-time.Hour))
					a.hears("x")
				}
				free := sync.OnceFunc(a.asksOnce("x.tmp", "x"))
				t.Cleanup(free)
				retry := func() {
					if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
						t.Fatalf("retry = %v", err)
					}
				}
				var want []byte
				same := patternedPayload(len(teamOld), 7)
				handle := func() []byte {
					st, fh := a.c.lookup("/x")
					if st != stOK {
						t.Fatal("lookup")
					}
					return fh
				}
				cut := func() {
					if !a.c.cutAt(handle(), 1000) {
						t.Fatal("cut")
					}
				}
				fill := func() {
					if !a.c.fill(handle(), patternedPayload(1000, 3)) {
						t.Fatal("write")
					}
				}
				touch := func() { a.setDate("x", original.Mtime.Add(-2*time.Hour)) }
				switch what {
				case "newDate", "restore", "touchBack", "reuseNote":
					want = same
					a.writtenInto("x", same)
					if what == "restore" || what == "reuseNote" {
						a.dated("x", original.Mtime)
					} else {
						a.dated("x", original.Mtime.Add(time.Hour))
					}
					a.hears("x")
					if what == "touchBack" {
						retry()
						if _, theirs, err := a.fs().teammateSince("x.tmp", "x", "x"); err != nil || !theirs {
							t.Fatalf("edit not seen: theirs=%t err=%v", theirs, err)
						}
						a.setDate("x", original.Mtime)
						a.hears("x")
					}
				case "ownUpload", "ownTouch", "ownCut", "ownWrite", "ownTriple":
					a.saveOver("x", patternedPayload(5500, 5))
					untilTrue(t, "save sent", func() bool { a.send(); return a.waiting() == 0 && !a.spool.waitsForUpload("x") })
					a.hears("x")
					if _, theirs, err := a.fs().teammateSince("x.tmp", "x", "x"); err != nil || theirs {
						t.Fatalf("upload not recognized: theirs=%t err=%v", theirs, err)
					}
					switch what {
					case "ownTouch":
						touch()
					case "ownCut":
						cut()
					case "ownWrite":
						fill()
					case "ownTriple":
						touch()
						cut()
						fill()
					}
					a.hears("x")
				case "ownRename":
					a.onServer("/y", patternedPayload(5500, 5))
					a.known("y")
					a.move("y", "x")
					touch()
					cut()
					fill()
					a.hears("x")
				case "failedCut", "failedWrite":
					want = teamTheirs
					a.arrive("x", want)
					retry()
					h.testBeforeInPlaceMutation = func(string, string) error { return syscall.EPERM }
					ok := false
					if what == "failedCut" {
						ok = a.c.cutAt(handle(), 1000)
					} else {
						ok = a.c.fill(handle(), patternedPayload(500, 8))
					}
					h.testBeforeInPlaceMutation = nil
					if ok {
						t.Fatal("failure not injected")
					}
					a.hears("x")
				case "racingCut", "racingWrite":
					want = patternedPayload(1000, 8)
					if what == "racingWrite" {
						want = same
					}
					ran := false
					h.testAfterInPlaceMutation = func(name, kind string) { ran = true; a.writtenInto("x", want) }
					if what == "racingCut" {
						cut()
					} else {
						fill()
					}
					h.testAfterInPlaceMutation = nil
					if !ran {
						t.Fatal("hook missed")
					}
					a.hears("x")
				case "storm":
					want = teamOld
					a.teammate("x", teamOld)
					a.dated("x", original.Mtime)
					a.hears("x")
					if h.shownRow("x").Inode == original.Inode {
						t.Fatal("same inode")
					}
				}
				free()
				if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
					t.Fatal(err)
				}
				untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
				names, read := a.server()
				if want != nil {
					if !a.serverKeeps(want) || !a.serverKeeps(teamMine) {
						t.Fatalf("missing version: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(want), a.serverKeeps(teamMine), names)
					}
					if !bytes.Equal(read("x"), want) || len(names) != 2 {
						t.Fatalf("wrong x or copies: %v", names)
					}
				} else if !bytes.Equal(read("x"), teamMine) || len(names) != 1 {
					t.Fatalf("own change: x=%d want=5000 extra=%d", len(read("x")), len(names)-1)
				}
			})
		})
	}
}

// TestSequential covers inexact upload dates on FUSE when date readback is
// refused, as well as sequential in-place mutations, refused dates, swaps during
// date changes, large uploads, and chmod/chown.
func TestSequential(t *testing.T) {
	for _, which := range []string{"write", "cut", "refusedDate", "swapDuringDate", "ownUploadRetry", "uploadLarge", "ownHandle", "modeOwner", "refusedUploadDate"} {
		t.Run(which, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				if which == "refusedUploadDate" && a.cl != nil {
					return
				}
				if which == "refusedUploadDate" {
					testDateRead = func(*os.File) (os.FileInfo, error) { return nil, syscall.EPERM }
					t.Cleanup(func() { testDateRead = (*os.File).Stat })
				}
				a.onServer("/x", teamOld)
				testDateRead = (*os.File).Stat
				a.known("x")
				a.hears("x")
				a.onServer("/x.tmp", teamMine)
				a.known("x.tmp")
				h := a.srv.Handler()
				st, fh := a.c.lookup("/x")
				if st != stOK {
					t.Fatal(st)
				}
				free := sync.OnceFunc(a.asksOnce("x.tmp", "x"))
				t.Cleanup(free)
				want := patternedPayload(len(teamOld), 7)
				switch which {
				case "write", "cut", "refusedUploadDate":
					if which == "write" && !a.c.fill(fh, patternedPayload(1000, 5)) {
						t.Fatal("write")
					}
					if which == "cut" {
						if !a.c.cutAt(fh, 1000) {
							t.Fatal("cut")
						}
						want = want[:1000]
					}
					_, at, _ := a.has("x")
					a.writtenInto("x", want)
					a.dated("x", at.Add(250*time.Millisecond))
					a.hears("x")
				case "refusedDate":
					a.arrive("x", want)
					if a.cl == nil {
						testDateRead = func(*os.File) (os.FileInfo, error) { return nil, syscall.EPERM }
					} else {
						a.cl.mu.Lock()
						a.cl.writeErr = syscall.EPERM
						a.cl.mu.Unlock()
					}
					at := time.Now().Add(-time.Hour)
					_ = h.Change(a.fs()).Chtimes("x", at, at)
					if a.cl == nil {
						testDateRead = (*os.File).Stat
					} else {
						a.cl.mu.Lock()
						a.cl.writeErr = nil
						a.cl.mu.Unlock()
					}
					a.hears("x")
				case "swapDuringDate":
					did := false
					testBeforeDate = func(string) { a.teammate("x", want); did = true }
					at := time.Now().Add(-time.Hour)
					_ = h.Change(a.fs()).Chtimes("x", at, at)
					testBeforeDate = nil
					if !did {
						t.Fatal("no swap")
					}
					a.hears("x")
				case "ownUploadRetry", "uploadLarge":
					size := 5500
					if which == "uploadLarge" {
						size = 9 << 20
					}
					a.saveOver("x", patternedPayload(size, 5))
					untilTrue(t, "save sent", func() bool { a.send(); return a.waiting() == 0 && !a.spool.waitsForUpload("x") })
					a.hears("x")
					want = nil
					e := h.shownRow("x")
					if !a.store.UploadedAs("x", h.fileOf(e.Inode), e.Size, e.Mtime, e.MtimeNsecKnown) {
						t.Fatal("note missing")
					}
					if which == "ownUploadRetry" {
						if a.fs().Rename("x.tmp", "x") == nil {
							t.Fatal("not held")
						}
						a.setDate("x", time.Now().Add(-time.Hour))
						a.hears("x")
					}
				case "ownHandle":
					want = nil
					if !a.c.fill(fh, patternedPayload(1000, 5)) || !a.c.cutAt(fh, 1500) {
						t.Fatal("old handle")
					}
					a.hears("x")
				case "modeOwner":
					want = nil
					a.setMode("x", 0o600)
					if err := h.Change(a.fs()).Chown("x", os.Getuid(), os.Getgid()); err != nil {
						t.Fatal(err)
					}
					a.hears("x")
				}
				free()
				if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
					t.Fatal(err)
				}
				names, read := a.server()
				if want != nil {
					if !a.serverKeeps(want) || !a.serverKeeps(teamMine) {
						t.Errorf("missing version: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(want), a.serverKeeps(teamMine), names)
					}
				} else if len(names) != 1 || !bytes.Equal(read("x"), teamMine) {
					t.Error(fmt.Sprint(names))
				}
			})
		})
	}
}

// TestSourceReview verifies that moving x to x.sb-old after a teammate overwrote
// x in place while preserving its timestamp still preserves the teammate's bytes
// when x.sb-old is deleted.
func TestSourceReview(t *testing.T) {
	for _, which := range []string{"restore", "newDate"} {
		t.Run(which, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", teamOld)
				a.known("x")
				a.hears("x")
				if !a.c.save("/x.sb-new", teamMine) {
					t.Fatal("save")
				}
				old := a.store.LookupByPath("x").Mtime
				peer := patternedPayload(len(teamOld), 7)
				free := sync.OnceFunc(a.asksOnce("x", "x.sb-old"))
				t.Cleanup(free)
				a.writtenInto("x", peer)
				if which == "restore" {
					a.dated("x", old)
				} else {
					a.dated("x", old.Add(time.Hour))
				}
				a.hears("x")
				free()
				if err := a.asksAgain(func() error { return a.fs().Rename("x", "x.sb-old") }); err != nil {
					t.Fatal(err)
				}
				if !a.c.rename("/x.sb-new", "/x") || a.c.remove("/x.sb-old") != stOK {
					t.Fatal("replace or delete")
				}
				untilTrue(t, "sent", func() bool { a.send(); return a.waiting() == 0 })
				names, _ := a.server()
				if !a.serverKeeps(peer) || !a.serverKeeps(teamMine) {
					t.Errorf("after backup removal: peer=%t mine=%t names=%v", a.serverKeeps(peer), a.serverKeeps(teamMine), names)
				}
			})
		})
	}
}

// TestBackupDate verifies that touching x's date back to T after a retry already
// observed a teammate edit on x still preserves the teammate's version when the
// backup x.sb-old is deleted.
func TestBackupDate(t *testing.T) {
	for _, which := range []string{"touchBack"} {
		t.Run(which, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", teamOld)
				a.known("x")
				a.hears("x")
				if !a.c.save("/x.sb-new", teamMine) {
					t.Fatal("save")
				}
				old := a.store.LookupByPath("x").Mtime
				peer := patternedPayload(len(teamOld), 7)
				op := a.own("x.sb-old")
				free := sync.OnceFunc(func() { op.finish(nil) })
				if !errors.Is(a.fs().Rename("x", "x.sb-old"), errFUSETimeout) {
					free()
					t.Fatal("first call")
				}
				t.Cleanup(free)
				a.writtenInto("x", peer)
				a.dated("x", old.Add(time.Hour))
				a.hears("x")
				if !errors.Is(a.fs().Rename("x", "x.sb-old"), errFUSETimeout) {
					t.Fatal("retry")
				}
				if _, theirs, err := a.fs().teammateSince("x", "x.sb-old", "x"); err != nil || !theirs {
					t.Fatalf("unseen: theirs=%t err=%v", theirs, err)
				}
				a.setDate("x", old)
				a.hears("x")
				free()
				if err := a.asksAgain(func() error { return a.fs().Rename("x", "x.sb-old") }); err != nil {
					t.Fatal(err)
				}
				if !a.c.rename("/x.sb-new", "/x") || a.c.remove("/x.sb-old") != stOK {
					t.Fatal("replace or delete")
				}
				untilTrue(t, "sent", func() bool { a.send(); return a.waiting() == 0 })
				names, _ := a.server()
				if !a.serverKeeps(peer) || !a.serverKeeps(teamMine) {
					t.Errorf("after backup removal: peer=%t mine=%t names=%v", a.serverKeeps(peer), a.serverKeeps(teamMine), names)
				}
			})
		})
	}
}

// TestLateRenameLinkDoubtPreservedMtime verifies that a teammate's same-length edit
// that preserves mtime (cp -p / rsync --inplace -t) must never be lost even when
// the first "try later" occurred during link doubt and skipped initial probing.
// It also covers lazy evidence capture once doubt clears with no feed events,
// and verifies no false conflict copy when neither peer nor feed touched the file.
func TestLateRenameLinkDoubtPreservedMtime(t *testing.T) {
	for _, mode := range []string{"quick", "doubt", "lazyCapture", "doubtNoFeedNoFalseConflict"} {
		t.Run(mode, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				t.Cleanup(liveness.NoDoubt)
				a.onServer("/x", teamOld)
				a.known("x")
				a.hears("x")
				a.onServer("/x.tmp", teamMine)
				a.known("x.tmp")
				h := a.srv.Handler()
				original := h.shownRow("x")
				op := a.own("x.tmp")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				if mode != "quick" {
					liveness.Unanswered(liveness.Now())
					deadline := time.Now().Add(5 * time.Second)
					for !liveness.InDoubt() && time.Now().Before(deadline) {
						time.Sleep(20 * time.Millisecond)
					}
					if !liveness.InDoubt() {
						t.Fatal("link never entered doubt")
					}
				}
				err := a.fs().Rename("x.tmp", "x")
				liveness.NoDoubt()
				if !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				key := a.fs().lateRenameKey("x.tmp", "x")
				was, _ := h.firstTries.of(key)
				if mode != "quick" && was.destInfo.probed {
					t.Fatal("expected unprobed dest during link doubt")
				}
				if mode == "lazyCapture" {
					// Link recovered with no feed event for x: a fast retry while still held
					// must lazily capture server evidence before any peer edit arrives.
					if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
						t.Fatalf("lazy capture retry: %v", err)
					}
					was, _ = h.firstTries.of(key)
					if !was.destInfo.probed || !was.destInfo.hasHash {
						t.Fatalf("lazy capture did not populate evidence: probed=%t hasHash=%t", was.destInfo.probed, was.destInfo.hasHash)
					}
				}
				if mode == "doubtNoFeedNoFalseConflict" {
					free()
					if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
						t.Fatal(err)
					}
					untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
					names, read := a.server()
					if len(names) != 1 || !bytes.Equal(read("x"), teamMine) {
						t.Fatalf("unexpected conflict without feed touch: names=%v len(x)=%d", names, len(read("x")))
					}
					return
				}
				same := patternedPayload(len(teamOld), 7)
				a.writtenInto("x", same)
				a.dated("x", original.Mtime)
				a.hears("x")
				if mode == "doubt" {
					// An extra retry while held must latch divergence and never let the
					// pre-doubt upload note of x clear the latch on the next retry.
					if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
						t.Fatalf("extra retry: %v", err)
					}
				}
				free()
				if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
					t.Fatal(err)
				}
				untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
				names, read := a.server()
				if !a.serverKeeps(same) || !a.serverKeeps(teamMine) {
					t.Errorf("missing version: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(same), a.serverKeeps(teamMine), names)
				}
			})
		})
	}
}

// TestLateRenameArrivingMidCut verifies that when a rename arrives while an in-place
// cut or write is already in flight and a teammate writes inside that operation,
// neither mount nor direct may silently advance over the teammate's bytes.
func TestLateRenameArrivingMidCut(t *testing.T) {
	for _, how := range []string{"peer", "noPeer"} {
		t.Run("cut/"+how, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", teamOld)
				a.known("x")
				a.hears("x")
				a.onServer("/x.tmp", teamMine)
				a.known("x.tmp")
				h := a.srv.Handler()
				st, fh := a.c.lookup("/x")
				if st != stOK {
					t.Fatal(st)
				}
				want := patternedPayload(1000, 8)
				var free func()
				var hookErr error
				h.testAfterInPlaceMutation = func(name, kind string) {
					op := a.own("x.tmp")
					free = sync.OnceFunc(func() { op.finish(nil) })
					if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
						hookErr = err
					}
					if how == "peer" {
						a.writtenInto("x", want)
					}
				}
				if !a.c.cutAt(fh, 1000) {
					t.Fatal("cut")
				}
				h.testAfterInPlaceMutation = nil
				if free == nil {
					t.Fatal("hook missed")
				}
				t.Cleanup(free)
				if hookErr != nil {
					t.Fatalf("first try inside cut: %v", hookErr)
				}
				a.hears("x")
				free()
				if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
					t.Fatal(err)
				}
				untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
				names, read := a.server()
				if how == "noPeer" {
					// Without a pre-op digest neither mount nor direct advances
					// remembered renames; a conflict copy is expected and both
					// the local cut result and the save are preserved.
					if !a.serverKeeps(teamMine) {
						t.Errorf("noPeer control lost save: x=%d names=%v", len(read("x")), names)
					}
					return
				}
				if !a.serverKeeps(want) || !a.serverKeeps(teamMine) {
					t.Errorf("missing version: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(want), a.serverKeeps(teamMine), names)
				}
			})
		})
	}

	t.Run("writePeer/mount", func(t *testing.T) {
		a := startOfflineApp(t)
		a.asks()
		a.onServer("/x", teamOld)
		a.known("x")
		a.hears("x")
		a.onServer("/x.tmp", teamMine)
		a.known("x.tmp")
		h := a.srv.Handler()
		st, fh := a.c.lookup("/x")
		if st != stOK {
			t.Fatal(st)
		}
		minePart := patternedPayload(1000, 4)
		// Teammate writes other bytes [2000..7000) while leaving our [0..1000)
		// intact and stamping mtime inside [from, to]: only refusing to advance
		// on mount without a pre-op digest preserves the teammate's bytes.
		want := bytes.Clone(teamOld)
		copy(want[:len(minePart)], minePart)
		copy(want[2000:], patternedPayload(len(want)-2000, 9))
		var free func()
		var hookErr error
		h.testAfterInPlaceMutation = func(name, kind string) {
			op := a.own("x.tmp")
			free = sync.OnceFunc(func() { op.finish(nil) })
			if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
				hookErr = err
			}
			a.writtenInto("x", want)
			now := time.Now()
			a.dated("x", now)
		}
		if !a.c.fill(fh, minePart) {
			t.Fatal("write")
		}
		h.testAfterInPlaceMutation = nil
		if free == nil {
			t.Fatal("hook missed")
		}
		t.Cleanup(free)
		if hookErr != nil {
			t.Fatalf("first try inside write: %v", hookErr)
		}
		a.hears("x")
		free()
		if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
			t.Fatal(err)
		}
		untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
		names, read := a.server()
		if !a.serverKeeps(want) || !a.serverKeeps(teamMine) {
			t.Errorf("missing version on mount mid-write: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(want), a.serverKeeps(teamMine), names)
		}
	})

	// Direct mid-write part verification: a rename arrives during
	// fsync while a teammate overwrites the written range before Sync finishes.
	t.Run("writePeerPartMismatch/direct", func(t *testing.T) {
		a := startOfflineDirectApp(t)
		a.asks()
		a.onServer("/x", teamOld)
		a.known("x")
		a.hears("x")
		a.onServer("/x.tmp", teamMine)
		a.known("x.tmp")
		st, fh := a.c.lookup("/x")
		if st != stOK {
			t.Fatal(st)
		}
		want := patternedPayload(len(teamOld), 11)
		var free func()
		var hookErr error
		var once sync.Once
		hook := func(opName string) {
			if opName != "fsync" {
				return
			}
			once.Do(func() {
				op := a.own("x.tmp")
				free = sync.OnceFunc(func() { op.finish(nil) })
				if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
					hookErr = err
				}
				a.writtenInto("x", want)
			})
		}
		a.onBytes.Store(&hook)
		if a.c.writeOnceAt(fh, 0, patternedPayload(1000, 4)) != stOK {
			t.Fatal("write")
		}
		a.onBytes.Store(nil)
		if free == nil {
			t.Fatal("fsync hook missed")
		}
		t.Cleanup(free)
		if hookErr != nil {
			t.Fatalf("first try during fsync: %v", hookErr)
		}
		a.hears("x")
		free()
		if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
			t.Fatal(err)
		}
		untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
		names, read := a.server()
		if !a.serverKeeps(want) || !a.serverKeeps(teamMine) {
			t.Errorf("missing version on direct mid-write part mismatch: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(want), a.serverKeeps(teamMine), names)
		}
	})
}

// TestLateRenameTrackedWriteSpeedAndHashTimeout verifies that:
//  1. Writing 16 MiB in 256 KiB WRITEs into a tracked file must stay near baseline
//     speed (no O(N^2) double full-file reads per WRITE), while still catching peer
//     corruptions of untouched blocks both before an overlapping write and at rename.
//  2. hashServerFileBounded must respect lateRenameProbeTimeout and report "changed"
//     on timeout rather than blocking RENAME indefinitely.
func TestLateRenameTrackedWriteSpeedAndHashTimeout(t *testing.T) {
	t.Run("trackedWriteSpeed", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			const size = 16 << 20
			a.onServer("/x", patternedPayload(size, 1))
			a.known("x")
			a.hears("x")
			a.onServer("/x.tmp", patternedPayload(size, 2))
			a.known("x.tmp")
			a.hears("x.tmp")

			st, fh := a.c.lookup("/x.tmp")
			if st != stOK {
				t.Fatal(st)
			}
			bodyFree := patternedPayload(size, 8)
			start := time.Now()
			longestFree, _, ok := a.c.writeAt(fh, 0, bodyFree)
			if !ok || a.c.commit(fh) != stOK {
				t.Fatal("free write")
			}
			freeDur := time.Since(start)

			op := a.own("x.tmp")
			freeOp := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(freeOp)
			firstStart := time.Now()
			err := a.fs().Rename("x.tmp", "x")
			firstDur := time.Since(firstStart)
			if !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v", err)
			}
			freeOp()

			bodyTracked := patternedPayload(size, 9)
			start = time.Now()
			longestTracked, _, ok := a.c.writeAt(fh, 0, bodyTracked)
			if !ok || a.c.commit(fh) != stOK {
				t.Fatal("tracked write")
			}
			trackedDur := time.Since(start)
			t.Logf("PERF 16MiB 256KiB WRITEs: firstTry=%v free=%v (max=%v) tracked=%v (max=%v)",
				firstDur, freeDur, longestFree, trackedDur, longestTracked)

			// Previously tracked took ~2.5s (>20x free). With per-block proofs it
			// must stay well under 6x free (and under 1.5s even on a busy CI box).
			ceiling := max(6*freeDur, 1500*time.Millisecond)
			if trackedDur > ceiling {
				t.Errorf("tracked 16 MiB write too slow: %v > ceiling %v (free %v)", trackedDur, ceiling, freeDur)
			}
		})
	})

	t.Run("untouchedBlockCorruptionCaught", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			const size = 1 << 20 // 4 blocks of 256 KiB
			orig := patternedPayload(size, 1)
			a.onServer("/x", orig)
			a.known("x")
			a.hears("x")
			a.onServer("/x.tmp", teamMine)
			a.known("x.tmp")
			st, fh := a.c.lookup("/x")
			if st != stOK {
				t.Fatal(st)
			}
			free := sync.OnceFunc(a.asksOnce("x.tmp", "x"))
			t.Cleanup(free)

			// Write block 0 while a teammate secretly corrupts untouched block 2 inside the write.
			h := a.srv.Handler()
			corrupted := bytes.Clone(orig)
			copy(corrupted[:256<<10], patternedPayload(256<<10, 5))
			copy(corrupted[2*(256<<10):3*(256<<10)], patternedPayload(256<<10, 12))
			h.testAfterInPlaceMutation = func(name, kind string) {
				a.writtenInto("x", corrupted)
			}
			if a.c.writeOnceAt(fh, 0, patternedPayload(256<<10, 5)) != stOK {
				t.Fatal("write block 0")
			}
			h.testAfterInPlaceMutation = nil
			a.hears("x")
			free()
			if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
				t.Fatal(err)
			}
			untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
			names, read := a.server()
			if !a.serverKeeps(corrupted) || !a.serverKeeps(teamMine) {
				t.Errorf("untouched-block corruption lost: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(corrupted), a.serverKeeps(teamMine), names)
			}
		})
	})

	t.Run("hashTimeoutReturnsChanged", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.hears("x")
			a.onServer("/x.tmp", teamMine)
			a.known("x.tmp")
			h := a.srv.Handler()
			original := h.shownRow("x")
			free := sync.OnceFunc(a.asksOnce("x.tmp", "x"))
			t.Cleanup(free)
			// Advance ctime without changing mtime so contentChangedOnServer must hash.
			a.dated("x", original.Mtime)
			a.hears("x")

			// Simulate a blocking FUSE/server read syscall that cannot observe ctx.Done().
			delay := func(_ context.Context, _ string) {
				time.Sleep(800 * time.Millisecond)
			}
			testHashServerReadDelay.Store(&delay)
			t.Cleanup(func() { testHashServerReadDelay.Store(nil) })

			start := time.Now()
			_, theirs, err := a.fs().teammateSince("x.tmp", "x", "x")
			took := time.Since(start)
			if err != nil || !theirs {
				t.Fatalf("hash timeout must conservatively report changed: theirs=%t err=%v", theirs, err)
			}
			if took > 600*time.Millisecond {
				t.Fatalf("hash timeout took %v, want bounded near %v", took, lateRenameProbeTimeout)
			}
		})
	})
}

type stubSoFarHandle struct {
	WriteHandle
	canMark bool
}

func (s stubSoFarHandle) CanMark() bool                             { return s.canMark }
func (s stubSoFarHandle) MarkSoFar(context.Context) (uint64, error) { return 0, nil }
func (s stubSoFarHandle) SentSoFar(context.Context, uint64) error   { return nil }
func (s stubSoFarHandle) KeptSoFar(context.Context, uint64) error   { return nil }

// TestLateRenameRuleGuards closes coverage on every late-rename safety rule
// (sameVersion inexact guard, theirs latch in advanceTracked and teammateSince,
// BulkInsert/publishEntryLocked upload-note invalidation, noteMovedAway nil guard,
// changedHereVerified latch guard, goesInRounds off while tracked, showInPlaceDate
// exact-date follow, and CompleteOnlineMutationDated upload-note invalidation).
func TestLateRenameRuleGuards(t *testing.T) {
	t.Run("inexactRememberedDate", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.hears("x")
			a.onServer("/x.tmp", teamMine)
			a.known("x.tmp")
			h := a.srv.Handler()
			cur := h.shownRow("x")
			inexact := *cur
			inexact.Mtime = time.Unix(cur.Mtime.Unix(), 0)
			inexact.MtimeNsecKnown = false
			exactLater := *cur
			exactLater.Mtime = inexact.Mtime.Add(time.Second)
			exactLater.MtimeNsecKnown = true
			if h.sameVersion(&inexact, &exactLater) {
				t.Fatal("inexact remembered date matched an exact server date 1s later")
			}
			// End-to-end: remember an inexact row, peer updates x within 1s (exact).
			key := a.fs().lateRenameKey("x.tmp", "x")
			h.firstTries.put(key, firstTry{dest: &inexact}, 0, true)
			peer := patternedPayload(len(teamOld), 7)
			a.writtenInto("x", peer)
			a.dated("x", exactLater.Mtime)
			a.hears("x")
			if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
				t.Fatal(err)
			}
			untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
			if !a.serverKeeps(peer) || !a.serverKeeps(teamMine) {
				t.Fatal("inexact remembered date allowed overwriting peer version within 1s")
			}
		})
	})

	t.Run("theirsLatchOfflineTouchBack", func(t *testing.T) {
		onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
			a := start(t)
			a.asks()
			a.onServer("/x", teamOld)
			a.known("x")
			a.hears("x")
			a.onServer("/x.tmp", teamMine)
			a.known("x.tmp")
			h := a.srv.Handler()
			original := h.shownRow("x")
			free := sync.OnceFunc(a.asksOnce("x.tmp", "x"))
			t.Cleanup(free)

			same := patternedPayload(len(teamOld), 7)
			a.writtenInto("x", same)
			a.dated("x", original.Mtime.Add(time.Hour))
			a.hears("x")
			// Retry observes the new date and latches theirs.
			if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("latch retry: %v", err)
			}
			// Touch x back to its original mtime, then go offline so server content
			// probing is disabled: only the theirs latch protects same.
			a.setDate("x", original.Mtime)
			a.hears("x")
			a.offline()
			if _, theirs, err := a.fs().teammateSince("x.tmp", "x", "x"); err != nil || !theirs {
				t.Fatalf("teammateSince did not honor theirs latch while offline: theirs=%t err=%v", theirs, err)
			}
			free()
			if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
				t.Fatal(err)
			}
			a.online()
			untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
			names, read := a.server()
			if !a.serverKeeps(same) || !a.serverKeeps(teamMine) {
				t.Errorf("offline touchBack lost peer version: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(same), a.serverKeeps(teamMine), names)
			}
		})
	})

	t.Run("advanceTrackedKeepsLatch", func(t *testing.T) {
		a := startOfflineApp(t)
		a.asks()
		a.onServer("/x", teamOld)
		a.known("x")
		a.hears("x")
		h := a.srv.Handler()
		first := h.shownRow("x")
		latched := trackedInfo{theirs: true, latchedUploadSeq: h.store.UploadSeq()}

		// A non-regular entry (folder/symlink) at x must never clear a latched theirs.
		dirRow := *first
		dirRow.IsDir, dirRow.Mode, dirRow.Inode = true, os.ModeDir|0o755, first.Inode+1000
		_, nextInfo := h.advanceTracked("x", first, latched, &dirRow)
		if !nextInfo.theirs {
			t.Fatal("advanceTracked cleared theirs latch on non-regular entry")
		}
		// A stale upload note recorded before the latch must never clear theirs,
		// even if another row's tuple matches an older upload.
		other := *first
		other.Size = first.Size + 1
		_, nextInfo = h.advanceTracked("x", &other, latched, first)
		if !nextInfo.theirs {
			t.Fatal("advanceTracked cleared theirs latch using pre-latch upload note")
		}
	})

	t.Run("publishEntryForgetsUploadNote", func(t *testing.T) {
		a := startOfflineApp(t)
		a.asks()
		a.onServer("/x", teamOld)
		a.known("x")
		a.hears("x")
		h := a.srv.Handler()
		orig := h.shownRow("x")
		ino := h.fileOf(orig.Inode)
		if !a.store.UploadedAs("x", ino, orig.Size, orig.Mtime, true) {
			t.Fatal("upload note missing")
		}
		// BulkInsert goes through publishEntryLocked.
		peer := metadata.MakeEntry("x", false, orig.Size, orig.Mtime.Add(time.Hour), orig.Inode)
		peer.MtimeNsecKnown = true
		if err := a.store.BulkInsert([]*metadata.Entry{peer}, 10); err != nil {
			t.Fatal(err)
		}
		if a.store.UploadedAs("x", ino, orig.Size, orig.Mtime, true) {
			t.Fatal("BulkInsert/publishEntryLocked kept stale upload note after change")
		}
	})

	t.Run("noteMovedAwayNilGuard", func(t *testing.T) {
		a := startOfflineApp(t)
		h := a.srv.Handler()
		// Must not panic when shown.entry is nil and save does not wait.
		h.noteMovedAway("x", "x.sb-old", shownFile{})
	})

	t.Run("changedHereVerifiedRefusesLatched", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.hears("x")
			a.onServer("/x.tmp", teamMine)
			a.known("x.tmp")
			h := a.srv.Handler()
			original := h.shownRow("x")
			free := sync.OnceFunc(a.asksOnce("x.tmp", "x"))
			t.Cleanup(free)

			same := patternedPayload(len(teamOld), 7)
			a.writtenInto("x", same)
			a.dated("x", original.Mtime.Add(time.Hour))
			a.hears("x")
			if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("latch retry: %v", err)
			}
			// Touch x back to original.Mtime so sameVersion(was, before) is true,
			// then perform a verified in-place cut: changedHereVerified must refuse
			// to advance or clear the latched theirs state.
			a.setDate("x", original.Mtime)
			a.hears("x")
			st, fh := a.c.lookup("/x")
			if st != stOK || !a.c.cutAt(fh, 1000) {
				t.Fatal("cut")
			}
			a.hears("x")
			key := a.fs().lateRenameKey("x.tmp", "x")
			was, _ := h.firstTries.of(key)
			if !was.destInfo.theirs {
				t.Fatal("changedHereVerified cleared theirs latch")
			}
			free()
			if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
				t.Fatal(err)
			}
			untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
			names, read := a.server()
			if !a.serverKeeps(same[:1000]) || !a.serverKeeps(teamMine) {
				t.Errorf("latched peer cut lost: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(same[:1000]), a.serverKeeps(teamMine), names)
			}
		})
	})

	t.Run("goesInRoundsOffWhileTracked", func(t *testing.T) {
		a := startOfflineApp(t)
		h := a.srv.Handler()
		wf := &writeFile{
			handler: h,
			name:    "x",
			file:    42,
			inPlace: &inPlaceFile{h: stubSoFarHandle{canMark: true}},
		}
		lead := &writeLead{name: "x"}
		if !wf.goesInRounds(lead, true, false, true) {
			t.Fatal("goesInRounds should be true when not tracked")
		}
		key := (&juiceFS{handler: h}).lateRenameKey("x.tmp", "x")
		h.firstTries.put(key, firstTry{}, 0, true)
		if wf.goesInRounds(lead, true, false, true) {
			t.Fatal("goesInRounds must be false while firstTries tracks the file")
		}
		h.firstTries.answered(key, nil)
		if !wf.goesInRounds(lead, true, false, true) {
			t.Fatal("goesInRounds should re-enable after rename is no longer tracked")
		}
	})

	t.Run("showInPlaceDateAdvances", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.hears("x")
			a.onServer("/x.tmp", teamMine)
			a.known("x.tmp")
			h := a.srv.Handler()
			st, fh := a.c.lookup("/x")
			if st != stOK {
				t.Fatal(st)
			}
			// Wait a few ms (< 1s) so inPlaceDates throttles the displayed mtime
			// on an unstable WRITE and leaves MtimeNsecKnown == false until COMMIT.
			// On Linux tmpfs, stamp with time.Now() as JuiceFS does so coarse kernel
			// jiffies do not stamp slightly before from.
			if a.cl == nil {
				h.testAfterInPlaceMutation = func(name, _ string) {
					now := time.Now()
					if err := os.Chtimes(filepath.Join(a.nas, name), now, now); err != nil {
						t.Error(err)
					}
				}
			}
			time.Sleep(15 * time.Millisecond)
			if a.c.writeOnceAt(fh, 0, patternedPayload(1000, 5)) != stOK {
				t.Fatal("unstable write")
			}
			h.testAfterInPlaceMutation = nil
			if row := h.shownRow("x"); row == nil || !row.MtimeNsecKnown {
				t.Fatalf("expected exact mirror mtime after unstable write, got %+v", row)
			}
			free := sync.OnceFunc(a.asksOnce("x.tmp", "x"))
			t.Cleanup(free)
			// COMMIT runs endInPlaceDate, releasing any displayed date hold while
			// keeping exact mirror and firstTries state so the waiting rename replaces x cleanly.
			if a.c.commit(fh) != stOK {
				t.Fatal("commit")
			}
			if row := h.shownRow("x"); row == nil || !row.MtimeNsecKnown || !h.shownDate(row).Equal(row.Mtime) {
				t.Fatalf("expected exact shown mtime after COMMIT, got %+v", row)
			}
			free()
			if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
				t.Fatal(err)
			}
			untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
			names, read := a.server()
			if len(names) != 1 || !bytes.Equal(read("x"), teamMine) {
				t.Fatalf("showInPlaceDate did not advance waiting rename: x=%d names=%v", len(read("x")), names)
			}
		})
	})

	t.Run("inPlaceMutationForgetsUploadNote", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.hears("x")
			h := a.srv.Handler()
			orig := h.shownRow("x")
			ino := h.fileOf(orig.Inode)
			if !a.store.UploadedAs("x", ino, orig.Size, orig.Mtime, true) {
				t.Fatal("upload note missing before in-place write")
			}
			st, fh := a.c.lookup("/x")
			if st != stOK || !a.c.fill(fh, patternedPayload(1000, 6)) {
				t.Fatal("in-place write")
			}
			if a.store.UploadedAs("x", ino, orig.Size, orig.Mtime, true) {
				t.Fatal("CompleteOnlineMutationDated did not forget upload note")
			}
		})
	})

	t.Run("unprobedOfflineFeedFallback", func(t *testing.T) {
		a := startOfflineApp(t)
		a.asks()
		a.onServer("/x", teamOld)
		a.known("x")
		a.hears("x")
		a.onServer("/x.tmp", teamMine)
		a.known("x.tmp")
		h := a.srv.Handler()
		row := h.shownRow("x")
		info := h.initialTrackedInfo("x", row)
		a.offline()
		if changed, err := h.unprobedChangedOnServer("x", row, info); err != nil || changed {
			t.Fatalf("unprobedChangedOnServer returned changed=%t err=%v offline with no feed touch", changed, err)
		}
		a.online()
		a.hears("x")
		a.offline()
		if changed, err := h.unprobedChangedOnServer("x", row, info); err != nil || !changed {
			t.Fatalf("unprobedChangedOnServer ignored feed touch while offline: changed=%t err=%v", changed, err)
		}
	})
}

func enterLinkDoubt(t *testing.T) {
	t.Helper()
	liveness.Unanswered(liveness.Now())
	deadline := time.Now().Add(5 * time.Second)
	for !liveness.InDoubt() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !liveness.InDoubt() {
		t.Fatal("link never entered doubt")
	}
}

// TestLateRenameFeedLagAfterDoubt verifies that when the first rename try runs
// during link doubt (skipping initial evidence capture), a teammate's same-length
// mtime-preserving rewrite during doubt is never captured as our baseline on a
// subsequent fast retry after recovery, even when the feed lags behind the retry.
func TestLateRenameFeedLagAfterDoubt(t *testing.T) {
	for _, how := range []string{"feedLag", "control"} {
		t.Run(how, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				t.Cleanup(liveness.NoDoubt)
				a.onServer("/x", teamOld)
				a.known("x")
				a.hears("x")
				a.onServer("/x.tmp", teamMine)
				a.known("x.tmp")
				h := a.srv.Handler()
				original := h.shownRow("x")
				op := a.own("x.tmp")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				enterLinkDoubt(t)
				if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				key := a.fs().lateRenameKey("x.tmp", "x")
				same := patternedPayload(len(teamOld), 7)
				a.writtenInto("x", same)
				a.dated("x", original.Mtime)
				liveness.NoDoubt()
				if how == "control" {
					a.hears("x")
				}
				if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("fast retry: %v", err)
				}
				was, _ := h.firstTries.of(key)
				if !was.destInfo.theirs {
					t.Fatalf("expected lazy capture to latch theirs after doubt rewrite: probed=%t hash=%t theirs=%t",
						was.destInfo.probed, was.destInfo.hasHash, was.destInfo.theirs)
				}
				a.hears("x")
				free()
				if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
					t.Fatal(err)
				}
				untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
				names, read := a.server()
				if !a.serverKeeps(same) || !a.serverKeeps(teamMine) {
					t.Errorf("missing version: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(same), a.serverKeeps(teamMine), names)
				}
			})
		})
	}
}

// TestLateRenameRetryInDoubt verifies that when evidence was captured on the first
// try and a teammate rewrites x keeping length and mtime, a retry executing while
// the link is in doubt fails closed rather than skipping the content check.
func TestLateRenameRetryInDoubt(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		t.Cleanup(liveness.NoDoubt)
		a.onServer("/x", teamOld)
		a.known("x")
		a.hears("x")
		a.onServer("/x.tmp", teamMine)
		a.known("x.tmp")
		h := a.srv.Handler()
		original := h.shownRow("x")
		free := sync.OnceFunc(a.asksOnce("x.tmp", "x"))
		t.Cleanup(free)
		same := patternedPayload(len(teamOld), 7)
		a.writtenInto("x", same)
		a.dated("x", original.Mtime)
		a.hears("x")
		free()
		enterLinkDoubt(t)
		err := a.fs().Rename("x.tmp", "x")
		liveness.NoDoubt()
		if !errors.Is(err, errFUSETimeout) {
			t.Fatalf("expected try-later during link doubt, got %v", err)
		}
		if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
			t.Fatal(err)
		}
		untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
		names, read := a.server()
		if !a.serverKeeps(same) || !a.serverKeeps(teamMine) {
			t.Errorf("missing version: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(same), a.serverKeeps(teamMine), names)
		}
	})
}

// TestLateRenameRetryInDoubtNoPeer verifies that an ordinary retried save during
// link doubt (with no teammate edit) returns try-later without latching divergence
// and replaces x cleanly once doubt clears (both probed and unprobed first tries).
func TestLateRenameRetryInDoubtNoPeer(t *testing.T) {
	for _, how := range []string{"probed", "unprobed"} {
		t.Run(how, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				t.Cleanup(liveness.NoDoubt)
				a.onServer("/x", teamOld)
				a.known("x")
				a.hears("x")
				a.onServer("/x.tmp", teamMine)
				a.known("x.tmp")
				var free func()
				if how == "probed" {
					free = sync.OnceFunc(a.asksOnce("x.tmp", "x"))
					t.Cleanup(free)
				} else {
					op := a.own("x.tmp")
					free = sync.OnceFunc(func() { op.finish(nil) })
					t.Cleanup(free)
					enterLinkDoubt(t)
					if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
						t.Fatalf("first try: %v", err)
					}
					liveness.NoDoubt()
				}
				free()
				enterLinkDoubt(t)
				err := a.fs().Rename("x.tmp", "x")
				liveness.NoDoubt()
				if !errors.Is(err, errFUSETimeout) {
					t.Fatalf("retry in doubt: got %v, want errFUSETimeout", err)
				}
				if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
					t.Fatal(err)
				}
				untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
				names, read := a.server()
				if len(names) != 1 || !bytes.Equal(read("x"), teamMine) {
					t.Errorf("false conflict copy from retry in doubt: names=%v len(x)=%d", names, len(read("x")))
				}
			})
		})
	}
}

// TestLateRenameAdmittedRetryAfterDoubt verifies that when the first try ran in
// doubt, a teammate rewrote x keeping length and mtime, the feed lags, and the
// first retry after doubt is admitted immediately (no refused fast retry to run
// lazy capture), unprobedChangedOnServer catches the newer server ctime and
// preserves both versions.
func TestLateRenameAdmittedRetryAfterDoubt(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		t.Cleanup(liveness.NoDoubt)
		a.onServer("/x", teamOld)
		a.known("x")
		a.hears("x")
		a.onServer("/x.tmp", teamMine)
		a.known("x.tmp")
		h := a.srv.Handler()
		original := h.shownRow("x")
		op := a.own("x.tmp")
		free := sync.OnceFunc(func() { op.finish(nil) })
		t.Cleanup(free)
		enterLinkDoubt(t)
		if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
			t.Fatalf("first try: %v", err)
		}
		same := patternedPayload(len(teamOld), 7)
		a.writtenInto("x", same)
		a.dated("x", original.Mtime)
		liveness.NoDoubt()
		free()
		if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
			t.Fatal(err)
		}
		a.hears("x")
		untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
		names, read := a.server()
		if !a.serverKeeps(same) || !a.serverKeeps(teamMine) {
			t.Errorf("peer lost on admitted retry after doubt: x=%d peer=%t mine=%t names=%v",
				len(read("x")), a.serverKeeps(same), a.serverKeeps(teamMine), names)
		}
	})
}

// TestLateRenameOwnDateAfterDoubt verifies that after a first rename try during
// link doubt, an own SETATTR date change on x (with or without a feed echo) checks
// the pre-change server ctime and re-stamps trackedAtNs so the retry replaces x
// cleanly with no false conflict copy, while a teammate rewrite before the own
// date change still latches divergence and preserves both versions.
func TestLateRenameOwnDateAfterDoubt(t *testing.T) {
	for _, how := range []string{"noEcho", "echo", "peerBeforeDate"} {
		t.Run(how, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				t.Cleanup(liveness.NoDoubt)
				a.onServer("/x", teamOld)
				a.known("x")
				a.hears("x")
				a.onServer("/x.tmp", teamMine)
				a.known("x.tmp")
				h := a.srv.Handler()
				original := h.shownRow("x")
				op := a.own("x.tmp")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				enterLinkDoubt(t)
				if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				var same []byte
				if how == "peerBeforeDate" {
					same = patternedPayload(len(teamOld), 7)
					a.writtenInto("x", same)
					a.dated("x", original.Mtime)
				}
				liveness.NoDoubt()
				if how == "echo" {
					a.hears("x")
				}
				a.setDate("x", time.Unix(1700000000, 0))
				free()
				if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
					t.Fatal(err)
				}
				untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
				names, read := a.server()
				if how == "peerBeforeDate" {
					if !a.serverKeeps(same) || !a.serverKeeps(teamMine) {
						t.Errorf("peer lost before own date: x=%d peer=%t mine=%t names=%v",
							len(read("x")), a.serverKeeps(same), a.serverKeeps(teamMine), names)
					}
					return
				}
				if len(names) != 1 || !bytes.Equal(read("x"), teamMine) {
					t.Errorf("false conflict copy after own date: names=%v len(x)=%d", names, len(read("x")))
				}
			})
		})
	}
}

// TestLateRenameMidFlushPeerOtherBytesDirect verifies that on the direct engine,
// when a rename arrives during the flush of this Mac's WRITE of [0,1000) and a
// teammate concurrently edits untouched bytes [2000,7000) keeping [0,1000) intact,
// the teammate's bytes survive the rename as a conflict copy.
func TestLateRenameMidFlushPeerOtherBytesDirect(t *testing.T) {
	for _, how := range []string{"peer", "noPeer"} {
		t.Run(how, func(t *testing.T) {
			a := startOfflineDirectApp(t)
			a.asks()
			a.onServer("/x", teamOld)
			a.known("x")
			a.hears("x")
			a.onServer("/x.tmp", teamMine)
			a.known("x.tmp")
			st, fh := a.c.lookup("/x")
			if st != stOK {
				t.Fatal(st)
			}
			minePart := patternedPayload(1000, 4)
			want := bytes.Clone(teamOld)
			copy(want[:1000], minePart)
			copy(want[2000:], patternedPayload(len(want)-2000, 9))
			var free func()
			var hookErr error
			var once sync.Once
			hook := func(opName string) {
				if opName != "fsync" {
					return
				}
				once.Do(func() {
					op := a.own("x.tmp")
					free = sync.OnceFunc(func() { op.finish(nil) })
					if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
						hookErr = err
					}
					if how == "peer" {
						a.writtenInto("x", want)
					}
				})
			}
			a.onBytes.Store(&hook)
			if a.c.writeOnceAt(fh, 0, minePart) != stOK {
				t.Fatal("write")
			}
			a.onBytes.Store(nil)
			if free == nil {
				t.Fatal("fsync hook missed")
			}
			t.Cleanup(free)
			if hookErr != nil {
				t.Fatalf("first try during fsync: %v", hookErr)
			}
			a.hears("x")
			free()
			if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
				t.Fatal(err)
			}
			untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
			names, read := a.server()
			if how == "noPeer" {
				if !a.serverKeeps(teamMine) {
					t.Errorf("noPeer lost save: names=%v x=%d", names, len(read("x")))
				}
				return
			}
			if !a.serverKeeps(want) || !a.serverKeeps(teamMine) {
				t.Errorf("missing version: x=%d peer=%t mine=%t names=%v", len(read("x")), a.serverKeeps(want), a.serverKeeps(teamMine), names)
			}
		})
	}
}

// TestLateRenameUnchangedRowAfterDoubtNoFalseConflict verifies that after a first
// rename try during link doubt, re-delivering x's unchanged row via feed echo,
// reconcile, or stat does not produce a false conflict copy.
func TestLateRenameUnchangedRowAfterDoubtNoFalseConflict(t *testing.T) {
	for _, how := range []string{"sameRowAgain", "statAgain", "noFeed"} {
		t.Run(how, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				t.Cleanup(liveness.NoDoubt)
				a.onServer("/x", teamOld)
				a.known("x")
				a.hears("x")
				a.onServer("/x.tmp", teamMine)
				a.known("x.tmp")
				op := a.own("x.tmp")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				enterLinkDoubt(t)
				if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				liveness.NoDoubt()
				switch how {
				case "sameRowAgain":
					a.hears("x")
				case "statAgain":
					_, _, _ = a.c.read("/x")
				}
				free()
				if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
					t.Fatal(err)
				}
				untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
				names, read := a.server()
				if len(names) != 1 || !bytes.Equal(read("x"), teamMine) {
					t.Errorf("false conflict copy: names=%v len(x)=%d", names, len(read("x")))
				}
			})
		})
	}
}

// TestLateRenameBlockEdgeSeries exercises a series of local in-place writes and
// cuts across partial blocks, sparse gaps past unaligned EOF, block edges, and
// growing/shrinking truncates. Own-only edits must produce no false conflict copy;
// a teammate edit to an untouched block afterwards must be preserved.
func TestLateRenameBlockEdgeSeries(t *testing.T) {
	const K = 1 << 10
	steps := []struct {
		name string
		off  int64
		data int
		cut  uint64
	}{
		{"partialInBlock1", 300 * K, 100, 0},
		{"crossBlock0to1", 250 * K, 20 * K, 0},
		{"sparsePastEOF", 1536 * K, 100, 0},
		{"rewriteSameBlock", 1536*K + 10, 50, 0},
		{"cutMidBlock", 0, 0, 400 * K},
		{"growCut", 0, 0, 1024*K + 5},
		{"writeAtOldEOFEdge", 400*K - 3, 10, 0},
		{"cutToBlockEdge", 0, 0, 512 * K},
		{"writeAfterEdgeCut", 600 * K, 7, 0},
	}
	for _, how := range []string{"own", "peer"} {
		t.Run(how, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				body := patternedPayload(600*K, 3)
				a.onServer("/x", body)
				a.known("x")
				a.hears("x")
				a.onServer("/x.tmp", teamMine)
				a.known("x.tmp")
				h := a.srv.Handler()
				free := sync.OnceFunc(a.asksOnce("x.tmp", "x"))
				t.Cleanup(free)
				key := a.fs().lateRenameKey("x.tmp", "x")
				st, fh := a.c.lookup("/x")
				if st != stOK {
					t.Fatal(st)
				}
				model := bytes.Clone(body)
				for i, s := range steps {
					if s.data > 0 {
						p := patternedPayload(s.data, byte(20+i))
						if a.c.writeOnceAt(fh, uint64(s.off), p) != stOK {
							t.Fatalf("%s: write", s.name)
						}
						if end := s.off + int64(len(p)); end > int64(len(model)) {
							model = append(model, make([]byte, end-int64(len(model)))...)
						}
						copy(model[s.off:], p)
					} else {
						if !a.c.cutAt(fh, s.cut) {
							t.Fatalf("%s: cut", s.name)
						}
						if int(s.cut) <= len(model) {
							model = model[:s.cut]
						} else {
							model = append(model, make([]byte, int(s.cut)-len(model))...)
						}
					}
					was, _ := h.firstTries.of(key)
					if was.destInfo.theirs {
						t.Errorf("%s: own step latched theirs", s.name)
					}
				}
				if a.c.commit(fh) != stOK {
					t.Fatal("commit")
				}
				_, read := a.server()
				if !bytes.Equal(read("x"), model) {
					t.Fatalf("model differs from server: %d vs %d", len(read("x")), len(model))
				}
				want := model
				if how == "peer" {
					shown := h.shownRow("x")
					want = bytes.Clone(model)
					want[100*K] ^= 0xff // block 0, never touched by the series
					a.writtenInto("x", want)
					a.dated("x", shown.Mtime)
					a.hears("x")
				}
				free()
				if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
					t.Fatal(err)
				}
				untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
				names, read2 := a.server()
				if how == "own" {
					if len(names) != 1 || !bytes.Equal(read2("x"), teamMine) {
						t.Errorf("own series gave a copy: names=%v len(x)=%d", names, len(read2("x")))
					}
					return
				}
				if !a.serverKeeps(want) || !a.serverKeeps(teamMine) {
					t.Errorf("missing version: names=%v peer=%t mine=%t", names, a.serverKeeps(want), a.serverKeeps(teamMine))
				}
			})
		})
	}
}

// TestLateRenameDeferredBlockCheckOnNextWrite verifies that when a teammate edits
// an untouched block (block 2) while this Mac writes block 0, this Mac's subsequent
// write into block 2 detects the unexpected block digest and preserves the teammate's
// remaining bytes in block 2.
func TestLateRenameDeferredBlockCheckOnNextWrite(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		const B = 256 << 10
		orig := patternedPayload(4*B, 1)
		a.onServer("/x", orig)
		a.known("x")
		a.hears("x")
		a.onServer("/x.tmp", teamMine)
		a.known("x.tmp")
		h := a.srv.Handler()
		free := sync.OnceFunc(a.asksOnce("x.tmp", "x"))
		t.Cleanup(free)
		st, fh := a.c.lookup("/x")
		if st != stOK {
			t.Fatal(st)
		}
		w1 := patternedPayload(B, 5)
		theirs := bytes.Clone(orig)
		copy(theirs[:B], w1)
		copy(theirs[2*B:3*B], patternedPayload(B, 12))
		h.testAfterInPlaceMutation = func(name, kind string) { a.writtenInto("x", theirs) }
		if a.c.writeOnceAt(fh, 0, w1) != stOK {
			t.Fatal("write 1")
		}
		h.testAfterInPlaceMutation = nil
		w2 := patternedPayload(10, 6)
		if a.c.writeOnceAt(fh, 2*B+5, w2) != stOK {
			t.Fatal("write 2")
		}
		after := bytes.Clone(theirs)
		copy(after[2*B+5:], w2)
		a.hears("x")
		free()
		if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
			t.Fatal(err)
		}
		untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
		names, _ := a.server()
		if !a.serverKeeps(after) || !a.serverKeeps(teamMine) {
			t.Errorf("teammate's block-2 bytes lost: names=%v peer=%t mine=%t", names, a.serverKeeps(after), a.serverKeeps(teamMine))
		}
	})
}

// TestLateRenameCutAfterPartialWriteCatchesPeer verifies that when a teammate edits
// block 1 during this Mac's write of block 0, a subsequent truncate into block 1
// does not trust unverified cached blocks and preserves the teammate's bytes.
func TestLateRenameCutAfterPartialWriteCatchesPeer(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		const B = 256 << 10
		orig := patternedPayload(4*B, 1)
		a.onServer("/x", orig)
		a.known("x")
		a.hears("x")
		a.onServer("/x.tmp", teamMine)
		a.known("x.tmp")
		h := a.srv.Handler()
		free := sync.OnceFunc(a.asksOnce("x.tmp", "x"))
		t.Cleanup(free)
		st, fh := a.c.lookup("/x")
		if st != stOK {
			t.Fatal(st)
		}
		w1 := patternedPayload(B, 5)
		theirs := bytes.Clone(orig)
		copy(theirs[:B], w1)
		copy(theirs[B:B+100], patternedPayload(100, 12))
		h.testAfterInPlaceMutation = func(name, kind string) { a.writtenInto("x", theirs) }
		if a.c.writeOnceAt(fh, 0, w1) != stOK {
			t.Fatal("write 1")
		}
		h.testAfterInPlaceMutation = nil
		if !a.c.cutAt(fh, B+200) {
			t.Fatal("cut")
		}
		after := bytes.Clone(theirs[:B+200])
		a.hears("x")
		free()
		if err := a.asksAgain(func() error { return a.fs().Rename("x.tmp", "x") }); err != nil {
			t.Fatal(err)
		}
		untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
		names, _ := a.server()
		if !a.serverKeeps(after) || !a.serverKeeps(teamMine) {
			t.Errorf("teammate's block-1 bytes lost: names=%v peer=%t mine=%t", names, a.serverKeeps(after), a.serverKeeps(teamMine))
		}
	})
}

// SAVE-92 regression (srcTheirs trigger): a retried hidden rename after JUKEBOX where a
// teammate replaced x between tries records an atomic-conflict hold so the follow-up
// rename never overwrites the teammate's file, whether x.tmp already drained or waits.
func TestHiddenHoldOverSrcTheirsRetryPreservesBothVersions(t *testing.T) {
	for _, drained := range []bool{true, false} {
		mode := "waiting_tmp"
		if drained {
			mode = "drained_tmp"
		}
		t.Run(mode, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.openOld("x")
				h := a.srv.Handler()
				if !drained {
					a.uploads(false)
				}
				a.ok("save tmp", a.c.save("/x.tmp", stayNew))
				if drained {
					a.uploadsAll()
				}
				peer := patternedPayload(len(stayOld)+23, 43)
				op := a.own("x")
				a.lateRename("x", macHidden, func() { op.finish(nil) }, func() {
					a.arrive("x", peer)
				})
				k := h.heldName("x")
				if k == nil || k.base.Kind != metadata.SpoolBaseAtomicConflict {
					t.Fatalf("held x = %+v, want SpoolBaseAtomicConflict hold", k)
				}
				a.ok("rename tmp over x", a.c.rename("/x.tmp", "/x"))
				a.uploadsAll()
				if h.heldName("x") != nil {
					t.Fatal("hold on x was not ended after rename")
				}
				a.closesOld()
				a.uploadsAll()

				names, read := a.server()
				if len(names) != 2 || !bytes.Equal(read("x"), peer) || !a.serverKeeps(stayNew) {
					t.Fatalf("server state: names=%v x=%d wantPeer=%d hasMine=%v",
						names, len(read("x")), len(peer), a.serverKeeps(stayNew))
				}
				_, gotMirror, err := a.c.read("/x")
				if err != nil || !bytes.Equal(gotMirror, peer) {
					t.Fatalf("mirror /x: len=%d err=%v, want peer len=%d", len(gotMirror), err, len(peer))
				}
			})
		})
	}
}

// SAVE-92 regression (late == true with normal hold): if the rename of x.tmp -> x was
// already latched as theirs (late == true) while x holds a normal SpoolBaseReplace hold,
// both save.waits == true and save.waits == false must still publish to a conflict copy.
func TestHiddenHoldWithLateFlagPreservesBothVersions(t *testing.T) {
	for _, drained := range []bool{true, false} {
		mode := "waiting_tmp"
		if drained {
			mode = "drained_tmp"
		}
		t.Run(mode, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.openOld("x")
				h := a.srv.Handler()
				if !drained {
					a.uploads(false)
				}
				a.ok("save tmp", a.c.save("/x.tmp", stayNew))
				if drained {
					a.uploadsAll()
				}
				// Hold x.tmp so the first try of x.tmp -> x hits JUKEBOX on stayOld;
				// meanwhile teammate replaces x and this Mac hides x with a normal
				// SpoolBaseReplace hold while firstTries still remembers stayOld.
				peer := patternedPayload(len(stayOld)+29, 47)
				op := a.own("x.tmp")
				a.lateRename("x.tmp", "x", func() { op.finish(nil) }, func() {
					a.arrive("x", peer)
					// Another program on this Mac reads the teammate's version so SAVE-38
					// treats it as opened and hiding x produces a normal SpoolBaseReplace hold;
					// the already-started x.tmp -> x rename still carries late == true (SAVE-92).
					if _, _, err := a.c.read("/x"); err != nil {
						t.Errorf("read teammate /x: %v", err)
					}
					a.hides("x")
					k := h.heldName("x")
					if k == nil || k.base.Kind != metadata.SpoolBaseReplace {
						var kind metadata.SpoolBaseKind
						if k != nil {
							kind = k.base.Kind
						}
						t.Errorf("precondition: held x = %v (base kind %v), want normal SpoolBaseReplace hold", k != nil, kind)
					}
				})
				a.uploadsAll()
				a.closesOld()
				a.uploadsAll()

				names, read := a.server()
				if len(names) != 2 || !bytes.Equal(read("x"), peer) || !a.serverKeeps(stayNew) {
					t.Fatalf("server state: names=%v x=%d wantPeer=%d hasMine=%v",
						names, len(read("x")), len(peer), a.serverKeeps(stayNew))
				}
				_, gotMirror, err := a.c.read("/x")
				if err != nil || !bytes.Equal(gotMirror, peer) {
					t.Fatalf("mirror /x: len=%d err=%v, want peer len=%d", len(gotMirror), err, len(peer))
				}
			})
		})
	}
}

// F3 (t5): hiding x via a hidden hold while x.tmp -> x is already remembered in
// firstTries must NOT clear was.dest/was.destInfo via movedWithInfo (heldFrom == true).
// Without heldFrom, hiding an untouched file that was not uploaded by this Mac clears
// was.dest to nil and makes the retry falsely treat the held file as a teammate's
// replacement, creating a spurious conflict copy.
func TestLateRenameHeldFromPreservesTrackedDestOnOwnHide(t *testing.T) {
	for _, drained := range []bool{true, false} {
		mode := "waiting_tmp"
		if drained {
			mode = "drained_tmp"
		}
		t.Run(mode, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				// Place x on the server as a file from another client (no UploadedAs note)
				// so madeHere("x", ...) is false and clearing was.dest turns into a conflict.
				a.arrive("x", stayOld)
				if st, _ := a.c.lookup("/x"); st != stOK {
					t.Fatalf("lookup /x: %d", st)
				}
				h := a.srv.Handler()
				if h.madeHere("x", h.shownRow("x")) {
					t.Fatal("precondition: expected madeHere(x) == false")
				}
				if !drained {
					a.uploads(false)
				}
				a.ok("save tmp", a.c.save("/x.tmp", stayNew))
				if drained {
					a.uploadsAll()
				}
				op := a.own("x.tmp")
				a.lateRename("x.tmp", "x", func() { op.finish(nil) }, func() {
					a.hides("x")
					if h.heldName("x") == nil {
						t.Error("precondition: expected hidden hold on x")
					}
					wantKey := a.fs().lateRenameKey("x.tmp", "x")
					h.firstTries.mu.Lock()
					found := false
					for key, was := range h.firstTries.all {
						if key.from == wantKey.from && key.to == wantKey.to {
							found = true
							if was.dest == nil {
								t.Errorf("movedWithInfo cleared tracked dest while x is held")
							}
						}
					}
					h.firstTries.mu.Unlock()
					if !found {
						t.Error("precondition: expected firstTries entry for x.tmp -> x")
					}
				})
				a.uploadsAll()
				a.closesOld()
				a.uploadsAll()

				names, read := a.server()
				if len(names) != 1 || !bytes.Equal(read("x"), stayNew) {
					t.Fatalf("own hide during waiting rename caused false conflict: names=%v x=%d want=%d",
						names, len(read("x")), len(stayNew))
				}
			})
		})
	}
}

// F3 (t7): when x is already hidden under a normal SpoolBaseReplace hold before the
// first try of x.tmp -> x, shownOrHeldRow supplies the held version so a retry without
// any teammate edit replaces x cleanly instead of creating a spurious conflict copy.
// Conversely, shownOrHeldRow returns nil for a SpoolBaseAtomicConflict hold so the
// teammate's version stays protected.
func TestLateRenameShownOrHeldRowTracksPreHeldDest(t *testing.T) {
	for _, drained := range []bool{true, false} {
		mode := "waiting_tmp"
		if drained {
			mode = "drained_tmp"
		}
		t.Run(mode, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				// Place x on the server as a file from another client (no UploadedAs note)
				// so madeHere("x", ...) is false and omitting shownOrHeldRow records dest=nil
				// on the first try, turning the retry into a false conflict copy.
				a.arrive("x", stayOld)
				if st, _ := a.c.lookup("/x"); st != stOK {
					t.Fatalf("lookup /x: %d", st)
				}
				h := a.srv.Handler()
				if h.madeHere("x", h.shownRow("x")) {
					t.Fatal("precondition: expected madeHere(x) == false")
				}
				if !drained {
					a.uploads(false)
				}
				a.ok("save tmp", a.c.save("/x.tmp", stayNew))
				if drained {
					a.uploadsAll()
				}
				// Hide x BEFORE the first try of x.tmp -> x so the mirror has no row for x
				// and only the normal hiddenHold exists when tries() runs its first look.
				a.hides("x")
				if h.shownRow("x") != nil {
					t.Fatal("precondition: expected mirror row for x to be absent after hide")
				}
				if got := h.shownOrHeldRow("x"); got == nil {
					t.Fatal("shownOrHeldRow(x) = nil for normal SpoolBaseReplace hold")
				}
				op := a.own("x.tmp")
				a.lateRename("x.tmp", "x", func() { op.finish(nil) }, func() {})
				a.uploadsAll()
				a.closesOld()
				a.uploadsAll()

				names, read := a.server()
				if len(names) != 1 || !bytes.Equal(read("x"), stayNew) {
					t.Fatalf("pre-held x caused false conflict on retry: names=%v x=%d want=%d",
						names, len(read("x")), len(stayNew))
				}
			})
		})
	}

	t.Run("atomic_conflict_hold_hidden_from_shownOrHeldRow", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.openOld("x")
			h := a.srv.Handler()
			a.ok("save tmp", a.c.save("/x.tmp", stayNew))
			a.uploadsAll()
			peer := patternedPayload(len(stayOld)+37, 59)
			op := a.own("x")
			a.lateRename("x", macHidden, func() { op.finish(nil) }, func() {
				a.arrive("x", peer)
			})
			k := h.heldName("x")
			if k == nil || k.base.Kind != metadata.SpoolBaseAtomicConflict {
				t.Fatalf("precondition: held x = %+v, want SpoolBaseAtomicConflict", k)
			}
			if got := h.shownOrHeldRow("x"); got != nil {
				t.Fatalf("shownOrHeldRow(x) = %+v for AtomicConflict hold, want nil", got)
			}
			op2 := a.own("x.tmp")
			a.lateRename("x.tmp", "x", func() { op2.finish(nil) }, func() {})
			a.uploadsAll()
			a.closesOld()
			a.uploadsAll()

			names, read := a.server()
			if len(names) != 2 || !bytes.Equal(read("x"), peer) || !a.serverKeeps(stayNew) {
				t.Fatalf("server state after AtomicConflict retry: names=%v x=%d wantPeer=%d hasMine=%v",
					names, len(read("x")), len(peer), a.serverKeeps(stayNew))
			}
		})
	})
}

// mkdirOnServer creates dir (and parents) through NFS and waits until it is
// materialized on the server with a non-LocalOnly mirror entry.
func (a *offlineApp) mkdirOnServer(dir string) {
	a.t.Helper()
	parts := strings.Split(strings.TrimPrefix(dir, "/"), "/")
	cur := ""
	for _, p := range parts {
		if cur == "" {
			cur = p
		} else {
			cur = cur + "/" + p
		}
		if a.store.LookupByPath(cur) == nil {
			if _, err := a.c.v.Mkdir("/"+cur, 0o755); err != nil {
				a.t.Fatalf("mkdir /%s: %v", cur, err)
			}
		}
		untilTrue(a.t, "dir "+cur+" materialized", func() bool {
			a.send()
			if _, pending := a.spool.pendingDir(cur); pending {
				return false
			}
			e := a.store.LookupByPath(cur)
			return e != nil && e.IsDir && e.Inode > 1 && !syntheticInode(e.Inode)
		})
	}
}

// teammateIn places a teammate's file at rel (which may be in a subdirectory)
// on the server and delivers the feed update for it.
func (a *offlineApp) arriveIn(rel string, body []byte) {
	a.t.Helper()
	if a.cl == nil {
		swapFile(a.t, filepath.Join(a.nas, rel), body)
		a.hears(rel)
		return
	}
	a.cl.mu.Lock()
	parent := path.Dir(rel)
	var parentIno uint64 = 1
	if parent != "." && parent != "" {
		var ok bool
		parentIno, ok = a.cl.resolveInoLocked(parent)
		if !ok {
			a.cl.mu.Unlock()
			a.t.Fatalf("direct server has no dir %s", parent)
		}
	}
	now := time.Now().UnixNano()
	made := a.cl.add(parentIno, path.Base(rel), wire.Attr{
		Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()), Nlink: 1, //nolint:gosec // test user
		Mtime: now, Ctime: now, Atime: now, Size: uint64(len(body)),
	})
	a.cl.data[made.Inode] = bytes.Clone(body)
	a.cl.mu.Unlock()
	a.hears(rel)
}

// serverIn lists entries directly inside dir on the server and returns a reader
// keyed by base name inside dir.
func (a *offlineApp) serverIn(dir string) (names []string, read func(base string) []byte) {
	a.t.Helper()
	if a.cl != nil {
		return a.cl.listNames(dir), func(base string) []byte {
			b, _ := a.cl.fileBytes(path.Join(dir, base))
			return b
		}
	}
	entries, err := os.ReadDir(filepath.Join(a.nas, dir))
	if err != nil {
		a.t.Fatal(err)
	}
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names, func(base string) []byte {
		b, _ := os.ReadFile(filepath.Join(a.nas, dir, base))
		return b
	}
}

// keepsIn verifies that dir on the server and this Mac holds want and one
// listed conflict copy for each of copies, and nothing else.
func (a *offlineApp) keepsIn(dir string, want map[string][]byte, copies ...[]byte) {
	a.t.Helper()
	untilTrue(a.t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
	status, err := BuildSpoolStatus(a.spool, a.drainer)
	if err != nil {
		a.t.Fatal(err)
	}
	names, read := a.serverIn(dir)
	var others []string
	for _, n := range names {
		if _, ok := want[n]; !ok {
			others = append(others, n)
			full := path.Join(dir, n)
			if !slices.ContainsFunc(status.FileConflicts, func(c FileConflictView) bool { return c.ConflictPath == full }) {
				a.t.Errorf("%s is not in the menu's list: %+v", full, status.FileConflicts)
			}
		}
	}
	for base, body := range want {
		if b := read(base); !bytes.Equal(b, body) {
			a.t.Errorf("the server's %s/%s has %d bytes, want %d; %s", dir, base, len(b), len(body), a.rows())
		}
		full := "/" + path.Join(dir, base)
		shown := func() bool { _, got, err := a.c.read(full); return err == nil && bytes.Equal(got, body) }
		for end := time.Now().Add(3 * time.Second); !shown() && time.Now().Before(end); {
			time.Sleep(10 * time.Millisecond)
		}
		a.holds(a.c, "at the end", full, body, false)
	}
	for _, body := range copies {
		if !slices.ContainsFunc(others, func(n string) bool { return strings.Contains(n, " (conflict ") && bytes.Equal(read(n), body) }) {
			a.t.Errorf("no conflict copy in %s has the %d bytes; server has %q; %s", dir, len(body), names, a.rows())
		}
	}
	if len(others) != len(copies) {
		a.t.Errorf("the server's %s also has %q, want %d copies", dir, others, len(copies))
	}
	if infos, err := a.fs().ReadDir(dir); err != nil || len(infos) != len(names) {
		a.t.Errorf("this Mac lists %d names in %s, server has %q; %v", len(infos), dir, names, err)
	}
}

// renameOnce sends a single NFSv3 RENAME RPC with explicit parent directory
// handles without retrying JUKEBOX.
func (c *macClient) renameOnce(fromDirFH []byte, fromName string, toDirFH []byte, toName string) uint32 {
	c.t.Helper()
	r, err := c.v.Call(&struct {
		rpc.Header
		FromDir []byte
		From    string
		ToDir   []byte
		To      string
	}{hdr(nfsc.NFSProc3Rename), fromDirFH, fromName, toDirFH, toName})
	if err != nil {
		c.t.Fatalf("renameOnce: %v", err)
	}
	st, err := xdr.ReadUint32(r)
	if err != nil {
		c.t.Fatalf("renameOnce status: %v", err)
	}
	return st
}

// SAVE-95: renaming a parent folder while a late rename is in its retry window
// must still recognize the prior first-try observation (via stable folder inode)
// and preserve both the teammate's file and this Mac's save.
func TestLateRenameSurvivesParentFolderRename(t *testing.T) {
	// Deterministic parent-folder rename strictly between first JUKEBOX try and
	// the retry arriving via the SAME NFSv3 directory handle (now resolved to e/),
	// with real AUTH_UNIX credentials across both wire RPCs.
	for state, sent := range fileStates {
		t.Run("renamed_between_tries/"+state, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.mkdirOnServer("d")
				a.onServer("/d/x", teamOld)
				a.known("d/x")
				free := a.newFile("d/x.tmp", teamMine, sent)
				// Cache /d's NFS directory handle on a wire client before d -> e.
				c := a.dial()
				dirFH := c.dir("/d/x.tmp")
				// First wire RENAME try gets JUKEBOX while d/x.tmp is owned.
				if st := c.renameOnce(dirFH, "x.tmp", dirFH, "x"); st != stJukebox {
					free()
					t.Fatalf("first wire try: status=%d, want JUKEBOX (%d)", st, stJukebox)
				}
				a.arriveIn("d/x", teamTheirs)
				free()
				if sent == fileSent {
					untilTrue(t, "d/x.tmp upload ends", func() bool { a.send(); return !a.spool.waitsForUpload("d/x.tmp") })
				}
				// This Mac renames parent folder d -> e before macOS's retry arrives.
				if !a.c.rename("/d", "/e") {
					t.Fatalf("rename /d -> /e failed: %s", strings.Join(a.c.log, "\n"))
				}
				// Wire retry sends the EXACT SAME cached dir handle (c.dirs["/d"], now /e)
				// with base names "x.tmp" -> "x".
				if st := c.renameStatus("/d/x.tmp", "/d/x"); st != stOK {
					t.Fatalf("wire retry with cached dir handle: status=%d\n%s", st, strings.Join(c.log, "\n"))
				}
				a.uploads(true)
				a.keepsIn("e", map[string][]byte{"x": teamTheirs}, teamMine)
				if !a.srv.Handler().firstTries.none() {
					t.Error("renames are still remembered")
				}
			})
		})
	}

	// Control: parent folder renamed with NO teammate edit replaces e/x cleanly
	// without any spurious conflict copy.
	t.Run("renamed_between_tries/control_no_teammate", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.mkdirOnServer("d")
			a.onServer("/d/x", teamOld)
			a.known("d/x")
			a.onServer("/d/x.tmp", teamMine)
			a.known("d/x.tmp")
			free := a.asksOnce("d/x.tmp", "d/x")
			free()
			if !a.c.rename("/d", "/e") {
				t.Fatalf("rename /d -> /e failed: %s", strings.Join(a.c.log, "\n"))
			}
			if err := a.asksAgain(func() error { return a.fs().Rename("e/x.tmp", "e/x") }); err != nil {
				t.Fatalf("retry e/x.tmp -> e/x: %v", err)
			}
			a.uploads(true)
			a.keepsIn("e", map[string][]byte{"x": teamMine})
			if !a.srv.Handler().firstTries.none() {
				t.Error("renames are still remembered")
			}
		})
	})
}

// SAVE-95: renaming an ancestor folder (a -> b) while a/sub/x.tmp -> a/sub/x is
// waiting in its retry window must preserve both versions when the retry arrives
// as b/sub/x.tmp -> b/sub/x.
func TestLateRenameSurvivesAncestorFolderRename(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		a.mkdirOnServer("a/sub")
		a.onServer("/a/sub/x", teamOld)
		a.known("a/sub/x")
		a.onServer("/a/sub/x.tmp", teamMine)
		a.known("a/sub/x.tmp")
		free := a.asksOnce("a/sub/x.tmp", "a/sub/x")
		a.arriveIn("a/sub/x", teamTheirs)
		free()
		if !a.c.rename("/a", "/b") {
			t.Fatalf("rename /a -> /b failed: %s", strings.Join(a.c.log, "\n"))
		}
		if err := a.asksAgain(func() error { return a.fs().Rename("b/sub/x.tmp", "b/sub/x") }); err != nil {
			t.Fatalf("retry b/sub/x.tmp -> b/sub/x: %v", err)
		}
		a.uploads(true)
		a.keepsIn("b/sub", map[string][]byte{"x": teamTheirs}, teamMine)
		if !a.srv.Handler().firstTries.none() {
			t.Error("renames are still remembered")
		}
	})
}

// SAVE-95: a teammate renaming the parent folder (d -> e) while a late rename is
// retrying keeps the same directory inode in the mirror; the retry at e/x.tmp ->
// e/x must recognize the first try and keep both versions.
func TestLateRenameSurvivesTeammateFolderRename(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		a.mkdirOnServer("d")
		a.onServer("/d/x", teamOld)
		a.known("d/x")
		a.onServer("/d/x.tmp", teamMine)
		a.known("d/x.tmp")
		free := a.asksOnce("d/x.tmp", "d/x")
		a.arriveIn("d/x", teamTheirs)
		free()
		// Teammate renames d -> e on the server, and this Mac learns via RenameSubtreeSync.
		if a.cl != nil {
			if err := a.cl.Rename(context.Background(), 1, "d", 1, "e", 0); err != nil {
				t.Fatalf("direct server rename d -> e: %v", err)
			}
		} else {
			if err := os.Rename(filepath.Join(a.nas, "d"), filepath.Join(a.nas, "e")); err != nil {
				t.Fatalf("mount server rename d -> e: %v", err)
			}
		}
		srcTok, dstTok, err := a.store.CaptureRename("d", "e")
		if err != nil {
			t.Fatalf("CaptureRename: %v", err)
		}
		if _, err := a.store.RenameExpected(srcTok, dstTok); err != nil {
			t.Fatalf("RenameExpected: %v", err)
		}
		if err := a.asksAgain(func() error { return a.fs().Rename("e/x.tmp", "e/x") }); err != nil {
			t.Fatalf("retry e/x.tmp -> e/x: %v", err)
		}
		a.uploads(true)
		a.keepsIn("e", map[string][]byte{"x": teamTheirs}, teamMine)
	})
}

// SAVE-95: synthetic/unsettled offline pending folder inodes keep stable identity
// across offline folder rename AND across materialization to a real server inode
// via onDirMaterialized / rekeyFolderFirstTries.
func TestLateRenameSurvivesOfflinePendingFolderRenameAndMaterialization(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		h := a.srv.Handler()
		a.offline()
		// Create a pending folder while offline with a synthetic inode.
		synIno := h.nextSyntheticInode()
		if !syntheticInode(synIno) {
			t.Fatalf("expected synthetic inode, got %d", synIno)
		}
		if err := a.spool.addPendingDir("p", synIno); err != nil {
			t.Fatalf("addPendingDir: %v", err)
		}
		dirEntry := metadata.MakeEntry("p", true, 0, time.Now(), synIno)
		dirEntry.Mode = os.ModeDir | 0o755
		dirEntry.LocalOnly = true
		if err := a.store.Insert(dirEntry); err != nil {
			t.Fatalf("insert pending dir: %v", err)
		}
		if !a.c.save("/p/x.tmp", teamMine) {
			t.Fatalf("save /p/x.tmp failed: %s", strings.Join(a.c.log, "\n"))
		}
		// Record a first-try observation in p/ while p still has its synthetic inode.
		keyBefore := a.fs().lateRenameKey("p/x.tmp", "p/x")
		if keyBefore.from.parentIno != synIno || keyBefore.to.parentIno != synIno {
			t.Fatalf("expected synthetic parentIno %d, got %+v", synIno, keyBefore)
		}
		free := a.asksOnce("p/x.tmp", "p/x")
		free()
		// Rename the unsettled pending folder p -> q while still offline.
		if !a.c.rename("/p", "/q") {
			t.Fatalf("offline rename /p -> /q failed: %s", strings.Join(a.c.log, "\n"))
		}
		keyAfterRename := a.fs().lateRenameKey("q/x.tmp", "q/x")
		if keyAfterRename != keyBefore {
			t.Fatalf("key changed across offline pending folder rename: before=%+v after=%+v", keyBefore, keyAfterRename)
		}
		if _, ok := h.firstTries.of(keyAfterRename); !ok {
			t.Fatal("firstTries lost entry after offline pending folder rename")
		}
		// Bring link back and materialize q onto a real server inode that differs
		// from synIno: onDirMaterialized must rekey the active firstTries entry.
		a.online()
		untilTrue(t, "q materialized", func() bool {
			a.send()
			e := a.store.LookupByPath("q")
			return e != nil && e.IsDir && !e.LocalOnly && !syntheticInode(e.Inode)
		})
		qEntry := a.store.LookupByPath("q")
		if qEntry.Inode == synIno {
			t.Fatalf("expected real inode after materialization, still %d", qEntry.Inode)
		}
		keyMaterialized := a.fs().lateRenameKey("q/x.tmp", "q/x")
		if keyMaterialized.from.parentIno != qEntry.Inode || keyMaterialized.to.parentIno != qEntry.Inode {
			t.Fatalf("expected real parentIno %d, got %+v", qEntry.Inode, keyMaterialized)
		}
		if _, ok := h.firstTries.of(keyMaterialized); !ok {
			t.Fatal("firstTries lost entry after pending folder materialized to real inode")
		}
		// A teammate's file arrives at q/x after the first try: the retry must keep both.
		a.arriveIn("q/x", teamTheirs)
		if err := a.asksAgain(func() error { return a.fs().Rename("q/x.tmp", "q/x") }); err != nil {
			t.Fatalf("retry q/x.tmp -> q/x: %v", err)
		}
		a.uploads(true)
		a.keepsIn("q", map[string][]byte{"x": teamTheirs}, teamMine)
	})
}

// SAVE-95: concurrent folder rekey, rename tracking, and lookups stay race-free.
func TestLateRenameFolderRekeyAndConcurrencyRace(t *testing.T) {
	a := startOfflineApp(t)
	h := a.srv.Handler()
	a.mkdirOnServer("d")
	dirIno := a.store.LookupByPath("d").Inode
	key := a.fs().lateRenameKey("d/x.tmp", "d/x")
	row := metadata.MakeEntry("d/x", false, 10, time.Now(), 555)
	h.firstTries.put(key, firstTry{dest: row}, 0, true)
	h.firstTries.answered(key, errFUSETimeout)

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 100 {
				_ = h.tracksLateRename("d/x")
				_ = h.firstTries.none()
				if id%2 == 0 {
					h.firstTries.rekeyFolder(dirIno+uint64(j), dirIno+uint64(j)+1)
				} else {
					h.firstTries.moved(lateRenameEnd{parentIno: 1, name: "d"}, lateRenameEnd{parentIno: 1, name: "e"}, nil)
				}
			}
		}(i)
	}
	wg.Wait()
}

// SAVE-95 Finding 1 regression: when a pending parent folder with a synthetic
// inode materializes onto a real server inode synchronously or concurrently
// during tries(), answered() must follow the rekeyed key so (a) successful
// renames do not leak a firstTries entry for 2 minutes, and (b) JUKEBOX
// renames clear firstInFlight so retries catch teammate versions instead of
// silently overwriting them.
func TestLateRenamePendingFolderMaterializedDuringTry(t *testing.T) {
	t.Run("sync_materialize_on_success", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			h := a.srv.Handler()
			a.onServer("/x.tmp", teamMine)
			a.known("x.tmp")
			// Create pending folder p with a synthetic inode while offline, then come online
			// with uploads paused so p remains pending until Rename("x.tmp", "p/x") invokes
			// materializeChainOwned synchronously inside try().
			a.offline()
			synIno := h.nextSyntheticInode()
			if err := a.spool.addPendingDir("p", synIno); err != nil {
				t.Fatalf("addPendingDir: %v", err)
			}
			dirEntry := metadata.MakeEntry("p", true, 0, time.Now(), synIno)
			dirEntry.Mode = os.ModeDir | 0o755
			dirEntry.LocalOnly = true
			if err := a.store.Insert(dirEntry); err != nil {
				t.Fatalf("insert pending dir: %v", err)
			}
			a.uploads(false)
			a.online()
			// Confirm p is still pending with synthetic inode right before Rename.
			if _, ok := a.spool.pendingDir("p"); !ok {
				t.Fatal("precondition: p already materialized before Rename")
			}
			if err := a.fs().Rename("x.tmp", "p/x"); err != nil {
				t.Fatalf("Rename x.tmp -> p/x: %v", err)
			}
			if !h.firstTries.none() {
				h.firstTries.mu.Lock()
				n := len(h.firstTries.all)
				h.firstTries.mu.Unlock()
				t.Fatalf("firstTries leaked %d entry(ies) after synchronous materialization on success", n)
			}
			a.uploads(true)
			a.keepsIn("p", map[string][]byte{"x": teamMine})
		})
	})

	t.Run("materialize_during_jukebox_preserves_teammate", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			h := a.srv.Handler()
			a.offline()
			synIno := h.nextSyntheticInode()
			if err := a.spool.addPendingDir("p", synIno); err != nil {
				t.Fatalf("addPendingDir: %v", err)
			}
			dirEntry := metadata.MakeEntry("p", true, 0, time.Now(), synIno)
			dirEntry.Mode = os.ModeDir | 0o755
			dirEntry.LocalOnly = true
			if err := a.store.Insert(dirEntry); err != nil {
				t.Fatalf("insert pending dir: %v", err)
			}
			if !a.c.save("/p/x.tmp", teamMine) {
				t.Fatalf("save /p/x.tmp: %s", strings.Join(a.c.log, "\n"))
			}
			// Keep p pending until try() triggers materialization, while preventing
			// p/x.tmp from draining early.
			a.uploads(false)
			a.online()

			// Run first try where p materializes (rekeying synIno -> realIno)
			// INSIDE try() before try() returns JUKEBOX.
			jfs := a.fs()
			err := jfs.tries("p/x.tmp", "p/x", func() error {
				a.uploads(true)
				op := a.own("p/x.tmp")
				defer op.finish(nil)
				a.drainer.materializePendingDirs()
				untilTrue(t, "p materialized inside try", func() bool {
					e := a.store.LookupByPath("p")
					return e != nil && e.IsDir && !e.LocalOnly && !syntheticInode(e.Inode)
				})
				return errFUSETimeout
			})
			if !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v, want errFUSETimeout", err)
			}
			newKey := jfs.lateRenameKey("p/x.tmp", "p/x")
			was, ok := h.firstTries.of(newKey)
			if !ok {
				t.Fatal("rekeyed entry missing after JUKEBOX")
			}
			if was.firstInFlight {
				t.Fatal("rekeyed entry kept firstInFlight=true after JUKEBOX")
			}
			// Teammate arrives at p/x; upload p/x.tmp and run the retry.
			a.arriveIn("p/x", teamTheirs)
			untilTrue(t, "p/x.tmp uploaded", func() bool { a.send(); return !a.spool.waitsForUpload("p/x.tmp") })
			if err := a.asksAgain(func() error { return jfs.Rename("p/x.tmp", "p/x") }); err != nil {
				t.Fatalf("retry p/x.tmp -> p/x: %v", err)
			}
			a.keepsIn("p", map[string][]byte{"x": teamTheirs}, teamMine)
		})
	})
}

// SAVE-95 Finding 2 regression: when a pending folder with synthetic inode row
// materializes to realIno, materializeDirOwned must rekey firstTries even if
// store already holds realIno (e.g. via concurrent feed/reconcile) before
// onDirMaterialized runs.
func TestLateRenameMaterializeRekeysWhenStoreAlreadyUpdated(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		h := a.srv.Handler()
		// Create p on the server first so we know its realIno, then set up a
		// pending_dirs row with a synthetic inode while store already has realIno.
		a.mkdirOnServer("p")
		realIno := a.store.LookupByPath("p").Inode
		if syntheticInode(realIno) {
			t.Fatalf("expected real inode, got %d", realIno)
		}
		// Force path-based EEXIST adoption on both engines so materializeDirOwned
		// adopts realIno while store already holds realIno.
		a.drainer.dirInodes = nil
		synIno := h.nextSyntheticInode()
		if err := a.spool.addPendingDir("p", synIno); err != nil {
			t.Fatalf("addPendingDir: %v", err)
		}
		oldKey := lateRenameKey{
			from: lateRenameEnd{parentIno: synIno, name: "x.tmp"},
			to:   lateRenameEnd{parentIno: synIno, name: "x"},
		}
		newKey := lateRenameKey{
			from: lateRenameEnd{parentIno: realIno, name: "x.tmp"},
			to:   lateRenameEnd{parentIno: realIno, name: "x"},
		}
		row := metadata.MakeEntry("p/x", false, 100, time.Now(), 777)
		h.firstTries.put(oldKey, firstTry{dest: row}, 0, true)
		h.firstTries.answered(oldKey, errFUSETimeout)

		// Precondition: store ALREADY holds realIno (so onDirMaterialized's
		// e.Inode != inode branch will not fire).
		if got := a.store.LookupByPath("p").Inode; got != realIno {
			t.Fatalf("precondition: store inode=%d, want %d", got, realIno)
		}
		a.drainer.materializePendingDirs()
		untilTrue(t, "pending dir removed", func() bool {
			_, pending := a.spool.pendingDir("p")
			return !pending
		})

		h.firstTries.mu.Lock()
		_, hasOld := h.firstTries.all[oldKey]
		gotNew, hasNew := h.firstTries.all[newKey]
		h.firstTries.mu.Unlock()
		if hasOld || !hasNew || gotNew.dest == nil || gotNew.dest.Inode != 777 {
			t.Fatalf("expected rekey from synIno to realIno even when store already had realIno: hasOld=%v hasNew=%v gotNew=%+v", hasOld, hasNew, gotNew)
		}
	})
}

// SAVE-95 Finding 3 regression: rekeyFolder colliding with an existing live
// entry at newKey must preserve existing.firstInFlight=false, non-nil entries,
// probed server evidence (ctime/hash/blocks), newer timestamp, and theirs latch.
func TestLateRenameRekeyFolderCollisionPreservesState(t *testing.T) {
	t0 := time.Now()
	t1 := t0.Add(5 * time.Second)
	f := firstTries{now: func() time.Time { return t1 }}

	const oldIno, newIno uint64 = (1 << 63) | 11, 5000
	oldKey := lateRenameKey{
		from: lateRenameEnd{parentIno: oldIno, name: "x.tmp"},
		to:   lateRenameEnd{parentIno: oldIno, name: "x"},
	}
	newKey := lateRenameKey{
		from: lateRenameEnd{parentIno: newIno, name: "x.tmp"},
		to:   lateRenameEnd{parentIno: newIno, name: "x"},
	}

	destRow := metadata.MakeEntry("p/x", false, 4096, t0, 888)
	destRow.MtimeNsecKnown = true
	probedHash := [32]byte{1, 2, 3, 4}
	probedBlocks := &trackedBlocks{size: 4096, hashes: [][32]byte{probedHash}}

	// Existing entry at newKey already completed JUKEBOX (firstInFlight=false)
	// and has probed evidence + newer timestamp.
	f.all = map[lateRenameKey]firstTry{
		oldKey: {
			source:        nil,
			dest:          nil,
			firstInFlight: true,
			at:            t0,
		},
		newKey: {
			dest: destRow,
			destInfo: trackedInfo{
				ctimeNs:      t0.UnixNano(),
				sha256:       probedHash,
				hasHash:      true,
				blocks:       probedBlocks,
				probed:       true,
				wantEvidence: true,
			},
			firstInFlight: false,
			at:            t1,
		},
	}
	f.count.Store(2)

	f.rekeyFolder(oldIno, newIno)

	got, ok := f.of(newKey)
	if !ok {
		t.Fatal("merged entry missing at newKey")
	}
	if got.firstInFlight {
		t.Fatal("collision clobbered existing.firstInFlight=false")
	}
	if got.dest == nil || got.dest.Inode != 888 {
		t.Fatalf("collision clobbered existing.dest: %+v", got.dest)
	}
	if !got.destInfo.probed || !got.destInfo.hasHash || got.destInfo.ctimeNs != t0.UnixNano() || got.destInfo.blocks != probedBlocks {
		t.Fatalf("collision clobbered probed destInfo: %+v", got.destInfo)
	}
	if !got.at.Equal(t1) {
		t.Fatalf("collision clobbered newer timestamp: got %v want %v", got.at, t1)
	}
	// Also verify oldKey resolves to the merged entry via canonicalKeyLocked.
	gotViaOld, okOld := f.of(oldKey)
	if !okOld || gotViaOld.dest == nil || gotViaOld.dest.Inode != 888 {
		t.Fatalf("oldKey did not resolve to merged entry: ok=%v got=%+v", okOld, gotViaOld)
	}
}

// SAVE-94: late-rename first-try observations persist in the spool SQLite DB
// across an app restart within their 2-minute TTL so a retry arriving after the
// restart still recognizes a teammate's file and preserves both versions.
func TestLateRenameSurvivesAppRestart(t *testing.T) {
	for _, tc := range []struct {
		name string
		sent int
	}{
		{"the_upload_ended", fileSent},
		{"no_upload", fileHere},
	} {
		t.Run(tc.name, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", teamOld)
				a.known("x")
				free := a.newFile("x.tmp", teamMine, tc.sent)
				// Wire client sends the first RENAME RPC and gets JUKEBOX.
				c := a.dial()
				rootFH := c.dir("/x.tmp")
				if st := c.renameOnce(rootFH, "x.tmp", rootFH, "x"); st != stJukebox {
					free()
					t.Fatalf("first wire try: status=%d, want JUKEBOX (%d)", st, stJukebox)
				}
				if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 1 {
					free()
					t.Fatalf("persisted rows after JUKEBOX: n=%d err=%v, want 1", n, err)
				}
				// Teammate replaces x on the server before restart.
				a.arrive("x", teamTheirs)
				free()
				if tc.sent == fileSent {
					untilTrue(t, "x.tmp upload ends", func() bool { a.send(); return !a.spool.waitsForUpload("x.tmp") })
				}

				// Simulate an app restart mid-storm: close store/handler/spool and
				// reopen everything from the same SQLite DB and spool directory.
				a.kill()
				if tc.sent == fileHere {
					a.uploads(false)
				}
				// Fresh handler must have restored the observation from SQLite.
				if a.srv.Handler().firstTries.none() {
					t.Fatal("restarted handler did not load persisted late-rename observation")
				}
				// Retry arrives after restart via a fresh NFS client with the same
				// AUTH_UNIX principal.
				if st := a.c.renameStatus("/x.tmp", "/x"); st != stOK {
					t.Fatalf("retry after restart: status=%d\n%s", st, strings.Join(a.c.log, "\n"))
				}
				a.uploads(true)
				a.keeps(map[string][]byte{"x": teamTheirs}, teamMine)
				if !a.srv.Handler().firstTries.none() {
					t.Error("renames are still remembered after restart retry completed")
				}
				if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 0 {
					t.Errorf("persisted rows after consumed retry: n=%d err=%v, want 0", n, err)
				}
			})
		})
	}

	// Same-length, same-mtime in-place teammate overwrite across app restart:
	// persisted ctimeNs and block/file digests must still catch the overwrite.
	t.Run("same_length_same_mtime_inplace_across_restart", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.hears("x")
			a.onServer("/x.tmp", teamMine)
			a.known("x.tmp")
			orig := a.srv.Handler().shownRow("x")
			c := a.dial()
			rootFH := c.dir("/x.tmp")
			op := a.own("x.tmp")
			if st := c.renameOnce(rootFH, "x.tmp", rootFH, "x"); st != stJukebox {
				op.finish(nil)
				t.Fatalf("first wire try: status=%d, want JUKEBOX (%d)", st, stJukebox)
			}
			op.finish(nil)

			// Teammate overwrites x in place keeping exact length and mtime.
			same := patternedPayload(len(teamOld), 7)
			a.writtenInto("x", same)
			a.dated("x", orig.Mtime)
			a.hears("x")

			a.kill()
			if st := a.c.renameStatus("/x.tmp", "/x"); st != stOK {
				t.Fatalf("retry after restart: status=%d", st)
			}
			a.uploads(true)
			a.keeps(map[string][]byte{"x": same}, teamMine)
			if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 0 {
				t.Errorf("persisted rows after consumed retry: n=%d err=%v, want 0", n, err)
			}
		})
	})

	// Control: app restarts mid-storm with NO teammate edit -> clean replace, 0 conflict copies.
	t.Run("control_no_teammate_across_restart", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x", teamOld)
			a.known("x")
			a.onServer("/x.tmp", teamMine)
			a.known("x.tmp")
			c := a.dial()
			rootFH := c.dir("/x.tmp")
			op := a.own("x.tmp")
			if st := c.renameOnce(rootFH, "x.tmp", rootFH, "x"); st != stJukebox {
				op.finish(nil)
				t.Fatalf("first wire try: status=%d, want JUKEBOX (%d)", st, stJukebox)
			}
			op.finish(nil)

			a.kill()
			if st := a.c.renameStatus("/x.tmp", "/x"); st != stOK {
				t.Fatalf("retry after restart: status=%d", st)
			}
			a.uploads(true)
			a.keeps(map[string][]byte{"x": teamMine})
			if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 0 {
				t.Errorf("persisted rows after consumed retry: n=%d err=%v, want 0", n, err)
			}
		})
	})

	// Combined SAVE-94 + SAVE-95: parent folder renamed AND app restarted mid-storm.
	t.Run("folder_renamed_and_app_restarted", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.mkdirOnServer("d")
			a.onServer("/d/x", teamOld)
			a.known("d/x")
			a.onServer("/d/x.tmp", teamMine)
			a.known("d/x.tmp")
			c := a.dial()
			dirFH := c.dir("/d/x.tmp")
			op := a.own("d/x.tmp")
			if st := c.renameOnce(dirFH, "x.tmp", dirFH, "x"); st != stJukebox {
				op.finish(nil)
				t.Fatalf("first wire try: status=%d, want JUKEBOX (%d)", st, stJukebox)
			}
			op.finish(nil)

			a.arriveIn("d/x", teamTheirs)
			if !a.c.rename("/d", "/e") {
				t.Fatalf("rename /d -> /e failed: %s", strings.Join(a.c.log, "\n"))
			}
			a.kill()
			if st := a.c.renameStatus("/e/x.tmp", "/e/x"); st != stOK {
				t.Fatalf("retry after folder rename + restart: status=%d", st)
			}
			a.uploads(true)
			a.keepsIn("e", map[string][]byte{"x": teamTheirs}, teamMine)
			if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 0 {
				t.Errorf("persisted rows after consumed retry: n=%d err=%v, want 0", n, err)
			}
		})
	})
}

// SAVE-94: expired observations are pruned after the 2-minute TTL on startup
// and on explicit prune, and corrupted SQLite payload rows are dropped safely
// without affecting valid observations or panicking.
func TestLateRenamePersistedExpiryAndCorruptRows(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.asks()
		a.onServer("/x", teamOld)
		a.known("x")
		a.onServer("/x.tmp", teamMine)
		a.known("x.tmp")

		now := time.Now()
		h := a.srv.Handler()
		h.firstTries.now = func() time.Time { return now }

		op := a.own("x.tmp")
		if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
			op.finish(nil)
			t.Fatalf("first try: %v, want try later", err)
		}
		op.finish(nil)
		if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 1 {
			t.Fatalf("expected 1 persisted row, got n=%d err=%v", n, err)
		}

		// Inject two corrupted payload rows alongside the valid row: bad JSON
		// and unsupported payload version.
		badRows := []metadata.LateRenameRow{
			{
				Key:          metadata.LateRenameKey{Principal: "0:", FromParentIno: 1, FromName: "bad1.tmp", ToParentIno: 1, ToName: "bad1"},
				ObservedAtNs: now.UnixNano(),
				ExpiresAtNs:  now.Add(firstTryKept).UnixNano(),
				Payload:      []byte("{truncated"),
			},
			{
				Key:          metadata.LateRenameKey{Principal: "0:", FromParentIno: 1, FromName: "bad2.tmp", ToParentIno: 1, ToName: "bad2"},
				ObservedAtNs: now.UnixNano(),
				ExpiresAtNs:  now.Add(firstTryKept).UnixNano(),
				Payload:      []byte(`{"v":99}`),
			},
		}
		if err := a.spool.Meta().SyncLateRenames(badRows, nil, 0); err != nil {
			t.Fatalf("inject corrupt rows: %v", err)
		}

		// Clear RAM and reload within TTL: corrupt rows must be deleted cleanly
		// while the valid row is restored.
		h.firstTries.mu.Lock()
		h.firstTries.all = nil
		h.firstTries.count.Store(0)
		h.firstTries.mu.Unlock()
		h.firstTries.persistMu.Lock()
		h.firstTries.inDB = nil
		h.firstTries.persistMu.Unlock()

		h.loadFirstTries(a.spool)
		if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 1 {
			t.Fatalf("corrupt rows not cleaned on load: n=%d err=%v, want 1", n, err)
		}
		key := a.fs().lateRenameKey("x.tmp", "x")
		if _, ok := h.firstTries.of(key); !ok {
			t.Fatal("valid row lost when loading alongside corrupt rows")
		}

		// Advance past 2-minute TTL and verify expiry pruning clears both RAM and DB.
		now = now.Add(firstTryKept + time.Second)
		if _, ok := h.firstTries.of(key); ok {
			t.Fatal("expired entry still returned by of()")
		}
		pruned, err := h.pruneExpiredFirstTries()
		if err != nil || pruned != 1 {
			t.Fatalf("pruneExpiredFirstTries: pruned=%d err=%v, want 1", pruned, err)
		}
		if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 0 {
			t.Fatalf("CountLateRenames after TTL prune: n=%d err=%v, want 0", n, err)
		}
		if !h.firstTries.none() {
			t.Fatal("RAM still holds entries after TTL prune")
		}
	})
}

// SAVE-94: concurrent persistence updates/deletes/prunes stay race-free and
// never resurrect deleted entries, and DB write errors fail safely without
// panicking or leaking locks.
func TestLateRenamePersistConcurrentAndErrorSafe(t *testing.T) {
	a := startOfflineApp(t)
	h := a.srv.Handler()
	a.mkdirOnServer("d")
	dirIno := a.store.LookupByPath("d").Inode

	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			k := lateRenameKey{
				from: lateRenameEnd{parentIno: dirIno, name: fmt.Sprintf("f%d.tmp", id)},
				to:   lateRenameEnd{parentIno: dirIno, name: fmt.Sprintf("f%d", id)},
			}
			row := metadata.MakeEntry(fmt.Sprintf("d/f%d", id), false, 128, time.Now(), uint64(500+id))
			for j := range 25 {
				h.firstTries.put(k, firstTry{dest: row, firstInFlight: true}, 0, true)
				_, needSync := h.firstTries.answeredTrack(k, errFUSETimeout)
				if needSync {
					h.syncLateRenames(false, k)
				}
				if h.firstTries.latchTheirs(k, false, uint64(j+1)) {
					h.syncLateRenames(false, k)
				}
				if j%5 == 0 {
					_, _ = h.pruneExpiredFirstTries()
				}
				_, needDel := h.firstTries.answeredTrack(k, nil)
				if needDel {
					h.syncLateRenames(false, k)
				}
			}
		}(i)
	}
	wg.Wait()

	if !h.firstTries.none() {
		t.Fatalf("RAM not empty after concurrent persist/delete cycles")
	}
	if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 0 {
		t.Fatalf("SQLite not empty after concurrent persist/delete cycles: n=%d err=%v", n, err)
	}

	// Force SQLite error by closing the underlying DB: sync/load/prune must fail
	// safely without panicking or leaking any locks.
	k := lateRenameKey{
		from: lateRenameEnd{parentIno: 1, name: "err.tmp"},
		to:   lateRenameEnd{parentIno: 1, name: "err"},
	}
	h.firstTries.put(k, firstTry{firstInFlight: true}, 0, true)
	_, _ = h.firstTries.answeredTrack(k, errFUSETimeout)

	// Open a separate closed store/spool so cleanup of `a` stays clean.
	closedStore, err := metadata.Open(filepath.Join(t.TempDir(), "closed.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := metadata.InitSpoolSchema(closedStore.DB()); err != nil {
		t.Fatal(err)
	}
	closedMeta := metadata.NewSpoolStore(closedStore.DB())
	closedSpool, err := NewSpoolStore(filepath.Join(t.TempDir(), "closed-spool"), 1<<20, closedMeta)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closedSpool.Stop)
	if err := closedStore.Close(); err != nil {
		t.Fatal(err)
	}

	prevSpool := h.spool.Swap(closedSpool)
	defer h.spool.Store(prevSpool)

	// None of these may panic or deadlock when DB is closed.
	h.syncLateRenames(true, k)
	h.loadFirstTries(closedSpool)
	if _, err := h.pruneExpiredFirstTries(); err == nil {
		t.Fatal("expected error from pruneExpiredFirstTries on closed DB")
	}
	// Verify locks were not leaked: normal RAM operations still succeed.
	if _, ok := h.firstTries.of(k); !ok {
		t.Fatal("RAM entry lost after DB write error")
	}
	h.firstTries.answered(k, nil)
	if !h.firstTries.none() {
		t.Fatal("failed to clear RAM entry after DB write error")
	}
}

// SAVE-94 Finding 4 regression: concurrent expiry pruning (both production
// syncLateRenames periodic/forced prune and pruneExpiredFirstTries) must never
// wipe f.inDB entries for unexpired keys concurrently consumed/rekeyed in RAM,
// which would skip SQLite DELETE and resurrect consumed renames across restart.
func TestLateRenameConcurrentPruneNeverOrphansConsumedRows(t *testing.T) {
	for _, mode := range []string{"syncLateRenames_prune", "pruneExpiredFirstTries"} {
		t.Run(mode, func(t *testing.T) {
			a := startOfflineApp(t)
			h := a.srv.Handler()
			a.mkdirOnServer("d")
			dirIno := a.store.LookupByPath("d").Inode

			const workers = 4
			const iters = 40
			otherKey := lateRenameKey{
				from: lateRenameEnd{parentIno: dirIno, name: "other.tmp"},
				to:   lateRenameEnd{parentIno: dirIno, name: "other"},
			}
			stopPruner := make(chan struct{})
			var prunerWG sync.WaitGroup
			prunerWG.Add(1)
			go func() {
				defer prunerWG.Done()
				for {
					select {
					case <-stopPruner:
						return
					default:
						if mode == "syncLateRenames_prune" {
							h.syncLateRenames(true, otherKey)
						} else {
							_, _ = h.pruneExpiredFirstTries()
						}
					}
				}
			}()

			var wg sync.WaitGroup
			for w := range workers {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					for i := range iters {
						k := lateRenameKey{
							from: lateRenameEnd{parentIno: dirIno, name: fmt.Sprintf("w%d_%d.tmp", id, i)},
							to:   lateRenameEnd{parentIno: dirIno, name: fmt.Sprintf("w%d_%d", id, i)},
						}
						row := metadata.MakeEntry(fmt.Sprintf("d/w%d_%d", id, i), false, 64, time.Now(), uint64(1000+id*iters+i))
						h.firstTries.put(k, firstTry{dest: row, firstInFlight: true}, 0, true)
						if _, needSync := h.firstTries.answeredTrack(k, errFUSETimeout); needSync {
							h.syncLateRenames(false, k)
						}
						if _, needDel := h.firstTries.answeredTrack(k, nil); needDel {
							h.syncLateRenames(false, k)
						}
					}
				}(w)
			}
			wg.Wait()
			close(stopPruner)
			prunerWG.Wait()

			if !h.firstTries.none() {
				t.Fatal("RAM not empty after all renames consumed")
			}
			if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 0 {
				t.Fatalf("orphaned %d consumed row(s) in SQLite after concurrent %s (err=%v)", n, mode, err)
			}
			// Simulate restart reload: zero consumed rows may be resurrected.
			h.loadFirstTries(a.spool)
			if !h.firstTries.none() {
				t.Fatalf("consumed row(s) resurrected after reload following concurrent %s", mode)
			}
		})
	}
}

// SAVE-94 Finding 5 regression: a backward wall-clock jump across restart must
// clamp BOTH RAM was.at AND persisted SQLite expires_at_ns so expiry pruning
// deletes the row after firstTryKept (2m) and a second restart does not reload
// the stale observation.
func TestLateRenameBackwardClockJumpClampsPersistedExpiry(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.asks()
		a.onServer("/x", teamOld)
		a.known("x")
		a.onServer("/x.tmp", teamMine)
		a.known("x.tmp")

		now := time.Now()
		h := a.srv.Handler()
		h.firstTries.now = func() time.Time { return now }

		op := a.own("x.tmp")
		if err := a.fs().Rename("x.tmp", "x"); !errors.Is(err, errFUSETimeout) {
			op.finish(nil)
			t.Fatalf("first try: %v, want try later", err)
		}
		op.finish(nil)
		if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 1 {
			t.Fatalf("expected 1 persisted row, got n=%d err=%v", n, err)
		}

		// Simulate a 10-minute backward wall-clock jump at restart 1.
		now = now.Add(-10 * time.Minute)
		h.firstTries.mu.Lock()
		h.firstTries.all = nil
		h.firstTries.count.Store(0)
		h.firstTries.mu.Unlock()
		h.firstTries.persistMu.Lock()
		h.firstTries.inDB = nil
		h.firstTries.persistMu.Unlock()

		h.loadFirstTries(a.spool)
		key := a.fs().lateRenameKey("x.tmp", "x")
		if _, ok := h.firstTries.of(key); !ok {
			t.Fatal("clamped row missing immediately after restart 1")
		}

		// Advance 3 minutes (> 2m TTL): SQLite expires_at_ns must have been
		// clamped at restart 1 so prune deletes it and restart 2 loads 0 rows.
		now = now.Add(firstTryKept + time.Minute)
		pruned, err := h.pruneExpiredFirstTries()
		if err != nil || pruned != 1 {
			t.Fatalf("after backward clock jump + 3m, pruneExpiredFirstTries: pruned=%d err=%v, want 1", pruned, err)
		}
		if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 0 {
			t.Fatalf("SQLite still holds %d row(s) after clamped TTL elapsed (err=%v)", n, err)
		}

		// Simulate restart 2: stale row must not reload.
		h.firstTries.mu.Lock()
		h.firstTries.all = nil
		h.firstTries.count.Store(0)
		h.firstTries.mu.Unlock()
		h.firstTries.persistMu.Lock()
		h.firstTries.inDB = nil
		h.firstTries.persistMu.Unlock()
		h.loadFirstTries(a.spool)
		if !h.firstTries.none() {
			t.Fatal("stale row reloaded on second restart after clamped TTL elapsed")
		}
	})
}

// SAVE-94 + SAVE-95 Finding 1 regression: when a pending folder materializes
// during a JUKEBOX first try, the rekeyed observation is persisted to SQLite
// under the real server inode and survives an app restart.
func TestLateRenameMaterializedDuringJukeboxPersistsAcrossRestart(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		h := a.srv.Handler()
		a.offline()
		synIno := h.nextSyntheticInode()
		if err := a.spool.addPendingDir("p", synIno); err != nil {
			t.Fatalf("addPendingDir: %v", err)
		}
		dirEntry := metadata.MakeEntry("p", true, 0, time.Now(), synIno)
		dirEntry.Mode = os.ModeDir | 0o755
		dirEntry.LocalOnly = true
		if err := a.store.Insert(dirEntry); err != nil {
			t.Fatalf("insert pending dir: %v", err)
		}
		if !a.c.save("/p/x.tmp", teamMine) {
			t.Fatalf("save /p/x.tmp: %s", strings.Join(a.c.log, "\n"))
		}
		a.uploads(false)
		a.online()

		jfs := a.fs()
		err := jfs.tries("p/x.tmp", "p/x", func() error {
			a.uploads(true)
			op := a.own("p/x.tmp")
			defer op.finish(nil)
			a.drainer.materializePendingDirs()
			untilTrue(t, "p materialized inside try", func() bool {
				e := a.store.LookupByPath("p")
				return e != nil && e.IsDir && !e.LocalOnly && !syntheticInode(e.Inode)
			})
			return errFUSETimeout
		})
		if !errors.Is(err, errFUSETimeout) {
			t.Fatalf("first try: %v, want errFUSETimeout", err)
		}
		if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 1 {
			t.Fatalf("rekeyed JUKEBOX observation not persisted to SQLite: n=%d err=%v", n, err)
		}
		a.arriveIn("p/x", teamTheirs)
		untilTrue(t, "p/x.tmp uploaded", func() bool { a.send(); return !a.spool.waitsForUpload("p/x.tmp") })

		// Restart app and retry: persisted rekeyed observation must protect p/x.
		a.kill()
		if err := a.asksAgain(func() error { return a.fs().Rename("p/x.tmp", "p/x") }); err != nil {
			t.Fatalf("retry after restart: %v", err)
		}
		a.keepsIn("p", map[string][]byte{"x": teamTheirs}, teamMine)
		if n, err := a.spool.Meta().CountLateRenames(); err != nil || n != 0 {
			t.Errorf("persisted rows after consumed retry: n=%d err=%v, want 0", n, err)
		}
	})
}
