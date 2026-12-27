package nfs

import (
	"bytes"
	"context"
	"errors"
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

	"github.com/go-git/go-billy/v5"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// any reports that an upload writes into a file of the server now.
func (w *fileWriters) any() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.inode) != 0
}

// writeAt sends body as WRITEs of at most 256 KiB from off on, and reports the longest
// one and how many of them were told to come again.
func (c *macClient) writeAt(fh []byte, off int, body []byte) (longest time.Duration, later int, ok bool) {
	c.log = nil
	for at := 0; at < len(body); at += 256 << 10 {
		start := time.Now()
		st, _ := c.call("WRITE", writeCallAt(fh, uint64(off+at), body[at:min(at+256<<10, len(body))]))
		longest = max(longest, time.Since(start))
		if st != stOK {
			return longest, c.later(), false
		}
	}
	return longest, c.later(), true
}

func (c *macClient) later() (n int) {
	for _, line := range c.log {
		if strings.Contains(line, fmt.Sprintf("-> %d ", stJukebox)) {
			n++
		}
	}
	return n
}

// atStep runs do once, at the first time that an upload of name comes to step. In the
// steps that own the name do cannot end before the step does, so nobody waits for it.
func (a *offlineApp) atStep(name, step string, do func()) (came *atomic.Bool, done chan struct{}) {
	came, done = &atomic.Bool{}, make(chan struct{})
	var once sync.Once
	at := func(now string, row *metadata.SpoolRow) {
		if now != step || row.NFSPath != name {
			return
		}
		once.Do(func() {
			came.Store(true)
			go func() { defer close(done); do() }()
			wait := stepWait
			if step == "naming" || step == "opening" || step == "ending" {
				wait = 150 * time.Millisecond
			}
			select {
			case <-done:
			case <-time.After(wait):
			}
		})
	}
	stepNow.Store(&at)
	a.t.Cleanup(func() { none := func(string, *metadata.SpoolRow) {}; stepNow.Store(&none) })
	now := func(step string, row *metadata.SpoolRow) { (*stepNow.Load())(step, row) }
	if testUploadStep == nil { // else an upload may read them now
		testUploadStep = now
		drainPreInstallHook = func(row *metadata.SpoolRow) { now("naming", row) }
		drainPreOpenHook = func(row *metadata.SpoolRow) { now("opening", row) }
		testEndHashed = func(e *SpoolEntry) { now("checksum", &metadata.SpoolRow{NFSPath: e.NFSPath()}) }
	}
	if a.drainer != stepped {
		stepped = a.drainer
		commit := a.drainer.onDrainCommit
		a.drainer.onDrainCommit = func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
			now("ending", &metadata.SpoolRow{NFSPath: item.NFSPath})
			return commit(item)
		}
	}
	return came, done
}

// stepNow is what atStep waits for, and stepped the drainer that it watches.
var (
	stepNow  atomic.Pointer[func(step string, row *metadata.SpoolRow)]
	stepped  *Drainer
	stepWait = 10 * time.Second // how long a step waits for what comes in it
)

// noUploadSteps takes the hooks away after the app has stopped, so call it before the app
// starts.
func noUploadSteps(t *testing.T) {
	t.Helper()
	t.Cleanup(func() { testUploadStep, drainPreInstallHook, drainPreOpenHook, testEndHashed = nil, nil, nil, nil })
}

var uploadSteps = []string{"checksum", "begin", "opening", "send", "sent", "dated", "naming", "named", "ending"}

// A copy pauses, and its upload begins. Then the program goes on. Whatever the upload
// does at that moment, the WRITE does not wait for its end, the server gets the whole
// file, and a teammate sees nothing but whole versions: no file, the old one, the first
// part when it had its name already, and the whole one.
func TestAWriteBetweenTheStepsOfItsUpload(t *testing.T) {
	eachStepOfAnUpload(t, 700<<10, "new/append", "new/rewrite", "over/append", "over/rewrite", "renamed/append", "renamed/rewrite")
}

// The same in the lane for large files: each kind of save and each change once, for the
// package's tests take long.
func TestAWriteBetweenTheStepsOfALargeUpload(t *testing.T) {
	eachStepOfAnUpload(t, 3<<20, "new/append", "over/rewrite", "renamed/append")
}

func eachStepOfAnUpload(t *testing.T, size int, saves ...string) {
	for _, save := range saves {
		kind, change, _ := strings.Cut(save, "/")
		for _, step := range uploadSteps {
			t.Run(save+"/"+step, func(t *testing.T) {
				noUploadSteps(t)
				eachEngine(t, func(t *testing.T, a *offlineApp) { writeBetweenSteps(t, a, size, kind, change, step) })
			})
		}
	}
}

func writeBetweenSteps(t *testing.T, a *offlineApp, size int, kind, change, step string) {
	const name = "clip.mov"
	first, rest, old := patternedPayload(size, 1), patternedPayload(400<<10, 2), patternedPayload(200<<10, 3)
	whole, off := append(slices.Clone(first), rest...), size
	if change == "rewrite" { // the beginning changes too, as at the end of an export
		whole = append(slices.Clone(rest), first[len(rest):]...)
		off = 0
	}
	seen := [][]byte{whole, first}
	if kind != "new" {
		a.onServer("/"+name, old)
		seen = append(seen, old)
	}
	var fh []byte
	a.quick("the first part", func() bool {
		switch kind {
		case "renamed":
			if !a.c.save("/"+name+".tmp", first) || !a.c.rename("/"+name+".tmp", "/"+name) {
				return false
			}
		default:
			if !a.c.save("/"+name, first) {
				return false
			}
		}
		_, fh = a.c.lookup("/" + name)
		return fh != nil
	})
	if step == "checksum" { // it is made only for a save that was not written in order
		a.quick("a byte again", func() bool { _, _, ok := a.c.writeAt(fh, 0, first[:4096]); return ok && a.c.commit(fh) == stOK })
	}

	stop, looked := make(chan struct{}), make(chan struct{})
	var bad []string
	go func() { // the looks of a teammate
		defer close(looked)
		for {
			names, read := a.server()
			for _, n := range names {
				if n != name && !drainStageName.MatchString(n) {
					bad = append(bad, "the name "+n)
				}
			}
			if got := read(name); slices.Contains(names, name) && got != nil && !slices.ContainsFunc(seen, func(v []byte) bool { return bytes.Equal(v, got) }) {
				bad = append(bad, fmt.Sprintf("a file of %d bytes", len(got)))
			}
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()

	var longest time.Duration
	var later int
	var ok bool
	c := a.dial()
	came, done := a.atStep(name, step, func() { longest, later, ok = c.writeAt(fh, off, rest); ok = ok && c.commit(fh) == stOK })
	a.send()
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		select {
		case <-done:
		default:
			if a.waiting() == 0 && !came.Load() {
				close(stop)
				<-looked
				t.Skip("this upload has no such step")
			}
			if time.Now().Before(end) {
				continue
			}
			t.Fatalf("the upload never came to %q; %s", step, a.rows())
		}
		break
	}
	if !ok || later != 0 || longest > time.Second {
		t.Errorf("the WRITEs: ok %v, %d times \"try later\", the longest %v\n%s", ok, later, longest, strings.Join(c.log, "\n"))
	}
	a.ends(map[string][]byte{name: whole})
	close(stop)
	<-looked
	// After the end of the upload the WRITEs change the server's file itself, as they do for
	// any file that has been there for longer.
	if len(bad) > 0 && step != "ending" {
		slices.Sort(bad)
		t.Errorf("a teammate saw %q", slices.Compact(bad))
	}
	if _, got, err := a.c.read("/" + name); err != nil || !bytes.Equal(got, whole) {
		t.Errorf("this Mac shows %d bytes, %v", len(got), err)
	}
	if failed := a.failedRows(); failed != "" {
		t.Error("failed saves: " + failed)
	}
	if n := a.drainer.metrics.Quarantined.Load(); n != 0 {
		t.Errorf("%d files count as damaged", n)
	}
	a.noneKept()
}

func (a *offlineApp) failedRows() (out string) {
	rows, err := a.spool.Meta().ListAll()
	if err != nil {
		a.t.Fatal(err)
	}
	for _, r := range rows {
		if r.DrainState == metadata.DrainFailed {
			out += fmt.Sprintf("%s: %s; ", r.NFSPath, r.LastError)
		}
	}
	return out
}

// macOS sends up to 128 WRITEs of a file at once. When a copy goes on after its pause, one
// of them stops the upload and the others wait for that one, whatever step the upload is
// in. None is told to come later: macOS waits 4 s then.
func TestManyWritesStopOneUpload(t *testing.T) {
	const name, many, each = "clip.mov", 64, 64 << 10
	first, rest := patternedPayload(3<<20, 1), patternedPayload(many*each, 2)
	for _, step := range []string{"checksum", "begin", "opening", "send", "naming", "named"} {
		t.Run(step, func(t *testing.T) {
			noUploadSteps(t)
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				var fh []byte
				a.quick("the first part", func() bool {
					ok := a.c.save("/"+name, first)
					_, fh = a.c.lookup("/" + name)
					return ok && fh != nil
				})
				if step == "checksum" {
					a.quick("a byte again", func() bool { _, _, ok := a.c.writeAt(fh, 0, first[:4096]); return ok && a.c.commit(fh) == stOK })
				}
				clients := make([]*macClient, 16)
				for i := range clients {
					clients[i] = a.dial()
				}
				var bad atomic.Int32
				_, done := a.atStep(name, step, func() {
					var all sync.WaitGroup
					for i := range many {
						all.Add(1)
						go func() {
							defer all.Done()
							c := clients[i%len(clients)]
							start := time.Now()
							r, err := c.v.Call(writeCallAt(fh, uint64(len(first)+i*each), rest[i*each:(i+1)*each]))
							if err != nil {
								bad.Add(1)
								return
							}
							if st, err := xdr.ReadUint32(r); err != nil || st != stOK || time.Since(start) > 2*time.Second {
								t.Errorf("WRITE %d: status %d after %v, %v", i, st, time.Since(start), err)
							}
						}()
					}
					all.Wait()
				})
				a.send()
				select {
				case <-done:
				case <-time.After(20 * time.Second):
					t.Fatalf("the WRITEs did not end; %s", a.rows())
				}
				if a.c.commit(fh) != stOK || bad.Load() != 0 {
					t.Errorf("%d WRITEs without an answer", bad.Load())
				}
				a.ends(map[string][]byte{name: append(slices.Clone(first), rest...)})
				a.noneKept()
			})
		})
	}
}

// Files that are written in place: one with a second name keeps its number, and all names
// get the bytes. The stopped upload has left a part of an older version in it. The next
// one writes over that, and over nothing that a teammate has changed since.
func TestAWriteStopsAnUploadInPlace(t *testing.T) {
	const name = "clip.mov"
	first, rest, old := patternedPayload(3<<20, 1), patternedPayload(300<<10, 2), patternedPayload(2<<20, 3)
	whole := append(slices.Clone(rest), first[len(rest):]...)
	for _, step := range []string{"begin", "opening", "send", "sent", "dated"} {
		for _, teammate := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/teammate %v", step, teammate), func(t *testing.T) {
				noUploadSteps(t)
				a := startOfflineApp(t)
				a.onServer("/"+name, old)
				a.twoNames(name)
				a.offline() // or this file would be changed on the server directly
				a.saveOver(name, first)
				_, fh := a.c.lookup("/" + name)
				a.link(true)
				pin.SetOffline(false)
				var ok bool
				_, done := a.atStep(name, step, func() { _, _, ok = a.dial().writeAt(fh, 0, rest) })
				a.spool.sweepOnce(0)
				a.drainer.wakeNonBlocking()
				select {
				case <-done:
				case <-time.After(20 * time.Second):
					t.Fatalf("the upload never came to %q", step)
				}
				untilTrue(t, "the stopped upload has ended", func() bool { return !a.drainer.writers.any() })
				if !ok {
					t.Error("the WRITEs failed")
				}
				theirs := patternedPayload(1<<20, 7)
				if teammate {
					time.Sleep(20 * time.Millisecond) // the change time moves in steps of some ms
					if err := os.WriteFile(filepath.Join(a.nas, name), theirs, 0o644); err != nil {
						t.Fatal(err)
					}
					a.send()
					untilTrue(t, "a conflict copy", func() bool { c, _ := filepath.Glob(filepath.Join(a.nas, "clip (conflict*")); return len(c) == 1 })
					if got := a.volume(name); !bytes.Equal(got, theirs) {
						t.Errorf("the teammate's file has %d bytes, want %d", len(got), len(theirs))
					}
					return
				}
				a.ends(map[string][]byte{name: whole})
				if got, _ := os.ReadFile(filepath.Join(a.dir, "second-"+name)); !bytes.Equal(got, whole) {
					t.Errorf("the second name has %d bytes, want %d", len(got), len(whole))
				}
			})
		}
	}
}

// The first part of a copy is on the server with its name. A teammate changes it before the
// copy goes on, or while the whole file is on its way. Both stay.
func TestATeammatesChangeOfTheFirstPart(t *testing.T) {
	const name = "clip.mov"
	first, rest, theirs := patternedPayload(3<<20, 1), patternedPayload(300<<10, 2), patternedPayload(1<<20, 7)
	whole := append(slices.Clone(first), rest...)
	for _, when := range []string{"before the copy goes on", "during the next upload"} {
		t.Run(when, func(t *testing.T) {
			noUploadSteps(t)
			a := startOfflineApp(t)
			a.quick("the first part", func() bool { return a.c.save("/"+name, first) })
			_, fh := a.c.lookup("/" + name)
			change := func() {
				time.Sleep(20 * time.Millisecond)
				if err := os.WriteFile(filepath.Join(a.nas, name), theirs, 0o644); err != nil {
					t.Error(err)
				}
			}
			var ok bool
			c := a.dial()
			_, done := a.atStep(name, "named", func() {
				if when == "before the copy goes on" {
					change()
				}
				_, _, ok = c.writeAt(fh, len(first), rest)
			})
			a.spool.sweepOnce(0)
			a.drainer.wakeNonBlocking()
			<-done
			if !ok {
				t.Error("the WRITEs failed")
			}
			if when == "during the next upload" {
				_, done = a.atStep(name, "dated", change)
				a.send()
				<-done
			}
			a.send()
			copies := func() (c []string) {
				c, _ = filepath.Glob(filepath.Join(a.nas, "clip (conflict*"))
				return c
			}
			untilTrue(t, "a conflict copy", func() bool { return len(copies()) == 1 && a.waiting() == 0 })
			if got := a.volume(name); !bytes.Equal(got, theirs) {
				t.Errorf("the teammate's file has %d bytes, want %d", len(got), len(theirs))
			}
			if got, _ := os.ReadFile(copies()[0]); !bytes.Equal(got, whole) {
				t.Errorf("the save beside it has %d bytes, want %d", len(got), len(whole))
			}
		})
	}
}

// renameWithoutAnAnswer cuts the link after the next upload has given name to its file:
// the server has done it, and the answer is lost.
func (a *offlineApp) renameWithoutAnAnswer(name string) (lost chan struct{}) {
	lost = make(chan struct{})
	fresh, replace := drainRenameNoReplace, drainRenameReplace
	a.t.Cleanup(func() { drainRenameNoReplace, drainRenameReplace = fresh, replace })
	var once sync.Once
	lose := func(rename func(string, string) error) func(string, string) error {
		return func(from, to string) error {
			err := rename(from, to)
			if filepath.Base(to) == name {
				once.Do(func() {
					a.offline()
					err = syscall.EIO
					close(lost)
				})
			}
			return err
		}
	}
	drainRenameNoReplace, drainRenameReplace = lose(fresh), lose(replace)
	return lost
}

// The rename that gives the upload its name lands, and its answer is lost with the link.
// The program goes on, offline. Its file is then this save's own older version, and no
// teammate's.
func TestAWriteAfterARenameWithoutAnAnswer(t *testing.T) {
	const name = "clip.mov"
	first, rest, old := patternedPayload(3<<20, 1), patternedPayload(300<<10, 2), patternedPayload(2<<20, 3)
	for _, over := range []bool{false, true} {
		t.Run(fmt.Sprintf("over %v", over), func(t *testing.T) {
			noUploadSteps(t)
			a := startSentApp(t, startOfflineApp)
			if over {
				a.onServer("/"+name, old)
			}
			lost := a.renameWithoutAnAnswer(name)
			if over {
				a.saveOver(name, first)
			} else {
				a.quick("the first part", func() bool { return a.c.save("/"+name, first) })
			}
			_, fh := a.c.lookup("/" + name)
			a.spool.sweepOnce(0)
			a.drainer.wakeNonBlocking()
			<-lost
			_, later, ok := a.c.writeAt(fh, len(first), rest)
			if !ok || later != 0 {
				t.Errorf("the WRITEs offline: ok %v, %d times \"try later\"", ok, later)
			}
			a.online()
			a.ends(map[string][]byte{name: append(slices.Clone(first), rest...)})
			a.noneKept()
		})
	}
}

// The same, and the upload has begun again when the WRITE comes. The file at the name is
// this save's own older version: the whole save replaces it, and is no conflict.
func TestAWriteStopsTheUploadAfterARenameWithoutAnAnswer(t *testing.T) {
	const name = "clip.mov"
	first, rest, old := patternedPayload(3<<20, 1), patternedPayload(300<<10, 2), patternedPayload(2<<20, 3)
	noUploadSteps(t)
	a := startSentApp(t, startOfflineApp)
	a.onServer("/"+name, old)
	lost := a.renameWithoutAnAnswer(name)
	a.saveOver(name, first)
	_, fh := a.c.lookup("/" + name)
	a.spool.sweepOnce(0)
	a.drainer.wakeNonBlocking()
	<-lost
	c := a.dial()
	var ok bool
	_, wrote := a.atStep(name, "begin", func() { _, _, ok = c.writeAt(fh, len(first), rest) })
	a.online()
	a.untilStep(wrote)
	if !ok {
		t.Errorf("the WRITEs failed\n%s", strings.Join(c.log, "\n"))
	}
	a.ends(map[string][]byte{name: append(slices.Clone(first), rest...)})
	a.noneKept()
}

// A copy that became a conflict copy goes on during that upload. The next save of the
// program, which has not read the other version, takes the place of the copy: there is
// one, not two.
func TestASaveAfterAConflictCopyWasTakenBack(t *testing.T) {
	const name = "clip.mov"
	first, rest := patternedPayload(3<<20, 1), patternedPayload(400<<10, 2)
	theirs, again := patternedPayload(1<<20, 7), patternedPayload(2<<20, 9)
	noUploadSteps(t)
	a := startOfflineApp(t)
	var fh []byte
	a.quick("the first part", func() bool {
		ok := a.c.save("/"+name, first)
		_, fh = a.c.lookup("/" + name)
		return ok && fh != nil
	})
	a.atStep(name, "no such step", func() {}) // sets the hooks
	c := a.dial()
	var teammate, goesOn sync.Once
	var ok bool
	wrote := make(chan struct{})
	at := func(step string, row *metadata.SpoolRow) {
		if step == "sent" && row.NFSPath == name {
			teammate.Do(func() { a.teammate(name, theirs) })
		}
		if step == "begin" && strings.Contains(row.NFSPath, " (conflict ") {
			goesOn.Do(func() {
				defer close(wrote)
				_, _, ok = c.writeAt(fh, len(first), rest)
			})
		}
	}
	stepNow.Store(&at)
	a.untilStep(wrote)
	if !ok {
		t.Errorf("the WRITEs failed\n%s", strings.Join(c.log, "\n"))
	}
	a.beside(name, theirs, append(slices.Clone(first), rest...))
	if !a.c.save("/"+name, again) {
		t.Fatalf("the next save failed\n%s", strings.Join(a.c.log, "\n"))
	}
	a.beside(name, theirs, again)
}

// untilStep sends until the work that waits for a step of an upload is done.
func (a *offlineApp) untilStep(done chan struct{}) {
	a.t.Helper()
	untilTrue(a.t, "the upload comes to the step", func() bool {
		a.send()
		select {
		case <-done:
			return true
		default:
			return false
		}
	})
}

// Each wrong guess makes the next one wait longer, and a WRITE takes the word of the
// COMMIT before it back.
func TestHowLongASaveHasToBeQuiet(t *testing.T) {
	const all = 30 * time.Second
	for wrong, want := range []time.Duration{5, 10, 20, 30, 30, 30} {
		if got := quietTime(smallSpoolFinalizeIdle, all, wrong); got != want*time.Second {
			t.Errorf("after %d wrong guesses: %v, want %v s", wrong, got, int(want))
		}
	}
	if got := quietTime(smallSpoolFinalizeIdle, time.Second, 0); got != time.Second {
		t.Errorf("with a shorter time for all: %v", got)
	}

	s := newTestSpoolStore(t, 0)
	e, err := s.OpenWrite("/copy.mov")
	if err != nil {
		t.Fatal(err)
	}
	// A large save without a sign of its end does two things (front_early.go): after this
	// silence its bytes go up, and only after 45 s it ends.
	quiet := func(d time.Duration) (up, ended bool) {
		e.lastWrite.Store(time.Now().Add(-d))
		e.mu.Lock()
		defer e.mu.Unlock()
		return e.goesAheadLocked(all), e.idleLocked(all)
	}
	big := make([]byte, 1<<20)
	for off := int64(0); off <= smallSpoolFinalizeBytes; off += int64(len(big)) {
		if _, err := e.WriteAt(big, off); err != nil {
			t.Fatal(err)
		}
	}
	e.ReleaseHandle()
	e.MarkCommitted()
	if up, ended := quiet(6 * time.Second); !up || ended {
		t.Errorf("6 s after a COMMIT: its bytes go up %v, it has ended %v", up, ended)
	}
	if _, ended := quiet(44 * time.Second); ended {
		t.Error("a large save without a sign of its end ended after 44 s")
	}
	if _, ended := quiet(46 * time.Second); !ended {
		t.Error("46 s after its last WRITE the save has not ended")
	}
	if _, err := e.WriteAt([]byte("more"), 0); err != nil {
		t.Fatal(err)
	}
	if up, _ := quiet(6 * time.Second); up {
		t.Error("the COMMIT before the last WRITE counted as the end of the save")
	}
	e.MarkCommitted()
	e.wrongEnds = 1
	if six, _ := quiet(6 * time.Second); six {
		t.Error("after a wrong guess the save has to be quiet for 10 s, and its bytes went up after 6 s")
	}
	if eleven, _ := quiet(11 * time.Second); !eleven {
		t.Error("after a wrong guess the bytes of the save did not go up after 11 s")
	}

	// A small one ends after that silence, as before.
	small, err := s.OpenWrite("/small.mov")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := small.WriteAt(big, 0); err != nil {
		t.Fatal(err)
	}
	small.ReleaseHandle()
	small.MarkCommitted()
	ended := func(d time.Duration) bool {
		small.lastWrite.Store(time.Now().Add(-d))
		small.mu.Lock()
		defer small.mu.Unlock()
		return small.idleLocked(all)
	}
	if four, six := ended(4*time.Second), ended(6*time.Second); four || !six {
		t.Errorf("a small save: ended after 4 s %v, after 6 s %v", four, six)
	}
	small.wrongEnds = 1
	if six, eleven := ended(6*time.Second), ended(11*time.Second); six || !eleven {
		t.Errorf("a small save after a wrong guess: ended after 6 s %v, after 11 s %v", six, eleven)
	}
}

// A program that empties a file and has written much less than there was before probably
// pauses. A date that it sets, or an ordinary unmount, says that it is done.
func TestAMuchShorterSaveOverAFileWaitsLonger(t *testing.T) {
	const all, short = 30 * time.Second, 5 * time.Second
	whole := func(n int64) metadata.SpoolBase {
		return metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: 7, Len: n, Keep: true}
	}
	commit := func(e *SpoolEntry) { e.MarkCommitted() }
	for name, tc := range map[string]struct {
		base  metadata.SpoolBase
		wrote int64
		then  func(*SpoolEntry)
		want  time.Duration
	}{
		"a fifth of it":         {whole(20 << 20), 4 << 20, nil, all},
		"a fifth, and a COMMIT": {whole(20 << 20), 4 << 20, commit, all},
		"a fifth, and its date": {whole(20 << 20), 4 << 20, func(e *SpoolEntry) {
			if done, err := e.setDate(time.Unix(1700000000, 0), true); !done || err != nil {
				t.Fatal(done, err)
			}
		}, short},
		"a fifth, and an unmount":     {whole(20 << 20), 4 << 20, func(e *SpoolEntry) { e.mu.Lock(); e.programDone = true; e.mu.Unlock() }, short},
		"nearly all":                  {whole(10 << 20), 9<<20 + 1, commit, short},
		"nearly all of a large one":   {whole(20 << 20), 18<<20 + 1, commit, 45 * time.Second}, // no sign of its end: front_early.go
		"longer":                      {whole(3 << 20), 4 << 20, nil, short},
		"a project, a little shorter": {whole(1 << 20), 1000, nil, short},
		"a new file":                  {metadata.SpoolBase{}, 4 << 20, nil, short},
		"another file, then a rename": {metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: 7, Len: 20 << 20}, 4 << 20, nil, short},
	} {
		s := newTestSpoolStore(t, 0)
		e, err := s.OpenWrite("/x")
		if err != nil {
			t.Fatal(err)
		}
		e.mu.Lock()
		e.base = tc.base
		e.mu.Unlock()
		if _, err := e.WriteAt(make([]byte, tc.wrote), 0); err != nil {
			t.Fatal(err)
		}
		quiet := func() time.Duration { e.mu.Lock(); defer e.mu.Unlock(); return e.quietLocked(all) }
		if tc.then != nil {
			tc.then(e)
		}
		if got := quiet(); got != tc.want {
			t.Errorf("%s: it has to be quiet for %v, want %v", name, got, tc.want)
		}
		if tc.then != nil && tc.base.Keep && tc.wrote < tc.base.Len/2 { // it goes on after all
			if _, err := e.WriteAt([]byte("more"), tc.wrote); err != nil {
				t.Fatal(err)
			}
			if got := quiet(); got != all {
				t.Errorf("%s, then more bytes: %v", name, got)
			}
		}
		e.ReleaseHandle()
	}
}

// The app is killed, or the power goes, after a WRITE took the save back. Nothing of the
// save is lost, and no part of it is uploaded as if it were the whole file.
func TestACrashAfterASaveWasTakenBack(t *testing.T) {
	const name = "clip.mov"
	first, rest := patternedPayload(300<<10, 1), patternedPayload(90<<10, 2)
	both := append(slices.Clone(first), rest...)
	for what, tc := range map[string]struct {
		kept, write, commit bool // the mount stays; a WRITE came; a COMMIT too
		state               metadata.DrainState
		open                bool
		has                 []byte
	}{
		"before its WRITE":                  {false, false, false, metadata.DrainWriting, true, first},
		"after its WRITE":                   {false, true, false, metadata.DrainFailed, false, both},
		"after its WRITE, the mount stays":  {true, true, false, metadata.DrainWriting, true, first},
		"after its COMMIT":                  {false, true, true, metadata.DrainFailed, false, both},
		"after its COMMIT, the mount stays": {true, true, true, metadata.DrainWriting, true, both},
	} {
		t.Run(what, func(t *testing.T) {
			r := newCrashRig(t)
			flushes, flush := 0, testFlushLog
			testFlushLog = func(s *metadata.Store) error { flushes++; return flush(s) }
			defer func() { testFlushLog = flush }()
			e := r.create(name)
			r.write(e, 0, first)
			r.commit(e)
			if err := e.Finalize(); err != nil {
				t.Fatal(err)
			}
			old := e.ID()
			if ok, err := r.spool.Meta().MarkDraining(old); !ok || err != nil {
				t.Fatal(ok, err)
			}
			flushes = 0
			if now, err := r.spool.OpenWrite(name); err != nil || now != e || flushes != 1 {
				t.Fatalf("the WRITE: %v, the database was put on disk %d times, want once", err, flushes)
			}
			if tc.write {
				r.write(e, int64(len(first)), rest)
			}
			if tc.commit {
				r.commit(e)
			}
			file, id := e.SpoolFilePath(), e.ID()
			r.start(tc.kept)
			row, err := r.spool.Meta().Get(id)
			if err != nil || row.DrainState != tc.state {
				t.Fatalf("the save's row: %+v, %v; want %s", row, err, tc.state)
			}
			if _, err := r.spool.Meta().Get(old); err == nil {
				t.Error("the row that the upload had is back")
			}
			if _, ok := r.spool.LookupActive(name); ok != tc.open {
				t.Errorf("open %v, want %v", ok, tc.open)
			}
			if !tc.open {
				file = row.SpoolFile
			}
			if got, err := os.ReadFile(file); err != nil || !bytes.Equal(got, tc.has) {
				t.Errorf("the local copy has %d bytes, %v; want %d", len(got), err, len(tc.has))
			}
		})
	}
}

// The same stops, with a WRITE and its COMMIT in each step of the upload and the server's
// file in the state that this step leaves. The server has a whole version or none, and
// every byte is on this Mac or on the server.
func TestAStopAfterAWriteStoppedTheUpload(t *testing.T) {
	const name = "clip.mov"
	first, rest, old := patternedPayload(3<<20, 1), patternedPayload(300<<10, 2), patternedPayload(2<<20, 3)
	both := append(slices.Clone(first), rest...)
	for _, step := range []string{"begin", "send", "sent", "dated", "naming", "named"} {
		for _, over := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, over %v", step, over), func(t *testing.T) {
				noUploadSteps(t)
				eachStop(t, func(t *testing.T, a *offlineApp, how theStop) {
					versions := [][]byte{first, both}
					var fh []byte
					if over {
						a.onServer("/"+name, old)
						versions = append(versions, old)
						fh = a.emptied(name)
					} else {
						versions = append(versions, nil)
						fh = a.created(name)
					}
					put := func(c *macClient, off int, body []byte) bool {
						_, _, ok := c.writeAt(fh, off, body)
						return ok && c.commit(fh) == stOK
					}
					if !put(a.c, 0, first) {
						t.Fatal("the first part failed")
					}
					c, ok := a.dial(), false
					_, done := a.atStep(name, step, func() { ok = put(c, len(first), rest) })
					a.send()
					<-done
					a.stopAndStart(how)
					if !ok {
						t.Fatal("the WRITE before the stop failed")
					}
					if got := a.volume(name); !slices.ContainsFunc(versions, func(v []byte) bool { return bytes.Equal(v, got) }) {
						t.Errorf("after the stop the server has %d bytes, which is no whole version", len(got))
					}
					if how.kept { // the program goes on
						more := append(slices.Clone(both), rest...)
						if !put(a.c, len(both), rest) {
							t.Fatal("the program could not go on")
						}
						a.serverHas(map[string][]byte{name: more})
						return
					}
					untilTrue(t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
					got := a.volume(name)
					if bytes.Equal(got, both) {
						return
					}
					if !slices.ContainsFunc(versions, func(v []byte) bool { return bytes.Equal(v, got) }) {
						t.Errorf("the server has %d bytes, which is no whole version", len(got))
					}
					rows, err := a.spool.Meta().ListAll()
					if err != nil {
						t.Fatal(err)
					}
					for _, r := range rows {
						if kept, err := os.ReadFile(r.SpoolFile); err == nil && r.DrainState == metadata.DrainFailed && bytes.Equal(kept, both) {
							return
						}
					}
					t.Errorf("the save is gone; %s", a.rows())
				})
			})
		}
	}
}

// The upload that lost its save sends no further block: each one takes the time of a slow
// link, and the next upload waits for it. Nothing of it counts as a damaged file.
func TestAStoppedUploadSendsNoMore(t *testing.T) {
	noUploadSteps(t)
	a := startOfflineApp(t)
	const name = "clip.mov"
	first, rest := patternedPayload(12<<20, 1), patternedPayload(256<<10, 2)
	if !a.c.save("/"+name, first) {
		t.Fatal("the first part failed")
	}
	_, fh := a.c.lookup("/" + name)
	c := a.dial()
	var row int64
	var after atomic.Int32
	_, done := a.atStep(name, "send", func() { c.writeAt(fh, 0, rest) })
	at := testUploadStep
	testUploadStep = func(step string, r *metadata.SpoolRow) {
		at(step, r)
		if step != "send" {
			return
		}
		if row == 0 {
			row = r.ID
		} else if r.ID == row {
			after.Add(1)
		}
	}
	a.spool.sweepOnce(0)
	a.drainer.wakeNonBlocking()
	<-done
	a.ends(map[string][]byte{name: append(slices.Clone(rest), first[len(rest):]...)})
	if n := after.Load(); n > 1 {
		t.Errorf("the stopped upload went on for %d steps", n)
	}
	if n := a.drainer.metrics.Quarantined.Load(); n != 0 {
		t.Errorf("%d files count as damaged", n)
	}
}

// A save is closed after the handle of a WRITE was resolved. The WRITE then waits for the
// step in which the upload gives the file its name, also when that takes a second.
func TestASaveClosedOnTheWayOfItsWrite(t *testing.T) {
	noUploadSteps(t)
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "800") // as in the app
	a := startOfflineApp(t)
	const name = "clip.mov"
	first := patternedPayload(3<<20, 1)
	a.quick("the first part", func() bool { return a.c.save("/"+name, first) })
	_, fh := a.c.lookup("/" + name)
	fs, _, err := a.srv.Handler().FromHandle(fh)
	bound, ok := fs.(*continuationFS)
	if err != nil || !ok {
		t.Fatalf("no binding: %T, %v", fs, err)
	}
	opened := make(chan error, 1)
	drainPreInstallHook = func(*metadata.SpoolRow) { // the upload has the name now
		if len(opened) != 0 {
			return
		}
		go func() {
			turn, err := bound.WriteTurn(context.Background(), name, func() {})
			if err == nil {
				defer turn()
				var f billy.File
				if f, err = bound.OpenFile(name, os.O_RDWR, 0); err == nil {
					err = f.Close()
				}
			}
			opened <- err
		}()
		time.Sleep(1500 * time.Millisecond)
	}
	a.send()
	if err := <-opened; err != nil {
		t.Errorf("the WRITE did not get its file: %v", err)
	}
	if row, saved := a.spool.LookupActive(name); !saved || row.IsClosed() {
		t.Error("the save is not open again")
	}
}

// An upload that lost its save takes the name once more for a moment. A WRITE that comes
// just then waits, with and without a binding to the save.
func TestAWriteWaitsForTheLastLookOfAStoppedUpload(t *testing.T) {
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "800") // as in the app
	a := startOfflineApp(t)
	const name = "clip.mov"
	a.quick("the first part", func() bool { return a.c.save("/"+name, patternedPayload(1<<20, 1)) })
	_, fh := a.c.lookup("/" + name)
	fs, _, err := a.srv.Handler().FromHandle(fh)
	bound, ok := fs.(*continuationFS)
	if err != nil || !ok {
		t.Fatalf("no binding: %T, %v", fs, err)
	}
	for what, fs := range map[string]billy.Filesystem{"bound": bound, "plain": bound.juiceFS} {
		op := a.srv.Handler().namespace.begin([]string{name})
		if op == nil {
			t.Fatal("the name is in use")
		}
		time.AfterFunc(150*time.Millisecond, func() { op.finish(nil) })
		f, err := fs.OpenFile(name, os.O_RDWR, 0)
		if err != nil {
			t.Errorf("%s: %v", what, err)
			continue
		}
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}
}

// The checksum of a large save ends when a WRITE calls the end of the save off.
func TestAChecksumThatNobodyNeedsEnds(t *testing.T) {
	file := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(file, make([]byte, 5<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	asked := 0
	if _, n, err := hashSpoolFileUnless(file, func() bool { asked++; return asked > 2 }); !errors.Is(err, errHashOff) || n != 2<<20 {
		t.Errorf("%d bytes, %v; want an end after 2 MiB", n, err)
	}
	if _, n, err := hashSpoolFileUnless(file, func() bool { return false }); err != nil || n != 5<<20 {
		t.Errorf("%d bytes, %v", n, err)
	}
}
