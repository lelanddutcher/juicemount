package nfs

import (
	"bytes"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// Three states of a save that came together from different changes, and what can happen
// to it next. In each case the server has at the end what the last save has, a
// teammate's version stays, and nothing is hidden or lost.
//
//	an upload that a WRITE stopped
//	a call that ended with a dead link, whose outcome nobody knows
//	a write inside a file of the server that is under way

var nextEvents = []string{"kill", "quit", "offline", "save by rename", "save in place", "rename", "delete", "a teammate's save"}

const (
	stateName = "clip.mov"
	otherName = "clip final.mov"
)

// whole checks what the state left when nothing came after it: body on the server, or, when
// the app was killed, set aside on this Mac beside a whole older version.
func (a *offlineApp) whole(killed bool, body []byte, older ...[]byte) {
	a.t.Helper()
	untilTrue(a.t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
	names, read := a.server()
	got := read(stateName)
	if bytes.Equal(got, body) {
		a.ends(map[string][]byte{stateName: body})
		return
	}
	if !killed {
		a.t.Fatalf("the server has %d bytes in %q, want %d; %s", len(got), names, len(body), a.rows())
	}
	if !slices.ContainsFunc(older, func(v []byte) bool { return bytes.Equal(v, got) }) {
		a.t.Errorf("the server has %d bytes, which is no whole version", len(got))
	}
	rows, err := a.spool.Meta().ListAll()
	if err != nil {
		a.t.Fatal(err)
	}
	for _, r := range rows {
		if kept, err := os.ReadFile(r.SpoolFile); err == nil && r.DrainState == metadata.DrainFailed && bytes.Equal(kept, body) {
			return
		}
	}
	a.t.Errorf("the save is gone; %s", a.rows())
}

// next lets event happen and checks the end. body is what the program saved, older what
// the server can have had before. offline: the link is dead and the app knows it.
func (a *offlineApp) next(event string, offline bool, body []byte, older ...[]byte) {
	a.t.Helper()
	again, theirs := patternedPayload(5000, 8), patternedPayload(6000, 7)
	back := func() {
		if offline {
			a.linkComesBack()
		}
	}
	must := func(ok bool) {
		a.t.Helper()
		if !ok {
			a.t.Fatalf("%s failed:\n%s", event, strings.Join(a.c.log[max(0, len(a.c.log)-12):], "\n"))
		}
	}
	a.c.log = nil
	switch event {
	case "kill", "quit":
		if event == "kill" {
			a.kill()
		} else {
			a.restart()
		}
		a.asks()
		back()
		a.whole(event == "kill", body, older...)
	case "offline":
		if !offline {
			a.offline()
			time.Sleep(50 * time.Millisecond)
			a.online()
		} else {
			back()
			a.offline() // once more, before all is sent
			time.Sleep(50 * time.Millisecond)
			a.online()
		}
		a.whole(false, body)
	case "save by rename":
		must(a.c.save("/x.tmp", again) && a.c.rename("/x.tmp", "/"+stateName))
		back()
		a.whole(false, again)
	case "save in place":
		_, fh := a.c.lookup("/" + stateName)
		must(fh != nil && a.c.cut(fh) && a.c.fill(fh, again))
		back()
		a.whole(false, again)
	case "rename":
		must(a.c.rename("/"+stateName, "/"+otherName))
		back()
		a.ends(map[string][]byte{otherName: body})
	case "delete":
		if offline { // the server can have a version of it, and nobody can ask
			if st := a.c.remove("/" + stateName); st != stNxio {
				a.t.Fatalf("the delete without a link: %d, want %d", st, stNxio)
			}
			back()
		}
		if st := a.c.remove("/" + stateName); st != stOK {
			a.t.Fatalf("the delete: %d", st)
		}
		a.ends(nil)
	case "a teammate's save":
		if offline {
			a.behindTheLink(func() error { a.teammate(stateName, theirs); return nil })
		} else {
			a.uploads(false)
			untilTrue(a.t, "no upload is under way", func() bool {
				time.Sleep(20 * time.Millisecond)
				var n int
				err := a.store.DB().QueryRow(`SELECT count(*) FROM spool_entries WHERE drain_state='draining' AND retired_by=0`).Scan(&n)
				return err == nil && n == 0
			})
			_, read := a.server()
			sent := bytes.Equal(read(stateName), body)
			a.teammate(stateName, theirs)
			a.uploads(true)
			if sent { // the teammate replaced a finished save: no copy is due, and one does no harm
				untilTrue(a.t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
				names, read := a.server()
				for _, n := range names {
					want := body
					if n == stateName {
						want = theirs
					}
					if !bytes.Equal(read(n), want) {
						a.t.Errorf("the server's %s has %d bytes, want %d; %s", n, len(read(n)), len(want), a.rows())
					}
				}
				return
			}
		}
		back()
		a.beside(stateName, theirs, body)
	}
	if failed := a.failedRows(); failed != "" && event != "kill" {
		a.t.Error("failed saves: " + failed)
	}
}

// firstPart saves body at stateName, over old when there is one.
func (a *offlineApp) firstPart(old, body []byte) (fh []byte) {
	a.t.Helper()
	if old != nil {
		a.onServer("/"+stateName, old)
		a.known(stateName)
	}
	a.quick("the first part", func() bool {
		ok := a.c.save("/"+stateName, body)
		_, fh = a.c.lookup("/" + stateName)
		return ok && fh != nil
	})
	return fh
}

// A WRITE stops the upload of its own save, and the next thing comes before the upload
// begins again.
func TestWhatComesAfterAStoppedUpload(t *testing.T) {
	first, rest, old := patternedPayload(3<<20, 1), patternedPayload(400<<10, 2), patternedPayload(200<<10, 3)
	whole := append(slices.Clone(first), rest...)
	for _, event := range nextEvents {
		for _, step := range []string{"send", "naming", "named"} {
			for _, over := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/over %v", event, step, over), func(t *testing.T) {
					soonLooksForStages(t)
					noUploadSteps(t)
					askingApps(t, func(t *testing.T, a *offlineApp) {
						older := [][]byte{first, nil}
						var fh []byte
						if over {
							older = append(older, old)
							fh = a.firstPart(old, first)
						} else {
							fh = a.firstPart(nil, first)
						}
						c, ok := a.dial(), false
						_, done := a.atStep(stateName, step, func() {
							_, _, ok = c.writeAt(fh, len(first), rest)
							ok = ok && c.commit(fh) == stOK
						})
						a.untilStep(done)
						if !ok {
							t.Fatal("the WRITE failed\n" + strings.Join(c.log, "\n"))
						}
						a.next(event, false, whole, older...)
						if event != "kill" {
							a.noneKept()
						}
					})
				})
			}
		}
	}
}

// The upload that a WRITE stopped begins again. It finds the file that it sent before
// and makes it the one it replaces. A rename after that moment takes the file to the
// new name, and a delete that waited for that upload removes it: the server keeps no
// copy under the old name. A teammate's version, before the rename or between its looks,
// keeps the old name, and the save goes to the new one.
func TestARenameOrDeleteWhileAStoppedUploadBeginsAgain(t *testing.T) {
	first, rest, old := patternedPayload(3<<20, 1), patternedPayload(400<<10, 2), patternedPayload(200<<10, 3)
	whole := append(slices.Clone(first), rest...)
	type next struct {
		event string
		over  bool
	}
	edited, replaced, again := "rename after a teammate's change", "rename as a teammate replaces it", "rename tried again after a teammate's change"
	busy := "rename that waits for the helper during a teammate's change"
	for _, n := range []next{{"rename", false}, {"rename", true}, {"delete", false}, {"delete", true}, {edited, true}, {replaced, true}, {again, true}, {busy, true}} {
		event, over := n.event, n.over
		t.Run(fmt.Sprintf("%s/over %v", event, over), func(t *testing.T) {
			soonLooksForStages(t)
			noUploadSteps(t)
			askingApps(t, func(t *testing.T, a *offlineApp) {
				if event == busy && a.cl == nil {
					t.Skip("only the engine without a mount waits for a free place")
				}
				var fh []byte
				if over {
					fh = a.firstPart(old, first)
				} else {
					fh = a.firstPart(nil, first)
				}
				// The rename comes after the upload has taken its file as the one it
				// replaces; the delete comes before and waits for the upload's turn.
				at, want := "send", metadata.SpoolBaseReplace
				if event == "delete" {
					at, want = "opening", metadata.SpoolBaseClaimed
				}
				c, ok := a.dial(), false
				held, goOn := make(chan metadata.SpoolBase, 1), make(chan struct{})
				var once sync.Once
				hold := func(step string, row *metadata.SpoolRow) {
					if step == at && row.NFSPath == stateName {
						once.Do(func() {
							base, _, _ := a.spool.Meta().DrainBase(row.ID)
							held <- base
							select {
							case <-goOn:
							case <-time.After(stepWait):
							}
						})
					}
				}
				_, done := a.atStep(stateName, "named", func() {
					_, _, ok = c.writeAt(fh, len(first), rest)
					ok = ok && c.commit(fh) == stOK
					stepNow.Store(&hold)
				})
				a.untilStep(done)
				if !ok {
					t.Fatal("the WRITE failed\n" + strings.Join(c.log, "\n"))
				}
				var base metadata.SpoolBase
				untilTrue(t, "the upload begins again", func() bool {
					a.send()
					select {
					case base = <-held:
						return true
					default:
						return false
					}
				})
				if base.Kind != want {
					close(goOn)
					t.Fatalf("at %q the base is %s, want %s; %s", at, base.Kind, want, a.rows())
				}
				if event != "delete" {
					ends, theirs := map[string][]byte{otherName: whole}, patternedPayload(150<<10, 7)
					if event != "rename" {
						ends[stateName] = theirs
					}
					if event == edited {
						a.teammateChanges(stateName, theirs, true)
					}
					if event == replaced {
						var once sync.Once
						swap := func() { once.Do(func() { a.teammateChanges(stateName, theirs, false) }) }
						uploadedBeforeMoveHook.Store(&swap)
						t.Cleanup(func() { uploadedBeforeMoveHook.Store(nil) })
					}
					if event == busy { // the rename waits, and the teammate changes the file meanwhile
						var once sync.Once
						full := func() error {
							once.Do(func() { a.teammateChanges(stateName, theirs, true); a.busy.Store(1) })
							return nil
						}
						a.atRename.Store(&full)
						t.Cleanup(func() { a.atRename.Store(nil) })
					}
					if event == again { // the first try has no answer, and the app tries again
						var once sync.Once
						fail := func() (err error) {
							once.Do(func() {
								a.teammateChanges(stateName, theirs, true)
								pin.SetOffline(true)
								pin.SetOffline(false)
								err = syscall.EIO
							})
							return err
						}
						a.atRename.Store(&fail)
						t.Cleanup(func() { a.atRename.Store(nil) })
					}
					renamed := a.c.rename("/"+stateName, "/"+otherName)
					close(goOn)
					if !renamed {
						t.Fatal("the rename failed\n" + strings.Join(a.c.log, "\n"))
					}
					a.ends(ends)
					return
				}
				removed := make(chan uint32, 1)
				go func() { removed <- c.remove("/" + stateName) }()
				untilTrue(t, "the REMOVE waits for the upload", func() bool { return drainWaiters.Load() > 0 })
				close(goOn)
				if st := <-removed; st != stOK {
					t.Fatalf("the delete: %d", st)
				}
				a.ends(nil)
			})
		})
	}
}

// The link dies while the server gives an upload its name, and nobody knows whether it
// did. Offline the next thing comes.
func TestWhatComesAfterACallWithoutAnAnswer(t *testing.T) {
	body, old := patternedPayload(3<<20, 1), patternedPayload(200<<10, 3)
	for _, event := range nextEvents {
		for _, over := range []bool{false, true} {
			for _, did := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/over %v/the server did it %v", event, over, did), func(t *testing.T) {
					soonLooksForStages(t)
					noUploadSteps(t)
					askingApps(t, func(t *testing.T, a *offlineApp) {
						older := [][]byte{nil}
						if over {
							older = append(older, old)
							a.firstPart(old, body)
						} else {
							a.firstPart(nil, body)
						}
						_, done := a.atStep(stateName, "naming", func() { a.linkDies(did) })
						a.untilStep(done)
						untilTrue(t, "the app is offline", pin.IsOffline)
						time.Sleep(200 * time.Millisecond) // the call ends
						a.didIt.Store(false)               // nothing after it reaches the server
						a.next(event, true, body, older...)
						if event != "kill" {
							a.noneKept()
						}
					})
				})
			}
		}
	}
}

// At the engine without a mount a program changes the middle of a file on the server. The
// helper has the bytes, or has not yet flushed them, and something else happens. A file that took the
// name never gets a byte of it.
func TestWhatComesDuringAWriteInPlace(t *testing.T) {
	old, line := patternedPayload(300<<10, 1), patternedPayload(64<<10, 9)
	changed := slices.Clone(old)
	copy(changed[100<<10:], line)
	for _, event := range nextEvents {
		for _, op := range []string{"write", "fsync"} {
			t.Run(event+"/"+op, func(t *testing.T) {
				a := startOfflineDirectApp(t)
				a.asks()
				a.onServer("/"+stateName, old)
				a.known(stateName)
				_, fh := a.c.lookup("/" + stateName)
				again := patternedPayload(5000, 8)
				if event == "save by rename" {
					if !a.c.save("/x.tmp", again) {
						t.Fatal(a.c.log)
					}
				}
				at, goOn := make(chan struct{}), make(chan struct{})
				var once sync.Once
				hook := func(now string) {
					if now == op {
						once.Do(func() { close(at); <-goOn })
					}
				}
				a.onBytes.Store(&hook)
				w := a.dial()
				var status atomic.Uint32
				wrote := make(chan struct{})
				go func() { defer close(wrote); status.Store(w.writeOnceAt(fh, 100<<10, line)) }()
				<-at
				release := sync.OnceFunc(func() { close(goOn) })
				defer release()
				time.AfterFunc(400*time.Millisecond, release)
				a.c.log = nil
				must := func(ok bool) {
					t.Helper()
					if !ok {
						t.Fatalf("%s failed:\n%s", event, strings.Join(a.c.log, "\n"))
					}
				}
				sendsAgain := func() { // macOS sends a WRITE without an answer again
					t.Helper()
					if event != "offline" { // this app does not know the handles of the one before
						_, fh = a.c.lookup("/" + stateName)
					}
					if _, _, ok := a.c.writeAt(fh, 100<<10, line); !ok {
						t.Fatalf("the WRITE again:\n%s", strings.Join(a.c.log, "\n"))
					}
				}
				switch event {
				case "kill", "quit":
					if event == "kill" {
						a.kill()
					} else {
						a.restart()
					}
					a.asks()
					<-wrote
					if status.Load() != stOK {
						sendsAgain()
					}
					a.ends(map[string][]byte{stateName: changed})
				case "offline":
					a.linkDies(op == "fsync")
					<-wrote
					a.linkComesBack()
					if status.Load() != stOK {
						sendsAgain()
					}
					a.ends(map[string][]byte{stateName: changed})
				case "save by rename":
					must(a.c.rename("/x.tmp", "/"+stateName))
					<-wrote
					a.ends(map[string][]byte{stateName: again})
				case "save in place":
					c := a.dial()
					_, same := c.lookup("/" + stateName)
					must(c.cut(same) && c.fill(same, again))
					<-wrote
					a.ends(map[string][]byte{stateName: again})
				case "rename":
					must(a.c.rename("/"+stateName, "/"+otherName))
					<-wrote
					want := changed
					if status.Load() != stOK {
						want = nil
						for _, v := range [][]byte{old, changed} {
							if got, _ := a.cl.fileBytes(otherName); bytes.Equal(got, v) {
								want = v
							}
						}
					}
					a.ends(map[string][]byte{otherName: want})
				case "delete":
					must(a.c.remove("/"+stateName) == stOK)
					<-wrote
					a.ends(nil)
				case "a teammate's save":
					theirs := patternedPayload(320<<10, 7)
					a.teammate(stateName, theirs)
					<-wrote
					a.ends(map[string][]byte{stateName: theirs})
				}
				t.Logf("the WRITE: %d", status.Load())
				if failed := a.failedRows(); failed != "" {
					t.Error("failed saves: " + failed)
				}
				a.noneKept()
			})
		}
	}
}

// A write into the middle of a teammate's version that nobody here has read has no other
// place for its bytes. It is refused at both engines, also when the version came between
// two writes of the program, and the version keeps each byte.
func TestAWriteInsideAnUnreadVersion(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		a.unread("x", teamMine)
		_, fh := a.c.lookup("/x")
		for _, off := range []uint64{0, 100, uint64(len(teamTheirs))} {
			if st := a.c.writeOnceAt(fh, off, oneLine); st != stRofs {
				t.Errorf("a write at %d: %d, want %d", off, st, stRofs)
			}
		}
		a.beside("x", teamTheirs, teamMine)

		// The program writes inside a file, and a teammate puts another one at the name.
		a.onServer("/y", teamOld)
		a.known("y")
		_, fh = a.c.lookup("/y")
		if st := a.c.writeOnceAt(fh, 100, oneLine); st != stOK {
			t.Fatalf("a line inside the known version: %d", st)
		}
		a.teammate("y", teamTheirs)
		time.Sleep(inPlaceLooks + 100*time.Millisecond)
		if st := a.c.writeOnceAt(fh, 200, oneLine); st == stOK {
			t.Error("a write after the teammate's save is told as done")
		}
		if _, read := a.server(); !bytes.Equal(read("y"), teamTheirs) {
			t.Error("the teammate's version has bytes of this Mac")
		}
	})
}

// A program gives a file its real name while the upload is under way, and goes on with
// the file that it has open.
func TestAFileIsRenamedDuringItsUploadAndGoesOn(t *testing.T) {
	first, rest := patternedPayload(3<<20, 1), patternedPayload(400<<10, 2)
	whole := append(slices.Clone(first), rest...)
	for _, step := range uploadSteps[1:] {
		t.Run(step, func(t *testing.T) {
			soonLooksForStages(t)
			noUploadSteps(t)
			askingApps(t, func(t *testing.T, a *offlineApp) {
				fh := a.firstPart(nil, first)
				c := a.dial()
				var renamed bool
				_, done := a.atStep(stateName, step, func() { renamed = c.rename("/"+stateName, "/"+otherName) })
				a.untilStep(done)
				if !renamed {
					t.Fatal("the rename failed\n" + strings.Join(c.log, "\n"))
				}
				if _, _, ok := c.writeAt(fh, len(first), rest); !ok {
					t.Errorf("the program could not go on\n%s", strings.Join(c.log, "\n"))
				}
				a.ends(map[string][]byte{otherName: whole})
				if failed := a.failedRows(); failed != "" {
					t.Error("failed saves: " + failed)
				}
				a.noneKept()
			})
		})
	}
}
