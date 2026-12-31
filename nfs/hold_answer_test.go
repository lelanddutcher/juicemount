package nfs

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/liveness"
	"github.com/lelanddutcher/juicemount/metadata"
)

// The link dies while a change of a server's file is on its way. The server did it, or
// it did not, and nobody knows. These tests say both, on both engines.

func eachOutcome(t *testing.T, run func(t *testing.T, a *offlineApp, did bool)) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		for _, did := range []bool{false, true} {
			t.Run(fmt.Sprintf("the server did it %v", did), func(t *testing.T) {
				a := start(t)
				a.didIt.Store(did)
				a.looksWork.Store(true)
				t.Cleanup(liveness.NoDoubt)
				run(t, a, did)
			})
		}
	})
}

func (c *macClient) triedAgain() bool { return strings.Contains(strings.Join(c.log, "\n"), "-> 10008") }

// The app does not say "try later" while it asks whether the server is there: macOS
// would come back seconds after the call has ended. A program that saves waits for no
// more than that call.
func TestAnswerWaitsUntilTheServerIsKnownToBeGone(t *testing.T) {
	eachOutcome(t, func(t *testing.T, a *offlineApp, did bool) {
		a.onServer("/x", moveOld)
		a.known("x")
		if !a.c.save("/x.tmp", moveSaves[0]) {
			t.Fatal(a.c.log)
		}
		a.hang = 3 * time.Second // the call ends 2 s after the app says "offline"
		a.link(false)
		liveness.Unanswered(liveness.Now())
		time.AfterFunc(time.Second, func() { pin.SetOffline(true) })
		a.c.log = nil
		start := time.Now()
		if !a.c.rename("/x", "/x.sb-1a2b") || a.c.triedAgain() {
			t.Fatalf("the first rename of the save after %v:\n%s", time.Since(start), strings.Join(a.c.log, "\n"))
		}
		a.quick("the rest of the save", func() bool {
			return a.c.rename("/x.tmp", "/x") && a.c.remove("/x.sb-1a2b") == stOK
		})
		a.online()
		a.ends(map[string][]byte{"x": moveSaves[0]})
	})
}

// Another request for the same name waits behind the call that has no answer.
func TestRequestBehindACallWithoutAnAnswer(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.looksWork.Store(true)
		t.Cleanup(liveness.NoDoubt)
		a.onServer("/x", moveOld)
		a.known("x")
		a.hang = 3 * time.Second
		a.link(false)
		a.c.end = time.Now().Add(100 * time.Millisecond) // one try: nobody is in doubt yet
		if st := a.c.renameStatus("/x", "/y"); st != stJukebox {
			t.Fatalf("a call without an answer: %d; it has to be \"try later\" while nothing is in doubt", st)
		}
		asked := time.Now()
		if st := a.c.renameStatus("/x", "/y"); st != stJukebox || time.Since(asked) > 500*time.Millisecond {
			t.Fatalf("the next one: %d after %v; nothing is in doubt", st, time.Since(asked))
		}
		a.c.end = time.Time{}
		liveness.Unanswered(liveness.Now())
		time.AfterFunc(time.Second, func() { pin.SetOffline(true) })
		a.c.log = nil
		if !a.c.rename("/x", "/y") || a.c.triedAgain() {
			t.Fatal(strings.Join(a.c.log, "\n"))
		}
		a.online()
		a.ends(map[string][]byte{"y": moveOld})
	})
}

// The link is back when the call ends. The server says what has become of it, and the
// program hears of nothing.
func TestLinkIsBackWhenTheCallEnds(t *testing.T) {
	eachOutcome(t, func(t *testing.T, a *offlineApp, did bool) {
		a.onServer("/x", moveOld)
		a.onServer("/z", moveBackup)
		a.known("x")
		a.known("z")
		a.onServer("/s", moveTag)
		// A save whose upload has begun: the server is asked, and the save has its new name
		// here before that.
		if !a.c.save("/s.tmp", moveSaves[0]) {
			t.Fatal(a.c.log)
		}
		if _, err := a.store.DB().Exec(`UPDATE spool_entries SET last_error='an upload began' WHERE nfs_path='s.tmp'`); err != nil {
			t.Fatal(err)
		}
		a.hang = 1200 * time.Millisecond
		for _, change := range []moveStep{stepMove("x", "y"), stepRemove("z"), stepMove("s.tmp", "s")} {
			isLocalSave := change.what == stepMove("s.tmp", "s").what
			// s.tmp only exists in the spool; renameKnown inspects it via Lookup before
			// Rename on the direct engine (SAVE-18). Cut looks too for that step so the
			// dead link actually blocks the server question instead of returning ENOENT.
			a.looksWork.Store(!isLocalSave)
			calls, asked, back := a.calls.Load(), a.asked.Load(), make(chan struct{})
			a.link(false)
			time.AfterFunc(200*time.Millisecond, func() { pin.SetOffline(true) })
			time.AfterFunc(time.Second, func() { a.link(true); pin.SetOffline(false); close(back) })
			a.c.log = nil
			if !change.run(a) {
				t.Errorf("%s: %s", change.what, strings.Join(a.c.log, "\n"))
			}
			<-back
			// Moving an unuploaded save (s.tmp -> s) inspects the server via Lookup/Lstat
			// (a.asked) before issuing Rename (a.calls) on both FUSE and direct engines.
			local := isLocalSave && a.asked.Load() > asked
			if a.calls.Load() == calls && !local {
				t.Errorf("%s: nothing was on its way when the link died", change.what)
			}
		}
		a.ends(map[string][]byte{"y": moveOld, "s": moveSaves[0]})
	})
}

// juicefs can give up before the app knows that the server is gone. That error is not
// the answer to the program.
func TestCallEndsBeforeTheAppKnows(t *testing.T) {
	for name, back := range map[string]bool{"then the app is offline": false, "then the server answers again": true} {
		t.Run(name, func(t *testing.T) {
			eachOutcome(t, func(t *testing.T, a *offlineApp, did bool) {
				a.onServer("/x", moveOld)
				a.onServer("/z", moveBackup)
				a.known("x")
				a.known("z")
				a.hang = 200 * time.Millisecond
				for _, change := range []moveStep{stepMove("x", "y"), stepRemove("z")} {
					pin.SetOffline(false)
					a.link(false)
					liveness.Unanswered(liveness.Now())
					known := make(chan struct{})
					time.AfterFunc(500*time.Millisecond, func() {
						defer close(known)
						if back {
							a.link(true)
							liveness.NoDoubt()
						} else {
							pin.SetOffline(true)
						}
					})
					a.c.log = nil
					if !change.run(a) || a.c.triedAgain() {
						t.Errorf("%s: %s", change.what, strings.Join(a.c.log, "\n"))
					}
					<-known
				}
				a.online()
				a.ends(map[string][]byte{"y": moveOld})
			})
		})
	}
}

// Even when doubt lasts longer than the initial 800 ms mutation timeout (or a
// busy disk takes hundreds of ms after doubt ends), askAgain grants a fresh
// post-doubt budget instead of surfacing JUKEBOX at 800 ms.
func TestCallEndsBeforeTheAppKnowsPastInitialTimeout(t *testing.T) {
	for name, back := range map[string]bool{"then the app is offline": false, "then the server answers again": true} {
		t.Run(name, func(t *testing.T) {
			a := startOfflineDirectApp(t)
			a.didIt.Store(false)
			a.looksWork.Store(true)
			t.Cleanup(liveness.NoDoubt)
			a.onServer("/x", moveOld)
			a.known("x")
			a.hang = 200 * time.Millisecond
			pin.SetOffline(false)
			a.link(false)
			liveness.Unanswered(liveness.Now())
			known := make(chan struct{})
			time.AfterFunc(950*time.Millisecond, func() {
				defer close(known)
				if back {
					a.link(true)
					liveness.NoDoubt()
				} else {
					pin.SetOffline(true)
				}
			})
			a.c.log = nil
			if !stepMove("x", "y").run(a) || a.c.triedAgain() {
				t.Errorf("rename past 800ms doubt: %s", strings.Join(a.c.log, "\n"))
			}
			<-known
			a.online()
			a.ends(map[string][]byte{"y": moveOld})
		})
	}
}

// A write inside a file of the server ended without an answer. Offline the next one is
// refused at once, as any such write is; it waits only when the server can say soon
// what the file is now.
func TestWriteBehindAWriteWithoutAnAnswer(t *testing.T) {
	was := pin.IsUserOffline()
	t.Cleanup(func() { pin.SetOffline(was) })
	pin.SetOffline(false)
	c := &namespaceCoordinator{}
	op := c.begin([]string{"d/a"})
	op.setSettles()
	op.poison, op.settle = true, func() error { return errors.New("the server does not answer") }
	op.finish(nil)
	t.Cleanup(func() { c.stop(0) })
	for _, offline := range []bool{false, true, false} {
		pin.SetOffline(offline)
		held, _ := c.held("d/a", false)
		if err := c.refusal("d/a"); held == offline || errors.Is(err, pin.ErrOfflineNotAvailable) != offline || errors.Is(err, errFUSETimeout) == offline {
			t.Errorf("offline %v: the next write waits: %v, its answer: %v", offline, held, err)
		}
		if err := c.refusal("d/b"); !errors.Is(err, errFUSETimeout) {
			t.Errorf("offline %v: another file: %v", offline, err)
		}
	}
}

// The helper has only so many places, and a server that is silent for a moment fills
// them. A call without a place is never sent, so the program does not hear of it.
func TestHelperWithoutAFreePlace(t *testing.T) {
	a := startOfflineDirectApp(t)
	a.onServer("/x", moveOld)
	a.onServer("/z", moveBackup)
	a.known("x")
	a.known("z")
	for _, change := range []moveStep{stepMove("x", "y"), stepRemove("z")} {
		a.c.log = nil
		a.busy.Store(6)
		if !change.run(a) || a.c.triedAgain() {
			t.Errorf("%s: %s", change.what, strings.Join(a.c.log, "\n"))
		}
		if left := a.busy.Load(); left > 0 {
			t.Errorf("%s: %d calls less found no place than this test wants", change.what, left)
		}
		if held := a.held(); len(held) > 0 {
			t.Errorf("%s: names are held: %q", change.what, held)
		}
	}
	a.ends(map[string][]byte{"y": moveOld})
}

// Any other change that ended without an answer gets "try later": the same request
// again goes the way without the server, or the server answers it. A real I/O error
// stays one.
func TestErrorOfACallThatTheLinkEnded(t *testing.T) {
	h := newSpoolHandler(t)
	was := pin.IsUserOffline()
	t.Cleanup(func() { pin.SetOffline(was); liveness.NoDoubt() })
	for name, tc := range map[string]struct {
		before, during func()
		err            error
		later          bool
	}{
		"the link died":                    {func() {}, func() { pin.SetOffline(true) }, syscall.EIO, true},
		"the link was away for a moment":   {func() {}, func() { pin.SetOffline(true); pin.SetOffline(false) }, syscall.EIO, true},
		"nobody knows yet":                 {func() {}, func() { liveness.Unanswered(liveness.Now()) }, syscall.EIO, true},
		"the helper has too many calls":    {func() {}, func() { liveness.Unanswered(liveness.Now()) }, enginehost.ErrNoPlace, true},
		"another file has the name":        {func() {}, func() { liveness.Unanswered(liveness.Now()) }, syscall.EBUSY, false},
		"the server is there":              {func() {}, func() {}, syscall.EIO, false},
		"the app was offline all the time": {func() { pin.SetOffline(true) }, func() {}, syscall.EIO, false},
		"the server's answer":              {func() {}, func() { pin.SetOffline(true) }, syscall.ENOTEMPTY, false},
	} {
		pin.SetOffline(false)
		liveness.NoDoubt()
		time.Sleep(2 * time.Millisecond)
		tc.before()
		_, err := runNamespaceOperation(h, []string{"a"}, func(*namespaceOperation) (struct{}, error) {
			tc.during()
			return struct{}{}, tc.err
		}, nil)
		if errors.Is(err, errFUSETimeout) != tc.later || !tc.later && !errors.Is(err, tc.err) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// flap is a link that dies under the next change: the call ends after 200 ms, and the
// server has done it. Then meanwhile runs, and the app's doubt ends. looks: the server
// answers again by then.
func (a *offlineApp) flap(looks bool, meanwhile func()) (known chan struct{}) {
	a.t.Cleanup(liveness.NoDoubt)
	a.didIt.Store(true)
	a.looksWork.Store(true)
	a.hang = 200 * time.Millisecond
	a.link(false)
	liveness.Unanswered(liveness.Now())
	known = make(chan struct{})
	time.AfterFunc(500*time.Millisecond, func() {
		defer close(known)
		a.behindTheLink(func() error { meanwhile(); return nil })
		a.looksWork.Store(looks)
		if looks {
			a.link(true)
		}
		liveness.NoDoubt()
		if !looks {
			time.Sleep(time.Second)
			a.link(true)
		}
	})
	return known
}

// The server did the delete or rename, and the answer is lost. A teammate has a new
// file at the name when the link is back. It is not deleted, and not moved: not when the
// server says so, and not when it does not answer that question either.
func TestATeammatesFileAfterALostAnswer(t *testing.T) {
	theirs := patternedPayload(3333, 9)
	for what, looks := range map[string]bool{"the server says what it did": true, "it does not answer": false} {
		t.Run(what, func(t *testing.T) {
			onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
				t.Run("delete", func(t *testing.T) {
					a := start(t)
					a.onServer("/z", moveOld)
					a.known("z")
					known := a.flap(looks, func() { a.teammate("z", theirs) })
					if st := a.c.remove("/z"); st != stOK {
						t.Errorf("the delete: %d", st)
					}
					<-known
					a.ends(map[string][]byte{"z": theirs})
				})
				t.Run("rename", func(t *testing.T) { // TextEdit
					a := start(t)
					a.onServer("/x", moveOld)
					a.known("x")
					if !a.c.save("/x.tmp", moveSaves[0]) {
						t.Fatal(a.c.log)
					}
					known := a.flap(looks, func() { a.teammate("x", theirs) })
					if !a.c.rename("/x", "/x.sb-1a2b") {
						t.Error("the first rename of the save")
					}
					<-known
					// The second rename would replace theirs: nothing here compares the file
					// that a rename replaces with the one that this Mac showed.
					a.ends(map[string][]byte{"x": theirs, "x.sb-1a2b": moveOld, "x.tmp": moveSaves[0]})
				})
			})
		})
	}
}

// The same for a symbolic link, which no uploader deletes by its number.
func TestATeammatesLinkAfterALostAnswer(t *testing.T) {
	a := startOfflineApp(t)
	link := filepath.Join(a.nas, "l")
	if st := a.c.symlink("mine", "/l"); st != stOK {
		t.Fatal(st)
	}
	// Its number is not used again. macOS follows the link in link(2), and not here.
	if err := unix.Linkat(unix.AT_FDCWD, link, unix.AT_FDCWD, filepath.Join(a.dir, "keep"), 0); err != nil {
		t.Fatal(err)
	}
	known := a.flap(true, func() {
		if err := os.Symlink("theirs", link); err != nil {
			t.Error(err)
		}
	})
	if st := a.c.remove("/l"); st != stOK {
		t.Errorf("the delete: %d", st)
	}
	<-known
	if to, err := os.Readlink(link); err != nil || to != "theirs" {
		t.Errorf("the teammate's link: %q, %v", to, err)
	}
}

// The delete did not reach the server, and the file is still there. A teammate can save
// just before it is sent again, so it is not sent by the name.
func TestDeleteAfterALostAnswerGoesByTheNumber(t *testing.T) {
	theirs := patternedPayload(3333, 9)
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.onServer("/z", moveOld)
		a.known("z")
		saves := func(name string) {
			if name == "z" {
				a.teammate("z", theirs)
				t.Error("the delete goes by the name, and hits what a teammate saved just now")
			}
		}
		a.onRemove.Store(&saves)
		known := a.flap(true, func() {})
		a.didIt.Store(false)
		if st := a.c.remove("/z"); st != stOK {
			t.Errorf("the delete: %d", st)
		}
		<-known
		a.ends(nil)
	})
}

// A call is made again three times at most. Then its names wait for the server.
func TestACallIsNotMadeAgainForEver(t *testing.T) {
	was := pin.IsUserOffline()
	t.Cleanup(func() { pin.SetOffline(was); liveness.NoDoubt() })
	pin.SetOffline(false)
	calls := 0
	gone, err := askAgain(func() error {
		if calls++; calls > 20 {
			return nil
		}
		liveness.Unanswered(liveness.Now())
		time.AfterFunc(20*time.Millisecond, liveness.NoDoubt)
		return syscall.EIO
	}, func() (became, error) { return asBefore, nil })
	if calls != 4 || !gone || !errors.Is(err, errNotSaid) {
		t.Errorf("%d calls, gone %v, %v", calls, gone, err)
	}
}

// A rename or delete of a program waits while the uploader still has the names, also
// when the record of the change is gone already.
func TestARenameWaitsForTheUploaderToLetGo(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", moveOld)
	a.offline()
	a.steps(stepSave("x.tmp", moveSaves[0]), stepMove("x", "x.sb-1a2b"))
	h := a.srv.Handler()
	op := h.namespace.begin([]string{"x", "x.sb-1a2b"}) // the uploader
	if op == nil {
		t.Fatal("the names are taken")
	}
	a.link(true)
	pin.SetOffline(false)
	var free atomic.Bool
	answer := make(chan error, 1)
	go func() {
		err := h.afterMoves("x")
		if !free.Load() {
			err = errors.New("it did not wait")
		}
		answer <- err
	}()
	time.Sleep(200 * time.Millisecond)
	var inos []uint64
	a.spool.eachMove(func(m metadata.WaitingMove) bool { inos = append(inos, m.File.Ino); return true })
	if err := a.spool.putMoves(nil, inos...); err != nil || len(inos) != 1 {
		t.Fatal(inos, err)
	}
	time.Sleep(300 * time.Millisecond)
	free.Store(true)
	op.finish(nil)
	if err := <-answer; err != nil {
		t.Error(err)
	}
}

func (c *macClient) mkdir(name string) uint32 {
	st, _ := c.call("MKDIR "+name, &struct {
		rpc.Header
		Dir   []byte
		Name  string
		Attrs [6]uint32
	}{hdr(nfsc.NFSProc3Mkdir), c.dir(name), path.Base(name), [6]uint32{}})
	return st
}

func (c *macClient) symlink(target, name string) uint32 {
	st, _ := c.call("SYMLINK "+name, &struct {
		rpc.Header
		Dir    []byte
		Name   string
		Attrs  [6]uint32
		Target string
	}{hdr(nfsproc3Symlink), c.dir(name), path.Base(name), [6]uint32{}, target})
	return st
}

const nfsproc3Symlink = 10

// The server made the folder or the link, and the answer is lost. The program does not
// hear that its own folder exists already. The next one that wants the name does.
func TestNewFolderAfterALostAnswer(t *testing.T) {
	t.Setenv("JM_SPOOL_MKDIR", "0")
	for what, hang := range map[string]time.Duration{"the call ends soon": 200 * time.Millisecond, "after the client was told to try later": 1500 * time.Millisecond} {
		t.Run(what, func(t *testing.T) {
			a := startOfflineApp(t)
			for name, run := range map[string]func() uint32{
				"folder": func() uint32 { return a.c.mkdir("/d") },
				"link":   func() uint32 { return a.c.symlink("d", "/l") },
			} {
				a.c.log = nil
				a.calls.Store(0)
				known := a.flap(true, func() { pin.SetOffline(false) })
				if a.hang = hang; hang > time.Second { // the app says "offline" for a moment
					time.AfterFunc(300*time.Millisecond, func() { pin.SetOffline(true) })
				}
				if st := run(); st != stOK || a.calls.Load() == 0 {
					t.Errorf("%s: %d after %d calls without an answer\n%s", name, st, a.calls.Load(), strings.Join(a.c.log, "\n"))
				}
				<-known
				if st := run(); st != stExist {
					t.Errorf("%s, the next one: %d", name, st)
				}
			}
			a.link(true)
			if to, err := os.Readlink(filepath.Join(a.nas, "l")); err != nil || to != "d" {
				t.Error(to, err)
			}
			// A teammate's link with another target is not ours.
			known := a.flap(true, func() {
				_ = os.Remove(filepath.Join(a.nas, "m"))
				_ = os.Symlink("theirs", filepath.Join(a.nas, "m"))
			})
			if st := a.c.symlink("d", "/m"); st == stOK {
				t.Error("a teammate's link counts as ours")
			}
			<-known
		})
	}
}

// The call ended without an answer while the app was offline, and the link is back when
// the client tries again. What is there counts as made by the first try, but a link only
// with the same target.
func TestNewFolderWhoseFirstTryEndedOffline(t *testing.T) {
	a := startOfflineApp(t)
	jfs := &juiceFS{handler: a.srv.Handler()}
	for _, tc := range []struct {
		name, target, there string
		err                 error
		ours                bool
	}{
		{"link", "mine", "mine", syscall.EIO, true},
		{"link of a teammate", "mine", "theirs", syscall.EIO, false},
		{"link and the call timed out", "mine", "mine", errCallEnded, true},
		{"link that the server refused", "mine", "mine", syscall.EACCES, false},
		{"folder", "", "", syscall.EIO, true},
	} {
		at := filepath.Join(a.nas, tc.name)
		_ = jfs.makes(tc.name, tc.target, func(*namespaceOperation) error {
			if tc.target == "" {
				return errors.Join(os.Mkdir(at, 0o755), tc.err)
			}
			return errors.Join(os.Symlink(tc.there, at), tc.err)
		})
		if tc.target != "" && !errors.Is(tc.err, syscall.EACCES) {
			a.link(false) // no answer to that question: not known yet
			if ours, err := jfs.MadeBefore("/"+tc.name, tc.target); ours || !errors.Is(err, errFUSETimeout) {
				t.Errorf("%s, without a link: ours %v, %v", tc.name, ours, err)
			}
			a.link(true)
		}
		next := func() uint32 {
			if tc.target == "" {
				return a.c.mkdir("/" + tc.name)
			}
			return a.c.symlink(tc.target, "/"+tc.name) // to a name that is not there
		}
		want := map[bool]uint32{true: stOK, false: stExist}[tc.ours]
		if st := next(); st != want {
			t.Errorf("%s: the next try hears %d, not %d", tc.name, st, want)
		}
		if st := next(); st != stExist {
			t.Errorf("%s: the next program hears %d", tc.name, st)
		}
	}
}

// Doubt lasts past a single worker timeout (950 ms), then the server comes back and
// the rename takes 300 ms. The retry after doubt clears must get a fresh worker
// budget instead of failing with JUKEBOX on the expired initial deadline.
func TestSlowRenameAfterDoubtGetsFreshBudget(t *testing.T) {
	a := startOfflineApp(t)
	a.looksWork.Store(true)
	t.Cleanup(liveness.NoDoubt)
	a.onServer("/x", moveOld)
	a.known("x")
	slow := func(from, to string) error {
		if a.cut.Load() {
			time.Sleep(200 * time.Millisecond)
			return &os.LinkError{Op: "rename", Old: from, New: to, Err: syscall.EIO}
		}
		time.Sleep(300 * time.Millisecond)
		return os.Rename(from, to)
	}
	a.onRename.Store(&slow)
	t.Cleanup(func() { a.onRename.Store(nil) })
	pin.SetOffline(false)
	a.link(false)
	liveness.Unanswered(liveness.Now())
	known := make(chan struct{})
	time.AfterFunc(950*time.Millisecond, func() { defer close(known); a.link(true); liveness.NoDoubt() })
	a.c.log = nil
	ok := stepMove("x", "y").run(a)
	if !ok || a.c.triedAgain() {
		t.Errorf("rename after doubt with a slow server: %s", strings.Join(a.c.log, "\n"))
	}
	<-known
	a.onRename.Store(nil)
	a.online()
	a.ends(map[string][]byte{"y": moveOld})
}
