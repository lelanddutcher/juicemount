package nfs

import (
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/liveness"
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
			calls, back := a.calls.Load(), make(chan struct{})
			a.link(false)
			time.AfterFunc(200*time.Millisecond, func() { pin.SetOffline(true) })
			time.AfterFunc(time.Second, func() { a.link(true); pin.SetOffline(false); close(back) })
			a.c.log = nil
			if !change.run(a) {
				t.Errorf("%s: %s", change.what, strings.Join(a.c.log, "\n"))
			}
			<-back
			local := a.cl == nil && change.what == stepMove("s.tmp", "s").what // the mount has nothing to change yet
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
