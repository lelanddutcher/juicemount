package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

// The rules for a change inside a file of the server hold without a mount too. These
// tests were written for the mount; here they run on the engine without one.
func TestChangeInsideAFileWithoutAMount(t *testing.T) {
	before := folderChanges.Load()
	withoutAMount(t, map[string]func(*testing.T){
		// Rule: a write reaches the file that the program opened, and no other.
		"TestWriteThroughAnOldHandleNeverReachesAnotherFile": TestWriteThroughAnOldHandleNeverReachesAnotherFile,
		"TestWriteThroughTheHandleOfADeletedFileIsRefused":   TestWriteThroughTheHandleOfADeletedFileIsRefused,
		"TestWriteThroughAHandleOfTheSameFileWorks":          TestWriteThroughAHandleOfTheSameFileWorks,
		"TestWriteToTheVolumeOutlivesAChangedRow":            TestWriteToTheVolumeOutlivesAChangedRow,
		// Rule: the WRITEs of one file take turns.
		"TestWritesInPlaceTakeTurns":                 TestWritesInPlaceTakeTurns,
		"TestAWriteOfAClosedConnectionDoesNotRun":    TestAWriteOfAClosedConnectionDoesNotRun,
		"TestALookGetsBetweenWritesInPlace":          TestALookGetsBetweenWritesInPlace,
		"TestAWriteWaitsWhileTheLineMoves":           TestAWriteWaitsWhileTheLineMoves,
		"TestALookDoesNotWaitForAWriteInsideTheFile": TestALookDoesNotWaitForAWriteInsideTheFile,
		"TestALookHearsOfAFailure":                   TestALookHearsOfAFailure,
		"TestALookDuringAWriteKeepsTheSizeMark":      TestALookDuringAWriteKeepsTheSizeMark,
		"TestChangedFileIsNotSentAgain":              TestChangedFileIsNotSentAgain,
		"TestRefusedWriteEnds":                       TestRefusedWriteEnds,
		"TestWriteOpenedOnTheVolumeHoldsTheNewSave":  TestWriteOpenedOnTheVolumeHoldsTheNewSave,
		"TestOnlyAChangedRowIsSentAgain":             TestOnlyAChangedRowIsSentAgain,
		"TestTruncateThatArrivedReleasesTheSave":     TestTruncateThatArrivedReleasesTheSave,
		"TestRefusedWriteKnowsTheFileOfALocalNumber": TestRefusedWriteKnowsTheFileOfALocalNumber,
		// Rule: this Mac shows what the server has, with its dates.
		"TestPeerShorterVersionAfterInPlaceWrite":      TestPeerShorterVersionAfterInPlaceWrite,
		"TestPeerFileAtTheOldNameOfARenamedFolder":     TestPeerFileAtTheOldNameOfARenamedFolder,
		"TestLateRowOfOurOwnWriteDoesNotShrinkTheFile": TestLateRowOfOurOwnWriteDoesNotShrinkTheFile,
		"TestInPlaceMarkIsOfOneFile":                   TestInPlaceMarkIsOfOneFile,
		"TestTheDateComesWithTheCommitOrSoon":          TestTheDateComesWithTheCommitOrSoon,
		"TestCommitKeepsATeammatesDate":                TestCommitKeepsATeammatesDate,
		// Rule: a save that waits in the local copy, and a change in place, keep their order.
		"TestSaveInPlaceIntoTheServersFile":                TestSaveInPlaceIntoTheServersFile,
		"TestSaveInPlaceThenAnotherChange":                 TestSaveInPlaceThenAnotherChange,
		"TestCutAgainThroughAnOldHandle":                   TestCutAgainThroughAnOldHandle,
		"TestSaveInPlaceWithoutRoom":                       TestSaveInPlaceWithoutRoom,
		"TestSaveInPlaceWithAHoleAfterNoRoom":              TestSaveInPlaceWithAHoleAfterNoRoom,
		"TestSaveInPlaceSmallerAfterNoRoom":                TestSaveInPlaceSmallerAfterNoRoom,
		"TestSaveInPlaceKeepsATeammatesChange":             TestSaveInPlaceKeepsATeammatesChange,
		"TestRepeatedWriteReachesOnlyItsOwnFile":           TestRepeatedWriteReachesOnlyItsOwnFile,
		"TestRepeatedTruncateOfflineReachesOnlyItsOwnFile": TestRepeatedTruncateOfflineReachesOnlyItsOwnFile,
		"TestReplacedFileCanBeAppendedTo":                  TestReplacedFileCanBeAppendedTo,
	})
	if folderChanges.Load() == before {
		t.Error("no change went through the helper")
	}
}

// folderApp is the app over a helper whose volume is a folder, and x is a file on it.
func folderApp(t *testing.T, body []byte) (a *timeoutApp, c *macClient, fh []byte) {
	t.Helper()
	onFolderHelper.Store(true)
	defer onFolderHelper.Store(false)
	a, c = startQuietApp(t)
	return a, c, a.onVolume(c, "/x", body)
}

func (a *timeoutApp) helper() *folderHelper { return helperOf(a.srv.Handler()) }

// at runs do at the nth next call of that kind. What do returns is the answer; nil lets
// the call go on.
func (c *folderHelper) at(op string, nth int64, do func() error) {
	var n atomic.Int64
	f := func(now string) error {
		if now != op || n.Add(1) != nth {
			return nil
		}
		return do()
	}
	c.onCall.Store(&f)
}

// size is what this Mac shows for the file.
func (c *macClient) size(fh []byte) uint64 {
	c.t.Helper()
	a, err := c.v.GetAttr(fh)
	if err != nil {
		c.t.Fatal(err)
	}
	return uint64(a.Size())
}

// linkBack sets when the link came back last. The app has one such time, and a test that
// moves the times of a failure into the past must not find that of the test before it.
func (a *timeoutApp) linkBack(at time.Time) {
	n := &a.srv.Handler().namespace
	n.mu.Lock()
	defer n.mu.Unlock()
	n.linkBack = func() time.Time { return at }
}

// closed waits until the helper has no file open for writing.
func (a *timeoutApp) closed() {
	a.t.Helper()
	for end := time.Now().Add(10 * time.Second); a.helper().writing() != 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			a.t.Fatalf("the helper still has %d files open", a.helper().writing())
		}
	}
}

// The helper dies at each call of a change, before the call or after its work. The
// program sent its bytes once, and `echo >>` does not even hear of an error. So the
// change is made by the next helper, and once.
func TestAHelperThatDiesLosesNoChange(t *testing.T) {
	body := patternedPayload(9000, 3)
	a, c, fh := folderApp(t, body)
	for _, op := range []string{"lookup", "openwrite", "write", "fsync", "release", "setattr"} {
		for _, done := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, done %v", op, done), func(t *testing.T) {
				old := a.helper()
				died := make(chan struct{})
				old.at(op, 1, func() error {
					if done && op == "fsync" { // the bytes arrive, and the answer does not
						old.mu.Lock()
						for _, h := range old.files {
							_ = old.flushLocked(h.ino)
						}
						old.mu.Unlock()
					}
					if done && op == "setattr" {
						if err := os.Truncate(filepath.Join(a.dir, "nas/x"), 5000); err != nil {
							t.Error(err)
						}
					}
					again := old.die()
					close(died)
					old.onCall.Store(nil)
					time.AfterFunc(100*time.Millisecond, again)
					return io.EOF
				})
				if op == "setattr" {
					if _, err := c.v.SetAttr(fh, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true, Size: 5000}}); err != nil {
						t.Errorf("the new length: %v", err)
					}
					body = body[:5000]
				} else {
					time.Sleep(inPlaceLooks) // the next change looks at the name
					if st := c.writeOnceAt(fh, uint64(len(body)), oneLine); st != stOK {
						t.Errorf("the line: %d", st)
					}
					body = append(body, oneLine...)
				}
				select {
				case <-died:
				case <-time.After(10 * time.Second):
					t.Fatalf("no %s was made", op)
				}
				if got := a.volume("x"); !bytes.Equal(got, body) {
					t.Errorf("the server has %d bytes, want %d", len(got), len(body))
				}
				for a.helper() == nil || a.helper() == old {
					time.Sleep(5 * time.Millisecond)
				}
				if n := c.size(fh); n != uint64(len(body)) {
					t.Errorf("this Mac shows %d bytes of %d", n, len(body))
				}
			})
		}
	}
	a.closed()
}

// A helper that stays away: the program hears "try later" in time, and nothing is told
// as done. When the helper is back, the WRITE that is sent again adds the line once.
func TestAChangeWhileNoHelperIsThere(t *testing.T) {
	was := helperPatience
	helperPatience = 300 * time.Millisecond
	t.Cleanup(func() { helperPatience = was })
	body := patternedPayload(9000, 3)
	a, c, fh := folderApp(t, body)
	old := a.helper()
	again := old.die()
	for range 3 {
		start := time.Now()
		if st := c.writeOnceAt(fh, uint64(len(body)), oneLine); st != stJukebox {
			t.Errorf("a line without a helper: %d", st)
		}
		if took := time.Since(start); took > 5*time.Second {
			t.Errorf("the answer took %v", took)
		}
	}
	if got := a.volume("x"); !bytes.Equal(got, body) {
		t.Errorf("the server has %d bytes", len(got))
	}
	again()
	if n := c.size(fh); n != uint64(len(body)) {
		t.Errorf("this Mac shows %d bytes of %d", n, len(body))
	}
	if st, _ := c.call("WRITE", writeCallAt(fh, uint64(len(body)), oneLine)); st != stOK {
		t.Errorf("the line that is sent again: %d", st)
	}
	if got := a.volume("x"); !bytes.Equal(got, append(bytes.Clone(body), oneLine...)) {
		t.Errorf("the server has %d bytes after the line", len(got))
	}
	a.closed()
}

// The helper dies in the middle of a WRITE and stays away for longer than the WRITE
// waits. Nobody knows then what the server has. The next helper tells, and the WRITE that
// is sent again adds the line once.
func TestAChangeWhoseHelperStaysAway(t *testing.T) {
	was := helperPatience
	helperPatience = 300 * time.Millisecond
	t.Cleanup(func() { helperPatience = was })
	for _, op := range []string{"write", "fsync", "setattr"} {
		t.Run(op, func(t *testing.T) {
			body := patternedPayload(9000, 3)
			a, c, fh := folderApp(t, body)
			old := a.helper()
			old.at(op, 1, func() error {
				if op == "fsync" { // the bytes arrive, and the answer does not
					old.mu.Lock()
					for _, h := range old.files {
						_ = old.flushLocked(h.ino)
					}
					old.mu.Unlock()
				}
				again := old.die()
				old.onCall.Store(nil)
				time.AfterFunc(2*time.Second, again)
				return io.EOF
			})
			if op == "setattr" {
				body = body[:5000]
				if c.cutAt(fh, 5000) {
					t.Error("a new length without a helper is told as done")
				}
				for end := time.Now().Add(15 * time.Second); !c.cutAt(fh, 5000); time.Sleep(50 * time.Millisecond) { // sent again
					if time.Now().After(end) {
						t.Fatal("the new length is never taken")
					}
				}
			} else {
				if st := c.writeOnceAt(fh, uint64(len(body)), oneLine); st != stJukebox {
					t.Errorf("a line without a helper: %d", st)
				}
				if st, _ := c.call("WRITE", writeCallAt(fh, uint64(len(body)), oneLine)); st != stOK {
					t.Errorf("the line that is sent again: %d", st)
				}
				body = append(body, oneLine...)
			}
			if got := a.volume("x"); !bytes.Equal(got, body) {
				t.Errorf("the server has %d bytes, want %d", len(got), len(body))
			}
			if n := c.size(fh); n != uint64(len(body)) {
				t.Errorf("this Mac shows %d bytes of %d", n, len(body))
			}
			a.closed()
		})
	}
}

// A teammate puts a new file at the name while the helper is away, and deletes the old one
// or moves it. The change of the old file does not reach the new one, however the helper
// died, and a change that is refused is in neither file.
func TestAChangeAfterTheHelperDiedStaysOutOfATeammatesFile(t *testing.T) {
	for _, moved := range []bool{false, true} {
		for _, op := range []string{"openwrite", "write", "fsync"} {
			t.Run(fmt.Sprintf("%s, moved %v", op, moved), func(t *testing.T) {
				ours, theirs := patternedPayload(9000, 3), patternedPayload(20000, 4)
				a, c, fh := folderApp(t, ours)
				old := a.helper()
				old.at(op, 1, func() error {
					again := old.die()
					old.onCall.Store(nil)
					if moved {
						if err := os.Rename(filepath.Join(a.dir, "nas/x"), filepath.Join(a.dir, "nas/x.old")); err != nil {
							t.Error(err)
						}
					}
					a.replaceThere("x", theirs)
					time.AfterFunc(50*time.Millisecond, again)
					return io.EOF
				})
				if st := c.write(fh, oneLine); st == stOK {
					t.Error("the change of the old file is told as done")
				}
				if got := a.volume("x"); !bytes.Equal(got, theirs) {
					t.Errorf("the teammate's file has %d bytes, want %d", len(got), len(theirs))
				}
				if got := a.volume("x.old"); moved && !bytes.Equal(got, ours) {
					t.Errorf("the refused change is in the old file")
				}
				a.own("x").finish(nil) // the name is usable again
				a.closed()
			})
		}
	}
}

// The server refuses a change: the program hears it, this Mac shows what the server has,
// and the next change of the same file works.
func TestAChangeThatTheServerRefuses(t *testing.T) {
	body := patternedPayload(9000, 3)
	a, c, fh := folderApp(t, body)
	for _, op := range []string{"write", "fsync", "setattr"} {
		for _, no := range []syscall.Errno{syscall.EIO, syscall.ENOSPC} {
			a.helper().at(op, 1, func() error {
				if op == "fsync" { // JuiceFS gives up the bytes
					a.helper().mu.Lock()
					for _, h := range a.helper().files {
						h.pending = nil
					}
					a.helper().mu.Unlock()
				}
				return no
			})
			if op == "setattr" {
				if c.cutAt(fh, 100) {
					t.Errorf("%s, %v: the new length is told as done", op, no)
				}
			} else if st := c.writeOnceAt(fh, uint64(len(body)), oneLine); st == stOK {
				t.Errorf("%s, %v: the line is told as done", op, no)
			}
			if got := a.volume("x"); !bytes.Equal(got, body) {
				t.Errorf("%s, %v: the server has %d bytes, want %d", op, no, len(got), len(body))
			}
			if n := c.size(fh); n != uint64(len(body)) {
				t.Errorf("%s, %v: this Mac shows %d bytes, the server has %d", op, no, n, len(body))
			}
			if st, _ := c.call("WRITE", writeCallAt(fh, uint64(len(body)), oneLine)); st != stOK {
				t.Errorf("%s, %v: the next line: %d", op, no, st)
			}
			body = append(body, oneLine...)
			if got := a.volume("x"); !bytes.Equal(got, body) {
				t.Errorf("%s, %v: the server has %d bytes after the next line, want %d", op, no, len(got), len(body))
			}
		}
	}
	a.closed()
}

// JuiceFS keeps the error of a write until the file is closed. So after a failed write
// the file is closed before anybody looks at it or opens it again. A close that takes
// long does not hold the program.
func TestAFailedWriteIsClosedBeforeTheNextLook(t *testing.T) {
	for _, tc := range []struct {
		name  string
		takes time.Duration
	}{{"a close as usual", 100 * time.Millisecond}, {"a close that takes long", 3 * time.Second}} {
		t.Run(tc.name, func(t *testing.T) {
			body := patternedPayload(9000, 3)
			a, c, fh := folderApp(t, body)
			var failed, closed atomic.Bool
			var early atomic.Int64
			f := func(op string) error {
				switch {
				case op == "fsync" && !failed.Swap(true):
					return syscall.EIO
				case op == "release" && failed.Load() && !closed.Load():
					time.Sleep(tc.takes)
					closed.Store(true)
				case failed.Load() && !closed.Load():
					early.Add(1)
				}
				return nil
			}
			a.helper().onCall.Store(&f)
			start := time.Now()
			if st := c.writeOnceAt(fh, uint64(len(body)), oneLine); st == stOK {
				t.Error("the line is told as done")
			}
			took := time.Since(start)
			if tc.takes < dropWait {
				if n := early.Load(); n != 0 || !closed.Load() {
					t.Errorf("%d calls came before the close of the file; closed: %v", n, closed.Load())
				}
			} else if took > dropWait+time.Second {
				t.Errorf("the program waited %v for the close", took)
			}
			a.closed()
		})
	}
}

// All lanes of the helper are taken for a moment, by uploads for example. That is no
// error: nothing was sent yet.
func TestAChangeWaitsForABusyHelper(t *testing.T) {
	body := patternedPayload(9000, 3)
	a, c, fh := folderApp(t, body)
	var busy sync.Map
	f := func(op string) error {
		n, _ := busy.LoadOrStore(op, new(atomic.Int64))
		if n.(*atomic.Int64).Add(1) <= 3 {
			return enginehost.ErrNoPlace
		}
		return nil
	}
	a.helper().onCall.Store(&f)
	if st := c.writeOnceAt(fh, uint64(len(body)), oneLine); st != stOK {
		t.Errorf("the line: %d", st)
	}
	if !c.cutAt(fh, 9001) {
		t.Error("the new length is refused")
	}
	if got := a.volume("x"); !bytes.Equal(got, append(body, oneLine[0])) {
		t.Errorf("the server has %d bytes", len(got))
	}
	a.closed()
}

// The server does not answer a flush. The program hears "try later" at the limit, the
// next WRITE gets its turn, and the one that is sent again adds the line once.
func TestAFlushWithoutAnAnswerEnds(t *testing.T) {
	was := inPlaceTimeout
	inPlaceTimeout = 500 * time.Millisecond
	t.Cleanup(func() { inPlaceTimeout = was })
	body := patternedPayload(9000, 3)
	a, c, fh := folderApp(t, body)
	a.helper().at("fsync", 1, func() error { time.Sleep(inPlaceTimeout + 100*time.Millisecond); return syscall.ETIMEDOUT })
	if st := c.writeOnceAt(fh, uint64(len(body)), oneLine); st != stJukebox {
		t.Errorf("a line without an answer: %d", st)
	}
	// The bytes arrive late, with the close of the file, and the feed tells of them.
	a.closed()
	info, err := os.Stat(filepath.Join(a.dir, "nas/x"))
	if err != nil {
		t.Fatal(err)
	}
	a.feedRow("x", inodeOnVolume(info))
	if st, _ := c.call("WRITE", writeCallAt(fh, uint64(len(body)), oneLine)); st != stOK {
		t.Errorf("the line that is sent again: %d", st)
	}
	if got := a.volume("x"); !bytes.Equal(got, append(bytes.Clone(body), oneLine...)) {
		t.Errorf("the server has %d bytes", len(got))
	}
	a.closed()
}

// Each round trip to a far server takes 0.2 s. The depth of the folder must not count.
func TestALineCostsFewRoundTrips(t *testing.T) {
	oldLooks := inPlaceLooks
	inPlaceLooks = 10 * time.Second // CI VM pauses must not expire the per-request look cache mid-RPC
	t.Cleanup(func() { inPlaceLooks = oldLooks })
	a, c, _ := folderApp(t, []byte("1"))
	deep := "/"
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		if _, err := c.v.Mkdir(filepath.Join(deep, name), 0o755); err != nil {
			t.Fatal(err)
		}
		deep = filepath.Join(deep, name)
	}
	target := filepath.Join(deep, "file")
	fh := a.onVolume(c, target, []byte("1"))
	// Wait for the async startup stage sweep and the finished upload's namespace op
	// to settle so background helper calls cannot add a spurious trip during the loop.
	untilTrue(t, "startup stage sweep done", func() bool { return a.drainer.sweep.done.Load() })
	a.own(target[1:]).finish(nil)
	a.closed()
	snap := func() map[string]int64 {
		m := map[string]int64{}
		a.helper().calls.Range(func(op, v any) bool {
			if op != "write" { // it goes no further than the helper
				m[op.(string)] = v.(*atomic.Int64).Load()
			}
			return true
		})
		return m
	}
	before := snap()
	for i := range uint64(10) {
		if st, _ := c.call("WRITE", writeCallAt(fh, 1+i*uint64(len(oneLine)), oneLine)); st != stOK {
			t.Fatal(st)
		}
	}
	after := snap()
	var n int64
	delta := map[string]int64{}
	for op, v := range after {
		if d := v - before[op]; d != 0 {
			delta[op] = d
			n += d
		}
	}
	if n > 50 { // look, open, flush, close, look
		t.Errorf("10 lines took %d trips (%v)", n, delta)
	}
	if want := append([]byte("1"), bytes.Repeat(oneLine, 10)...); !bytes.Equal(a.volume(target), want) {
		t.Error("the server has other bytes")
	}
}

// The look at the name and the open are one trip: they run at the same time.
func TestAFileIsOpenedWhileItsNameIsLookedAt(t *testing.T) {
	a, c, fh := folderApp(t, []byte("1"))
	opens := make(chan struct{})
	var once, look sync.Once
	alone := false
	f := func(op string) error {
		switch op {
		case "openwrite":
			once.Do(func() { close(opens) })
		case "lookup":
			look.Do(func() {
				select {
				case <-opens:
				case <-time.After(10 * time.Second):
					alone = true
				}
			})
		}
		return nil
	}
	a.helper().onCall.Store(&f)
	if st, _ := c.call("WRITE", writeCallAt(fh, 1, oneLine)); st != stOK || alone {
		t.Errorf("the line: %d; the open waited for the look: %v", st, alone)
	}
	a.closed()
}

// What the helper says about a file that went away, or about a server that is slow, has
// the same answer as with the mount.
func TestAnswersOfAHelperInTheMiddleOfAChange(t *testing.T) {
	body := patternedPayload(9000, 3)
	for _, tc := range []struct {
		name, op string
		do       func(a *timeoutApp) error
		want     uint32
	}{
		{"deleted before the bytes", "write", func(a *timeoutApp) error { _ = os.Remove(filepath.Join(a.dir, "nas/x")); return syscall.EBADF }, stIO},
		{"deleted before the flush", "fsync", func(a *timeoutApp) error { _ = os.Remove(filepath.Join(a.dir, "nas/x")); return syscall.ENOENT }, stIO},
		{"the server is slow", "fsync", func(*timeoutApp) error { return syscall.ETIMEDOUT }, stJukebox},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, c, fh := folderApp(t, body)
			a.helper().at(tc.op, 1, func() error { return tc.do(a) })
			if st := c.writeOnceAt(fh, 9000, oneLine); st != tc.want {
				t.Errorf("the line: %d, want %d", st, tc.want)
			}
			a.own("x").finish(nil)
			a.closed()
		})
	}
}

// A teammate moves the folder away and puts another file at the name in it. This Mac still
// has the old list, and the number of the folder leads to the moved one. The line does not
// go into the other file. When the teammate put the first file back at its old path, the
// line goes there.
func TestAChangeInAFolderThatWasMovedAway(t *testing.T) {
	for _, back := range []bool{false, true} {
		t.Run(fmt.Sprintf("back %v", back), func(t *testing.T) {
			a, c, _ := folderApp(t, []byte("1"))
			if _, err := c.v.Mkdir("/d", 0o755); err != nil {
				t.Fatal(err)
			}
			ours, theirs := patternedPayload(9000, 3), patternedPayload(20000, 4)
			fh := a.onVolume(c, "/d/x", ours)
			nas := func(name string) string { return filepath.Join(a.dir, "nas", name) }
			err := errors.Join(os.Rename(nas("d"), nas("e")), os.Rename(nas("e/x"), nas("x.old")))
			if back {
				err = errors.Join(err, os.Mkdir(nas("d"), 0o755), os.Rename(nas("x.old"), nas("d/x")))
			}
			if err != nil {
				t.Fatal(err)
			}
			a.replaceThere("e/x", theirs)
			time.Sleep(inPlaceLooks)
			c.end = time.Now().Add(2 * time.Second)
			st, _ := c.call("WRITE", writeCallAt(fh, 9000, oneLine))
			if (st == stOK) != back {
				t.Errorf("the line: %d", st)
			}
			if got := a.volume("d/x"); back && !bytes.Equal(got, append(ours, oneLine...)) {
				t.Errorf("the file has %d bytes after the line", len(got))
			}
			if got := a.volume("e/x"); !bytes.Equal(got, theirs) {
				t.Errorf("the other file has %d bytes, want %d", len(got), len(theirs))
			}
		})
	}
}

// The helper is away for longer than settleGrace after a WRITE lost it. Each try gets
// "try later", never an error, and the next helper takes the line. A helper that never
// comes back ends that after refusedRunLimit.
func TestAWriteOutlivesALongTimeWithoutAHelper(t *testing.T) {
	was, line0 := helperPatience, writeTurnPatience
	helperPatience, writeTurnPatience = 200*time.Millisecond, 200*time.Millisecond
	t.Cleanup(func() { helperPatience, writeTurnPatience = was, line0 })
	for _, never := range []bool{false, true} {
		t.Run(fmt.Sprintf("never back %v", never), func(t *testing.T) {
			body := patternedPayload(9000, 3)
			a, c, fh := folderApp(t, body)
			a.linkBack(time.Time{})
			old := a.helper()
			var again func()
			old.at("write", 1, func() error { again = old.die(); return io.EOF })
			line := func() uint32 { return c.writeOnceAt(fh, 9000, oneLine) }
			if st := line(); st != stJukebox {
				t.Fatalf("the WRITE that lost its helper: %d", st)
			}
			earlier := func(by time.Duration) (moved int) {
				h := a.srv.Handler()
				h.namespace.mu.Lock()
				defer h.namespace.mu.Unlock()
				for op := range h.namespace.active {
					if op.failed {
						op.failedAt = op.failedAt.Add(-by)
						if !op.backAt.IsZero() {
							op.backAt = op.backAt.Add(-by)
						}
						moved++
					}
				}
				return moved
			}
			if earlier(settleGrace+time.Second) == 0 {
				t.Fatal("no name is held")
			}
			if never {
				earlier(refusedRunLimit)
				a.linkBack(time.Now().Add(-refusedRunLimit + time.Minute)) // an outage ended later than that
				if st := line(); st != stJukebox {
					t.Errorf("a line 9 minutes after an outage: %d, want try later", st)
				}
				a.linkBack(time.Now().Add(-refusedRunLimit))
				if st := line(); st != stIO {
					t.Errorf("a line %v after the helper died: %d, want an error", refusedRunLimit, st)
				}
			} else {
				for range 2 {
					if st := line(); st != stJukebox {
						t.Errorf("a line while no helper is there: %d, want try later", st)
					}
					earlier(settleGrace + time.Second)
				}
				if err := a.srv.Handler().namespace.refusal("x"); !errors.Is(err, errFUSETimeout) {
					t.Errorf("a rename over the file while no helper is there: %v, want try later", err)
				}
			}
			again()
			st := line()
			for end := time.Now().Add(15 * time.Second); st != stOK && time.Now().Before(end) && (st == stJukebox || never); st = line() {
				time.Sleep(100 * time.Millisecond)
			}
			if st != stOK {
				t.Errorf("the line after the next helper came: %d", st)
			}
			if got := a.volume("x"); !bytes.Equal(got, append(bytes.Clone(body), oneLine...)) {
				t.Errorf("the server has %d bytes after the line", len(got))
			}
			a.closed()
		})
	}
}

// The app quits, or the volume is ejected, while a WRITE waits for a helper: the wait ends.
func TestTheWaitForAHelperEndsWithTheEngine(t *testing.T) {
	a, _, _ := folderApp(t, patternedPayload(9000, 3))
	eng := a.srv.Handler().engine.(*DirectEngine)
	f, err := (&juiceFS{handler: a.srv.Handler()}).openInPlace("x")
	if err != nil {
		t.Fatal(err)
	}
	a.helper().die()
	time.AfterFunc(300*time.Millisecond, func() { _ = eng.Close() })
	start := time.Now()
	if _, err := f.WriteAt(oneLine, 9000); err == nil {
		t.Error("a line without an engine was written")
	}
	if took := time.Since(start); took > helperPatience/2 {
		t.Errorf("the WRITE waited %v after the engine was closed", took)
	}
	if eng.lost(io.EOF) {
		t.Error("a call that the end of the engine cut waits for the next helper")
	}
	f.close()
}

// A teammate put a link in the place of the file. Nothing is opened, neither the link nor
// the file that it leads to.
func TestALinkIsNotOpenedToWriteInside(t *testing.T) {
	a, _, _ := folderApp(t, patternedPayload(9000, 3))
	at := filepath.Join(a.dir, "nas", "x")
	if err := errors.Join(os.Rename(at, at+".old"), os.Symlink("x.old", at)); err != nil {
		t.Fatal(err)
	}
	h := a.srv.Handler()
	if err := h.store.Delete("x"); err != nil { // the list does not know a number to open ahead
		t.Fatal(err)
	}
	before := a.helper().count("openwrite")
	if f, err := (&juiceFS{handler: h}).openInPlace("x"); err == nil {
		f.close()
		t.Error("a link was opened for a change inside a file")
	}
	if n := a.helper().count("openwrite") - before; n != 0 {
		t.Errorf("the helper was asked %d times to open the link", n)
	}
}

// One change that gets no answer ends, and the answer is "try later".
func TestOneChangeHasALimit(t *testing.T) {
	was := inPlaceTimeout
	inPlaceTimeout = 500 * time.Millisecond
	t.Cleanup(func() { inPlaceTimeout = was })
	a, _, _ := folderApp(t, patternedPayload(9000, 3))
	f, err := (&juiceFS{handler: a.srv.Handler()}).openInPlace("x")
	if err != nil {
		t.Fatal(err)
	}
	defer f.close()
	// Without a limit the change is sent once more, and that try works.
	a.helper().at("fsync", 1, func() error { time.Sleep(2 * inPlaceTimeout); return io.EOF })
	if _, err := f.WriteAt(oneLine, 9000); !errors.Is(err, errFUSETimeout) {
		t.Errorf("a change without an answer: %v, want try later", err)
	}
}

// A teammate moves the folder with the open file away and makes a new folder with a new
// file at the old path. The line goes into the file that the program opened, as on a disk
// of this Mac, and never into the new one. (With a mount it is refused.)
func TestALineFollowsTheOpenFileIntoAMovedFolder(t *testing.T) {
	a, c, _ := folderApp(t, []byte("1"))
	if _, err := c.v.Mkdir("/d", 0o755); err != nil {
		t.Fatal(err)
	}
	ours, theirs := patternedPayload(9000, 3), patternedPayload(20000, 4)
	fh := a.onVolume(c, "/d/x", ours)
	nas := func(name string) string { return filepath.Join(a.dir, "nas", name) }
	if err := errors.Join(os.Rename(nas("d"), nas("e")), os.Mkdir(nas("d"), 0o755)); err != nil {
		t.Fatal(err)
	}
	a.replaceThere("d/x", theirs)
	time.Sleep(inPlaceLooks)
	if st, _ := c.call("WRITE", writeCallAt(fh, 9000, oneLine)); st != stOK {
		t.Errorf("the line: %d", st)
	}
	if got := a.volume("e/x"); !bytes.Equal(got, append(ours, oneLine...)) {
		t.Errorf("the open file has %d bytes after the line", len(got))
	}
	if got := a.volume("d/x"); !bytes.Equal(got, theirs) {
		t.Errorf("the teammate's new file has %d bytes, want %d", len(got), len(theirs))
	}
}

// One program writes, cuts, writes and makes longer; a teammate changes the start of the
// same file between the steps. Everything ends in the order of the program, and another
// open file sees each step at once.
func TestChangesInsideAFileEndInOrder(t *testing.T) {
	want := patternedPayload(300<<10, 3)
	a, c, fh := folderApp(t, want)
	theirs := patternedPayload(1000, 9)
	hole := false // a read of a part that is made longer waits for its bytes (inplace_contig.go)
	write := func(off int, body []byte) func() bool {
		return func() bool {
			want = append(want[:min(off, len(want))], append(make([]byte, max(0, off-len(want))), append(bytes.Clone(body), want[min(len(want), off+len(body)):]...)...)...)
			hole = false
			st, _ := c.call("WRITE", writeCallAt(fh, uint64(off), body))
			return st == stOK
		}
	}
	size := func(n int) func() bool {
		return func() bool {
			hole = n > len(want)
			want = append(want[:min(n, len(want))], make([]byte, max(0, n-len(want)))...)
			return c.cutAt(fh, uint64(n))
		}
	}
	for i, step := range []func() bool{
		write(300<<10, oneLine), write(150<<10, theirs), size(100 << 10), write(100<<10, oneLine),
		size(200 << 10), write(100<<10+len(oneLine), patternedPayload(100<<10-len(oneLine), 5)), write(7000, theirs),
	} {
		f, err := os.OpenFile(filepath.Join(a.dir, "nas/x"), os.O_WRONLY, 0) // a teammate
		if err == nil {
			_, err = f.WriteAt([]byte{byte(i)}, int64(i))
			_ = f.Close()
		}
		if err != nil {
			t.Fatal(err)
		}
		want[i] = byte(i)
		if !step() {
			t.Fatalf("step %d: %s", i, c.log[len(c.log)-1])
		}
		if got := a.volume("x"); !bytes.Equal(got, want) {
			t.Errorf("step %d: the server has %d bytes, want %d", i, len(got), len(want))
		}
		if hole {
			continue
		}
		if n, got, err := c.read("/x"); err != nil || n != int64(len(want)) || !bytes.Equal(got, want) {
			t.Errorf("step %d: this Mac shows %d bytes and reads %d of %d: %v", i, n, len(got), len(want), err)
		}
	}
	a.closed()
}

// A program asks for whole pages, so it asks for more than a small file has: that is
// the end of the file, not a helper that is away.
func TestAReadPastTheEndOfASmallFileEnds(t *testing.T) {
	for _, size := range []int{1, 9000, 32767} {
		want := patternedPayload(size, 3)
		_, c, fh := folderApp(t, want)
		c.end = time.Now().Add(2 * time.Second)
		for _, at := range []int{0, size / 2, size, size + 4096} {
			st, reply := c.call("READ", &struct {
				rpc.Header
				FH     []byte
				Offset uint64
				Count  uint32
			}{hdr(nfsc.NFSProc3Read), fh, uint64(at), 32768})
			if st != stOK {
				t.Errorf("a read at %d of %d bytes: %s", at, size, c.log[len(c.log)-1])
				continue
			}
			var ok struct {
				Has   bool       `xdr:"union"`
				Attr  nfsc.Fattr `xdr:"unioncase=1"`
				Count uint32
				EOF   uint32
				Data  []byte
			}
			if err := xdr.Read(reply, &ok); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(ok.Data, want[min(at, size):]) || ok.EOF == 0 {
				t.Errorf("a read at %d of %d bytes: got %d bytes, end %d", at, size, len(ok.Data), ok.EOF)
			}
		}
	}
}

// A database: one program reads and changes pages of a file and makes it longer, and the
// helper dies at any call. Each answer has the bytes and the size of the last change, and
// none is an error: a database would call its file damaged.
func TestReadsAndChangesWhileHelpersDie(t *testing.T) {
	const page = 4096
	want := patternedPayload(20*page, 3)
	a, c, fh := folderApp(t, want)
	r := rand.New(rand.NewPCG(1, 2))
	var dead atomic.Int64
	arm := func() {
		old := a.helper()
		if old == nil || old.onCall.Load() != nil {
			return
		}
		left := atomic.Int64{}
		left.Store(int64(1 + r.IntN(25)))
		f := func(string) error {
			if left.Add(-1) != 0 {
				return nil
			}
			dead.Add(1)
			again := old.die()
			old.onCall.Store(nil)
			time.AfterFunc(60*time.Millisecond, again)
			return io.EOF
		}
		old.onCall.Store(&f)
	}
	for i := range 600 {
		arm()
		at := r.IntN(len(want)/page + 1)
		if i%3 == 0 {
			body := patternedPayload(page, byte(i))
			if st, _ := c.call("WRITE", writeCallAt(fh, uint64(at*page), body)); st != stOK {
				t.Fatalf("change %d of page %d: %s", i, at, c.log[len(c.log)-1])
			}
			want = append(want[:at*page:at*page], append(body, want[min(len(want), (at+1)*page):]...)...)
			continue
		}
		at = min(at, len(want)/page-1)
		st, reply := c.call("READ", &struct {
			rpc.Header
			FH     []byte
			Offset uint64
			Count  uint32
		}{hdr(nfsc.NFSProc3Read), fh, uint64(at * page), page})
		if st != stOK {
			t.Fatalf("read %d of page %d: %s", i, at, c.log[len(c.log)-1])
		}
		var ok struct {
			Has   bool       `xdr:"union"`
			Attr  nfsc.Fattr `xdr:"unioncase=1"`
			Count uint32
			EOF   uint32
			Data  []byte
		}
		if err := xdr.Read(reply, &ok); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(ok.Data, want[at*page:(at+1)*page]) {
			t.Errorf("read %d of page %d of %d: %d bytes, others; %d helpers died so far", i, at, len(want)/page, len(ok.Data), dead.Load())
		}
		if ok.Has && ok.Attr.Size() != int64(len(want)) {
			t.Errorf("read %d says that the file has %d bytes of %d", i, ok.Attr.Size(), len(want))
		}
	}
	if dead.Load() < 10 {
		t.Errorf("only %d helpers died", dead.Load())
	}
	if got := a.volume("x"); !bytes.Equal(got, want) {
		t.Errorf("the server has %d bytes, want %d", len(got), len(want))
	}
	// A helper that never comes back is an error at last.
	for a.helper() == nil {
		time.Sleep(5 * time.Millisecond)
	}
	a.helper().onCall.Store(nil)
	a.helper().die()
	eng := a.srv.Handler().engine.(*DirectEngine)
	if _, err := eng.StatFS(context.Background()); !eng.restarts(err) {
		t.Errorf("no helper is there for a moment: %v", err)
	}
	eng.awayAt.Add(-int64(blipParkWindow))
	if _, err := eng.StatFS(context.Background()); eng.restarts(err) {
		t.Errorf("no helper came: %v", err)
	}
}

// A teammate replaces the file while this Mac writes inside it, and no news of it comes.
// The first WRITE hears of it. The WRITEs behind it end too: "try later" without an end
// would hang the program.
func TestWritesBehindATeammatesNewFileEnd(t *testing.T) {
	for _, mount := range []bool{true, false} {
		t.Run(map[bool]string{true: "fuse", false: "direct"}[mount], func(t *testing.T) {
			onFolderHelper.Store(!mount)
			defer onFolderHelper.Store(false)
			a, c := startQuietApp(t)
			fh := a.onVolume(c, "/x", patternedPayload(9000, 3))
			theirs := patternedPayload(20000, 4)
			var once sync.Once
			a.srv.Handler().testAfterInPlaceMutation = func(string, string) { once.Do(func() { a.replaceThere("x", theirs) }) }
			if st := c.writeOnceAt(fh, 9000, oneLine); st == stOK {
				t.Error("the first WRITE is told as done")
			}
			start := time.Now()
			c.end = start.Add(40 * time.Second)
			if st, _ := c.call("WRITE", writeCallAt(fh, 9100, oneLine)); st == stOK || st == stJukebox {
				t.Errorf("the next WRITE: %d", st)
			}
			t.Logf("the next WRITE ended after %v: %s", time.Since(start).Round(time.Millisecond), c.log[len(c.log)-1])
			if got := a.volume("x"); !bytes.Equal(got, theirs) {
				t.Errorf("the teammate's file has %d bytes, want %d", len(got), len(theirs))
			}
		})
	}
}
