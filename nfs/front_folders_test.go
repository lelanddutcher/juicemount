//go:build linux || darwin

package nfs

import (
	"bytes"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// A large save goes up in parts, into a hidden file in the folder of its name. Without a
// link somebody changed that folder before. The hidden file waits until the folder was
// compared with the server, as an upload does: the server can have it closed still, and
// the new name in it moves the server's date, which then looks like a teammate's.
func TestLargeSaveIntoAFolderThatWasChangedOffline(t *testing.T) {
	body := patternedPayload(testLarge, 1)
	for name, tc := range map[string]struct {
		before os.FileMode // of the folder on the server
		change func(a *offlineApp)
		mode   os.FileMode
	}{
		"its date":      {0o755, func(a *offlineApp) { a.setDate("d", chosenDate) }, 0o755},
		"it was closed": {0o555, func(a *offlineApp) { a.setMode("d", 0o755); a.setDate("d", chosenDate) }, 0o755},
	} {
		t.Run(name, func(t *testing.T) {
			skipRoot(t)
			eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
				a.mkdir("d", 0o755)
				a.arrives()
				a.setMode("d", tc.before)
				a.arrives()
				t.Cleanup(func() { _ = os.Chmod(filepath.Join(a.nas, "d"), 0o755) })
				nextSecond()
				a.offline()
				tc.change(a)
				var early atomic.Int32
				at := func(step string, e *SpoolEntry) {
					if step == "announced" && len(a.drainer.unreadyAbove("d/x.mov")) > 0 {
						early.Add(1)
					}
				}
				testFrontStep.Store(&at)
				// The usual look at everything that waits comes late: what the hidden file needs,
				// it asks for itself.
				a.drainer.attrsNotBefore.Store(time.Now().Add(3 * time.Second).UnixNano())
				a.online()
				fh := a.created("d/x.mov")
				a.put(fh, 0, body)
				if a.c.commit(fh) != stOK {
					t.Fatal(a.c.log)
				}
				a.arrives()
				if early.Load() != 0 {
					t.Error("the hidden file did not wait for the look at its folder")
				}
				if _, read := a.server(); !bytes.Equal(read("d/x.mov"), body) {
					t.Errorf("the server has %d bytes of the save", len(read("d/x.mov")))
				}
				if mode, date, _ := a.has("d"); mode != tc.mode || !date.Equal(chosenDate) {
					t.Errorf("the server has the folder with %o and %v, want %o and %v", mode, date, tc.mode, chosenDate)
				}
			})
		})
	}
}

// A large new file goes up in parts, and somebody ejects the volume by force in its middle.
// Nobody sees half a file under its name. The person can take the part that came, with
// what the server has of it, and after an ordinary unmount the file goes up.
func TestForcedEjectOfALargeNewFileInParts(t *testing.T) {
	for _, clean := range []bool{false, true} {
		t.Run(map[bool]string{false: "by force", true: "in the usual way"}[clean], func(t *testing.T) {
			eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
				body := patternedPayload(testLarge, 1)
				fh := a.created("x.mov")
				var stop func()
				if clean {
					stop = a.watched("x.mov", body)
				} else {
					stop = a.watched("x.mov")
				}
				a.put(fh, 0, body)
				a.movedAlready("x.mov")
				a.srv.Handler().VolumeLeft(clean)
				if clean {
					a.allSent(map[string][]byte{"x.mov": body})
					stop()
					return
				}
				untilTrue(t, "it is set aside", func() bool { a.send(); f, _ := a.spool.FailedSaves(); return len(f) == 1 })
				time.Sleep(3 * frontPoll)
				stop()
				if f, _ := a.spool.FailedSaves(); f[0].Path != "x.mov" || f[0].LastError != cutNotFinished || f[0].Size != testLarge || f[0].OnServer == 0 {
					t.Errorf("set aside: %+v", f[0])
				}
				res, err := a.spool.TakeOutKept(t.TempDir(), "Studio", keptAt)
				if err != nil {
					t.Fatal(err)
				}
				if got, err := os.ReadFile(filepath.Join(res.Folder, "x.mov")); err != nil || !bytes.Equal(got, body) {
					t.Errorf("taken out: %d bytes, %v; %+v", len(got), err, res)
				}
				a.allSent(map[string][]byte{})
			})
		})
	}
}

// The same after an eject that macOS refused: it had written all out and sent a COMMIT. The
// part does not count as the whole file, while the app runs or after a kill.
func TestARefusedEjectInALargeNewFileInParts(t *testing.T) {
	for _, kill := range []bool{false, true} {
		t.Run(map[bool]string{false: "then by force", true: "then a kill"}[kill], func(t *testing.T) {
			eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
				body := patternedPayload(testLarge, 1)
				fh := a.created("x.mov")
				stop := a.watched("x.mov")
				a.put(fh, 0, body)
				a.movedAlready("x.mov")
				a.spool.EjectAsked(time.Minute)
				if a.c.commit(fh) != stOK {
					t.Fatal(a.c.log)
				}
				if kill {
					a.stopAndStart(theStop{})
				} else {
					a.srv.Handler().VolumeLeft(false)
				}
				untilTrue(t, "it is set aside", func() bool { a.send(); f, _ := a.spool.FailedSaves(); return len(f) == 1 })
				time.Sleep(3 * frontPoll)
				stop()
				if f, _ := a.spool.FailedSaves(); f[0].Path != "x.mov" || f[0].Size != testLarge || f[0].OnServer == 0 {
					t.Errorf("set aside: %+v", f[0])
				}
			})
		})
	}
}
