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
