//go:build linux || darwin

package nfs

import (
	"slices"
	"testing"
	"time"
)

// For the joined build only (it needs volume_there.go of #276 and save_date.go's ShownDate).

// The volume goes away by force while a large save waits for its name, with all that it
// has in its hidden file. macOS is asked before the 45 s end the save, so the half never
// gets the name: it is set aside, in the list.
func TestForcedEjectWhileASaveWaitsForItsName(t *testing.T) {
	for what, state := range map[string]VolumeState{"macOS says that it was cut": VolumeCut, "macOS does not answer": VolumeUnknown} {
		t.Run(what, func(t *testing.T) {
			noFrontSteps(t)
			a := &volumeApp{offlineApp: pauseApp(t, false)}
			a.answers()
			a.mac(VolumeThere)
			body := patternedPayload(testLarge, 1)
			stop := a.teammateSees("x.mov", body)
			fh := a.created("x.mov")
			a.committed(fh, 0, body[:testHalf])
			e := a.save("x.mov")
			silentFor(e, early)
			a.allUp(e) // the early upload asks nobody: nothing of it has a name
			a.mac(state)
			silentFor(e, nameTime)
			if state == VolumeUnknown {
				a.askedAgain()
				if e.IsClosed() {
					t.Fatal("the save ended while macOS did not say whether the volume is there")
				}
				a.mac(VolumeCut)
			}
			untilTrue(t, "the save is in the list", func() bool {
				saves, _ := a.spool.FailedSaves()
				return len(saves) == 1 && saves[0].Path == "x.mov"
			})
			if names, _ := a.server(); slices.Contains(names, "x.mov") {
				t.Error("the half file has the name")
			}
			if seen := stop(); len(seen) != 0 {
				t.Errorf("a teammate saw a file of %v bytes", seen)
			}
		})
	}
}

// The date that this Mac shows for a large save stands still while its WRITEs come
// (ShownDate). Once they have ended it is the real one, and it is the same to the
// nanosecond in the wait for the name and under the name.
func TestShownDateOfASaveThatWaitsForItsName(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(testLarge, 1)
		fh := a.created("x.mov")
		a.put(fh, 0, body)
		date := func(when string) int64 {
			at, err := a.c.v.GetAttr(fh)
			if err != nil {
				t.Fatalf("%s: %v", when, err)
			}
			return nfsDate(at.Mtime)
		}
		e := a.save("x.mov")
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		real := e.ModTime().UnixNano()
		if at := date("after the COMMIT"); at != real {
			t.Errorf("after the COMMIT that ended the WRITEs the date is %d ns from the real one", at-real)
		}
		silentFor(e, early)
		a.allUp(e)
		time.Sleep(50 * time.Millisecond)
		if at := date("in the wait for the name"); at != real {
			t.Errorf("in the wait for the name the date is %d ns from the real one", at-real)
		}
		silentFor(e, nameTime)
		untilTrue(t, "the save ends after 45 s of silence", e.IsClosed)
		a.allSent(map[string][]byte{"x.mov": body})
		_, named, err := a.c.v.Lookup("/x.mov")
		if err != nil {
			t.Fatal(err)
		}
		if at, err := a.c.v.GetAttr(named); err != nil || nfsDate(at.Mtime) != real {
			t.Errorf("under the name the date is %d ns from the real one (%v)", nfsDate(at.Mtime)-real, err)
		}
	})
}
