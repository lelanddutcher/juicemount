package nfs

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The volume goes away in the middle of an export. Half of a large new file on the server
// looks like a whole one to everybody else, so it goes up only with a sign of its end, as
// after a kill. A small one goes up when a COMMIT followed its last byte.
func TestHalfOfALargeNewFileNeedsASignOfItsEnd(t *testing.T) {
	const block, small, large = 1 << 20, 4 << 20, smallSpoolFinalizeBytes + 1<<20
	dated := func(a *volumeApp, _ []byte) {
		save, _ := a.spool.LookupActive("x")
		if done, err := save.setDate(time.Unix(1700000000, 0), true); !done || err != nil {
			a.t.Fatal(done, err)
		}
	}
	for what, tc := range map[string]struct {
		size   int
		commit bool
		eject  string // when somebody announced an eject: with the file "open", or "closed"
		then   func(a *volumeApp, fh []byte)
		state  VolumeState
		reason string // why it is set aside; "": it goes up
	}{
		"force":                           {size: large, state: VolumeCut, reason: cutNotFinished},
		"force after a COMMIT":            {size: large, commit: true, state: VolumeCut, reason: cutMaybeHalf},
		"force after its date":            {size: large, commit: true, then: dated, state: VolumeCut},
		"force after the end of a block":  {size: large + 100, commit: true, state: VolumeCut, reason: cutMaybeHalf}, // no sign for a large save: front_early.go
		"force, a small file":             {size: small, state: VolumeCut, reason: cutNotFinished},
		"force, a small file, closed":     {size: small, commit: true, state: VolumeCut},
		"force, 16 MiB, closed":           {size: smallSpoolFinalizeBytes, commit: true, state: VolumeCut},
		"an ordinary unmount, small":      {size: small, state: VolumeLeftCleanly},
		"an ordinary unmount":             {size: large, state: VolumeLeftCleanly},
		"the volume is there":             {size: large, state: VolumeThere},
		"force, another name at its end":  {size: large, commit: true, state: VolumeCut, then: func(a *volumeApp, _ []byte) { a.steps(stepMove("x", "y")) }},
		"force, more came after its date": {size: large, commit: true, state: VolumeCut, reason: cutNotFinished, then: func(a *volumeApp, fh []byte) { dated(a, fh); a.write(fh, large, make([]byte, block), stOK) }},

		// macOS writes all out before it refuses an eject, and ends that with a COMMIT.
		"an eject, force, small":                 {size: small, eject: "open", commit: true, state: VolumeCut, reason: cutMaybeHalf},
		"an eject, force":                        {size: large + 100, eject: "open", commit: true, state: VolumeCut, reason: cutMaybeHalf},
		"an eject, refused, small":               {size: small, eject: "open", commit: true, state: VolumeThere},
		"an eject, an ordinary unmount":          {size: small, eject: "open", commit: true, state: VolumeLeftCleanly},
		"an eject, its date, force, small":       {size: small, eject: "open", commit: true, then: dated, state: VolumeCut},
		"an eject after the close, force, small": {size: small, eject: "closed", commit: true, state: VolumeCut},
	} {
		t.Run(what, func(t *testing.T) {
			a := startVolumeApp(t)
			a.mac(VolumeUnknown) // the silence alone ends nothing while macOS does not answer
			body := patternedPayload(tc.size, 5)
			fh := a.created("x")
			for off := 0; off < len(body); off += block {
				a.write(fh, off, body[off:min(off+block, len(body))], stOK)
			}
			if tc.eject == "open" {
				a.spool.EjectAsked(time.Minute)
			}
			if tc.commit && a.c.commit(fh) != stOK {
				t.Fatal(a.c.log)
			}
			if tc.eject == "closed" {
				a.spool.EjectAsked(time.Minute)
			}
			name := "x"
			if tc.then != nil {
				tc.then(a, fh)
			}
			if what == "force, another name at its end" {
				name = "y"
			}
			closed := tc.size <= smallSpoolFinalizeBytes && tc.commit && (tc.eject != "open" || tc.then != nil)
			if !closed {
				a.spool.sweepOnce(0) // the silence comes before the news of the eject
			}
			if save, open := a.spool.LookupActive(name); !open || save.IsClosed() {
				t.Error("it ended before macOS had said whether the volume is there")
			}
			a.mac(tc.state)
			if closed { // the silence would end it without a question; the eject comes first
				a.srv.Handler().VolumeLeft(tc.state == VolumeLeftCleanly)
			}
			untilTrue(t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 && a.spool.namesToShow.empty() })
			saves, err := a.spool.FailedSaves()
			if err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(filepath.Join(a.nas, name))
			if tc.reason == "" {
				if err != nil || !bytes.Equal(got, body) || len(saves) != 0 {
					t.Errorf("the server has %d bytes (%v), and %d saves are set aside", len(got), err, len(saves))
				}
				return
			}
			if !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the server has a file of %d bytes, %v", len(got), err)
			}
			if len(saves) != 1 || saves[0].Kind != FailedKept || saves[0].LastError != tc.reason || saves[0].Size < int64(len(body)) {
				t.Errorf("set aside: %+v", saves)
			}
			if st, _ := a.c.lookup("/" + name); st == stOK {
				t.Error("its folder still shows it")
			}
		})
	}
}
