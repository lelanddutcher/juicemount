package nfs

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
)

// whereItEnds waits for the uploads and says where the save "x" is.
func whereItEnds(t *testing.T, a *volumeApp) (onServer int, listed []string) {
	t.Helper()
	untilTrue(t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 && a.spool.namesToShow.empty() })
	saves, err := a.spool.FailedSaves()
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range saves {
		listed = append(listed, s.LastError)
	}
	got, err := os.ReadFile(filepath.Join(a.nas, "x"))
	if errors.Is(err, os.ErrNotExist) {
		return -1, listed
	}
	return len(got), listed
}

// macOS asks the other programs for up to ten seconds after the announcement of an eject. A
// save that begins in that time is no more finished by a COMMIT than one that was open.
func TestASaveBegunWhileTheVolumeIsEjected(t *testing.T) {
	const small, large = 3_000_000, smallSpoolFinalizeBytes + 1<<20 + 100 // a part of a file, as far as its program came
	for what, tc := range map[string]struct {
		begun string // when the program made the file: "before" or "after" the announcement
		force bool
		size  int
	}{
		"open at the announcement, refused":               {begun: "before", size: small},
		"open at the announcement, then force":            {begun: "before", force: true, size: small},
		"large, open at the announcement, then force":     {begun: "before", force: true, size: large},
		"begun after the announcement, refused":           {begun: "after", size: small},
		"begun after the announcement, then force":        {begun: "after", force: true, size: small},
		"large, begun after the announcement, then force": {begun: "after", force: true, size: large},
		"large, begun after the announcement, refused":    {begun: "after", size: large},
	} {
		t.Run(what, func(t *testing.T) {
			size := tc.size
			a := startVolumeApp(t)
			a.mac(VolumeUnknown) // the hold of 30 s: the volume is "not known"
			body := patternedPayload(size, 5)
			var fh []byte
			begin := func() {
				fh = a.created("x")
				for off := 0; off < len(body); off += 1 << 20 {
					a.write(fh, off, body[off:min(off+1<<20, len(body))], stOK)
				}
			}
			if tc.begun == "before" {
				begin()
			}
			a.spool.EjectAsked(time.Minute)
			if tc.begun == "after" {
				begin()
			}
			if a.c.commit(fh) != stOK { // macOS writes all out before it refuses
				t.Fatal(a.c.log)
			}
			if !tc.force {
				a.spool.sweepOnce(0) // the silence, inside the hold
				if save, open := a.spool.LookupActive("x"); !open || save.IsClosed() {
					t.Errorf("the save ended inside the hold: its program has the file open, and others see %d bytes as a finished file", size)
				}
				return
			}
			a.mac(VolumeCut)
			a.srv.Handler().VolumeLeft(false)
			onServer, listed := whereItEnds(t, a)
			if onServer >= 0 || len(listed) != 1 || listed[0] != cutMaybeHalf {
				t.Errorf("after the forced eject the server has %d bytes (-1: no file) and the list has %q; want no file, and the save in the list", onServer, listed)
			}
		})
	}
}

// The record on this Mac outlives the app. It must not say that a program asked for a COMMIT
// that can be macOS's own: that is the sign by which the next start uploads a new file.
func TestAKillAfterARefusedEject(t *testing.T) {
	for what, tc := range map[string]struct {
		size int
		kill bool
	}{
		"small, force while the app runs":     {size: 3_000_000},
		"large, force while the app runs":     {size: smallSpoolFinalizeBytes + 1<<20 + 100},
		"small, the app is killed, then gone": {size: 3_000_000, kill: true},
		"large, the app is killed, then gone": {size: smallSpoolFinalizeBytes + 1<<20 + 100, kill: true},
	} {
		t.Run(what, func(t *testing.T) {
			a := startVolumeApp(t)
			a.mac(VolumeUnknown)
			body := patternedPayload(tc.size, 5)
			fh := a.created("x")
			for off := 0; off < len(body); off += 1 << 20 {
				a.write(fh, off, body[off:min(off+1<<20, len(body))], stOK)
			}
			a.spool.EjectAsked(time.Minute)
			if a.c.commit(fh) != stOK { // macOS writes all out before it refuses
				t.Fatal(a.c.log)
			}
			a.spool.sweepOnce(0)
			if save, open := a.spool.LookupActive("x"); !open || save.IsClosed() {
				t.Fatal("the save ended inside the hold")
			}
			if tc.kill {
				a.stopAndStart(theStop{}) // a crash or a kill; the volume is gone at the next start
				a.answers()
			} else {
				a.mac(VolumeCut)
				a.srv.Handler().VolumeLeft(false)
			}
			onServer, listed := whereItEnds(t, a)
			if onServer >= 0 || len(listed) != 1 {
				t.Errorf("the server has %d bytes (-1: no file) and the list has %q; want no file, and the save in the list", onServer, listed)
			}
		})
	}
}

// A save over a file of the server that begins after the announcement, and one that gets
// another name after it.
func TestOtherSavesWhileTheVolumeIsEjected(t *testing.T) {
	t.Run("over a file of the server, begun after the announcement, then force", func(t *testing.T) {
		a := startVolumeApp(t)
		a.mac(VolumeUnknown)
		a.spool.EjectAsked(time.Minute)
		fh := a.half("x")
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.spool.sweepOnce(0)
		if save, open := a.spool.LookupActive("x"); !open || save.IsClosed() {
			t.Fatal("the save ended inside the hold")
		}
		a.mac(VolumeCut)
		a.srv.Handler().VolumeLeft(false)
		a.kept("x", cutMaybeHalf, len(a.part), a.old)
	})
	t.Run("open at the announcement, another name after it, then force", func(t *testing.T) {
		a := startVolumeApp(t)
		a.mac(VolumeUnknown)
		body := patternedPayload(3_000_000, 5)
		fh := a.created("x")
		for off := 0; off < len(body); off += 1 << 20 {
			a.write(fh, off, body[off:min(off+1<<20, len(body))], stOK)
		}
		a.spool.EjectAsked(time.Minute)
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.steps(stepMove("x", "y"))
		a.spool.sweepOnce(0)
		if save, open := a.spool.LookupActive("y"); !open || save.IsClosed() {
			t.Fatal("the save ended inside the hold")
		}
		a.mac(VolumeCut)
		a.srv.Handler().VolumeLeft(false)
		untilTrue(t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 && a.spool.namesToShow.empty() })
		saves, err := a.spool.FailedSaves()
		_, onServer := os.Stat(filepath.Join(a.nas, "y"))
		if err != nil || len(saves) != 1 || !errors.Is(onServer, os.ErrNotExist) {
			t.Errorf("the list has %+v (%v), the server: %v", saves, err, onServer)
		}
	})
}

// The eject is over when it has had its time, or when somebody says so, and a COMMIT counts
// again. A second announcement does not make the time of the first one shorter.
func TestAnEjectIsOver(t *testing.T) {
	a := startVolumeApp(t)
	a.mac(VolumeThere)
	a.spool.EjectAsked(time.Hour)
	a.spool.EjectAsked(time.Millisecond)
	time.Sleep(5 * time.Millisecond)
	if !a.spool.EjectUnderWay() {
		t.Error("the second announcement ended the first eject")
	}
	a.spool.EjectOver(20 * time.Millisecond)
	a.spool.EjectOver(time.Hour) // a late word about an older one
	if !a.spool.EjectUnderWay() {
		t.Error("the last COMMITs of the eject have no time to come")
	}
	untilTrue(t, "the eject is over", func() bool { return !a.spool.EjectUnderWay() })
	fh := a.created("x")
	a.write(fh, 0, a.part, stOK)
	if a.c.commit(fh) != stOK {
		t.Fatal(a.c.log)
	}
	save, _ := a.spool.LookupActive("x")
	save.mu.RLock()
	open := save.stillOpen()
	save.mu.RUnlock()
	if open {
		t.Error("a COMMIT after the eject does not count")
	}
}

// macOS can write the last part of a file with a WRITE that is a COMMIT at the same time.
func TestAStableWriteWhileTheVolumeIsEjected(t *testing.T) {
	a := startVolumeApp(t)
	a.mac(VolumeUnknown)
	fh := a.created("x") // its COMMIT comes from this test only
	a.spool.EjectAsked(time.Minute)
	if st, _ := a.c.call("WRITE", &struct {
		rpc.Header
		FH            []byte
		Offset        uint64
		Count, Stable uint32
		Data          []byte
	}{hdr(nfsc.NFSProc3Write), fh, 0, uint32(len(a.part)), 2, a.part}); st != stOK { // 2: FILE_SYNC
		t.Fatal(a.c.log)
	}
	a.spool.sweepOnce(0) // the silence, inside the hold
	if save, open := a.spool.LookupActive("x"); !open || save.IsClosed() {
		t.Error("the save ended inside the hold")
	}
}

// A file that was open at a refused eject and that its program closes long after is
// finished, also for the next start of the app.
func TestAFileThatIsClosedAfterARefusedEject(t *testing.T) {
	a := startVolumeApp(t)
	a.mac(VolumeThere)
	body := patternedPayload(3_000_000, 5)
	fh := a.created("x")
	a.write(fh, 0, body[:1<<20], stOK)
	a.spool.EjectAsked(time.Minute)
	if a.c.commit(fh) != stOK { // macOS writes all out before it refuses
		t.Fatal(a.c.log)
	}
	a.spool.EjectOver(0)
	for off := 1 << 20; off < len(body); off += 1 << 20 {
		a.write(fh, off, body[off:min(off+1<<20, len(body))], stOK)
	}
	if a.c.commit(fh) != stOK { // the close
		t.Fatal(a.c.log)
	}
	a.stopAndStart(theStop{}) // a kill or a power cut in the seconds after it
	a.answers()
	if onServer, listed := whereItEnds(t, a); onServer != len(body) || len(listed) != 0 {
		t.Errorf("the server has %d of %d bytes (-1: no file), and the list has %q", onServer, len(body), listed)
	}
}

// While somebody ejects the volume nobody knows whether it stays, and the questions come
// further and further apart. When the eject is over the next one comes at once.
func TestTheQuestionAfterAnEjectDoesNotWait(t *testing.T) {
	a := startVolumeApp(t)
	a.mac(VolumeUnknown)
	a.spool.EjectAsked(time.Minute)
	a.spool.EjectOver(200 * time.Millisecond)
	v := &a.spool.volume
	v.mu.Lock()
	v.pause = volumeAskLongest
	v.mu.Unlock()
	a.spool.volumeAnswered(VolumeUnknown, time.Now())
	v.mu.Lock()
	wait := time.Until(v.next)
	v.mu.Unlock()
	if wait > 200*time.Millisecond {
		t.Errorf("the next question comes %v from now, the eject is over in 200 ms", wait)
	}
	time.Sleep(250 * time.Millisecond)
	a.spool.volumeAnswered(VolumeUnknown, time.Now())
	v.mu.Lock()
	wait = time.Until(v.next)
	v.mu.Unlock()
	if wait < volumeAskLongest-time.Second {
		t.Errorf("without an eject the next question comes after %v, want about %v", wait, volumeAskLongest)
	}
}
