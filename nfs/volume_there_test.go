package nfs

import (
	"bytes"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// volumeApp is an app whose Mac answers "is the volume there?" as the test says.
type volumeApp struct {
	*offlineApp
	says  atomic.Int32
	asked atomic.Int32
	old   []byte
	part  []byte
}

func startVolumeApp(t *testing.T) *volumeApp {
	a := &volumeApp{offlineApp: startStoppableApp(t, false), old: patternedPayload(3<<20, 2), part: patternedPayload(1<<20, 3)}
	a.answers()
	return a
}

func (a *volumeApp) answers() {
	a.srv.Handler().SetVolumeAsk(func() VolumeState { a.asked.Add(1); return VolumeState(a.says.Load()) })
}

func (a *volumeApp) mac(s VolumeState) { a.says.Store(int32(s)) }

// half leaves a half save of name open over the whole file of the server.
func (a *volumeApp) half(name string) []byte {
	a.t.Helper()
	was := a.says.Swap(int32(VolumeThere))
	a.onServer("/"+name, a.old)
	a.says.Store(was)
	fh := a.emptied(name)
	a.write(fh, 0, a.part, stOK)
	return fh
}

func (a *volumeApp) askedAgain() {
	a.t.Helper()
	n := a.asked.Load()
	untilTrue(a.t, "two more questions", func() bool { return a.asked.Load() >= n+2 })
}

// Offline a save stays open, but its record can say that it ended. Not before macOS has
// said that the volume is there: after a kill that record would count.
func TestOfflineSilenceIsNoEndWithoutTheVolume(t *testing.T) {
	a := startVolumeApp(t)
	fh := a.half("x")
	if st := a.c.commit(fh); st != stOK {
		t.Fatal(st)
	}
	a.offline()
	a.mac(VolumeUnknown)
	a.askedAgain()
	save, _ := a.spool.LookupActive("x")
	save.mu.RLock()
	said := save.rec.idleSaid
	save.mu.RUnlock()
	if said {
		t.Error("its record says that it ended")
	}
	a.mac(VolumeCut)
	untilTrue(t, "it is set aside", func() bool { _, open := a.spool.LookupActive("x"); return !open })
	a.link(true)
	pin.SetOffline(false)
	a.kept("x", cutMaybeHalf, len(a.part), a.old)
}

// A WRITE that never came back must not end the save either, after a long standstill.
func TestAStuckWriteIsNoEndWithoutTheVolume(t *testing.T) {
	a := startVolumeApp(t)
	a.half("x")
	a.mac(VolumeCut)
	save, _ := a.spool.LookupActive("x")
	save.mu.Lock()
	save.refcount = 1
	save.lastWrite.Store(time.Now().Add(-time.Hour))
	save.mu.Unlock()
	a.kept("x", cutNotFinished, len(a.part), a.old)
}

// An answer counts for the silence before the question, and not for later bytes.
func TestAnAnswerCountsOnlyForTheSilenceBefore(t *testing.T) {
	t.Run("the volume was there for the save before", func(t *testing.T) {
		a := startVolumeApp(t)
		a.mac(VolumeThere)
		a.half("x")
		untilTrue(t, "the first save ends", func() bool { return a.waiting() == 0 })
		a.mac(VolumeCut)
		a.half("y")
		untilTrue(t, "the second is set aside", func() bool { return a.waiting() == 0 })
		if got := a.volume("x"); len(got) != len(a.part) {
			t.Errorf("x has %d bytes", len(got))
		}
		if got := a.volume("y"); len(got) != len(a.old) {
			t.Errorf("y has %d bytes", len(got))
		}
	})
	for state, whole := range map[VolumeState]bool{VolumeCut: true, VolumeLeftCleanly: false} {
		// The question is about the mount before; bytes that come meanwhile are of the next.
		a := startVolumeApp(t)
		fh := a.half("x")
		begun, goOn := make(chan struct{}), make(chan struct{})
		var n atomic.Int32
		then := VolumeThere
		if !whole {
			then = VolumeCut
		}
		a.srv.Handler().SetVolumeAsk(func() VolumeState {
			if n.Add(1) == 1 {
				close(begun)
				<-goOn
				return state
			}
			return then
		})
		<-begun
		a.write(fh, len(a.part), a.part, stOK)
		close(goOn)
		if whole {
			a.ends(map[string][]byte{"x": append(append([]byte{}, a.part...), a.part...)})
			continue
		}
		a.kept("x", cutNotFinished, 2*len(a.part), a.old)
	}
}

// Many saves over files of the server wait for one answer, and a copy of new files for none.
func TestOneQuestionServesEverySave(t *testing.T) {
	a := startVolumeApp(t)
	a.mac(VolumeThere)
	const n = 20
	want := map[string][]byte{}
	for i := range n {
		name := fmt.Sprint("f", i)
		a.onServer("/"+name, a.old[:5000])
		want[name] = a.part[:4000+i]
	}
	if got := a.asked.Load(); got != 0 {
		t.Errorf("%d questions for %d new files", got, n)
	}
	for i := range n {
		name := fmt.Sprint("f", i)
		a.write(a.emptied(name), 0, want[name], stOK)
	}
	untilTrue(t, "the saves end", func() bool { return a.waiting() == 0 })
	a.ends(want)
	if got := a.asked.Load(); got == 0 || got > 4 {
		t.Errorf("%d questions for %d saves", got, n)
	}
}

// macOS can take seconds for the answer. The next looks do not ask again meanwhile.
func TestASlowAnswerIsAskedForOnce(t *testing.T) {
	a := startVolumeApp(t)
	var n atomic.Int32
	a.half("x")
	a.srv.Handler().SetVolumeAsk(func() VolumeState {
		n.Add(1)
		time.Sleep(2500 * time.Millisecond)
		return VolumeCut
	})
	untilTrue(t, "it is set aside", func() bool { _, open := a.spool.LookupActive("x"); return !open })
	time.Sleep(1200 * time.Millisecond)
	if got := n.Load(); got != 1 {
		t.Errorf("%d questions", got)
	}
}

// Each question starts a program. Without an answer they come less and less often.
func TestQuestionsWithoutAnAnswerBecomeRare(t *testing.T) {
	s := &SpoolStore{}
	for _, want := range []time.Duration{1, 2, 4, 8, 10, 10} {
		before := time.Now()
		s.volumeAnswered(VolumeUnknown, before)
		if got := s.volume.next.Sub(before).Round(100 * time.Millisecond); got != want*time.Second {
			t.Errorf("the next one after %v, want %v", got, want*time.Second)
		}
	}
	s.volumeAnswered(VolumeThere, time.Now())
	s.volumeAnswered(VolumeUnknown, time.Now())
	if got := time.Until(s.volume.next); got > volumeAskPause {
		t.Errorf("after an answer the next one after %v", got)
	}
}

// A clean end is over when the program of a new mount goes on.
func TestAWriteTakesTheEndBack(t *testing.T) {
	a := startVolumeApp(t)
	fh := a.half("x")
	a.srv.Handler().VolumeLeft(true)
	a.write(fh, len(a.part), a.part, stOK)
	a.mac(VolumeCut)
	a.kept("x", cutNotFinished, 2*len(a.part), a.old)
}

// The database refuses the list for a moment. The save is not uploaded meanwhile, also not
// when somebody says later that the volume has left cleanly, and it is listed after all.
func TestACutSaveIsNeverUploaded(t *testing.T) {
	for what, small := range map[string]bool{"over a file": false, "a small new file": true} {
		t.Run(what, func(t *testing.T) {
			a := startVolumeApp(t)
			if small {
				a.old = nil
				a.write(a.created("x"), 0, a.part, stOK)
			} else {
				a.half("x")
			}
			db := a.store.DB()
			if _, err := db.Exec(`CREATE TRIGGER no_list BEFORE UPDATE ON spool_entries WHEN NEW.drain_state='failed' BEGIN SELECT RAISE(ABORT, 'no'); END`); err != nil {
				t.Fatal(err)
			}
			a.srv.Handler().VolumeLeft(false)
			if _, open := a.spool.LookupActive("x"); !open {
				t.Fatal("the test does not reach its case")
			}
			a.mac(VolumeThere)
			a.srv.Handler().VolumeLeft(true)
			for end := time.Now().Add(1500 * time.Millisecond); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
				a.send()
			}
			if got := a.volume("x"); len(got) != len(a.old) {
				t.Errorf("the server has %d bytes", len(got))
			}
			if _, err := db.Exec(`DROP TRIGGER no_list`); err != nil {
				t.Fatal(err)
			}
			untilTrue(t, "it is listed", func() bool {
				a.send()
				saves, err := a.spool.FailedSaves()
				return err == nil && len(saves) == 1 && a.spool.namesToShow.empty()
			})
			if saves, err := a.spool.FailedSaves(); err != nil || saves[0].LastError != cutNotFinished || saves[0].Size != int64(len(a.part)) {
				t.Errorf("listed: %+v, %v", saves, err)
			}
			if got := a.volume("x"); len(got) != len(a.old) {
				t.Errorf("the server has %d bytes", len(got))
			}
		})
	}
}

// A program that starts the file again makes it whole again.
func TestACutSaveThatStartsAnewIsUploaded(t *testing.T) {
	a := startVolumeApp(t)
	fh := a.half("x")
	save, _ := a.spool.LookupActive("x")
	save.mu.Lock()
	save.cut = true // the list was refused
	save.mu.Unlock()
	a.mac(VolumeThere)
	if !a.c.cut(fh) {
		t.Fatal(a.c.log)
	}
	a.write(fh, 0, a.old[:5000], stOK)
	a.ends(map[string][]byte{"x": a.old[:5000]})
}

// The Mac is full, and an eject ends the wait for room: the program gets an error and
// closes its file, so the unmount is an ordinary one. The save misses a part all the same.
func TestAnEjectWithAFullBufferLeavesNoHalfFile(t *testing.T) {
	a := startVolumeApp(t)
	fh := a.half("x")
	a.full(func() {
		a.spool.EndWaits(WaitsEndedByEject)
		if st, _ := a.c.call("WRITE", writeCallAt(fh, uint64(len(a.part)), a.part)); st == stOK {
			t.Error("the WRITE found room")
		}
	})
	a.srv.Handler().VolumeLeft(true)
	a.serverHas(map[string][]byte{"x": a.old})
}

// A save that had ended before a stop needs no answer: its volume is gone for good.
func TestAnEndedSaveOfAnEarlierStartNeedsNoAnswer(t *testing.T) {
	a := startVolumeApp(t)
	fh := a.half("x")
	if st := a.c.commit(fh); st != stOK {
		t.Fatal(st)
	}
	save, _ := a.spool.LookupActive("x")
	if done, err := save.setDate(time.Unix(1700000000, 0), true); !done || err != nil {
		t.Fatal(done, err)
	}
	a.spool.ended.flush()
	a.stopAndStart(theStop{})
	a.answers()
	a.serverHas(map[string][]byte{"x": a.part})
}

// A program writes a file of the server again, in parts with pauses. Nobody sees a part,
// and a kill in a pause leaves the old file.
func TestAPauseInASaveOverAFileShowsNoPart(t *testing.T) {
	a := startVolumeApp(t)
	a.mac(VolumeThere)
	for _, name := range []string{"/x", "/killed"} {
		a.onServer(name, a.old)
	}
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "30") // the product's own time
	a.restart()
	a.answers()
	fh, killed := a.emptied("x"), a.emptied("killed")
	a.write(fh, 0, a.part, stOK)
	a.write(killed, 0, a.part, stOK)
	for end := time.Now().Add(smallSpoolFinalizeIdle + 2*time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if got := a.volume("x"); !bytes.Equal(got, a.old) {
			t.Fatalf("in the pause the server has %d bytes", len(got))
		}
	}
	whole := append(append(bytes.Clone(a.part), a.part...), a.part...)
	a.write(fh, len(a.part), a.part, stOK)
	a.write(fh, 2*len(a.part), a.part, stOK)
	began := time.Now()
	untilTrue(t, "the whole save goes up", func() bool { return bytes.Equal(a.volume("x"), whole) })
	if took := time.Since(began); took > smallSpoolFinalizeIdle+4*time.Second {
		t.Errorf("the whole save went up after %v", took)
	}
	a.stopAndStart(theStop{})
	a.kept("killed", savedNotFinished, len(a.part), a.old)
}
