package nfs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

func dateNow(t *testing.T, jfs *juiceFS, name string, at time.Time) {
	t.Helper()
	start := time.Now()
	if err := jfs.handler.Change(jfs).Chtimes(name, at, at); err != nil {
		t.Errorf("SETATTR of %s: %v", name, err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("SETATTR of %s took %v", name, took)
	}
}

// settlesAlone does what the dispatcher does in a test that has none.
func settlesAlone(t *testing.T, d *Drainer) {
	stop, ended := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(ended)
		for {
			// Not settleAttrs: it adds to inFlight, and the test waits for that to be zero.
			for _, w := range d.ns.store.ListWaitingAttrs() {
				d.settleAttr(d.nsRoute(), d.attrName(w), w, false)
			}
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	t.Cleanup(func() {
		close(stop)
		<-ended
	})
}

func hasDate(t *testing.T, name string, at time.Time) bool {
	t.Helper()
	return pollUntil(t, 20*time.Second, func() bool {
		fi, err := os.Lstat(name)
		return err == nil && fi.ModTime().Equal(at)
	})
}

// reservedNumbers: the folders that fake made have the numbers that it was told.
func reservedNumbers(t *testing.T, jfs *juiceFS, root string, fake *fakeJuiceFSControl) {
	was := testOpenedInode
	testOpenedInode = func(name string, fi os.FileInfo) uint64 {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		for ino, rel := range fake.paths {
			if filepath.Join(root, rel) == name {
				return ino
			}
		}
		return statInode(fi)
	}
	t.Cleanup(func() {
		jfs.handler.StopHandler()
		testOpenedInode = was
	})
}

func untilNoDateWaits(t *testing.T, h *JuiceMountHandler) {
	t.Helper()
	if !pollUntil(t, 20*time.Second, func() bool {
		return h.store.CountWaitingAttrs() == 0
	}) {
		t.Fatal("a date still waits")
	}
}

// Preview makes a folder for each save and dates it some milliseconds later, when
// the folder is just being made on the volume. A refused SETATTR cost 4 s.
func TestDateOfAFolderThatIsBeingMade(t *testing.T) {
	jfs, root, _, d, fake := newSpooledMkdirFixture(t)
	reservedNumbers(t, jfs, root, fake)
	d.dirInodes.ctl.testExchange = func(msg []byte, n int) ([]byte, error) {
		time.Sleep(25 * time.Millisecond) // a slow volume
		return fake.exchange(msg, n)
	}
	d.Start()
	defer d.Stop(20 * time.Second)
	var wg sync.WaitGroup
	const rounds = 200
	slots := make(chan struct{}, 8)
	for i := range rounds {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			name := fmt.Sprintf("w/shot.png.sb-%d", i)
			var err error
			if !pollUntil(t, 20*time.Second, func() bool { err = jfs.MkdirAll(name, 0o700); return !errors.Is(err, errFUSETimeout) }) || err != nil {
				t.Errorf("MKDIR: %v", err)
				return
			}
			time.Sleep([]time.Duration{0, 5, 10, 20, 50}[i%5] * time.Millisecond)
			dateNow(t, jfs, name, chosenDate)
		})
	}
	wg.Wait()
	for i := range rounds {
		if name := filepath.Join(root, fmt.Sprintf("w/shot.png.sb-%d", i)); !hasDate(t, name, chosenDate) {
			t.Fatalf("%s does not have its date on the volume", name)
		}
	}
	untilNoDateWaits(t, jfs.handler)
}

// The date goes to the folder that is meant, under the name that it has then.
func TestDateOfAFolderFollowsIt(t *testing.T) {
	jfs, root, _, d, fake := newSpooledMkdirFixture(t)
	reservedNumbers(t, jfs, root, fake)
	for _, name := range []string{"w/a", "w/theirs", "w/gone"} {
		if err := jfs.MkdirAll(name, 0o755); err != nil {
			t.Fatal(err)
		}
		dateNow(t, jfs, name, time.Unix(1e9, 0))
		dateNow(t, jfs, name, chosenDate) // the later one counts
	}
	if err := jfs.Rename("w/a", "w/b"); err != nil {
		t.Fatal(err)
	}
	if err := jfs.RemoveDirectory("w/gone"); err != nil {
		t.Fatal(err)
	}
	theirs := filepath.Join(root, "w/theirs") // another client makes it first
	if err := os.Mkdir(theirs, 0o755); err != nil {
		t.Fatal(err)
	}
	was := dateOnDisk(t, theirs)
	d.materializePendingDirs()
	settlesAlone(t, d)
	if !hasDate(t, filepath.Join(root, "w/b"), chosenDate) {
		t.Error("the renamed folder does not have its date")
	}
	untilNoDateWaits(t, jfs.handler)
	if now := dateOnDisk(t, theirs); !now.Equal(was) {
		t.Errorf("another client's folder got the date %v", now)
	}
	dateNow(t, jfs, "w/b", time.Unix(1e9, 0)) // on the volume for some time
	if !hasDate(t, filepath.Join(root, "w/b"), time.Unix(1e9, 0)) {
		t.Error("the date of a folder on the volume was not set")
	}
}

// While the upload holds the name of a save, its date shows at once, and the
// server's file has it at the end.
func TestDateWhileTheUploadHoldsTheName(t *testing.T) {
	for _, when := range []string{"before the upload reads it", "after the upload read it", "a write follows"} {
		t.Run(when, func(t *testing.T) {
			jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
			d.ns = jfs.handler
			jfs.handler.drainer.Store(d)
			settlesAlone(t, d)
			const name = "f.mov"
			simulateNFSCreateThenWrite(t, jfs, name, patternedPayload(3000, 1), 3000)
			spool.sweepOnce(0)
			save, _ := spool.LookupActive(name)
			set := func() {
				dateNow(t, jfs, name, chosenDate)
				if fi, err := jfs.Lstat(name); err != nil || !fi.ModTime().Equal(chosenDate) {
					t.Errorf("the date shown is %v, %v", fi.ModTime(), err)
				}
			}
			want := chosenDate
			if when == "after the upload read it" {
				finished := d.onDrainEffects
				d.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
					set()
					return finished(i, r, f, b)
				})
			} else {
				op := jfs.handler.namespace.begin([]string{name})
				set()
				if when == "a write follows" {
					want = time.Unix(1.7e9, 0)
					if _, err := save.setDate(want, false); err != nil {
						t.Fatal(err)
					}
				}
				op.finish(nil)
			}
			drainAllForTest(t, d)
			if !hasDate(t, filepath.Join(root, name), want) {
				t.Errorf("the server's file has the date %v, want %v", dateOnDisk(t, filepath.Join(root, name)), want)
			}
			untilNoDateWaits(t, jfs.handler)
			if fi, err := jfs.Lstat(name); err != nil || !fi.ModTime().Equal(want) {
				t.Errorf("the date shown at the end is %v, %v", fi.ModTime(), err)
			}
		})
	}
}

// A date that waits does not hold up the end of the app, and is still there after it.
func TestStopWithADateThatWaits(t *testing.T) {
	jfs, _, _, _, _ := newSpooledMkdirFixture(t)
	if err := jfs.MkdirAll("w/a", 0o755); err != nil {
		t.Fatal(err)
	}
	dateNow(t, jfs, "w/a", chosenDate)
	start := time.Now()
	if !jfs.handler.StopHandler() || time.Since(start) > 10*time.Second {
		t.Errorf("the handler did not stop, %v", time.Since(start))
	}
	if n := jfs.handler.store.CountWaitingAttrs(); n != 1 {
		t.Errorf("%d dates wait", n)
	}
}
