package nfs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

func quickSideJobs(t *testing.T) {
	first, most := sideJobWait, sideJobMaxWait
	sideJobWait, sideJobMaxWait = 20*time.Millisecond, 100*time.Millisecond
	t.Cleanup(func() { sideJobWait, sideJobMaxWait = first, most })
}

// leaveStage makes a stage as an earlier process left it.
func leaveStage(t *testing.T, d *Drainer, dir string, row int64, seq int) string {
	t.Helper()
	inst, persisted := d.instanceID()
	if !persisted {
		t.Fatal("instance ID not persisted")
	}
	p := filepath.Join(d.fuseRoot, dir, fmt.Sprintf("%s%s-%d-%x-%d-clip.mov", drainStagePrefix, inst, row, time.Now().Add(-time.Hour).UnixNano(), seq))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// At a start the volume is normally not there yet. The sweep waits for it.
func TestSweepWaitsForTheVolume(t *testing.T) {
	quickSideJobs(t)
	spool, d := newTestDrainer(t, DrainerConfig{PollFallback: 20 * time.Millisecond})
	e := writeSpoolEntry(t, spool, "/proj/clip.mov", []byte("pending"))
	stage := leaveStage(t, d, "proj", e.ID(), 1)
	pin.SetFUSEIdentityPath(d.fuseRoot) // a plain folder is not the volume
	t.Cleanup(pin.ResetFUSEIdentityForTest)
	if ok, _ := pin.FUSEIdentityState(); ok {
		t.Skip("the identity gate is off here")
	}
	d.Start()
	t.Cleanup(func() { d.Stop(5 * time.Second) })
	time.Sleep(150 * time.Millisecond)
	if !exists(stage) || d.sweep.done.Load() {
		t.Fatal("swept a folder that is not the volume")
	}
	// The volume can go away between the dispatcher's look and the sweep.
	if n, done, err := d.sweepDrainStages(time.Now()); n != 0 || done || err != nil {
		t.Fatalf("a sweep without the volume: removed %d, done %v, %v", n, done, err)
	}
	pin.ResetFUSEIdentityForTest() // the volume is there
	if !pollUntil(t, 10*time.Second, func() bool { return !exists(stage) && d.sweep.done.Load() }) {
		t.Fatal("the stage stays on the server")
	}
}

// A folder that cannot be read once is read again.
func TestSweepIsTriedAgain(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads every folder")
	}
	quickSideJobs(t)
	spool, d := newTestDrainer(t, DrainerConfig{PollFallback: 20 * time.Millisecond})
	e := writeSpoolEntry(t, spool, "/proj/clip.mov", []byte("pending"))
	stage := leaveStage(t, d, "proj", e.ID(), 1)
	other := leaveStage(t, d, "other", e.ID(), 2)
	if err := spool.Meta().NoteStageDir("other", 1); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Dir(stage), 0o300); err != nil {
		t.Fatal(err)
	}
	d.Start()
	t.Cleanup(func() { d.Stop(5 * time.Second) })
	if !pollUntil(t, 10*time.Second, func() bool { return !exists(other) }) {
		t.Fatal("one folder that cannot be read stops the others")
	}
	time.Sleep(50 * time.Millisecond)
	if d.sweep.done.Load() {
		t.Fatal("the sweep counts as done although a folder was not read")
	}
	if err := os.Chmod(filepath.Dir(stage), 0o755); err != nil {
		t.Fatal(err)
	}
	if !pollUntil(t, 10*time.Second, func() bool { return !exists(stage) && d.sweep.done.Load() }) {
		t.Fatal("the stage stays on the server")
	}
}

// The row of a stage may be finished and deleted, or its file moved to another
// folder. The stage is found all the same, also after its folder was renamed.
func TestSweepFindsStagesWithoutARow(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})
	d.sweep.started = time.Now().Add(-2 * time.Hour) // an earlier process
	e := writeSpoolEntry(t, spool, "/a/deep/clip.mov", []byte("x"))
	for _, dir := range []string{"", "a/deep", "b"} {
		d.noteStage(drainRoute{}, filepath.Join(d.fuseRoot, dir, "stage"))
	}
	if err := spool.Meta().Delete(e.ID()); err != nil {
		t.Fatal(err)
	}
	spool.moveStageDirs("a", "ä")
	gone := []string{leaveStage(t, d, "", e.ID(), 1), leaveStage(t, d, "ä/deep", e.ID(), 2), leaveStage(t, d, "b", e.ID(), 3)}
	next := reopenDrainer(t, d)
	next.sweep.started = time.Now()
	next.noteStage(drainRoute{}, filepath.Join(next.fuseRoot, "b", "of this process"))
	n, done, err := next.sweepDrainStages(next.sweep.started)
	if n != 3 || !done || err != nil {
		t.Fatalf("removed %d, done %v, %v", n, done, err)
	}
	for _, p := range gone {
		if exists(p) {
			t.Errorf("%s stays on the server", p)
		}
	}
	// Only the folder that this process uses is still noted, for the next start.
	if dirs, err := next.spool.Meta().StageDirs(); err != nil || len(dirs) != 1 || dirs[0] != "b" {
		t.Fatalf("noted folders %q, %v", dirs, err)
	}
}

// The clock went back after the start: the name of a new stage says that it is
// old. This process made it, so it stays.
func TestSweepLeavesAStageOfThisProcess(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})
	e := writeSpoolEntry(t, spool, "/proj/clip.mov", []byte("x"))
	if err := os.MkdirAll(filepath.Join(d.fuseRoot, "proj"), 0o755); err != nil {
		t.Fatal(err)
	}
	inst, _ := d.instanceID()
	stage, err := d.createDrainStageRoute(drainRoute{}, filepath.Join(d.fuseRoot, "proj/clip.mov"), inst, e.ID())
	if err != nil {
		t.Fatal(err)
	}
	defer stage.f.Close()
	old := leaveStage(t, d, "proj", e.ID(), 99)
	n, err := d.SweepDrainStages(time.Now().Add(time.Hour))
	if n != 1 || err != nil || exists(old) || !exists(stage.path) {
		t.Fatalf("removed %d, %v; the old one is there: %v, the running one: %v", n, err, exists(old), exists(stage.path))
	}
}

// A folder and a link with the name of a stage are not stages.
func TestSweepRemovesOnlyFiles(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{})
	e := writeSpoolEntry(t, spool, "/proj/clip.mov", []byte("x"))
	stage, folder, link := leaveStage(t, d, "proj", e.ID(), 1), leaveStage(t, d, "proj", e.ID(), 2), leaveStage(t, d, "proj", e.ID(), 3)
	target := filepath.Join(t.TempDir(), "target")
	if err := errors.Join(os.Remove(folder), os.Mkdir(folder, 0o755), os.Remove(link),
		os.WriteFile(target, []byte("theirs"), 0o644), os.Symlink(target, link)); err != nil {
		t.Fatal(err)
	}
	if n, err := d.SweepDrainStages(time.Now()); n != 1 || err != nil || exists(stage) {
		t.Fatalf("removed %d, %v", n, err)
	}
	for _, p := range []string{folder, link, target} {
		if _, err := os.Lstat(p); err != nil {
			t.Errorf("not a stage, and gone: %v", err)
		}
	}
}
