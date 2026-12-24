package nfs

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// "Done" for a mode change means that the volume has the mode. When the mount is
// busy the client is told to come back, and its second call must not be answered
// from the mirror alone: the file then kept its old mode for good.
func TestModeChangeIsDoneOnlyOnTheVolume(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "200")
	const name = "clip.mov"
	dest := filepath.Join(root, name)
	if err := os.WriteFile(dest, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(dest)
	if err != nil {
		t.Fatal(err)
	}
	row := metadata.MakeEntry(name, false, info.Size(), info.ModTime(), inodeOf(info))
	row.Mode = 0o644
	if err := jfs.handler.store.Insert(row); err != nil {
		t.Fatal(err)
	}
	set := func() error {
		mode := uint32(0o600)
		return (&nfslib.SetFileAttributes{SetMode: &mode}).Apply(jfs.handler.Change(jfs), jfs, name)
	}
	onVolume := func() os.FileMode {
		info, err := os.Stat(dest)
		if err != nil {
			t.Fatal(err)
		}
		return info.Mode().Perm()
	}

	for range cap(nfsLstatGate) { // every call of the mount is taken
		nfsLstatGate <- struct{}{}
	}
	busy := true
	free := func() {
		for range cap(nfsLstatGate) {
			<-nfsLstatGate
		}
		busy = false
	}
	defer func() {
		if busy {
			free()
		}
	}()
	for try := range 3 {
		if err := set(); err == nil {
			t.Fatalf("try %d: the answer is done, but the volume has mode %#o", try, onVolume())
		}
	}
	free()
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		err := set()
		if err == nil {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("no end: %v", err)
		}
	}
	if got := onVolume(); got != 0o600 {
		t.Errorf("answered done, and the volume has mode %#o, want 0600", got)
	}
	if got := jfs.handler.store.LookupByPath(name).Mode.Perm(); got != 0o600 {
		t.Errorf("the mirror has mode %#o, want 0600", got)
	}
}

// A row that refuses the change does so before the volume has another mode.
func TestRefusedModeChangeLeavesTheVolume(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	const name = "clip.mov"
	dest := filepath.Join(root, name)
	simulateNFSCreateThenWrite(t, jfs, name, patternedPayload(4096, 1), 1<<20)
	spool.sweepOnce(0)
	d.SetOnDrainEffects(func(metadata.DrainCommitItem, metadata.DrainCommitResult, *os.File, []byte) error {
		return errors.New("the last step fails")
	})
	drainAllForTest(t, d) // the upload is held: its row may not change
	before, err := os.Stat(dest)
	if err != nil {
		t.Fatal(err)
	}
	if err := (&juiceChange{handler: jfs.handler}).Chmod(name, 0o400); !errors.Is(err, errFUSETimeout) {
		t.Errorf("mode change during the hold: %v, want try later", err)
	}
	after, err := os.Stat(dest)
	if err != nil {
		t.Fatal(err)
	}
	if after.Mode() != before.Mode() {
		t.Errorf("the volume's mode went from %v to %v although the change was refused", before.Mode(), after.Mode())
	}
}

// A change that the volume did not make is not answered "done", and the mirror
// keeps the mode that the file has.
func TestFailedModeChangeIsNotDone(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	const name = "clip.mov"
	if err := os.Symlink(name, filepath.Join(root, name)); err != nil { // to itself: every call fails
		t.Fatal(err)
	}
	row := metadata.MakeEntry(name, false, 4, time.Now(), 9001)
	row.Mode = 0o644
	if err := jfs.handler.store.Insert(row); err != nil {
		t.Fatal(err)
	}
	if err := (&juiceChange{handler: jfs.handler}).Chmod(name, 0o600); err == nil {
		t.Error("the answer is done")
	}
	if got := jfs.handler.store.LookupByPath(name).Mode.Perm(); got != 0o644 {
		t.Errorf("the mirror has mode %#o, want 0644", got)
	}
}

// A volume that is not there did not take the mode: the client comes back.
func TestModeChangeWaitsForALostVolume(t *testing.T) {
	f := newWritePathFixture(t)
	row := metadata.MakeEntry("f", false, 4, time.Now(), 9001)
	row.Mode = 0o644
	if err := f.h.store.Insert(row); err != nil {
		t.Fatal(err)
	}
	f.cl.mu.Lock()
	f.cl.writeErr = syscall.ENXIO
	f.cl.mu.Unlock()
	if err := (&juiceChange{handler: f.h}).Chmod("f", 0o600); !errors.Is(err, errFUSETimeout) {
		t.Errorf("mode change = %v, want try later", err)
	}
	if got := f.h.store.LookupByPath("f").Mode.Perm(); got != 0o644 {
		t.Errorf("the mirror has mode %#o, want 0644 as on the volume", got)
	}
}
