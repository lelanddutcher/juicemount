package nfscustody

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/unmountd/client"
)

// ejectFixture is a controller with a finished mount, the scripted custodian and
// a helper receipt. rows is the kernel's list of mounts; the test edits it.
func ejectFixture(t *testing.T, detach string) (*Controller, *fakeUnmountd, func(...mounttable.MountEntry), mounttable.MountEntry) {
	t.Helper()
	c, _ := helperFixture(t, detach)
	row := mounttable.MountEntry{Path: c.spec.MountPath, Source: c.spec.Source, Type: "nfs", FSID: [2]int32{31, 41}}
	var mu sync.Mutex
	rows := []mounttable.MountEntry{}
	set := func(r ...mounttable.MountEntry) {
		mu.Lock()
		defer mu.Unlock()
		rows = append([]mounttable.MountEntry{}, r...)
	}
	c.creator.Observe = func(context.Context) (mounttable.Snapshot, error) {
		mu.Lock()
		defer mu.Unlock()
		return mounttable.Snapshot{Version: 1, BootID: "boot", Entries: append([]mounttable.MountEntry{}, rows...)}, nil
	}
	old := goneMountPause
	goneMountPause = 20 * time.Millisecond
	t.Cleanup(func() { goneMountPause = old })
	fake := &fakeUnmountd{}
	c.SetUnmountHelper(fake)
	c.started = true
	job := c.createOperation(context.Background(), func(rec mountbroker.Record) error {
		s, err := startSession(c.helper, rec.BootID, rec.OperationID, row.Path, row.Source)
		if err != nil {
			return err
		}
		done := make(chan struct{})
		close(done)
		c.mu.Lock()
		c.record, c.session, c.commandDone, c.commandStarted = &rec, s, done, true
		c.mu.Unlock()
		set(row)
		return s.WaitReady(5 * time.Second)
	})
	<-job
	if c.jobErr != nil || c.finalized == nil {
		t.Fatalf("no mount: %v", c.jobErr)
	}
	c.record.Mount = c.finalized.Mount
	if err := c.session.Arm(*c.finalized, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	c.registerWithHelper(*c.finalized)
	t.Cleanup(func() { _ = c.session.cmd.Process.Kill() })
	return c, fake, set, row
}

// Somebody ejects the volume in Finder. Mount Now settles the old mount and Quit
// stops it; without this both were refused until the service ended.
func TestAMountThatSomebodyEjectedIsSettled(t *testing.T) {
	for name, end := range map[string]func(*Controller) error{
		"mount now": func(c *Controller) error { return c.SettleFailedStart(context.Background(), 5*time.Second) },
		"quit":      func(c *Controller) error { return c.Stop(context.Background(), 5*time.Second) },
	} {
		for _, detach := range []string{"detached", "retained_retry"} {
			c, fake, set, _ := ejectFixture(t, detach)
			if detach == "retained_retry" { // a Stop was refused before, as a file was open
				if err := c.Stop(context.Background(), 2*time.Second); err == nil {
					t.Fatal("a volume in use stopped")
				}
			}
			set() // the eject
			if err := end(c); err != nil {
				t.Errorf("%s after an eject (%s): %v", name, detach, err)
				continue
			}
			_, retires, leases := fake.snapshot()
			if !c.Retired() || journalState(t, c) != mountbroker.Retired || !keeperJoined(c.session) || len(retires) == 0 || !leases[0].isClosed() {
				t.Errorf("%s (%s): retired=%v journal=%v custodian ended=%v helper asked=%d", name, detach, c.Retired(), journalState(t, c), keeperJoined(c.session), len(retires))
			}
		}
	}
}

// Without a proof that the mount is gone, nothing changes.
func TestAMountThatMayStillBeThereIsNotSettled(t *testing.T) {
	other := func(e mounttable.MountEntry, change func(*mounttable.MountEntry)) mounttable.MountEntry {
		change(&e)
		return e
	}
	for name, now := range map[string]func(row mounttable.MountEntry) []mounttable.MountEntry{
		"still mounted": func(row mounttable.MountEntry) []mounttable.MountEntry { return []mounttable.MountEntry{row} },
		"the same mount at another path": func(row mounttable.MountEntry) []mounttable.MountEntry {
			return []mounttable.MountEntry{other(row, func(e *mounttable.MountEntry) { e.Path, e.Source = "/Volumes/other", "host:/other" })}
		},
		"another mount at the path": func(row mounttable.MountEntry) []mounttable.MountEntry {
			return []mounttable.MountEntry{other(row, func(e *mounttable.MountEntry) { e.Source, e.FSID = "host:/other", [2]int32{7, 7} })}
		},
	} {
		c, _, set, row := ejectFixture(t, "detached")
		set(now(row)...)
		if err := c.SettleFailedStart(context.Background(), 2*time.Second); err == nil || c.Retired() ||
			journalState(t, c) != mountbroker.Observed || keeperJoined(c.session) {
			t.Errorf("%s: err=%v retired=%v journal=%v custodian ended=%v", name, err, c.Retired(), journalState(t, c), keeperJoined(c.session))
		}
	}
}

// The first list misses the mount and the next one has it.
func TestOneListWithoutTheMountIsNoProof(t *testing.T) {
	c, _, _, row := ejectFixture(t, "detached")
	lists := 0
	c.creator.Observe = func(context.Context) (mounttable.Snapshot, error) {
		lists++
		s := mounttable.Snapshot{Version: 1, BootID: "boot", Entries: []mounttable.MountEntry{}}
		if lists > 2 { // SettleFailedStart and stop take one each, then comes the proof
			s.Entries = append(s.Entries, row)
		}
		return s, nil
	}
	if err := c.SettleFailedStart(context.Background(), 2*time.Second); err == nil || c.Retired() || keeperJoined(c.session) {
		t.Fatalf("err=%v retired=%v custodian ended=%v after %d lists", err, c.Retired(), keeperJoined(c.session), lists)
	}
}

// macOS takes the mount out of its list while the unmount runs, and the unmount
// waits for an answer of our server. The Stop is not over before the call returns,
// whatever the list and the helper say, and the custodian is not killed.
func TestAStopWaitsForTheUnmountCall(t *testing.T) {
	c, fake, set, _ := ejectFixture(t, "hangs")
	go func() {
		for !c.session.DetachPending() {
			time.Sleep(time.Millisecond)
		}
		set()
	}()
	for try := range 3 {
		if err := c.Stop(context.Background(), 300*time.Millisecond); !errors.Is(err, ErrUnmountRuns) {
			t.Fatalf("try %d: %v", try, err)
		}
	}
	// "Eject now" asks the helper, which reads the same list.
	if out, err := c.RetireWithHelper(context.Background(), client.RetireRequest{Liveness: client.LivenessAlive, EjectNow: true}, time.Second); err != nil || out.State != "RETIRED" {
		t.Fatalf("%+v, %v", out, err)
	}
	if err := c.Stop(context.Background(), 300*time.Millisecond); !errors.Is(err, ErrUnmountRuns) || c.Retired() || keeperJoined(c.session) ||
		journalState(t, c) != mountbroker.Observed {
		t.Fatalf("err=%v retired=%v custodian ended=%v", err, c.Retired(), keeperJoined(c.session))
	}
	if _, retires, _ := fake.snapshot(); len(retires) != 1 {
		t.Fatalf("a Stop asked the helper about a mount that is not in the list: %+v", retires)
	}
	if err := os.WriteFile(unmountReturns(c), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := c.Stop(context.Background(), 5*time.Second); err != nil || !c.Retired() || journalState(t, c) != mountbroker.Retired {
		t.Fatalf("after the call: %v", err)
	}
}

func unmountReturns(c *Controller) string {
	return filepath.Join(filepath.Dir(c.helper), "mounted.returns")
}
