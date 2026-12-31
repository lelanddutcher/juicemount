package nfs

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// TestLIFE30StopHandlerAllowsDurableOfflineFailedInPlaceWrite reproduces the
// real-Mac LIFE-30 failure where an offline failed in-place write left a
// durable online_mutations row and an active settling namespace operation
// (op.settles=true), causing StopHandler to fail permanently while offline.
func TestLIFE30StopHandlerAllowsDurableOfflineFailedInPlaceWrite(t *testing.T) {
	t.Run("durable_failed_in_place_write_stops_cleanly_offline", func(t *testing.T) {
		pin.SetOffline(false)
		pin.SetAutoOffline(false, "")
		pin.ResetFUSEIdentityForTest()
		t.Cleanup(func() {
			pin.SetOffline(false)
			pin.SetAutoOffline(false, "")
			pin.ResetFUSEIdentityForTest()
		})

		jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
		store := jfs.handler.store
		seedFile(t, jfs, store, root, "w7.bin", patternedPayload(8192, 7))

		// Simulate a mid-write disconnect: the online_mutations row is recorded
		// durably, then publication and immediate settlement both fail (as when
		// the link drops mid-write).
		if _, err := store.DB().Exec(`
			CREATE TRIGGER fail_w7_size BEFORE UPDATE OF size ON entries BEGIN SELECT RAISE(FAIL, 'offline publish failure'); END;
			CREATE TRIGGER fail_w7_settle BEFORE DELETE ON online_mutations BEGIN SELECT RAISE(FAIL, 'offline settle failure'); END
		`); err != nil {
			t.Fatal(err)
		}

		f, err := jfs.OpenFile("w7.bin", os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenFile(w7.bin): %v", err)
		}
		_, writeErr := f.(io.WriterAt).WriteAt([]byte("offline-edit"), 0)
		closeErr := f.Close()
		if writeErr == nil && closeErr == nil {
			t.Fatal("expected in-place write to fail publication")
		}

		// Confirm the durable online_mutations row exists and an active
		// settling namespace operation holds w7.bin.
		var mutCount int
		if err := store.DB().QueryRow(`SELECT count(*) FROM online_mutations WHERE path = 'w7.bin'`).Scan(&mutCount); err != nil || mutCount == 0 {
			t.Fatalf("online_mutations count = %d, err = %v; want >= 1", mutCount, err)
		}
		jfs.handler.namespace.mu.Lock()
		activeCount := len(jfs.handler.namespace.active)
		allSettle := activeCount > 0
		for op := range jfs.handler.namespace.active {
			if !op.settles {
				allSettle = false
			}
		}
		jfs.handler.namespace.mu.Unlock()
		if !allSettle {
			t.Fatalf("expected active settling namespace op for w7.bin, got count=%d", activeCount)
		}

		// Link is now offline; shutdown must complete promptly without
		// dropping the durable online_mutations row.
		pin.SetOffline(true)
		start := time.Now()
		if !jfs.handler.StopHandlerWithDeadline(500 * time.Millisecond) {
			t.Fatal("StopHandlerWithDeadline returned false for durable failed in-place write while offline")
		}
		if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
			t.Fatalf("StopHandlerWithDeadline took %v, want fast offline stop", elapsed)
		}

		if err := store.DB().QueryRow(`SELECT count(*) FROM online_mutations WHERE path = 'w7.bin'`).Scan(&mutCount); err != nil || mutCount == 0 {
			t.Fatalf("durable online_mutations row lost during offline stop: count=%d err=%v", mutCount, err)
		}
	})

	t.Run("non_durable_publication_failure_still_fails_closed", func(t *testing.T) {
		jfs, _, _ := newIntegrityHarness(t)
		t.Cleanup(func() { discardFailedNamespaceForTest(jfs.handler) })
		jfs.handler.namespace.settle = func([]string) error {
			return errors.New("backend offline")
		}
		op := jfs.handler.namespace.begin([]string{"undurable.mov"})
		op.mutated = true
		op.finish(syscall.EIO)

		if jfs.handler.StopHandlerWithDeadline(150 * time.Millisecond) {
			t.Fatal("StopHandlerWithDeadline accepted a non-durable failed namespace operation")
		}
	})
}

// TestLIFE30StopHandlerSharesSingleDeadlineAcrossStages verifies that
// StopHandlerWithDeadline budgets one shared wall-clock deadline across all
// shutdown stages instead of giving every stage its own sequential timeout.
func TestLIFE30StopHandlerSharesSingleDeadlineAcrossStages(t *testing.T) {
	pin.SetOffline(false)
	pin.SetAutoOffline(false, "")
	pin.ResetFUSEIdentityForTest()
	t.Cleanup(func() {
		pin.SetOffline(false)
		pin.SetAutoOffline(false, "")
		pin.ResetFUSEIdentityForTest()
	})

	jfs, spool, drainer, _ := newSpoolWiredHandlerNoDrain(t)
	jfs.handler.drainer.Store(drainer)
	drainer.ns = jfs.handler
	t.Cleanup(func() { drainer.Stop(2 * time.Second) })

	// Block stage 1 (in-flight namespace op) and stage 2 (drainer worker).
	op := jfs.handler.namespace.begin([]string{"staged.bin"})
	opDone := false
	t.Cleanup(func() {
		if !opDone {
			op.finish(nil)
		}
	})

	entry, err := spool.OpenWrite("/staged-upload.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entry.WriteAt([]byte("payload"), 0); err != nil {
		t.Fatal(err)
	}
	if err := entry.Close(); err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	drainer.SetOnDrainCommit(func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
		close(entered)
		<-release
		return metadata.DrainCommitResult{SpoolID: item.SpoolID, Done: false}, nil
	})
	drainer.Start()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("drainer worker did not enter commit callback")
	}

	const budget = 80 * time.Millisecond
	start := time.Now()
	if jfs.handler.StopHandlerWithDeadline(budget) {
		t.Fatal("StopHandlerWithDeadline succeeded while namespace and drainer were blocked")
	}
	elapsed := time.Since(start)
	// Without a shared deadline, multiple sequential stages would multiply
	// the wait well past budget.
	if elapsed > 400*time.Millisecond {
		t.Fatalf("StopHandlerWithDeadline took %v for shared budget %v", elapsed, budget)
	}

	// Releasing both blockers allows the retry to complete cleanly.
	op.finish(nil)
	opDone = true
	releaseOnce.Do(func() { close(release) })
	if !jfs.handler.StopHandlerWithDeadline(2 * time.Second) {
		t.Fatal("StopHandlerWithDeadline retry did not complete after releasing blockers")
	}
}

// TestLIFE30DrainerStopOfflineAndZeroDeadlineNonBlocking verifies that
// Drainer.Stop(0) returns immediately without blocking on dirInodes.releaseAll,
// and offline Drainer.Stop skips the 2 s releaseAll wait against a dead mount.
func TestLIFE30DrainerStopOfflineAndZeroDeadlineNonBlocking(t *testing.T) {
	t.Run("offline_stop_skips_hung_releaseAll", func(t *testing.T) {
		pin.SetOffline(false)
		pin.SetAutoOffline(false, "")
		pin.ResetFUSEIdentityForTest()
		t.Cleanup(func() {
			pin.SetOffline(false)
			pin.SetAutoOffline(false, "")
			pin.ResetFUSEIdentityForTest()
		})

		jfs, _, _, drainer, fake := newSpooledMkdirFixture(t)
		if err := jfs.MkdirAll("w/offline-dir", 0o755); err != nil {
			t.Fatal(err)
		}
		hang := make(chan struct{})
		defer close(hang)
		drainer.dirInodes.ctl.testExchange = func(msg []byte, n int) ([]byte, error) {
			if binary.BigEndian.Uint32(msg[0:4]) == jfsMsgReleaseInodes {
				<-hang
			}
			return fake.exchange(msg, n)
		}

		pin.SetOffline(true)
		start := time.Now()
		if !drainer.Stop(5 * time.Second) {
			t.Fatal("offline Drainer.Stop returned false")
		}
		if took := time.Since(start); took > 500*time.Millisecond {
			t.Fatalf("offline Drainer.Stop took %v (should skip 2s releaseAll wait)", took)
		}
	})

	t.Run("zero_deadline_stop_is_nonblocking", func(t *testing.T) {
		jfs, _, _, drainer, fake := newSpooledMkdirFixture(t)
		if err := jfs.MkdirAll("w/zero-dir", 0o755); err != nil {
			t.Fatal(err)
		}
		hang := make(chan struct{})
		defer close(hang)
		drainer.dirInodes.ctl.testExchange = func(msg []byte, n int) ([]byte, error) {
			if binary.BigEndian.Uint32(msg[0:4]) == jfsMsgReleaseInodes {
				<-hang
			}
			return fake.exchange(msg, n)
		}

		start := time.Now()
		_ = drainer.Stop(0)
		if took := time.Since(start); took > 300*time.Millisecond {
			t.Fatalf("Drainer.Stop(0) blocked for %v", took)
		}
		// Ensure cleanup finishes cleanly even with a hung dirInodes release.
		pin.SetOffline(true)
		t.Cleanup(func() { pin.SetOffline(false) })
		_ = filepath.Clean(drainer.fuseRoot)
	})
}

// TestLIFE30SettleLoopSuccessDuringStopDeletesActiveOp verifies that when
// settle() starts before stop() and succeeds concurrently with c.stopping
// turning true, the settled op is removed from c.active and stop() succeeds.
func TestLIFE30SettleLoopSuccessDuringStopDeletesActiveOp(t *testing.T) {
	var c namespaceCoordinator
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce sync.Once
	c.settle = func([]string) error {
		enterOnce.Do(func() { close(entered) })
		<-release
		return nil
	}

	op := c.begin([]string{"rename.mov"})
	op.mutated = true
	doneFinish := make(chan struct{})
	go func() {
		op.finish(syscall.EIO)
		close(doneFinish)
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("settleLoop did not invoke settle")
	}

	stopped := make(chan bool, 1)
	go func() { stopped <- c.stop(2 * time.Second) }()

	untilTrue(t, "coordinator stopping", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.stopping
	})
	close(release)

	select {
	case ok := <-stopped:
		if !ok {
			t.Fatal("stop() returned false even though in-flight settle() succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stop() timed out")
	}
	<-doneFinish

	c.mu.Lock()
	remaining := len(c.active)
	c.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("settled op remained in c.active: count=%d", remaining)
	}
}

// TestLIFE30ReclaimRefusedAfterNamespaceStop verifies that reclaim() refuses
// to hand out an op.settles=true entry once stop() has marked c.stopping=true,
// preventing drainer.settleOnlineWrites from racing after namespace stop.
func TestLIFE30ReclaimRefusedAfterNamespaceStop(t *testing.T) {
	was := pin.IsUserOffline()
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(was) })

	var c namespaceCoordinator
	c.settle = func([]string) error { return errHeldByJournal }

	op := c.begin([]string{"w7.bin"})
	op.setSettles()
	op.mutated = true
	op.finish(syscall.EIO)

	if !c.stop(time.Second) {
		t.Fatal("stop() returned false for durable op.settles entry")
	}
	if got := c.reclaim("w7.bin"); got != nil {
		t.Fatalf("reclaim() returned %p after stop(), want nil", got)
	}
}
