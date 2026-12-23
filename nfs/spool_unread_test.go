package nfs

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

// badDisk gives start-up files that never answer, or that send a few bytes now
// and then.
func badDisk(t *testing.T, crawls bool) (path string) {
	path = filepath.Join(t.TempDir(), "bad")
	if err := unix.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	w, err := os.OpenFile(path, os.O_RDWR, 0) // keeps the pipe open
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop); _ = w.Close() })
	go func() {
		for crawls {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				_, _ = w.Write([]byte("few"))
			}
		}
	}()
	return path
}

// Twenty files on a bad disk must not keep the volume away. Times are 1/20 of
// the real ones: 20 s for one file, 60 s for all, 90 s until the volume.
func TestBadDiskDoesNotDelayTheVolume(t *testing.T) {
	stall, budget := spoolReadStall, spoolReadBudget
	t.Cleanup(func() { spoolReadStall, spoolReadBudget = stall, budget })
	spoolReadStall, spoolReadBudget = stall/20, budget/20
	const limit = 90 * time.Second / 20

	for _, crawls := range []bool{false, true} {
		t.Run(fmt.Sprintf("crawls=%v", crawls), func(t *testing.T) {
			jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
			bodies := map[string][]byte{}
			for i := range 20 {
				name := fmt.Sprintf("take%02d.mov", i)
				bodies[name] = patternedPayload(20<<10, byte(i+1))
				simulateNFSCreateThenWrite(t, jfs, name, bodies[name], 20<<10)
			}
			spool.sweepOnce(0)
			// One earlier failure is also read at start.
			if _, err := jfs.handler.store.DB().Exec(`UPDATE spool_entries SET drain_state='failed',last_error='link down' WHERE nfs_path='take05.mov'`); err != nil {
				t.Fatal(err)
			}

			meta := spool.Meta()
			next, err := NewSpoolStore(spool.Root(), 0, meta)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(next.Stop)
			bad := badDisk(t, crawls)
			var reading time.Duration // without the database work, which a busy test machine slows
			next.hashFileOnRecovery = func(p string) ([]byte, int64, error) {
				began := time.Now()
				defer func() { reading += time.Since(began) }()
				alias := bad + filepath.Base(p)
				_ = os.Symlink(bad, alias)
				return next.hashSpoolFileWatched(alias)
			}
			if _, err := next.RecoverOnBoot(context.Background()); err != nil {
				t.Fatalf("the volume was refused: %v", err)
			}
			if reading > limit {
				t.Fatalf("the volume waited %v for the disk, want at most %v", reading, limit)
			}
			next.sealForTest(t, jfs, root, bodies)

			// The disk answers again: each save is checked, then uploaded.
			next.hashFileOnRecovery = next.hashSpoolFileWatched
			next.checkUnread(make(chan struct{}))
			d, err := NewDrainer(next, DrainerConfig{FuseRoot: root, BackoffBase: time.Millisecond, PollFallback: 50 * time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			reattachSpoolForTest(t, jfs.handler, next, nil)
			wireDrainerForTest(d, jfs)
			for name := range bodies {
				if e, ok := next.LookupActive(name); !ok || next.ReadFault(name) || e.WrittenEnd() != 20<<10 {
					t.Fatalf("%s does not read from this Mac after its check", name)
				}
			}
			for name, body := range bodies {
				requireUploaded(t, jfs, next, d, root, name, body)
				break
			}
			for name, body := range bodies {
				if got, err := os.ReadFile(filepath.Join(root, name)); err != nil || !bytes.Equal(got, body) {
					t.Fatalf("%s on the server: %d bytes, %v", name, len(got), err)
				}
			}
		})
	}
}

// sealForTest checks that unread saves are listed with a reason, and that
// nothing serves, uploads, retries or discards them.
func (s *SpoolStore) sealForTest(t *testing.T, jfs *juiceFS, root string, bodies map[string][]byte) {
	t.Helper()
	st := spoolStatus(t, s)
	if st.StalledFiles != len(bodies) || st.PendingFiles != len(bodies) || st.FailedFiles != 0 {
		t.Fatalf("status: %d stalled, %d pending, %d failed; want %d waiting", st.StalledFiles, st.PendingFiles, st.FailedFiles, len(bodies))
	}
	for _, e := range st.Entries {
		if bodies[e.Path] == nil || !strings.Contains(e.LastError, "on this Mac") {
			t.Fatalf("status entry without a reason: %+v", e)
		}
	}
	if n, err := s.RetryFailed(); err != nil || n != 0 {
		t.Fatalf("a retry took %d unread saves, %v", n, err)
	}
	if n, err := discardAll(s); err != nil || n != 0 {
		t.Fatalf("discard took %d unread saves, %v", n, err)
	}
	if ready, err := s.meta.ListReady(100); err != nil || len(ready) != 0 {
		t.Fatalf("%d unread saves are in the upload queue, %v", len(ready), err)
	}
	for name := range bodies {
		if !s.ReadFault(name) {
			t.Fatalf("%s can be opened although its bytes are not proven", name)
		}
		if _, err := os.Stat(filepath.Join(root, name)); !os.IsNotExist(err) {
			t.Fatalf("%s is on the server: %v", name, err)
		}
	}
}

// The app starts and stops with a save on a dead disk, twice. Each stop ends the
// sweeper and the check of waiting saves, and does not wait for the disk.
func TestStopWithAnUnreadSaveLeavesNothingRunning(t *testing.T) {
	stall, budget, retry := spoolReadStall, spoolReadBudget, unreadRetry
	t.Cleanup(func() { spoolReadStall, spoolReadBudget, unreadRetry = stall, budget, retry })
	spoolReadStall, spoolReadBudget, unreadRetry = 50*time.Millisecond, 100*time.Millisecond, 10*time.Millisecond

	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	simulateNFSCreateThenWrite(t, jfs, "take.mov", patternedPayload(20<<10, 3), 20<<10)
	spool.sweepOnce(0)
	bad := badDisk(t, false)
	sweepers, _ := leakedSpoolSweepers(0) // of the fixture
	// Reads of earlier tests: on macOS a read of a pipe can outlive the pipe's other end.
	blocked := runningGoroutines("hashSpoolFileWatched.func")
	for start := range 2 {
		h := NewHandler(jfs.handler.store, root)
		next, err := NewSpoolStore(spool.Root(), 0, spool.Meta())
		if err != nil {
			t.Fatal(err)
		}
		next.hashFileOnRecovery = func(string) ([]byte, int64, error) { return next.hashSpoolFileWatched(bad) }
		if _, err := next.RecoverOnBoot(context.Background()); err != nil {
			t.Fatal(err)
		}
		d, err := NewDrainer(next, DrainerConfig{FuseRoot: root, PollFallback: 50 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		h.SetSpool(next, d)
		d.Start()
		time.Sleep(300 * time.Millisecond) // many tries
		if n := runningGoroutines("hashSpoolFileWatched.func"); n > blocked+start+1 {
			t.Fatalf("start %d: %d blocked reads of one file, %d before the test", start, n, blocked)
		}
		began := time.Now()
		if !h.StopHandler() || time.Since(began) > 5*time.Second {
			t.Fatalf("start %d: the stop did not end in time (%v)", start, time.Since(began))
		}
		if n, stacks := leakedSpoolSweepers(0); n > sweepers {
			t.Fatalf("start %d: %d sweepers left, want %d\n%s", start, n, sweepers, stacks)
		}
		if n := runningGoroutines("(*SpoolStore).checkUnread"); n != 0 {
			t.Fatalf("start %d: %d checks of waiting saves left", start, n)
		}
	}
}

func runningGoroutines(frame string) (n int) {
	buf := make([]byte, 8<<20)
	for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		if strings.Contains(g, frame) && !strings.HasPrefix(g, "goroutine 1 ") {
			n++
		}
	}
	return n
}

// A save that turns out damaged after the start is held, not uploaded.
func TestUnreadSaveIsProvenBeforeItGoesOn(t *testing.T) {
	jfs, spool, _, root := newSpoolWiredHandlerNoDrain(t)
	for _, name := range []string{"good.mov", "damaged.mov", "gone.mov"} {
		simulateNFSCreateThenWrite(t, jfs, name, patternedPayload(20<<10, 3), 20<<10)
	}
	spool.sweepOnce(0)
	next, err := NewSpoolStore(spool.Root(), 0, spool.Meta())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(next.Stop)
	read := next.hashFileOnRecovery
	next.hashFileOnRecovery = func(string) ([]byte, int64, error) { return nil, 0, errSpoolNotRead }
	if _, err := next.RecoverOnBoot(context.Background()); err != nil {
		t.Fatal(err)
	}
	next.hashFileOnRecovery = read
	row := func(name string) *metadata.SpoolRow {
		t.Helper()
		all, err := next.Meta().ListAll()
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range all {
			if r.NFSPath == name {
				return r
			}
		}
		t.Fatalf("no row for %s", name)
		return nil
	}
	f, err := os.OpenFile(row("damaged.mov").SpoolFile, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("bit rot"), 100); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	gone := row("gone.mov").SpoolFile
	if err := os.Rename(gone, gone+".away"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"good.mov", "damaged.mov", "gone.mov"} {
		if err := next.settleUnread(row(name).ID); (err != nil) != (name == "gone.mov") {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if r := row("good.mov"); r.DrainState != metadata.DrainReady || next.ReadFault("good.mov") {
		t.Fatalf("the good save does not go on: %+v", r)
	}
	requireHeld(t, next.Meta(), row("damaged.mov").ID)
	if names := next.namesToShow.list(); len(names) != 1 || names["damaged.mov"] != row("damaged.mov").ID {
		t.Fatalf("these names wait for the server's file: %v", names)
	}
	if used, _ := next.Capacity(); used != 20<<10 {
		t.Fatalf("%d bytes reserved, want one save", used)
	}
	if n, err := next.RetryFailed(); err != nil || n != 0 {
		t.Fatalf("retry took %d saves, %v", n, err)
	}
	if err := os.Rename(gone+".away", gone); err != nil {
		t.Fatal(err)
	}
	if err := next.settleUnread(row("gone.mov").ID); err != nil || row("gone.mov").DrainState != metadata.DrainReady {
		t.Fatalf("the file came back and its save does not go on: %v", err)
	}
	_ = root
}

// A save that start-up had no time to read is not uploaded before its bytes are
// checked, also when its row is still queued (an accepted replacement).
func TestUnreadSaveIsNotUploaded(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	for i, name := range []string{"unread.mov", "read.mov"} {
		simulateNFSCreateThenWrite(t, jfs, name, patternedPayload(8192, byte(i+1)), 8192)
	}
	spool.sweepOnce(0)
	row, err := spool.Meta().LookupByPath("unread.mov")
	if err != nil {
		t.Fatal(err)
	}
	spool.unread.Store(row.ID, unreadLater)
	pause := unreadRetry
	unreadRetry = 10 * time.Millisecond
	t.Cleanup(func() { unreadRetry = pause })
	var answers atomic.Bool // the disk
	spool.hashFileOnRecovery = func(p string) ([]byte, int64, error) {
		if !answers.Load() {
			return nil, 0, errSpoolReadStalled
		}
		return spool.hashSpoolFileWatched(p)
	}
	d.Start()
	t.Cleanup(func() { d.Stop(10 * time.Second) })
	there := func(name string) bool { _, err := os.Lstat(filepath.Join(root, name)); return err == nil }
	untilTrue(t, "the other save", func() bool { return there("read.mov") })
	time.Sleep(200 * time.Millisecond) // four rounds of the drainer
	if there("unread.mov") {
		t.Error("a save that nobody read was uploaded")
	}
	answers.Store(true)
	untilTrue(t, "the save after its check", func() bool { return there("unread.mov") })
}
