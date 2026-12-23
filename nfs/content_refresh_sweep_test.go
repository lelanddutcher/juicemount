package nfs

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/metrics"
)

// lockedBuffer is a log sink background goroutines may write concurrently.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) count(s string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.b.String(), s)
}

func captureRefreshLogs(t *testing.T) *lockedBuffer {
	t.Helper()
	logs := &lockedBuffer{}
	if err := jmlog.Init(jmlog.Config{Stderr: logs, Level: jmlog.LevelInfo}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = jmlog.Init(jmlog.Config{Stderr: os.Stderr}) })
	return logs
}

func waitRefreshIdle(t *testing.T, c *contentRefresher) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); c.waiting.Load() != 0; {
		if time.Now().After(deadline) {
			t.Fatal("refresh loop did not end")
		}
		time.Sleep(time.Millisecond)
	}
}

// spendBudget drives READs of name until a failing refresh spends its retry
// budget and wait lets the READ read on.
func spendBudget(t *testing.T, c *contentRefresher, ino uint64) {
	t.Helper()
	for i := 0; i < 20; i++ {
		if err := c.wait(ino, 2*time.Second); err == nil {
			return
		}
	}
	t.Fatal("retry budget never ran out")
}

const spentMsg = "retry budget spent"

// A playing clip READs hundreds of times a second. With the retry budget
// spent each READ reads on; the warning must not log for each of them, and
// each must count as a possibly stale read.
func TestRefreshSpentBudgetRateLimitsLogAndCountsStaleReads(t *testing.T) {
	logs := captureRefreshLogs(t)
	c := newContentRefresher(func(uint64, string) error { return errors.New("juicefs control: timeout") })
	c.maxGap = 0
	c.spentLogEvery = 300 * time.Millisecond
	c.spentTTL = time.Hour // keep the entry: this test is about the log
	before := metrics.Default().RefreshStaleReads()

	c.begin("clip.mov", 9, "/fuse/clip.mov")
	spendBudget(t, c, 9)
	waitRefreshIdle(t, c)

	const burst = 1000
	start := time.Now()
	for i := 0; i < burst; i++ {
		if err := c.wait(9, time.Second); err != nil {
			t.Fatalf("READ %d: %v, want read-on", i, err)
		}
	}
	elapsed := time.Since(start)
	reads := int64(burst + 1) // the READ that spent the budget read on too
	if got := c.staleReads.Load(); got != reads {
		t.Errorf("staleReads = %d, want %d", got, reads)
	}
	if got := metrics.Default().RefreshStaleReads() - before; got < uint64(reads) {
		t.Errorf("metric refresh_stale_reads_total grew %d, want >= %d", got, reads)
	}
	maxLogs := 1 + int(elapsed/c.spentLogEvery)
	if n := logs.count(spentMsg); n < 1 || n > maxLogs {
		t.Fatalf("%d warnings for %d stale READs in %v, want 1..%d", n, reads, elapsed, maxLogs)
	}
	// After the interval the warning logs again, with the count it held back.
	n := logs.count(spentMsg)
	time.Sleep(c.spentLogEvery + 50*time.Millisecond)
	if err := c.wait(9, time.Second); err != nil {
		t.Fatal(err)
	}
	if got := logs.count(spentMsg); got != n+1 {
		t.Fatalf("warnings after the interval = %d, want %d", got, n+1)
	}
}

// A path whose budget is spent is forgotten after spentTTL, so failedCount
// returns to 0 and READs of every file go back to the lock-free check.
func TestRefreshSpentEntrySweptFailedCountReturnsToZero(t *testing.T) {
	captureRefreshLogs(t)
	c := newContentRefresher(func(uint64, string) error { return errors.New("boom") })
	c.maxGap = 0
	c.sweepEvery = 0
	c.spentTTL = time.Hour

	c.begin("clip.mov", 9, "/fuse/clip.mov")
	spendBudget(t, c, 9)
	waitRefreshIdle(t, c)
	if got := c.failedCount.Load(); got != 1 {
		t.Fatalf("failedCount = %d, want 1 before the TTL", got)
	}
	// Before the TTL the READ of an unrelated file sweeps nothing.
	_ = c.wait(10, time.Second)
	if got := c.failedCount.Load(); got != 1 {
		t.Fatalf("swept before the TTL: failedCount = %d", got)
	}
	// The TTL passes: the last run is made older, so the test does not wait.
	c.mu.Lock()
	c.byInode[9].lastEnd = c.byInode[9].lastEnd.Add(-c.spentTTL)
	c.mu.Unlock()
	if err := c.wait(10, time.Second); err != nil {
		t.Fatal(err)
	}
	if got := c.failedCount.Load(); got != 0 {
		t.Fatalf("failedCount = %d after the TTL, want 0", got)
	}
	c.mu.Lock()
	left := len(c.byInode)
	c.mu.Unlock()
	if left != 0 || c.pruned.Load() != 1 {
		t.Fatalf("paths left %d, pruned %d; want 0, 1", left, c.pruned.Load())
	}
	if c.waiting.Load()+c.failedCount.Load() != 0 {
		t.Fatal("READs still take the refresher lock")
	}

	// A later edit of the same file starts clean; a success leaves no debt.
	var ok atomic.Bool
	ok.Store(true)
	c.run = func(uint64, string) error {
		if ok.Load() {
			return nil
		}
		return errors.New("boom")
	}
	c.begin("clip.mov", 9, "/fuse/clip.mov")
	if err := c.wait(9, 2*time.Second); err != nil {
		t.Fatalf("new edit after the sweep: %v", err)
	}
	waitRefreshIdle(t, c)
	if got := c.failedCount.Load(); got != 0 {
		t.Fatalf("failedCount = %d after a successful refresh, want 0", got)
	}
}

// A failed path whose budget is not spent stays while the pool holds the
// file (its next READ retries the refresh) and is forgotten once the pool no
// longer holds it.
func TestRefreshFailedEntrySweptWhenNoLongerHeld(t *testing.T) {
	captureRefreshLogs(t)
	c := newContentRefresher(func(uint64, string) error { return errors.New("boom") })
	c.maxGap = 0
	c.sweepEvery = 0
	c.spentTTL = time.Hour
	var held atomic.Bool
	held.Store(true)
	c.held = func(_ uint64, fusePath string) bool {
		if fusePath != "/fuse/clip.mov" {
			t.Errorf("held asked for %q", fusePath)
		}
		return held.Load()
	}

	c.begin("clip.mov", 9, "/fuse/clip.mov")
	waitRefreshIdle(t, c)
	if got := c.failedCount.Load(); got != 1 {
		t.Fatalf("failedCount = %d, want 1", got)
	}
	if !c.pending(9) {
		t.Fatal("a held, failed path must stay pending")
	}
	if got := c.failedCount.Load(); got != 1 {
		t.Fatalf("swept while held: failedCount = %d", got)
	}
	held.Store(false)
	if c.pending(9) {
		t.Fatal("a path the pool no longer holds is still pending")
	}
	if got := c.failedCount.Load(); got != 0 {
		t.Fatalf("failedCount = %d once not held, want 0", got)
	}
	if err := c.wait(9, time.Second); err != nil {
		t.Fatalf("READ after the sweep: %v", err)
	}
}

// The sweep runs at most once per sweepEvery: READs do not scan the map
// on every call.
func TestRefreshSweepIsSpaced(t *testing.T) {
	captureRefreshLogs(t)
	c := newContentRefresher(func(uint64, string) error { return errors.New("boom") })
	c.maxGap = 0
	c.sweepEvery = time.Hour
	var asked atomic.Int32
	c.held = func(uint64, string) bool { asked.Add(1); return true }
	c.begin("clip.mov", 9, "/fuse/clip.mov")
	waitRefreshIdle(t, c)
	for i := 0; i < 100; i++ {
		_ = c.pending(9)
	}
	if n := asked.Load(); n != 1 {
		t.Fatalf("held asked %d times in 100 READs, want 1 (one sweep per interval)", n)
	}
}

// When juicefs turns out to lack the refresh message, every READ reads on, so
// a failed path still held by the pool is forgotten and failedCount returns
// to 0.
func TestRefreshFailedEntrySweptWhenUnsupported(t *testing.T) {
	captureRefreshLogs(t)
	var unsupported atomic.Bool
	c := newContentRefresher(func(uint64, string) error {
		if unsupported.Load() {
			return errControlUnsupported
		}
		return errors.New("boom")
	})
	c.maxGap = 0
	c.sweepEvery = 0
	c.spentTTL = time.Hour
	c.held = func(uint64, string) bool { return true }

	c.begin("held.mov", 9, "/fuse/held.mov")
	waitRefreshIdle(t, c)
	if got := c.failedCount.Load(); got != 1 {
		t.Fatalf("failedCount = %d, want 1", got)
	}
	// Another path's refresh learns the bundled juicefs has no message.
	unsupported.Store(true)
	c.begin("other.mov", 10, "/fuse/other.mov")
	waitRefreshIdle(t, c)
	if !c.unsupported.Load() {
		t.Fatal("precondition: refresher not marked unsupported")
	}
	if err := c.wait(9, time.Second); err != nil {
		t.Fatalf("READ with refresh unsupported: %v", err)
	}
	if got := c.failedCount.Load(); got != 0 {
		t.Fatalf("failedCount = %d with refresh unsupported, want 0", got)
	}
}
