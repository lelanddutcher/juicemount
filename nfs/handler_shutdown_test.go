package nfs

import (
	"sync"
	"testing"
	"time"
)

func TestStopHandlerIsIdempotentUnderConcurrentCalls(t *testing.T) {
	h := NewHandler(nil, t.TempDir())
	const callers = 24
	start := make(chan struct{})
	results := make(chan bool, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results <- h.stopHandlerWithDeadline(time.Second)
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	for ok := range results {
		if !ok {
			t.Fatal("concurrent stop reported failure")
		}
	}
	if !h.stopHandlerWithDeadline(time.Second) {
		t.Fatal("repeated stop failed")
	}
}

func TestStopHandlerRetainsSpoolWhileSweeperIsBlocked(t *testing.T) {
	spool := newTestSpoolStore(t, 0)
	h := &JuiceMountHandler{}
	h.spool.Store(spool)
	entered := make(chan struct{})
	release := make(chan struct{})
	h.spoolSweeperStop = func() {
		close(entered)
		<-release
	}
	if h.stopHandlerWithDeadline(20 * time.Millisecond) {
		t.Fatal("stop reported success while sweeper still owned the spool")
	}
	<-entered
	if entry, err := spool.OpenWrite("/still-open.bin"); err != nil {
		t.Fatalf("spool closed before sweeper exited: %v", err)
	} else {
		_ = entry.Close()
	}
	close(release)
	if !h.stopHandlerWithDeadline(time.Second) {
		t.Fatal("retry did not finish after sweeper exited")
	}
	if _, err := spool.OpenWrite("/after-stop.bin"); err == nil {
		t.Fatal("spool remained open after completed stop")
	}
}

// The stages of a stop share one limit: a late file operation uses most of it, and
// then the sweeper hangs.
func TestTheStagesOfAStopShareOneLimit(t *testing.T) {
	const limit, first = 2 * time.Second, 1500 * time.Millisecond
	t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "20")
	jfs, store, root := newIntegrityHarness(t)
	seedFile(t, jfs, store, root, "take.mov", []byte("original"))
	entered, release, swept := make(chan struct{}), make(chan struct{}), make(chan struct{})
	jfs.handler.namespace.phase = func(phase, _ string) {
		if phase == "remove" {
			close(entered)
			<-release
		}
	}
	go func() { _ = jfs.Remove("take.mov") }()
	<-entered
	jfs.handler.spoolLifecycleMu.Lock()
	jfs.handler.spoolSweeperStop = func() { <-swept }
	jfs.handler.spoolLifecycleMu.Unlock()
	start := time.Now()
	time.AfterFunc(first, func() { close(release) })
	if jfs.handler.StopHandlerWithin(limit) {
		t.Fatal("the sweeper still runs")
	}
	if took := time.Since(start); took < first || took > limit+first-300*time.Millisecond {
		t.Fatalf("together they have %v, and the stop took %v", limit, took)
	}
	close(swept)
	if !jfs.handler.StopHandlerWithin(10 * time.Second) {
		t.Fatal("a later stop goes on from there")
	}
}
