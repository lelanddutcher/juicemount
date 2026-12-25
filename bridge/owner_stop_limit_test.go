//go:build !serviceclient

package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// An owner that stands still is asked again in the same Stop. All questions share
// one limit, and the reason stays the same.
func TestAllQuestionsToASilentOwnerShareOneLimit(t *testing.T) {
	oldLimit, oldLeast := ownerStopLimit, ownerStopLeast
	t.Cleanup(func() { ownerStopLimit, ownerStopLeast = oldLimit, oldLeast; ownerStop.silent = nil })
	ownerStopLimit, ownerStopLeast = 300*time.Millisecond, 100*time.Millisecond

	dir, err := os.MkdirTemp("", "ow") // a Unix socket path has a small limit
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "o.sock")
	l, err := net.Listen("unix", socket) // it takes connections and says nothing
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	f := &ownerFacade{client: &volumeOwnerClient{path: socket}}
	ask := func() (error, time.Duration) {
		began := time.Now()
		_, err := f.stop("id")
		return err, time.Since(began)
	}

	beginOwnerStop()
	first, took := ask()
	if first == nil || took < 250*time.Millisecond || took > 2*time.Second {
		t.Fatalf("the first question: %v after %v", first, took)
	}
	if again, took := ask(); again != first || took > 50*time.Millisecond {
		t.Fatalf("the second question of the same Stop: %v after %v", again, took)
	}
	beginOwnerStop()
	ownerStop.until = time.Now() // the uploads had taken all the time
	if err, took := ask(); err == nil || took < 80*time.Millisecond || took > 2*time.Second {
		t.Fatalf("a late first question: %v after %v", err, took)
	}
	beginOwnerStop()
	l.Close()
	if err, _ := ask(); err == nil {
		t.Fatal("no owner")
	}
	if ownerStop.silent != nil {
		t.Fatal("an owner that is gone at once counts as one that had its time")
	}
}

// notDoneYet is a context whose limit has passed and that does not say so yet.
type notDoneYet struct {
	context.Context
	until time.Time
}

func (c notDoneYet) Deadline() (time.Time, bool) { return c.until, true }

func TestTheConnectionCanEndBeforeItsContext(t *testing.T) {
	t.Cleanup(func() { ownerStop.silent = nil })
	for _, c := range []struct {
		left   time.Duration
		silent bool
	}{{-time.Millisecond, true}, {time.Minute, false}} {
		beginOwnerStop()
		noteOwnerSilent(notDoneYet{context.Background(), time.Now().Add(c.left)}, os.ErrDeadlineExceeded)
		if got := ownerStop.silent != nil; got != c.silent {
			t.Errorf("%v before the limit: counts as silent %v, want %v", c.left, got, c.silent)
		}
	}
}

// After a Quit that failed, the service writes in its log what it does. A Stop that
// ended had closed the file.
func TestTheLogTellsHowAFailedQuitWentOn(t *testing.T) {
	m := newStuckMac(t, "direct", "a call of the volume hangs", "quit", 1)
	log := filepath.Join(t.TempDir(), "service.log")
	t.Cleanup(func() { _ = jmlog.Init(jmlog.Config{}) })
	globalLifecycleMu.Lock()
	r, err := readServingDesired()
	if err == nil {
		r.Config.LogFile, r.Config.LogLevel = log, "info"
		err = writeServingDesired(r)
	}
	globalLifecycleMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	old := servingProcessMode.Swap(true)
	t.Cleanup(func() { servingProcessMode.Store(old) })
	m.service()
	m.appOpen()
	m.over()
	want := []string{"the stop is finished now", "the volume comes back after a Quit that did not end the app"}
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		data, _ := os.ReadFile(log)
		missing := ""
		for _, line := range want {
			if quoted, _ := json.Marshal(line); !strings.Contains(string(data), string(quoted)) {
				missing = line
			}
		}
		if missing == "" {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("the log has no %q:\n%s", missing, data)
		}
	}
}
