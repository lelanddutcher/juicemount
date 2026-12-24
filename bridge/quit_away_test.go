package main

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// serverAnswers: an earlier test can leave this process offline, and a stop then
// ends JuiceFS without waiting.
func serverAnswers(t *testing.T) {
	t.Helper()
	old := serverAway
	t.Cleanup(func() { serverAway = old })
	serverAway = func() bool { return false }
}

func endIfAway() {
	if e := (&engineEnd{}); e.away() {
		e.endNow("test")
	}
}

func directHelperGone() bool {
	globalMu.Lock()
	defer globalMu.Unlock()
	return globalDirectEngine == nil
}

// An upload is under way and waits for the helper, which waits for a server that
// does not answer. Quit ends the helper first, and only after no upload can begin.
func TestQuitWithoutTheServerEndsTheHelperBeforeItsUploads(t *testing.T) {
	for name, away := range map[string]bool{"away": true, "answers": false} {
		t.Run(name, func(t *testing.T) {
			idleDirectHelper(t, ServerConfig{RedisURL: "redis://127.0.0.1:6379/1"})
			old := serverAway
			t.Cleanup(func() { serverAway = old })
			spool, drainer := shutdownTestDrainer(t)
			save := func(name string) {
				f, err := spool.OpenWrite(name)
				if err == nil {
					_, err = f.WriteAt([]byte("bytes"), 0)
				}
				if err == nil {
					err = f.Close()
				}
				if err != nil {
					t.Error(err)
				}
			}
			save("/first.bin")
			var late sync.Once
			serverAway = func() bool {
				late.Do(func() { // the drainer polls every 10 ms
					save("/late.bin")
					time.Sleep(100 * time.Millisecond)
				})
				return away
			}
			entered := make(chan struct{})
			var uploads atomic.Int32
			drainer.SetOnDrainCommit(func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
				if uploads.Add(1) > 1 {
					t.Error("an upload began after the Quit had asked for the server")
					return metadata.DrainCommitResult{SpoolID: item.SpoolID}, nil
				}
				close(entered)
				for end := time.Now().Add(time.Second); !directHelperGone() && time.Now().Before(end); {
					time.Sleep(5 * time.Millisecond)
				}
				return metadata.DrainCommitResult{SpoolID: item.SpoolID, Done: false}, nil
			})
			publishShutdownTestDrainer(t, spool, drainer, nil)
			drainer.Start()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("no upload began")
			}
			if got := quiesceServerThen(500*time.Millisecond, func() { endIfAway() }); got != away {
				t.Fatalf("the stop went through: %v", got)
			}
			if directHelperGone() != away {
				t.Fatalf("helper gone=%v", !away)
			}
			if rows, err := spool.Meta().ListReady(2); away && (err != nil || len(rows) == 0) {
				t.Fatalf("the save must stay for the next start: %v %v", rows, err)
			}
		})
	}
}

// One silent look is not enough to end the helper.
func TestQuitAsksTwiceWhetherTheServerIsAway(t *testing.T) {
	idleDirectHelper(t, ServerConfig{RedisURL: "redis://127.0.0.1:6379/1"})
	old := serverAway
	t.Cleanup(func() { serverAway = old })
	asked := 0
	serverAway = func() bool { asked++; return asked == 1 }
	if endIfAway(); directHelperGone() {
		t.Fatal("ended after one look")
	}
	serverAway = old
	if pin.IsOffline() || serverAway() {
		t.Fatal("without a monitor the server counts as there")
	}
	pin.SetOffline(true)
	defer pin.SetOffline(false)
	if !serverAway() {
		t.Fatal("offline")
	}
}

// The helper asks this app whether the server is away.
func TestTheHelperIsToldWhenTheServerIsAway(t *testing.T) {
	old := serverAway
	t.Cleanup(func() { serverAway = old })
	for _, away := range []bool{true, false} {
		serverAway = func() bool { return away }
		conf := directHelperConfig(func() health.FUSEConfig { return health.FUSEConfig{} }, t.TempDir(), "")
		if conf.Away == nil || conf.Away() != away {
			t.Fatalf("away=%v does not reach the helper", away)
		}
	}
}
