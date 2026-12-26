package health

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/liveness"
)

func there(file string) bool { _, err := os.Stat(file); return err == nil }

func within(t *testing.T, what string, limit time.Duration, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(limit); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("not within %v: %s", limit, what)
		}
	}
}

// goneMonitor asks every 40 ms, and 200 ms more before it ends calls. An app that crashed
// has left its file. Only one EndCallsWhenGone for each monitor: Stop ends only the last one.
func goneMonitor(t *testing.T, opts ...ReachabilityOption) (r *Reachability, d *fakeDialer, file string) {
	t.Helper()
	t.Cleanup(liveness.NoDoubt)
	d = &fakeDialer{reachable: true}
	r = NewReachability("ignored:0", append([]ReachabilityOption{withDialer(d), WithBaseInterval(40 * time.Millisecond), WithDialTimeout(30 * time.Millisecond)}, opts...)...)
	r.goneLook = 200 * time.Millisecond
	file = filepath.Join(t.TempDir(), "server-gone")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	r.EndCallsWhenGone(file)
	if there(file) {
		t.Error("the file of an app that crashed is still there")
	}
	t.Cleanup(r.Stop)
	return r, d, file
}

// "Offline" is said at once. Calls that wait end only when the server has given no sign
// for longer, and the file is away before anybody hears that the server is back.
func TestCallsEndOnlyWhenTheServerIsGone(t *testing.T) {
	r, d, file := goneMonitor(t)
	var offlineAt, fileAtBack atomic.Int64
	r.OnChange(func(up bool, _ string) {
		if !up {
			offlineAt.Store(time.Now().UnixNano())
		} else if there(file) {
			fileAtBack.Store(1)
		} else {
			fileAtBack.Store(-1)
		}
	})
	r.Start()
	within(t, "a first answer", time.Second, func() bool { return r.TimeSinceLastReachable() > 0 })
	if there(file) || liveness.InDoubt() {
		t.Error("the server is there, and calls end or answers are held")
	}
	d.setReachable(false)
	within(t, "doubt", time.Second, liveness.InDoubt)
	within(t, "offline", time.Second, func() bool { return offlineAt.Load() != 0 })
	within(t, "the file", 2*time.Second, func() bool { return there(file) })
	if took := time.Since(time.Unix(0, offlineAt.Load())); took < 190*time.Millisecond {
		t.Errorf("calls end %v after the app says offline: nobody asked again", took)
	}
	d.setReachable(true)
	within(t, "online again", 2*time.Second, func() bool { return fileAtBack.Load() != 0 })
	if fileAtBack.Load() != -1 {
		t.Error("the app says online, and calls still end")
	}
	if liveness.InDoubt() {
		t.Error("the server answers, and is still in doubt")
	}
}

// A question may take far longer when the last answers were slow. The doubt does not
// wait for that: the answer is late long before.
func TestLateAnswerIsADoubt(t *testing.T) {
	r, _, _ := goneMonitor(t)
	r.adaptive, r.srtt, r.rttvar, r.maxDialTimeout = true, 10*time.Millisecond, time.Second, 4*time.Second
	asked, ended := make(chan struct{}), make(chan bool, 1)
	r.remoteProbe = func(ctx context.Context) (time.Duration, error) {
		close(asked)
		<-ctx.Done()
		return 0, ctx.Err()
	}
	liveness.Reset()
	go func() { ended <- r.probe() }()
	<-asked
	within(t, "doubt", 2*time.Second, liveness.InDoubt)
	select {
	case <-ended:
		t.Error("the question had ended, so this shows nothing")
	default:
	}
	<-ended
}

// A server that only pauses answers one of the questions, or another client of it.
func TestAPauseEndsNoCall(t *testing.T) {
	for name, sign := range map[string]func(*fakeDialer, *atomic.Int64){
		"one of the questions": func(d *fakeDialer, _ *atomic.Int64) { d.setReachable(true) },
		"a reply to another client": func(_ *fakeDialer, reply *atomic.Int64) {
			reply.Store(time.Now().UnixNano())
		},
	} {
		t.Run(name, func(t *testing.T) {
			var reply atomic.Int64
			r, d, file := goneMonitor(t, WithLivenessHook(func() time.Duration { return time.Since(time.Unix(0, reply.Load())) }))
			d.setReachable(false)
			var signed atomic.Bool
			r.OnChange(func(up bool, _ string) {
				if !up && !signed.Swap(true) {
					time.AfterFunc(100*time.Millisecond, func() { sign(d, &reply) })
				}
			})
			r.Start()
			within(t, "offline", time.Second, signed.Load)
			for end := time.Now().Add(280 * time.Millisecond); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
				if there(file) {
					t.Fatal("calls end, and the server gave a sign")
				}
			}
		})
	}
}

func TestServerGoneFileGoesAway(t *testing.T) {
	r, d, file := goneMonitor(t)
	d.setReachable(false)
	r.Start()
	within(t, "the file", 3*time.Second, func() bool { return there(file) })
	r.Stop()
	if there(file) {
		t.Error("the app has stopped, and calls still end")
	}
}

// The app starts without a link, and nothing changes that anybody could hear of.
func TestCallsEndAfterAStartWithoutALink(t *testing.T) {
	r, d, file := goneMonitor(t)
	d.setReachable(false)
	r.SeedUnreachable()
	r.Start()
	within(t, "the file", 2*time.Second, func() bool { return there(file) })
	d.setReachable(true)
	within(t, "the file is away", 2*time.Second, func() bool { return !there(file) })
}

// Outages one after the other do not make the app slower to see the next one. A link
// that is really slow still gets more time.
func TestAnswerAfterAnOutageIsNoMeasure(t *testing.T) {
	r, _, _ := goneMonitor(t)
	r.adaptive, r.maxDialTimeout = true, 4*time.Second
	var rtt time.Duration
	r.remoteProbe = func(context.Context) (time.Duration, error) {
		if rtt == 0 {
			return 0, os.ErrDeadlineExceeded
		}
		return rtt, nil
	}
	ask := func(took time.Duration) { rtt = took; r.probeAndUpdate() }
	usual := r.effectiveDialTimeout()
	for range 3 {
		ask(time.Millisecond)
		if ask(0); !r.Reachable() {
			t.Fatal("one question without an answer is no outage")
		}
		if ask(0); r.Reachable() {
			t.Fatal("no outage")
		}
		ask(900 * time.Millisecond)
		if got := r.effectiveDialTimeout(); !r.Reachable() || got != usual {
			t.Fatalf("after an outage a question gets %v, and %v before", got, usual)
		}
	}
	ask(900 * time.Millisecond)
	if got := r.effectiveDialTimeout(); got < 900*time.Millisecond {
		t.Errorf("a slow link gets %v", got)
	}
}

// The writer of the file can be in the middle of it when the server is back. The file
// is taken away after that, or it came back and new calls were refused.
func TestServerGoneFileIsNotWrittenLater(t *testing.T) {
	r, d, file := goneMonitor(t)
	began := make(chan struct{}, 64)
	writeGoneFile = func(name string, data []byte, mode os.FileMode) error {
		began <- struct{}{}
		time.Sleep(300 * time.Millisecond)
		return os.WriteFile(name, data, mode)
	}
	defer func() { r.Stop(); writeGoneFile = os.WriteFile }()
	var back atomic.Bool
	r.OnChange(func(up bool, _ string) { back.Store(up) })
	d.setReachable(false)
	r.Start()
	<-began
	d.setReachable(true)
	within(t, "online", 3*time.Second, back.Load)
	time.Sleep(400 * time.Millisecond)
	if there(file) {
		t.Error("the file came back after the app had said that it is online")
	}
}
