//go:build !serviceclient

package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// hangingSteps are the three steps of a stop that can fail after macOS has let the
// volume go. Each makes its step fail until the returned function is called.
var hangingSteps = map[string]func(t *testing.T) (over func()){
	"a call of the volume hangs": func(t *testing.T) func() {
		var hangs atomic.Bool
		hangs.Store(true)
		old := quiesceVolumeCalls
		t.Cleanup(func() { quiesceVolumeCalls = old })
		quiesceVolumeCalls = func(s *jmnfs.Server, limit time.Duration) bool { return !hangs.Load() && old(s, limit) }
		return func() { hangs.Store(false) }
	},
	"an upload hangs": func(t *testing.T) func() {
		done := make(chan struct{})
		globalMu.Lock()
		globalSpoolSweepDone = done
		globalMu.Unlock()
		over := sync.OnceFunc(func() { close(done) })
		t.Cleanup(over)
		return over
	},
	"JuiceFS does not end": func(t *testing.T) func() {
		var stays atomic.Bool
		stays.Store(true)
		old := stopSelectedOwner
		t.Cleanup(func() { stopSelectedOwner = old })
		stopSelectedOwner = func(f *ownerFacade, id string) (volumeOwnerReceipt, error) {
			if stays.Load() {
				return volumeOwnerReceipt{OperationState: "error", StopResult: "retained: JuiceFS did not end"}, errors.New("JuiceFS did not end")
			}
			return old(f, id)
		}
		return func() { stays.Store(false) }
	},
}

// stuckMac is a simulated Mac with a stop that failed behind the unmount.
type stuckMac struct {
	*simMac
	over func() // what hung goes on
}

func newStuckMac(t *testing.T, level, step, method string, ints ...int) *stuckMac {
	t.Helper()
	m := hangingMac(t, level, step)
	m.stopFails(method, ints...)
	return m
}

// hangingMac has the volume on. Its next stop will fail.
func hangingMac(t *testing.T, level, step string) *stuckMac {
	t.Helper()
	shortStopLimits(t, 60*time.Millisecond)
	m := newSimMac(t)
	m.cfg.EngineLevel = level
	if got := m.launch(); got != "started" || !m.mounted() {
		t.Fatalf("launch: %q mounted=%v", got, m.mounted())
	}
	return &stuckMac{simMac: m, over: hangingSteps[step](t)}
}

func (m *stuckMac) stopFails(method string, ints ...int) {
	m.t.Helper()
	if r := m.call(method, ints...); r.Int != 0 || m.mounted() || !stopUnderWay() || !unfinishedStop.Load() {
		m.t.Fatalf("%s must fail behind the unmount: %+v mounted=%v under way=%v", method, r, m.mounted(), stopUnderWay())
	}
}

func eachHangingStep(t *testing.T, run func(t *testing.T, level, step string)) {
	for _, level := range []string{"fuse", "direct"} {
		for step := range hangingSteps {
			t.Run(level+"/"+step, func(t *testing.T) { run(t, level, step) })
		}
	}
}

// whole: the volume is on, and nothing is left of the failed stop.
func (m *stuckMac) whole() {
	m.t.Helper()
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	if !m.mounted() || stopUnderWay() || unfinishedStop.Load() || currentMountProblem() != nil {
		m.t.Fatalf("mounted=%v, stop under way=%v, problem %+v", m.mounted(), stopUnderWay(), currentMountProblem())
	}
}

// service runs the service's own worker, which has no pauses in this test.
func (m *stuckMac) service() (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	waitForRecovery = func(ctx context.Context, _ time.Duration) bool {
		time.Sleep(5 * time.Millisecond)
		return ctx.Err() == nil
	}
	done := make(chan struct{})
	go func() { serveRecovery(ctx); close(done) }()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	m.t.Cleanup(stop)
	return stop
}

// appOpen: the app asks for the state again and again, until close.
func (m *stuckMac) appOpen() (close func()) {
	oldStays, oldLooks := appStaysOpen, appLookEnds
	m.t.Cleanup(func() { appStaysOpen, appLookEnds = oldStays, oldLooks })
	appStaysOpen = 30 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer func() { done <- struct{}{} }()
		for ctx.Err() == nil {
			noteAppRequest("stats")
			time.Sleep(5 * time.Millisecond)
		}
	}()
	close = sync.OnceFunc(func() { cancel(); <-done })
	m.t.Cleanup(close)
	return close
}

func (m *stuckMac) comesBack(limit time.Duration) bool {
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if globalLifecycleMu.TryLock() {
			on := m.mounted() && !stopUnderWay()
			globalLifecycleMu.Unlock()
			if on {
				return true
			}
		}
	}
	return false
}

// The probe of the review: a Quit fails, and what hung goes on. The next start of
// the app, or a click on Start, has the volume without a second Quit.
func TestTheNextStartFinishesAFailedQuit(t *testing.T) {
	eachHangingStep(t, func(t *testing.T, level, step string) {
		for _, how := range []string{"start-automatic", "start"} {
			t.Run(how, func(t *testing.T) {
				m := newStuckMac(t, level, step, "quit", 1)
				m.over()
				if m.call("auto-start-eligible").Int != 1 || m.call("is-running").Int != 0 {
					t.Fatal("the app would not ask for a start")
				}
				if r := m.call(how); strings.HasPrefix(r.Text, "error:") || r.Text == automaticStartSuperseded || r.Error != "" {
					t.Fatalf("%+v", r)
				}
				m.whole()
			})
		}
	})
}

// The stop cannot end yet. The person reads that, and the volume comes back by
// itself when the stop can end, also with the app closed: somebody asked for it.
func TestAStartDuringAStopThatCannotEndIsRemembered(t *testing.T) {
	eachHangingStep(t, func(t *testing.T, level, step string) {
		for _, stop := range []string{"quit", "shutdown-forced"} {
			t.Run(stop, func(t *testing.T) {
				var ints []int
				if stop == "quit" {
					ints = []int{1}
				}
				m := newStuckMac(t, level, step, stop, ints...)
				if r := m.call("start"); r.Text != stopNotFinished {
					t.Fatalf("%+v", r)
				}
				if startOnceMore(context.Background()); recoveryStatus() == "resumed" {
					t.Fatal("\"resumed\" for a service that is stopping")
				}
				if p := currentMountProblem(); p == nil || p.Kind != mountProblemStopping {
					t.Fatalf("the menu says %+v", p)
				}
				m.service()
				time.Sleep(50 * time.Millisecond)
				m.over()
				if !m.comesBack(20 * time.Second) {
					t.Fatalf("the volume stays away: %s", recoveryStatus())
				}
				m.whole()
			})
		}
	})
}

// Nobody clicks anything after the failed Quit, and the app stays open. The service
// runs all the time, as on a Mac.
func TestAFailedQuitWithTheAppOpenBringsTheVolumeBack(t *testing.T) {
	eachHangingStep(t, func(t *testing.T, level, step string) {
		m := hangingMac(t, level, step)
		m.appOpen()
		m.service()
		time.Sleep(50 * time.Millisecond) // its look at the start is over
		m.stopFails("quit", 1)
		time.Sleep(50 * time.Millisecond)
		m.over()
		if !m.comesBack(20 * time.Second) {
			t.Fatalf("the volume stays away: %s", recoveryStatus())
		}
		m.whole()
	})
}

// The volume comes back after the failed Quit, and its first starts fail before
// they have written anything down.
func TestTheVolumeComesBackAfterAFailedQuitAndTwoFailedStarts(t *testing.T) {
	m := newStuckMac(t, "direct", "an upload hangs", "quit", 1)
	start, tries := startServingEngine, 0
	startServingEngine = func(raw string, real func() string) string {
		if tries++; tries <= 2 {
			return "error: cannot read the settings"
		}
		return start(raw, real)
	}
	t.Cleanup(func() { startServingEngine = start })
	m.appOpen()
	m.service()
	m.over()
	if !m.comesBack(20*time.Second) || tries != 3 {
		t.Fatalf("the volume stays away after %d starts: %s", tries, recoveryStatus())
	}
	m.whole()
}

// While the service looks whether the app is still open, the person starts the
// volume and quits again. That Quit counts, not the one before.
func TestANewerQuitCountsAfterAFailedOne(t *testing.T) {
	m := newStuckMac(t, "direct", "an upload hangs", "quit", 1)
	m.over()
	globalLifecycleMu.Lock()
	over := finishStop()
	globalLifecycleMu.Unlock()
	if !over {
		t.Fatal("nothing hangs any more")
	}
	t.Cleanup(func() { appAskedAt.Store(0) })
	waitForRecovery = func(context.Context, time.Duration) bool {
		if r := m.call("start"); strings.HasPrefix(r.Text, "error:") {
			t.Fatal(r.Text)
		}
		if m.call("quit", 1).Int != 1 {
			t.Fatal("this Quit has nothing in its way")
		}
		appAskedAt.Store(time.Now().Add(time.Hour).UnixNano())
		return true
	}
	bringBackAfterQuit(context.Background())
	if m.mounted() || !servingEngineIdle() {
		t.Fatal("the volume came back after the newer Quit")
	}
}

// A start that is repeated has pauses of up to a minute. While it waits for an old
// stop they stay at 15 seconds.
func TestTheRepeatsOfAStartLookAtAnUnfinishedStopOften(t *testing.T) {
	m := newStuckMac(t, "direct", "a call of the volume hangs", "quit", 1)
	if r := m.call("start"); r.Text != stopNotFinished {
		t.Fatalf("%+v", r)
	}
	var pauses []time.Duration
	waitForRecovery = func(_ context.Context, pause time.Duration) bool {
		pauses = append(pauses, pause)
		return len(pauses) < 6
	}
	startUntilItRuns(context.Background())
	if len(pauses) != 6 || slices.Max(pauses) != 15*time.Second {
		t.Fatalf("pauses %v", pauses)
	}
}

// finished waits until the service has ended the stop, and gives it time for a
// wrong start.
func (m *stuckMac) finished() {
	m.t.Helper()
	for end := time.Now().Add(20 * time.Second); !servingEngineIdle(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			m.t.Fatalf("the stop does not end: %s", recoveryStatus())
		}
	}
	time.Sleep(200 * time.Millisecond)
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	if m.mounted() || !servingEngineIdle() || unfinishedStop.Load() {
		m.t.Fatalf("mounted=%v idle=%v (%s)", m.mounted(), servingEngineIdle(), recoveryStatus())
	}
}

// The person ends the app all the same ("Quit anyway"). The stop ends without it,
// and the next start has the volume.
func TestAFailedQuitWithoutTheAppEndsAndStaysOff(t *testing.T) {
	m := newStuckMac(t, "fuse", "JuiceFS does not end", "quit", 1)
	closeApp := m.appOpen()
	time.Sleep(20 * time.Millisecond)
	closeApp()
	fewLooks(t)
	m.service()
	m.over()
	m.finished()
	if got := m.launch(); got != "started" {
		t.Fatalf("the next start: %q", got)
	}
	m.whole()
}

// The person's own Stop fails. The service finishes it, and the volume stays off
// until somebody starts it, also with the app open.
func TestAFailedStopEndsAndStaysOff(t *testing.T) {
	for _, method := range []string{"shutdown-forced", "stop-mount"} {
		t.Run(method, func(t *testing.T) {
			m := newStuckMac(t, "direct", "an upload hangs", method)
			m.appOpen()
			m.service()
			m.over()
			m.finished()
			if got := m.launch(); got != "left alone" || m.mounted() {
				t.Fatalf("the person's Stop did not last: %q", got)
			}
			if r := m.call("start"); strings.HasPrefix(r.Text, "error:") {
				t.Fatal(r.Text)
			}
			m.whole()
		})
	}
}

// The service is killed between the failed Quit and its end. The app is still open,
// or somebody had asked for the volume, or neither.
func TestAKillAfterAFailedQuit(t *testing.T) {
	for name, tc := range map[string]struct{ open, asked, back bool }{
		"the app is open":         {open: true, back: true},
		"a start had been wanted": {asked: true, back: true},
		"nobody is there":         {},
	} {
		t.Run(name, func(t *testing.T) {
			m := newStuckMac(t, "fuse", "JuiceFS does not end", "quit", 1)
			if tc.asked && m.call("start").Text != stopNotFinished {
				t.Fatal("this start must fail")
			}
			m.over()
			m.dropEngine()
			if tc.open {
				m.appOpen()
			}
			m.service()
			if got := m.comesBack(time.Second); got != tc.back {
				t.Fatalf("back=%v (%s)", got, recoveryStatus())
			}
			if !tc.back && m.launch() != "started" {
				t.Fatal("the next start does not help")
			}
			m.whole()
		})
	}
}

// Everything at once: two starts, Mount Now and a Quit, while the service finishes
// the stop. The last word counts, and never do two volumes run.
func TestStartsAndAQuitDuringTheEndOfAFailedQuit(t *testing.T) {
	for _, last := range []string{"quit", "start"} {
		t.Run(last, func(t *testing.T) {
			m := newStuckMac(t, "direct", "a call of the volume hangs", "quit", 1)
			m.service()
			var all sync.WaitGroup
			for _, method := range []string{"start", "start-automatic", "start"} {
				all.Go(func() { m.call(method) })
			}
			all.Go(func() { mountNowOverHTTP(m.cfg.MountPoint) })
			time.Sleep(20 * time.Millisecond)
			m.over()
			all.Wait()
			if last == "start" {
				if !m.comesBack(20 * time.Second) {
					t.Fatal("no volume")
				}
				m.whole()
				return
			}
			// The service may be about to start the volume: a Quit is the last word.
			for i := 0; m.call("quit", 1).Int != 1; i++ {
				if i == 20 {
					t.Fatalf("Quit refused: %+v", lastShutdownOutcome())
				}
			}
			fewLooks(t)
			m.finished()
			if m.launch() != "started" {
				t.Fatal("the next start")
			}
			m.whole()
		})
	}
}

// fewLooks: the service soon knows that the app has ended.
func fewLooks(t *testing.T) {
	old := appLookEnds
	t.Cleanup(func() { appLookEnds = old })
	appLookEnds = 5
}

// The service looks at the last session only after a person's Start in it has
// ended. That volume is its own, and not left over from a service that died.
func TestTheLookAtTheLastSessionComesAfterAStart(t *testing.T) {
	m := newSimMac(t)
	if r := m.call("start"); strings.HasPrefix(r.Text, "error:") {
		t.Fatal(r.Text)
	}
	asked := 0
	retire := retireOrphanNFS
	retireOrphanNFS = func(ctx context.Context, path string) (bool, error) { asked++; return retire(ctx, path) }
	t.Cleanup(func() { retireOrphanNFS = retire })
	resumeConfirmedServingOnce(context.Background())
	if !m.mounted() || recoveryStatus() != "resumed" || asked != 0 {
		t.Fatalf("mounted=%v, %s, the eject helper was asked %d times", m.mounted(), recoveryStatus(), asked)
	}
	// The same, when the look had begun before the Start, and the volume is ejected.
	desired, err := readServingDesired()
	if err != nil {
		t.Fatal(err)
	}
	m.unmount()
	if held := resumeServingNow(context.Background(), desired); held != "" {
		t.Fatalf("held: %s", held)
	}
	if r, err := readServingDesired(); err != nil || r.Desired != "running" {
		t.Fatalf("%v, the record of a volume that runs says %q", err, r.Desired)
	}
}

func mountNowOverHTTP(path string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/mount-now", nil)
	r.Header.Set("X-JM-Control", "1")
	r.RemoteAddr = "127.0.0.1:1"
	r.Host = "127.0.0.1"
	w := httptest.NewRecorder()
	handleMountNowHTTP(w, r)
	return w
}

// Mount Now after a failed Quit is a wish for the volume, not an error.
func TestMountNowAfterAFailedQuit(t *testing.T) {
	m := newStuckMac(t, "fuse", "JuiceFS does not end", "quit", 1)
	m.over()
	if w := mountNowOverHTTP(m.cfg.MountPoint); w.Code != http.StatusAccepted || !strings.Contains(w.Body.String(), `"ok":true`) {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	m.service()
	if !m.comesBack(20 * time.Second) {
		t.Fatalf("no volume: %s", recoveryStatus())
	}
	m.whole()
}
