//go:build !serviceclient

package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
)

// slowMac is a simulated Mac whose Starts fail for a while, as the first ones
// after a restart can.
type slowMac struct {
	*simMac
	failures, starts int
	pauses           []time.Duration
	between          func(try int)
}

func newSlowMac(t *testing.T) *slowMac {
	m := &slowMac{simMac: newSimMac(t)}
	engine, recovery := startServingEngine, startRecoveryEngine
	fails := func() bool { m.starts++; return m.starts <= m.failures }
	startServingEngine = func(raw string, real func() string) string {
		if fails() {
			var cfg ServerConfig
			_ = json.Unmarshal([]byte(raw), &cfg)
			if _, err := beginServingDesired(cfg); err != nil { // as the real one, before the owner
				t.Error(err)
			}
			return "error: volume owner already active or unavailable"
		}
		return engine(raw, real)
	}
	startRecoveryEngine = func(r servingDesiredRecord) error {
		if fails() {
			return errors.New("error: volume owner already active or unavailable")
		}
		return recovery(r)
	}
	waitForRecovery = func(_ context.Context, pause time.Duration) bool {
		m.pauses = append(m.pauses, pause)
		if m.between != nil {
			m.between(len(m.pauses))
		}
		return len(m.pauses) < 12
	}
	return m
}

var restarts = map[string]func(*slowMac){
	"power loss":          func(m *slowMac) { m.reboot() },
	"an ordinary restart": func(m *slowMac) { m.quit(); m.reboot() },
}

func TestAFailedStartAfterARestartIsRepeated(t *testing.T) {
	for name, restart := range restarts {
		t.Run(name, func(t *testing.T) {
			m := newSlowMac(t)
			m.launch()
			restart(m)
			m.starts, m.failures = 0, 7
			m.serviceStart()
			if !m.mounted() || m.starts != 8 || recoveryStatus() != "resumed" {
				t.Fatalf("mounted=%v after %d starts, status %q", m.mounted(), m.starts, recoveryStatus())
			}
			want := []time.Duration{2 * time.Second, 5 * time.Second, 15 * time.Second, 30 * time.Second, time.Minute, time.Minute, time.Minute}
			if !slices.Equal(m.pauses, want) {
				t.Fatalf("pauses %v", m.pauses)
			}
		})
	}
}

// The reason stays readable while the service goes on, and the app need not wait
// for all of it.
func TestTheReasonOfAFailedStartIsTold(t *testing.T) {
	m := newSlowMac(t)
	m.launch()
	m.reboot()
	m.starts, m.failures = 0, 1000
	waited := servingRecoveryDone.Load
	m.between = func(int) {
		if waited() != nil {
			t.Error("the app's own start would wait for every repeat")
		}
	}
	m.serviceStart()
	if s := recoveryStatus(); !strings.HasPrefix(s, recoveryStartFailed+": ") || !strings.Contains(s, "already active or unavailable") {
		t.Fatalf("status %q", s)
	}
}

func TestAStopOrTheAppsStartEndsTheRepeats(t *testing.T) {
	for name, tc := range map[string]struct {
		at      func(*slowMac)
		mounted bool
	}{
		"Stop everything": {func(m *slowMac) { m.stop() }, false},
		"Quit":            {func(m *slowMac) { m.quit() }, false},
		"the app's start": {func(m *slowMac) { m.failures = 0; m.launch() }, true},
	} {
		t.Run(name, func(t *testing.T) {
			m := newSlowMac(t)
			m.launch()
			m.reboot()
			m.starts, m.failures = 0, 1000
			after := 0
			m.between = func(try int) {
				if try == 3 {
					tc.at(m)
					after = m.starts
				}
			}
			m.serviceStart()
			if m.mounted() != tc.mounted || m.starts != after || len(m.pauses) != 3 {
				t.Fatalf("mounted=%v, %d starts, %d of them before, %d pauses", m.mounted(), m.starts, after, len(m.pauses))
			}
		})
	}
}

// The app's own start at its launch fails. The person sees the reason, and the
// service brings the volume back by itself.
func TestTheServiceGoesOnAfterTheAppsFailedStart(t *testing.T) {
	m := newSlowMac(t)
	m.failures = 3
	m.serviceStart() // nothing to bring back yet
	ctx, cancel := context.WithCancel(context.Background())
	over := make(chan struct{})
	go func() { serveRecovery(ctx); close(over) }()
	if got := m.launch(); !strings.HasPrefix(got, "error:") {
		t.Fatalf("launch: %q", got)
	}
	for end := time.Now().Add(10 * time.Second); recoveryStatus() != "resumed" && time.Now().Before(end); {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-over:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker outlives the service")
	}
	if !m.mounted() || m.starts != 4 {
		t.Fatalf("mounted=%v after %d starts", m.mounted(), m.starts)
	}
}

// No answer in time is no "no": the service asks itself again.
func TestALateAnswerDoesNotStopTheAutomaticStart(t *testing.T) {
	for _, item := range os.Environ() { // Start refuses the JM_ variables that CI sets
		if key, _, _ := strings.Cut(item, "="); strings.HasPrefix(key, "JM_") {
			t.Setenv(key, "")
		}
	}
	late := forwardServiceCall
	old, oldPath := callServingProcess, servingSocketPath
	t.Cleanup(func() { callServingProcess, servingSocketPath = old, oldPath })
	servingSocketPath = func() (string, error) { return "/x/control.sock", nil }
	callServingProcess = func(context.Context, string, servicecontrol.Request) (servicecontrol.Response, error) {
		return servicecontrol.Response{}, os.ErrDeadlineExceeded
	}
	if mayAskForAutomaticStart(late("auto-start-eligible", nil, nil)) != 1 {
		t.Fatal("a late answer stops the start")
	}
	for want, r := range map[int]servicecontrol.Response{1: {Int: 1}, 0: {Int: 0}} {
		if mayAskForAutomaticStart(r) != want {
			t.Fatalf("%+v", r)
		}
	}
	if mayAskForAutomaticStart(servicecontrol.Response{Error: servingErrBuildDiffers}) != 0 {
		t.Fatal("another build's service was asked to start")
	}
	// The cost of the network goes ahead of a Start, with the time of a Start.
	callServingProcess = func(ctx context.Context, _ string, r servicecontrol.Request) (servicecontrol.Response, error) {
		if end, ok := ctx.Deadline(); r.Method != "network-cost" || r.Build != version.Commit || !ok || time.Until(end) < 10*time.Second {
			t.Errorf("%s has %s", r.Method, time.Until(end))
		}
		return servicecontrol.Response{}, errors.New("enough")
	}
	oldBin := resolveServingJuiceFS
	t.Cleanup(func() { resolveServingJuiceFS = oldBin })
	resolveServingJuiceFS = func() string { return "/a/juicefs" }
	pendingNetworkCost.Lock()
	was := pendingNetworkCost.valid
	pendingNetworkCost.valid = true
	pendingNetworkCost.Unlock()
	t.Cleanup(func() { pendingNetworkCost.Lock(); pendingNetworkCost.valid = was; pendingNetworkCost.Unlock() })
	if got := takeCString(forwardServiceText("start", []string{`{}`}, nil)); !strings.Contains(got, "enough") {
		t.Fatalf("start: %q", got)
	}
}

// A Start says why the owner ended, in the owner's own words.
func TestTheLastWordsOfAnOwner(t *testing.T) {
	scope := appisolation.Scope{Root: t.TempDir()}
	for log, want := range map[string]string{
		"": "", "panic: x\n": "",
		"juicemount-volume-owner: old\njuicemount-volume-owner: the disk is full\n":             ": the disk is full",
		strings.Repeat("a long line\n", 500) + "juicemount-volume-owner: the socket is taken\n": ": the socket is taken",
	} {
		if err := os.WriteFile(filepath.Join(scope.Root, "volume-owner.log"), []byte(log), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := ownerLastWords(scope); got != want {
			t.Errorf("%q, want %q", got, want)
		}
	}
}

// An owner that is still starting is waited for at every Start, and never gets a
// second one beside it.
func TestALivingOwnerIsWaitedFor(t *testing.T) {
	m := newSimMac(t)
	short := "" // the production path of the socket is long, and has a limit
	if runtime.GOOS == "darwin" {
		short = "/private/tmp"
	}
	home, err := os.MkdirTemp(short, "lo")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "c"))
	socket, err := ownerSocketPath()
	if err != nil {
		t.Fatal(err)
	}
	scope, _, err := selectedOwnerScope()
	if err != nil {
		t.Fatal(err)
	}
	owner, _, err := createOwnerIntent(scope, m.cfg)
	if err != nil {
		t.Fatal(err)
	}
	child := &ownerChildResult{done: make(chan struct{})}
	servingOwnerSelection.Lock()
	servingOwnerSelection.intent, servingOwnerSelection.childResult, servingOwnerSelection.selected = owner, child, false
	servingOwnerSelection.Unlock()
	wait, answer := ownerStartWait, ownerAnswerWait
	t.Cleanup(func() {
		ownerStartWait, ownerAnswerWait = wait, answer
		servingOwnerSelection.Lock()
		servingOwnerSelection.intent, servingOwnerSelection.childResult, servingOwnerSelection.selected = volumeOwnerIntent{}, nil, false
		servingOwnerSelection.Unlock()
	})
	ownerStartWait, ownerAnswerWait = 300*time.Millisecond, 100*time.Millisecond
	if _, err := selectVolumeOwner(m.cfg); err == nil || !strings.Contains(err.Error(), "still starting") {
		t.Fatalf("an owner that does not answer yet: %v", err)
	}
	if now, err := readOwnerIntent(scope); err != nil || now != owner {
		t.Fatalf("another owner was chosen beside it: %+v %v", now, err)
	}
	ownerStartWait = 20 * time.Second
	process := &volumeOwner{instance: owner.Instance, root: scope.Root, config: owner.ConfigDigest, intentBound: true, intent: owner, ops: map[string]*volumeOwnerOperation{}}
	listening := make(chan *servicecontrol.Server, 1)
	go func() {
		time.Sleep(500 * time.Millisecond)
		server, err := servicecontrol.Listen(socket)
		listening <- server
		if err == nil {
			_ = server.Serve(process.dispatch)
		}
	}()
	got, err := selectVolumeOwner(m.cfg)
	if server := <-listening; server != nil {
		defer server.Close()
	}
	if err != nil || got != owner {
		t.Fatalf("%+v %v", got, err)
	}
}
