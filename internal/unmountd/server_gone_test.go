package unmountd

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/procid"
)

var servingProcess = procid.ID{PID: 4711, Start: 7}

// servedMount is a receipt that servingProcess registered. gone answers for that
// process only. When the server is gone, an ordinary unmount never returns.
func servedMount(t *testing.T, op string, pol Policy, gone *atomic.Bool, reg RegisterRequest, entry Entry) (*fakeKernel, *Service, string) {
	t.Helper()
	k := newFake(rootEntry(), entry)
	root := testRoot(t)
	st, err := OpenStore(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := NewService(Config{Store: st, Kernel: k, Policy: pol, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.Close)
	svc.processGone = func(id procid.ID) bool { return id == servingProcess && gone.Load() }
	caller := service()
	caller.Process = servingProcess
	reg.OpID = op
	if _, err := svc.Register(caller, reg); err != nil {
		t.Fatal(err)
	}
	return k, svc, root
}

func (k *fakeKernel) kill(fsid FSID, gone *atomic.Bool) {
	k.mu.Lock()
	k.dead[fsid] = true
	k.mu.Unlock()
	gone.Store(true)
}

// The service died with writes on their way. One ordinary unmount would hang in
// the kernel and block every later one, so the first call must be the force.
func TestOrphanOfADeadServiceIsForcedFirst(t *testing.T) {
	var gone atomic.Bool
	k, svc, _ := servedMount(t, "op-1", fastPolicy(), &gone, nfsRegister(""), ourEntry())
	k.kill(ourFSID, &gone)
	began := time.Now()
	if err := svc.Disconnected(testUID, "op-1", LivenessUnknown); err != nil {
		t.Fatal(err)
	}
	if !waitFor(t, 2*time.Second, stateIs(svc, "op-1", StateRetired)) {
		t.Fatalf("calls %q", flagsOf(k.recorded()))
	}
	if got := flagsOf(k.recorded()); got != "F" || time.Since(began) < svc.pol.OrphanReclaim {
		t.Fatalf("calls %q after %v", got, time.Since(began))
	}
}

// It only lost its connection: an ordinary unmount, and never a force.
func TestOrphanOfALivingServiceIsNeverForced(t *testing.T) {
	var gone atomic.Bool
	k, svc, _ := servedMount(t, "op-1", fastPolicy(), &gone, nfsRegister(""), ourEntry())
	k.busy[ourFSID] = true
	if err := svc.Disconnected(testUID, "op-1", LivenessUnknown); err != nil {
		t.Fatal(err)
	}
	if !waitFor(t, 2*time.Second, func() bool { return len(k.recorded()) > 3 }) {
		t.Fatal("no ordinary tries")
	}
	if got := flagsOf(k.recorded()); strings.Contains(got, "F") || !entryPresent(k) {
		t.Fatalf("calls %q", got)
	}
}

// juicefs behind a macFUSE mount is another process and can live.
func TestAMacFUSEReceiptIsNotForcedByTheServicesEnd(t *testing.T) {
	var gone atomic.Bool
	onName := "/Users/u/.juicemount/fuse/" + testToken + "/" + strings.Repeat("0", 15) + "1/mount"
	entry := Entry{FSID: otherFSID, Owner: testUID, Type: "macfuse", MntOnName: onName, MntFromName: "JuiceFS:zpool"}
	k, svc, _ := servedMount(t, "op-1", fastPolicy(), &gone, RegisterRequest{Type: TypeMacFUSE, FSID: otherFSID, Token: testToken,
		MntOnName: onName, MntFromName: "JuiceFS:zpool", Generation: 1}, entry)
	k.busy[otherFSID] = true
	gone.Store(true)
	if err := svc.Disconnected(testUID, "op-1", LivenessUnknown); err != nil {
		t.Fatal(err)
	}
	if !waitFor(t, 2*time.Second, func() bool { return len(k.recorded()) > 3 }) {
		t.Fatal("no ordinary tries")
	}
	if got := flagsOf(k.recorded()); strings.Contains(got, "F") {
		t.Fatalf("calls %q", got)
	}
}

// The owner asked for an ordinary unmount, a file was open, and the owner died
// before the next try.
func TestAnOrdinaryJobTurnsToForceWhenItsServerDies(t *testing.T) {
	var gone atomic.Bool
	pol := fastPolicy()
	pol.BackoffMin, pol.BackoffMax = 200*time.Millisecond, 200*time.Millisecond
	k, svc, _ := servedMount(t, "op-1", pol, &gone, nfsRegister(""), ourEntry())
	k.busy[ourFSID] = true
	_, _ = retire(t, svc, "op-1", RetireRequest{Liveness: LivenessAlive}, 20*time.Millisecond)
	// The job goes on without its caller: on a busy machine the first try is later.
	waitFor(t, 2*time.Second, func() bool { return len(k.recorded()) > 0 })
	if got := flagsOf(k.recorded()); got != "N" {
		t.Fatalf("calls %q", got)
	}
	k.kill(ourFSID, &gone)
	if !waitFor(t, 2*time.Second, stateIs(svc, "op-1", StateRetired)) {
		t.Fatalf("calls %q", flagsOf(k.recorded()))
	}
	if got := flagsOf(k.recorded()); got != "NF" {
		t.Fatalf("calls %q", got)
	}
}

// A Stop gave up and withdrew its request, and then the service died: there is
// nothing left to keep. While the service lives, the withdrawal holds.
func TestAWithdrawnOrphanIsForcedWhenItsServerIsDead(t *testing.T) {
	for _, dead := range []bool{false, true} {
		var gone atomic.Bool
		k, svc, _ := servedMount(t, "op-1", fastPolicy(), &gone, nfsRegister(""), ourEntry())
		if _, err := svc.Cancel(service(), "op-1"); err != nil {
			t.Fatal(err)
		}
		if dead {
			k.kill(ourFSID, &gone)
		}
		if err := svc.Disconnected(testUID, "op-1", LivenessUnknown); err != nil {
			t.Fatal(err)
		}
		if dead {
			if !waitFor(t, 2*time.Second, stateIs(svc, "op-1", StateRetired)) || flagsOf(k.recorded()) != "F" {
				t.Fatalf("dead: calls %q", flagsOf(k.recorded()))
			}
			continue
		}
		time.Sleep(4 * svc.pol.OrphanReclaim)
		if got := flagsOf(k.recorded()); got != "" {
			t.Fatalf("alive: calls %q", got)
		}
	}
}

// The proof survives a new start of the helper, for example after an update. A
// receipt of an older helper has none, and is treated as before.
func TestTheServerIsKnownAfterANewStartOfTheHelper(t *testing.T) {
	var gone atomic.Bool
	k, svc, root := servedMount(t, "op-1", fastPolicy(), &gone, nfsRegister(""), ourEntry())
	svc.Close()
	st, err := OpenStore(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := st.Server(testUID, "op-1"); got != servingProcess {
		t.Fatalf("server %+v", got)
	}
	// An older helper reads every *.json file and refuses what it does not know.
	if rs, err := st.List(testUID); err != nil || len(rs) != 1 {
		t.Fatalf("%v %v", rs, err)
	}
	svc2, err := NewService(Config{Store: st, Kernel: k, Policy: fastPolicy()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc2.Close)
	svc2.processGone = svc.processGone
	k.kill(ourFSID, &gone)
	rep, err := svc2.SweepAtLaunch()
	if err != nil || ArmLaunchOrphans(svc2, rep, t.Logf) != 1 {
		t.Fatalf("%v %v", rep, err)
	}
	if !waitFor(t, 2*time.Second, stateIs(svc2, "op-1", StateRetired)) || flagsOf(k.recorded()) != "F" {
		t.Fatalf("calls %q", flagsOf(k.recorded()))
	}
	if _, err := os.Stat(st.serverPath(testUID, "op-1")); !os.IsNotExist(err) {
		t.Fatalf("the file of a retired mount stays: %v", err)
	}
}

// A file that an older helper left must not speak for a new receipt, and a
// broken one proves nothing.
func TestTheServerFileBelongsToItsReceipt(t *testing.T) {
	var gone atomic.Bool
	_, svc, _ := servedMount(t, "op-1", fastPolicy(), &gone, nfsRegister(""), ourEntry())
	st := svc.store
	r, err := st.Get(testUID, "op-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(st.path(testUID, "op-1")); err != nil {
		t.Fatal(err)
	}
	if err := st.Put(r); err != nil {
		t.Fatal(err)
	}
	if got := st.Server(testUID, "op-1"); got != (procid.ID{}) || got.Gone() {
		t.Fatalf("server %+v", got)
	}
	if err := os.WriteFile(st.serverPath(testUID, "op-1"), []byte(`{"pid":47`), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := st.Server(testUID, "op-1"); got != (procid.ID{}) {
		t.Fatalf("server %+v", got)
	}
}

// The process comes from the connection, and only the registering one counts.
func TestTheTransportHandsOverTheProcess(t *testing.T) {
	k := newFake(rootEntry(), ourEntry())
	svc, st := newTestService(t, k, nil)
	tr := newXPCTransport(svc, "test", t.Logf)
	if !tr.peerOpen(lService, 1, testUID, 1, acceptAll) {
		t.Fatal("refused")
	}
	tr.peerProcess(1, servingProcess)
	tr.peerProcess(9, procid.ID{PID: 1, Start: 1}) // no such peer
	if got := tr.peers[1].caller.Process; got != servingProcess {
		t.Fatalf("%+v", got)
	}
	if _, err := svc.Register(tr.peers[1].caller, nfsRegister("op-1")); err != nil || st.Server(testUID, "op-1") != servingProcess {
		t.Fatalf("%v %+v", err, st.Server(testUID, "op-1"))
	}
}

// The log says which volume was unmounted, for whom and why: a problem report
// has no other source. It never holds the token in the path of a cache mount.
func TestLogNamesTheVolumeAndTheReason(t *testing.T) {
	for _, dead := range []bool{false, true} {
		var gone atomic.Bool
		k, svc, _ := servedMount(t, "op-1", fastPolicy(), &gone, nfsRegister(""), ourEntry())
		var mu sync.Mutex
		var text strings.Builder
		svc.logf = func(format string, args ...any) {
			mu.Lock()
			defer mu.Unlock()
			fmt.Fprintf(&text, format+"\n", args...)
		}
		want := []string{`unmount of volume "` + ourEntry().MntOnName + `" begins: `, "ended after ", "RETIRED", "op=op-1"}
		if dead {
			k.kill(ourFSID, &gone)
			want = append(want, "by the sweep after its service had gone", "forcing the unmount of volume ", "its server has ended", "forced=true")
			if err := svc.Disconnected(testUID, "op-1", LivenessUnknown); err != nil {
				t.Fatal(err)
			}
		} else {
			caller := service()
			caller.Process = servingProcess
			want = append(want, "by process 4711, only when no file on it is open", "forced=false")
			if _, err := svc.Retire(context.Background(), caller, "op-1", RetireRequest{Liveness: LivenessAlive}); err != nil {
				t.Fatal(err)
			}
		}
		if !waitFor(t, 2*time.Second, stateIs(svc, "op-1", StateRetired)) {
			t.Fatal("not unmounted")
		}
		mu.Lock()
		got := text.String()
		mu.Unlock()
		for _, part := range want {
			if !strings.Contains(got, part) {
				t.Errorf("dead=%v: %q is not in the log:\n%s", dead, part, got)
			}
		}
	}
	if what := (Receipt{Type: TypeMacFUSE, MntOnName: "/Users/me/x/0123/mount"}).what(); what != "the cache mount" {
		t.Errorf("a cache mount is named %q", what)
	}
}
