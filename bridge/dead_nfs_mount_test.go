//go:build !serviceclient

package main

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/nfscustody"
	"github.com/lelanddutcher/juicemount/internal/unmountd/client"
)

// simHelped is the simulated controller with a receipt of the eject helper.
type simHelped struct {
	*simController
	calls   []client.RetireRequest
	refuses error
}

func (c *simHelped) RetireWithHelper(_ context.Context, rr client.RetireRequest, _ time.Duration) (client.Outcome, error) {
	c.calls = append(c.calls, rr)
	if c.refuses != nil {
		return client.Outcome{}, c.refuses
	}
	c.clean = rr.Liveness != client.LivenessWedged // for a dead mount the helper uses force at once
	c.mac.unmount()
	return client.Outcome{State: "RETIRED"}, nil
}
func (c *simHelped) HelperWithdrawGeneration() uint64 { return 0 }
func (c *simHelped) RetireWithHelperAt(ctx context.Context, _ uint64, rr client.RetireRequest, d time.Duration) (client.Outcome, error) {
	return c.RetireWithHelper(ctx, rr, d)
}
func (c *simHelped) StartRetireWithHelperAt(ctx context.Context, _ uint64, rr client.RetireRequest, d time.Duration) (client.Outcome, error) {
	return c.RetireWithHelper(ctx, rr, d)
}
func (c *simHelped) WithdrawHelperRetire(context.Context) (client.Outcome, error) {
	return client.Outcome{}, nil
}
func (c *simHelped) CancelHelperRetire()                   {}
func (c *simHelped) HelperStatus() nfscustody.HelperStatus { return nfscustody.HelperStatus{} }
func (c *simHelped) OrdinaryBusy() (since, l time.Time)    { return }

// deadMac is a simulated Mac whose kernel can give a mount up.
type deadMac struct {
	*simMac
	dead    map[[2]int32]bool
	made    []*simHelped
	refuses error // the eject helper
	recover deadNFSMount
}

func newDeadMac(t *testing.T) *deadMac {
	m := &deadMac{simMac: newSimMac(t), dead: map[[2]int32]bool{}}
	oldAsk := askNFSState
	t.Cleanup(func() { askNFSState = oldAsk })
	plain := newNFSController
	newNFSController = func(c mountbroker.Creator, s mountbroker.Spec, o string, i bool) (nfsMountController, error) {
		inner, err := plain(c, s, o, i)
		h := &simHelped{simController: inner.(*simController), refuses: m.refuses}
		m.made = append(m.made, h)
		return h, err
	}
	askNFSState = func(_ context.Context, fsid [2]int32) (mounttable.NFSState, error) {
		list, _ := observeOwnedNFS(context.Background())
		return mounttable.NFSState{Version: 1, BootID: list.BootID, FSID: fsid, Dead: m.dead[fsid]}, nil
	}
	m.launch()
	m.recover = deadNFSMount{flights: globalMountFlights, mount: m.mountNow}
	return m
}

func (m *deadMac) giveUp() string {
	m.t.Helper()
	m.dead[m.mounts[0].FSID] = true
	id, dead, err := m.recover.Dead(context.Background())
	if err != nil || !dead || id == "" {
		m.t.Fatalf("the dead volume: %q %v %v", id, dead, err)
	}
	return id
}

func TestADeadVolumeIsReplacedWhileTheServiceRuns(t *testing.T) {
	m := newDeadMac(t)
	if id, dead, err := m.recover.Dead(context.Background()); err != nil || dead || id == "" {
		t.Fatalf("a healthy volume: %q %v %v", id, dead, err)
	}
	for round := range 2 { // two in a row
		id, old := m.giveUp(), m.mounts[0].FSID
		if err := m.recover.Replace(context.Background(), id); err != nil {
			t.Fatal(err)
		}
		if !m.mounted() || m.mounts[0].FSID == old {
			t.Fatalf("round %d: %+v", round, m.mounts)
		}
		if calls := m.made[round].calls; len(calls) != 1 || calls[0].Liveness != client.LivenessWedged || calls[0].EjectNow {
			t.Fatalf("the eject helper was asked %+v", calls)
		}
		if _, dead, err := m.recover.Dead(context.Background()); err != nil || dead || volumeEjected.Load() {
			t.Fatalf("the new volume: dead=%v %v ejected=%v", dead, err, volumeEjected.Load())
		}
	}
	m.crash() // the record names the new mount
}

// The helper is not approved, or of another version.
func TestADeadVolumeWithoutTheEjectHelper(t *testing.T) {
	m := newDeadMac(t)
	m.made[0].refuses = errors.New("no receipt")
	id := m.giveUp()
	m.fileOpen = true
	if err := m.recover.Replace(context.Background(), id); err == nil || !m.mounted() {
		t.Fatalf("a file is open: %v", err)
	}
	m.fileOpen = false
	if err := m.recover.Replace(context.Background(), id); err != nil || !m.mounted() || m.dead[m.mounts[0].FSID] {
		t.Fatalf("no file is open: %v %+v", err, m.mounts)
	}
}

// Nothing is taken down unless the kernel calls our own mount dead now.
func TestOnlyOurOwnDeadMountIsReplaced(t *testing.T) {
	for name, change := range map[string]func(*deadMac){
		"alive after all": func(m *deadMac) { clear(m.dead) },
		"somebody mounted it anew": func(m *deadMac) {
			m.unmount()
			globalMu.Lock()
			globalNFSController = nil
			globalMu.Unlock()
			if err := m.mountNow(); err != nil {
				m.t.Fatal(err)
			}
			m.dead[m.mounts[0].FSID] = true
		},
		"the row differs":          func(m *deadMac) { m.mounts[0].Source = "other:/x" },
		"another fsid at the path": func(m *deadMac) { m.mounts[0].FSID[0] += 50; m.dead[m.mounts[0].FSID] = true },
		"the fsid twice": func(m *deadMac) {
			e := m.mounts[0]
			e.Path += "2"
			m.mounts = append(m.mounts, e)
		},
		"gone":           func(m *deadMac) { m.unmount() },
		"no longer ours": func(m *deadMac) { globalMu.Lock(); globalNFSController = nil; globalMu.Unlock() },
		"another attempt is under way": func(m *deadMac) {
			mountNowInFlight.Store(true)
			m.t.Cleanup(func() { mountNowInFlight.Store(false) })
		},
		"a Stop is running": func(m *deadMac) { globalMountFlights.retire(0) },
		"another boot":      func(m *deadMac) { m.boot++ },
		"a list of another boot": func(m *deadMac) {
			boot := m.made[0].Record().BootID
			m.boot++
			askNFSState = func(_ context.Context, fsid [2]int32) (mounttable.NFSState, error) {
				return mounttable.NFSState{BootID: boot, FSID: fsid, Dead: true}, nil
			}
		},
		"the kernel does not answer": func(m *deadMac) {
			askNFSState = func(context.Context, [2]int32) (mounttable.NFSState, error) {
				return mounttable.NFSState{Dead: true}, errors.New("timeout")
			}
		},
		"an answer about another mount": func(m *deadMac) {
			askNFSState = func(context.Context, [2]int32) (mounttable.NFSState, error) {
				return mounttable.NFSState{BootID: "boot-1", FSID: [2]int32{99, 9}, Dead: true}, nil
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := newDeadMac(t)
			id := m.giveUp()
			change(m)
			before, made := slices.Clone(m.mounts), len(m.made)
			if err := m.recover.Replace(context.Background(), id); err == nil {
				t.Fatal("replaced")
			}
			if !slices.Equal(m.mounts, before) || len(m.made) != made {
				t.Fatalf("%+v, was %+v", m.mounts, before)
			}
			for _, c := range m.made {
				if len(c.calls) != 0 {
					t.Fatalf("the eject helper was asked: %+v", c.calls)
				}
			}
		})
	}
}

// A Stop that comes while the dead volume is replaced waits, and wins.
func TestAStopDuringTheReplacementWins(t *testing.T) {
	m := newDeadMac(t)
	id := m.giveUp()
	entered, stopped := make(chan struct{}), make(chan int, 1)
	m.recover.mount = func() error {
		close(entered)
		time.Sleep(200 * time.Millisecond)
		return m.mountNow()
	}
	go func() { <-entered; stopped <- m.call("shutdown-forced").Int }()
	err := m.recover.Replace(context.Background(), id)
	if got := <-stopped; got != 1 {
		t.Fatalf("Stop=%d %+v; the replacement: %v", got, lastShutdownOutcome(), err)
	}
	if m.mounted() || m.launch() != "left alone" {
		t.Fatal("the volume is on after a Stop")
	}
}

// Start gives the recovery to the health monitor, with the mount that the
// monitor's own remount uses.
func TestStartWiresTheRecoveryOfADeadVolume(t *testing.T) {
	source, err := os.ReadFile("cbridge.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{"globalMonitor.EnableNFSRemount(remount)", "globalMonitor.SetDeadNFSMount(deadNFSMount{flights: flights, mount: remount})"} {
		if strings.Count(string(source), "\n\t\t"+line+"\n") != 1 {
			t.Errorf("cbridge.go must have once: %s", line)
		}
	}
}

// The service is killed after macOS gave the volume up.
func TestADeadVolumeAtTheStartOfTheService(t *testing.T) {
	for name, helper := range map[string]bool{"with the eject helper": true, "without": false} {
		t.Run(name, func(t *testing.T) {
			m := newDeadMac(t)
			m.giveUp()
			old := m.mounts[0].FSID
			m.dropEngine()
			if !helper {
				m.helperRefuses = true
				m.afterTry = func() {
					if m.tries == 2 { // the dead service's custodian forces it off (nfscustody)
						m.unmount()
					}
				}
			}
			m.serviceStart()
			m.backAtLogin()
			if m.mounts[0].FSID == old {
				t.Fatal("still the dead mount")
			}
		})
	}
}
