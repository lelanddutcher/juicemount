//go:build !serviceclient

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"golang.org/x/sys/unix"
)

func recoveryPacing(t *testing.T, window, slow time.Duration) {
	t.Helper()
	w, f, s, g := recoveryWindow, recoveryFast, recoverySlow, goneNFSPause
	t.Cleanup(func() { recoveryWindow, recoveryFast, recoverySlow, goneNFSPause = w, f, s, g })
	recoveryWindow, recoveryFast, recoverySlow, goneNFSPause = window, time.Millisecond, slow, time.Millisecond
}

// lostHelper is the state a killed service left behind on a real Mac: the intent
// says "running", the journal says "observed" in this boot, and the unmount
// helper refuses the new service.
type lostHelper struct {
	t        *testing.T
	revision uint64
	spec     mountbroker.Spec
	dir      string
	starts   int
	helper   int // calls
	answers  int // the call from which on the helper unmounts and proves it; 0: never

	mu       sync.Mutex
	snapshot mounttable.Snapshot
	lists    int
	unmounts int // the list from which on the mount is gone; 0: never
}

func (l *lostHelper) observe(context.Context) (mounttable.Snapshot, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lists++
	if l.unmounts != 0 && l.lists >= l.unmounts {
		l.snapshot.Entries = []mounttable.MountEntry{}
	}
	return l.snapshot, nil
}

func (l *lostHelper) journal() *mountbroker.Record {
	l.t.Helper()
	r, err := mountbroker.ReadRecordReadonly(l.dir, l.spec.MountPath)
	if err != nil {
		l.t.Fatal(err)
	}
	return r
}

func newLostHelper(t *testing.T) *lostHelper {
	t.Helper()
	base := servingDesiredFixture(t)
	l := &lostHelper{t: t, dir: filepath.Join(base, "mount-transactions")}
	if err := os.MkdirAll(l.dir, 0700); err != nil {
		t.Fatal(err)
	}
	const export = "/jm-4c796d9d9de35139bb17470fc5132fdc/jmtest"
	l.spec = mountbroker.Spec{MountPath: filepath.Join(base, "volume"), Source: "127.0.0.1:" + export,
		Endpoint: "127.0.0.1:11049", ExportPath: export, MetadataPath: filepath.Join(base, "metadata.db")}
	l.snapshot = mounttable.Snapshot{Version: 1, BootID: "EBD5D244-71ED-45FC-897F-9451697E55CA", Entries: []mounttable.MountEntry{}}
	creator := mountbroker.Creator{Directory: l.dir, Observe: l.observe}
	result := creator.CreateBound(context.Background(), l.spec, func(mountbroker.Record) error {
		l.snapshot.Entries = []mounttable.MountEntry{{Path: l.spec.MountPath, Source: l.spec.Source, Type: "nfs", FSID: [2]int32{436207626, 2}}}
		return nil
	})
	if err := result.Failure(); err != nil {
		t.Fatal(err)
	}
	cfg := ServerConfig{DBPath: l.spec.MetadataPath, MountPoint: l.spec.MountPath}
	var err error
	if l.revision, err = beginServingDesired(cfg); err != nil {
		t.Fatal(err)
	}
	scope, _, err := selectedOwnerScope()
	if err != nil {
		t.Fatal(err)
	}
	owner, err := intendedOwner(cfg, scope)
	if err != nil {
		t.Fatal(err)
	}
	if err := updateServingDesired(l.revision, func(r *servingDesiredRecord) error {
		r.Owner, r.NFSPhase, r.NFSRecord = owner, "bound", result.Record
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := confirmServingDesired(l.revision); err != nil {
		t.Fatal(err)
	}
	orphan, gone, prior, inspect, start, table, make_, command := retireOrphanNFS, retireGoneNFS, observePriorServingNFS,
		inspectRecoveryOwner, startRecoveryEngine, observeOwnedNFS, newNFSMountCreator, noMountCommand
	t.Cleanup(func() {
		retireOrphanNFS, retireGoneNFS, observePriorServingNFS, inspectRecoveryOwner, startRecoveryEngine, observeOwnedNFS,
			newNFSMountCreator, noMountCommand = orphan, gone, prior, inspect, start, table, make_, command
	})
	retireOrphanNFS = func(context.Context, string) (bool, error) {
		l.helper++
		if l.answers != 0 && l.helper >= l.answers {
			l.mu.Lock()
			l.snapshot.Entries = []mounttable.MountEntry{}
			l.mu.Unlock()
			r := l.journal()
			return true, creator.RetireWithHelperProof(context.Background(), *r,
				mountbroker.HelperRetirement{OpID: mountbroker.HelperOpID(*r), State: mountbroker.HelperRetiredState}, func() error { return nil })
		}
		return false, errors.New("unmountd client: daemon failed the client's code-signing requirement")
	}
	observePriorServingNFS = func(ctx context.Context, r servingDesiredRecord) (bool, error) {
		return priorServingNFSRetiredAcrossBoots(ctx, r, l.dir, true)
	}
	inspectRecoveryOwner = func(ServerConfig) (volumeOwnerIntent, error) { return owner, nil }
	startRecoveryEngine = func(r servingDesiredRecord) error { l.starts++; return confirmServingDesired(r.Revision) }
	observeOwnedNFS = l.observe
	newNFSMountCreator = func() (mountbroker.Creator, error) { return creator, nil }
	noMountCommand = func() error { return nil }
	clearSettleReason()
	t.Cleanup(clearSettleReason)
	return l
}

// The volume comes back without the helper, also when its mount goes away long
// after the first minute. While the mount is there, nothing starts.
func TestRecoveryWithoutTheHelper(t *testing.T) {
	for name, unmounts := range map[string]int{"gone at once": 1, "gone after the first minute": 40} {
		t.Run(name, func(t *testing.T) {
			l := newLostHelper(t)
			recoveryPacing(t, 0, time.Millisecond)
			l.lists, l.unmounts = 0, unmounts
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			resumeConfirmedServingOnce(ctx)
			if l.starts != 1 || recoveryStatus() != "resumed" || l.journal().State != mountbroker.Retired || l.lists < unmounts {
				t.Fatalf("starts=%d status=%s journal=%s lists=%d", l.starts, recoveryStatus(), l.journal().State, l.lists)
			}
		})
	}
}

// LIFE-4: the custodian of the killed service hangs in its unmount for ever and
// keeps the journal locked. The volume comes back all the same, and until then
// the status names the custodian.
func TestRecoveryTakesTheJournalFromAHungCustodian(t *testing.T) { takesTheJournal(t, false) }

func TestOneTryTakesTheJournalFromAHungCustodian(t *testing.T) { takesTheJournal(t, true) }

func takesTheJournal(t *testing.T, stops bool) {
	l := newLostHelper(t)
	recoveryPacing(t, 0, time.Millisecond)
	op := l.journal().OperationID
	locks, err := filepath.Glob(filepath.Join(l.dir, "*.json.lock"))
	if err != nil || len(locks) != 1 {
		t.Fatalf("%v %v", locks, err)
	}
	held, err := os.OpenFile(locks[0], os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if err := unix.Flock(int(held.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	list, end := listCustodians, endCustodian
	t.Cleanup(func() { listCustodians, endCustodian = list, end })
	orphan, killed, status := false, 0, ""
	listCustodians = func() ([]mountbroker.Custodian, error) {
		return []mountbroker.Custodian{{PID: 1583, Orphan: orphan, Operation: op}}, nil
	}
	endCustodian = func(pid int) error { killed = pid; return nil } // it hangs in the kernel
	l.lists, l.unmounts = 0, 1
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	resumeConfirmedServingOnce(ctx)
	if status = recoveryStatus(); l.starts != 0 || killed != 0 || !strings.Contains(status, "in use by another process (custodian 1583, whose service runs)") {
		t.Fatalf("a custodian with a living service: starts=%d killed=%d status=%s", l.starts, killed, status)
	}
	orphan = true
	if stops { // Stop, Mount Now and an update ask only once
		if !settleEarlierNFS(context.Background(), l.spec.MountPath) || killed != 1583 || l.journal().State != mountbroker.Retired {
			t.Fatalf("one try: killed=%d journal=%s status=%s", killed, l.journal().State, settleReason())
		}
		return
	}
	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resumeConfirmedServingOnce(ctx)
	if l.starts != 1 || killed != 1583 || recoveryStatus() != "resumed" || l.journal().State != mountbroker.Retired {
		t.Fatalf("starts=%d killed=%d status=%s journal=%s", l.starts, killed, recoveryStatus(), l.journal().State)
	}
}

// One refusal of the helper does not decide: the next attempt, a second later,
// asks again. The mount never goes away by itself here.
func TestRecoveryAsksTheHelperAgain(t *testing.T) {
	l := newLostHelper(t)
	recoveryPacing(t, time.Minute, time.Millisecond)
	l.answers = 3
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resumeConfirmedServingOnce(ctx)
	if l.starts != 1 || l.helper != 3 || recoveryStatus() != "resumed" {
		t.Fatalf("starts=%d helper=%d status=%s", l.starts, l.helper, recoveryStatus())
	}
}

// What may still be mounted keeps the volume away, and the reason stays readable.
func TestRecoveryHoldsWhileTheMountMayExist(t *testing.T) {
	for name, set := range map[string]func(*lostHelper){
		"mounted": func(*lostHelper) {},
		"mount command runs": func(l *lostHelper) {
			l.unmounts = 1
			noMountCommand = func() error { return errors.New("mount_nfs runs") }
		},
	} {
		t.Run(name, func(t *testing.T) {
			l := newLostHelper(t)
			recoveryPacing(t, 0, time.Millisecond)
			l.lists = 0
			set(l)
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			resumeConfirmedServingOnce(ctx)
			if l.starts != 0 || !strings.HasPrefix(recoveryStatus(), recoveryHeldByNFS+": ") || l.journal().State != mountbroker.Observed || l.lists < 5 {
				t.Fatalf("starts=%d status=%s journal=%s lists=%d", l.starts, recoveryStatus(), l.journal().State, l.lists)
			}
		})
	}
}

// A Start or Stop of the user ends the watch.
func TestRecoveryEndsWhenTheUserActs(t *testing.T) {
	l := newLostHelper(t)
	recoveryPacing(t, 0, time.Millisecond)
	done := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { resumeConfirmedServingOnce(ctx); close(done) }()
	time.Sleep(20 * time.Millisecond)
	globalLifecycleMu.Lock()
	_, err := stopServingDesired()
	globalLifecycleMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		cancel()
		<-done
		t.Fatal("the watch goes on after a Stop")
	}
	if l.starts != 0 {
		t.Fatal("started after a Stop")
	}
}

// Mount Now, Start and Stop settle the same record themselves.
func TestSettleEarlierNFS(t *testing.T) {
	l := newLostHelper(t)
	recoveryPacing(t, time.Minute, time.Millisecond)
	if settleEarlierNFS(context.Background(), l.spec.MountPath) || l.journal().State != mountbroker.Observed {
		t.Fatal("settled a mount that is still there")
	}
	l.lists, l.unmounts = 0, 1
	globalMu.Lock()
	globalNFSController = stubController{path: l.spec.MountPath}
	globalMu.Unlock()
	live := settleEarlierNFS(context.Background(), l.spec.MountPath)
	globalMu.Lock()
	globalNFSController = nil
	globalMu.Unlock()
	if live || l.journal().State != mountbroker.Observed {
		t.Fatal("settled the record of a live controller")
	}
	if !settleEarlierNFS(context.Background(), l.spec.MountPath) || l.journal().State != mountbroker.Retired {
		t.Fatal("a mount that is gone was not settled")
	}
}

type stubController struct {
	nfsMountController
	path string
}

func (c stubController) Path() string { return c.path }

// "Running, mount admission pending": the service died while it was mounting. A
// journal row that is still open keeps everything as it is, because its mount
// command may still come through.
func TestAdmissionStaysHeldWhileAMountMayCome(t *testing.T) {
	pending := func(l *lostHelper) servingDesiredRecord {
		if err := updateServingDesired(l.revision, func(r *servingDesiredRecord) error {
			r.NFSPhase, r.NFSRecord = "pending", nil
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		r, err := readServingDesired()
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	for name, tc := range map[string]struct {
		set  func(*lostHelper)
		over bool
	}{
		"seen and gone":     {func(l *lostHelper) { l.unmounts = 1 }, true},
		"seen, still there": {func(*lostHelper) {}, false},
		"mount command runs": {func(l *lostHelper) {
			l.unmounts = 1
			noMountCommand = func() error { return errors.New("mount_nfs runs") }
		}, false},
		"never seen": {func(l *lostHelper) {
			l.unmounts = 1
			creator, _ := newNFSMountCreator()
			if err := creator.Retire(context.Background(), *l.journal(), func() error { return nil }); err != nil {
				t.Fatal(err)
			}
			l.unmounts = 0
			if r := creator.CreateBound(context.Background(), l.spec, func(mountbroker.Record) error { return nil }); l.journal().State != mountbroker.InFlight {
				t.Fatalf("fixture: %+v", r)
			}
		}, false},
		"a live controller, its row not written yet": {func(l *lostHelper) {
			l.unmounts = 1
			creator, _ := newNFSMountCreator()
			if err := creator.Retire(context.Background(), *l.journal(), func() error { return nil }); err != nil {
				t.Fatal(err)
			}
			globalMu.Lock()
			globalNFSController = stubController{path: l.spec.MountPath}
			globalMu.Unlock()
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			l := newLostHelper(t)
			recoveryPacing(t, 0, time.Millisecond)
			t.Cleanup(func() { globalMu.Lock(); globalNFSController = nil; globalMu.Unlock() })
			r := pending(l)
			l.lists = 0
			tc.set(l)
			after, over := settleAdmission(context.Background(), r)
			saved, err := readServingDesired()
			if err != nil || over != tc.over || (after.NFSPhase == "none") != tc.over || (saved.NFSPhase == "none") != tc.over {
				t.Fatalf("over=%v phase=%s saved=%s err=%v, want over=%v", over, after.NFSPhase, saved.NFSPhase, err, tc.over)
			}
		})
	}
}
