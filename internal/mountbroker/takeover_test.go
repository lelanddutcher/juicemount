package mountbroker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"golang.org/x/sys/unix"
)

const otherOperation = "ffffffffffffffffffffffffffffffff"

// The unmount of a dead server's mount can hang for ever. The next service must
// be able to read, close and replace the record all that time.
func TestCustodianHoldsNothingWhileItWaitsOrUnmounts(t *testing.T) {
	c, record, d := armedFixture(t)
	c.HelperGrace = 30 * time.Millisecond
	free := func(when string) {
		j, err := openJournal(c.Directory, record.Spec.MountPath)
		if err != nil {
			t.Fatalf("%s: %v", when, err)
		}
		j.close()
	}
	base, looks := c.Observe, 0
	c.Observe = func(ctx context.Context) (mounttable.Snapshot, error) {
		if looks++; d.detaches == 0 && looks > 1 { // the first look belongs to arm
			free("while the helper has its turn")
		}
		return base(ctx)
	}
	hung := &unmountHook{originalDescriptor: d, during: func() { free("during the unmount") }}
	a, err := c.ArmDescriptorRetirement(context.Background(), record, hung)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if err := a.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if d.detaches != 1 || time.Since(started) < c.HelperGrace || readRecord(t, c).State != Retired {
		t.Fatalf("detaches=%d after %v, record %s", d.detaches, time.Since(started), readRecord(t, c).State)
	}
}

// A forced unmount drops held writes. While the service may live, the custodian
// only looks, and the helper's time begins with the service's end.
func TestCustodianNeverForcesTheMountOfALiveService(t *testing.T) {
	c, record, d := armedFixture(t)
	c.HelperGrace = 0
	asked := 0
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.ServiceDead = func() bool {
		if asked++; asked == 2 {
			cancel()
		}
		return false
	}
	a, err := c.ArmDescriptorRetirement(context.Background(), record, d)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Cleanup(ctx); !errors.Is(err, context.Canceled) || d.detaches != 0 {
		t.Fatalf("live service: err=%v detaches=%d", err, d.detaches)
	}

	c, record, d = armedFixture(t)
	c.HelperGrace = 1200 * time.Millisecond
	started := time.Now()
	c.ServiceDead = func() bool { return time.Since(started) > 1500*time.Millisecond }
	if a, err = c.ArmDescriptorRetirement(context.Background(), record, d); err != nil {
		t.Fatal(err)
	}
	if err := a.Cleanup(context.Background()); err != nil || d.detaches != 1 || time.Since(started) < 2200*time.Millisecond {
		t.Fatalf("dead service: err=%v detaches=%d after %v", err, d.detaches, time.Since(started))
	}

	c, record, d = armedFixture(t)
	c.ServiceDead = nil
	if a, err = c.ArmDescriptorRetirement(context.Background(), record, d); err != nil {
		t.Fatal(err)
	}
	if err := a.Cleanup(context.Background()); err == nil || d.detaches != 0 {
		t.Fatalf("no proof: err=%v detaches=%d", err, d.detaches)
	}
}

type unmountHook struct {
	*originalDescriptor
	during func()
}

func (u *unmountHook) DetachDead() error { u.during(); return u.originalDescriptor.DetachDead() }

// The helper or the next service ends the mount first. Then the custodian leaves
// without an unmount of its own, whatever has become of the record.
func TestCustodianLeavesTheUnmountToTheHelper(t *testing.T) {
	for name, tc := range map[string]struct {
		then func(t *testing.T, c Creator, r Record) func()
		want string
	}{
		"nobody closed the record": {want: "retired"},
		"the next service closed it": {func(t *testing.T, c Creator, r Record) func() {
			writeJournal(t, c, r, func(r *Record) { r.State = Retired })
			return nil
		}, "retired"},
		"a new mount is there": {func(t *testing.T, c Creator, r Record) func() {
			writeJournal(t, c, r, func(r *Record) { r.OperationID = otherOperation })
			return nil
		}, "observed"},
		"the next service has the journal": {func(t *testing.T, c Creator, r Record) func() {
			j, err := openJournal(c.Directory, r.Spec.MountPath)
			if err != nil {
				t.Fatal(err)
			}
			return j.close
		}, "observed"},
	} {
		t.Run(name, func(t *testing.T) {
			c, record, d := armedFixture(t)
			c.HelperGrace = 10 * time.Second
			base, looks := c.Observe, 0
			var release func()
			c.Observe = func(ctx context.Context) (mounttable.Snapshot, error) {
				if looks++; looks == 3 {
					*d.mounted = false
					if tc.then != nil {
						release = tc.then(t, c, record)
					}
				}
				if looks > 2 && name == "a new mount is there" {
					e := testEntry()
					e.Source, e.FSID = "127.0.0.1:/jm-ffffffffffffffffffffffffffffffff", [2]int32{77, 77}
					return testSnapshot(e), nil
				}
				return base(ctx)
			}
			a, err := c.ArmDescriptorRetirement(context.Background(), record, d)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.Cleanup(context.Background()); err != nil || d.detaches != 0 || d.closes != 1 {
				t.Fatalf("err=%v detaches=%d closes=%d", err, d.detaches, d.closes)
			}
			if release != nil {
				release()
			}
			if got := string(readRecord(t, c).State); got != tc.want {
				t.Fatalf("record %s, want %s", got, tc.want)
			}
		})
	}
}

func writeJournal(t *testing.T, c Creator, r Record, change func(*Record)) {
	t.Helper()
	j, err := openJournal(c.Directory, r.Spec.MountPath)
	if err != nil {
		t.Fatal(err)
	}
	defer j.close()
	change(&r)
	if err := j.write(r); err != nil {
		t.Fatal(err)
	}
}

// A build of today leaves a custodian behind that hangs with the lock in its
// hand. frees: the kill ends it.
func TestTakeOverJournal(t *testing.T) {
	none := func() error { return nil }
	for name, tc := range map[string]struct {
		custodian func(*Custodian)
		listErr   error
		command   error
		killErr   error
		mounted   bool
		returns   bool // the mount comes back in the second list
		record    func(*Record)
		frees     bool
		changes   bool // somebody wrote the record in the meantime
		want      bool
		text      string
	}{
		"it hangs for ever":     {want: true},
		"it ends when killed":   {frees: true, want: true},
		"it has just ended":     {frees: true, killErr: unix.ESRCH, want: true},
		"its service lives":     {custodian: func(p *Custodian) { p.Orphan = false }, text: "custodian 4711, whose service runs"},
		"of another mount":      {custodian: func(p *Custodian) { p.Operation = otherOperation }, text: "no custodian of that mount runs"},
		"no list of processes":  {listErr: errors.New("sysctl"), text: "owner is not known"},
		"a mount command runs":  {command: errors.New("mount_nfs runs"), text: "mount_nfs runs"},
		"still mounted":         {mounted: true, text: "custodian 4711 of a service that has died); the mount is still there"},
		"mounted again":         {returns: true, text: "the mount is still there"},
		"the holder mounts":     {record: func(r *Record) { r.State, r.Mount = InFlight, nil }, text: "may still be mounting"},
		"the record is closed":  {record: func(r *Record) { r.State = Retired }, text: "may still be mounting"},
		"the record changes":    {changes: true, text: "it has changed"},
		"it must not be killed": {killErr: unix.EPERM, text: "cannot be ended"},
	} {
		t.Run(name, func(t *testing.T) {
			c := testCreator(t)
			r := observedOperation(t, &c)
			if tc.record != nil {
				writeJournal(t, c, r, tc.record)
			}
			held, err := openJournal(c.Directory, r.Spec.MountPath)
			if err != nil {
				t.Fatal(err)
			}
			waiting, err := os.OpenFile(filepath.Join(c.Directory, held.name+".lock"), os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer waiting.Close()
			lists, kills := 0, 0
			c.Observe = func(context.Context) (mounttable.Snapshot, error) {
				if lists++; tc.mounted || tc.returns && lists == 2 {
					return testSnapshot(testEntry()), nil
				}
				return testSnapshot(), nil
			}
			p := Custodian{PID: 4711, Orphan: true, Operation: r.OperationID}
			if tc.custodian != nil {
				tc.custodian(&p)
			}
			command := none
			if tc.command != nil {
				command = func() error { return tc.command }
			}
			err = c.TakeOverJournal(context.Background(), r.Spec.MountPath, time.Millisecond, command,
				func() ([]Custodian, error) { return []Custodian{p}, tc.listErr },
				func(pid int) error {
					if kills++; pid != 4711 || lists != 2 {
						t.Errorf("killed %d after %d lists", pid, lists)
					}
					if tc.frees {
						held.close()
					}
					if tc.changes {
						next := r
						next.OperationID = otherOperation
						if err := held.write(next); err != nil {
							t.Fatal(err)
						}
					}
					return tc.killErr
				})
			if !tc.want {
				if !errors.Is(err, ErrJournalBusy) || !strings.Contains(err.Error(), tc.text) || kills != 0 && tc.killErr == nil && !tc.changes {
					t.Fatalf("err=%v kills=%d, want %q", err, kills, tc.text)
				}
				if _, err := openJournal(c.Directory, r.Spec.MountPath); !errors.Is(err, ErrJournalBusy) {
					t.Fatalf("the lock was taken from its holder: %v", err)
				}
				held.close()
				return
			}
			if err != nil || kills != 1 {
				t.Fatalf("err=%v kills=%d", err, kills)
			}
			// The next service closes the record and mounts again, twice.
			if err := c.RetireGone(context.Background(), r, time.Millisecond, none); err != nil {
				t.Fatal(err)
			}
			if got, err := ReadRecordReadonly(c.Directory, r.Spec.MountPath); err != nil || got.State != Retired {
				t.Fatalf("record %+v: %v", got, err)
			}
			if tc.frees {
				return
			}
			// Whoever waits for the old lock file must not get in with it.
			held.close()
			if err := unix.Flock(int(waiting.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
				t.Fatal(err)
			}
			dir, err := os.Open(c.Directory)
			if err != nil {
				t.Fatal(err)
			}
			defer dir.Close()
			if err := lockStillNamed(dir, waiting, held.name+".lock"); !errors.Is(err, ErrJournalBusy) {
				t.Fatalf("the replaced lock still counts: %v", err)
			}
			if j, err := openJournal(c.Directory, r.Spec.MountPath); err != nil {
				t.Fatal(err)
			} else {
				j.close()
			}
		})
	}
}

func TestCustodianOperation(t *testing.T) {
	const op = "0123456789abcdef0123456789abcdef"
	raw := func(args ...string) []byte {
		return []byte("\x07\x00\x00\x00/Applications/x/juicemount-mount-probe\x00\x00\x00\x00" + strings.Join(args, "\x00") + "\x00HOME=/Users/x\x00")
	}
	full := []string{"/Applications/x/juicemount-mount-probe", "--nfs-custodian", "session", "boot", op, "/Volumes/x", "127.0.0.1:/x"}
	if got, ok := custodianOperation(raw(full...)); !ok || got != op {
		t.Fatalf("%q %v", got, ok)
	}
	changed := append([]string{}, full...)
	changed[4] = "../../etc"
	capability := append([]string{}, full...)
	capability[1] = "--nfs-custodian-capability"
	for name, bad := range map[string][]byte{"empty": nil, "short": []byte("\x01\x00\x00\x00/x"), "few": raw(full[:3]...), "id": raw(changed...), "another command": raw(capability...)} {
		if got, ok := custodianOperation(bad); ok {
			t.Errorf("%s: %q", name, got)
		}
	}
}

// The helper sweeps after 30 s; the custodian must not begin before it.
func TestTheCustodianBeginsAfterTheHelpersSweep(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", "")
	c, err := LocalCreator()
	if err != nil || c.HelperGrace < 35*time.Second || c.HelperGrace > time.Minute {
		t.Fatalf("%v %v", c.HelperGrace, err)
	}
}
