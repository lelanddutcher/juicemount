//go:build !serviceclient

package main

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

// The cache filesystem is mounted at <FUSEPath>.generations/<id>/<n>, never at
// FUSEPath itself. It can outlive its owner process, so it is "still mounted".
func TestResidueSeesTheCacheMount(t *testing.T) {
	old := observeOwnedNFS
	t.Cleanup(func() { observeOwnedNFS = old })
	const fuse = "/Users/u/Library/Application Support/JuiceMount/fuse"
	for path, gone := range map[string]bool{
		fuse:          false,
		fuse + "/sub": false,
		fuse + ".generations/0123/0000000000000001": false,
		fuse + ".generations":                       false,
		fuse + ".backup/x":                          true,
	} {
		observeOwnedNFS = func(context.Context) (mounttable.Snapshot, error) {
			return mounttable.Snapshot{Version: 1, BootID: "b", Entries: []mounttable.MountEntry{
				{Path: path, Source: "JuiceFS:fixture", Type: "macfuse", FSID: [2]int32{7, 7}}}}, nil
		}
		err := servingResidueGone(appisolation.Scope{Root: "/nonexistent"}, true, servingDesiredRecord{Config: ServerConfig{FUSEPath: fuse}})
		if (err == nil) != gone {
			t.Errorf("mounted at %s: %v, want gone=%v", path, err, gone)
		}
	}
}

// Stop must not report success, or give up the owner's record, while the cache
// filesystem of a crashed owner is still mounted. Once it is gone, Stop works.
func TestStopKeepsTheRecordOfALiveCacheMount(t *testing.T) {
	m := newSimMac(t)
	m.cfg.FUSEPath = filepath.Join(m.base, "fuse")
	m.launch()
	m.dropEngine()
	m.killOwner()
	if _, err := retireOrphanNFS(context.Background(), m.cfg.MountPoint); err != nil {
		t.Fatal(err)
	}
	m.mounts = append(m.mounts, mounttable.MountEntry{Path: m.cfg.FUSEPath + ".generations/0123/0000000000000001",
		Source: "JuiceFS:fixture", Type: "macfuse", FSID: [2]int32{7, 7}})
	scope, _, _ := selectedOwnerControlScope()
	if r := m.call("shutdown-forced"); r.Int != 0 {
		t.Fatalf("Stop reported success with the cache mounted: %+v", lastShutdownOutcome())
	}
	if o := lastShutdownOutcome(); o.Reason != "earlier_session_alive" || !strings.Contains(o.Detail, "is still mounted") {
		t.Errorf("the refusal gives no reason: %+v", o)
	}
	if _, err := readOwnerIntentRecord(scope); err != nil {
		t.Fatalf("the owner's record was given up: %v", err)
	}
	m.unmount()
	m.stop()
	if got := m.start(); !m.mounted() {
		t.Fatalf("Start after the cache was gone: %s", got)
	}
}

// Power is lost between the two writes of a Quit or a Stop: the first file is
// durable, the second is not.
func TestStopReasonSurvivesACrashBetweenItsWrites(t *testing.T) {
	for _, tc := range []struct {
		name          string
		before, crash func(*simMac)
		comes         bool
	}{
		{"quit", nil, (*simMac).tryQuit, true},
		{"stop, then quit", (*simMac).stop, (*simMac).tryQuit, false},
		{"quit, then quit", (*simMac).quit, (*simMac).tryQuit, true},
		{"quit, then stop", (*simMac).quit, (*simMac).tryStop, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newSimMac(t)
			m.launch()
			if tc.before != nil {
				tc.before(m)
			}
			old, writes := publishServingLeaf, 0
			publishServingLeaf = func(s appisolation.Scope, leaf string, b []byte) error {
				if writes++; writes > 1 {
					return errors.New("power lost")
				}
				return old(s, leaf, b)
			}
			tc.crash(m)
			publishServingLeaf = old
			if writes < 2 {
				t.Fatalf("expected two writes, saw %d", writes)
			}
			m.reboot()
			m.serviceStart()
			if got := m.launch(); m.mounted() != tc.comes {
				t.Fatalf("launch %s: mounted=%v want %v", got, m.mounted(), tc.comes)
			}
		})
	}
}

// The app asks within 250 ms at login, also while a record is being settled.
func TestEligibilityDoesNotWaitForSettling(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	m.reboot()
	servingDesiredMu.Lock()
	defer servingDesiredMu.Unlock()
	answered := make(chan bool, 1)
	go func() { answered <- automaticStartEligible() }()
	select {
	case ok := <-answered:
		if !ok {
			t.Fatal("a lost volume is not eligible")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("eligibility waits for the settle lock")
	}
}
