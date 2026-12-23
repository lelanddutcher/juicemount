//go:build !serviceclient

package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
)

// An unfinished upload makes the ordinary stop refuse before it changes
// anything: still mounted, Mount Now works, the volume still returns.
func TestShutdownDecidesAboutUploadsBeforeItUnmounts(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	spool, drainer := shutdownTestDrainer(t)
	globalMu.Lock()
	globalSpool, globalDrainer = spool, drainer
	globalMu.Unlock()
	t.Cleanup(func() {
		globalMu.Lock()
		globalSpool, globalDrainer = nil, nil
		globalMu.Unlock()
	})
	if _, err := spool.Meta().Insert("/Project/clip.mov", filepath.Join(t.TempDir(), "clip.mov")); err != nil {
		t.Fatal(err)
	}
	for _, r := range []servicecontrol.Response{m.call("shutdown"), m.call("quit", 0)} {
		if r.Int != 0 || lastShutdownOutcome().Reason != shutdownReasonUploadsPending {
			t.Fatalf("pending upload not refused as such: %+v %+v", r, lastShutdownOutcome())
		}
	}
	if r, err := readServingDesired(); err != nil || r.Desired != "running" || !m.mounted() {
		t.Fatalf("the refusal acted: %+v %v mounted=%v", r, err, m.mounted())
	}
	oldServer, oldMounted := mountNowDeps.server, mountNowDeps.isMounted
	mountNowDeps.server = func() (string, string, bool) { return "127.0.0.1:1", mountNowTestExportPath, true }
	mountNowDeps.isMounted = func(string) bool { return true }
	t.Cleanup(func() { mountNowDeps.server, mountNowDeps.isMounted = oldServer, oldMounted })
	req := httptest.NewRequest(http.MethodPost, "/mount-now", nil)
	req.Header.Set(localControlHeader, "1")
	rec := httptest.NewRecorder()
	handleMountNowHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("Mount Now after the refusal: %d %s", rec.Code, rec.Body)
	}
	if r := m.call("shutdown-forced"); r.Int != 1 || m.mounted() {
		t.Fatalf("the user's Stop did not finish: %+v %+v", r, lastShutdownOutcome())
	}
	if rows, err := spool.Meta().ListAll(); err != nil || len(rows) != 1 {
		t.Fatal("the queued upload was lost")
	}
}

// Fail closed: while an owner process, a mount or a mount command of this boot
// may be alive, an unclean record of another build blocks and stays unchanged.
func TestSettleRefusesAnythingAlive(t *testing.T) {
	for _, alive := range []string{"owner", "mount", "mount command", "unknown table"} {
		t.Run(alive, func(t *testing.T) {
			m := newSimMac(t)
			m.launch()
			left := m.mounts
			switch alive {
			case "owner":
				m.dropEngine() // the owner process outlives the service
				m.unmount()
				m.boot++
			case "mount":
				m.reboot()
				m.mounts = left
			case "mount command": // of this boot: its mount can still come
				m.dropEngine()
				m.killOwner()
				m.unmount()
				m.mountRuns = true
			case "unknown table":
				m.reboot()
				m.mounts = nil
				observeOwnedNFS = func(context.Context) (mounttable.Snapshot, error) {
					return mounttable.Snapshot{}, errors.New("probe failed")
				}
			}
			version.Commit += "-next"
			scope, _, _ := selectedOwnerControlScope()
			before, err := readServingDesiredRecord(scope, servingDesiredLeaf)
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := settleUnreadableServing(); ok || err == nil {
				t.Fatalf("settled while alive: %v %v", ok, err)
			}
			after, err := readServingDesiredRecord(scope, servingDesiredLeaf)
			if err != nil || after.Revision != before.Revision || after.Build != before.Build || after.Desired != "running" {
				t.Fatalf("refusal changed the record: %+v %v", after, err)
			}
		})
	}
}

// Quit then a service restart in the same login session: the volume stays away
// until the app is opened. Only a new session brings it back without the app.
func TestServiceRestartInsideASessionDoesNotUndoQuit(t *testing.T) {
	m := newSimMac(t)
	m.launch()
	m.quit()
	m.dropEngine()
	m.serviceStart()
	if m.mounted() {
		t.Fatal("a service restart mounted the volume after Quit")
	}
	if m.launch(); !m.mounted() {
		t.Fatal("opening the app did not bring the volume back")
	}
}
