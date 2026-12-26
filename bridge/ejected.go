package main

import "C"

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/ejectwatch"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/privatefile"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
	"golang.org/x/sys/unix"
)

// Somebody who ejects the volume in Finder wants it gone. The service goes on
// (uploads continue) and mounts it again only when a person asks: Mount Now, the
// next start of the app, or a login. health/eject.go tells an eject from a mount
// that macOS dropped.
//
// The wish is also written down, so that a service that launchd restarts after a
// crash leaves the volume away.

const ejectedLeaf = "volume-ejected.json"

type ejectedNote struct {
	Version  int    `json:"version"`
	Revision uint64 `json:"revision"` // of the intent record: a Stop or Start ends the note
	Session  string `json:"session"`  // a login ends it too
}

var errVolumeEjected = errors.New("the volume was ejected")

var volumeEjected atomic.Bool

// volumeEjection is what the health monitor asks and tells (health.NFSEjection).
type volumeEjection struct{ flights *nfsMountFlights }

func (volumeEjection) Ejected() bool { return volumeEjected.Load() }

// Held is false while Stop, Quit or the hand-over ends the mount, and while a
// mount attempt runs.
func (e volumeEjection) Held() bool {
	if e.flights == nil || e.flights.isRetired() || e.flights.busy() {
		return false
	}
	globalMu.Lock()
	c, stopping := globalNFSController, globalStopPending
	globalMu.Unlock()
	if c == nil || stopping {
		return false
	}
	r := c.Record()
	return r != nil && r.Mount != nil
}

func (volumeEjection) Eject(string) {
	noteVolumeEjected()
	checkSaves()
}

// Listed ends the wait of a WRITE that would hold an unmount for minutes.
func (volumeEjection) Listed(there bool) {
	globalMu.Lock()
	spool := globalSpool
	globalMu.Unlock()
	switch {
	case spool == nil:
	case there:
		spool.AllowWaits(jmnfs.WaitsEndedByEject)
	default:
		spool.EndWaits(jmnfs.WaitsEndedByEject)
	}
}

// Kernel asks about the number of our own mount. The kernel knows a mount until its
// unmount has ended. One that macOS has given up is as good as gone.
func (volumeEjection) Kernel() (known, silent bool) {
	globalMu.Lock()
	c := globalNFSController
	globalMu.Unlock()
	if c == nil {
		return false, false
	}
	r := c.Record()
	if r == nil || r.Mount == nil || r.Mount.FSID == [2]int32{} {
		return false, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s, err := askNFSState(ctx, r.Mount.FSID)
	if err != nil || s.BootID != r.BootID || s.FSID != r.Mount.FSID {
		return false, false
	}
	return !s.Dead, s.Dead || s.Waiting
}

func (volumeEjection) Waits() bool {
	globalMu.Lock()
	spool := globalSpool
	globalMu.Unlock()
	return spool != nil && spool.StallWaiters() > 0
}

// watchEjects runs once in the serving process and stays.
var watchEjects = sync.OnceFunc(func() {
	if strings.HasSuffix(os.Args[0], ".test") {
		return
	}
	if _, err := ejectwatch.Watch(ejectAsked); err != nil {
		jmlog.Warn("macOS does not tell about an eject; the mount list shows it later", "error", err.Error())
	}
})

// How long an eject waits for the programs that write. DiskArbitration gives each
// program that it asks about 10 s.
var ejectHold, ejectQuiet = 5 * time.Second, 300 * time.Millisecond

// ejectAsked runs before macOS unmounts the volume at path for Finder or diskutil.
// The unmount begins when it returns. A WRITE that waits for room would hold the
// unmount, and the file that its program has open would make macOS refuse it. So
// the WRITEs get their error first, and the program a moment to close the file.
func ejectAsked(path string) {
	globalMu.Lock()
	ours, mon, spool := retainedNFSPathLocked(), globalMonitor, globalSpool
	globalMu.Unlock()
	if ours == "" || path != ours {
		return
	}
	jmlog.Info("somebody ejects the volume", "mount_point", path)
	now := time.Now()
	ejectAskedAt.Store(&now)
	if mon != nil {
		mon.NoteNFSEjectAsked()
	}
	if spool == nil {
		return
	}
	spool.EjectAsked()
	held := spool.StallWaiters() > 0
	spool.EndWaits(jmnfs.WaitsEndedByEject)
	if !held {
		return
	}
	end := time.Now().Add(ejectHold)
	for quiet := time.Now(); time.Since(quiet) < ejectQuiet && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if spool.StallWaiters() > 0 {
			quiet = time.Now()
		}
	}
}

func noteVolumeEjected() {
	if volumeEjected.Swap(true) {
		return
	}
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		return
	}
	r, err := readServingDesiredRecord(scope, servingDesiredLeaf)
	var data []byte
	if err == nil {
		data, err = json.Marshal(ejectedNote{Version: 1, Revision: r.Revision, Session: loginSession()})
	}
	if err == nil {
		err = publishServingLeaf(scope, ejectedLeaf, data)
	}
	if err != nil {
		jmlog.Warn("could not write down that the volume was ejected; it comes back if the service restarts", "error", err.Error())
	}
}

// clearVolumeEjected: the volume is mounted, or somebody has asked for it.
func clearVolumeEjected() {
	volumeEjected.Store(false)
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		return
	}
	dir, err := os.Open(scope.Root)
	if err != nil {
		return
	}
	defer dir.Close()
	if err := unix.Unlinkat(int(dir.Fd()), ejectedLeaf, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		jmlog.Warn("could not remove the note of an ejected volume", "error", err.Error())
	}
}

// settleEjectionAtStart runs before a Start mounts the volume. Only the
// service's own restart inside one login leaves an ejected volume away: every
// other Start has a new intent, which ends the note.
func settleEjectionAtStart() {
	if ejectedNoteHolds() {
		volumeEjected.Store(true)
		jmlog.Info("the volume stays away: it was ejected before the service restarted")
		return
	}
	clearVolumeEjected()
}

func ejectedNoteHolds() bool {
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		return false
	}
	dir, err := os.Open(scope.Root)
	if err != nil {
		return false
	}
	defer dir.Close()
	f, err := privatefile.OpenAt(dir, ejectedLeaf, os.O_RDONLY, 0)
	if err != nil {
		return false
	}
	defer f.Close()
	var n ejectedNote
	if privateOwnerRecord(f, 4096) != nil || json.NewDecoder(io.LimitReader(f, 4096)).Decode(&n) != nil || n.Version != 1 {
		return false
	}
	r, err := readServingDesiredRecord(scope, servingDesiredLeaf)
	return err == nil && r.Revision == n.Revision && n.Session == loginSession()
}

// NFSServerAppLaunched: the app has just been opened while the service already
// ran the volume. An ejected volume comes back.
//
//export NFSServerAppLaunched
func NFSServerAppLaunched() {
	if serviceClientBuild {
		forwardServiceInt("app-launched", nil, nil)
		return
	}
	bringBackEjected()
}

func bringBackEjected() {
	if volumeEjected.Load() {
		mountInBackground()
	}
}
