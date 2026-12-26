package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/unmountd/client"
)

// askNFSState asks the kernel about one NFS mount, in the mount-probe program
// (a test seam).
var askNFSState = func(ctx context.Context, fsid [2]int32) (mounttable.NFSState, error) {
	exe, err := os.Executable()
	if err != nil {
		return mounttable.NFSState{}, err
	}
	return mounttable.NFSStateFromHelper(ctx, filepath.Join(filepath.Dir(exe), "juicemount-mount-probe"), fsid)
}

// deadNFSMount is health.DeadNFSMount for the mount of this service.
type deadNFSMount struct {
	flights *nfsMountFlights
	mount   func() error // mounts the volume; it takes its own flight
}

var _ health.DeadNFSMount = deadNFSMount{}

// Dead looks at the mount that this service made and recorded, never at a path:
// the row with exactly its fsid, source, type and path must be in the list, in
// the same boot, and the kernel must call this fsid dead.
func (deadNFSMount) Dead(ctx context.Context) (string, bool, error) {
	globalMu.Lock()
	c := globalNFSController
	globalMu.Unlock()
	return deadNFSController(ctx, c)
}

func deadNFSController(ctx context.Context, c nfsMountController) (string, bool, error) {
	if c == nil {
		return "", false, errors.New("this service has made no mount")
	}
	r := c.Record()
	if r == nil || r.Mount == nil || r.OperationID == "" || r.Mount.FSID == [2]int32{} || r.Mount.Type != "nfs" {
		return "", false, errors.New("the mount of this service is not complete")
	}
	list, err := observeOwnedNFS(ctx)
	if err != nil {
		return "", false, err
	}
	if list.Version != 1 || list.BootID == "" || list.BootID != r.BootID {
		return "", false, errors.New("the list of mounts is not of this boot")
	}
	found := false
	for _, e := range list.Entries {
		if e.FSID == r.Mount.FSID || e.Path == r.Mount.Path {
			if e != *r.Mount {
				return "", false, errors.New("another mount has the path or the number of ours")
			}
			found = true
		}
	}
	if !found {
		return "", false, errors.New("our mount is not in the list")
	}
	state, err := askNFSState(ctx, r.Mount.FSID)
	if err != nil {
		return "", false, err
	}
	if state.BootID != r.BootID || state.FSID != r.Mount.FSID {
		return "", false, errors.New("the kernel's answer is about another mount")
	}
	return fmt.Sprintf("%s %d:%d", r.OperationID, r.Mount.FSID[0], r.Mount.FSID[1]), state.Dead, nil
}

// Replace runs as a mount attempt: a Stop or Quit waits for it, and none begins
// while a Stop runs. "Wedged" lets the eject helper use force. That costs no
// data: the kernel answers every call on a dead mount with an error by itself,
// sends nothing more to the server, and never takes that back. What had reached
// the server is in the spool.
func (d deadNFSMount) Replace(ctx context.Context, id string) error {
	if !mountNowInFlight.CompareAndSwap(false, true) {
		return errors.New("mount already in flight")
	}
	defer mountNowInFlight.Store(false)
	if !d.flights.begin() {
		return errors.New("NFS mount is stopping")
	}
	defer d.flights.end()
	globalMu.Lock()
	c := globalNFSController
	globalMu.Unlock()
	now, dead, err := deadNFSController(ctx, c)
	if err != nil {
		return err
	}
	if !dead || now != id {
		return errors.New("the mount has changed; nothing was unmounted")
	}
	// Every program on it has an error by now, whichever way it is taken away.
	tellVolumeLeft(false)
	err = errors.New("this mount has no eject helper")
	if rc, ok := c.(helperRetiringNFS); ok {
		err = retireOwnedNFS(ctx, c, rc, client.LivenessWedged)
	}
	if err != nil {
		// Without the helper the ordinary unmount is left. macOS refuses it while
		// a file is open, and then nothing has changed.
		jmlog.Warn("the eject helper did not take the dead volume away; trying an ordinary unmount", "error", err.Error())
		if !stopOwnedNFSMount(c.Path()) {
			return err
		}
	}
	// A Stop that cuts the new mount off must not look for the old one.
	unmountAndClearNFS(c.Path(), func(string) bool { return true })
	return d.mount()
}
