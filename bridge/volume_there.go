package main

import (
	"context"
	"strings"
	"time"

	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// What the file service asks before the silence of a save counts as its end, and what it
// is told (nfs/volume_there.go). The kernel's list of mounts and its word about our own
// mount decide, never a path: macOS answers a path from its cache, or not at all.
//
// Only the goodbye of the NFS client (the UMNT request) says that the volume left by an
// ordinary unmount. macOS asks before an eject of Finder too, but a forced one also, so
// that question proves nothing about a file that was open. An ordinary eject whose goodbye
// does not come puts a whole save into the list instead of on the server. That is a
// nuisance; half a file on the server is damage.

// goodbyeGrace is how long the goodbye may take after the volume has gone. It has a
// connection of its own, and after a standstill it still waits in the socket. goodbyeLook
// lies between two looks meanwhile.
var goodbyeGrace, goodbyeLook = 2 * time.Second, 500 * time.Millisecond

// volumeSaidGoodbye is a test seam.
var volumeSaidGoodbye = func() bool {
	globalMu.Lock()
	mon := globalMonitor
	globalMu.Unlock()
	return mon != nil && mon.NFSSaidGoodbye()
}

// goodbyeCheck is how long after a goodbye the kernel is asked whether our mount is still
// there.
var goodbyeCheck = time.Second

// noteNFSGoodbye: an NFS client sent the UMNT request. It can be of another mount of the
// same export, one that somebody made by hand. macOS takes our mount out of its list when
// the unmount begins, before it sends the goodbye, and never puts it back after that. So a
// mount of ours that is in the list a moment later, alive, did not say this goodbye, and it
// must not make a later forced eject look like an ordinary one.
func noteNFSGoodbye() {
	globalMu.Lock()
	mon := globalMonitor
	globalMu.Unlock()
	if mon == nil {
		return
	}
	mon.NoteNFSGoodbye()
	heard := time.Now()
	time.AfterFunc(goodbyeCheck, func() {
		if state, _ := lookAtVolume(); state == jmnfs.VolumeThere {
			mon.ForgetNFSGoodbye(heard)
		}
	})
}

// ejectTakes is how long macOS may take from the announcement of an eject to the unmount. It
// asks each program that wants to know, and gives up after ten seconds on one that is silent.
// All that time the volume is there. A save that is silent has not ended then: the unmount
// can go by force, and it first writes out what macOS still holds of an open file.
//
// An unmount of our own (Eject and Quit in the menu, Stop) goes through the helper, and
// macOS announces nothing. It does the same with open files, at each try. So it is announced
// here, for as long as the helper can go on with it (ejectNowTakes).
const ejectTakes = 30 * time.Second

// ejectSettles is how long the COMMITs of its last try can still come when an eject is over.
// A program that closes its file in this time waits for its end, so it is short: after a
// cancelled eject a finished file was 30 s late, and the next eject by force found it open.
const ejectSettles = 10 * time.Second

func ejectBegins(takes time.Duration) {
	if s := savesOnThisMac(); s != nil {
		s.EjectAsked(takes)
	}
}

func ejectEnds(after time.Duration) {
	if s := savesOnThisMac(); s != nil {
		s.EjectOver(after)
	}
}

func ejectUnderWay() bool {
	s := savesOnThisMac()
	return s != nil && s.EjectUnderWay()
}

func savesOnThisMac() *jmnfs.SpoolStore {
	globalMu.Lock()
	defer globalMu.Unlock()
	return globalSpool
}

// volumeState answers for the mount of this service. It can take some seconds.
func volumeState() jmnfs.VolumeState {
	for began := time.Now(); ; time.Sleep(goodbyeLook) {
		state, gone := lookAtVolume()
		switch {
		case !gone && state == jmnfs.VolumeThere && ejectUnderWay():
			return jmnfs.VolumeUnknown
		case !gone:
			return state
		case volumeSaidGoodbye():
			return jmnfs.VolumeLeftCleanly
		case time.Since(began) >= goodbyeGrace:
			return jmnfs.VolumeCut
		}
	}
}

// lookAtVolume looks once. gone: it is not mounted, and it is not said yet how it left.
func lookAtVolume() (state jmnfs.VolumeState, gone bool) {
	globalMu.Lock()
	c, server, flights, stopping := globalNFSController, globalServer, globalMountFlights, globalStopPending
	globalMu.Unlock()
	if stopping || flights != nil && (flights.isRetired() || flights.busy()) {
		return jmnfs.VolumeUnknown, false // our own step takes the volume away, or mounts it, and tells
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	list, err := observeOwnedNFS(ctx)
	if err != nil || list.Version != 1 || list.BootID == "" {
		return jmnfs.VolumeUnknown, false
	}
	if c == nil { // nothing of ours, but somebody can have mounted the export by hand
		for _, e := range list.Entries {
			if server != nil && e.Type == "nfs" && strings.HasSuffix(e.Source, ":"+server.ExportPath()) {
				return jmnfs.VolumeThere, false
			}
		}
		return jmnfs.VolumeUnknown, true
	}
	r := c.Record()
	if r == nil || r.Mount == nil || list.BootID != r.BootID {
		return jmnfs.VolumeUnknown, false
	}
	listed := false
	for _, e := range list.Entries {
		listed = listed || e == *r.Mount
	}
	now, err := askNFSState(ctx, r.Mount.FSID)
	knows := err == nil && now.BootID == r.BootID && now.FSID == r.Mount.FSID
	switch {
	case knows && now.Dead:
		return jmnfs.VolumeCut, false // for good
	case !listed && !knows:
		return jmnfs.VolumeUnknown, true
	case !listed: // the unmount still runs, and macOS can refuse it at the end
		return jmnfs.VolumeUnknown, false
	case !knows, now.Waiting: // the client still has something to send, or is about to be given up
		return jmnfs.VolumeUnknown, false
	}
	return jmnfs.VolumeThere, false
}

// volumeAlive reports that the kernel has the mount of c and has not given it up. It is
// asked before an unmount of our own. No answer is not alive: an ordinary unmount of a mount
// that macOS has given up succeeds as soon as no file is open, and its programs have errors.
func volumeAlive(c nfsMountController) bool {
	r := c.Record()
	if r == nil || r.Mount == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s, err := askNFSState(ctx, r.Mount.FSID)
	return err == nil && s.BootID == r.BootID && s.FSID == r.Mount.FSID && !s.Dead
}

// leftCleanly says how the mount of c left. alive: the kernel had it, and had not given it
// up, just before an unmount of our own; only then that unmount proves that every file was
// closed by its program. Otherwise only the goodbye tells (a mount that macOS has given up
// sends none): a Stop after an eject in Finder finds no mount. It waits for the goodbye only
// when a save depends on it.
func leftCleanly(c nfsMountController, alive bool) bool {
	if r := c.Record(); r == nil || r.Mount == nil {
		return true // nothing was mounted
	}
	for began := time.Now(); ; time.Sleep(50 * time.Millisecond) {
		if alive && c.LeftCleanly() || volumeSaidGoodbye() {
			return true
		}
		if time.Since(began) >= goodbyeGrace || !saveCanBeCut() {
			return false
		}
	}
}

func fileService() *jmnfs.JuiceMountHandler {
	globalMu.Lock()
	defer globalMu.Unlock()
	if globalServer == nil {
		return nil
	}
	return globalServer.Handler()
}

func saveCanBeCut() bool {
	h := fileService()
	return h != nil && h.SavesThatCanBeCut()
}

// tellVolumeLeft tells the file service that its volume is gone, and how. The saves that
// are still open are judged by that.
var tellVolumeLeft = func(clean bool) {
	if h := fileService(); h != nil {
		h.VolumeLeft(clean)
	}
}

func tellVolumeMounted() {
	ejectEnds(0) // an eject of the mount before
	if h := fileService(); h != nil {
		h.VolumeMounted()
	}
}

// checkSaves: the volume is gone, and saves can be open that the silence never ends.
func checkSaves() {
	if h := fileService(); h != nil {
		h.CheckVolume()
	}
}
