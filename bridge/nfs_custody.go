package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/nfscustody"
	"github.com/lelanddutcher/juicemount/internal/unmountd/client"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

type nfsMountController interface {
	Start(context.Context) error
	Stop(context.Context, time.Duration) error
	Record() *mountbroker.Record
	Path() string
	Active() bool
	LeftCleanly() bool
}

// Protected by globalMu. A timeout never removes this owner.
var globalNFSController nfsMountController
var newNFSMountCreator = mountbroker.LocalCreator
var newNFSController = func(c mountbroker.Creator, s mountbroker.Spec, opts string, interactive bool) (nfsMountController, error) {
	controller, err := nfscustody.NewWithProvisioning(c, s, opts, interactive)
	if err != nil {
		return nil, err
	}
	controller.SetKeptFiles(announceKeptFiles)
	// Register-on-mount (H-3 L4): the controller records a helper receipt
	// for the Observed fsid and holds the lease while the mount is ours.
	if h := processUnmountHelper(); h != nil {
		controller.SetUnmountHelper(h)
	}
	return controller, nil
}
var observeOwnedNFS = func(ctx context.Context) (mounttable.Snapshot, error) {
	exe, err := os.Executable()
	if err != nil {
		return mounttable.Snapshot{}, err
	}
	return mounttable.SnapshotFromHelper(ctx, filepath.Join(filepath.Dir(exe), "juicemount-mount-probe"))
}

// Caller holds globalMu. Custody remains meaningful even before Start publishes
// a kernel mount, and must prevent shutdown from closing its dependencies.
func retainedNFSPathLocked() string {
	if globalNFSController != nil {
		return globalNFSController.Path()
	}
	return globalMountPath
}

func startOwnedNFSMount(addr, export, path string, interactive bool) (result error) {
	defer func() { noteMountResult(result) }()
	source, opts, err := nfsMountArgs(addr, export)
	if err != nil {
		return err
	}
	globalMu.Lock()
	existing, metadata := globalNFSController, globalDBPath
	globalMu.Unlock()
	// An earlier attempt may have failed after its Start had stopped waiting,
	// for example when the user cancelled the prompt after some minutes. Or its
	// mount is gone (an eject, a mount that macOS dropped).
	if existing != nil {
		clean := leftCleanly(existing, false) // an unmount of our own has told already
		if !releaseFailedNFSStart(existing, boundServingNFSRevision()) {
			return errors.New("previous NFS operation retained; complete Stop Mount before starting again")
		}
		tellVolumeLeft(clean) // before the next mount, whose saves are others
	}
	settleEarlierNFS(context.Background(), path)
	creator, err := newNFSMountCreator()
	if err != nil {
		return err
	}
	// New is inert. No capability or mount child may run until publication.
	controller, err := newNFSController(creator, mountbroker.Spec{MountPath: path, Source: source, Endpoint: addr, ExportPath: export, MetadataPath: metadata}, opts, interactive)
	if err != nil {
		return err
	}
	globalMu.Lock()
	if globalNFSController != nil {
		globalMu.Unlock()
		return errors.New("another NFS operation already owns creation")
	}
	globalNFSController = controller
	globalMountPath = path
	if globalSpool != nil { // after a Stop Mount or an eject the volume is wanted again
		globalSpool.AllowWaits(jmnfs.WaitsEndedByStop)
		globalSpool.AllowWaits(jmnfs.WaitsEndedByEject)
	}
	globalMu.Unlock()
	revision := boundServingNFSRevision()
	if err := markServingNFSPending(revision); err != nil {
		return err
	}
	if err := controller.Start(context.Background()); err != nil {
		releaseFailedNFSStart(controller, revision)
		return err
	}
	clearVolumeEjected()
	tellVolumeMounted()
	return markServingNFSBound(revision, controller.Record())
}

// releaseFailedNFSStart lets Mount Now, Start and Stop work again after a
// mount attempt that provably mounted nothing (a cancelled administrator
// prompt, a mount_nfs refusal). Without that proof the controller stays
// published, and only Stop Mount may finish it.
func releaseFailedNFSStart(c nfsMountController, revision uint64) bool {
	settler, ok := c.(interface {
		SettleFailedStart(context.Context, time.Duration) error
	})
	if !ok {
		return false
	}
	if err := settler.SettleFailedStart(context.Background(), 10*time.Second); err != nil {
		jmlog.Warn("failed NFS mount attempt retained until Stop", "error", err.Error())
		return false
	}
	globalMu.Lock()
	if globalNFSController == c {
		globalNFSController, globalMountPath = nil, ""
	}
	globalMu.Unlock()
	if err := updateServingDesired(revision, func(r *servingDesiredRecord) error {
		r.NFSPhase, r.NFSRecord = "none", nil
		return nil
	}); err != nil {
		jmlog.Warn("could not record the settled NFS mount attempt", "error", err.Error())
	}
	return true
}

var lastNFSStopError atomic.Value // string: why the last unmount failed

// A table row alone cannot adopt a mount. Only the live controller's admitted
// descriptor plus a fresh complete matching observation can report ready.
func currentOwnedNFSMount(path string) bool {
	globalMu.Lock()
	c := globalNFSController
	globalMu.Unlock()
	if c == nil || c.Path() != path || !c.Active() {
		return false
	}
	r := c.Record()
	if r == nil || r.Mount == nil || r.Spec.MountPath != path || r.Mount.FSID == [2]int32{} {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	snapshot, err := observeOwnedNFS(ctx)
	if err != nil || snapshot.Version != 1 || snapshot.BootID != r.BootID {
		return false
	}
	found := false
	for _, e := range snapshot.Entries {
		if strings.HasPrefix(e.Path, path+"/") {
			return false
		}
		if e.Path == path || e.Source == r.Spec.Source || e.FSID == r.Mount.FSID {
			if found || e != *r.Mount || e.Path != path || e.Source != r.Spec.Source || e.Type != "nfs" {
				return false
			}
			found = true
		}
	}
	globalMu.Lock()
	same := globalNFSController == c
	globalMu.Unlock()
	return found && same && c.Active()
}

func stopOwnedNFSMount(path string) bool {
	globalMu.Lock()
	c := globalNFSController
	globalMu.Unlock()
	if c == nil {
		// No live controller (e.g. after a service restart): a same-boot
		// Observed journal row is retired through the dead owner's helper
		// receipt, never by path. Without that proof nothing changes.
		settleEarlierNFS(context.Background(), path)
		return unmountNFSWith(path, inspectConfiguredNFSMount, runProcessBounded)
	}
	if path == "" || c.Path() != path {
		return false
	}
	alive := !saveCanBeCut() || volumeAlive(c) // a dead one: its programs have errors, and nothing opens a file
	const takes = 30 * time.Second
	ejectBegins(takes + ejectTakes)
	ejectNowGoesOn()
	if err := c.Stop(context.Background(), takes); err != nil {
		ejectEnds(ejectSettles) // its last try can have been a moment ago
		lastNFSStopError.Store(err.Error())
		jmlog.Warn("the volume was not unmounted", "mount_point", path, "error", err.Error())
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	snapshot, err := observeOwnedNFS(ctx)
	if err != nil || snapshot.Version != 1 || snapshot.BootID == "" || snapshot.Entries == nil {
		return false
	}
	r := c.Record()
	if r != nil && snapshot.BootID != r.BootID {
		return false
	}
	for _, e := range snapshot.Entries {
		if e.Path == path || strings.HasPrefix(e.Path, path+"/") {
			return false
		}
		if r != nil && (e.Source == r.Spec.Source || r.Mount != nil && e.FSID == r.Mount.FSID) {
			return false
		}
	}
	globalMu.Lock()
	if globalNFSController != c {
		globalMu.Unlock()
		return false
	}
	globalNFSController = nil
	globalMu.Unlock()
	tellVolumeLeft(leftCleanly(c, alive))
	return true
}

// settleEarlierNFS ends the record of a mount whose service has died: by the
// helper when the mount is still there, or when the mount is provably gone. It
// reports whether the record is over now. Without a proof nothing changes.
func settleEarlierNFS(ctx context.Context, path string) bool {
	if path == "" {
		return false
	}
	retired, err := retireOrphanNFS(ctx, path)
	if err != nil {
		noteSettleError("orphan NFS operation not retired by the unmount helper", path, err)
	} else if retired {
		jmlog.Info("orphan NFS operation retired by the unmount helper", "mount_point", path)
		return true
	}
	if retired, err = retireGoneNFS(ctx, path); err != nil {
		noteSettleError("earlier NFS operation not settled", path, err)
	}
	return retired
}

// lastSettleErrors keeps the last reason of each kind. A repeated one is not
// logged again.
var lastSettleErrors struct {
	sync.Mutex
	byKind map[string]string
	last   string
}

func noteSettleError(kind, path string, err error) {
	l := &lastSettleErrors
	l.Lock()
	defer l.Unlock()
	if l.byKind[kind] == err.Error() {
		return
	}
	if l.byKind == nil {
		l.byKind = map[string]string{}
	}
	l.byKind[kind], l.last = err.Error(), kind+": "+err.Error()
	jmlog.Warn(kind, "mount_point", path, "error", err.Error())
}

func settleReason() string {
	lastSettleErrors.Lock()
	defer lastSettleErrors.Unlock()
	return lastSettleErrors.last
}

func clearSettleReason() {
	lastSettleErrors.Lock()
	defer lastSettleErrors.Unlock()
	lastSettleErrors.byKind, lastSettleErrors.last = nil, ""
}

// goneNFSPause lies between the two lists of mounts.
var goneNFSPause = 3 * time.Second
var noMountCommand = mountbroker.NoMountCommand
var listCustodians, endCustodian = mountbroker.Custodians, mountbroker.EndCustodian
var retireGoneNFS = retireGoneNFSRecord

// retireGoneNFSRecord writes down that an earlier mount of this boot is gone
// (mountbroker.RetireGone). Nothing else does that when the helper did not
// answer the new service.
func retireGoneNFSRecord(ctx context.Context, mountPoint string) (bool, error) {
	if mountPoint == "" {
		return false, nil
	}
	globalMu.Lock()
	live := globalNFSController != nil
	globalMu.Unlock()
	if live {
		return false, errors.New("a live NFS controller owns this path")
	}
	creator, err := newNFSMountCreator()
	if err != nil {
		return false, err
	}
	rec, err := mountbroker.ReadRecordReadonly(creator.Directory, mountPoint)
	if errors.Is(err, mountbroker.ErrJournalBusy) {
		// The custodian of the dead service can hang in its unmount for ever,
		// with the record in its hand.
		if err := creator.TakeOverJournal(ctx, mountPoint, goneNFSPause, noMountCommand, listCustodians, endCustodian); err != nil {
			return false, err
		}
		jmlog.Warn("took the mount record over from the custodian of a dead service", "mount_point", mountPoint)
		rec, err = mountbroker.ReadRecordReadonly(creator.Directory, mountPoint)
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if rec == nil || rec.State != mountbroker.Observed {
		return false, nil
	}
	if err := creator.RetireGone(ctx, *rec, goneNFSPause, noMountCommand); err != nil {
		return false, err
	}
	jmlog.Info("an earlier mount of the volume is gone; its record is closed", "mount_point", mountPoint, "operation", rec.OperationID)
	return true, nil
}

// helperStateRegistered: the helper holds a receipt and does nothing with it.
const helperStateRegistered = "REGISTERED"

// orphanNFSRetireWait bounds one orphan retirement. It is below the
// daemon's per-request cap; a busy volume returns pending and is retried.
var orphanNFSRetireWait = 45 * time.Second

var errMountTableUnread = errors.New("the mount table could not be read")

// nothingMountedAt is an error unless the kernel's complete mount list shows
// nothing at the path or below it.
func nothingMountedAt(path string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	snapshot, err := observeOwnedNFS(ctx)
	if err != nil || snapshot.Version != 1 || snapshot.BootID == "" || snapshot.Entries == nil {
		return errors.Join(errMountTableUnread, err)
	}
	for _, e := range snapshot.Entries {
		if strings.EqualFold(e.Path, path) || strings.HasPrefix(strings.ToLower(e.Path), strings.ToLower(path)+"/") {
			return fmt.Errorf("%s is still mounted", e.Path)
		}
	}
	return nil
}

// retireOrphanNFS is the seam the Stop and service-start paths call.
var retireOrphanNFS = retireOrphanNFSWithHelper

// retireOrphanNFSWithHelper finishes an NFS operation whose owning process
// died (H-3 L4, design §3 orphan sweep). The journal row is the persisted op
// id (mountbroker.HelperOpID). It reclaims the dead owner's receipt within
// the helper's 30 s orphan window, asks for retirement, and settles the
// journal only on a RETIRED proof for exactly that op plus Retire's own fresh
// absence check. It refuses when this process has a live controller, when
// the row is from another boot, and when another live connection still holds
// the receipt (Reclaimed=false). It reports whether it retired.
func retireOrphanNFSWithHelper(ctx context.Context, mountPoint string) (bool, error) {
	h := processUnmountHelper()
	if h == nil {
		return false, nil
	}
	globalMu.Lock()
	live := globalNFSController != nil
	globalMu.Unlock()
	if live {
		return false, errors.New("a live NFS controller owns this path")
	}
	directory, err := mountbroker.LocalJournalDirectory()
	if err != nil {
		return false, err
	}
	rec, err := mountbroker.ReadRecordReadonly(directory, mountPoint)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, mountbroker.ErrJournalBusy) {
		return false, nil // busy: retireGoneNFSRecord names the reason and has the cure
	}
	if err != nil {
		return false, err
	}
	return retireOrphanNFSRecord(ctx, h, rec)
}

func retireOrphanNFSRecord(ctx context.Context, h serviceUnmountHelper, rec *mountbroker.Record) (bool, error) {
	if rec == nil || rec.State != mountbroker.Observed || rec.Mount == nil {
		return false, nil // no receipt was ever registered for it
	}
	op := mountbroker.HelperOpID(*rec)
	if op == "" {
		return false, errors.New("journal operation has no helper op id")
	}
	octx, cancel := context.WithTimeout(ctx, 2*time.Second)
	snapshot, err := observeOwnedNFS(octx)
	cancel()
	if err != nil || snapshot.Version != 1 || snapshot.BootID == "" {
		return false, errors.New("complete NFS inventory unavailable")
	}
	if snapshot.BootID != rec.BootID {
		return false, nil // kernel mounts do not survive a reboot; not a helper case
	}
	rctx, rcancel := context.WithTimeout(ctx, orphanNFSRetireWait+10*time.Second)
	defer rcancel()
	lease, res, err := h.Reclaim(rctx, op)
	var out client.Outcome
	switch {
	case err == nil:
		defer lease.Close()
		// Without a pending timer the helper may already work on its own
		// ordinary unmount, which a dead server can block for ever. Only this
		// service serves the volume (it holds the control socket), so nobody
		// else can have asked: join that work with the proof below.
		if state := res.Outcome.State; !res.Reclaimed && (state == "" || state == helperStateRegistered) {
			return false, errors.New("helper receipt is still held by a live owner")
		}
		// The NFS engine lived in the owner process. Reclaimed=true means the
		// helper's orphan timer was pending, i.e. that owner's connection is
		// gone, and this restarted service serves a new export generation, so
		// nothing answers for this mount any more: Liveness Dead. An ordinary
		// unmount of a dead server would block in VFS_SYNC and set
		// MNT_LUNMOUNT, wedging even a later force.
		out, err = h.Retire(rctx, op, client.RetireRequest{Liveness: client.LivenessDead}, orphanNFSRetireWait)
		if err != nil {
			return false, fmt.Errorf("helper retirement %s: %w (state %s)", op, err, out.State)
		}
	case errors.Is(err, client.ErrNoReceipt):
		out = res.Outcome // the helper's own orphan sweep finished first
	default:
		return false, fmt.Errorf("reclaim %s: %w", op, err)
	}
	if out.OpID != op || out.State != mountbroker.HelperRetiredState {
		return false, fmt.Errorf("no RETIRED proof for %s (state %q)", op, out.State)
	}
	creator, err := newNFSMountCreator()
	if err != nil {
		return false, err
	}
	// No custody of the dead owner's children exists in this process; the
	// helper's proof plus Retire's fresh absence check are the settlement.
	if err := creator.RetireWithHelperProof(ctx, *rec, mountbroker.HelperRetirement{OpID: op, State: out.State},
		func() error { return nil }); err != nil {
		return false, err
	}
	return true, nil
}
