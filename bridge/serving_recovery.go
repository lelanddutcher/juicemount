package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/mountbroker"
)

var servingRecoveryStatus atomic.Value // sanitized, never stores config or URLs
var observePriorServingNFS = priorServingNFSRetired
var inspectRecoveryOwner = inspectSelectedOwner
var startRecoveryEngine = startServingRecoverySerialized

func recoveryStatus() string {
	if mountWaitsForApp.Load() {
		return recoveryWaitsForApp
	}
	if value := servingRecoveryStatus.Load(); value != nil {
		status := value.(string)
		// The log file opens with the volume, so a volume that never comes back
		// has no other place for the reason.
		if reason := settleReason(); reason != "" && strings.HasPrefix(status, "held-") {
			status += ": " + reason
		}
		return status
	}
	return "not-observed"
}

func setRecoveryStatus(value string) { servingRecoveryStatus.Store(value) }

// A record may describe a successful server-only/offline Start which never
// admitted mount_nfs. A pending admission is deliberately not inferred absent.
func priorServingNFSRetired(ctx context.Context, desired servingDesiredRecord) (bool, error) {
	if desired.NFSPhase == "pending" {
		return false, errors.New("original NFS admission lacks an arm receipt")
	}
	directory := ""
	if desired.Config.MountPoint != "" {
		var err error
		directory, err = mountbroker.LocalJournalDirectory()
		if err != nil {
			return false, err
		}
	}
	return priorServingNFSRetiredAcrossBoots(ctx, desired, directory, true)
}

// Replacement Shutdown may inspect its journal while a mounted data-plane
// child is unreadable. Its control directory is validated separately; normal
// startup and recovery retain LocalJournalDirectory's full admission gate.
func priorServingShutdownNFSRetired(ctx context.Context, desired servingDesiredRecord) (bool, error) {
	if desired.NFSPhase == "pending" {
		return false, errors.New("original NFS admission lacks an arm receipt")
	}
	scope, isolated, err := selectedOwnerControlScope()
	if err != nil {
		return false, err
	}
	directory := ""
	if desired.Config.MountPoint != "" {
		if isolated {
			directory = filepath.Join(scope.Root, "mount-transactions")
			if err := scope.RequireChild(directory); err != nil {
				return false, err
			}
		} else {
			directory, err = mountbroker.LocalJournalDirectory()
			if err != nil {
				return false, err
			}
		}
	}
	return priorServingNFSRetiredInDirectory(ctx, desired, directory)
}

func priorServingNFSRetiredInDirectory(ctx context.Context, desired servingDesiredRecord, directory string) (bool, error) {
	return priorServingNFSRetiredAcrossBoots(ctx, desired, directory, false)
}

// acceptPriorBoot is the service-start recovery rule only. Kernel NFS mounts do
// not survive a reboot, so the exact original operation journaled in another
// boot is gone even though nothing could mark it Retired. The current inventory
// must still show nothing at the path or source. Mount creation applies the same
// rule (mountbroker CreateBound). Without it, every
// reboot or power loss while serving held recovery at the NFS step.
func priorServingNFSRetiredAcrossBoots(ctx context.Context, desired servingDesiredRecord, directory string, acceptPriorBoot bool) (bool, error) {
	if desired.NFSPhase == "pending" {
		return false, errors.New("original NFS admission lacks an arm receipt")
	}
	var journal *mountbroker.Record
	if desired.Config.MountPoint != "" {
		var err error
		journal, err = mountbroker.ReadRecordReadonly(directory, desired.Config.MountPoint)
		if errors.Is(err, mountbroker.ErrJournalBusy) {
			return false, nil
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
	}
	if desired.NFSPhase == "bound" {
		want := desired.NFSRecord
		if want == nil || journal == nil ||
			journal.Version != want.Version || journal.OperationID != want.OperationID || journal.BootID != want.BootID ||
			journal.Spec != want.Spec || !reflect.DeepEqual(journal.Mount, want.Mount) {
			return false, nil
		}
	}
	unretired := journal != nil && journal.State != mountbroker.Retired
	if unretired && !acceptPriorBoot {
		return false, nil
	}
	observeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	snapshot, err := observeOwnedNFS(observeCtx)
	if err != nil || snapshot.Version != 1 || snapshot.BootID == "" || snapshot.Entries == nil {
		if unretired {
			return false, nil // as before: an unretired original is "not yet", never an error
		}
		return false, errors.New("complete current NFS inventory unavailable")
	}
	priorBoot := journal != nil && snapshot.BootID != journal.BootID
	if priorBoot && !acceptPriorBoot {
		return false, errors.New("NFS operation belongs to another boot")
	}
	if unretired && !priorBoot {
		return false, nil
	}
	var source string
	var fsid [2]int32
	if journal != nil {
		source = journal.Spec.Source
		if journal.Mount != nil && !priorBoot {
			fsid = journal.Mount.FSID // kernel FSIDs can be reused after a reboot
		}
	}
	for _, entry := range snapshot.Entries {
		if entry.Path == "" || entry.Source == "" || entry.Type == "" {
			return false, errors.New("incomplete NFS inventory entry")
		}
		if desired.Config.MountPoint != "" && (strings.EqualFold(entry.Path, desired.Config.MountPoint) || strings.HasPrefix(strings.ToLower(entry.Path), strings.ToLower(desired.Config.MountPoint)+"/")) ||
			source != "" && entry.Source == source || fsid != [2]int32{} && entry.FSID == fsid {
			return false, nil
		}
	}
	return true, nil
}

// Exactly one worker belongs to the listener lifetime. It observes without
// holding lifecycle control, then rechecks revision and original owner under
// the same lock that orders Start and every intentional Stop.
func resumeConfirmedServingOnce(ctx context.Context) {
	setRecoveryStatus("checking")
	if !settleOtherBuildAtStart(ctx) {
		return
	}
	desired, err := readServingDesired()
	if err == nil && startedHere(desired) {
		setRecoveryStatus("resumed")
		return
	}
	if err == nil && desired.Config.MountPoint != "" && desired.NFSPhase != "pending" {
		// Service-start orphan sweep (H-3 L4): reclaim a dead previous
		// owner's helper receipt inside the helper's 30 s window and drive
		// its retirement, so the wait below can observe a retired journal.
		// Unknown or unproven outcomes change nothing.
		if retired, rerr := retireOrphanNFS(ctx, desired.Config.MountPoint); rerr != nil {
			noteSettleError("orphan NFS operation not retired by the unmount helper", desired.Config.MountPoint, rerr)
			setRecoveryStatus("orphan-nfs-helper-unresolved")
		} else if retired {
			setRecoveryStatus("orphan-nfs-retired-by-helper")
		}
	}
	if err == nil && resumesAtServiceStart(desired) {
		if resumeStoppedServing(ctx, desired.Revision) != "" {
			startUntilItRuns(ctx)
		}
		return
	}
	if err != nil || desired.Desired != "running" {
		setRecoveryStatus("held-no-confirmed-intent")
		return
	}
	if desired.NFSPhase == "pending" {
		keepTrying(ctx, desired, "waiting-nfs-admission", func() string {
			if desired.NFSPhase == "pending" && settlePendingAdmission(desired.Revision) {
				return resumeStoppedServing(ctx, desired.Revision+1)
			}
			// The volume's owner can outlive the service: go on with it.
			var over bool
			if desired, over = settleAdmission(ctx, desired); !over {
				return recoveryHeldByAdmission
			}
			return resumeServingNow(ctx, desired)
		})
		return
	}
	keepTrying(ctx, desired, "waiting-nfs-retirement", func() string { return resumeServingNow(ctx, desired) })
}

// settleOtherBuildAtStart reports false when this service must not go on: it
// ends, or the user's own Start or Stop has taken over.
func settleOtherBuildAtStart(ctx context.Context) bool {
	err := settleServiceOfOtherBuild(ctx)
	if err == nil {
		return true
	}
	jmlog.Warn("earlier serving record not settled", "error", err.Error())
	if scope, _, scopeErr := selectedOwnerControlScope(); scopeErr != nil {
		return true
	} else if _, readErr := readServingDesiredRecord(scope, servingDesiredLeaf); readErr != nil {
		return true // nothing to wait for
	}
	keepTrying(ctx, servingDesiredRecord{}, "waiting-nfs-retirement", func() string {
		if err = settleServiceOfOtherBuild(ctx); err != nil {
			noteSettleError("the previous version's volume is not settled", "", err)
			return recoveryHeldByNFS
		}
		return ""
	})
	return err == nil
}

// The service looks every second for a minute, then every 15 seconds for as long
// as it runs. Nobody else would look again.
var recoveryWindow, recoveryFast, recoverySlow = time.Minute, time.Second, 15 * time.Second

func keepTrying(ctx context.Context, desired servingDesiredRecord, waiting string, try func() string) {
	setRecoveryStatus(waiting)
	started := time.Now()
	for {
		held := try()
		if held == recoveryStartFailed {
			startUntilItRuns(ctx)
			return
		}
		if held == "" || ctx.Err() != nil {
			return
		}
		pause := recoveryFast
		if time.Since(started) >= recoveryWindow {
			pause = recoverySlow
			setRecoveryStatus(held)
		}
		if !waitForRecovery(ctx, pause) {
			return
		}
		// The user's own Start or Stop takes over.
		if latest, err := readServingDesired(); err == nil && latest.Revision != desired.Revision {
			setRecoveryStatus("superseded")
			return
		}
	}
}

const (
	recoveryHeldByNFS       = "held-nfs-retirement-timeout"
	recoveryHeldByUnknown   = "held-nfs-observation-unknown"
	recoveryHeldByOwner     = "held-original-owner-unavailable"
	recoveryHeldByEnding    = "held-original-owner-ending" // only a restart of the Mac is sure to end it
	recoveryHeldByAdmission = "held-nfs-admission-uncertain"
	recoveryStartFailed     = "held-replacement-start"
)

// recoveryPauses lie between two Starts of a volume that did not come up. The
// last one repeats.
var recoveryPauses = []time.Duration{2 * time.Second, 5 * time.Second, 15 * time.Second, 30 * time.Second, time.Minute}

// appStartFailed wakes the recovery after the app's own Start at its launch.
var appStartFailed = make(chan struct{}, 1)

// openServiceLog: a Start opens the log, but the service works before it: it finishes
// a stop, or brings a volume back. Those lines went nowhere.
func openServiceLog() {
	r, err := readServingDesired()
	if err != nil || r.Config.LogFile == "" {
		return
	}
	if err := jmlog.Init(jmlog.Config{LogFile: r.Config.LogFile, Level: jmlog.ParseLevel(r.Config.LogLevel)}); err != nil {
		jmlog.Warn("the log file does not open before the start of the volume", "error", err.Error())
	}
}

// serveRecovery is the one worker of the service that brings the volume back.
func serveRecovery(ctx context.Context) {
	openServiceLog()
	resumeConfirmedServingOnce(ctx)
	firstRecoveryOver()
	bringBackAfterQuit(ctx) // the last service died after a Quit that did not end the app
	for {
		select {
		case <-ctx.Done():
			return
		case <-appStartFailed:
			startUntilItRuns(ctx)
		case <-stopFailed:
			finishStopUntilDone(ctx)
		}
	}
}

// startFailed notes a Start that no person asked for.
func startFailed(status string) string {
	noteSettleError("the volume did not start", "", errors.New(strings.TrimPrefix(status, "error: ")))
	setRecoveryStatus(recoveryStartFailed)
	return recoveryStartFailed
}

// startUntilItRuns repeats a Start that failed, for as long as the volume is
// wanted. Nobody else does it: the app tries once, at its launch.
//
// Up to 0.5.2 one failed Start was the end, so that an interrupted Start was
// "never repeated blindly". A repeat is not blind any more. It is the Start behind
// the button, and that one proves first that the earlier owner is gone or goes on
// with it: an owner holds its lifetime lock until its process ends, a new one takes
// the lock before it does anything, and it leaves when the record names another.
// A mount that is still there is refused, and one of this boot has a journal row.
func startUntilItRuns(ctx context.Context) {
	firstRecoveryOver() // the app need not wait for the next one
	for i := 0; ; i++ {
		pause := recoveryPauses[min(i, len(recoveryPauses)-1)]
		if last := finishPauses[len(finishPauses)-1]; pause > last && stopUnderWay() {
			pause = last
		}
		if !waitForRecovery(ctx, pause) {
			return
		}
		if startOnceMore(ctx) {
			return
		}
	}
}

// startOnceMore reports true when the matter is over.
func startOnceMore(ctx context.Context) bool {
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	if ctx.Err() != nil {
		return true
	}
	globalMu.Lock()
	server := globalServer
	globalMu.Unlock()
	if server != nil && !stopUnderWay() {
		setRecoveryStatus("resumed") // the app's own Start, or the person's
		clearSettleReason()
		return true
	}
	r, err := readServingDesired()
	if errors.Is(err, os.ErrNotExist) {
		return true // it failed before it wrote anything down
	}
	if err != nil {
		return false
	}
	if r.Desired == "stopped" && !resumesAtServiceStart(r) {
		setRecoveryStatus("superseded")
		return true
	}
	return startRecordedServing(r) == ""
}

// settleAdmission ends the state "running, mount admission pending" of a service
// that died while it was mounting. The journal row is written before the mount
// command starts, so a journal without an open row of this boot, and a list of
// mounts without the volume, prove that no mount is left or still to come.
func settleAdmission(ctx context.Context, desired servingDesiredRecord) (servingDesiredRecord, bool) {
	if desired.NFSPhase != "pending" {
		return desired, true
	}
	globalMu.Lock()
	live := globalNFSController != nil
	globalMu.Unlock()
	if live {
		return desired, false
	}
	over := desired
	over.NFSPhase, over.NFSRecord = "none", nil
	ready, err := observePriorServingNFS(ctx, over)
	if err == nil && !ready && settleEarlierNFS(ctx, desired.Config.MountPoint) {
		ready, err = observePriorServingNFS(ctx, over)
	}
	if err != nil || !ready {
		return desired, false
	}
	servingDesiredMu.Lock()
	defer servingDesiredMu.Unlock()
	if r, err := readServingDesired(); err != nil || !reflect.DeepEqual(r, desired) || writeServingDesired(over) != nil {
		return desired, false
	}
	return over, true
}

// waitForRecovery reports false when the service ends (a test seam).
var waitForRecovery = func(ctx context.Context, pause time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(pause):
		return true
	}
}

// startedHere: a person's Start in this service was faster than the recovery. The
// volume is this service's own, and not left over from one that died.
func startedHere(r servingDesiredRecord) bool {
	return r.Desired == "running" && !servingEngineIdle()
}

// resumeServingNow makes one attempt. It returns what holds the volume when a
// later attempt can succeed, and "" when the matter is over.
func resumeServingNow(ctx context.Context, desired servingDesiredRecord) string {
	if r, err := readServingDesired(); err == nil && startedHere(r) {
		setRecoveryStatus("resumed")
		return ""
	}
	ready, err := observePriorServingNFS(ctx, desired)
	if err == nil && !ready {
		// Every attempt asks the helper again: one refusal, for example while
		// the killed service's connection still counts, must not decide.
		if settleEarlierNFS(ctx, desired.Config.MountPoint) {
			ready, err = observePriorServingNFS(ctx, desired)
		}
	}
	if err != nil {
		return recoveryHeldByUnknown // unknown observation is HOLD, not permission
	}
	if !ready {
		return recoveryHeldByNFS
	}
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	if ctx.Err() != nil {
		return ""
	}
	current, err := readServingDesired()
	if err != nil || current.Revision != desired.Revision || current.Desired != "running" ||
		current.Config != desired.Config || current.Owner != desired.Owner || current.NFSPhase != desired.NFSPhase ||
		!reflect.DeepEqual(current.NFSRecord, desired.NFSRecord) {
		return ""
	}
	selected, err := inspectRecoveryOwner(current.Config)
	if err == nil && selected != current.Owner || err != nil && !selectedOwnerAbandoned(current.Owner) {
		if ownerHangsInItsEnd(current.Owner) {
			return recoveryHeldByEnding
		}
		return recoveryHeldByOwner
	}
	// err != nil here means the original ended without retirement (crash,
	// kill, power loss, reboot). The recovery Start selects a successor.
	if err != nil {
		setRecoveryStatus("replacing-abandoned-owner")
	}
	// The inventory may change while owner inspection crosses a socket. The
	// second observation fences admission against a newly occupied NFS path.
	ready, err = observePriorServingNFS(ctx, current)
	if err != nil {
		return recoveryHeldByUnknown
	}
	if !ready {
		return recoveryHeldByNFS
	}
	admitted, err := admitServingRecovery(current)
	if err != nil {
		return startFailed("the volume's record could not be written: " + err.Error())
	}
	setRecoveryStatus("resuming")
	if err := startRecoveryEngine(admitted); err != nil {
		return startFailed(err.Error())
	}
	setRecoveryStatus("resumed")
	if reason := settleReason(); reason != "" {
		jmlog.Info("the volume came back by itself; earlier tries had failed", "last_reason", reason)
		clearSettleReason()
	}
	return ""
}
