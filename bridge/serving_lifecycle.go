package main

/*
#include <stdlib.h>
*/
import "C"

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/privatefile"
	"github.com/lelanddutcher/juicemount/internal/version"
	"golang.org/x/sys/unix"
)

// This file decides whether a stopped volume comes back, and ends what an
// earlier boot or build left behind. serving_desired.go stores the intent.

// stopReason says who stopped the volume. Only the user's own Stop keeps it
// stopped. It lives beside the intent record, not in it, because an older build
// refuses a record with a field it does not know.
type stopReason string

const (
	stopByUser  stopReason = "user"        // Stop: stays stopped until Start
	stopByQuit  stopReason = "quit"        // Quit, logout, restart, update: comes back
	stopByFault stopReason = "interrupted" // was running when its boot or build ended, or is wanted again
	stopAgain   stopReason = ""            // a stop that goes on: the reason that is written down
)

const servingStopLeaf = "serving-stop-reason.json"

type servingStopNote struct {
	Version  int        `json:"version"`
	Revision uint64     `json:"revision"` // the intent revision this explains
	Reason   stopReason `json:"reason"`
	Session  string     `json:"session"` // login session of the stop; "" when unknown
}

// loginSession names this boot and login; "" when it is not known.
var loginSession = nativeLoginSession

// readStopNote returns the note for a stopped record. The note is written just
// before its record, so after a crash between the two it is one revision ahead;
// it then already says what the user last asked for.
func readStopNote(scope appisolation.Scope, revision uint64) servingStopNote {
	dir, err := os.Open(scope.Root)
	if err != nil {
		return servingStopNote{}
	}
	defer dir.Close()
	f, err := privatefile.OpenAt(dir, servingStopLeaf, os.O_RDONLY, 0)
	if err != nil {
		return servingStopNote{}
	}
	defer f.Close()
	var n servingStopNote
	if privateOwnerRecord(f, 4096) != nil || json.NewDecoder(io.LimitReader(f, 4096)).Decode(&n) != nil ||
		n.Version != 1 || n.Revision != revision && n.Revision != revision+1 {
		return servingStopNote{}
	}
	return n
}

// A lost note costs the automatic return, never a stop, so it is not an error.
func writeStopNote(scope appisolation.Scope, n servingStopNote) {
	n.Version = 1
	data, err := json.Marshal(n)
	if err == nil {
		err = publishServingLeaf(scope, servingStopLeaf, data)
	}
	if err != nil {
		jmlog.Warn("could not record why the volume was stopped; it may need a manual Start", "error", err.Error())
	}
}

// writtenStopReason: why the volume was stopped.
func writtenStopReason() stopReason {
	if scope, _, err := selectedOwnerControlScope(); err == nil && servingProcessMode.Load() {
		if r, err := readServingDesiredRecord(scope, servingDesiredLeaf); err == nil {
			if n := readStopNote(scope, r.Revision); n.Reason != "" {
				return n.Reason
			}
		}
	}
	return stopByUser
}

// servingComesBack is the one rule for "start it again at the next launch".
func servingComesBack(r servingDesiredRecord, reason stopReason) bool {
	if r.Desired != "stopped" {
		return true // crash, power loss or a failed Start: the user wanted it on
	}
	if reason == "" {
		// Builds before this note wrote "stopped" for every Quit as well.
		return r.Build != version.Commit
	}
	return reason != stopByUser
}

func removeStopNote(scope appisolation.Scope) {
	dir, err := os.Open(scope.Root)
	if err == nil {
		defer dir.Close()
		err = unix.Unlinkat(int(dir.Fd()), servingStopLeaf, 0)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		jmlog.Warn("could not remove the note of a refused stop", "error", err.Error())
	}
}

// recordServingStop writes the stop intent and its reason. Quitting an app
// whose volume the user had already stopped does not turn that Stop into a
// Quit. It returns the new revision and the wish as it was, for a stop that
// macOS refuses. The caller holds globalLifecycleMu.
func recordServingStop(reason stopReason) (revision uint64, was servingWish, err error) {
	mountWaitsForApp.Store(false)
	if !servingProcessMode.Load() {
		return 0, was, nil
	}
	if _, err := settleUnreadableServing(); err != nil {
		jmlog.Warn("earlier serving record not settled", "error", err.Error())
	}
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		return 0, was, err
	}
	if r, err := readServingDesiredRecord(scope, servingDesiredLeaf); reason == stopByQuit && err == nil &&
		!servingComesBack(r, readStopNote(scope, r.Revision).Reason) {
		reason = stopByUser
	}
	revision, err = stopServingDesiredAfter(func(old servingDesiredRecord, revision uint64) {
		was = servingWish{taken: old.Revision != 0, record: old, active: servingDesiredActiveRevision}
		if old.Desired == "stopped" {
			was.note = readStopNote(scope, old.Revision)
		}
		writeStopNote(scope, servingStopNote{Revision: revision, Reason: reason, Session: loginSession()})
	})
	return revision, was, err
}

// servingEngineIdle: this process holds no part of a volume.
func servingEngineIdle() bool {
	globalMu.Lock()
	defer globalMu.Unlock()
	return globalServer == nil && globalNFSController == nil && globalMountPath == "" && globalFUSE == nil &&
		globalOwner == nil && globalDirectEngine == nil && !globalStopPending
}

// settleUnreadableServing lets a new build, or a new boot, get past a record
// that the normal read refuses (an unclean or cross-boot record of another
// build). The caller holds globalLifecycleMu.
func settleUnreadableServing() (bool, error) {
	if !servingProcessMode.Load() || !servingEngineIdle() {
		return false, nil
	}
	servingDesiredMu.Lock()
	defer servingDesiredMu.Unlock()
	if _, err := readServingDesired(); err == nil || errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err := settleServingRecordLocked(); err != nil {
		return false, err
	}
	return true, nil
}

// settleServingRecordLocked replaces a record whose volume is provably gone
// with a plain "stopped" record of this build. The proof, all under the owner's
// lifetime fence: no owner process of any build is alive (it holds the fence for
// its whole life), nothing is mounted at the volume's or the cache's path, and
// the mount journal's operation is retired, absent or from an earlier boot.
// Anything alive or unknown is an error and changes nothing. The old records
// are kept under other names. The caller holds servingDesiredMu.
func settleServingRecordLocked() error {
	scope, isolated, err := selectedOwnerControlScope()
	if err != nil {
		return err
	}
	r, err := readServingDesiredRecord(scope, servingDesiredLeaf)
	if err != nil {
		return err
	}
	l, err := acquireOwnerLifetime(scope)
	if err != nil {
		return err
	}
	defer l.close()
	owner, ownerErr := readOwnerIntentRecord(scope)
	if ownerErr != nil && !errors.Is(ownerErr, os.ErrNotExist) {
		return ownerErr
	}
	if ownerErr == nil && r.Owner != (volumeOwnerIntent{}) && r.Owner != owner {
		return errors.New("serving record and selected owner differ")
	}
	if r.Revision == ^uint64(0) {
		return errors.New("desired revision exhausted")
	}
	if err := servingResidueGone(scope, isolated, r); err != nil {
		if !errors.Is(err, errEarlierMount) && !errors.Is(err, mountbroker.ErrJournalBusy) {
			return err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		retired, _ := retireGoneNFS(ctx, r.Config.MountPoint)
		cancel()
		if !retired {
			return err
		}
		if err := servingResidueGone(scope, isolated, r); err != nil {
			return err
		}
	}
	note := servingStopNote{Revision: r.Revision + 1, Reason: stopByFault}
	if r.Desired == "stopped" {
		old := readStopNote(scope, r.Revision)
		note.Session, note.Reason = old.Session, stopByUser
		if servingComesBack(r, old.Reason) {
			note.Reason = stopByQuit
		}
	}
	if err := l.atomicRecord(fmt.Sprintf("serving-settled-%d.json", r.Revision), r); err != nil {
		return err
	}
	// The owner's name goes first: a stop between the two steps leaves a
	// record without an owner, which the next call settles again.
	if ownerErr == nil {
		if err := unix.Renameat(int(l.dir.Fd()), filepath.Base(ownerIntentPath(scope.Root)),
			int(l.dir.Fd()), "volume-owner-settled-"+owner.Instance+".json"); err != nil {
			return err
		}
		if err := l.syncPublicationDirectory(); err != nil {
			return err
		}
	}
	writeStopNote(scope, note)
	if err := publishServingDesired(scope, servingDesiredRecord{Version: 1, Build: version.Commit, Root: scope.Root,
		Revision: r.Revision + 1, Desired: "stopped", Config: r.Config, NFSPhase: "none"}); err != nil {
		return err
	}
	jmlog.Info("settled an earlier volume record", "was", r.Desired, "nfs_phase", r.NFSPhase, "other_build", r.Build != version.Commit)
	return nil
}

// closeRecordsAfterStop runs at the end of the person's own Stop. An older
// JuiceMount, which somebody may install next, reads the same records. 0.5.2
// refuses the ones of a volume that was mounted when the Mac has restarted
// since, or when the Stop came in the middle of mounting, and then it never
// starts again. It accepts a plain "stopped" that names no owner and no mount.
// A failure costs only that; the volume is off. The caller holds
// globalLifecycleMu.
func closeRecordsAfterStop() {
	if !servingProcessMode.Load() {
		return
	}
	servingDesiredMu.Lock()
	defer servingDesiredMu.Unlock()
	r, err := readServingDesired()
	if err == nil && r.Desired == "stopped" {
		err = settleServingRecordLocked()
	}
	if err == nil && r.Config.MountPoint != "" {
		var creator mountbroker.Creator
		if creator, err = newNFSMountCreator(); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			err = creator.RetireEarlierBoot(ctx, r.Config.MountPoint)
		}
	}
	if err != nil {
		jmlog.Warn("the volume is off, but an older JuiceMount may not start with its records", "error", err.Error())
	}
}

var errEarlierMount = errors.New("a mount of this session did not end cleanly; if this persists, restart the Mac")

func servingResidueGone(scope appisolation.Scope, isolated bool, r servingDesiredRecord) error {
	var journal *mountbroker.Record
	if r.Config.MountPoint != "" {
		directory := filepath.Join(scope.Root, "mount-transactions")
		if !isolated {
			var err error
			if directory, err = mountbroker.LocalJournalDirectory(); err != nil {
				return err
			}
		}
		var err error
		if journal, err = mountbroker.ReadRecordReadonly(directory, r.Config.MountPoint); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	table, err := observeOwnedNFS(ctx)
	if err != nil || table.Version != 1 || table.BootID == "" || table.Entries == nil {
		return errors.Join(errors.New("the mount table could not be read"), err)
	}
	// A pending intent without a journal row never reached the mount command:
	// the journal row is written first.
	if journal != nil && journal.State != mountbroker.Retired && journal.BootID == table.BootID {
		return errEarlierMount
	}
	under := func(path, root string) bool {
		path, root = strings.ToLower(path), strings.ToLower(root)
		return root != "" && (path == root || strings.HasPrefix(path, root+"/"))
	}
	for _, e := range table.Entries {
		if e.Path == "" || e.Source == "" || e.Type == "" {
			return errors.New("the mount table is incomplete")
		}
		// The cache filesystem is mounted below FUSEPath+".generations"
		// (health.reserveFUSEGeneration), not at FUSEPath.
		if under(e.Path, r.Config.MountPoint) || under(e.Path, r.Config.FUSEPath) || under(e.Path, r.Config.FUSEPath+".generations") ||
			journal != nil && e.Source == journal.Spec.Source || r.NFSRecord != nil && e.Source == r.NFSRecord.Spec.Source {
			return fmt.Errorf("%s is still mounted", e.Path)
		}
	}
	return nil
}

// recoverOrSettleShutdownOwner: Stop and Quit must also finish when the
// original owner ended with its boot, or was never selected. An owner that ended
// without retirement has no socket to ask, so its record is settled instead.
func recoverOrSettleShutdownOwner() (*ownerFacade, error) {
	var recoverErr error
	if !selectedOwnerEnded() {
		f, err := recoverServingShutdownOwner()
		if err == nil {
			return f, nil
		}
		recoverErr = err
	}
	servingDesiredMu.Lock()
	defer servingDesiredMu.Unlock()
	if err := settleServingRecordLocked(); err != nil {
		return nil, errors.Join(recoverErr, err)
	}
	return nil, nil
}

func selectedOwnerEnded() bool {
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		return false
	}
	l, err := acquireOwnerLifetime(scope)
	if err != nil {
		return false
	}
	defer l.close()
	i, err := readOwnerIntentRecord(scope)
	if err != nil {
		return false
	}
	_, err = readOwnerRetirementForBuild(scope, i, i.Build)
	return errors.Is(err, os.ErrNotExist)
}

// startServingEngine runs one engine Start; the caller holds globalLifecycleMu.
// Tests replace it to run the rest of the life cycle without storage.
var startServingEngine = func(_ string, engine func() string) string { return engine() }

func takeCString(p *C.char) string {
	defer C.free(unsafe.Pointer(p))
	return C.GoString(p)
}

const automaticStartSuperseded = "automatic_start_superseded"

// startServingAutomatically is the app's own Start at launch. It waits for the
// service's start-up recovery, so the two never compete for one mount.
func startServingAutomatically(raw string, engine func() string) string {
	if done := servingRecoveryDone.Load(); done != nil {
		select {
		case <-*done:
		case <-time.After(90 * time.Second):
		}
	}
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	if addr := runningServerAddress(raw); addr != "" {
		bringBackEjected()
		return addr // recovery already brought this volume back
	}
	globalMu.Lock()
	server := globalServer
	globalMu.Unlock()
	if server != nil && !stopUnderWay() {
		bringBackEjected()
		return automaticStartSuperseded
	}
	if !automaticStartEligible() {
		return automaticStartSuperseded
	}
	status := settleThenStart(raw, engine)
	if strings.HasPrefix(status, "error:") {
		startFailed(status)
		select {
		case appStartFailed <- struct{}{}:
		default:
		}
	}
	return status
}

// settleThenStart is every fresh Start. The caller holds globalLifecycleMu.
func settleThenStart(raw string, engine func() string) string {
	if !finishStopForStart() {
		return stopNotFinished
	}
	if _, err := settleUnreadableServing(); err != nil {
		return "error: the volume's earlier session is not over: " + err.Error()
	}
	return startServingEngine(raw, engine)
}

// runningServerAddress is the server's address when it already serves exactly
// this configuration, else "". The caller holds globalLifecycleMu.
func runningServerAddress(raw string) string {
	globalMu.Lock()
	server, stopping := globalServer, globalStopPending
	globalMu.Unlock()
	if server == nil || stopping || !servingRunsConfig(raw) {
		return ""
	}
	return server.Addr()
}

func servingRunsConfig(raw string) bool {
	var cfg ServerConfig
	if json.Unmarshal([]byte(raw), &cfg) != nil {
		return false
	}
	level, err := engineLevel(cfg)
	if err != nil {
		return false
	}
	// Compare as Start saves it: the intent names the level direct.
	cfg, _, _ = resolveStartEngineConfigs(canonicalServerConfig(cfg), level)
	servingDesiredMu.Lock()
	defer servingDesiredMu.Unlock()
	r, err := readServingDesired()
	return err == nil && r.Desired == "running" && r.Config == persistableServerConfig(cfg)
}

func automaticStartEligible() bool {
	scope, _, err := selectedOwnerControlScope()
	if err != nil {
		return errors.Is(err, os.ErrNotExist)
	}
	// Without servingDesiredMu: settling holds it while it reads the mount
	// table, and the app allows this question 250 ms. Both files are replaced
	// atomically, and the Start that follows decides again under the lock.
	r, err := readServingDesiredRecord(scope, servingDesiredLeaf)
	if err != nil {
		return errors.Is(err, os.ErrNotExist) // never started before
	}
	return servingComesBack(r, readStopNote(scope, r.Revision).Reason)
}

// Closed when the service's start-up recovery has ended, or its first Start has
// failed.
var servingRecoveryDone atomic.Pointer[chan struct{}]

func firstRecoveryOver() {
	if done := servingRecoveryDone.Swap(nil); done != nil {
		close(*done)
	}
}

// resumesAtServiceStart: the service returns a stopped volume without the app
// only in a new login session, or right after it settled an interrupted one.
// A service restart inside the session must not undo a Quit.
func resumesAtServiceStart(r servingDesiredRecord) bool {
	scope, _, err := selectedOwnerControlScope()
	if err != nil || r.Desired != "stopped" {
		return false
	}
	n, now := readStopNote(scope, r.Revision), loginSession()
	return n.Reason == stopByFault || n.Reason == stopByQuit && n.Session != "" && now != "" && n.Session != now
}

// resumeStoppedServing returns recoveryStartFailed when the Start failed.
func resumeStoppedServing(ctx context.Context, revision uint64) string {
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	r, err := readServingDesired()
	if ctx.Err() != nil || err != nil || r.Revision != revision || r.Desired != "stopped" {
		return ""
	}
	return startRecordedServing(r)
}

// startRecordedServing is the Start behind the button, with the recorded
// settings, for nobody. The caller holds globalLifecycleMu.
func startRecordedServing(r servingDesiredRecord) string {
	data, err := json.Marshal(hydrateServingConfig(r.Config))
	if err != nil {
		return startFailed(err.Error())
	}
	if !finishStopForStart() {
		return startFailed(stopNotFinished)
	}
	setRecoveryStatus("resuming")
	servingResuming = true
	defer func() { servingResuming = false }()
	status := startServingEngine(string(data), func() string {
		input := C.CString(string(data))
		defer C.free(unsafe.Pointer(input))
		return takeCString(nfsServerStartSerialized(input, nil))
	})
	if strings.HasPrefix(status, "error:") {
		return startFailed(status)
	}
	setRecoveryStatus("resumed")
	clearSettleReason()
	return ""
}

// settlePendingAdmission handles "running, mount admission pending": the
// service ended while it was mounting. Start afresh once that mount is gone.
func settlePendingAdmission(revision uint64) bool {
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()
	if !servingEngineIdle() {
		return false
	}
	servingDesiredMu.Lock()
	defer servingDesiredMu.Unlock()
	r, err := readServingDesired()
	return err == nil && r.Revision == revision && settleServingRecordLocked() == nil
}

// NFSServerQuit is the hard stop for Quit, logout, restart and update: the
// same teardown as Shutdown, but the volume comes back at the next launch.
//
//export NFSServerQuit
func NFSServerQuit(allowPending C.int) C.int {
	if serviceClientBuild {
		return forwardServiceInt("quit", nil, []int{int(allowPending)})
	}
	return shutdownServerFor(stopByQuit, allowPending != 0)
}
