package mountbroker

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

// DescriptorRetirementCustody is deliberately a live, nonserializable original
// descriptor. A journal row alone can never authorize a detach.
type DescriptorRetirementCustody interface {
	FSID() [2]int32
	// DetachDead forces the unmount. The Mac drops the writes that it still
	// holds for the mount, so it is only for a server that can never answer.
	DetachDead() error
	Close() error
}

type ArmedDescriptorRetirement struct {
	mu                                                 sync.Mutex
	creator                                            Creator
	expected                                           Record
	custody                                            DescriptorRetirementCustody
	detachAttempted, detached, retired, closeAttempted bool
}

func exactMounted(snapshot mounttable.Snapshot, expected Record, fsid [2]int32) bool {
	if !validSnapshot(snapshot) || snapshot.BootID != expected.BootID ||
		expected.Mount == nil || expected.Mount.FSID != fsid {
		return false
	}
	var matches int
	for _, row := range snapshot.Entries {
		if row.Path == expected.Spec.MountPath && row.Source == expected.Spec.Source &&
			row.Type == "nfs" && row.FSID == fsid && row == *expected.Mount {
			matches++
			continue
		}
		if entriesAt(mounttable.Snapshot{Version: 1, BootID: snapshot.BootID,
			Entries: []mounttable.MountEntry{row}}, expected.Spec.MountPath) != nil ||
			row.Source == expected.Spec.Source || row.FSID == fsid {
			return false
		}
	}
	return matches == 1
}

func exactAbsent(snapshot mounttable.Snapshot, expected Record, fsid [2]int32) bool {
	return validSnapshot(snapshot) && snapshot.BootID == expected.BootID &&
		entriesAt(snapshot, expected.Spec.MountPath) == nil &&
		!sourceOrFSIDPresent(snapshot, expected.Spec.Source, fsid)
}

func exactObservedRecord(current *Record, expected Record) bool {
	return current != nil && current.Version == expected.Version &&
		current.OperationID == expected.OperationID && current.BootID == expected.BootID &&
		current.Spec == expected.Spec && current.State == Observed &&
		current.Mount != nil && expected.Mount != nil && *current.Mount == *expected.Mount
}

// ArmDescriptorRetirement binds the original descriptor to an already
// durably Observed operation. It cannot be reconstructed from disk after loss.
func (c Creator) ArmDescriptorRetirement(ctx context.Context, expected Record,
	custody DescriptorRetirementCustody) (*ArmedDescriptorRetirement, error) {
	if ctx == nil || c.Observe == nil || custody == nil || expected.State != Observed ||
		!validExpectedRetirement(expected) || expected.Mount == nil ||
		custody.FSID() == [2]int32{} || custody.FSID() != expected.Mount.FSID {
		return nil, errors.New("invalid original NFS descriptor retirement authority")
	}
	mount := *expected.Mount
	expected.Mount = &mount
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	journal, err := openJournal(c.Directory, expected.Spec.MountPath)
	if err != nil {
		return nil, err
	}
	defer journal.close()
	current, err := journal.read()
	if err != nil || !exactObservedRecord(current, expected) {
		return nil, errors.New("armed retirement journal identity differs")
	}
	snapshot, err := c.Observe(ctx)
	if err != nil || !exactMounted(snapshot, expected, custody.FSID()) {
		return nil, errors.New("armed retirement mount observation incomplete or different")
	}
	return &ArmedDescriptorRetirement{creator: c, expected: expected, custody: custody}, nil
}

// Cleanup runs in the custodian after it has lost its service. The unmount after
// a crash belongs to the eject helper, for the next service or by its own sweep.
// The custodian does it only when the mount is still there long after the
// service has provably died (Creator.ServiceDead, HelperGrace): the helper is
// then not there or does not answer. It forces the unmount, because an ordinary
// one first sends the held writes to the dead server and hangs in the kernel.
// Forcing loses nothing that could still arrive: every service makes a new
// export generation, and a later one refuses each request of this mount.
//
// It holds no lock and no file of the journal while it waits or unmounts: the
// next service needs them.
//
// It never retries Detach after a successful original invocation. On post-detach
// uncertainty the same retained object alone may reconcile.
func (a *ArmedDescriptorRetirement) Cleanup(ctx context.Context) error {
	if a == nil || ctx == nil {
		return errors.New("missing armed descriptor cleanup")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closeAttempted {
		return errors.New("original descriptor close already attempted")
	}
	if a.detachAttempted && !a.detached {
		return errors.New("original descriptor detach outcome unknown; no retry")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !a.detached {
		snapshot, over, err := a.waitForOthers(ctx)
		if err != nil {
			return err
		}
		if !over {
			if !exactMounted(snapshot, a.expected, a.custody.FSID()) {
				return errors.New("armed retirement pre-detach mount identity changed")
			}
			a.detachAttempted = true
			if err := a.custody.DetachDead(); err != nil {
				return err
			}
		}
		a.detached = true
	}
	if err := a.recordRetired(ctx); err != nil {
		return err
	}
	a.closeAttempted = true
	if err := a.custody.Close(); err != nil {
		return fmt.Errorf("NFS operation retired but original descriptor close failed: %w", err)
	}
	return nil
}

// helperPoll is the pause between two looks while the helper has its turn.
const helperPoll = time.Second

// waitForOthers gives the eject helper and the next service HelperGrace to end
// the mount, counted from the proof that the service is dead. over: the mount is
// gone. The record must be ours, or closed.
func (a *ArmedDescriptorRetirement) waitForOthers(ctx context.Context) (mounttable.Snapshot, bool, error) {
	if a.creator.ServiceDead == nil {
		return mounttable.Snapshot{}, false, errors.New("armed retirement cannot prove that the service is dead")
	}
	for deadline := time.Now().Add(a.creator.HelperGrace); ; {
		if !a.creator.ServiceDead() {
			deadline = time.Now().Add(max(a.creator.HelperGrace, helperPoll))
		}
		snapshot, err := a.creator.Observe(ctx)
		if err == nil && mountOver(snapshot, a.expected, a.custody.FSID()) {
			return snapshot, true, nil
		}
		if time.Until(deadline) <= 0 {
			if err != nil {
				return snapshot, false, errors.New("armed retirement mount observation unavailable")
			}
			current, err := readUnlocked(a.creator.Directory, a.expected.Spec.MountPath)
			if err != nil {
				return snapshot, false, err
			}
			if !exactObservedRecord(current, a.expected) {
				return snapshot, false, errors.New("armed retirement journal successor or divergence")
			}
			return snapshot, false, nil
		}
		select {
		case <-ctx.Done():
			return snapshot, false, ctx.Err()
		case <-time.After(min(helperPoll, time.Until(deadline))):
		}
	}
}

// mountOver: this mount is gone. A later mount can already be at its path.
func mountOver(snapshot mounttable.Snapshot, expected Record, fsid [2]int32) bool {
	return validSnapshot(snapshot) && snapshot.BootID == expected.BootID &&
		!sourceOrFSIDPresent(snapshot, expected.Spec.Source, fsid)
}

// recordRetired closes the record of a mount that is over. Somebody else may
// have done that, or gone on with a new operation. A journal in use belongs to
// the next service, which closes the record itself.
func (a *ArmedDescriptorRetirement) recordRetired(ctx context.Context) error {
	journal, err := openJournal(a.creator.Directory, a.expected.Spec.MountPath)
	if errors.Is(err, ErrJournalBusy) {
		return nil
	}
	if err != nil {
		return err
	}
	defer journal.close()
	if a.creator.syncFile != nil {
		journal.syncFile = a.creator.syncFile
	}
	if a.creator.syncDir != nil {
		journal.syncDir = a.creator.syncDir
	}
	current, err := journal.read()
	if err != nil {
		return err
	}
	if current == nil || current.OperationID != a.expected.OperationID {
		return nil
	}
	ours := *current
	ours.State = Observed
	if !exactObservedRecord(&ours, a.expected) {
		return errors.New("armed retirement journal divergence")
	}
	snapshot, err := a.creator.Observe(ctx)
	if err != nil || !mountOver(snapshot, a.expected, a.custody.FSID()) {
		return errors.New("armed retirement post-detach absence unavailable")
	}
	// Also when it is Retired already: a prior rename may have succeeded before
	// its directory sync failed, and this write makes it durable.
	retired := *current
	retired.State = Retired
	if err := journal.write(retired); err != nil {
		return fmt.Errorf("persist armed NFS retirement: %w", err)
	}
	a.retired = true
	return nil
}

// validRecordMount checks a reported mount's shape. It never grants detach
// authority: the live controller's retained descriptor must establish that.
func validRecordMount(spec Spec, mount *mounttable.MountEntry) bool {
	return mount != nil && mount.Path == spec.MountPath && mount.Source == spec.Source &&
		mount.Type == "nfs" && mount.FSID != [2]int32{}
}

func recordFSID(record Record) [2]int32 {
	if record.Mount == nil {
		return [2]int32{}
	}
	return record.Mount.FSID
}

func sourceOrFSIDPresent(snapshot mounttable.Snapshot, source string, fsid [2]int32) bool {
	for _, entry := range snapshot.Entries {
		if entry.Source == source || fsid != [2]int32{} && entry.FSID == fsid {
			return true
		}
	}
	return false
}

func canonicalOperationID(id string) bool {
	operation, err := hex.DecodeString(id)
	return err == nil && len(operation) == 16 && hex.EncodeToString(operation) == id
}

func validExpectedRetirement(expected Record) bool {
	return expected.Version == 1 && canonicalOperationID(expected.OperationID) && expected.BootID != "" &&
		expected.Spec.validate() == nil &&
		(expected.State == InFlight || expected.State == Observed || expected.State == Retired) &&
		(expected.Mount == nil || validRecordMount(expected.Spec, expected.Mount))
}

// Retire conditionally settles only the exact recorded operation. settle is
// the trusted live controller's bounded proof that its original mount command
// and descriptor helper have joined, or that admission definitely never
// happened. Neither a journal row nor mount-table absence supplies that proof.
// The callback runs while the per-path journal flock is held, before the
// broker's independent fresh same-boot absence observation.
func (c Creator) Retire(ctx context.Context, expected Record, settle func() error) error {
	// A Record value still aliases its Mount pointer. Freeze the caller's
	// claimed identity before settle can mutate its own copy.
	if expected.Mount != nil {
		mount := *expected.Mount
		expected.Mount = &mount
	}
	if ctx == nil || c.Observe == nil || settle == nil || !validExpectedRetirement(expected) {
		return errors.New("missing or invalid retirement authority")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	journal, err := openJournal(c.Directory, expected.Spec.MountPath)
	if err != nil {
		return err
	}
	defer journal.close()
	if c.syncFile != nil {
		journal.syncFile = c.syncFile
	}
	if c.syncDir != nil {
		journal.syncDir = c.syncDir
	}
	current, err := journal.read()
	if err != nil {
		return fmt.Errorf("read mount operation for retirement: %w", err)
	}
	if current == nil || current.OperationID != expected.OperationID ||
		current.BootID != expected.BootID || current.Spec != expected.Spec ||
		current.Version != expected.Version ||
		(current.Mount != nil && (expected.Mount == nil || *current.Mount != *expected.Mount)) {
		return errors.New("retirement operation or mounted identity does not match current journal")
	}
	// A persisted InFlight row may have no Mount even if the original live
	// controller admitted the descriptor and enriched expected.Mount. The
	// callback, not the caller's serialized field, binds that identity.
	if err := settle(); err != nil {
		return fmt.Errorf("live NFS custody has not settled: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	snapshot, err := c.Observe(ctx)
	if err != nil || !validSnapshot(snapshot) || snapshot.BootID != current.BootID {
		return fmt.Errorf("retirement snapshot unavailable or boot changed: %w", observationError(err))
	}
	if entriesAt(snapshot, current.Spec.MountPath) != nil ||
		sourceOrFSIDPresent(snapshot, current.Spec.Source, recordFSID(expected)) {
		return errors.New("retired NFS path, descendant, source or FSID remains mounted")
	}
	retired := *current
	retired.State = Retired
	if expected.Mount != nil {
		mount := *expected.Mount
		retired.Mount = &mount
	}
	if err := journal.write(retired); err != nil {
		return fmt.Errorf("persist NFS retirement: %w", err)
	}
	return nil
}

// RetireGone settles an operation whose mount was seen once and is provably gone,
// without its original owner or the helper: both can be lost in a crash. An
// Observed row means that its mount command has done its work, so the mount can
// not appear later. The proof, all under the journal's lock: no mount command of
// this user runs, and two complete lists of mounts, pause apart, have neither the
// path, the source nor the fsid. An InFlight row never gets here: its mount may
// still appear, and only the end of this boot rules that out.
func (c Creator) RetireGone(ctx context.Context, expected Record, pause time.Duration, noMountCommand func() error) error {
	if expected.State != Observed || expected.Mount == nil || noMountCommand == nil {
		return errors.New("only a mount that was seen can be known to be gone")
	}
	return c.Retire(ctx, expected, func() error {
		if err := noMountCommand(); err != nil {
			return err
		}
		snapshot, err := c.Observe(ctx)
		if err != nil || !exactAbsent(snapshot, expected, recordFSID(expected)) {
			return errors.Join(errors.New("the mount is still there or cannot be checked"), err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
			return nil // Retire takes the second list
		}
	})
}

// HelperOpID is the privileged unmount helper's op id for one NFS journal
// operation (H-3 L4). It is derived, never stored separately: the journal
// row is the persistence a restarted service uses to reclaim its receipt.
func HelperOpID(r Record) string {
	if !canonicalOperationID(r.OperationID) {
		return ""
	}
	return "nfs-" + r.OperationID
}

// HelperRetiredState is the helper's terminal success state.
const HelperRetiredState = "RETIRED"

// HelperRetirement is the privileged unmount helper's report that it retired
// one receipt. The helper registered that receipt with the operation's own
// fsid, export token and kernel strings, and re-proved them against a fresh
// mount table before each unmount syscall. So a RETIRED outcome for the op
// derived from this exact record stands in for the descriptor detach, the
// one proof a lost or TCC-denied custodian cannot give.
type HelperRetirement struct {
	OpID  string
	State string
}

func (p HelperRetirement) proves(expected Record) error {
	op := HelperOpID(expected)
	if op == "" || p.OpID != op {
		return errors.New("helper retirement is for a different operation")
	}
	if p.State != HelperRetiredState {
		return fmt.Errorf("helper retirement not final: %q", p.State)
	}
	if expected.Mount == nil || expected.Mount.FSID == [2]int32{} {
		return errors.New("helper retirement needs the observed mount identity")
	}
	return nil
}

// RetireWithHelperProof settles an operation whose kernel mount the helper
// retired. It accepts only a RETIRED outcome for this exact record's op and
// still runs Retire's own checks: journal identity under the flock, settle,
// then a fresh same-boot snapshot with the path, source and fsid all absent.
// settle is the live controller's join proof; a restarted service that holds
// no custody of the dead owner's children passes a no-op.
func (c Creator) RetireWithHelperProof(ctx context.Context, expected Record, proof HelperRetirement, settle func() error) error {
	if err := proof.proves(expected); err != nil {
		return err
	}
	return c.Retire(ctx, expected, settle)
}
