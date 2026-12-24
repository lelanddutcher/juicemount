package nfs

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/deviceid"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/metadata"
	"golang.org/x/sys/unix"
)

// HOW THE DRAINER PUBLISHES WITHOUT DESTROYING ANYTHING IT DID NOT CREATE (H-8).
//
// The drainer used to open the final pathname with os.Create and remove that
// pathname on every failure or cancel. A removal could delete a replacement
// written by another Mac, the farm or a later save.
//
// The drain now splits on whether the destination exists:
//
//   - EXISTS (a save of an existing file): open it in place with O_TRUNC, exactly
//     as before. The backend inode is kept, so NFS handles, pooled descriptors,
//     the SSD cache and ClipLogger's inode-primary identity stay valid.
//   - ABSENT (a new name): copy into a hidden stage created with O_EXCL, then
//     install it with one no-replace rename. If the name appears first, the
//     bytes become a conflict copy beside it; nothing is overwritten.
//   - REPLACE (F1: an atomic save renamed a spool-only temp over an existing
//     file, or a program emptied the file and wrote it again, save_in_place.go;
//     base "replace"): copy into a stage, then install it with one
//     REPLACING rename, but only while the destination is still the exact
//     file the save replaced (inode, mtime ns, length). Other Macs see the old
//     file until the new one takes the name; never a missing name. If the
//     destination changed, the bytes become a conflict copy. The inode
//     changes, as it already did on every atomic save (the temp's), so the
//     c28f1f0 objection to replace-by-rename (in-place edits) does not apply.
//     After a save in place the new file takes over what the old one had, or
//     the bytes go into the old one.
//
// In both cases the claim recheck and the step that touches the public name
// (the in-place open or the rename) run inside the namespace lease, so a REMOVE
// cannot slip between "row still ours" and "name written". Failure and cancel
// cleanup never remove the destination; they remove only a stage, and only if
// an Lstat proves it is still the inode this drain created.

// drainStage is a file this drain created on the backend.
type drainStage struct {
	path string
	dev  uint64
	ino  uint64
	f    drainWriteFile
	d    *Drainer
	rt   drainRoute
	// replace is set when the stage must take the name from an existing
	// file (base "replace"): the identity that file must still have.
	replace *replaceExpect
	waits   int // before another last look (waitToLookAgain)
	// mtime is the date that the finished stage has, zero when it was not set.
	mtime time.Time
}

// replaceExpect is the destination identity a replacing install requires.
type replaceExpect struct {
	ino     uint64
	mtimeNs int64
	size    int64
	ctimeNs int64 // 0: not known; negative: not after it (knownBase)
}

func expectOf(base metadata.SpoolBase) *replaceExpect {
	return &replaceExpect{ino: base.Ino, mtimeNs: base.MtimeNs, size: base.Len, ctimeNs: base.CtimeNs}
}

func (r *replaceExpect) matches(st *unix.Stat_t) bool {
	if r.ctimeNs < 0 {
		return st.Mode&unix.S_IFMT == unix.S_IFREG && uint64(st.Ino) == r.ino && //nolint:unconvert // int types differ on Darwin
			st.Size == r.size && sinceHeard(st, r.mtimeNs, -r.ctimeNs)
	}
	return st.Mode&unix.S_IFMT == unix.S_IFREG && uint64(st.Ino) == r.ino &&
		st.Mtim.Nano() == r.mtimeNs && st.Size == r.size && (r.ctimeNs == 0 || st.Ctim.Nano() == r.ctimeNs)
}

var drainStageSeq struct {
	sync.Mutex
	n uint64
}

// drainStagePrefix is the drainer's stage name prefix: the stream partial
// prefix, which the mirror, farm and readdir filters hide, behind "._".
//
// The "._" is for macOS. Its vn_rename (xnu bsd/vfs/kpi_vfs.c) treats "._name"
// as a part of "name" on a mount without native extended attributes: renaming a
// stage over clip.mov deleted ._clip.mov on the volume, because the stage has
// no "._" file of its own. That lost the Finder data of the file just uploaded.
// The kernel leaves a rename alone when the source name starts with "._".
const drainStagePrefix = metadata.StreamPartialSidecar + streamTempPrefix + "drain-"

// drainStageName matches exactly the names drainStagePath produces:
// prefix + spool instance ID (16 hex) + "-" + rowID + "-" + creation UnixNano
// (hex) + "-" + sequence + "-" + base. Older versions wrote no "._".
var drainStageName = regexp.MustCompile(`^(?:\._)?` + regexp.QuoteMeta(streamTempPrefix+"drain-") + `([0-9a-f]{16})-([0-9]+)-([0-9a-f]+)-([0-9]+)-`)

// The spool instance ID makes stage names unique across Macs that share a
// volume: row IDs are per-spool AUTOINCREMENT and collide between machines.
// It is persisted in the spool root so the boot sweep recognises the stages
// of THIS spool across restarts and nothing else.
//
// The spool root is copied verbatim by Migration Assistant, a Time Machine
// restore onto another Mac, or a cloned disk. Two Macs would then share one
// ID, and either Mac's boot sweep could delete the other's in-flight stages
// on the shared volume. So the ID is stored with the internal/deviceid digest
// of the Mac that created it (drainInstanceDeviceFile):
//   - digest matches: keep the ID;
//   - no digest stored (upgrade from a build without the binding): bind this
//     Mac's digest once and keep the ID;
//   - digest differs (clone): first hold every row already in the spool
//     (metadata.SpoolCloneHoldReason): they are the other Mac's pending
//     writes, and draining the copy would upload stale bytes over that Mac's
//     later edits. Only then mint a NEW ID, so this Mac's sweep never matches
//     a stage the other Mac created. Held rows wait for an explicit user
//     decision (ResolveCopiedSpoolRows); rows written here afterwards drain
//     normally;
//   - no fingerprint available (non-darwin, or IOKit refused): unbound and
//     unverified, as before. Nothing is held or rotated.
const (
	drainInstanceFile       = ".drain-instance-id"
	drainInstanceDeviceFile = ".drain-instance-device"
)

var drainInstanceRe = regexp.MustCompile(`^[0-9a-f]{16}$`)

// loadDrainInstanceID is loadDrainInstance with no clone hook.
func loadDrainInstanceID(spoolRoot string) (id string, persisted bool) {
	id, persisted, _ = loadDrainInstance(spoolRoot, nil)
	return id, persisted
}

// loadDrainInstance returns the persisted spool instance ID, creating it on
// first use or after a device mismatch. persisted=false means the ID (or its
// device binding) could not be stored: stages still get a unique random ID,
// but the sweep must not delete anything.
//
// On a mismatch onClone runs BEFORE the new ID is persisted. If it fails, the
// copied ID is left on disk (so the next start retries the hold) and the
// error is returned: the caller must not drain.
func loadDrainInstance(spoolRoot string, onClone func() error) (id string, persisted bool, err error) {
	if spoolRoot == "" {
		return newDrainInstanceID(), false, nil
	}
	p := filepath.Join(spoolRoot, drainInstanceFile)
	devPath := filepath.Join(spoolRoot, drainInstanceDeviceFile)
	device, devErr := deviceid.Fingerprint()
	if b, err := os.ReadFile(p); err == nil {
		if v := strings.TrimSpace(string(b)); drainInstanceRe.MatchString(v) {
			if devErr != nil {
				return v, true, nil // cannot verify: keep, as before the binding
			}
			bound := ""
			if db, err := os.ReadFile(devPath); err == nil {
				bound = strings.TrimSpace(string(db))
			}
			switch bound {
			case device:
				return v, true, nil
			case "":
				return v, writeDrainInstanceFile(devPath, device) == nil, nil
			}
			jmlog.Warn("drain: spool was created on another Mac (migrated or cloned); holding its rows and minting a new instance ID",
				"previous", v)
			if onClone != nil {
				if err := onClone(); err != nil {
					return newDrainInstanceID(), false, fmt.Errorf("spool copied from another Mac: hold its rows: %w", err)
				}
			}
		}
	}
	id = newDrainInstanceID()
	// The ID first, then its binding: a crash in between leaves a new ID
	// with a stale binding, which rotates again (the hold is idempotent),
	// never the copied ID with this Mac's binding.
	if writeDrainInstanceFile(p, id) != nil {
		return id, false, nil
	}
	if devErr == nil && writeDrainInstanceFile(devPath, device) != nil {
		return id, false, nil
	}
	return id, true, nil
}

// bindSpoolInstance loads (and if needed rotates) the spool instance ID at
// construction, before boot recovery can reset copied rows to ready. A clone
// whose rows cannot be held fails construction: no drainer, nothing drains.
func (d *Drainer) bindSpoolInstance() error {
	var err error
	d.instanceOnce.Do(func() {
		root := ""
		if d.spool != nil {
			root = d.spool.root
		}
		hold := func() error {
			if d.spool == nil || d.spool.Meta() == nil {
				return nil
			}
			n, err := d.spool.Meta().HoldRowsCopiedFromOtherMac()
			if err == nil && n > 0 {
				jmlog.Warn("drain: holding spool rows copied from another Mac until the user uploads or discards them", "rows", n)
			}
			return err
		}
		d.instance, d.instancePersisted, err = loadDrainInstance(root, hold)
	})
	return err
}

// CopiedSpoolRows returns the rows held because this spool was copied from
// another Mac. They still count as pending (PendingStats, /spool).
func (d *Drainer) CopiedSpoolRows() ([]*metadata.SpoolRow, error) {
	if d == nil || d.spool == nil {
		return nil, nil
	}
	return d.spool.Meta().ListCloneHeld()
}

// ResolveCopiedSpoolRows applies the user's decision for rows copied from
// another Mac. upload=true releases them to drain under this Mac's identity
// (each still meets the normal no-clobber checks). upload=false deletes the
// rows and their local spool files; rows under a completion hold are kept.
func (d *Drainer) ResolveCopiedSpoolRows(upload bool) (int, error) {
	if d == nil || d.spool == nil {
		return 0, nil
	}
	if upload {
		n, err := d.spool.Meta().ReleaseCloneHeld()
		if err != nil {
			return 0, err
		}
		if n > 0 {
			d.wakeNonBlocking()
		}
		return int(n), nil
	}
	rows, err := d.spool.Meta().DeleteCloneHeld()
	if err != nil {
		return 0, err
	}
	for _, r := range rows {
		if r.SpoolFile != "" {
			if err := os.Remove(r.SpoolFile); err != nil && !os.IsNotExist(err) {
				jmlog.Warn("drain: discard copied spool file", "path", r.NFSPath, "error", err.Error())
			}
		}
		switch r.DrainState {
		case metadata.DrainWriting, metadata.DrainReady, metadata.DrainDraining:
			d.spool.releaseCapacity(r.Size) // failed rows were released already
		}
	}
	jmlog.Warn("drain: discarded spool rows copied from another Mac", "rows", len(rows))
	return len(rows), nil
}

// writeDrainInstanceFile replaces path with value through a synced temp file.
func writeDrainInstanceFile(path, value string) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(value+"\n"), 0o600); err != nil {
		return err
	}
	if f, err := os.Open(tmp); err == nil {
		_ = f.Sync()
		f.Close()
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func newDrainInstanceID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		binaryNow := uint64(time.Now().UnixNano())
		for i := range b {
			b[i] = byte(binaryNow >> (8 * i))
		}
	}
	return hex.EncodeToString(b[:])
}

// instanceID returns this drainer's spool instance ID, loading it once.
func (d *Drainer) instanceID() (string, bool) {
	_ = d.bindSpoolInstance() // normally already done by NewDrainer
	return d.instance, d.instancePersisted
}

// drainStagePath returns a unique hidden sibling for dest. The user name is
// truncated so the stage never exceeds the 255-byte component limit.
func drainStagePath(dest, instance string, rowID int64) (string, error) {
	base := filepath.Base(dest)
	if dest == "" || base == "." || base == string(filepath.Separator) {
		return "", fmt.Errorf("drain stage path: %q has no filename component", dest)
	}
	drainStageSeq.Lock()
	drainStageSeq.n++
	seq := drainStageSeq.n
	drainStageSeq.Unlock()
	if !drainInstanceRe.MatchString(instance) {
		return "", fmt.Errorf("drain stage path: invalid instance ID %q", instance)
	}
	prefix := fmt.Sprintf("%s%s-%d-%x-%d-", drainStagePrefix, instance, rowID, time.Now().UnixNano(), seq)
	room := 255 - len(prefix)
	if room < 0 {
		room = 0
	}
	if len(base) > room {
		base = base[:room]
		for len(base) > 0 && !utf8.ValidString(base) {
			base = base[:len(base)-1]
		}
	}
	return filepath.Join(filepath.Dir(dest), prefix+base), nil
}

// createDrainStage creates a new stage file. O_EXCL guarantees the drain never
// opens a file that already existed.
func createDrainStage(dest, instance string, rowID int64) (*drainStage, error) {
	return (*Drainer)(nil).createDrainStageRoute(drainRoute{}, dest, instance, rowID)
}

func (d *Drainer) createDrainStageRoute(rt drainRoute, dest, instance string, rowID int64) (*drainStage, error) {
	path, err := drainStagePath(dest, instance, rowID)
	if err != nil {
		return nil, err
	}
	f, attr, err := d.nsCreateExclusive(rt, path, 0o666)
	if err != nil {
		d.stageMayStay(path, err)
		return nil, err
	}
	return &drainStage{path: path, f: f, d: d, rt: rt, dev: attr.Dev, ino: attr.Ino}, nil
}

// discard removes the stage only if the pathname still names the inode this
// drain created. It never touches the destination pathname.
func (s *drainStage) discard() {
	if s == nil || s.path == "" {
		return
	}
	fi, err := s.d.nsStat(s.rt, s.path, false)
	if err != nil {
		s.d.stageMayStay(s.path, err)
		return
	}
	sys, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || s.ino == 0 {
		return
	}
	devMatch := uint64(sys.Dev) == s.dev || s.dev == 0 || sys.Dev == 0 //nolint:unconvert // int32 on Darwin
	if !devMatch || uint64(sys.Ino) != s.ino {
		return
	}
	s.d.stageMayStay(s.path, s.d.nsUnlink(s.rt, s.path))
}

// drainTarget is where a drain writes: the destination in place, or a stage.
type drainTarget struct {
	f     drainWriteFile
	path  string      // the pathname the bytes are written through
	keep  int64       // f holds this row's bytes [0,keep) already (drain_resume.go)
	stage *drainStage // nil when writing the existing destination in place
	// conflict: the destination holds a file this row must not replace
	// (H-8B base mismatch). The stage is published beside it as a conflict
	// copy instead of at the destination.
	conflict string
	// direct: the name is free and the file small; drainDirect publishes it
	// whole (no f, path or stage).
	direct bool
	// adoptIno: the name already holds this row's own complete file with
	// this inode (an earlier direct publish whose reply was lost, or that
	// committed after the drainer stopped waiting). The row completes without
	// writing.
	adoptIno, adoptDev uint64
}

// abandon releases a failed or canceled drain. It removes only a stage. A
// partially rewritten in-place destination is left for the retry to rewrite:
// removing it could delete a replacement that took the name meanwhile.
func (t *drainTarget) abandon() {
	if t != nil && t.stage != nil {
		t.stage.discard()
	}
}

// Test seams. Production uses the platform no-replace rename.
var (
	drainRenameNoReplace = renameStreamNoReplace
	// drainRenameReplace is the replacing install of a "replace" row.
	drainRenameReplace = os.Rename
	// drainPreReplaceHook runs inside the install lease, after the claim
	// recheck and before the destination identity check. Test-only.
	drainPreReplaceHook func(dest string)
	drainConflictHost   = defaultConflictHost
	drainConflictNow    = time.Now
	drainGeteuid        = os.Geteuid
	// drainOwnReadOnlyHook runs between the chmod and the reopen. Test-only.
	drainOwnReadOnlyHook func(dest string)
	// drainPreInstallHook runs inside the install lease, before the claim
	// recheck. Test-only; nil in production.
	drainPreInstallHook func(*metadata.SpoolRow)
	// drainPreOpenHook runs inside the open lease, before the claim recheck.
	// Test-only; nil in production.
	drainPreOpenHook func(*metadata.SpoolRow)
	// drainCheckedHook runs after the base decision allowed an in-place
	// rewrite and before the destination is opened. Test-only.
	drainCheckedHook func(dest string)
)

func defaultConflictHost() string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return "unknown-host"
	}
	h = strings.TrimSuffix(h, ".local")
	return strings.NewReplacer("/", "-", ":", "-").Replace(h)
}

// conflictCopyPath returns "<name> (conflict <host> <date>)<ext>" beside dest.
// n > 1 adds a counter for the rare same-second collision.
func conflictCopyPath(dest, host string, now time.Time, n int) string {
	dir, base := filepath.Split(dest)
	ext := filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	if strings.HasPrefix(base, ".") && stem == "" {
		stem, ext = base, ""
	}
	stamp := now.Format("2006-01-02 150405")
	tag := fmt.Sprintf(" (conflict %s %s)", host, stamp)
	if n > 1 {
		tag = fmt.Sprintf(" (conflict %s %s %d)", host, stamp, n)
	}
	return filepath.Join(dir, fitConflictName(stem, tag+ext))
}

// maxNameBytes is the longest file or folder name JuiceFS and macOS accept.
const maxNameBytes = 255

// fitConflictName returns stem+suffix, shortening stem (at a UTF-8 rune
// boundary) so the whole name fits in maxNameBytes. The suffix (the conflict
// tag and the extension) is kept whole; if even that is too long, the host
// part of a long tag is what gets cut.
func fitConflictName(stem, suffix string) string {
	if len(suffix) > maxNameBytes-1 {
		suffix = truncateUTF8(suffix, maxNameBytes-1)
	}
	if room := maxNameBytes - len(suffix); len(stem) > room {
		stem = truncateUTF8(stem, room)
	}
	return stem + suffix
}

// truncateUTF8 cuts s to at most n bytes without splitting a rune.
func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// conflictCopyMarker is in the last_error of every row whose bytes were
// published as a conflict copy. Such a row is finished: RetryFailed skips it,
// or a retry would publish a duplicate copy.
const conflictCopyMarker = "published as conflict copy"

func isConflictCopyFailure(lastError string) bool {
	return strings.Contains(lastError, conflictCopyMarker)
}

// installConflictCopy publishes the stage beside dest with a no-replace rename.
func (d *Drainer) installConflictCopy(rt drainRoute, stage *drainStage, dest string) (string, error) {
	host, now := drainConflictHost(), drainConflictNow()
	var last error
	for n := 1; n <= 9; n++ {
		target := conflictCopyPath(dest, host, now, n)
		err := d.nsRename(rt, stage.path, target, wire.RenameFlagNoReplace)
		if err == nil {
			return target, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return "", err
		}
		last = err
	}
	return "", fmt.Errorf("drain install: no free conflict name for %q: %w", dest, last)
}

// beginInstallLease takes the same namespace lease the completion path takes.
// The coordinator never blocks: an overlapping foreground operation makes it
// return nil, and the row goes back to ready for a later attempt. No mutex is
// held while the lease is owned, so holding it across a syscall cannot
// deadlock; overlapping RPCs see JUKEBOX and retry, as they do during
// completion.
func (d *Drainer) beginInstallLease(row *metadata.SpoolRow) (*namespaceOperation, bool) {
	if d.onDrainAdmission == nil {
		return nil, true
	}
	op := d.onDrainAdmission(row.NFSPath)
	if op == nil {
		if err := d.spool.Meta().ResetToReady(row.ID); err != nil {
			log.Printf("drainer: install lease refused row %d; requeue failed: %v", row.ID, err)
		}
		d.scheduleDelayedWake(d.backoffDuration(1))
		return nil, false
	}
	return op, true
}

// drainStillClaimed reports whether row is still this worker's claimed drain.
// A REMOVE or replacement cancels the row (DeleteActiveByPath deletes draining
// rows), and a canceled drain must not write the name.
func (d *Drainer) drainStillClaimed(row *metadata.SpoolRow) (bool, error) {
	cur, err := d.spool.Meta().Get(row.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return cur.RetiredBy == 0 && cur.DrainState == metadata.DrainDraining && cur.NFSPath == row.NFSPath &&
		cur.SpoolFile == row.SpoolFile, nil
}

// openDrainTarget decides in-place, new name or conflict copy under the
// install lease. It returns ok=false when it has already disposed of the row
// (requeue, cancel, hold or failure).
//
// H-8B: the decision compares the destination with the base identity the row
// recorded when the write opened (see drainBaseAllowsInPlace). A file the
// row did not expect is never truncated: the bytes go to a stage and publish
// beside it as a conflict copy.
//
// mtime is the spool's time (zero when unknown). An adopted file gets it here,
// under the lease: after the lease ends the app may save the name again, and
// a time set later by path would land on that newer file.
func (d *Drainer) openDrainTarget(row *metadata.SpoolRow, dest string, lease leaseDecision, mtime time.Time) (*drainTarget, bool) {
	return d.openDrainTargetRoute(d.nsRoute(), row, dest, lease, mtime)
}

func (d *Drainer) openDrainTargetRoute(rt drainRoute, row *metadata.SpoolRow, dest string, lease leaseDecision, mtime time.Time) (*drainTarget, bool) {
	var own ownBytes
	var seen *unix.Stat_t // the server's file at the last look, which a decision was not made for yet
	inPlace := ""         // why a save in place is written into the old file (keepWhatItHad)
	for proofs, looks := 0, 0; proofs < ownBytesProofLimit; {
		tgt, unproved, changed, ok := d.openDrainTargetOnce(rt, row, dest, lease, mtime, &own, seen, inPlace)
		if changed != nil {
			if inPlace == "" {
				inPlace = changed.inPlace
			}
			if looks++; looks > drainLooksLimit {
				d.failTransient(row, fmt.Errorf("open existing dest: %w", errDestinationChanging))
				return nil, false
			}
			seen = &changed.now
			continue
		}
		if unproved == nil {
			return tgt, ok
		}
		proofs++
		seen = unproved
		// Between the two leases: read the destination, then decide again. A
		// file that changed meanwhile has another identity and is read again.
		base, _ := d.rowDrainBase(row)
		var err error
		if own, err = d.proveOwnBytes(rt, row, base, dest, *unproved); err != nil {
			d.failTransient(row, fmt.Errorf("compare the destination with this save: %w", err))
			return nil, false
		}
	}
	// Another client keeps writing the file. It is theirs.
	own = ownBytes{changing: true, why: "the file kept changing while it was compared with this save"}
	tgt, _, _, ok := d.openDrainTargetOnce(rt, row, dest, lease, mtime, &own, nil, inPlace)
	return tgt, ok
}

// drainLooksLimit bounds how often one attempt decides again because the last
// look before the first byte found another file.
const drainLooksLimit = 5

// openDrainTargetOnce decides under one lease. unproved is a destination that
// can hold this row's own bytes; the caller reads it and calls again. changed:
// the file changed after the decision; the caller calls again with what it is
// now (seen).
func (d *Drainer) openDrainTargetOnce(rt drainRoute, row *metadata.SpoolRow, dest string, lease leaseDecision, mtime time.Time, own *ownBytes, seen *unix.Stat_t, inPlace string) (tgt *drainTarget, unproved *unix.Stat_t, changed *changedSinceLook, _ bool) {
	base, accepted := d.rowDrainBase(row)
	tainted := lease.taints(accepted)
	op, ok := d.beginInstallLease(row)
	if !ok {
		return nil, nil, nil, false
	}
	if drainPreOpenHook != nil {
		drainPreOpenHook(row)
	}
	claimed, err := d.drainStillClaimed(row)
	if err != nil || !claimed {
		if op != nil {
			op.finish(nil)
		}
		if err != nil {
			d.failTransient(row, fmt.Errorf("recheck drain claim: %w", err))
		} else {
			log.Printf("drainer: row %d (%s) canceled before open — destination untouched", row.ID, row.NFSPath)
		}
		return nil, nil, nil, false
	}
	if d.spool.waitsForServer(row.NFSPath) {
		if op != nil {
			op.finish(nil)
		}
		if err := d.spool.Meta().DeferReady(row.ID, time.Now()); err != nil {
			jmlog.Warn("drain: put back an upload whose name waits for the server", "path", row.NFSPath, "error", err.Error())
		}
		return nil, nil, nil, false
	}
	var st unix.Stat_t
	var lerr error
	if seen != nil {
		st = *seen
	} else if st, lerr = d.nsLstatUnix(rt, dest); lerr == nil && st.Mode&unix.S_IFMT == unix.S_IFREG &&
		base.Kind != metadata.SpoolBaseUnknown && !rt.active() && !lookFollows(base, &st, tainted) {
		// The kernel's answer can be old (fresh_look.go). It is good enough
		// only for a decision that a later look checks.
		st, lerr = d.askServer(dest, st)
	}
	if lerr == nil && d.writers.another(row.ID, uint64(st.Ino)) { //nolint:unconvert // int types differ on Darwin
		if op != nil {
			op.finish(nil)
		}
		d.waitForOtherWriter(row)
		return nil, nil, nil, false
	}
	if base.Keep && lerr == nil && !tainted && expectOf(base).matches(&st) && (inPlace != "" || !ordinaryFile(&st)) {
		// A new file cannot take the place of this one without a loss.
		if inPlace == "" {
			inPlace = "the file has other names or another owner"
		}
		inPlaceInstead(row, inPlace)
		base = metadata.SpoolBase{Kind: metadata.SpoolBasePresent, Ino: uint64(st.Ino), //nolint:unconvert // int types differ on Darwin
			MtimeNs: st.Mtim.Nano(), CtimeNs: st.Ctim.Nano(), Len: st.Size}
	}
	conflict := ""
	exactBaseRefusal := false
	var keep int64
	var replace *replaceExpect
	var f drainWriteFile
	claimedFile := lerr == nil && claimedByRow(row, base, &st, tainted)
	mayHaveLanded := lerr == nil && !tainted && base.Kind == metadata.SpoolBaseReplace && !expectOf(base).matches(&st) &&
		(replaceMayHaveLanded(row, base, &st) || sentMayBe(d.sentFile(base), &st))
	original := claimedOriginal(base, &st)
	// The recorded file may be rewritten without a look at its bytes.
	compare := claimedFile && !original && st.Size > 0 && (st.Size <= row.Size || base.Carried(st.Size, nil))
	if (compare || mayHaveLanded) && !own.covers(&st) {
		if op != nil {
			op.finish(nil)
		}
		return nil, &st, nil, false
	}
	landed := mayHaveLanded && own.landed
	switch {
	case lerr == nil && st.Mode&unix.S_IFMT == unix.S_IFREG && base.Kind == metadata.SpoolBaseReplace && !landed:
		// F1: never truncate the file an atomic save replaces. Stage, and
		// take the name with a replacing rename at install.
		cur := &replaceExpect{ino: uint64(st.Ino), mtimeNs: st.Mtim.Nano(), size: st.Size, ctimeNs: st.Ctim.Nano()}
		switch {
		case tainted:
			// A peer can rewrite the same inode/length and restore mtime.
			// This tuple cannot override known loss of writer continuity.
			conflict = "another Mac held the project after this atomic save was accepted"
		case expectOf(base).matches(&st):
			replace = expectOf(base)
		case mayHaveLanded && own.sent:
			replace = cur
		case d.olderRowInstalledDestRoute(rt, row, dest, tainted):
			replace = cur // an unfinished older row of ours put it there
		default:
			conflict = "the file this save replaces changed since the save"
		}
	case lerr == nil && st.Mode&unix.S_IFMT == unix.S_IFREG && (landed || d.directAdoptTarget(rt, row, dest, base, &st, tainted) ||
		stagedClaimAdoptable(row, base, &st, tainted)):
		// The bytes are this save's; an in-place attempt that wrote them may
		// not have set the time yet (as the stage path, after the write).
		var terr error
		if !mtime.IsZero() && st.Mtim.Nano() != mtime.UnixNano() {
			terr = d.nsChtimes(rt, dest, uint64(st.Ino), mtime)
			if terr == nil && base.Uploaded && original { // else nothing says whose bytes these are
				d.recordUploaded(rt, row, dest, base.Ino, mtime)
			}
		}
		if op != nil {
			op.finish(nil)
		}
		if terr != nil {
			d.failTransient(row, fmt.Errorf("chtimes adopted file: %w", terr))
			return nil, nil, nil, false
		}
		jmlog.Info("drain: the name already holds this save's own file; completing without writing",
			"path", row.NFSPath, "base", base.Kind.String())
		return &drainTarget{adoptIno: uint64(st.Ino), adoptDev: uint64(st.Dev)}, nil, nil, true //nolint:unconvert // int32 on Darwin
	case lerr == nil && st.Mode&unix.S_IFMT == unix.S_IFREG:
		allowed, why := drainBaseAllowsInPlace(base, &st, tainted)
		switch {
		case !claimedFile:
		case compare:
			allowed, why, keep = own.why == "", own.why, own.keep
		case st.Size > row.Size && !original:
			allowed, why = false, "the file changed after this drain started writing it"
		}
		if !allowed && base.Kind == metadata.SpoolBaseAbsent && d.olderRowInstalledDestRoute(rt, row, dest, tainted) {
			// An unfinished older row of ours created the name: rewrite it in
			// place to keep save order (same rule as installNewName).
			allowed, why = true, ""
		}
		if !allowed {
			exactBaseRefusal = base.Kind == metadata.SpoolBasePresent
			conflict = why
			break
		}
		// Claim the inode after the open proved it and BEFORE the first byte
		// changes, so a retry after a partial rewrite recognises its own
		// file (a partial write changes mtime, ctime and length).
		// The claim also records the file as it is before the first write.
		claim := func() error {
			if keep > 0 {
				return d.spool.Meta().ClaimDrainBaseOver(row.ID, uint64(st.Ino), 0, 0, 0)
			}
			return d.spool.Meta().ClaimDrainBaseOver(row.ID, uint64(st.Ino), st.Mtim.Nano(), st.Ctim.Nano(), st.Size)
		}
		if drainCheckedHook != nil {
			drainCheckedHook(dest)
		}
		examined := &st
		if base.Kind == metadata.SpoolBaseUnknown {
			examined = nil // the row says nothing about the file
		}
		f, err = d.openExistingInPlace(rt, dest, uint64(st.Ino), examined, keep, claim)
		if errors.Is(err, os.ErrPermission) {
			// Our own published file may carry its final read-only mode (a
			// Finder sidecar chmod'd 0444 by the drain effects). Rewrite it in
			// place; never remove it. Another owner's read-only file still fails.
			if cerr := claim(); cerr != nil {
				err = cerr
			} else {
				f, err = d.openOwnReadOnlyInPlace(rt, dest, examined, keep, err)
			}
		}
	case lerr == nil:
		// A directory or symlink at the name: refuse exactly as the old
		// O_NOFOLLOW in-place open did.
		f, _, err = d.nsOpenWriteNoFollow(rt, dest, wire.OpenFlagWrite)
		if err == nil {
			_ = f.Close()
			f = nil
			err = fmt.Errorf("destination %q is not a regular file", row.NFSPath)
		}
	default:
		err = lerr
	}
	if errors.As(err, &changed) {
		if op != nil {
			op.finish(nil)
		}
		return nil, nil, changed, false
	}
	if err == nil && f != nil {
		d.writers.begin(row.ID, uint64(st.Ino)) //nolint:unconvert // int types differ on Darwin
		if op != nil {
			op.mutated = true
		}
	}
	if op != nil {
		op.finish(nil)
	}
	if exactBaseRefusal {
		logExactBaseRefusal(row, base, &st, accepted, lease, conflict)
	}
	if conflict == "" && err == nil && f != nil {
		d.recordInstalled(row, f)
		return &drainTarget{f: f, path: dest, keep: keep}, nil, nil, true
	}
	if conflict == "" && replace == nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, unix.ENOENT) {
		d.failTransient(row, fmt.Errorf("open existing dest: %w", err))
		return nil, nil, nil, false
	}
	if conflict == "" && replace == nil && d.directEligible(row) {
		return &drainTarget{direct: true}, nil, nil, true
	}
	instance, _ := d.instanceID()
	stage, err := d.createDrainStageRoute(rt, dest, instance, row.ID)
	if err != nil {
		d.failTransient(row, fmt.Errorf("create drain stage: %w", err))
		return nil, nil, nil, false
	}
	if conflict != "" {
		log.Printf("drainer: row %d (%s) will publish a conflict copy: %s", row.ID, row.NFSPath, conflict)
	}
	stage.replace = replace
	if replace != nil && base.Keep {
		if err := d.keepWhatItHad(rt, dest, stage, &st); err != nil {
			_ = stage.f.Close()
			stage.discard()
			if !refusedForGood(err) {
				d.failTransient(row, err)
				return nil, nil, nil, false
			}
			return nil, nil, &changedSinceLook{now: st, inPlace: err.Error()}, false
		}
	}
	return &drainTarget{f: stage.f, path: stage.path, stage: stage, conflict: conflict}, nil, nil, true
}

// stagedClaimAdoptable reports whether the name holds this row's own complete
// install: the inode of the stage this row wrote, synced and claimed
// (ClaimDrainBaseStaged) before its install rename, at the row's full size,
// and no other Mac held the project since the row was accepted. That is the
// case of an install rename that landed while its reply was lost (a link
// drop), even across an app restart. The row then completes without writing:
// truncating and uploading the file again would show other Macs a partial
// file for the whole upload. A tainted row falls through to the claimed rule
// (a conflict copy); a foreign file has another inode; a rename that never
// landed leaves the name absent and the row stages again.
//
// The same goes for a file that is exactly as this row's finished upload left
// it, while the row still holds what it sent (recordUploaded).
//
// The mark is worth something only for the bytes that the row had then; other
// ones, or a mark from before their checksum was recorded, are compared.
func stagedClaimAdoptable(row *metadata.SpoolRow, base metadata.SpoolBase, st *unix.Stat_t, tainted bool) bool {
	return base.Kind == metadata.SpoolBaseClaimed && (base.Staged && base.CarriedOnly(row.SHA256) || base.Uploaded && claimedOriginal(base, st)) && !tainted &&
		uint64(st.Ino) == base.Ino && st.Size == row.Size
}

// openExistingInPlace opens the destination for rewrite WITHOUT O_TRUNC,
// proves it is still the inode the decision examined, runs beforeTruncate,
// then cuts the file to keep bytes through the descriptor. A file swapped in
// after the Lstat is never truncated. examined is the file that the decision was
// made for, nil when the row knows nothing about it. The file on the server must
// still have that length and those times, else the error is a changedSinceLook.
func (d *Drainer) openExistingInPlace(rt drainRoute, dest string, ino uint64, examined *unix.Stat_t, keep int64, beforeTruncate func() error) (drainWriteFile, error) {
	f, attr, err := d.nsOpenWriteNoFollow(rt, dest, wire.OpenFlagWrite)
	if err != nil {
		return nil, err
	}
	now := engineUnixStat(attr) // the engine's open answers with the server's attributes
	if osf, isOS := f.(*os.File); isOS {
		if err := kernelFstat(int(osf.Fd()), &now); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	if gotIno := uint64(now.Ino); gotIno != ino { //nolint:unconvert // int types differ on Darwin
		_ = f.Close()
		if examined != nil && !rt.active() { // the decision was for an old answer of the kernel
			if err := d.lookAgain(dest, now, examined); err != nil {
				return nil, err
			}
		}
		return nil, fmt.Errorf("destination replaced between check and open (inode %d -> %d)", ino, gotIno)
	}
	if examined != nil {
		var err error
		if rt.active() {
			if !sameFile(&now, examined) {
				err = &changedSinceLook{now: now}
			}
		} else {
			err = d.lookAgain(dest, now, examined)
		}
		if err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	if beforeTruncate != nil {
		if err := beforeTruncate(); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	if err := startDrainWriteAt(f, keep); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// drainBaseAllowsInPlace decides whether a row may rewrite the regular file
// st found at its destination. why explains a refusal.
//
//	unknown  legacy row: in place, as before H-8B, unless a foreign holder
//	         had the project since the row was accepted
//	absent   the row expected no file here: never in place
//	present  exact identity (inode, mtime ns, ctime ns, length) only
//	claimed  same inode (this row already wrote it), and no foreign holder;
//	         the bytes must also be this row's (drain_resume.go)
//	moved    same inode, mtime ns and length, and no foreign holder
//	         (a rename resets ctime)
//	weak     same length and whole-second mtime, and no foreign holder
//
// A foreign holder ("tainted") cannot make an exact present match unsafe:
// identical ctime proves nobody wrote the inode since this Mac saw it.
func drainBaseAllowsInPlace(base metadata.SpoolBase, st *unix.Stat_t, tainted bool) (bool, string) {
	switch base.Kind {
	case metadata.SpoolBaseUnknown:
		if tainted {
			return false, "row predates base tracking and another Mac held the project since"
		}
		return true, ""
	case metadata.SpoolBaseAbsent:
		return false, "a file appeared at a name that was new when the write opened"
	case metadata.SpoolBaseAtomicConflict:
		return false, "atomic save could not verify the previous destination"
	case metadata.SpoolBasePresent:
		if uint64(st.Ino) == base.Ino && st.Mtim.Nano() == base.MtimeNs &&
			st.Ctim.Nano() == base.CtimeNs && st.Size == base.Len {
			return true, ""
		}
		return false, "the file changed since the write opened"
	case metadata.SpoolBaseClaimed:
		if uint64(st.Ino) != base.Ino {
			return false, "the file this drain started writing was replaced"
		}
		if tainted {
			return false, "another Mac held the project after this drain started"
		}
		return true, ""
	case metadata.SpoolBaseMoved:
		if tainted {
			return false, "another Mac held the project after this renamed save was accepted"
		}
		if uint64(st.Ino) == base.Ino && st.Mtim.Nano() == base.MtimeNs && st.Size == base.Len {
			return true, ""
		}
		return false, "the renamed file changed since the write opened"
	case metadata.SpoolBaseWeak:
		if st.Size == base.Len && st.Mtim.Sec == base.MtimeNs/1e9 && !tainted {
			return true, ""
		}
		return false, "the file changed since the write opened (offline base)"
	}
	return false, "unrecognised base identity"
}

// probeBase is the spool's base-identity probe (installed by NewDrainer). It
// runs once per NEW spool row, outside the OpenWrite shard lock.
//
//   - Derivative paths (.juicemount/...): UNKNOWN. They are governed by the
//     derivative clobber guard (deriv_clobber_guard.go), not by base identity.
//   - No mirror entry: ABSENT, with NO backend call. This is every new-name
//     CREATE (a card copy creates thousands), so it must stay at local-disk
//     speed and must not queue on nfsLstatGate behind Finder's navigation
//     Lstats. The price of a mirror miss over an existing backend file
//     (keyspace-push lag after another Mac wrote, a RAM eviction) is a
//     conflict copy beside that file, never an overwrite or a loss.
//   - A mirror entry, online: one bounded question to Redis (or a Lstat on the
//     engine without a mount) gives the exact base (present), or absent if the
//     file is gone. Without an answer the kernel's own is taken, and without
//     that the mirror's length and whole-second mtime (weak). See baseNow for a
//     change that this Mac has not shown yet.
//   - A mirror entry, offline: weak.
func (d *Drainer) probeBase(nfsPath string) (metadata.SpoolBase, uint64) {
	leases := d.ProjectLeases()
	epoch := leases.EpochFor(nfsPath)
	leases.Touch(nfsPath)
	if isDerivativePath(nfsPath) {
		return metadata.SpoolBase{}, epoch
	}
	var e *metadata.Entry
	if store := d.spool.Meta().Owner(); store != nil {
		e = store.LookupByPath(nfsPath)
		if e == nil && strings.HasPrefix(nfsPath, "/") {
			e = store.LookupByPath(strings.TrimPrefix(nfsPath, "/"))
		}
	}
	if e == nil {
		return metadata.SpoolBase{Kind: metadata.SpoolBaseAbsent}, epoch
	}
	if e.IsDir {
		return metadata.SpoolBase{}, epoch
	}
	weak := metadata.SpoolBase{Kind: metadata.SpoolBaseWeak, MtimeNs: e.Mtime.Unix() * 1e9, Len: e.Size}
	if pin.IsOffline() {
		return weak, epoch
	}
	base, _, err := d.baseOfRow(nfsPath, e)
	if err != nil {
		return weak, epoch
	}
	return base, epoch
}

// baseOfRow is the base of a save that opens now over the file of row e, and that
// file as the server has it. An error: nobody said what the server has.
func (d *Drainer) baseOfRow(nfsPath string, e *metadata.Entry) (metadata.SpoolBase, unix.Stat_t, error) {
	rt := d.nsRoute()
	if !rt.active() && d.ns != nil && d.ns.redisClient.Load() != nil {
		return d.baseNow(nfsPath, e)
	}
	var st unix.Stat_t
	var err error
	var ok bool
	if rt.active() {
		st, err = d.nsLstatUnixBounded(rt, nfsPath, drainBaseProbeTimeout)
		ok = !metaTimedOut(err)
	} else {
		st, err, ok = drainBaseLstat(filepath.Join(d.fuseRoot, nfsPath), drainBaseProbeTimeout)
	}
	switch {
	case !ok:
		return metadata.SpoolBase{}, st, errServerSilent
	case errors.Is(err, unix.ENOENT) || os.IsNotExist(err):
		return metadata.SpoolBase{Kind: metadata.SpoolBaseAbsent}, st, nil
	case err != nil:
		return metadata.SpoolBase{}, st, err
	case st.Mode&unix.S_IFMT != unix.S_IFREG:
		return metadata.SpoolBase{}, st, nil
	}
	return metadata.SpoolBase{Kind: metadata.SpoolBasePresent, Ino: uint64(st.Ino), //nolint:unconvert // int types differ on Darwin
		MtimeNs: st.Mtim.Nano(), CtimeNs: st.Ctim.Nano(), Len: st.Size}, st, nil
}

// drainBaseLstat is the probe's backend Lstat. A test seam (call counting);
// production uses lstatUnixWithTimeout.
var drainBaseLstat = lstatUnixWithTimeout

// isDerivativePath reports whether p is under the derivative tree.
func isDerivativePath(p string) bool {
	p = strings.TrimPrefix(p, "/")
	return p == ".juicemount" || strings.HasPrefix(p, ".juicemount/")
}

// drainBaseProbeTimeout bounds the one backend Lstat a save over a file the
// mirror lists costs. On timeout the row records the mirror's weak base.
const drainBaseProbeTimeout = 2 * time.Second

// lstatUnixWithTimeout is lstatWithTimeout (handler.go) that keeps the errno
// and the raw stat (ctime, nanosecond times). ok=false
// means it did not return in time (the worker keeps its gate slot until the
// syscall returns, as lstatNotExistWithTimeout does).
func lstatUnixWithTimeout(p string, timeout time.Duration) (unix.Stat_t, error, bool) {
	start := time.Now()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	gateWait, depth, acquired := acquireFUSEGate(nfsLstatGate, timer)
	if !acquired {
		metrics.Default().ObserveFUSECall(metrics.FUSESrcForeground, metrics.FUSEOpLstat, metrics.FUSEGateNFSLstat,
			0, gateWait, time.Since(start), metrics.FUSEOutcomeGateTimeout)
		return unix.Stat_t{}, nil, false
	}
	type result struct {
		st  unix.Stat_t
		err error
	}
	ch := make(chan result, 1)
	go func() {
		var st unix.Stat_t
		err := kernelLstat(p, &st)
		ch <- result{st: st, err: err}
		<-nfsLstatGate
	}()
	select {
	case r := <-ch:
		metrics.Default().ObserveFUSECall(metrics.FUSESrcForeground, metrics.FUSEOpLstat, metrics.FUSEGateNFSLstat,
			depth, gateWait, time.Since(start), metrics.FUSEOutcomeOK)
		return r.st, r.err, true
	case <-timer.C:
		metrics.Default().ObserveFUSECall(metrics.FUSESrcForeground, metrics.FUSEOpLstat, metrics.FUSEGateNFSLstat,
			depth, gateWait, time.Since(start), metrics.FUSEOutcomeTimeout)
		return unix.Stat_t{}, nil, false
	}
}

// publishConflictCopy installs a verified stage beside dest under the
// install lease. The row is then retired exactly like installNewName's
// conflict branch: failed with the published name, spool source retained.
func (d *Drainer) publishConflictCopy(rt drainRoute, row *metadata.SpoolRow, stage *drainStage, dest, why string) {
	op, ok := d.beginInstallLease(row)
	if !ok {
		stage.discard()
		return
	}
	finish := func() {
		if op != nil {
			op.finish(nil)
		}
	}
	claimed, err := d.drainStillClaimed(row)
	if err != nil || !claimed {
		finish()
		stage.discard()
		if err != nil {
			d.failTransient(row, fmt.Errorf("recheck drain claim: %w", err))
		} else {
			log.Printf("drainer: row %d (%s) canceled before conflict install — stage discarded", row.ID, row.NFSPath)
		}
		return
	}
	published, cerr := d.installConflictCopy(rt, stage, dest)
	if cerr == nil && op != nil {
		op.mutated = true
	}
	finish()
	if cerr != nil {
		stage.discard()
		d.failTransient(row, fmt.Errorf("install conflict copy: %w", cerr))
		return
	}
	jmlog.Warn("drain: published a conflict copy instead of replacing a file this save did not expect",
		"path", row.NFSPath, "conflict_copy", filepath.Base(published), "reason", why)
	d.failPermanent(row, fmt.Sprintf("%s; %s %q", why, conflictCopyMarker, filepath.Base(published)))
}

// installNewName publishes a staged new file under the install lease. It
// returns ok=false when it has already disposed of the row.
func (d *Drainer) installNewName(rt drainRoute, row *metadata.SpoolRow, stage *drainStage, dest string, tainted bool) bool {
	op, ok := d.beginInstallLease(row)
	if !ok {
		stage.discard()
		return false
	}
	finish := func() {
		if op != nil {
			op.finish(nil)
		}
	}
	if drainPreInstallHook != nil {
		drainPreInstallHook(row)
	}
	claimed, err := d.drainStillClaimed(row)
	if err != nil || !claimed {
		finish()
		stage.discard()
		if err != nil {
			d.failTransient(row, fmt.Errorf("recheck drain claim: %w", err))
		} else {
			log.Printf("drainer: row %d (%s) canceled before install — stage discarded, destination untouched", row.ID, row.NFSPath)
		}
		return false
	}
	var preClaim metadata.SpoolBase
	staged := false
	var over uint64 // the file this install takes the name from
	if stage.replace == nil {
		// A new name: claim the complete, synced stage BEFORE the rename,
		// persisted. The rename can land on the server and still report an
		// error (the link dropped with the reply in flight, or juicefs
		// retried a transaction that had already committed and got EEXIST).
		// The retry, in this process or after a restart, then finds its own
		// inode at the name and adopts it (stagedClaimAdoptable) instead of
		// publishing a conflict copy of itself (remote lab, 2026-11-13). On a
		// claim error the install goes ahead unclaimed, as before. The
		// pre-claim base is kept so a rename that did not land can put it
		// back (restoreUnlandedClaim).
		if b, _, berr := d.spool.Meta().DrainBase(row.ID); berr != nil {
			log.Printf("drainer: row %d read base before install: %v", row.ID, berr)
		} else if cerr := d.spool.Meta().ClaimDrainBaseStaged(row.ID, stage.ino); cerr != nil {
			log.Printf("drainer: row %d claim stage before install: %v", row.ID, cerr)
		} else {
			preClaim, staged = b, true
		}
	}
	if stage.replace != nil {
		// F1: take the name from the exact file the save replaces, in one
		// replacing rename, under the same lease as the claim recheck. A
		// destination that is gone takes the no-replace path below (a REMOVE
		// meanwhile is the user's; the save then publishes as a new name).
		if drainPreReplaceHook != nil {
			drainPreReplaceHook(dest)
		}
		matches, lerr, rerr := d.replaceAtName(rt, stage, dest)
		switch {
		case lerr == nil && matches:
			over = stage.replace.ino
			err = rerr
		case lerr == nil && d.sentFileGrew(rt, row, dest):
			finish()
			stage.discard()
			d.failTransient(row, errDestinationChanging)
			return false
		case lerr == nil:
			published, cerr := d.installConflictCopy(rt, stage, dest)
			if cerr == nil && op != nil {
				op.mutated = true
			}
			finish()
			if cerr != nil {
				stage.discard()
				d.failTransient(row, fmt.Errorf("install conflict copy: %w", cerr))
				return false
			}
			why := "the file this save replaces changed while it uploaded"
			jmlog.Warn("drain: published a conflict copy instead of replacing a file this save did not expect",
				"path", row.NFSPath, "conflict_copy", filepath.Base(published), "reason", why)
			d.failPermanent(row, fmt.Sprintf("%s; %s %q", why, conflictCopyMarker, filepath.Base(published)))
			return false
		case errors.Is(lerr, unix.ENOENT) || os.IsNotExist(lerr):
			err = d.nsRename(rt, stage.path, dest, wire.RenameFlagNoReplace)
		default:
			finish()
			if errors.Is(lerr, errServerSilent) && d.waitToLookAgain(row, stage) {
				return d.installNewName(rt, row, stage, dest, tainted)
			}
			stage.discard()
			d.failTransient(row, fmt.Errorf("check replaced destination: %w", lerr))
			return false
		}
	} else {
		err = d.nsRename(rt, stage.path, dest, wire.RenameFlagNoReplace)
	}
	if err != nil && drainStageAtName(stage, dest) {
		// The rename landed; only its reply was lost.
		jmlog.Info("drain: install rename reported an error but the name holds this save's stage; installed",
			"path", row.NFSPath, "error", err.Error())
		err = nil
	}
	if err != nil && staged {
		d.restoreUnlandedClaim(rt, row, stage, preClaim)
	}
	if err == nil {
		if op != nil {
			op.mutated = true
		}
		d.recordPlacedIdentity(row.ID, stage.dev, stage.ino, over)
		// H-8B: the name now holds THIS row's complete inode. A retry (a
		// completion that failed after the install) adopts it untainted, and
		// never conflict-copies it. Best-effort: on error the in-memory
		// identity still covers this process, and a restart errs toward a
		// conflict copy.
		if d.recordUploaded(rt, row, dest, stage.ino, stage.mtime) {
			// The record says more than this mark.
		} else if cerr := d.spool.Meta().ClaimDrainBaseStaged(row.ID, stage.ino); cerr != nil {
			log.Printf("drainer: row %d claim installed inode: %v", row.ID, cerr)
		}
		finish()
		return true
	}
	if !errors.Is(err, os.ErrExist) {
		finish()
		stage.discard()
		d.failTransient(row, fmt.Errorf("install drain stage: %w", err))
		return false
	}
	// The name appeared after this drain opened its stage. If an UNFINISHED
	// older row of ours put exactly this inode there, retry: the retry finds
	// the name and rewrites it in place, preserving save order. Anything else
	// (another Mac, the farm, a finished row's leftovers) gets a conflict copy.
	//
	// Scope: this protects only the window between this drain's open and its
	// rename. A file another writer created BEFORE the drain opened is
	// rewritten in place exactly as on base (pre-existing H-8 gap; closing it
	// needs cross-writer leases or a recorded base identity per spool row).
	if d.olderRowInstalledDestRoute(rt, row, dest, tainted) {
		finish()
		stage.discard()
		d.failTransient(row, fmt.Errorf("install drain stage: %q appeared from an older local row; retrying in place", row.NFSPath))
		return false
	}
	// A direct send of this row whose outcome was unknown has made the file. The
	// claim of its number is back (restoreUnlandedClaim), and the retry compares.
	if staged && preClaim.Kind == metadata.SpoolBaseClaimed && preClaim.Ino != 0 {
		d.awaitPublishedName(rt, dest)
		if _, own := d.directOwnAtName(rt, dest, preClaim.Ino); own {
			finish()
			stage.discard()
			d.failTransient(row, fmt.Errorf("install drain stage: %q appeared from an earlier send of this save; retrying in place", row.NFSPath))
			return false
		}
	}
	published, cerr := d.installConflictCopy(rt, stage, dest)
	finish()
	if cerr != nil {
		stage.discard()
		d.failTransient(row, fmt.Errorf("install conflict copy: %w", cerr))
		return false
	}
	// The bytes are safe beside dest. Completing the row would publish them at
	// row.NFSPath, so retain the spool source and stop.
	d.failPermanent(row, fmt.Sprintf("name created elsewhere while this new file drained; %s %q", conflictCopyMarker, filepath.Base(published)))
	return false
}

// waitToLookAgain waits, without the name's lease, before the last look of a large
// upload is made again. The stage has every byte on the server, and one lost
// answer must not send them all again. It reports false when the stage has to go.
func (d *Drainer) waitToLookAgain(row *metadata.SpoolRow, stage *drainStage) bool {
	if stage.waits++; row.Size <= directMaxBytes || stage.waits > silentLooksLimit || pin.IsOffline() {
		return false
	}
	select {
	case <-d.stop:
		return false
	case <-time.After(silentLookWait):
		return true
	}
}

const silentLooksLimit = 3

var silentLookWait = 2 * time.Second // tests make it short

// recordInstalled remembers the backend identity a row wrote, so a later row
// can tell its own predecessor's file from another writer's.
func (d *Drainer) recordInstalled(row *metadata.SpoolRow, f drainWriteFile) {
	if fi, err := f.Stat(); err == nil {
		if sys, ok := fi.Sys().(*syscall.Stat_t); ok {
			d.recordInstalledIdentity(row.ID, uint64(sys.Dev), uint64(sys.Ino))
		}
	}
}

type installedIdentity struct {
	dev, ino uint64
	at       time.Time
	// placed: the row gave the name a new file, and over is the inode that the
	// name had before (0: none). Otherwise it wrote into the file that is there.
	placed bool
	over   uint64
}

func (d *Drainer) recordInstalledIdentity(rowID int64, dev, ino uint64) {
	d.recordIdentity(rowID, installedIdentity{dev: dev, ino: ino})
}

func (d *Drainer) recordPlacedIdentity(rowID int64, dev, ino, over uint64) {
	d.recordIdentity(rowID, installedIdentity{dev: dev, ino: ino, placed: true, over: over})
}

func (d *Drainer) recordIdentity(rowID int64, id installedIdentity) {
	if id.ino == 0 {
		return
	}
	d.installedMu.Lock()
	defer d.installedMu.Unlock()
	if d.installed == nil {
		d.installed = make(map[int64]installedIdentity)
	}
	if len(d.installed) >= 4096 {
		// Bounded: only rows still unfinished matter, and they are recent.
		cutoff := time.Now().Add(-time.Hour)
		for id, v := range d.installed {
			if v.at.Before(cutoff) {
				delete(d.installed, id)
			}
		}
	}
	id.at = time.Now()
	d.installed[rowID] = id
}

// olderRowInstalledDest reports whether dest is the inode an UNFINISHED older
// row of this spool wrote in this process. Done and failed rows never count:
// a finished row's file may since have been replaced by another writer. The
// identity is in memory only, so after a restart the answer is false and the
// drain publishes a conflict copy (the safe direction). A tainted row (another
// Mac held the project since it was accepted) never counts either: that Mac
// may have rewritten the older row's inode in place.
func (d *Drainer) olderRowInstalledDest(row *metadata.SpoolRow, dest string, tainted bool) bool {
	return d.olderRowInstalledDestRoute(d.nsRoute(), row, dest, tainted)
}

func (d *Drainer) olderRowInstalledDestRoute(rt drainRoute, row *metadata.SpoolRow, dest string, tainted bool) bool {
	if tainted {
		return false
	}
	fi, err := d.nsStat(rt, dest, false)
	if err != nil {
		return false
	}
	sys, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || !fi.Mode().IsRegular() {
		return false
	}
	rows, err := d.spool.Meta().ListAll()
	if err != nil {
		return false
	}
	d.installedMu.Lock()
	defer d.installedMu.Unlock()
	for _, r := range rows {
		if r.ID >= row.ID || r.NFSPath != row.NFSPath {
			continue
		}
		switch r.DrainState {
		case metadata.DrainWriting, metadata.DrainReady, metadata.DrainDraining:
		default:
			continue
		}
		if v, ok := d.installed[r.ID]; ok && v.ino != 0 && v.ino == uint64(sys.Ino) &&
			(v.dev == uint64(sys.Dev) || v.dev == 0 || sys.Dev == 0) { //nolint:unconvert // int32 on Darwin
			return true
		}
	}
	return false
}

// drainStageAtName is stageAtName; tests replace it to stand for a process
// that died before it could look (the restart case).
var drainStageAtName = stageAtName

// stageAtName reports whether dest is now the stage's own inode: its install
// rename landed even though it reported an error.
// restoreUnlandedClaim undoes the staged claim installNewName wrote before
// a rename that failed. Only when the stage still sits at its own path (same
// inode) is it certain the rename did not land; otherwise the claim stays
// (errs toward a conflict copy). Without the restore a dead claim would
// refuse the in-place retry after an older own row took the name, pause the
// row as "server copy incomplete", and turn a later atomic save into a
// conflict copy; directInode could also reuse the dead inode.
func (d *Drainer) restoreUnlandedClaim(rt drainRoute, row *metadata.SpoolRow, stage *drainStage, prev metadata.SpoolBase) {
	if stage == nil || stage.ino == 0 {
		return
	}
	st, err := d.nsLstatUnix(rt, stage.path)
	if err != nil {
		return
	}
	devMatch := uint64(st.Dev) == stage.dev || stage.dev == 0 || st.Dev == 0 //nolint:unconvert // int32 on Darwin
	if uint64(st.Ino) != stage.ino || !devMatch {
		return
	}
	if err := d.spool.Meta().RestoreDrainBase(row.ID, stage.ino, prev); err != nil {
		log.Printf("drainer: row %d restore base after a failed install: %v", row.ID, err)
	}
}

func stageAtName(stage *drainStage, dest string) bool {
	if stage == nil || stage.ino == 0 {
		return false
	}
	st, err := stage.d.nsLstatUnix(stage.rt, dest)
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return false
	}
	return uint64(st.Ino) == stage.ino && (uint64(st.Dev) == stage.dev || stage.dev == 0 || st.Dev == 0) //nolint:unconvert // int32 on Darwin
}

// openOwnReadOnlyInPlace rewrites a read-only file that this process's user
// owns, keeping its inode. Sequence: Lstat (regular, our uid) -> add owner
// write without following a symlink -> reopen O_RDWR|O_NOFOLLOW -> fstat must
// equal the Lstat inode -> ftruncate -> restore the original mode on the
// descriptor.
// Any failure restores the mode by path, but only while the path still names
// the inode we changed. Nothing is removed.
func (d *Drainer) openOwnReadOnlyInPlace(rt drainRoute, dest string, examined *unix.Stat_t, keep int64, permErr error) (drainWriteFile, error) {
	fi, err := d.nsStat(rt, dest, false)
	if err != nil || !fi.Mode().IsRegular() {
		return nil, permErr
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || int(st.Uid) != drainGeteuid() {
		return nil, permErr
	}
	orig := uint32(fi.Mode().Perm())
	if orig&0o200 != 0 {
		return nil, permErr // already owner-writable: the denial is not the mode
	}
	if examined != nil { // now: the chmod below gives the file another change time
		now, err := d.lookNow(rt, dest)
		if err == nil && !sameFile(&now, examined) {
			err = &changedSinceLook{now: now}
		}
		if err != nil {
			return nil, err
		}
	}
	if err := d.nsChmodNoFollow(rt, dest, uint16(orig|0o200)); err != nil {
		return nil, permErr
	}
	restore := func() {
		if cur, err := d.nsStat(rt, dest, false); err == nil {
			if cs, ok := cur.Sys().(*syscall.Stat_t); ok && cs.Dev == st.Dev && cs.Ino == st.Ino {
				_ = d.nsChmodNoFollow(rt, dest, uint16(orig))
			}
		}
	}
	if drainOwnReadOnlyHook != nil {
		drainOwnReadOnlyHook(dest)
	}
	// Open WITHOUT O_TRUNC, prove it is the inode we changed, then truncate
	// through the descriptor: a file swapped in meanwhile is never truncated.
	f, _, err := d.nsOpenWriteNoFollow(rt, dest, wire.OpenFlagWrite)
	if err != nil {
		restore()
		return nil, err
	}
	got, err := f.Stat()
	gs, ok := statT(got, err)
	if !ok || gs.Dev != st.Dev || gs.Ino != st.Ino {
		_ = f.Close()
		restore()
		return nil, permErr
	}
	if examined != nil {
		now, err := d.lookNow(rt, dest)
		if err == nil && (now.Ino != examined.Ino || now.Size != examined.Size || now.Mtim.Nano() != examined.Mtim.Nano()) {
			err = errDestinationChanging // the retry decides for what it is then
		}
		if err != nil {
			_ = f.Close()
			restore()
			return nil, err
		}
	}
	if err := startDrainWriteAt(f, keep); err != nil {
		_ = f.Close()
		restore()
		return nil, err
	}
	if err := f.Chmod(os.FileMode(orig)); err != nil {
		_ = f.Close()
		restore()
		return nil, err
	}
	return f, nil
}

func statT(fi os.FileInfo, err error) (*syscall.Stat_t, bool) {
	if err != nil || fi == nil {
		return nil, false
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	return st, ok
}

// chmodNoFollow changes a mode without following a final symlink. Linux
// rejects AT_SYMLINK_NOFOLLOW for chmod; the caller has just Lstat'd a
// regular file there, so fall back to a plain chmod on that platform only.
func chmodNoFollow(path string, mode uint32) error {
	err := unix.Fchmodat(unix.AT_FDCWD, path, mode, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP) {
		return os.Chmod(path, os.FileMode(mode))
	}
	return err
}

// SweepDrainStages removes stages left by a crash. It deletes a file only when
// all of these hold:
//   - its name matches drainStageName exactly;
//   - its instance ID is THIS spool's persisted ID;
//   - its row ID is a row in THIS spool database whose path puts the stage in
//     that directory (IDs are AUTOINCREMENT, so they are never reused);
//   - the creation time in its name is before cutoff, so no drain started by
//     this process can own it;
//   - it is a regular file.
//
// Only parent directories of rows in this spool are listed. A stage for a row
// that was deleted before the crash is not found; it is hidden and inert.
func (d *Drainer) SweepDrainStages(cutoff time.Time) (removed int, err error) {
	if d == nil || d.spool == nil {
		return 0, nil
	}
	rt := d.nsRoute()
	if !rt.active() && d.fuseRoot == "" {
		return 0, nil
	}
	if ok, _ := rt.canDrain(); !ok {
		return 0, nil
	}
	instance, persisted := d.instanceID()
	if !persisted {
		return 0, fmt.Errorf("drain stage sweep: spool instance ID not persisted; sweep skipped")
	}
	rows, err := d.spool.Meta().ListAll()
	if err != nil {
		return 0, fmt.Errorf("drain stage sweep: list rows: %w", err)
	}
	byDir := make(map[string]map[int64]bool)
	for _, r := range rows {
		if r == nil || r.NFSPath == "" {
			continue
		}
		var dir string
		if rt.active() {
			dir = dirRelFromNFSPath(r.NFSPath)
		} else {
			dir = filepath.Dir(filepath.Join(d.fuseRoot, r.NFSPath))
		}
		if byDir[dir] == nil {
			byDir[dir] = make(map[int64]bool)
		}
		byDir[dir][r.ID] = true
	}
	for dir, ids := range byDir {
		select {
		case <-d.stop:
			return removed, nil
		default:
		}
		ents, rerr := d.nsReadDir(rt, dir)
		if rerr != nil {
			continue
		}
		for _, e := range ents {
			m := drainStageName.FindStringSubmatch(e.Name())
			if m == nil {
				continue
			}
			if m[1] != instance {
				continue // another spool's stage (another Mac sharing the volume)
			}
			id, perr := strconv.ParseInt(m[2], 10, 64)
			if perr != nil || !ids[id] {
				continue
			}
			nanos, perr := strconv.ParseInt(m[3], 16, 64)
			if perr != nil || !time.Unix(0, nanos).Before(cutoff) {
				continue
			}
			p := filepath.Join(dir, e.Name())
			fi, lerr := d.nsStat(rt, p, false)
			if lerr != nil || !fi.Mode().IsRegular() {
				continue
			}
			if d.nsUnlink(rt, p) == nil {
				removed++
			}
		}
	}
	return removed, nil
}

// A DRAIN THAT ALREADY CHANGED THE SERVER COPY IS PAUSED, NOT FAILED (F2).
//
// The in-place branch truncates the server file before it copies the new
// bytes (c28f1f0 keeps the inode, so there is no stage to fall back on). If a
// later step fails (copy, fsync, at-rest re-read: a refused storage key gives
// EIO on every attempt), the server copy is empty or partial. Spending the
// five-attempt budget then marked the row failed within about two minutes,
// evicted the spool shadow and left every Mac reading the damaged server
// copy, with nothing retrying it.
//
// A row whose recorded base is "claimed" has started writing the server copy
// (ClaimDrainBase runs before the truncate). A row whose base is "replace"
// (F1) is an atomic save whose old server copy the rename kept; if it failed
// on budget, the spool shadow would be evicted and this Mac would serve the
// previous version as current. For either row a retryable
// failure is a pause: the row goes back to ready with the reason below, the
// attempt counter still counts, but the attempt budget no longer ends it.
// Only time does: after drainPauseCap of failing retries the row is marked
// failed with a loud log, and the spool file is still kept for RetryFailed.
//
// The pause start is persisted inside last_error so it survives restarts.

// drainPausedSince is the machine-readable part of a paused row's last_error.
const drainPausedSince = "paused since "

var drainPausedRe = regexp.MustCompile(`\(` + drainPausedSince + `([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z)\)`)

// serverIncompleteMarker is the status text for a paused in-place drain.
const serverIncompleteMarker = "server copy incomplete — will retry"

// serverPreviousMarker is the status text for a paused atomic-save replace
// (F1). The server still holds the version this save replaces; this Mac keeps
// serving the saved bytes from the spool while the row is paused, so a failed
// upload never makes this Mac read the previous version as if it were current
// (the 4b25448 concern). Only after drainPauseCap does the row fail, and its
// last_error then says the server has the previous version.
const serverPreviousMarker = "server still has the previous version — will retry"

var (
	// drainPauseCap bounds how long a paused row keeps retrying.
	drainPauseCap = 24 * time.Hour
	// drainPauseBackoff is the retry delay once a paused row has spent the
	// normal attempt budget. Each attempt rewrites the whole file, so a long
	// outage must not upload it every 30 s.
	drainPauseBackoff = 2 * time.Minute
	// drainPauseNow is the clock for the pause cap. Test seam.
	drainPauseNow = time.Now
)

// isDrainPaused reports whether lastError marks a paused row.
func isDrainPaused(lastError string) bool { return drainPausedRe.MatchString(lastError) }

// drainPausedAt returns the pause start recorded in lastError.
func drainPausedAt(lastError string) (time.Time, bool) {
	m := drainPausedRe.FindStringSubmatch(lastError)
	if m == nil {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339, m[1])
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// drainPauseMarker returns the status text for a row whose failure must not
// spend the attempt budget, or "" for an ordinary row.
func drainPauseMarker(base metadata.SpoolBase) string {
	switch base.Kind {
	case metadata.SpoolBaseClaimed:
		return serverIncompleteMarker
	case metadata.SpoolBaseReplace, metadata.SpoolBaseAtomicConflict:
		return serverPreviousMarker
	}
	return ""
}

// pauseIfServerCopyAtRisk handles a retryable failure of a row that has
// already changed the server copy. It returns true when it disposed of the
// row (paused it, or failed it at the time cap).
func (d *Drainer) pauseIfServerCopyAtRisk(row *metadata.SpoolRow, err error) bool {
	base, _ := d.rowDrainBase(row)
	marker := drainPauseMarker(base)
	if marker == "" {
		return false
	}
	now := drainPauseNow().UTC()
	since, paused := row.PauseSince, !row.PauseSince.IsZero()
	if !paused {
		since = now
	}
	if now.Sub(since) >= drainPauseCap {
		jmlog.Error("drain: GIVING UP on a file whose server copy this Mac already changed; the server copy is not the saved version",
			"path", row.NFSPath, "paused_since", since.Format(time.RFC3339), "cap", drainPauseCap.String(),
			"attempts", row.DrainAttempts+1, "error", err.Error())
		d.failPermanent(row, fmt.Sprintf("%s for %s, giving up (the full file is kept on this Mac; use Retry): %v",
			strings.TrimSuffix(marker, " — will retry"), drainPauseCap, err))
		return true
	}
	if !paused {
		jmlog.Warn("drain: server copy changed and the upload failed; pausing the file instead of failing it",
			"path", row.NFSPath, "status", marker, "error", err.Error())
	}
	reason := fmt.Sprintf("%s (%s%s): %v", marker, drainPausedSince, since.UTC().Format(time.RFC3339), err)
	next := row.DrainAttempts + 1
	delay := d.backoffDuration(next)
	if next >= d.maxAttempts {
		delay = drainPauseBackoff
	}
	if rErr := d.spool.MarkDrainRetry(row.ID, reason, since, now.Add(delay)); rErr != nil {
		log.Printf("drainer: pause row %d: %v", row.ID, rErr)
	}
	d.metrics.DrainsRetried.Add(1)
	d.scheduleDelayedWake(delay)
	return true
}
