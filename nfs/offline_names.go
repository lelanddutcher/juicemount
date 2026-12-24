package nfs

import (
	"errors"
	"os"
	"path"
	"regexp"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// REMOVE AND RENAME WITHOUT THE SERVER.
//
// Nearly every program saves by writing X.tmp and renaming it to X. Without a
// link a call to the volume waits for a minute or more and then fails, and the
// names of the failed operation stay held until the link is back. So this file
// decides what does not need the volume:
//
//	a save that was never sent       it exists on this Mac only: its rows are the
//	                                 whole delete or rename, with or without a link
//	it takes the name of a file      the upload replaces the file, if it is still
//	  on the volume                  the one that this Mac shows (knownBase)
//	a file on the volume, offline    refused at once, before anything changes
//	the same, to a ".nfs." name      "no such file" (see hiddenName)
//
// A READ follows the same rule (openFileExpected): from this Mac, or refused.

// localSave is what the row of a waiting save says about the volume.
type localSave struct {
	waits     bool
	base      metadata.SpoolBase
	epoch     uint64
	created   time.Time
	neverSent bool
}

func (h *JuiceMountHandler) localSave(name string) localSave {
	spool := h.spool.Load()
	if spool == nil {
		return localSave{}
	}
	row, err := spool.Meta().LookupByPath(name)
	if err != nil || row == nil {
		return localSave{}
	}
	base, epoch, err := spool.Meta().DrainBase(row.ID)
	if err != nil {
		return localSave{}
	}
	return localSave{waits: true, base: base, epoch: epoch, created: row.CreatedAt,
		neverSent: row.DrainAttempts == 0 && row.LastError == "" &&
			(row.DrainState == metadata.DrainWriting || row.DrainState == metadata.DrainReady)}
}

// onlyHere reports that the volume has no file of this save under its name. The
// row says "absent" until an upload records, before it sends anything, what it is
// about to put there. An upload can fail to record that. Online the volume is
// therefore asked as soon as one has begun.
func (s localSave) onlyHere(offline bool) bool {
	return s.waits && s.base.Kind == metadata.SpoolBaseAbsent && (s.neverSent || offline)
}

// overServerFile reports that the volume has a file under the name of this save: the
// version that it replaces. A rename moves that file too. The row can still call it
// local, because the news of its own upload is not here yet.
func (s localSave) overServerFile() bool {
	switch s.base.Kind {
	case metadata.SpoolBasePresent, metadata.SpoolBaseMoved, metadata.SpoolBaseReplace, metadata.SpoolBaseWeak:
		return s.waits
	}
	return false
}

// doneAlone reports that a change of the volume failed because the link went away,
// and that the volume has no part in it: the save is on this Mac only.
func (s localSave) doneAlone(err error) bool {
	return s.onlyHere(true) && !os.IsNotExist(err) && endedOffline(err)
}

// endedOffline reports that a call to the volume failed and the link is gone. A call
// that only ran out of time does not count: it can still take effect later, on
// whatever has the name then. Its names stay held.
func endedOffline(err error) bool {
	ended := !errors.Is(err, errFUSETimeout) || errors.Is(err, errCallEnded)
	return err != nil && ended && pin.IsOffline()
}

// canMoveOffline reports whether the save can take a new name without the volume.
// A row with the version of a file that it replaces cannot: that file would keep
// the old name on the volume.
func (s localSave) canMoveOffline() bool {
	return s.waits && !s.overServerFile()
}

// macOS gives a file that is still open a name like ".nfs.2005111e.4617" when
// another file takes its name (Apple's nfs_vnops.c, nfs_sillyrename), and only
// then renames the other file. It takes "no such file" for the answer to a call
// that was sent twice, and goes on with that second rename, which this Mac can do
// alone: the file keeps its row until the save takes the name. Any other error ends
// the save.
//
// It does the same for the delete of an open file. Then the file stays, on the
// volume and in the listing. Nothing in the call tells the two apart.
var hiddenNameRe = regexp.MustCompile(`^\.nfs\.[0-9a-f]{8}\.[0-9a-f]{4}$`)

func hiddenName(name string) bool { return hiddenNameRe.MatchString(path.Base(name)) }

// refuseOffline is the answer to a change of a file or folder that is on the
// volume, while there is no link. Nothing has changed yet.
func (h *JuiceMountHandler) refuseOffline(what, name string) error {
	if row, err := h.store.LookupDurable(name); err == nil && row == nil && h.store.LookupByPath(name) == nil && !h.waitsHere(name) {
		return &os.PathError{Op: what, Path: name, Err: os.ErrNotExist}
	}
	jmlog.Info("offline: this change needs the server; refused", "operation", what, "path", name)
	return &os.PathError{Op: what, Path: name, Err: pin.ErrOfflineNotAvailable}
}

// removeOffline decides about a REMOVE or RMDIR without a link: local when this
// Mac can do it alone, or the refusal.
func (h *JuiceMountHandler) removeOffline(name string, save localSave) (local bool, err error) {
	if save.onlyHere(true) {
		return true, nil
	}
	spool := h.spool.Load()
	if spool == nil {
		return false, h.refuseOffline("remove", name)
	}
	if _, ok := spool.pendingDir(name); ok {
		return false, nil // remove has the rule for it
	}
	if err := spool.meta.CheckReplacementUnder(name); err != nil {
		return false, err
	}
	if target, err := spool.Meta().GetPendingSymlink(name); err == nil && target != "" {
		return true, spool.Meta().DeletePendingSymlink(name) // a link that was made offline
	}
	return false, h.refuseOffline("remove", name)
}

// renameOffline refuses a RENAME without a link that needs the volume.
func (h *JuiceMountHandler) renameOffline(oldpath, newpath string, save localSave) error {
	if save.canMoveOffline() {
		return nil
	}
	if spool := h.spool.Load(); spool != nil {
		if _, ok := spool.pendingDir(oldpath); ok {
			return nil
		}
	}
	if hiddenName(newpath) {
		return h.keepOpenFile(oldpath, newpath)
	}
	return h.refuseOffline("rename", oldpath)
}

func (h *JuiceMountHandler) keepOpenFile(name, hidden string) error {
	jmlog.Info("offline: an open file is about to be replaced or deleted; it keeps its name on the server until a save takes it",
		"path", name, "hidden_name", path.Base(hidden))
	return &os.PathError{Op: "rename", Path: name, Err: os.ErrNotExist}
}

// hiddenRenameFailed reports that the rename of an open file to its hidden name
// failed and that there is no link now. The save that wants the name can go on: if
// the volume did the rename after all, the name is free there, and macOS deletes the
// hidden file when the program closes it.
func hiddenRenameFailed(newpath string, err error) bool {
	return hiddenName(newpath) && endedOffline(err)
}

// knownFile is the file that a save takes the name of, as this Mac knows it.
type knownFile struct {
	base  metadata.SpoolBase
	epoch uint64
	waits bool // base and epoch are of the save that waits there
	// offline: the rename is done without the volume.
	offline bool
}

func (h *JuiceMountHandler) knownFile(name string, e *metadata.Entry, offline bool) *knownFile {
	save := h.localSave(name)
	return &knownFile{base: h.knownBase(e, save), epoch: save.epoch, waits: save.waits, offline: offline}
}

// knownBase is the base of a save that takes the name of row e, from what this Mac
// knows: the version that the save waiting there replaces, or the row itself. The
// mirror has no change time. A teammate's change that keeps the length and the date
// is found by its change time, which is after this Mac last heard of the file.
func (h *JuiceMountHandler) knownBase(e *metadata.Entry, save localSave) metadata.SpoolBase {
	heard := time.Now()
	if since := pin.OfflineSince(); !since.IsZero() {
		heard = since
	}
	fromRow := metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: h.fileOf(e.Inode), MtimeNs: rowMtimeNs(e), Len: e.Size, CtimeNs: -heard.UnixNano()}
	if save.waits {
		switch save.base.Kind {
		case metadata.SpoolBaseAbsent, metadata.SpoolBasePresent, metadata.SpoolBaseReplace:
			return save.base
		case metadata.SpoolBaseWeak: // the row has the save's own size and date
			if at := save.created.Add(time.Second); at.Before(heard) { // it is kept in whole seconds
				heard = at
			}
			fromRow.MtimeNs, fromRow.Len, fromRow.CtimeNs = save.base.MtimeNs, save.base.Len, -heard.UnixNano()
		default:
			return metadata.SpoolBase{}
		}
	}
	if fromRow.Ino == 0 || syntheticInode(fromRow.Ino) {
		return metadata.SpoolBase{}
	}
	return fromRow
}

// rowMtimeNs is the date of a row, in whole seconds when it knows no more.
func rowMtimeNs(e *metadata.Entry) int64 {
	if e.MtimeNsecKnown {
		return e.Mtime.UnixNano()
	}
	return e.Mtime.Unix() * 1e9
}

// sinceHeard reports whether st can be the file with the date mtimeNs that this Mac
// knew when it last heard of it. A date in whole seconds is this Mac's own note of a
// change, and can be some moments off (sameDate).
func sinceHeard(st *unix.Stat_t, mtimeNs, heardNs int64) bool {
	near := mtimeNs%1e9 == 0 && time.Duration(st.Mtim.Nano()-mtimeNs).Abs() <= 2*time.Second
	return st.Ctim.Nano() <= heardNs && (near || st.Mtim.Nano() == mtimeNs)
}

// heldSidecar reports that this Mac has the whole current body of a "._" file in
// memory, and its size. macOS reads that file before it saves over the file it
// belongs to, so without a link it must not wait for the mount.
func (h *JuiceMountHandler) heldSidecar(name string) (size int64, held bool) {
	if _, held = h.sidecarServe(name, nil, 0); held {
		_, size, held = h.sidecarCurrentMeta(name)
	}
	return size, held
}

// settleHere ends a rename of a save that exists on this Mac only, when the mirror
// refused it: the volume has no part in it.
func (h *JuiceMountHandler) settleHere(oldpath, newpath string) error {
	if err := errors.Join(h.journalHolds(oldpath), h.journalHolds(newpath)); err != nil {
		return err
	}
	if h.waitsHere(oldpath) {
		return h.settleNames([]string{oldpath, newpath})
	}
	if err := h.store.Delete(oldpath); err != nil {
		return err
	}
	h.dropNameCaches(oldpath)
	return h.settleName(newpath)
}
