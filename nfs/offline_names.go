package nfs

import (
	"errors"
	"os"
	"path"
	"regexp"
	"sync"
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
//	a file on the volume, offline    a new name: the volume follows later
//	                                 (waiting_moves.go). A delete, and a folder:
//	                                 refused at once, before anything changes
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
	unsent    bool   // the server cannot have its text (metadata.SpoolStore.Unsent)
	file      string // the local copy
	sum       []byte // its checksum and size, when the save is finished
	size      int64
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
	unsent := spool.Meta().Unsent(row.ID)
	return localSave{waits: true, base: base, epoch: epoch, created: row.CreatedAt, file: row.SpoolFile, sum: row.SHA256, size: row.Size, unsent: unsent,
		neverSent: row.DrainAttempts == 0 && row.LastError == "" &&
			(row.DrainState == metadata.DrainWriting || row.DrainState == metadata.DrainReady ||
				(row.DrainState == metadata.DrainDraining && unsent))}
}

// onlyHere reports that the volume has no file of this save under its name. The
// row says "absent" until an upload records, before it sends anything, what it is
// about to put there. An upload can fail to record that. Online the volume is
// therefore asked as soon as one has begun.
func (s localSave) onlyHere(offline bool) bool {
	return s.waits && s.base.Kind == metadata.SpoolBaseAbsent && (s.neverSent || offline)
}

// doneAlone reports that a change of the volume failed because the link went away,
// and that the volume has no part in it: the save is on this Mac only.
func (s localSave) doneAlone(gone bool, err error) bool {
	return s.onlyHere(true) && !os.IsNotExist(err) && endedOffline(gone, err)
}

// endedOffline reports that a call to the volume failed and the link is gone
// (askAgain). A call
// that only ran out of time does not count: it can still take effect later, on
// whatever has the name then. Its names stay held.
func endedOffline(gone bool, err error) bool {
	ended := !errors.Is(err, errFUSETimeout) || errors.Is(err, errCallEnded)
	return err != nil && ended && gone
}

// canMoveOffline reports whether the save can take a new name without the volume.
// A row with the version of a file that it replaces cannot: that file would keep
// the old name on the volume. What a begun upload of the save left there gets the
// new name later (sent_files.go).
func (s localSave) canMoveOffline() bool { return s.waits && !s.overAFile() }

// overAFile reports that the save goes over a file that the volume has under this
// name, and that no upload of it wrote there yet.
func (s localSave) overAFile() bool {
	switch s.base.Kind {
	case metadata.SpoolBasePresent, metadata.SpoolBaseMoved, metadata.SpoolBaseReplace, metadata.SpoolBaseWeak:
		return s.waits
	}
	return false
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
// Mac can do it alone, or the refusal. undo: see putMovesFor.
func (h *JuiceMountHandler) removeOffline(name string, rmdir bool, save localSave, expectCtimeNs int64) (local bool, undo func() error, err error) {
	undo = func() error { return nil }
	if save.onlyHere(true) {
		return true, undo, nil
	}
	spool := h.spool.Load()
	if spool == nil {
		return false, undo, h.refuseOffline("remove", name)
	}
	if row, ok := spool.pendingDir(name); ok {
		if !row.Tried {
			return false, undo, nil // remove has the rule for it
		}
		return false, undo, h.refuseOffline("remove", name)
	}
	if err := spool.meta.CheckReplacementUnder(name); err != nil {
		return false, undo, err
	}
	if rmdir {
		if alone, back, err := h.deleteEmptyDirAlone(name, h.store.LookupByPath(name), false); alone || err != nil {
			return alone, back, err
		}
		return false, undo, h.refuseOffline("remove", name)
	}
	if alone, back, err := h.deleteAloneBounded(name, h.store.LookupByPath(name), save, false, expectCtimeNs); alone || err != nil {
		return alone, back, err
	}
	if target, err := spool.Meta().GetPendingSymlink(name); err == nil && target != "" {
		return true, undo, spool.Meta().DeletePendingSymlink(name) // a link that was made offline
	}
	return false, undo, h.refuseOffline("remove", name)
}

// renameOffline decides about a RENAME without a link: nil when the volume has no part
// in it, what the volume has to do later (waiting_moves.go), or the refusal. late: what
// this Mac shows at newpath is not what the program saw there (late_rename.go).
func (h *JuiceMountHandler) renameOffline(oldpath, newpath string, save localSave, late bool) (*serverChange, error) {
	source := h.store.LookupByPath(oldpath)
	spool := h.spool.Load()
	if spool != nil && !save.waits {
		if row, ok := spool.pendingDir(oldpath); ok && !row.Tried {
			return nil, nil
		}
		if source == nil || source.IsDir {
			return nil, h.refuseOffline("rename", oldpath)
		}
	}
	if hiddenName(newpath) && !save.canMoveOffline() {
		if _, moved := spool.movedTo(oldpath); !moved && !h.movedForSave(oldpath) {
			return nil, h.keepOpenFile(oldpath, newpath)
		}
	}
	dest := h.store.LookupByPath(newpath)
	if late {
		dest = nil // the server's rename finds it, and goes beside it
	}
	return h.moveAlone(oldpath, newpath, source, dest, save)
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
func hiddenRenameFailed(newpath string, gone bool, err error) bool {
	return hiddenName(newpath) && endedOffline(gone, err)
}

// knownFile is the file that a save takes the name of, as this Mac knows it.
type knownFile struct {
	base  metadata.SpoolBase
	epoch uint64
	waits bool // base and epoch are of the save that waits there
	// offline: the rename is done without the volume.
	offline bool
	// own, when set, is the base of the save that moves, after the move.
	own *metadata.SpoolBase
	// held: the file has a hidden name on this Mac, and the server has it at this name
	// still (hidden_names.go). Its base counts, as that of a waiting save does.
	held bool
	// alone: the moving save moves without a server file (a teammate's file sits
	// at its former name), so the new name derives its base from the destination.
	alone bool
}

func (h *JuiceMountHandler) knownFile(name string, e *metadata.Entry, offline bool) *knownFile {
	save := h.localSave(name)
	return &knownFile{base: h.knownBase(e, save), epoch: save.epoch, waits: save.waits, offline: offline}
}

// over is the base of the save that takes the name. now is what the server has
// there, or weak: it did not say. The second of two saves replaces the file that the
// first one was to replace. A change that a teammate made between them was never
// shown here, because this Mac shows its own save, so now must not count.
func (k *knownFile) over(now metadata.SpoolBase, epoch uint64) (metadata.SpoolBase, uint64) {
	switch {
	case !k.waits:
		return k.base, epoch
	case k.base.Kind == metadata.SpoolBaseUnknown && now.Kind != metadata.SpoolBaseWeak:
		return now, epoch // a row of an old version; its upload does not compare either
	}
	return k.base, k.epoch
}

// knownBase is the base of a save that takes the name of row e, from what this Mac
// knows: the version that the save waiting there replaces, or the row itself. The
// mirror has no change time. A teammate's change that keeps the length and the date
// is found by its change time, which is after this Mac last heard of the file.
func (h *JuiceMountHandler) knownBase(e *metadata.Entry, save localSave) metadata.SpoolBase {
	ino := h.numberOnServer(e)
	var heard time.Time
	if since := pin.OfflineSince(); !since.IsZero() {
		heard = h.store.HeardUntil(ino, since) // an app that started without a link heard nothing since
	} else if h.store.Followed() {
		// When following a server, HeardUntil is authoritative in Redis server time
		// (SAVE-71): local e.ObservedAt must not bypass server-time conversion or
		// outrun last_heard when this Mac's clock is ahead of Redis.
		heard = h.store.HeardUntil(ino, time.Now())
	} else if e.ObservedAt > 0 {
		heard = h.store.HeardUntil(ino, time.Unix(0, e.ObservedAt))
	} else if opened := h.store.OpenedAt(); !opened.IsZero() {
		// A row loaded from SQLite at boot has no live ObservedAt: use boot time when
		// not following a server.
		heard = h.store.HeardUntil(ino, opened)
	} else {
		heard = h.store.HeardUntil(ino, time.Now())
	}
	fromRow := metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: ino, MtimeNs: rowMtimeNs(e), Len: e.Size, CtimeNs: -heard.UnixNano()}
	if save.waits {
		switch save.base.Kind {
		case metadata.SpoolBaseAbsent, metadata.SpoolBasePresent, metadata.SpoolBaseReplace, metadata.SpoolBaseAtomicConflict:
			return save.base
		case metadata.SpoolBaseClaimed, metadata.SpoolBaseMoved:
			// claimed: an upload of that save began. The file is the one that it wrote,
			// as recorded, or with bytes that it sent (sentFile).
			return metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: save.base.Ino, MtimeNs: save.base.MtimeNs, CtimeNs: save.base.CtimeNs, Len: save.base.Len}
		case metadata.SpoolBaseWeak: // the row has the save's own size and date
			if at, ok := h.store.ServerTimeFor(save.created.Add(time.Second)); !ok {
				heard = time.Unix(0, 1) // fail safe when local time cannot be mapped to server time
			} else if at.Before(heard) { // it is kept in whole seconds
				heard = at
			}
			fromRow.MtimeNs, fromRow.Len, fromRow.CtimeNs = save.base.MtimeNs, save.base.Len, -heard.UnixNano()
		default:
			return metadata.SpoolBase{}
		}
	}
	if fromRow.Ino == 0 {
		return metadata.SpoolBase{}
	}
	if !save.waits {
		h.addShownBlocks(&fromRow, e)
	}
	return fromRow
}

// numberOnServer is the server's number of the file of row e, 0 when it is not known.
// After a restart only the record of the last upload can know it.
func (h *JuiceMountHandler) numberOnServer(e *metadata.Entry) (ino uint64) {
	if ino = h.fileOf(e.Inode); !syntheticInode(ino) {
		return ino
	}
	if spool := h.spool.Load(); spool != nil {
		ino, _ = spool.Meta().UploadedInode(e.Path, e.Size)
		return ino
	}
	return 0
}

// keepSent keeps what the uploads of two saves left on the volume when the first is
// renamed over the second (over; nil: to a free name), before their rows change. The
// caller calls moved when they have.
//
// alone has made its own record already, and then has the lock (serverChange.record).
func (h *JuiceMountHandler) keepSent(oldpath string, save localSave, newpath string, over *knownFile, unasked bool, alone *serverChange) (moved func(), _ error) {
	left := unasked && save.waits && save.base.Kind == metadata.SpoolBaseClaimed
	var there localSave
	if over != nil && over.waits {
		there = h.localSave(newpath)
	}
	replaced := there.waits && (there.base.Kind == metadata.SpoolBaseClaimed || there.base.Kind == metadata.SpoolBaseReplace && len(there.sum) > 0 && !there.unsent)
	if !left && !replaced {
		return func() {}, nil
	}
	spool := h.spool.Load()
	moved = func() {}
	if alone == nil || alone.sent == nil {
		spool.sent.mu.Lock()
		moved = sync.OnceFunc(spool.sent.mu.Unlock)
	}
	var err error
	if left {
		err = spool.noteSent(oldpath, save, true)
	}
	if err == nil && replaced {
		err = spool.noteSent(newpath, there, false)
	}
	if err != nil {
		moved()
	}
	return moved, err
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
