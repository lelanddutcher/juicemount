package nfs

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path"

	"golang.org/x/sys/unix"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// THE RENAME OF A FILE THAT IS ON THE SERVER ALREADY.
//
// A long save writes its temporary file for so long that the upload is over when
// the program renames it over the document. That rename goes to the server at once,
// and it removes what has the name there. So it follows the rule of an upload: it
// takes the name only from the file that this Mac shows there (rename_expect.go).
// When a teammate's version has the name, the file goes to a conflict copy beside
// it, and the program's rename succeeds.

// errTheirs: the name on the server has a version that this Mac did not show.
var errTheirs = errors.New("a teammate's version has the name")

// shownFile is what a rename or delete may replace or remove.
type shownFile struct {
	entry   *metadata.Entry // the row of the file list, nil: this Mac shows nothing there
	save    localSave       // the save that waited there
	late    bool            // a teammate's version came after the program asked (late_rename.go)
	ctimeNs int64           // verified server ctime on a retried remove (0: unchecked)
}

// renameKnown renames the server's file from over the file that this Mac shows at
// to. errTheirs: another one is there, and nothing was renamed.
func (h *JuiceMountHandler) renameKnown(from, to string, dest shownFile, guess renameGuess) error {
	ends, d := h.renameEnds(from, to, guess), h.drainer.Load()
	if dest.late && d != nil {
		return errTheirs
	}
	if d == nil || (!d.nsRoute().active() && h.redisClient.Load() == nil && !dest.save.waits) || pin.IsOffline() {
		return ends.rename(0) // a folder that stands for the volume (tests), or a refusal
	}
	if spool := h.spool.Load(); spool != nil && !dest.save.waits && h.unopened(dest.entry) {
		return errTheirs
	}
	var src uint64
	var err error
	var over metadata.FileNow
	known, looked := false, false
	if spool := h.spool.Load(); spool != nil && !dest.save.waits && spool.conflicts.unseen(to, h) != nil {
		if _, err = d.lookNow(d.nsRoute(), d.backendPath(to)); errors.Is(err, os.ErrNotExist) {
			spool.conflicts.over(to, false)
			known, looked = true, true
		} else if err != nil {
			return notSent(err)
		} else {
			return errTheirs
		}
	}
	if !known {
		over, known = dest.shown(h)
	}
	for {
		if !known {
			if looked {
				return errTheirs
			}
			if over, err = dest.lookedAt(d, to); err != nil {
				return notSent(err)
			}
			looked = true
		}
		ends.guess.dst = over.Inode
		if over.Inode == 0 { // the rename itself says whether the file is still there
			if err = ends.rename(wire.RenameFlagNoReplace); errors.Is(err, os.ErrExist) {
				return errTheirs
			}
			return err
		}
		if src == 0 {
			fi, err := ends.look()
			if err != nil {
				return err
			}
			if src = statInode(fi); guess.only != 0 && src != guess.only {
				return &os.PathError{Op: "rename", Path: from, Err: unix.ENOENT} // a teammate's
			}
			ends.guess.src = src
		}
		if over.Inode == src {
			return ends.rename(0) // one file under two names
		}
		var preParentIno uint64
		if ends.we == nil {
			if p, kerr := d.kernelFolder(d.backendPath(to)); kerr == nil {
				preParentIno = p
			} else if p, ok := h.folderNumber(path.Dir(to)); ok {
				preParentIno = p
			}
		}
		if err = h.renameOverChecked(src, over, !looked, func() error { return ends.rename(0) }); errors.Is(err, errControlUnsupported) {
			known = false
			continue
		} else if !nameTaken(err) {
			if errors.Is(err, errExpectNotSaid) {
				return errNotSent
			}
			if err == nil && over.Inode != 0 && over.Inode != src {
				parentIno := preParentIno
				if ends.we != nil {
					parentIno = ends.np.Ino
				}
				d.watchReplacedInode(replacedTarget{
					nfsPath:   to,
					dest:      d.backendPath(to),
					parentIno: parentIno,
					destName:  path.Base(to),
					old:       over,
				})
			}
			return err
		}
		if looked {
			return errTheirs
		}
		known = false
	}
}

// shown is the file that this Mac shows at the name, without a question to the
// server. known is false when the row does not say enough.
func (s shownFile) shown(h *JuiceMountHandler) (over metadata.FileNow, known bool) {
	e := s.entry
	switch {
	case s.save.waits:
		return fileOfBase(s.save.base)
	case e == nil:
		return over, true
	case !e.MtimeNsecKnown:
		return over, false
	}
	over = metadata.FileNow{Inode: h.fileOf(e.Inode), Size: e.Size, MtimeNs: e.Mtime.UnixNano()}
	return over, !syntheticInode(over.Inode) && over.Inode != 0
}

// fileOfBase is the file that a save was to replace.
func fileOfBase(b metadata.SpoolBase) (over metadata.FileNow, known bool) {
	switch b.Kind {
	case metadata.SpoolBaseAbsent:
		return over, true
	case metadata.SpoolBasePresent, metadata.SpoolBaseMoved, metadata.SpoolBaseReplace:
		if b.CtimeNs < 0 {
			// Negative CtimeNs is an upper bound, not an exact ctime: look at the server
			// before replacing so a teammate's same-length/same-mtime edit is detected.
			return metadata.FileNow{Inode: b.Ino, Size: b.Len, MtimeNs: b.MtimeNs}, false
		}
		return metadata.FileNow{Inode: b.Ino, Size: b.Len, MtimeNs: b.MtimeNs, CtimeNs: b.CtimeNs}, b.Ino != 0
	}
	return over, false
}

// lookedAt asks the server. The answer is the file that this Mac showed, also when
// the server has another one by now (baseNow); the rename then says so.
func (s shownFile) lookedAt(d *Drainer, name string) (over metadata.FileNow, err error) {
	rt := d.nsRoute()
	now, err := d.lookNow(rt, d.backendPath(name))
	switch {
	case errors.Is(err, os.ErrNotExist):
		return over, nil
	case err != nil:
		return over, errFUSETimeout
	}
	if s.save.waits {
		if d.saveIsAbout(rt, s.save, d.backendPath(name), &now, false) {
			return fileNow(&now), nil
		}
		return over, errTheirs
	}
	if s.entry == nil || now.Mode&unix.S_IFMT != unix.S_IFREG {
		return over, errTheirs
	}
	if _, other, own := d.showsOther(name, s.entry, fileNow(&now)); other {
		return over, errTheirs
	} else if own || rt.active() || d.ns.redisClient.Load() == nil {
		return fileNow(&now), nil
	}
	base, _, err := d.baseNow(name, s.entry)
	if err != nil {
		return over, errFUSETimeout
	}
	over, known := fileOfBase(base)
	if !known {
		return over, errTheirs
	}
	// If the server already holds a different file than what this Mac showed,
	// fail closed immediately (essential when patch 0048 is absent and cannot
	// bounce the rename with EBUSY, and avoids a doomed rename round trip even
	// when patch 0048 is present).
	there := fileNow(&now)
	if !sameButForCtime(over, there) || (over.CtimeNs != 0 && over.CtimeNs != there.CtimeNs) {
		return over, errTheirs
	}
	return over, nil
}

// comparedInACall is the longest file whose bytes are compared while a program waits
// for its rename or delete. A longer one counts as a teammate's.
const comparedInACall = 32 << 20

// saveIsAbout reports that the server's file now is the one that a waiting save was
// made from, or what this Mac sent of the save already. A rename changes the ctime
// of that file: renamed leaves it out. dest is where the file is.
func (d *Drainer) saveIsAbout(rt drainRoute, save localSave, dest string, now *unix.Stat_t, renamed bool) bool {
	b, there := save.base, fileNow(now)
	switch b.Kind {
	case metadata.SpoolBaseAbsent:
		// A save for a new name whose upload already tried once may have landed
		// without updating its base: recognize only this Mac's own uploaded file.
		if d.placedNow(there) {
			return true
		}
		if rel, err := d.engineRel(dest); err == nil {
			if sent, err := d.spool.Meta().UploadedInode(rel, there.Size); err == nil && sent != 0 && sent == there.Inode {
				return true
			}
		}
		if there.Regular && save.size > 0 && there.Size == save.size && len(save.sum) == sha256.Size && there.Size <= comparedInACall {
			if sum, _, err := d.nsHashFile(rt, dest); err == nil && bytes.Equal(sum, save.sum) {
				return true
			}
		}
		return false
	case metadata.SpoolBaseClaimed: // its upload began
		return there.Inode == b.Ino || b.Carried(there.Size, nil)
	case metadata.SpoolBaseWeak:
		return there.Size == b.Len && there.MtimeNs/1e9 == b.MtimeNs/1e9
	case metadata.SpoolBaseUnknown:
		return true // a row of an old version; its upload does not compare either
	case metadata.SpoolBaseReplace:
		// An upload can have ended without an answer: then the bytes that this Mac
		// sent are there. Only the bytes say so, and a program waits for this.
		if there.Size <= comparedInACall {
			if landed, sent, err := d.ownReplaced(rt, &metadata.SpoolRow{Size: save.size, SHA256: save.sum}, b, dest, now); err == nil && (landed || sent) {
				return true
			}
		}
	}
	if b.CtimeNs < 0 && b.Ino != 0 && (b.Kind == metadata.SpoolBasePresent || b.Kind == metadata.SpoolBaseMoved || b.Kind == metadata.SpoolBaseReplace) {
		if renamed {
			return sameButForCtime(metadata.FileNow{Inode: b.Ino, Size: b.Len, MtimeNs: b.MtimeNs}, there)
		}
		return expectOf(b).matches(now)
	}
	over, known := fileOfBase(b)
	return known && sameButForCtime(over, there) && (renamed || over.CtimeNs == 0 || over.CtimeNs == there.CtimeNs)
}

// fsRenameNew renames a file of the volume to a name that must be free.
func (h *JuiceMountHandler) fsRenameNew(from, to string) error {
	return h.renameEnds(from, to, renameGuess{}).rename(wire.RenameFlagNoReplace)
}

// rowOfAnother reports that row, which came to name with a waiting save (a new
// file, one going beside a version this Mac never showed, or one whose base
// inode differs from row), is of a teammate's file: a listing had put it at the
// save's former name. That file stays there on the server. The save needs a row
// of its own (settleName), and the former name needs the teammate's row back.
// Else two names have one number as soon as the list shows that file again:
// memory then drops this name, the database keeps it, and the upload of the
// save cannot end. Nobody else hears of the rename either: the event would take
// that file's name away in their lists.
func (h *JuiceMountHandler) rowOfAnother(name string, row *metadata.Entry, save localSave) bool {
	if !mirrorIsAnother(h.store, save.base, row) {
		return false
	}
	spool := h.spool.Load()
	if spool == nil {
		return false
	}
	now, ok := spool.LookupActive(name)
	return ok && now.Inode() != 0
}

// settleMovedSave gives the moved save at newpath a mirror row of its own and
// restores the teammate's file at oldpath immediately, marking it unread so a
// following rename into oldpath (such as Blender's second step) goes beside it
// instead of overwriting a version nobody on this Mac has seen.
func (h *JuiceMountHandler) settleMovedSave(oldpath, newpath string, former *metadata.Entry) error {
	if spool := h.spool.Load(); spool != nil {
		if save, ok := spool.LookupActive(newpath); ok {
			if !syntheticInode(save.Inode()) {
				save.inode.Store(h.nextSyntheticInode())
			}
			h.store.RecordSyntheticHandle(save.Inode(), newpath)
		}
	}
	if err := h.settleName(newpath); err != nil {
		return err
	}
	if oldpath == newpath {
		return nil
	}
	restored := false
	if !pin.IsOffline() {
		if err := h.settleName(oldpath); err == nil {
			restored = true
		} else {
			jmlog.Info("rename: could not look at the teammate's file at the old name; keeping its row until the folder is read",
				"path", oldpath, "error", err.Error())
		}
	}
	if !restored && former != nil {
		e := metadata.MakeEntry(oldpath, former.IsDir, former.Size, former.Mtime, former.Inode)
		e.MtimeNsecKnown, e.Mode, e.LocalOnly = former.MtimeNsecKnown, former.Mode, former.LocalOnly
		if err := h.settledRow(e); err != nil {
			jmlog.Info("rename: could not restore the teammate's row at the old name", "path", oldpath, "error", err.Error())
		} else if !pin.IsOffline() {
			h.showAgain(oldpath)
		}
	}
	if now := h.store.LookupByPath(oldpath); now != nil && now.Mode.IsRegular() && (!restored || now.Size > 0) {
		h.noteUnseen(oldpath, now.Inode)
	}
	return nil
}

// noteUnseen records that the server's file at name has not been read on this
// Mac yet, without creating a conflict-copy entry in the menu.
func (h *JuiceMountHandler) noteUnseen(name string, ino uint64) {
	spool := h.spool.Load()
	if spool == nil || spool.conflicts.unseen(name, h) != nil {
		return
	}
	if err := spool.Meta().NoteUnreadFile(name, ino); err != nil {
		jmlog.Warn("spool: an unread file is not recorded", "path", name, "error", err.Error())
		return
	}
	spool.conflicts.reload(spool.Meta())
}

// renameBeside gives the server's file from, which cannot have the name to, a
// conflict name beside it. The operation op holds from and to.
func (h *JuiceMountHandler) renameBeside(source *metadata.Entry, from, to string, op *namespaceOperation) error {
	d := h.drainer.Load()
	rt := d.nsRoute()
	copied, base, wait, err := d.besideName(rt, to)
	switch {
	case wait:
		return errFUSETimeout // the upload of the last copy ends first
	case err != nil:
		return fmt.Errorf("name for a conflict copy: %w", err)
	}
	copyOp := h.namespace.begin([]string{copied})
	if copyOp == nil {
		return errFUSETimeout
	}
	defer copyOp.finish(nil)
	fi, err := h.lstatErr(from)
	if err != nil {
		return err
	}
	there, err := d.lookNow(rt, d.backendPath(to))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return errFUSETimeout
	}
	h.store.NoteOwnWrite(from)
	if over, _ := fileOfBase(base); over.Inode == 0 {
		err = h.fsRenameNew(from, copied)
	} else {
		err = h.renameOver(statInode(fi), over, func() error { return h.fsRename(from, copied) })
	}
	switch {
	case errors.Is(err, os.ErrExist), nameTaken(err), errors.Is(err, errExpectNotSaid):
		return errFUSETimeout // the next try takes another name
	case err != nil:
		op.mutated = !os.IsNotExist(err)
		return err
	}
	op.mutated = true
	jmlog.Warn("rename: a teammate's version has the name of this save; the save is a conflict copy beside it",
		"path", to, "conflict_copy", path.Base(copied))
	h.noteBeside(to, copied, &there, statInode(fi), fi.ModTime().UnixNano(), fi.Size())
	h.used.forget(from, false)
	h.used.is(copied, usedFile{file: statInode(fi), size: fi.Size(), mtimeNs: fi.ModTime().UnixNano(), exact: true})
	settle := func() error {
		if err := h.endReplaced(to); err != nil {
			return err
		}
		if h.store.LookupByPath(from) != nil {
			if err := h.moveRow(from, copied); err != nil {
				return err
			}
		}
		h.dropNameCaches(from)
		h.dropNameCaches(copied)
		if err := h.settleNames([]string{from, copied}); err != nil {
			return err
		}
		return h.showServersFile(d, rt, to, d.backendPath(to))
	}
	op.settle = settle
	if err := settle(); err != nil {
		return err
	}
	h.publishEvent(metadata.MetadataEvent{Op: "rename", Path: copied, OldPath: from, Size: source.Size,
		Mtime: source.Mtime.Unix(), MtimeNsec: uint32(source.Mtime.Nanosecond()), Inode: source.Inode}) //nolint:gosec // below 1e9
	return nil
}

// leaveUploaded lets the save that has its new name in the queue already go to a
// conflict copy: what its upload left on the server under the former name is
// removed later (sent_files.go).
func (h *JuiceMountHandler) leaveUploaded(from, to string, save localSave) error {
	spool := h.spool.Load()
	spool.sent.mu.Lock() // until the row says that the save does not go on with the file
	defer spool.sent.mu.Unlock()
	if save.base.Ino != 0 {
		if err := spool.noteSent(from, save, true); err != nil {
			return err
		}
	}
	row, err := spool.Meta().LookupByPath(to)
	if err != nil {
		return err
	}
	return spool.Meta().SetWaitingBase(row.ID, metadata.SpoolBase{Kind: metadata.SpoolBaseAtomicConflict})
}
