package nfs

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"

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

// shownFile is what a rename may replace.
type shownFile struct {
	entry *metadata.Entry // the row of the file list, nil: this Mac shows nothing there
	save  localSave       // the save that waited there
}

// renameKnown renames the server's file from over the file that this Mac shows at
// to. errTheirs: another one is there, and nothing was renamed.
func (h *JuiceMountHandler) renameKnown(from, to string, dest shownFile) error {
	d := h.drainer.Load()
	if d == nil || h.redisClient.Load() == nil || pin.IsOffline() {
		return h.fsRename(from, to) // a folder that stands for the volume (tests), or a refusal
	}
	fi, err := h.lstatErr(from)
	if err != nil {
		return err
	}
	src, rename := statInode(fi), func() error { return h.fsRename(from, to) }
	if spool := h.spool.Load(); spool != nil && !dest.save.waits && (spool.conflicts.unseen(to, h) != nil || h.unopened(dest.entry)) {
		return errTheirs
	}
	over, known := dest.shown(h)
	for looked := false; ; {
		if !known {
			if looked {
				return errTheirs
			}
			if over, err = dest.lookedAt(d, to); err != nil {
				return err
			}
			looked = true
		}
		if over.Inode == 0 {
			if err = h.fsRenameNew(from, to); errors.Is(err, os.ErrExist) {
				return errTheirs
			}
			return err
		}
		if over.Inode == src {
			return rename() // one file under two names
		}
		if err = h.renameOver(src, over, rename); !errors.Is(err, errNameTaken) {
			if errors.Is(err, errExpectNotSaid) {
				return errFUSETimeout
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
	case e.LocalOnly || !e.MtimeNsecKnown:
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
		return metadata.FileNow{Inode: b.Ino, Size: b.Len, MtimeNs: b.MtimeNs, CtimeNs: max(b.CtimeNs, 0)}, b.Ino != 0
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
		if b := s.save.base; !fileOfBaseKnown(b) || b.Kind == metadata.SpoolBaseReplace {
			if d.saveIsAbout(rt, s.save, d.backendPath(name), &now, false) {
				return fileNow(&now), nil
			}
		}
		return over, errTheirs
	}
	if s.entry == nil {
		return over, errTheirs
	}
	if rt.active() {
		// Without a mount this look is the only one that there is: what the list
		// shows must be the same file.
		if over, known := s.shown(d.ns); known && (over.Inode != uint64(now.Ino) || over.Size != now.Size || over.MtimeNs != now.Mtim.Nano()) { //nolint:unconvert // int types differ on Darwin
			return over, errTheirs
		}
		return fileNow(&now), nil
	}
	base, err := d.baseNow(name, s.entry)
	if err != nil {
		return over, errFUSETimeout
	}
	over, known := fileOfBase(base)
	if !known {
		return over, errTheirs
	}
	return over, nil
}

func fileOfBaseKnown(b metadata.SpoolBase) bool { _, known := fileOfBase(b); return known }

// comparedInACall is the longest file whose bytes are compared while a program waits
// for its rename or delete. A longer one counts as a teammate's.
const comparedInACall = 32 << 20

// saveIsAbout reports that the server's file now is the one that a waiting save was
// made from, or what this Mac sent of the save already. A rename changes the ctime
// of that file: renamed leaves it out. dest is where the file is.
func (d *Drainer) saveIsAbout(rt drainRoute, save localSave, dest string, now *unix.Stat_t, renamed bool) bool {
	b, there := save.base, fileNow(now)
	switch b.Kind {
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
	over, known := fileOfBase(b)
	return known && sameButForCtime(over, there) && (renamed || over.CtimeNs == 0 || over.CtimeNs == there.CtimeNs)
}

// fsRenameNew renames a file of the volume to a name that must be free.
func (h *JuiceMountHandler) fsRenameNew(from, to string) error {
	me, we := h.writeRoute()
	if we == nil {
		return drainRenameNoReplace(filepath.Join(h.fusePath, from), filepath.Join(h.fusePath, to))
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	op, ob, err := h.writeParent(ctx, me, from)
	if err != nil {
		return notSent(err)
	}
	np, nb, err := h.writeParent(ctx, me, to)
	if err != nil {
		return notSent(err)
	}
	return foregroundErr(we.Rename(ctx, op, ob, np, nb, wire.RenameFlagNoReplace))
}

// renameBeside gives the server's file from, which cannot have the name to, a
// conflict name beside it. The operation op holds from and to.
func (h *JuiceMountHandler) renameBeside(source *metadata.Entry, from, to string, op *namespaceOperation) error {
	d, spool := h.drainer.Load(), h.spool.Load()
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
	case errors.Is(err, os.ErrExist), errors.Is(err, errNameTaken), errors.Is(err, errExpectNotSaid):
		return errFUSETimeout // the next try takes another name
	case err != nil:
		op.mutated = !os.IsNotExist(err)
		return err
	}
	op.mutated = true
	jmlog.Warn("rename: a teammate's version has the name of this save; the save is a conflict copy beside it",
		"path", to, "conflict_copy", path.Base(copied))
	if err := spool.Meta().NoteFileConflict(metadata.FileConflict{Path: to, Copy: copied, There: uint64(there.Ino), //nolint:unconvert // int types differ on Darwin
		Unseen: there.Mode&unix.S_IFMT == unix.S_IFREG && there.Size > 0,
		Ino:    statInode(fi), MtimeNs: fi.ModTime().UnixNano(), Len: fi.Size()}); err != nil {
		jmlog.Warn("spool: a conflict is not recorded", "path", to, "error", err.Error())
	}
	spool.conflicts.reload(spool.Meta())
	settle := func() error {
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
	if err := spool.noteSent(from, save, true); err != nil {
		return err
	}
	row, err := spool.Meta().LookupByPath(to)
	if err != nil {
		return err
	}
	return spool.Meta().SetWaitingBase(row.ID, metadata.SpoolBase{Kind: metadata.SpoolBaseAtomicConflict})
}
