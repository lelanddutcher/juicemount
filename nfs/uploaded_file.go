package nfs

import (
	"errors"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A FILE THAT THIS ROW UPLOADED, WHILE THE ROW STILL WAITS.
//
// An upload can have all its bytes on the server and not end: the application
// uses the name at that moment, a later step fails, or the app stops. The row
// then waits with its local copy, and the application can save into it again.
// The retry meets the version that the row sent before. It must not take a
// teammate's change for that version, and it must not make a conflict copy of
// this Mac's own bytes.
//
// Two things in the row tell them apart (metadata.SpoolBase):
//
//	the checksum of what the upload sent   the server's bytes are read and compared
//	the record of a large file             number, length and both times, exactly as
//	                                       the upload left them: nothing is read
//
// The record is made directly after the upload's own last change to the file. A
// later look could not tell a teammate's change from the upload's. Without a
// record, and with any difference to it, the bytes decide.

// recordUploaded makes the record. It reports false, and changes nothing, for a
// small file (reading it costs less than one more call for each upload) and when
// anything about the file is not as this upload left it.
func (d *Drainer) recordUploaded(rt drainRoute, row *metadata.SpoolRow, dest string, ino uint64, mtime time.Time) bool {
	if row.Size <= directMaxBytes || mtime.IsZero() {
		return false
	}
	if drainRecordHook != nil {
		drainRecordHook(dest)
	}
	st, err := d.lookNow(rt, dest)
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Ino) != ino ||
		st.Size != row.Size || st.Mtim.Nano() != mtime.UnixNano() {
		return false
	}
	if err := d.spool.Meta().ClaimUploaded(row.ID, ino, st.Mtim.Nano(), st.Ctim.Nano(), st.Size); err != nil {
		log.Printf("drainer: record the uploaded file of row %d: %v", row.ID, err)
		return false
	}
	return true
}

var drainRecordHook func(dest string) // tests only

// uploadedAtName is the file of a waiting row that is on the server already.
type uploadedAtName struct {
	d    *Drainer
	rt   drainRoute
	ino  uint64
	st   unix.Stat_t
	base metadata.SpoolBase
	same bool // the file was still as in st directly before the rename
}

// uploadedAt returns the file on the volume that the save waiting at name
// uploaded, or nil. The row says that it can be there; only the volume says that
// it is. An error means that the volume did not answer.
//
// before runs directly before the volume is asked, and only then. A rename
// gives the wait for its questions ahead (ask_ahead.go): without it this look
// walked the path through the kernel with one round trip for each folder,
// 2.6 s for a save in a folder eight levels deep on a far link.
func (h *JuiceMountHandler) uploadedAt(name string, before func()) (*uploadedAtName, error) {
	spool, d := h.spool.Load(), h.drainer.Load()
	if spool == nil || d == nil || pin.IsOffline() {
		return nil, nil
	}
	row, err := spool.Meta().LookupByPath(name)
	if err != nil || row == nil {
		return nil, nil //nolint:nilerr // no waiting save
	}
	base, _ := d.rowDrainBase(row)
	// The next upload of a save can take the file of its first one as the file that it
	// replaces (ReplaceOwnUpload). The mirror still shows the file from before that first
	// upload, and without this the rename would take the save's own file for a teammate's
	// (rowOfAnother) and leave it under the old name. A file that the mirror shows is
	// moved as the one that the save replaces (overAFile), as before.
	ownReplaced := base.Kind == metadata.SpoolBaseReplace && mirrorIsAnother(h.store, base, h.store.LookupByPath(name))
	if base.Kind != metadata.SpoolBaseClaimed && !ownReplaced {
		return nil, nil
	}
	u := &uploadedAtName{d: d, rt: d.nsRoute(), ino: base.Ino, base: base}
	if before != nil {
		before()
	}
	if hook := h.testUploadedLook; hook != nil {
		hook()
	}
	u.st, err = u.look(name)
	if errors.Is(err, errServerRefuses) || errors.Is(err, metadata.ErrMirrorConflict) {
		err = nil // trying again does not help; u.st is the kernel's answer, and the record stays behind (verify)
	}
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil, nil
	case err != nil:
		return nil, errFUSETimeout
	case uint64(u.st.Ino) != base.Ino || u.st.Mode&unix.S_IFMT != unix.S_IFREG:
		return nil, nil // another client's
	case ownReplaced && !expectOf(base).matches(&u.st):
		return nil, nil // a teammate changed the file since the upload took it
	}
	return u, nil
}

func (u *uploadedAtName) look(name string) (unix.Stat_t, error) {
	if u.rt.active() {
		return u.d.nsLstatUnixBounded(u.rt, name, drainBaseProbeTimeout)
	}
	st, err, ok := lstatUnixWithTimeout(filepath.Join(u.d.fuseRoot, name), drainBaseProbeTimeout)
	if !ok {
		return st, errFUSETimeout
	}
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return st, err
	}
	return u.d.askServer(name, st)
}

// verify looks again directly before each try of the rename on the volume (renameEnds
// calls it after the look at the new name). The rows have moved since the first look,
// and a teammate can have changed or replaced the file meanwhile, also while a try had
// no answer. Such a file is not the save's to move: errTheirs, and the save goes beside
// it. A look without the server's answer counts as a change, also the kernel's answer
// alone (errServerRefuses), which can be old: the save's own file, if it was, is removed
// later when its bytes say so (sent_files.go). No free place in the helper is waited for
// (whenFree). No rename of JuiceFS compares the version of the file that it moves, so
// about one trip to the server stays open.
func (u *uploadedAtName) verify(name string) error {
	if hook := uploadedBeforeMoveHook.Load(); hook != nil {
		(*hook)()
	}
	st, err := u.look(name)
	if errors.Is(err, enginehost.ErrNoPlace) {
		return err
	}
	if u.same = err == nil && sameFile(&st, &u.st); !u.same {
		return errTheirs
	}
	return nil
}

var uploadedBeforeMoveHook atomic.Pointer[func()] // tests only

// moved follows this Mac's own rename to name, which gave the file another
// change time. The record goes with it only if the file was as recorded before.
// Without it the next upload reads the file and compares the bytes.
func (u *uploadedAtName) moved(name string) {
	if !u.same || !claimedOriginal(u.base, &u.st) {
		return
	}
	st, err := u.look(name)
	if err != nil || uint64(st.Ino) != u.ino || st.Size != u.st.Size || st.Mtim.Nano() != u.st.Mtim.Nano() {
		return
	}
	row, err := u.d.spool.Meta().LookupByPath(name)
	if err != nil || row == nil {
		return
	}
	if _, err := u.d.spool.Meta().MoveUploaded(row.ID, u.ino, u.st.Ctim.Nano(), st.Ctim.Nano()); err != nil {
		log.Printf("drainer: %v", err)
	}
}

// refusedEnds writes one log line for each file and minute.
type refusedEnds struct {
	mu   sync.Mutex
	last map[string]time.Time
}

func (d *Drainer) noteRefusedEnd(name string) {
	r, now := &d.refusedEnds, time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if now.Sub(r.last[name]) < time.Minute {
		return
	}
	if r.last == nil || len(r.last) >= 4096 {
		r.last = make(map[string]time.Time) // at worst a line comes twice
	}
	r.last[name] = now
	jmlog.Info("drain: the last step of an upload was refused because its name is in use; the upload waits", "path", name)
}
