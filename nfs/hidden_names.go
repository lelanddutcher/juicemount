package nfs

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/metadata"
)

// THE OLD FILE KEEPS ITS NAME UNTIL THE NEW ONE IS THERE.
//
// A program has x open to read it, and another one saves x by rename. The NFS client
// sees that x is open, and does two renames (macOS nfs_sillyrename, Linux
// nfs_sillyrename):
//
//	rename x     -> .nfs.2005111e.4617      (Linux: ".nfs" and 24 hex digits)
//	rename x.tmp -> x
//	...                                      the program closes the old x
//	remove .nfs.2005111e.4617
//
// The first rename went to the server at once, and the second one waits for the
// upload of the save. For those seconds the server had no x at all: a teammate got
// "no such file", and when the program closed the old file, the server had neither
// version until the upload.
//
// So the first rename gives the server's file its hidden name as a second name (a
// hard link), and x keeps it. This Mac shows the rename as it was asked. Then:
//
//	the next rename puts a save that exists on this Mac only at x   the save replaces
//	                                                                the server's file,
//	                                                                which keeps x until
//	                                                                the upload (base
//	                                                                "replace")
//	nothing takes x within hiddenHoldFor (a delete of an open file),  x goes on the
//	  or a change of this Mac needs x, the hidden name or a folder   server, if it is
//	  above them, or the app stops                                   still that file
//
// The hidden name is on the server the whole time, so the program reads the old
// bytes through it, also after the upload, and its close removes it as before.
//
// Nothing in the first rename tells a save from the delete of an open file: only the
// next call does. That is why the server keeps both names for this short time, and
// not just one of them.
//
// WHAT TWO NAMES OF ONE FILE NEED
//
//   - A record on this Mac's disk, before the server gets the second name
//     (metadata.HiddenHold). An app that crashes, is killed, or stops without a link
//     ends the hold at its next start. So a deleted file does not come back.
//   - x goes only as the file that was held. juicefs compares inside the unlink
//     (patch 0058), as a teammate can save x at any moment.
//   - What the program writes into its open file is for that file alone, but the bytes
//     would be in x too, and a teammate would read them there. So the first change
//     through the hidden name takes x away first (ownFileFirst). x is then missing
//     until the upload, as it was for every such save before.
//   - Each change of a name of a file moves its change time. This Mac's own ones are
//     noted (ownNames), so that the save does not take them for a teammate's. Any other
//     change of the file after the first rename is a teammate's: x stays.
//   - A save that is made at x without a link, in the time of the hold, replaces the
//     held file, and the uploader ends the hold before it sends anything there.

// hiddenHoldFor is how long x stays on the server when no save takes it. The NFS
// client sends the second rename as soon as the first one is answered.
const hiddenHoldFor = 500 * time.Millisecond

// hiddenAfterStart is the same for a hold of the run before. The client comes back
// with the save's rename when its connection is there again. When it comes later, the
// save finds the name free.
const hiddenAfterStart = 2 * time.Second

// hiddenAskedFor is how long a hold waits for a save whose rename to its name was
// answered "try later". A client comes back after 4 to 5 seconds, then after 8 to 10.
const hiddenAskedFor = 30 * time.Second

const (
	// After hiddenQuickTries without an answer of the server a hold is tried less often.
	hiddenQuickTries = 20
	hiddenSlowTry    = 5 * time.Second
	// hiddenFolderFor is how long the folder of a held file is looked for.
	hiddenFolderFor = time.Minute
	// hiddenFolderLooks bounds one such search in the folder above.
	hiddenFolderLooks = 2000
)

// hiddenRefuseFor is how long transient resource/lease refusals (EROFS, ENOSPC,
// EDQUOT) are retried before a hold stops retrying (matching moveGivesUpAfter).
var hiddenRefuseFor = moveGivesUpAfter

var sillyNameRe = regexp.MustCompile(`^\.nfs(\.[0-9a-f]{8}\.[0-9a-f]{4}|[0-9a-f]{24})$`)

// sillyName reports a hidden name that an NFS client of macOS or Linux gives an open
// file before it renames another file over it or deletes it.
func sillyName(name string) bool { return sillyNameRe.MatchString(path.Base(name)) }

// hiddenHold is a file of the server that has its name and a hidden name, because the
// NFS client gave it the hidden one.
type hiddenHold struct {
	name, hidden string
	file         uint64             // the server's number of the file
	folder       uint64             // of its folder, 0: not known
	base         metadata.SpoolBase // what the save that takes the name replaces: that file
	epoch        uint64
	// linked: the hidden name is a second name of the server's file. Else a save that
	// waits here got the hidden name, and the server has the file at its name only.
	linked bool
	// beforeOK: pre-link stat confirmed the server file matched what this Mac knew
	// (or its own write), so advancing k.base.CtimeNs past our link is safe.
	beforeOK bool
	// verifyReplace, when non-zero on a SpoolBaseAtomicConflict hold created solely
	// because the mirror row disagreed with h.used, holds the mirror's knownBase so
	// checkBeforeLink can confirm whether the live server file actually matches both
	// h.used and OwnBytesMarked (a lagging mirror row behind this Mac's own write).
	verifyReplace metadata.SpoolBase
	// at is the file when it got the hidden name. Without a number: not known.
	at metadata.FileNow
	// recovered: of the run before. Nobody knows whether the server got the second name.
	recovered bool

	timer          *time.Timer
	tries, refused int
	refusedAt      time.Time // when transient refusals (EROFS/ENOSPC/EDQUOT) began
	lost           time.Time // since when its folder is not found
	// until: a save's rename to the name was answered "try later"; the client comes back
	// with it, and the hold waits for it until then.
	until time.Time
	why   string // why it ended, for the log
}

func (k *hiddenHold) record(taken bool) metadata.HiddenHold {
	return metadata.HiddenHold{Hidden: k.hidden, Name: k.name, File: k.base, Folder: k.folder, Linked: k.linked, Taken: taken,
		AtMtimeNs: k.at.MtimeNs, AtLen: k.at.Size, Epoch: k.epoch}
}

// unchanged reports that st is the held file, and that only this Mac changed anything
// of it since it got the hidden name.
func (k *hiddenHold) unchanged(st *unix.Stat_t) bool {
	if k.base.Kind == metadata.SpoolBaseAtomicConflict {
		return false
	}
	was := k.base
	if k.at.MtimeNs != 0 { // the row of this Mac can be some moments behind its own writes
		was.MtimeNs, was.Len = k.at.MtimeNs, k.at.Size
	}
	return expectOf(was).matches(st)
}

type hiddenHolds struct {
	mu sync.Mutex
	by map[string]*hiddenHold // by name
	n  atomic.Int32           // len(by)
	// shared are the files with both names on the server, by number: those of by, and
	// after a save took the name until its upload replaces the file.
	shared  map[uint64]*hiddenHold
	sharedN atomic.Int32
	stopped bool
}

// ownNames is up to when the change time of a file of the server is this Mac's own:
// it changed one of the names. The change is noted only when the file was as this Mac
// knew it just before (nothing of a teammate's is behind it).
var ownNames ownNameTimes

type ownNameTimes struct {
	mu    sync.Mutex
	until map[uint64]int64
}

const ownNamesMax = 4096

func (o *ownNameTimes) of(file uint64) int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.until[file]
}

func (o *ownNameTimes) set(file uint64, until time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if until.IsZero() {
		delete(o.until, file)
		return
	}
	if o.until == nil {
		o.until = make(map[uint64]int64)
	}
	if len(o.until) >= ownNamesMax { // the rows of the saves have it too
		for f, at := range o.until {
			if time.Since(time.Unix(0, at)) > time.Hour {
				delete(o.until, f)
			}
		}
		if len(o.until) >= ownNamesMax {
			clear(o.until)
		}
	}
	o.until[file] = until.UnixNano()
}

func (h *JuiceMountHandler) ownTime(local time.Time) (time.Time, bool) {
	if h == nil || h.store == nil {
		return local, true
	}
	return h.store.ServerTimeAt(local)
}

func (h *JuiceMountHandler) ownTimeUpper(local time.Time) (time.Time, bool) {
	if h == nil || h.store == nil {
		return local, true
	}
	return h.store.ServerTimeUpperAt(local)
}

func (h *JuiceMountHandler) ownStampTime(local time.Time, postCtimeNs int64) (time.Time, bool) {
	if h == nil || h.store == nil {
		return local, true
	}
	return h.store.OwnStampTimeAt(local, postCtimeNs)
}

// postOwnAttrCtime reads the server file's ctime immediately after our own
// verified attribute change (chmod or date) when the file still matches the
// expected inode, size, and mtime. Returns 0 if unavailable or mismatched.
func (h *JuiceMountHandler) postOwnAttrCtime(rel string, ino uint64, size, mtimeNs int64) int64 {
	d := h.drainer.Load()
	if d == nil || ino == 0 || syntheticInode(ino) {
		return 0
	}
	st, err := d.lookNow(d.nsRoute(), rel)
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Ino) != ino || st.Size != size { //nolint:unconvert // int types differ on Darwin
		return 0
	}
	near := mtimeNs%1e9 == 0 && time.Duration(st.Mtim.Nano()-mtimeNs).Abs() <= 2*time.Second
	if !near && st.Mtim.Nano() != mtimeNs {
		return 0
	}
	return st.Ctim.Nano()
}

// ownNameChange runs change, which changes a name of the server's file. The caller has
// looked: the file is as this Mac knew it.
func (h *JuiceMountHandler) ownNameChange(file uint64, change func() error) error {
	was := ownNames.of(file)
	preStamped := false
	if until, ok := h.ownTimeUpper(time.Now().Add(ownRenameTakes)); ok {
		ownNames.set(file, until) // an answer can be lost
		preStamped = true
	}
	revert := func() {
		if !preStamped {
			return
		}
		if was == 0 {
			ownNames.set(file, time.Time{}) // nothing has changed (or anchor expired)
		} else {
			ownNames.set(file, time.Unix(0, was))
		}
	}
	err := change()
	switch {
	case err == nil || errors.Is(err, os.ErrNotExist):
		if !h.ownNameChanged(file) {
			revert()
		}
	case nameTaken(err) || errors.Is(err, errExpectNotSaid):
		revert()
	}
	return err
}

func (h *JuiceMountHandler) ownNameChanged(file uint64) bool {
	h.store.NoteOwnChange(file)
	now, ok := h.ownStampTime(time.Now(), 0)
	if !ok {
		return false
	}
	ownNames.set(file, now)
	if spool := h.spool.Load(); spool != nil {
		if err := spool.Meta().OwnNameChange(file, now.UnixNano()); err != nil {
			jmlog.Warn("cannot write down when this Mac changed a name; after a restart a save over that file can become a conflict copy", "error", err.Error())
		}
	}
	return true
}

// asKnown reports that the server's file at rel is as this Mac knows it, just before this
// Mac changes its rights or its date. Only then is the new change time this Mac's own
// (ownNames / NoteVerifiedOwnChange): a teammate's change that this Mac has not heard of
// must not hide behind it.
func (h *JuiceMountHandler) asKnown(rel string, row *metadata.Entry) bool {
	d := h.drainer.Load()
	if d == nil || row == nil || !row.Mode.IsRegular() {
		return false
	}
	st, err := d.lookNow(d.nsRoute(), rel)
	if err != nil {
		return false
	}
	base := h.knownBase(row, h.localSave(rel))
	if base.Kind != metadata.SpoolBaseReplace {
		return false
	}
	if base.CtimeNs < 0 && h.store.Followed() {
		// The row's ObservedAt also moves with this Mac's own in-place writes, which do
		// not compare the server file first. Bound the look by HeardUntil (never 0, which
		// would mean unchecked) so an unheard peer edit cannot hide behind a later attr stamp.
		base.CtimeNs = -max(h.store.HeardUntil(base.Ino, time.Now()).UnixNano(), 1)
	}
	return expectOf(base).matches(&st)
}

// noteVerifiedOwnAttr records that this Mac just moved the change time of the server's
// file ino (rights or date) after asKnown confirmed it matched this Mac's known version.
// It updates both ownNames and the store's persistent heard table so a subsequent save
// (including after a restart before the first SCAN) does not mistake this Mac's own
// attribute change for a teammate's edit.
func (h *JuiceMountHandler) noteVerifiedOwnAttr(ino uint64) {
	h.noteVerifiedOwnAttrAt(ino, 0)
}

func (h *JuiceMountHandler) noteVerifiedOwnAttrAt(ino uint64, postCtimeNs int64) {
	if ino == 0 || syntheticInode(ino) {
		return
	}
	if now, ok := h.ownStampTime(time.Now(), postCtimeNs); ok {
		ownNames.set(ino, now)
	}
	h.store.NoteVerifiedOwnChangeAt(ino, postCtimeNs)
}

// heldName reports a file that keeps name on the server for the save that takes it.
func (h *JuiceMountHandler) heldName(name string) *hiddenHold {
	if h == nil || h.hidden.n.Load() == 0 {
		return nil
	}
	h.hidden.mu.Lock()
	defer h.hidden.mu.Unlock()
	return h.hidden.by[name]
}

// isHeld reports that k has not ended.
func (h *JuiceMountHandler) isHeld(k *hiddenHold) bool { return h.heldName(k.name) == k }

// hidesAsLink reports that the rename of oldpath to newpath gives a file of the server a
// hidden name, and that the file can keep oldpath meanwhile. file is its number.
func (h *JuiceMountHandler) hidesAsLink(oldpath, newpath string, source, dest *metadata.Entry, save localSave) (file uint64, ok bool) {
	if !h.hides(oldpath, newpath) {
		return 0, false
	}
	if source == nil || !source.Mode.IsRegular() || source.LocalOnly || dest != nil || save.waits || h.movedForSave(oldpath) {
		return 0, false
	}
	if spool := h.spool.Load(); spool == nil || spool.waitsForUpload(oldpath) || h.drainer.Load() == nil {
		return 0, false
	}
	if file = h.numberOnServer(source); file == 0 || syntheticInode(file) {
		return 0, false
	}
	return file, true
}

// hidesSave reports that the rename of oldpath to newpath gives a save that waits here a
// hidden name, and that the server's file which the save replaces can keep oldpath. A
// program saves again while another one holds the save before; that save then goes to
// the hidden name on this Mac alone, as a new file. over is the base that the next save
// at oldpath takes.
func (h *JuiceMountHandler) hidesSave(oldpath, newpath string, dest *metadata.Entry, save localSave) (over metadata.SpoolBase, ok bool) {
	if !sillyName(newpath) || sillyName(oldpath) || path.Dir(oldpath) != path.Dir(newpath) || pin.IsOffline() || dest != nil || !save.waits {
		return over, false
	}
	switch save.base.Kind {
	case metadata.SpoolBaseReplace, metadata.SpoolBasePresent:
	default:
		return over, false // nothing on the server, or an upload that began: as before
	}
	h.hidden.mu.Lock()
	stopped := h.hidden.stopped
	h.hidden.mu.Unlock()
	if stopped || save.base.Ino == 0 || syntheticInode(save.base.Ino) || h.drainer.Load() == nil {
		return over, false
	}
	over = save.base
	if over.Kind == metadata.SpoolBasePresent {
		over = metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: over.Ino, MtimeNs: over.MtimeNs, CtimeNs: over.CtimeNs, Len: over.Len}
	}
	over.Keep = false
	return over, true
}

// hides reports that the rename of oldpath to newpath is the hidden name that an NFS
// client gives an open file, and that a hold can begin now.
func (h *JuiceMountHandler) hides(oldpath, newpath string) bool {
	if !sillyName(newpath) || sillyName(oldpath) || path.Dir(oldpath) != path.Dir(newpath) || pin.IsOffline() {
		return false
	}
	h.hidden.mu.Lock()
	defer h.hidden.mu.Unlock()
	return !h.hidden.stopped
}

// errNotThatFile: the server has another file than the one that this Mac shows at the
// name. The hidden name is then given by a rename, as before.
var errNotThatFile = errors.New("the server has another file at the name")

// prepareHold writes down that the server's file of base gets the hidden name and keeps
// its own. nil: that is not possible, and the file is renamed as before.
func (h *JuiceMountHandler) prepareHold(name, hidden string, base metadata.SpoolBase, epoch uint64, linked bool) *hiddenHold {
	k := &hiddenHold{name: name, hidden: hidden, file: base.Ino, base: base, epoch: epoch, linked: linked}
	if dir := path.Dir(name); dir != "." {
		if row := h.store.LookupByPath(dir); row != nil && row.IsDir {
			if ino := h.fileOf(row.Inode); !syntheticInode(ino) {
				k.folder = ino
			}
		}
	}
	if err := h.spool.Load().Meta().PutHiddenHold(k.record(false)); err != nil {
		jmlog.Warn("rename: cannot write down that an open file keeps its name on the server; it gets the hidden name alone", "path", name, "error", err.Error())
		return nil
	}
	if linked {
		// The server can have the second name for longer than this Mac has power.
		(&juiceFS{handler: h}).flushNames(true, hidden)
	}
	return k
}

// checkBeforeLink checks st (read from the server before creating the hard link)
// against k.base so a teammate's pre-link in-place edit is never silently adopted
// or blessed by our link's ctime update.
func (k *hiddenHold) checkBeforeLink(h *JuiceMountHandler, st *unix.Stat_t) {
	if st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Ino) != k.file { //nolint:unconvert // int types differ on Darwin
		return
	}
	if k.base.Kind == metadata.SpoolBaseAtomicConflict {
		if k.verifyReplace.Kind != metadata.SpoolBaseReplace || k.verifyReplace.Ino != k.file {
			return
		}
		used, ok := h.used.at(k.name)
		if !ok || !h.usedMatchesNow(k.name, used, fileNow(st)) {
			return
		}
		bound := max(-k.verifyReplace.CtimeNs, ownNames.of(k.file))
		ctimeOK := k.verifyReplace.CtimeNs < 0 && st.Ctim.Nano() <= bound
		if ctimeOK && h.store.OwnBytesMarked(k.name, st.Size, time.Unix(0, st.Mtim.Nano())) {
			k.base = k.verifyReplace
			k.base.MtimeNs, k.base.Len = st.Mtim.Nano(), st.Size
			k.beforeOK = true
			k.at = fileNow(st)
		}
		return
	}
	if expectOf(k.base).matches(st) {
		k.beforeOK = true
		k.at = fileNow(st)
		return
	}
	bound := max(-k.base.CtimeNs, ownNames.of(k.file))
	ctimeOK := k.base.CtimeNs < 0 && st.Ctim.Nano() <= bound
	if ctimeOK && h.store.OwnBytesMarked(k.name, st.Size, time.Unix(0, st.Mtim.Nano())) {
		k.beforeOK = true
		k.at = fileNow(st)
		k.base.MtimeNs, k.base.Len = st.Mtim.Nano(), st.Size
	}
}

// linkHidden gives the server's file of k its second name, the hidden one.
func (h *JuiceMountHandler) linkHidden(k *hiddenHold) error {
	// What this Mac wrote into the file goes out first: else that moves its date later.
	h.invalidateWriteFDs(k.name, false)
	err := h.linkHiddenOnce(k)
	if err == nil || errors.Is(err, errNotThatFile) {
		return err
	}
	// The answer can be lost while the link is made.
	if d := h.drainer.Load(); d != nil {
		st, lookErr := d.lookNow(d.nsRoute(), k.hidden)
		if lookErr == nil && uint64(st.Ino) == k.file { //nolint:unconvert // int types differ on Darwin
			return nil
		}
		if lookErr == nil && errors.Is(err, os.ErrExist) {
			return errNotThatFile // another file has the hidden name; a rename replaces it
		}
	}
	return err
}

func (h *JuiceMountHandler) linkHiddenOnce(k *hiddenHold) error {
	me, we := h.writeRoute()
	if we == nil {
		nameRel, err := writeRel(k.name, false)
		if err != nil {
			return &os.PathError{Op: "link", Path: k.name, Err: err}
		}
		hiddenRel, err := writeRel(k.hidden, false)
		if err != nil {
			return &os.PathError{Op: "link", Path: k.hidden, Err: err}
		}
		ensurePinnedRoot(h.fusePath)
		srcDir, srcBase, err := splitPinnedRel(nameRel, false)
		if err != nil {
			return &os.PathError{Op: "link", Path: k.name, Err: err}
		}
		srcFD, folder, rootDev, err := openPinnedDir(h.fusePath, srcDir)
		if err != nil {
			return &os.PathError{Op: "link", Path: k.name, Err: err}
		}
		var st unix.Stat_t
		err = ignoringEINTR(func() error {
			return unix.Fstatat(srcFD, srcBase, &st, unix.AT_SYMLINK_NOFOLLOW)
		})
		_ = unix.Close(srcFD)
		if err != nil {
			return &os.PathError{Op: "link", Path: k.name, Err: err}
		}
		if uint64(st.Dev) != rootDev { //nolint:unconvert // int32 on Darwin
			return &os.PathError{Op: "link", Path: k.name, Err: syscall.EXDEV}
		}
		full := path.Join(h.fusePath, nameRel)
		if lstat := kernelLstat; !isDefaultHook(lstat, defaultKernelLstatPtr) {
			if err := lstat(full, &st); err != nil {
				return &os.PathError{Op: "link", Path: k.name, Err: err}
			}
		}
		if uint64(st.Ino) != k.file || uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG { //nolint:unconvert // int types differ on Darwin
			return errNotThatFile
		}
		k.folder = uint64(folder.Ino) //nolint:unconvert // int types differ on Darwin
		k.checkBeforeLink(h, &st)
		return mountLink(full, path.Join(h.fusePath, hiddenRel))
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	return whenFree(ctx, func() error {
		_, _, np, nb, err := h.writeParents(ctx, me, k.name, k.hidden)
		if err != nil {
			return notSent(err)
		}
		before, statErr := me.Stat(ctx, NodeRef{Ino: k.file, RelPath: k.name})
		if errors.Is(statErr, os.ErrNotExist) {
			return errNotThatFile
		}
		if statErr != nil {
			return foregroundErr(statErr)
		}
		stBefore := engineUnixStat(before)
		k.checkBeforeLink(h, &stBefore)
		// By the number: the program has this file open, also when a teammate has put
		// another one at the name meanwhile. That one keeps the name.
		_, err = we.Link(ctx, NodeRef{Ino: k.file, RelPath: k.name}, np, nb)
		if errors.Is(err, os.ErrNotExist) {
			return errNotThatFile // gone on the server: a rename finds out what to answer
		}
		if err == nil {
			k.folder = np.Ino
		}
		return foregroundErr(err)
	})
}

// holdHidden: the server's file of k has its hidden name on this Mac, and keeps its
// name on the server for hiddenHoldFor.
func (h *JuiceMountHandler) holdHidden(k *hiddenHold) {
	if k.linked && k.beforeOK {
		k.base.CtimeNs = -time.Now().UnixNano()
	}
	if err := h.spool.Load().Meta().PutHiddenHold(k.record(false)); err != nil {
		jmlog.Warn("rename: cannot write down when an open file got its hidden name", "path", k.name, "error", err.Error())
	}
	h.addHold(k, hiddenHoldFor)
	jmlog.Info("rename: an open file gets a hidden name; the server keeps its name until a save takes it",
		"path", k.name, "hidden_name", path.Base(k.hidden))
}

func (h *JuiceMountHandler) addHold(k *hiddenHold, wait time.Duration) {
	h.hidden.mu.Lock()
	defer h.hidden.mu.Unlock()
	if h.hidden.by == nil {
		h.hidden.by = make(map[string]*hiddenHold)
	}
	if was := h.hidden.by[k.name]; was != nil {
		was.timer.Stop()
		if was.file != k.file {
			// Not seen: a new file at the name ends the hold first (hiddenFirst). The
			// former file then keeps the name: a second file, never a lost one.
			jmlog.Warn("rename: a name was held twice; the former file keeps it on the server", "path", k.name)
		}
	} else {
		h.hidden.n.Add(1)
	}
	h.hidden.by[k.name] = k
	h.shareLocked(k)
	k.timer = time.AfterFunc(wait, func() { h.holdEnds(k) })
}

func (h *JuiceMountHandler) shareLocked(k *hiddenHold) {
	if !k.linked {
		return
	}
	if h.hidden.shared == nil {
		h.hidden.shared = make(map[uint64]*hiddenHold)
	}
	h.hidden.shared[k.file] = k
	h.hidden.sharedN.Store(int32(len(h.hidden.shared))) //nolint:gosec // a handful
}

// loadHolds goes on with the holds of the run before.
func (h *JuiceMountHandler) loadHolds(spool *SpoolStore) {
	list, err := spool.Meta().HiddenHolds()
	if err != nil {
		jmlog.Warn("cannot read which files keep their name on the server for a save", "error", err.Error())
		return
	}
	for _, r := range list {
		k := &hiddenHold{name: r.Name, hidden: r.Hidden, file: r.File.Ino, folder: r.Folder, base: r.File, epoch: r.Epoch, linked: r.Linked, recovered: true,
			at: metadata.FileNow{Inode: r.File.Ino, Size: r.AtLen, MtimeNs: r.AtMtimeNs}}
		if !r.Taken {
			h.addHold(k, hiddenAfterStart)
			continue
		}
		_, waits := spool.moveOf(k.file) // its delete, made without a link
		if !waits && h.store.LookupByInode(k.file) == nil && h.store.LookupByPath(k.hidden) == nil {
			h.dropRecord(k) // the program has closed the file
			continue
		}
		h.hidden.mu.Lock()
		h.shareLocked(k)
		h.hidden.mu.Unlock()
	}
}

// endLocked takes k out of the holds.
func (h *JuiceMountHandler) endLocked(k *hiddenHold) {
	if h.hidden.by[k.name] == k {
		delete(h.hidden.by, k.name)
		h.hidden.n.Add(-1)
		if k.timer != nil {
			k.timer.Stop()
		}
	}
}

func (h *JuiceMountHandler) stopTimer(k *hiddenHold) {
	h.hidden.mu.Lock()
	if k.timer != nil {
		k.timer.Stop()
	}
	h.hidden.mu.Unlock()
}

// takeHidden ends the hold of k, and the server's file keeps the name: for the save
// that came and replaces it, because a teammate has changed it, or because the server
// refused to remove x while .nfs... remains linked.
// SQLite is updated before removing k from memory so hold completion is strictly ordered.
func (h *JuiceMountHandler) takeHidden(k *hiddenHold) {
	h.stopTimer(k)
	if !k.linked {
		h.dropRecord(k)
	} else if err := h.spool.Load().Meta().PutHiddenHold(k.record(true)); err != nil {
		jmlog.Warn("rename: cannot write down that a save took a name", "path", k.name, "error", err.Error())
	}
	h.hidden.mu.Lock()
	h.endLocked(k)
	h.hidden.mu.Unlock()
}

// dropHidden ends k: the server's file has one name again, or none.
// The SQLite row is deleted before clearing memory so hold completion is strictly ordered.
func (h *JuiceMountHandler) dropHidden(k *hiddenHold) {
	h.stopTimer(k)
	h.dropRecord(k)
	h.hidden.mu.Lock()
	h.endLocked(k)
	if h.hidden.shared[k.file] == k {
		delete(h.hidden.shared, k.file)
		h.hidden.sharedN.Store(int32(len(h.hidden.shared))) //nolint:gosec // a handful
	}
	h.hidden.mu.Unlock()
}

func (h *JuiceMountHandler) dropRecord(k *hiddenHold) {
	if err := h.spool.Load().Meta().DropHiddenHold(k.hidden); err != nil {
		jmlog.Warn("rename: the record of a hidden name stays until the next start", "path", k.name, "error", err.Error())
	}
}

// sharedFile returns the hold of the file that has the hidden name on this Mac, when
// the server can have the same file under its own name too. name is that name now: a
// folder above it can have got another one.
func (h *JuiceMountHandler) sharedFile(hidden string) (k *hiddenHold, name string) {
	if h.hidden.sharedN.Load() == 0 || !sillyName(hidden) {
		return nil, ""
	}
	row := h.store.LookupByPath(hidden)
	h.hidden.mu.Lock()
	defer h.hidden.mu.Unlock()
	if row != nil {
		k = h.hidden.shared[h.fileOf(row.Inode)]
	}
	if k == nil { // the row can have a number of this Mac only
		for _, s := range h.hidden.shared {
			if s.hidden == hidden {
				k = s
			}
		}
	}
	if k == nil {
		return nil, ""
	}
	return k, path.Join(path.Dir(hidden), path.Base(k.name))
}

// sharedByNumber is the hold of a file that the server can have under both names.
func (h *JuiceMountHandler) sharedByNumber(file uint64) *hiddenHold {
	if h.hidden.sharedN.Load() == 0 {
		return nil
	}
	h.hidden.mu.Lock()
	defer h.hidden.mu.Unlock()
	return h.hidden.shared[file]
}

// replacedOnServer: an upload of this Mac just took the name of the server's file.
func (h *JuiceMountHandler) replacedOnServer(file uint64) {
	if h == nil || file == 0 {
		return
	}
	k := h.sharedByNumber(file)
	if k == nil {
		return
	}
	h.ownNameChanged(file) // the rename took one of its names away
	h.dropHidden(k)
}

// takesHeld returns the hold that a rename of oldpath to newpath takes: a save whose
// row says that the server has nothing of it comes to the held name, or a file of the
// server (a save that was uploaded under its temporary name while its rename waited).
// When its upload has begun, the name has to be free first (hiddenFirst, rename).
func (h *JuiceMountHandler) takesHeld(oldpath, newpath string) *hiddenHold {
	k := h.heldName(newpath)
	if k == nil || oldpath == newpath || sillyName(oldpath) { // the held file itself, or another open one
		return nil
	}
	if s := h.localSave(oldpath); s.waits {
		if s.base.Kind != metadata.SpoolBaseAbsent {
			return nil
		}
		return k
	}
	// Its row can still say "this Mac only" when the upload has just ended; the rename
	// itself finds out whether the server has it.
	if e := h.store.LookupByPath(oldpath); e == nil || !e.Mode.IsRegular() {
		return nil
	}
	return k
}

// sourceState says for the log what kind of file a rename brings to a held name.
func (h *JuiceMountHandler) sourceState(name string) string {
	if s := h.localSave(name); s.waits {
		return "a save that waits, base " + s.base.Kind.String()
	}
	if e := h.store.LookupByPath(name); e == nil {
		return "no row"
	} else if e.LocalOnly {
		return "a row of this Mac only"
	}
	return "a file of the server"
}

// saveComes is the arrival of a rename of oldpath to newpath, before it waits for
// anything: a save that takes a held name keeps the hold, also when the client is told
// to try later and comes back.
func (h *JuiceMountHandler) saveComes(oldpath, newpath string) {
	if k := h.takesHeld(oldpath, newpath); k != nil {
		h.hidden.mu.Lock()
		k.until = time.Now().Add(hiddenAskedFor)
		h.hidden.mu.Unlock()
	}
}

// holdEnds is the end of the time of hold k.
func (h *JuiceMountHandler) holdEnds(k *hiddenHold) {
	h.hidden.mu.Lock()
	if wait := time.Until(k.until); wait > 0 && h.hidden.by[k.name] == k && !h.hidden.stopped {
		k.timer = time.AfterFunc(wait, func() { h.holdEnds(k) })
		h.hidden.mu.Unlock()
		return
	}
	k.why = "no save came"
	h.hidden.mu.Unlock()
	h.endHidden(k)
}

func (h *JuiceMountHandler) endFor(k *hiddenHold, why string) {
	h.hidden.mu.Lock()
	k.why = why
	h.hidden.mu.Unlock()
	h.endHidden(k)
}

func (h *JuiceMountHandler) holds() (all []*hiddenHold) {
	if h.hidden.n.Load() == 0 {
		return nil
	}
	h.hidden.mu.Lock()
	defer h.hidden.mu.Unlock()
	for _, k := range h.hidden.by {
		all = append(all, k)
	}
	return all
}

// hiddenFirst ends each hold that a change of names needs: one at a name, or under a
// folder, of names. A rename of a save to a held name takes the hold instead (rename).
// Returns errFUSETimeout if a hold could not settle yet so callers (such as REMOVE of
// the hidden name) retry instead of dropping the hold while x stays on the server.
//
// Without a link nothing is ended: the change is done on this Mac alone, and the hold
// ends when the link is back (settleHeldNames).
func (h *JuiceMountHandler) hiddenFirst(names ...string) error {
	if h.hidden.n.Load() == 0 || pin.IsOffline() {
		return nil
	}
	for _, k := range h.holds() {
		needs := slices.ContainsFunc(names, func(name string) bool {
			name = cleanNamespaceName(name)
			at := func(p string) bool { return p == name || name == "" || strings.HasPrefix(p, name+"/") }
			return at(k.name) || at(k.hidden)
		})
		if !needs {
			continue
		}
		why := "a change needs the name: " + strings.Join(names, " ")
		if len(names) == 2 {
			if cleanNamespaceName(names[0]) == k.name && cleanNamespaceName(names[1]) == k.hidden {
				continue // the rename that began it, sent again after a crash
			}
			if h.takesHeld(names[0], names[1]) == k {
				h.saveComes(names[0], names[1])
				continue
			}
			why += " (" + h.sourceState(names[0]) + ")"
		}
		if h.endFor(k, why); h.isHeld(k) {
			return errFUSETimeout
		}
	}
	return nil
}

// settleHeldNames ends, before the uploads, the holds of names that got something on
// this Mac while there was no link. wait: one of them has not ended yet.
func (d *Drainer) settleHeldNames() (wait bool) {
	h := d.ns
	if h == nil {
		return false
	}
	for _, k := range h.holds() {
		row := h.store.LookupByPath(k.name)
		if !h.waitsHere(k.name) && !d.spool.waitsForServer(k.hidden) && (row == nil || !row.LocalOnly && row.Mode.IsRegular()) {
			continue
		}
		h.endFor(k, "the name has something new on this Mac")
		wait = wait || h.isHeld(k)
	}
	return wait
}

// endHidden ends hold k: the server's file at its name goes, if it still is that file.
// Without an answer it stays held, and is tried again a moment later.
func (h *JuiceMountHandler) endHidden(k *hiddenHold) {
	d := h.drainer.Load()
	real := d != nil && !pin.IsOffline()
	if real {
		real, _ = d.nsRoute().canDrain() // else a plain folder answers, and not the server
	}
	h.hidden.mu.Lock()
	if h.hidden.by[k.name] != k {
		h.hidden.mu.Unlock()
		return
	}
	k.timer.Stop()
	if !real { // tried again when the server can answer
		h.againLocked(k, hiddenHoldFor)
		h.hidden.mu.Unlock()
		return
	}
	h.hidden.mu.Unlock()
	_, err := runNamespaceOperation(h, []string{k.name, k.hidden}, func(op *namespaceOperation) (struct{}, error) {
		if !h.isHeld(k) {
			return struct{}{}, nil // a save took it meanwhile
		}
		h.hidden.mu.Lock()
		why := k.why
		h.hidden.mu.Unlock()
		err := h.removeHeld(k, why)
		op.mutated = err == nil || mayStillRun(err)
		return struct{}{}, err
	}, nil)
	if err == nil {
		return
	}
	h.hidden.mu.Lock()
	transientRefuse := errors.Is(err, syscall.EROFS) || errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
	if newNameRefused(err) && !errors.Is(err, os.ErrNotExist) {
		k.refused++
		if transientRefuse && k.refusedAt.IsZero() {
			k.refusedAt = time.Now()
		}
	}
	if k.refused >= sentTries && (!transientRefuse || time.Since(k.refusedAt) >= hiddenRefuseFor) {
		h.hidden.mu.Unlock()
		jmlog.Warn("rename: the server refuses to delete the former name of an open file; it stays there", "path", k.name, "error", err.Error())
		// Keep k in shared (Taken=true) while x and .nfs... remain linked on the
		// server so subsequent writes into .nfs... still pass through ownFileFirst.
		h.takeHidden(k)
		return
	}
	defer h.hidden.mu.Unlock()
	wait := hiddenHoldFor
	if k.tries++; k.tries > hiddenQuickTries {
		wait = hiddenSlowTry
	}
	h.againLocked(k, wait)
}

// againLocked tries hold k again later. An app that stops leaves it to the next start.
func (h *JuiceMountHandler) againLocked(k *hiddenHold, wait time.Duration) {
	switch {
	case h.hidden.by[k.name] != k:
	case h.hidden.stopped:
		h.endLocked(k) // its record stays
	default:
		k.timer = time.AfterFunc(wait, func() { h.holdEnds(k) })
	}
}

// removeHeld ends hold k inside an operation that has its name: the file goes on the
// server, if the one there is the one that the hold kept. Another one is a teammate's,
// and stays. A save of this Mac at the name replaces it.
func (h *JuiceMountHandler) removeHeld(k *hiddenHold, why string) error {
	if took, err := h.saveTakes(k); took || err != nil {
		return err
	}
	gone, err := h.removeName(k, k.name, why)
	switch {
	case err != nil:
		return err
	case gone:
		h.dropHidden(k)
	default:
		h.takeHidden(k)
	}
	return nil
}

// saveTakes gives the held file to the save that waits at its name. A save that was
// made without a link says that there was no file.
func (h *JuiceMountHandler) saveTakes(k *hiddenHold) (took bool, _ error) {
	if k.folder != 0 {
		if dir := path.Dir(k.name); dir != "." {
			if dirRow := h.store.LookupByPath(dir); dirRow == nil || !dirRow.IsDir || h.fileOf(dirRow.Inode) != k.folder {
				return false, nil // another folder now has dir (e.g., offline mv d e + mkdir d)
			}
		}
	}
	meta := h.spool.Load().Meta()
	row, err := meta.LookupByPath(k.name)
	if errors.Is(err, sql.ErrNoRows) {
		row, err = meta.LookupUndrainedByPath(k.name)
		if errors.Is(err, sql.ErrNoRows) || err == nil && row.RetiredBy != 0 {
			return false, nil
		} else if err != nil {
			return false, err
		}
		h.takeHidden(k) // set aside: without the file the server would have no version
		return true, nil
	} else if err != nil {
		return false, err
	}
	base, _, err := meta.DrainBase(row.ID)
	if err != nil {
		return false, err
	}
	if base.Kind == metadata.SpoolBaseAbsent {
		if err := meta.SetWaitingBase(row.ID, k.base); err != nil {
			return false, err
		}
		if base, _, err = meta.DrainBase(row.ID); err != nil {
			return false, err
		} else if base.Kind != k.base.Kind {
			return false, errSentBusy // its upload began; that sees the hold and goes back
		}
		jmlog.Info("rename: a file made without a link takes the name of the open file that was deleted", "path", k.name)
	}
	h.takeHidden(k)
	return true, nil
}

var (
	// errHeldFolderElsewhere: a teammate renamed the folder of a held file, and this Mac
	// does not know the new name yet.
	errHeldFolderElsewhere = errors.New("the folder of the file has another name on the server")
	errHeldChanges         = errors.New("the file at the name keeps changing")
)

// lookFailed is the error of a look at the server. Nothing has changed there, so it must not
// count as a change that can still happen (mayStillRun).
func lookFailed(err error) error { return fmt.Errorf("no answer about the file: %v", err) }

// removeName removes name from the server's file of k, which has the hidden name too.
// gone: the server does not have that file there any more. Not gone: a teammate has
// changed the file, or the server never got the second name, and it stays.
func (h *JuiceMountHandler) removeName(k *hiddenHold, name, why string) (gone bool, _ error) {
	d := h.drainer.Load()
	if d == nil {
		return false, errFUSETimeout
	}
	rt := d.nsRoute()
	for range drainLooksLimit {
		at, st, err := h.heldAt(d, rt, k, name)
		switch {
		case errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR):
			return true, nil
		case err != nil:
			return false, lookFailed(err)
		case uint64(st.Ino) != k.file: //nolint:unconvert // int types differ on Darwin
			return true, nil
		case k.recovered && k.linked:
			second, err := d.lookNow(rt, path.Join(path.Dir(at), path.Base(k.hidden)))
			if errors.Is(err, os.ErrNotExist) || err == nil && second.Ino != st.Ino {
				jmlog.Info("rename: the app stopped before an open file got its hidden name; it keeps its own", "path", at)
				return true, nil
			} else if err != nil {
				return false, lookFailed(err)
			}
		}
		if !k.unchanged(&st) {
			jmlog.Warn("rename: a teammate changed the file of an open program; it keeps its name on the server", "path", at, "why", why)
			return false, nil
		}
		h.store.NoteOwnWrite(at)
		err = h.ownNameChange(k.file, func() error { return h.removeOnly(at, k.folder, fileNow(&st)) })
		switch {
		case nameTaken(err):
			continue // a teammate was faster: look again
		case err != nil && !errors.Is(err, os.ErrNotExist):
			return false, err
		}
		if row := h.store.LookupByPath(at); row != nil && !row.LocalOnly && h.fileOf(row.Inode) == k.file {
			h.store.DeleteFromCacheForUnlink(at)
			_ = h.store.Delete(at)
			h.dropNameCaches(at)
		}
		h.store.NoteDirectoryChanged(path.Dir(at))
		h.publishEvent(metadata.MetadataEvent{Op: "delete", Path: at, Inode: k.file})
		jmlog.Info("rename: the name of an open file goes on the server", "path", at, "why", why)
		return true, nil
	}
	return false, errHeldChanges
}

// heldAt looks at name on the server. When a teammate gave the folder above it another
// name, at is the name now.
func (h *JuiceMountHandler) heldAt(d *Drainer, rt drainRoute, k *hiddenHold, name string) (at string, st unix.Stat_t, err error) {
	st, err = d.lookNow(rt, name)
	if err == nil && uint64(st.Ino) == k.file { //nolint:unconvert // int types differ on Darwin
		return name, st, nil
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
		return name, st, err
	}
	dir := path.Dir(name)
	if k.folder == 0 || dir == "." {
		return name, st, err
	}
	isFolder := func(p string) bool {
		s, err := d.nsLstatUnix(rt, p)
		return err == nil && uint64(s.Ino) == k.folder //nolint:unconvert // int types differ on Darwin
	}
	if isFolder(dir) {
		return name, st, err // the file is gone or replaced in place, and not the folder
	}
	var maybe []string
	if row := h.store.LookupByInode(k.folder); row != nil && row.IsDir {
		maybe = append(maybe, row.Path)
	}
	if row := h.store.LookupByInode(k.file); row != nil {
		maybe = append(maybe, path.Dir(row.Path))
	}
	for _, p := range maybe {
		if p != dir && isFolder(p) {
			at = path.Join(p, path.Base(name))
			st, err = d.lookNow(rt, at)
			return at, st, err
		}
	}
	// Nobody has told this Mac yet. Most folders stay where they are.
	above := path.Dir(dir)
	list, listErr, ok, _ := h.readDirRel(metrics.FUSESrcPrefetch, above, fuseStatTimeout(), prefetchGate)
	if ok && listErr == nil {
		looks := 0
		for _, e := range list {
			if !e.IsDir() {
				continue
			}
			if looks++; looks > hiddenFolderLooks {
				break
			}
			if p := path.Join(above, e.Name()); isFolder(p) {
				at = path.Join(p, path.Base(name))
				st, err = d.lookNow(rt, at)
				return at, st, err
			}
		}
	}
	h.hidden.mu.Lock()
	defer h.hidden.mu.Unlock()
	if k.lost.IsZero() {
		k.lost = time.Now()
	}
	if time.Since(k.lost) < hiddenFolderFor {
		return name, st, errHeldFolderElsewhere
	}
	return name, st, os.ErrNotExist // deleted, with everything in it
}

// removeOnly atomically removes name inside folder on the server only if it still
// holds the exact file over (patch 0058, message 1112 what=3). Operating by
// (folder inode, base) avoids path-based races when a folder is renamed and recreated.
func (h *JuiceMountHandler) removeOnly(name string, folder uint64, over metadata.FileNow) error {
	base := path.Base(name)
	me, we := h.writeRoute()
	if we == nil {
		if folder == 0 {
			full := path.Join(h.fusePath, name)
			var st unix.Stat_t
			if err := kernelLstat(path.Dir(full), &st); err != nil {
				return &os.PathError{Op: "remove", Path: name, Err: err}
			}
			folder = st.Ino
		}
		return h.unlinkOnly(folder, base, over)
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	return whenFree(ctx, func() error {
		if folder == 0 {
			p, b, err := h.writeParent(ctx, me, name)
			if err != nil {
				return notSent(err)
			}
			folder, base = p.Ino, b
		}
		return foregroundErr(h.unlinkOnly(folder, base, over))
	})
}

// unlinkOnly executes an atomic conditional unlink (patch 0058 what=3) by
// (folder inode, name, expectation). It always fails closed — never falling back to
// an unconditional unlink on errControlUnsupported or transient control errors.
func (h *JuiceMountHandler) unlinkOnly(folder uint64, name string, over metadata.FileNow) error {
	err := tellUnlink(h, unlinkExpectNow, folder, name, over.Inode, uint64(over.MtimeNs), uint64(over.CtimeNs), uint64(over.Size)) //nolint:gosec // two's complement on the wire
	if errors.Is(err, errControlUnsupported) || errors.Is(err, errControlLost) {
		return errors.Join(errExpectNotSaid, err)
	}
	return err
}

// ownFileFirst runs before a change of what is in a file, or of its rights or date. The
// file with a hidden name is the one that the server has at its former name too: that
// name goes first, so the change is for the program that has the file open, and for
// nobody else.
func (h *JuiceMountHandler) ownFileFirst(hidden string) error {
	k, name := h.sharedFile(hidden)
	if k == nil || pin.IsOffline() { // a change of the server's file waits for the link, or is refused
		return nil
	}
	const why = "a program changes the file under its hidden name"
	if h.isHeld(k) {
		if h.endFor(k, why); h.isHeld(k) {
			return errFUSETimeout
		}
		if now, _ := h.sharedFile(hidden); now != k {
			return nil // hold ended and x is no longer linked
		}
		// Hold ended via takeHidden (save took x, teammate edited x, or server refused),
		// so k is still in shared: fall through to separate or refuse below.
	}
	var gone bool
	_, err := runNamespaceOperation(h, []string{name}, func(op *namespaceOperation) (struct{}, error) {
		if now, _ := h.sharedFile(hidden); now != k {
			gone = true
			return struct{}{}, nil
		}
		var rmErr error
		gone, rmErr = h.removeName(k, name, why)
		if rmErr == nil && gone {
			h.dropHidden(k)
		}
		return struct{}{}, rmErr
	}, nil)
	if err != nil {
		if newNameRefused(err) {
			jmlog.Warn("a change of an open file is refused: the server refused to separate its former name", "path", name, "error", err.Error())
			return err
		}
		jmlog.Info("a change of an open file waits: the server still has the file under its former name", "path", name, "error", err.Error())
		return errFUSETimeout
	}
	if !gone {
		// A teammate changed x in place while .nfs... is still linked: keep shared intact
		// and refuse the late in-place change so it cannot overwrite the teammate's x.
		jmlog.Warn("a change of an open file is refused: a teammate changed the file at its former name", "path", name)
		return &os.PathError{Op: "change", Path: hidden, Err: syscall.EIO}
	}
	return nil
}

// removeHiddenName removes the hidden name of a file that the server can have under its
// own name too: the program has closed it. done is false when the usual way is right.
//
// It moves the change time of the file, which is still at its own name. The upload of
// the save that takes that name looks at the file, and juicefs compares the very same
// change time inside the rename (replaceAtName). A close between the two made the save
// a conflict copy of this Mac's own close. So the close has the name for itself
// meanwhile, as that step of the upload has (beginFinishLease): it waits a moment for
// the upload, or the client is told to come back, and an upload that comes meanwhile
// goes back and is tried again. Nothing is compared less exactly for that.
func (h *JuiceMountHandler) removeHiddenName(hidden string) (done bool, _ error) {
	k, name := h.sharedFile(hidden)
	if k == nil || h.drainer.Load() == nil || pin.IsOffline() {
		return false, nil
	}
	if h.isHeld(k) {
		return true, errFUSETimeout // hold has not settled yet; never remove .nfs... and drop k
	}
	var began atomic.Bool
	var err error
	// Twice: an upload takes the name again and again (its steps), and for a moment a
	// new step does not count as one of an upload yet (beginFinishLease). A close that
	// asks in that moment is not told to wait, and would send the client away for seconds.
	for range 2 {
		done, err = runNamespaceOperation(h, []string{name}, func(*namespaceOperation) (bool, error) {
			began.Store(true)
			switch now, at := h.sharedFile(hidden); {
			case now == nil:
				return false, nil // the upload took the name meanwhile: the file has the hidden name alone
			case now != k || at != name:
				return true, busyNamespace{msg: "the file of the hidden name " + hidden + " changed its name while its close waited"}
			}
			return h.removeHiddenNameOf(k, hidden, name)
		}, nil)
		if began.Load() || !errors.Is(err, errFUSETimeout) {
			break
		}
	}
	switch {
	case err == nil:
		return done, nil
	case began.Load() || errors.Is(err, errFUSETimeout):
		return true, err // the name is not free yet: nothing is removed another way meanwhile
	case pin.IsOffline():
		return false, nil // the link went meanwhile: the close waits for it, as above
	case !errors.Is(err, syscall.EIO):
		return true, err
	}
	// The name is refused for good (an operation on it failed, and nobody knows its
	// outcome). No upload takes it then, and the program's close is not lost for that.
	return h.removeHiddenNameOf(k, hidden, name)
}

// removeHiddenNameOf is removeHiddenName inside an operation that has name.
func (h *JuiceMountHandler) removeHiddenNameOf(k *hiddenHold, hidden, name string) (done bool, _ error) {
	d := h.drainer.Load()
	if d == nil {
		return true, errNotSent
	}
	rt := d.nsRoute()
	for range drainLooksLimit {
		st, err := d.lookNow(rt, name)
		switch {
		case errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) || err == nil && uint64(st.Ino) != k.file: //nolint:unconvert // int types differ on Darwin
			h.dropHidden(k) // it has one name only
			return false, nil
		case err != nil:
			return true, errNotSent
		}
		if k.base.Kind != metadata.SpoolBaseAtomicConflict && expectOf(k.base).matches(&st) {
			// Atomically unlink hidden only while the shared inode still has the exact
			// attributes verified above, so a concurrent same-size/same-mtime teammate
			// edit cannot be stamped into ownNames.
			err = h.ownNameChange(k.file, func() error { return h.removeOnly(hidden, k.folder, fileNow(&st)) })
			if nameTaken(err) {
				continue // teammate edited x between lookNow and unlink: re-look
			}
			if errors.Is(err, errExpectNotSaid) {
				if errors.Is(err, errControlUnsupported) {
					// Old juicefs without what=3: remove hidden without stamping ownNames
					// (safe side: keeps any concurrent teammate edit as a conflict copy).
					err = h.fsRemove(hidden)
				} else {
					return true, errNotSent
				}
			}
		} else { // a teammate changed the file: it keeps its name, and the save goes beside it
			err = h.fsRemove(hidden)
		}
		switch {
		case errors.Is(err, os.ErrNotExist):
			h.hiddenNameWent(k, &st)
		case err == nil:
			h.dropHidden(k)
		}
		return true, err
	}
	return true, errNotSent
}

// hiddenNameWent: the hidden name of k is not on the server any more, and this Mac did
// not remove it: a teammate cleaned it up. st is the file at its own name. That moved its
// change time, which says nothing more then. Its length and its date still count.
func (h *JuiceMountHandler) hiddenNameWent(k *hiddenHold, st *unix.Stat_t) {
	if k.base.Kind != metadata.SpoolBaseAtomicConflict {
		was := expectOf(k.base)
		if was.ctimeNs = 0; was.matches(st) && st.Nlink == 1 {
			h.ownNameChanged(k.file)
		}
	}
	h.dropHidden(k)
}

// endHiddenAll ends every hold before the app stops.
func (h *JuiceMountHandler) endHiddenAll() {
	h.hidden.mu.Lock()
	h.hidden.stopped = true
	h.hidden.mu.Unlock()
	for _, k := range h.holds() {
		h.endFor(k, "the app stops")
	}
}

// mountLink is os.Link through the mount (tests replace it).
var mountLink = defaultMountLink
