package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// WHAT A BEGUN UPLOAD LEFT ON THE SERVER.
//
// The link can die in the middle of an upload. The server then has a file of this
// save: whole, or its first part. When the link comes back the same row goes on
// with it. But offline the user goes on too:
//
//	a new save takes the name        its upload finds a file there that is not the
//	                                 one from before, and not a teammate's either
//	the save gets another name       the file stays under the former one
//
// So the record of that file outlives its row (metadata.SentFile). The next upload
// at the name may replace the file when its bytes are what this Mac sent. A file
// under a former name goes to the new one before any other upload, or is removed
// when the save no longer needs it. Nothing is replaced or removed because of its
// number alone: a teammate can have written into it.

const sentCopiesDir = "sent"

// sentFiles is the part of the spool that knows these files.
type sentFiles struct {
	// mu is held from the record of a file until the row that refers to it is
	// there, so that settleSentFiles does not take the record for an old one.
	mu    sync.Mutex
	swept bool
	fails map[uint64]int
}

// noteSent records what the save waiting at name can have on the server. moved: the
// save gets another name now, and the server is not asked.
func (s *SpoolStore) noteSent(name string, save localSave, moved bool) error {
	f := metadata.SentFile{Name: name, Moved: moved, Claim: save.base}
	if save.base.Kind == metadata.SpoolBaseReplace {
		// Its upload can have ended without an answer. The file then has another
		// number; its bytes say whose it is.
		f.Claim.AddSent(save.sum, save.size)
	}
	dir := filepath.Join(s.root, sentCopiesDir)
	copied := filepath.Join(dir, fmt.Sprintf("%d-%d", save.base.Ino, time.Now().UnixNano()))
	// Only an upload in place writes into the file with this number, and leaves the
	// beginning of its bytes there. A save by rename never does: a file that it is to
	// replace and that begins like it (an empty one too) is a teammate's.
	if save.base.Kind == metadata.SpoolBaseClaimed && os.MkdirAll(dir, 0o700) == nil && os.Link(save.file, copied) == nil {
		f.Copy = copied // without it only a whole file is known by its checksum
	}
	former, err := s.meta.NoteSentFile(f)
	if err != nil {
		_ = os.Remove(copied)
		return err
	}
	if former != "" {
		_ = os.Remove(former)
	}
	return nil
}

func (s *SpoolStore) forgetSent(f *metadata.SentFile) error {
	err := s.meta.ForgetSentFile(f.Claim.Ino)
	if err == nil && f.Copy != "" {
		_ = os.Remove(f.Copy)
	}
	return err
}

// sentFile is the record of the file that a save by rename replaces, or nil.
func (d *Drainer) sentFile(base metadata.SpoolBase) *metadata.SentFile {
	if base.Kind != metadata.SpoolBaseReplace {
		return nil
	}
	f, err := d.spool.Meta().SentFile(base.Ino)
	if err != nil {
		jmlog.Warn("drain: cannot read what this Mac sent before; the save becomes a conflict copy if the file changed", "error", err.Error())
	}
	return f
}

// sentMayBe reports whether st can be a file with bytes that this Mac sent.
func sentMayBe(f *metadata.SentFile, st *unix.Stat_t) bool {
	return f != nil && st.Mode&unix.S_IFMT == unix.S_IFREG && (f.Claim.Carried(st.Size, nil) ||
		uint64(st.Ino) == f.Claim.Ino && (f.Copy != "" || claimedOriginal(f.Claim, st))) //nolint:unconvert // int types differ on Darwin
}

// sentIs compares the server's file st at name with what this Mac sent.
func (d *Drainer) sentIs(rt drainRoute, f *metadata.SentFile, name string, st *unix.Stat_t) (bool, error) {
	if !sentMayBe(f, st) {
		return false, nil
	}
	if uint64(st.Ino) == f.Claim.Ino { //nolint:unconvert // int types differ on Darwin
		if claimedOriginal(f.Claim, st) {
			return true, nil // as it was before the upload, or as the upload left it
		}
		if fi, err := os.Stat(f.Copy); f.Copy != "" && err == nil && st.Size <= fi.Size() {
			if same, err := d.serverStartsLocalCopy(rt, name, f.Copy, st.Size); same || err != nil {
				return same, err
			}
		}
	}
	if !f.Claim.Carried(st.Size, nil) {
		return false, nil
	}
	sum, _, err := d.nsHashFile(rt, name)
	return err == nil && f.Claim.Carried(st.Size, sum), err
}

// sentTries is how often a file under a former name may fail for another reason
// than the link before the uploads go on without it.
const sentTries = 5

// settleSentFiles brings the files under a former name in order, before the uploads.
// It returns the names whose uploads wait for that.
func (d *Drainer) settleSentFiles(rt drainRoute) (wait map[string]bool) {
	files, err := d.spool.Meta().SentFiles()
	if err != nil {
		jmlog.Warn("drain: cannot read which files wait for their name on the server", "error", err.Error())
		return nil
	}
	sent := &d.spool.sent
	d.sweepSentCopies()
	var moved []string
	for _, f := range files {
		if f.Moved {
			moved = append(moved, f.Name)
		}
	}
	d.foldersReady(rt, moved...)
	for _, f := range files {
		if !f.Moved {
			sent.mu.Lock()
			if row, err := d.spool.Meta().SaveOfFile(f.Claim.Ino); err == nil && row == nil {
				_ = d.spool.forgetSent(f) // the save that it was kept for is on the server, or gone
			}
			sent.mu.Unlock()
			continue
		}
		row, err := d.spool.Meta().SaveOfFile(f.Claim.Ino)
		if err == nil {
			names := []string{f.Name}
			if row != nil {
				names = append(names, row.NFSPath)
			}
			if slices.ContainsFunc(names, func(name string) bool { return len(d.unreadyAbove(name)) > 0 }) {
				err = errSentBusy // a rename there moves the date of the folder
			} else {
				done := d.ownChanges.begin(names...)
				err = d.settleSentFile(rt, f, row)
				done(err)
			}
		}
		if err == nil {
			delete(sent.fails, f.Claim.Ino)
			continue
		}
		if !errors.Is(err, errSentBusy) && !isInfraUnavailable(err) && !isLeaseRefusal(err) {
			if sent.fails == nil {
				sent.fails = make(map[uint64]int)
			}
			if sent.fails[f.Claim.Ino]++; sent.fails[f.Claim.Ino] >= sentTries {
				jmlog.Warn("drain: a file of an earlier upload stays under its former name on the server", "path", f.Name, "error", err.Error())
				_ = d.spool.forgetSent(f)
				continue
			}
		}
		if wait == nil {
			wait = make(map[string]bool)
		}
		wait[f.Name] = true
		if row != nil {
			wait[row.NFSPath] = true
		}
	}
	return wait
}

// sweepSentCopies removes, once, the copies that a stopped app left.
func (d *Drainer) sweepSentCopies() {
	sent := &d.spool.sent
	if sent.swept {
		return
	}
	sent.mu.Lock()
	defer sent.mu.Unlock()
	sent.swept = true
	dir := filepath.Join(d.spool.root, sentCopiesDir)
	entries, _ := os.ReadDir(dir) // no folder: nothing was ever kept
	if files, err := d.spool.Meta().SentFiles(); err == nil {
		known := make(map[string]bool)
		for _, f := range files {
			known[f.Copy] = true
		}
		for _, e := range entries {
			if p := filepath.Join(dir, e.Name()); !known[p] {
				_ = os.Remove(p)
			}
		}
	}
}

var errSentBusy = errors.New("the name is in use")

// settleSentFile moves the file f to the name of its save, row. Without a save that
// goes on with it (nil), or when another file has that name, it removes the file.
func (d *Drainer) settleSentFile(rt drainRoute, f *metadata.SentFile, row *metadata.SpoolRow) error {
	st, err := d.lookNow(rt, f.Name)
	gone := errors.Is(err, os.ErrNotExist)
	if err != nil && !gone {
		return err
	}
	if gone || st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Ino) != f.Claim.Ino { //nolint:unconvert // int types differ on Darwin
		// It is not there, or another client's file is.
		if row != nil {
			return d.spool.Meta().SentFileMoved(f.Claim.Ino, row.NFSPath, f.Claim.CtimeNs)
		}
		return d.spool.forgetSent(f)
	}
	if row != nil {
		taken, err := d.moveSentFile(rt, f, row, &st)
		if err != nil || !taken {
			return err
		}
	}
	// The read can be long, so the name is not reserved for it.
	why, err := d.bytesNow(rt, &metadata.SpoolRow{NFSPath: f.Name}, f.Name, f.Claim.Ino)
	if err != nil {
		return err
	}
	ours := false
	if why == "" {
		if ours, err = d.sentIs(rt, f, f.Name, &st); err != nil {
			return err
		}
	}
	op, ok := d.reserve(f.Name)
	if !ok {
		return errSentBusy
	}
	defer op.end()
	if now, err := d.lookNow(rt, f.Name); err != nil || !sameFile(&now, &st) {
		return errors.Join(err, errSentBusy) // decide again
	}
	if !ours {
		jmlog.Warn("drain: a file of an earlier upload has other bytes now; it stays under its former name", "path", f.Name, "why", why)
		return d.spool.forgetSent(f)
	}
	// A save that was set aside is on this Mac only. Without this file the server
	// would have no version at all.
	if aside, err := d.spool.Meta().FailedSaveOfFile(f.Claim.Ino); err != nil {
		return err
	} else if aside != "" {
		jmlog.Warn("drain: a file of an earlier upload stays under its former name, because its save is not on the server", "path", f.Name, "save", aside)
		return d.spool.forgetSent(f)
	}
	if err := d.unlinkSentFile(rt, f.Name, &st); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	jmlog.Info("drain: removed the file of an earlier upload under the former name of its save", "path", f.Name)
	return d.spool.forgetSent(f)
}

// unlinkSentFile removes name only if it still holds the exact file st that was
// proven to be this Mac's upload (patch 0058 atomic conditional unlink). When the
// volume does not support conditional unlink (older juicefs or plain folder tests),
// it falls back to nsUnlink. A teammate's change in between returns errSentBusy so
// settleSentFile re-evaluates and preserves their file.
func (d *Drainer) unlinkSentFile(rt drainRoute, name string, st *unix.Stat_t) error {
	if d.ns != nil && (rt.active() || d.ns.fusePath != "") {
		var err error
		if rt.active() {
			rel, relErr := d.engineRel(name)
			if relErr != nil {
				return syscall.EINVAL
			}
			ctx, cancel := writeCtx()
			defer cancel()
			err = whenFree(ctx, func() error {
				p, b, werr := d.ns.writeParent(ctx, rt.me, rel)
				if werr != nil {
					return werr
				}
				return d.ns.unlinkOnly(p.Ino, b, fileNow(st))
			})
		} else {
			folder, kerr := d.kernelFolder(name)
			if kerr != nil {
				return kerr
			}
			err = d.ns.unlinkOnly(folder, filepath.Base(name), fileNow(st))
		}
		switch {
		case err == nil, errors.Is(err, os.ErrNotExist):
			return nil
		case nameTaken(err), errors.Is(err, enginehost.ErrNoPlace):
			return errSentBusy
		case !errors.Is(err, errControlUnsupported):
			return err
		}
	}
	return d.nsUnlink(rt, name)
}

// moveSentFile renames f to the name of row, whose upload goes on with it. taken:
// another file has that name.
func (d *Drainer) moveSentFile(rt drainRoute, f *metadata.SentFile, row *metadata.SpoolRow, st *unix.Stat_t) (taken bool, _ error) {
	to := row.NFSPath
	if to == f.Name {
		return false, d.spool.Meta().SentFileMoved(f.Claim.Ino, to, f.Claim.CtimeNs)
	}
	if d.spool.pendingAncestor(to) {
		return false, errSentBusy // the folder comes first
	}
	from, ok := d.reserve(f.Name)
	if !ok {
		return false, errSentBusy
	}
	defer from.end()
	op, ok := d.reserve(to)
	if !ok {
		return false, errSentBusy
	}
	defer op.end()
	if now, err := d.spool.Meta().SaveOfFile(f.Claim.Ino); err != nil || now == nil || now.NFSPath != to {
		return false, errors.Join(err, errSentBusy) // the user went on
	}
	if !d.hasParent(rt, to) {
		if err := d.nsMkdirAll(rt, dirRelFromNFSPath(to), 0o755); err != nil {
			return false, err
		}
	}
	// Re-verify the source under both reservations before renaming: a teammate
	// could have replaced f.Name with another file since settleSentFile's initial
	// lookNow. Moving a different inode would hijack the teammate's file.
	now, err := d.lookNow(rt, f.Name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, errSentBusy
		}
		return false, err
	}
	if now.Mode&unix.S_IFMT != unix.S_IFREG || uint64(now.Ino) != f.Claim.Ino { //nolint:unconvert // int types differ on Darwin
		return false, errSentBusy
	}
	*st = now
	if store := d.spool.Meta().Owner(); store != nil {
		store.NoteOwnWrite(f.Name)
	}
	if err := d.nsRename(rt, f.Name, to, wire.RenameFlagNoReplace); errors.Is(err, os.ErrExist) {
		return true, nil
	} else if err != nil {
		return false, err
	}
	// The rename changed nothing but the change time.
	ctime := int64(0)
	if claimedOriginal(f.Claim, st) {
		if now, err := d.lookNow(rt, to); err == nil && now.Ino == st.Ino && now.Size == st.Size && now.Mtim == st.Mtim {
			ctime = now.Ctim.Nano()
			if _, err := d.spool.Meta().MoveUploaded(row.ID, f.Claim.Ino, st.Ctim.Nano(), ctime); err != nil {
				return false, err
			}
		}
	}
	jmlog.Info("drain: the file of a begun upload got the new name of its save", "old", f.Name, "new", to)
	return false, d.spool.Meta().SentFileMoved(f.Claim.Ino, to, ctime)
}

type reservedName struct{ op *namespaceOperation }

func (r reservedName) end() {
	if r.op != nil {
		r.op.finish(nil)
	}
}

// reserve is beginInstallLease for a name that has no row.
func (d *Drainer) reserve(name string) (reservedName, bool) {
	if d.onDrainAdmission == nil {
		return reservedName{}, true
	}
	op := d.onDrainAdmission(name)
	return reservedName{op}, op != nil
}

// ownReplaced compares the server's file at the name of a save by rename with what
// this Mac sent for the name: this save, whose rename landed without an answer, or
// an earlier one.
func (d *Drainer) ownReplaced(rt drainRoute, row *metadata.SpoolRow, base metadata.SpoolBase, dest string, st *unix.Stat_t) (landed, sent bool, _ error) {
	if replaceMayHaveLanded(row, base, st) {
		sum, _, err := d.nsHashFile(rt, dest)
		if err != nil || bytes.Equal(sum, row.SHA256) {
			return err == nil, false, err
		}
	}
	sent, err := d.sentIs(rt, d.sentFile(base), dest, st)
	return false, sent, err
}

// UPLOADS THAT GO ON WITHOUT THEIR ROW.
//
// An upload that waits for a dead link does not see that a newer save took its name,
// or that its save got another one. When the link is back it writes the rest into the
// server's file. A newer upload must not look at that file before it stops, and must
// not write into it at the same time.

var errSuperseded = errors.New("a newer save took the place of this upload")

// supersededWriter ends an upload after the first checkpoint at which its row is gone, or
// before the next write when a WRITE of the program took the save back (take_back.go): the
// local copy changes then, and each block costs the link's time.
type supersededWriter struct {
	durableSyncWriter
	takenBack func() bool
	claimed   func() (bool, error)
	arrived   func() // bytes are on the server
}

func (w supersededWriter) Write(p []byte) (int, error) {
	if w.takenBack() {
		return 0, errSuperseded
	}
	return w.durableSyncWriter.Write(p)
}

func (w supersededWriter) Sync() error {
	if w.takenBack() {
		return errSuperseded
	}
	if err := w.durableSyncWriter.Sync(); err != nil {
		return err
	}
	w.arrived()
	if ok, err := w.claimed(); err == nil && !ok {
		return errSuperseded
	}
	return nil
}

// fileWriters are the uploads that write into a file of the server now.
type fileWriters struct {
	mu    sync.Mutex
	inode map[int64]uint64 // by spool row
	told  map[int64]bool   // the rows that wait, once each in the log
}

func (w *fileWriters) begin(row int64, inode uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.inode == nil {
		w.inode = make(map[int64]uint64)
	}
	w.inode[row] = inode
	delete(w.told, row)
}

func (w *fileWriters) end(row int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.inode, row)
}

// another reports that the upload of another row writes into the file.
func (w *fileWriters) another(row int64, inode uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for id, at := range w.inode {
		if at == inode && id != row {
			return true
		}
	}
	return false
}

// otherWriterPause is how long an upload waits before it looks again whether an older
// one still writes into its file.
const otherWriterPause = time.Second

// firstWait reports, once for each row, that it begins to wait.
func (w *fileWriters) firstWait(row int64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.told[row] {
		return false
	}
	if w.told == nil {
		w.told = make(map[int64]bool)
	}
	w.told[row] = true
	return true
}

// waitForOtherWriter puts the row back. It costs the save none of its tries.
func (d *Drainer) waitForOtherWriter(row *metadata.SpoolRow) {
	if d.writers.firstWait(row.ID) {
		jmlog.Info("drain: this upload waits until an older one of this Mac has stopped to write into the same file", "path", row.NFSPath)
	}
	if err := d.spool.Meta().DeferReady(row.ID, time.Now().Add(otherWriterPause)); err != nil {
		jmlog.Warn("drain: put back an upload whose file is still written", "path", row.NFSPath, "error", err.Error())
	}
	d.scheduleDelayedWake(otherWriterPause)
}

// sentFileGrew reports that the file which this save replaces is still the one of an
// earlier upload of this Mac, and that its bytes can be of that upload: JuiceFS can
// write the rest of them long after the upload ended. The next try compares them.
func (d *Drainer) sentFileGrew(rt drainRoute, row *metadata.SpoolRow, dest string) bool {
	base, _ := d.rowDrainBase(row)
	f := d.sentFile(base)
	if f == nil {
		return false
	}
	st, err := d.lookNow(rt, dest)
	return err == nil && uint64(st.Ino) == f.Claim.Ino && sentMayBe(f, &st) //nolint:unconvert // int types differ on Darwin
}
