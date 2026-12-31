package nfs

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// RIGHTS AND DATES THAT THE SERVER GETS LATER.
//
// A program sets the rights or the date of a file or folder, and gets its answer at
// once. The server gets them later in three cases:
//
//	there is no link        an editor lays out a folder tree on a trip
//	uploads wait below      `cp -R`, the Finder and Python's copytree make a folder,
//	  the folder            fill it, and give it the rights and the date of the
//	                        original at the end. A folder that is closed (0555)
//	                        refuses the files that come after that, and each of
//	                        them gives it a new date
//	the name is in use      by the upload of the file, or the folder is just being
//	                        made on the server. macOS repeats a refused SETATTR only
//	                        after 4 s, and the save of the program stands still
//
// They are kept in the database (metadata/waiting_attrs.go) until the server has them.
// A folder that has to be closed gets, until its uploads are over, the rights with the
// owner's "write" and "search" open. This Mac shows the final rights from the start,
// and the date of a file too. It refuses new entries by those rights.
//
// WHO WINS. The last one, by the clock of the change. The server keeps one time for
// the last change of any kind (ctime), so these are the rules:
//
//	the server still has what this Mac knew before        ours
//	it has something else, and its last change is older   ours
//	it has something else, and its last change is newer   the teammate's
//
// Two things cannot be told apart. A teammate who changed the rights before us and
// something else after us counts as newer. And once an upload of ours went into a
// folder, the date of the folder is ours: so each folder is looked at before the first
// one goes in (foldersReady). The same when one was on its way as the date was set
// (ownChanges).
//
// A save that failed is not waited for: it is in the list of failed saves, and the
// folder must not stay open for ever because of it.

const folderOpen fs.FileMode = 0o300 // what an upload into a folder needs

func closes(w metadata.WaitingAttrs) bool {
	return w.SetsMode && w.Dir && w.Mode&folderOpen != folderOpen
}

// unasked reports that the server was not looked at since the wish was made.
func unasked(w metadata.WaitingAttrs) bool {
	return w.SetsMode && w.ModeAt != 0 || w.SetsDate && !w.Ours
}

// attrsWait reports whether something can wait for name: macOS sets the rights and
// dates of its own files all the time, and nobody looks at them there.
func attrsWait(name string) bool {
	base := path.Base(name)
	return !strings.HasPrefix(base, "._") && base != ".DS_Store" && !hiddenName(base)
}

// rightsPlan is what a chmod does. server is what the server gets now.
type rightsPlan struct {
	server os.FileMode
	settle func(failed bool) // after the call: whether the server did not take it
}

// planRights records the wish that a chmod of row leaves, if any. online says that the
// server can be asked now.
func (h *JuiceMountHandler) planRights(row *metadata.Entry, mode os.FileMode, online bool) (rightsPlan, error) {
	plan := rightsPlan{mode, func(bool) {}}
	spool := h.spool.Load()
	if spool == nil || row == nil || row.Inode <= 1 || row.Mode&os.ModeSymlink != 0 {
		return plan, nil
	}
	mode = mode.Perm()
	before, _ := h.store.WaitingAttrsOf(row.Inode)
	_, pending := spool.pendingDir(row.Path)
	offline := !online && pin.IsOffline()
	w := before
	w.SetsMode, w.Path, w.Dir, w.OnServer, w.Mode, w.ModeAt = false, row.Path, row.IsDir, h.fileNumber(row), mode, 0
	open := mode
	if row.IsDir && mode&folderOpen != folderOpen && (online || pending) {
		waits, err := spool.meta.UploadWaitsBelow(row.Path)
		if err != nil {
			return plan, err
		}
		if waits {
			open = mode | folderOpen
		}
	}
	switch {
	case !attrsWait(row.Path):
	case offline && pending: // it is made with these rights, unless a teammate has made it
		w.SetsMode, w.Open, w.ModeAt = true, open, time.Now().UnixNano()
	case offline && !row.IsDir && spool.HasPending(row.Path):
		// the upload brings the rights that this Mac shows
	case offline:
		w.SetsMode, w.ModeAt = true, time.Now().UnixNano()
		if w.Open = row.Mode.Perm(); before.SetsMode {
			w.Open = before.Open
		}
	case open != mode: // the server gets the open ones at once, the wish after the uploads
		w.SetsMode, w.Open, plan.server = true, open, open
	}
	put := func(to metadata.WaitingAttrs) error {
		return h.store.ChangeWaitingAttrs(row.Inode, func(now *metadata.WaitingAttrs) {
			now.Path, now.Dir, now.OnServer = to.Path, to.Dir, to.OnServer
			now.SetsMode, now.Mode, now.Open, now.ModeAt = to.SetsMode, to.Mode, to.Open, to.ModeAt
		})
	}
	record := func(to metadata.WaitingAttrs) {
		if err := put(to); err != nil {
			jmlog.Warn("the list of rights that wait was not changed", "path", row.Path, "error", err.Error())
		}
	}
	if !w.SetsMode {
		plan.settle = func(failed bool) {
			if !failed && before.SetsMode {
				record(w)
			}
		}
		return plan, nil
	}
	plan.settle = func(failed bool) {
		if failed {
			record(before)
			return
		}
		h.attrsChanged()
	}
	return plan, put(w) // before the server is asked: a crash must not lose it
}

// fileNumber is the server's number of the file of row, 0 for a folder.
func (h *JuiceMountHandler) fileNumber(row *metadata.Entry) uint64 {
	if row.IsDir {
		return 0
	}
	if m, moved := h.spool.Load().movedTo(row.Path); moved { // after a restart only this knows it
		return m.File.Ino
	}
	return h.numberOnServer(row)
}

// noDate is no date of any file.
const noDate = -1

// attrsChanged has the drainer look at what waits.
func (h *JuiceMountHandler) attrsChanged() {
	if d := h.drainer.Load(); d != nil {
		d.wakeNonBlocking()
	}
}

// dateLater has the file or folder of row get the date at. was is the date that it had.
func (h *JuiceMountHandler) dateLater(row *metadata.Entry, at time.Time, was int64) error {
	if !attrsWait(row.Path) {
		return nil
	}
	offline := pin.IsOffline()
	_, pending := h.spool.Load().pendingDir(row.Path)
	if pending {
		was = noDate // this Mac made it, so what the server has there is a teammate's
	}
	drainer := h.drainer.Load()
	onItsWay := row.IsDir && drainer != nil && drainer.ownChanges.in(row.Path)
	server := h.fileNumber(row) // the store cannot be asked inside its own change
	err := h.store.ChangeWaitingAttrs(row.Inode, func(w *metadata.WaitingAttrs) {
		if !w.SetsDate {
			w.Was = was
		}
		// The date of a folder that the server has is known here, with a link.
		w.Ours = row.IsDir && (w.Ours || !offline && !pending || onItsWay)
		w.Path, w.Dir, w.OnServer, w.SetsDate = row.Path, row.IsDir, server, true
		w.Date, w.DateAt = at.UnixNano(), time.Now().UnixNano()
	})
	if err != nil {
		return err
	}
	if row.IsDir {
		h.store.ClearDirectoryVisibilityMtime(row.Path)
	}
	if offline { // nothing else flushes it, and it can wait for days
		if err := testFlushLog(h.store); err != nil {
			jmlog.Warn("a date that waits is not on disk; a power cut now can lose it", "path", row.Path, "error", err.Error())
		}
	}
	h.attrsChanged()
	return nil
}

// dropDate ends the wait of a date for the file at rel: it has a later one.
func (h *JuiceMountHandler) dropDate(rel string) {
	if h.store.CountWaitingAttrs() == 0 {
		return
	}
	if row := h.store.LookupByPath(rel); row != nil {
		if err := h.store.ChangeWaitingAttrs(row.Inode, func(w *metadata.WaitingAttrs) { w.SetsDate = false }); err != nil {
			jmlog.Warn("a date that waited was not taken back", "path", rel, "error", err.Error())
		}
	}
}

// dropAttrs ends the wait of everything for the file or folder of row: it is removed
// here. What waited for it must not reach another one that gets its name later.
func (h *JuiceMountHandler) dropAttrs(row *metadata.Entry) {
	if row == nil || h.store.CountWaitingAttrs() == 0 {
		return
	}
	err := h.store.ChangeWaitingAttrs(row.Inode, func(w *metadata.WaitingAttrs) { w.SetsMode, w.SetsDate = false, false })
	if err != nil {
		jmlog.Warn("rights and a date that waited for a removed file or folder were not taken back", "path", row.Path, "error", err.Error())
	}
}

// lookBeforeOwnChange judges what waits for the server's file with the number file by
// st, which is what the server has just before this Mac renames it. The rename moves
// the server's time of change, and a look after it would take a teammate's older change
// for a later one. What is older than ours counts from here on as what this Mac knew.
func (d *Drainer) lookBeforeOwnChange(file uint64, st *unix.Stat_t) {
	if d.ns == nil || d.ns.store.CountWaitingAttrs() == 0 {
		return
	}
	perm, mtime, ctime := os.FileMode(st.Mode).Perm(), st.Mtim.Nano(), st.Ctim.Nano()
	for _, w := range d.ns.store.ListWaitingAttrs() {
		if w.Dir || !unasked(w) || w.OnServer != file && d.ns.fileOf(w.Inode) != file {
			continue
		}
		err := d.ns.store.ChangeWaitingAttrs(w.Inode, func(now *metadata.WaitingAttrs) {
			if *now != w {
				return
			}
			if now.SetsMode && now.ModeAt != 0 && ctime < now.ModeAt {
				now.Open = perm
			}
			if now.SetsDate && ctime < now.DateAt {
				now.Was = mtime
			}
		})
		if err != nil {
			jmlog.Info("what the server had before a rename was not noted", "path", w.Path, "error", err.Error())
		}
	}
}

// giveUpAttrs is the number of definite refusals (dirRetryBackoff: about two minutes)
// after which a file or folder keeps what it has.
const giveUpAttrs = 8

// attrName is the name that the file or folder of w has now.
func (d *Drainer) attrName(w metadata.WaitingAttrs) string {
	if e := d.ns.store.LookupByInode(w.Inode); e != nil && e.IsDir == w.Dir {
		return e.Path
	}
	return w.Path
}

// settleAttrs gives the server what waits, in the background. It returns true while
// something does.
func (d *Drainer) settleAttrs(rt drainRoute) bool {
	if d.ns == nil || d.ns.store.CountWaitingAttrs() == 0 {
		return false
	}
	if !d.settlingAttrs.CompareAndSwap(false, true) {
		return true
	}
	// Each round looks at everything, and a copy of a large tree leaves thousands that
	// wait for its last upload.
	if time.Until(time.Unix(0, d.attrsNotBefore.Load())) > 50*time.Millisecond {
		d.settlingAttrs.Store(false)
		return true // the dispatcher comes back
	}
	d.inFlight.Add(1)
	go func() {
		defer d.inFlight.Done()
		defer d.settlingAttrs.Store(false)
		begin := time.Now()
		defer func() { d.attrsNotBefore.Store(time.Now().Add(min(4*time.Since(begin), 5*time.Second)).UnixNano()) }()
		waiting := d.ns.store.ListWaitingAttrs()
		// A folder that waits keeps those above it open: a closed one could lock
		// the way to it.
		above := make(map[string]bool)
		at := make([]string, len(waiting))
		for i, w := range waiting {
			at[i] = d.attrName(w)
			for p := path.Dir(at[i]); p != "." && p != "/" && !above[p]; p = path.Dir(p) {
				above[p] = true
			}
		}
		var wg sync.WaitGroup
		slots := make(chan struct{}, 8)
		for i, w := range waiting {
			if !d.attrsRetry.due(int64(w.Inode)) {
				continue
			}
			select {
			case <-d.stop:
				wg.Wait()
				return
			case slots <- struct{}{}:
			}
			wg.Go(func() {
				defer func() { <-slots }()
				d.settleAttr(rt, at[i], w, above[at[i]])
			})
		}
		wg.Wait()
	}()
	return true
}

// foldersReady looks at the folders above names that got rights or a date without a
// link, before the first upload, name or link changes them: a folder that was opened here
// must be open there, and after the change nobody can tell whose date the folder has.
func (d *Drainer) foldersReady(rt drainRoute, names ...string) {
	if d.ns == nil || d.ns.store.CountWaitingAttrs() == 0 {
		return
	}
	var wg sync.WaitGroup
	done := make(map[string]bool)
	for _, name := range names {
		for _, w := range d.unreadyAbove(name) {
			if dir := d.attrName(w); !done[dir] && d.attrsRetry.due(int64(w.Inode)) {
				done[dir] = true
				wg.Go(func() { d.settleAttr(rt, dir, w, true) })
			}
		}
	}
	wg.Wait()
}

// folderReady looks at the folders above name, a path of the volume or below the mount,
// before the app itself removes or renames something there. false: try again later.
func (d *Drainer) folderReady(rt drainRoute, name string) bool {
	if d.ns == nil || d.ns.store.CountWaitingAttrs() == 0 {
		return true
	}
	rel, err := d.engineRel(name)
	if err != nil {
		return true // no change there either
	}
	d.foldersReady(rt, rel)
	return len(d.unreadyAbove(rel)) == 0
}

// errFolderNotReady: see folderReady.
var errFolderNotReady = errors.New("the rights and the date of its folder were not compared yet")

// unreadyAbove returns what waits for the folders above name and was not compared with
// the server yet.
func (d *Drainer) unreadyAbove(name string) (out []metadata.WaitingAttrs) {
	if d.ns == nil || d.ns.store.CountWaitingAttrs() == 0 {
		return nil
	}
	for dir := path.Dir(name); dir != "." && dir != "/"; dir = path.Dir(dir) {
		if _, pending := d.spool.pendingDir(dir); pending {
			continue
		}
		if e := d.ns.store.LookupByPath(dir); e != nil {
			if w, ok := d.ns.store.WaitingAttrsOf(e.Inode); ok && unasked(w) {
				out = append(out, w)
			}
		}
	}
	return out
}

// attrsDue says what of w the file or folder at name can get now. ok: it can get
// something, or it has to be looked at.
func (d *Drainer) attrsDue(name string, w metadata.WaitingAttrs, below bool) (mode, date, ok bool) {
	uploads := false
	if w.Dir {
		if _, pending := d.spool.pendingDir(name); pending {
			return // the folder itself is not on the server yet
		}
		var err error
		if uploads, err = d.spool.meta.UploadWaitsBelow(name); err != nil {
			return
		}
	} else if d.spool.HasPending(name) || d.spool.ReadFault(name) || d.spool.waitsForServer(name) {
		return // the save and the name first: they are compared with the file as it was
	} else if _, moves := d.spool.moveOf(d.ns.fileOf(w.Inode)); moves {
		return
	}
	mode = w.SetsMode && !(closes(w) && (uploads || below))
	date = w.SetsDate && !(w.Dir && (uploads || d.stageIsLeftIn(name)))
	return mode, date, mode || date || unasked(w)
}

// settleAttr gives the file or folder at name what waits for it, as far as that is
// possible now. below: something waits for a file or folder in it.
func (d *Drainer) settleAttr(rt drainRoute, name string, w metadata.WaitingAttrs, below bool) {
	if pin.IsOffline() || (!rt.active() && !pin.FUSEIdentityOK()) {
		return
	}
	// First without the name: it would keep out the folders below, which are next.
	if _, _, ok := d.attrsDue(name, w, below); !ok {
		return
	}
	if !w.Dir {
		if err := d.ns.ownFileFirst(name); err != nil { // hidden_names.go
			if errors.Is(err, errFUSETimeout) {
				d.scheduleDelayedWake(200 * time.Millisecond)
				return
			}
			// Teammate changed x in place or server permanently refused separating
			// x from .nfs...: drop the waiting attr so the drainer does not spin.
			_ = d.ns.store.ChangeWaitingAttrs(w.Inode, func(now *metadata.WaitingAttrs) {
				if *now == w {
					*now = metadata.WaitingAttrs{Inode: w.Inode}
				}
			})
			return
		}
	}
	store := d.ns.store
	admit := d.onDirAdmission
	if !w.Dir {
		admit = d.onDrainAdmission
	}
	var op *namespaceOperation
	if admit != nil {
		if op = admit(name); op == nil { // no chmod, rename or delete meanwhile
			d.scheduleDelayedWake(200 * time.Millisecond)
			return
		}
		defer func() { op.finish(nil) }()
	}
	if now, ok := store.WaitingAttrsOf(w.Inode); !ok || now != w {
		return
	}
	modeNow, dateNow, ok := d.attrsDue(name, w, below)
	if !ok {
		return
	}
	left, err := w, error(nil)
	if modeNow || unasked(w) {
		left, err = d.compareAttrs(rt, name, w, modeNow)
	}
	if err == nil && dateNow && left.SetsDate {
		if err = d.giveDate(op, name, left); err == nil {
			left.SetsDate = false
		}
	}
	var gone *attrsGone
	switch {
	case err == nil:
		d.attrsRetry.clear(int64(w.Inode))
	case errors.As(err, &gone):
		jmlog.Info("rights or a date that were set here have no file or folder on the server any more", "path", name, "why", gone.what)
		left = metadata.WaitingAttrs{Inode: w.Inode}
		d.attrsRetry.clear(int64(w.Inode))
	case pin.IsOffline(): // what is done is done, and the next look tells the rest
	default:
		definite := errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.ENOTSUP)
		if failures := d.attrsRetry.failed(int64(w.Inode)); !definite || failures < giveUpAttrs {
			jmlog.Info("the server did not take rights or a date yet; will retry", "path", name, "error", err.Error())
			break // what is done is done
		}
		jmlog.Warn("the server does not take the rights or the date that were set here; it keeps its own", "path", name,
			"wanted", w.Mode.String(), "error", err.Error())
		if left.SetsMode {
			if err := store.UpdateMode(name, left.Open); err != nil {
				return
			}
		}
		left = metadata.WaitingAttrs{Inode: w.Inode}
		d.attrsRetry.clear(int64(w.Inode))
	}
	if left == w {
		return
	}
	err = store.ChangeWaitingAttrs(w.Inode, func(now *metadata.WaitingAttrs) {
		if *now == w { // the name is held, but a date of a folder does not ask for it
			*now = left
		}
	})
	if err != nil {
		jmlog.Info("what waited is on the server, but still in the list", "path", name, "error", err.Error())
	} else if !left.SetsMode && !left.SetsDate {
		d.wakeNonBlocking() // the folder above may be next
	}
}

// attrsGone: the name has nothing on the server that the wish is for.
type attrsGone struct{ what string }

func (e *attrsGone) Error() string { return e.what }

// compareAttrs looks at the server once and decides who wins. It sets the rights, or
// opens the folder until modeNow. What it returns waits still.
func (d *Drainer) compareAttrs(rt drainRoute, name string, w metadata.WaitingAttrs, modeNow bool) (metadata.WaitingAttrs, error) {
	store, row := d.ns.store, d.ns.store.LookupByPath(name)
	now, err := d.attrsOnServer(rt, name)
	switch {
	case errors.Is(err, os.ErrNotExist) && row == nil:
		return w, &attrsGone{"it was deleted"}
	case err != nil:
		return w, err
	case now.mode.IsDir() != w.Dir || !w.Dir && !now.mode.IsRegular(),
		now.inode != w.Inode && now.inode != w.OnServer && !store.SameFile(w.Inode, now.inode) && !(syntheticInode(w.Inode) && row != nil && row.Inode == now.inode):
		return w, &attrsGone{"the name has another file or folder now"}
	}
	older := func(at int64) bool { return at != 0 && now.ctime < at }
	if w.SetsDate && !w.Ours && !knownDate(now.mtime, w.Was) && now.mtime != w.Date && !older(w.DateAt) {
		jmlog.Info("this was changed on the server after its date was set here; the later date stays", "path", name)
		w.SetsDate = false
	}
	if w.Ours = w.SetsDate && w.Dir; w.SetsDate { // for a file, each look tells
		// Our own change of the rights moves the server's time of change. When the link goes
		// before the date is set, the next look must not take that for a teammate's.
		w.Was = now.mtime
	}
	if !w.SetsMode {
		return w, nil
	}
	perm := now.mode.Perm()
	if perm != w.Open && perm != w.Mode && !older(w.ModeAt) {
		jmlog.Info("a teammate changed the rights after they were set here; theirs stay", "path", name,
			"rights", perm.String(), "ours", w.Mode.String())
		if err := store.UpdateMode(name, perm); err != nil {
			return w, err
		}
		w.SetsMode = false
		return w, nil
	}
	want := w.Mode
	if !modeNow { // closed after the uploads
		if want = perm; perm&folderOpen != folderOpen {
			want = w.Mode | folderOpen
		}
	}
	if perm != want {
		store.NoteOwnAttrChange(name)
		known := !w.Dir && d.ns.asKnown(name, row)
		if err := now.chmod(want); err != nil {
			return w, err
		}
		if known {
			var postCtimeNs int64
			if row != nil {
				postCtimeNs = d.ns.postOwnAttrCtime(name, now.inode, row.Size, now.mtime)
			}
			d.ns.noteVerifiedOwnAttrAt(now.inode, postCtimeNs)
		}
	}
	if !modeNow {
		w.Open, w.ModeAt = want, 0
		return w, nil
	}
	// The row gets a new version, so that an answer from before the change is not
	// taken for a later one.
	if err := store.UpdateMode(name, w.Mode); err != nil {
		return w, err
	}
	w.SetsMode = false
	return w, nil
}

// knownDate: was is what this Mac knew. A whole second can be all that it knew.
func knownDate(now, was int64) bool {
	return now == was || was%1e9 == 0 && now-now%1e9 == was
}

// serverAttrs is what the server has under a name.
type serverAttrs struct {
	inode        uint64
	mode         os.FileMode
	mtime, ctime int64
	chmod        func(os.FileMode) error
}

// attrsOnServer looks at what has the name on the server. chmod changes that: over the
// engine by its number, so that each part of the path is asked for once. Nobody waits
// for this, so it has the long limit: far away, each part of the path is a round trip,
// and the limit for a client's call was over before the end.
func (d *Drainer) attrsOnServer(rt drainRoute, name string) (now serverAttrs, err error) {
	if !rt.active() {
		full := filepath.Join(d.fuseRoot, name)
		var st unix.Stat_t
		if err := kernelLstat(full, &st); err != nil {
			return now, err
		}
		fi, err := os.Lstat(full)
		if err != nil {
			return now, err
		}
		return serverAttrs{testOpenedInode(full, fi), fi.Mode(), st.Mtim.Nano(), st.Ctim.Nano(),
			func(mode os.FileMode) error { return chmodNoFollow(full, uint32(mode), nil) }}, nil
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	a, ref, err := d.ns.metaResolve(ctx, rt.me, name, false)
	if err != nil {
		return now, err
	}
	return serverAttrs{a.Ino, a.Mode, a.Mtime.UnixNano(), a.Ctime.UnixNano(), func(mode os.FileMode) error {
		ctx, cancel := foregroundCtx()
		defer cancel()
		_, err := rt.we.SetAttr(ctx, ref, EngineSetAttr{Set: wire.SetAttrMode, Mode: uint16(mode.Perm())})
		return err
	}}, nil
}

// giveDate dates the server's file or folder at name.
func (d *Drainer) giveDate(op *namespaceOperation, name string, w metadata.WaitingAttrs) error {
	at := time.Unix(0, w.Date)
	if !w.Dir {
		if op == nil {
			op = &namespaceOperation{}
		}
		file := d.ns.fileOf(w.Inode)
		if syntheticInode(file) && w.OnServer != 0 {
			file = w.OnServer
		}
		return d.ns.setServerDate(op, name, at, file)
	}
	return d.ns.dateFolder(name, w.Inode, at)
}

// dateFolder dates the server's folder at name if it is the one that is meant,
// and persists the resulting mtime into the mirror row so GETATTR keeps the
// date once waiting_attrs clears.
func (h *JuiceMountHandler) dateFolder(name string, inode uint64, at time.Time) error {
	row := h.store.LookupByPath(name)
	me, we := h.writeRoute()
	if we == nil && h.fusePath == "" {
		return nil
	}
	got, err := h.dateOnServer(me, we, name, at, true, func(there uint64) error {
		if there == inode || syntheticInode(inode) && row != nil && there == row.Inode {
			return nil
		}
		return &attrsGone{"the name has another folder now"}
	})
	if errors.Is(err, os.ErrNotExist) && row == nil {
		return &attrsGone{"the folder was deleted"}
	}
	if err = h.classifyBlipError(err); err != nil {
		return err
	}
	storeInode := inode
	if syntheticInode(inode) {
		if row == nil {
			return nil
		}
		storeInode = row.Inode
	}
	if got.IsZero() {
		got = at
	}
	if serr := h.store.SetOwnDirMtime(storeInode, name, got); serr != nil {
		jmlog.Warn("the date of a folder was set on the server but not stored in the mirror", "path", name, "error", serr.Error())
	}
	return nil
}
