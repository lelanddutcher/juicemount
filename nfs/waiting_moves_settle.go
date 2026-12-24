package nfs

import (
	"errors"
	"fmt"
	"os"
	"path"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// THE SERVER FOLLOWS (waiting_moves.go).
//
// Each record is settled on its own, before any upload at its names. The file is
// looked for by its number, so a teammate's file is never taken for it:
//
//	the file is not there          a teammate renamed, deleted or replaced it. That
//	                               stays, and this Mac shows what the server has
//	moved here                     the server renames it, never over another file
//	moved here, a save has its     the same. But if a teammate changed it meanwhile it
//	  former name                  stays, and the save becomes a conflict copy
//	deleted here, a save has its   the save replaces the file, if it is as this Mac
//	  former name                  knew it; else it becomes a conflict copy
//	deleted here, no save          the server deletes it, if it is as this Mac knew it
//	replaced here by a moved file  the same, once it is sure that the other one comes
//	deleted or replaced here, and  it stays, as one that a teammate changed. The save
//	  nobody here has read it      or the file that took its name goes beside it
//	  (file_conflicts.go)
//
// So nothing goes away that this Mac has not shown. The look and the rename are two
// calls: after the rename the file is looked at again, and another one than the look
// found goes back. Between the look and a delete the time of one call is left.

// settleWaitingMoves reports that some records wait still.
func (d *Drainer) settleWaitingMoves(rt drainRoute, sentWait map[string]bool) (wait bool) {
	spool := d.spool
	if spool.moves.n.Load() == 0 || d.ns == nil {
		return false
	}
	var inos []uint64
	spool.eachMove(func(m metadata.WaitingMove) bool { inos = append(inos, m.File.Ino); return true })
	slices.Sort(inos)
	for _, ino := range inos {
		if ok, _ := rt.canDrain(); !ok || d.stopAsked() {
			return true
		}
		err := d.settleMove(rt, ino, sentWait, nil)
		if err == nil {
			continue
		}
		wait = true
		if !newNameRefused(err) {
			jmlog.Debug("a change of a name that was made offline waits", "file", ino, "error", err.Error())
		} else if d.moveFailed(ino) {
			d.giveUpMove(ino, err)
		}
	}
	return wait || spool.moves.n.Load() != 0 // one that moved aside goes on in the next round
}

var errNoFreeName = errors.New("no free conflict name")

// newNameRefused reports that the server answered, and that the answer is no. A link
// that comes and goes gives other errors, and the change then waits as long as it has to.
func newNameRefused(err error) bool {
	for _, no := range []error{errNoFreeName, syscall.EPERM, syscall.EACCES, syscall.EROFS, syscall.ENAMETOOLONG, syscall.EINVAL,
		syscall.ENOTDIR, syscall.EISDIR, syscall.EEXIST, syscall.EDQUOT, syscall.ENOSPC, syscall.ENOENT} {
		if errors.Is(err, no) {
			return true
		}
	}
	return false
}

func (d *Drainer) stopAsked() bool {
	select {
	case <-d.stop:
		return true
	default:
		return false
	}
}

// moveGivesUpAfter is how long the server refuses a change before its record ends. A
// project's lease can take some seconds to come back after the link.
var moveGivesUpAfter = time.Minute

type moveFails struct {
	n     int
	since time.Time
}

// moveFailed counts a refusal, and reports whether it was the last one.
func (d *Drainer) moveFailed(ino uint64) (last bool) {
	moves := &d.spool.moves
	moves.mu.Lock()
	defer moves.mu.Unlock()
	if moves.fails == nil {
		moves.fails = make(map[uint64]moveFails)
	}
	f := moves.fails[ino]
	if f.n++; f.n == 1 {
		f.since = time.Now()
	}
	moves.fails[ino] = f
	return f.n >= sentTries && time.Since(f.since) >= moveGivesUpAfter
}

func (s *SpoolStore) moveOf(ino uint64) (metadata.WaitingMove, bool) {
	s.moves.mu.RLock()
	defer s.moves.mu.RUnlock()
	m, ok := s.moves.byIno[ino]
	return m, ok
}

// giveUpMove ends a record that the server refuses. The file keeps its name there,
// and this Mac shows it.
func (d *Drainer) giveUpMove(ino uint64, cause error) {
	m, ok := d.spool.moveOf(ino)
	if !ok {
		return
	}
	op := d.ns.namespace.begin(moveNames(m))
	if op == nil {
		return
	}
	defer op.finish(nil)
	jmlog.Warn("the server refuses a change of a name that was made offline; the file keeps its name there", "path", m.Shown, "new", m.To, "error", cause.Error())
	if err := d.endMove(m, 0); err == nil {
		d.showServer(m)
	}
}

// moveNames are the names that a settle owns.
func moveNames(m metadata.WaitingMove) []string {
	names := slices.Clone(m.Places)
	if m.To != "" && !slices.Contains(names, m.To) {
		names = append(names, m.To)
	}
	return names
}

func (d *Drainer) endMove(m metadata.WaitingMove, ctimeNs int64) error {
	return d.spool.changeMoves(func() error { return d.spool.meta.WaitingMoveDone(m.File.Ino, ctimeNs) }, nil, m.File.Ino)
}

// showServer makes the list agree with the server at every name of m.
func (d *Drainer) showServer(m metadata.WaitingMove, also ...string) {
	for _, name := range append(moveNames(m), also...) {
		if err := d.ns.settleName(name); err != nil {
			jmlog.Info("the list of this Mac follows the server later", "path", name, "error", err.Error())
		}
	}
	if rc := d.ns.redisClient.Load(); rc != nil {
		for _, name := range append(moveNames(m), also...) {
			rc.RereadFolder(path.Dir(name))
		}
	}
}

// settleMove brings the server in order for one file. before are the files whose
// records wait for this one.
func (d *Drainer) settleMove(rt drainRoute, ino uint64, sentWait map[string]bool, before []uint64) error {
	m, ok := d.spool.moveOf(ino)
	if !ok {
		return nil
	}
	if m.To != "" {
		if sentWait[m.To] {
			return errSentBusy
		}
		// The new name can have another file that goes away first.
		other, waits := d.spool.firstAt(m.To, ino)
		first := other.File.Ino
		if waits && other.To == "" {
			// It goes away only for this file. When this one does not come, it stays.
			if stays, err := d.staysThere(rt, m); err != nil {
				return err
			} else if stays {
				if err := d.keepReplaced(first); err != nil {
					return err
				}
				first = 0
			}
		}
		switch {
		case first == 0:
		case slices.Contains(before, first) || len(before) > 64:
			// Two files that swap their names, or a longer circle.
			return d.moveAside(rt, ino)
		default:
			if err := d.settleMove(rt, first, sentWait, append(before, ino)); err != nil {
				return err
			}
			if m, ok = d.spool.moveOf(ino); !ok {
				return nil // settled on the way round
			}
		}
	}
	op := d.ns.namespace.begin(moveNames(m))
	if op == nil {
		return errSentBusy
	}
	defer op.finish(nil)
	if now, ok := d.spool.moveOf(ino); !ok || now.To != m.To || !slices.Equal(now.Places, m.Places) {
		return errSentBusy // the user went on
	}
	at, st, err := d.findMoved(rt, m)
	if err != nil {
		return err
	}
	if at == "" && m.To == "" && !slices.Contains(m.Places, m.Shown) {
		// While the link was there, the program moved away what the server had at Shown,
		// and that was a teammate's new file, which nobody here has seen.
		if beside, err := d.keepTheirs(rt, m.Places[0], m.Shown); err == nil {
			jmlog.Warn("a program moved a teammate's version away that nobody here has read; it is a conflict copy now", "path", m.Shown, "conflict_copy", path.Base(beside))
			if err := d.endMove(m, 0); err != nil {
				return err
			}
			d.showServer(m, beside)
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if at == "" {
		jmlog.Warn("a file that was moved or deleted offline is not on the server under its name any more; the server's names stay",
			"path", m.Shown, "new", m.To)
		if err := d.endMove(m, 0); err != nil {
			return err
		}
		d.showServer(m)
		return nil
	}
	asKnown := isAsKnown(m, &st, at != m.Places[0])
	if m.To == "" {
		return d.settleDelete(rt, m, at, &st, asKnown && !d.spool.conflicts.unreadAt(m.File.Ino, m.Places))
	}
	return d.settleRenamed(rt, m, at, &st, asKnown)
}

// staysThere reports that the file of m does not get its new name: it is gone, or a
// teammate changed it and a save has its former name (settleRenamed).
func (d *Drainer) staysThere(rt drainRoute, m metadata.WaitingMove) (bool, error) {
	at, st, err := d.findMoved(rt, m)
	if err != nil || at == "" {
		return at == "", err
	}
	save, _ := d.saveAt(at)
	return at != m.To && save != nil && !isAsKnown(m, &st, at != m.Places[0]), nil
}

// keepReplaced ends the record of a file that another one was moved over.
func (d *Drainer) keepReplaced(ino uint64) error {
	m, ok := d.spool.moveOf(ino)
	if !ok {
		return nil
	}
	op := d.ns.namespace.begin(moveNames(m))
	if op == nil {
		return errSentBusy
	}
	defer op.finish(nil)
	if now, ok := d.spool.moveOf(ino); !ok || now.To != "" {
		return errSentBusy
	}
	jmlog.Warn("a file that was replaced offline stays on the server: the one that was moved over it does not come", "path", m.Shown)
	if err := d.endMove(m, 0); err != nil {
		return err
	}
	d.showServer(m)
	return nil
}

// findMoved looks for the file by its number, at each name that it can have.
func (d *Drainer) findMoved(rt drainRoute, m metadata.WaitingMove) (at string, st unix.Stat_t, _ error) {
	for _, name := range moveNames(m) {
		st, err := d.lookNow(rt, name)
		switch {
		case errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR):
		case err != nil:
			return "", st, err
		case uint64(st.Ino) == m.File.Ino && st.Mode&unix.S_IFMT == unix.S_IFREG: //nolint:unconvert // int types differ on Darwin
			return name, st, nil
		}
	}
	return "", st, nil
}

// saveAt returns the save that waits for its upload at name, or nil. aside: one is
// there that no upload goes on with.
func (d *Drainer) saveAt(name string) (save *metadata.SpoolRow, aside bool) {
	row, err := d.spool.Meta().LookupByPath(name)
	if err == nil && row != nil {
		return row, false
	}
	row, err = d.spool.Meta().LookupUndrainedByPath(name)
	return nil, err == nil && row != nil && row.RetiredBy == 0
}

func (d *Drainer) settleDelete(rt drainRoute, m metadata.WaitingMove, at string, st *unix.Stat_t, asKnown bool) error {
	save, aside := d.saveAt(at)
	if save != nil {
		if save.DrainState == metadata.DrainDraining {
			return errSentBusy // it sees the record and goes back
		}
		base, _, err := d.spool.Meta().DrainBase(save.ID)
		if err != nil {
			return err
		}
		if o, ok := d.spool.moveOf(base.Ino); ok && o.To == at && base.Ino != m.File.Ino {
			save = nil // it is over a file that gets this name next
		}
	}
	switch {
	case save != nil && asKnown:
		now := metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: m.File.Ino, MtimeNs: st.Mtim.Nano(), CtimeNs: st.Ctim.Nano(), Len: st.Size}
		replaced := false
		if err := d.spool.changeMoves(func() (err error) {
			replaced, err = d.spool.meta.WaitingMoveReplaced(at, now)
			if err == nil && !replaced { // its base is of another kind: its own upload decides
				err = d.spool.meta.WaitingMoveDone(m.File.Ino, 0)
			}
			return err
		}, nil, m.File.Ino); err != nil {
			return err
		}
		return nil
	case save != nil || aside:
		// The save becomes a conflict copy beside the file. One that was set aside is
		// on this Mac only, and without the file the server would have no version.
		jmlog.Warn("a file that was moved away and deleted offline stays on the server", "path", at, "changed_there", !asKnown, "save_set_aside", aside)
		if err := d.endMove(m, 0); err != nil {
			return err
		}
		return nil
	case asKnown:
		d.noteOwn(at)
		if err := d.nsUnlink(rt, at); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := d.endMove(m, 0); err != nil {
			return err
		}
		d.ns.publishEvent(metadata.MetadataEvent{Op: "delete", Path: at, Inode: m.File.Ino})
		jmlog.Info("offline change: deleted on the server too", "path", at, "was", m.Shown)
		return nil
	}
	// A teammate changed the file, and nobody here has seen that. It stays, under a
	// name that says what it is when the program had given it one of its own.
	kept := at
	if at != m.Shown {
		var err error
		if kept, err = d.keepTheirs(rt, at, m.Shown); err != nil {
			return err
		}
	}
	jmlog.Warn("a file that was deleted offline has a teammate's newer version on the server; it stays", "path", kept, "was", m.Shown)
	if err := d.endMove(m, 0); err != nil {
		return err
	}
	d.showServer(m, kept)
	return nil
}

// keepTheirs gives a teammate's version, which a program of this Mac moved to at, the
// name of a conflict copy of was.
func (d *Drainer) keepTheirs(rt drainRoute, at, was string) (string, error) {
	for n := 1; n <= besideNames; n++ {
		beside := conflictName(was, "teammate", n)
		if d.spool.waitsForUpload(beside) {
			continue
		}
		d.noteOwn(at)
		err := d.nsRename(rt, at, beside, wire.RenameFlagNoReplace)
		if err == nil {
			d.spool.conflicts.over(at, false)
			d.spool.noteKeptVersion(was, beside, 0)
			return beside, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return "", err
		}
	}
	return "", fmt.Errorf("%q: %w", was, errNoFreeName)
}

func (d *Drainer) settleRenamed(rt drainRoute, m metadata.WaitingMove, at string, st *unix.Stat_t, asKnown bool) error {
	if at != m.To {
		save, _ := d.saveAt(at)
		if save != nil && !asKnown {
			// A program put its new version in the place of the one it moved away, and
			// a teammate changed that one meanwhile. The save becomes a conflict copy
			// beside it, as after a save by rename. The old version is gone, as it is
			// after any save of a teammate.
			jmlog.Warn("a teammate changed a file that a program moved away offline; it stays, and the save goes beside it", "path", at, "moved_to", m.To)
			if err := d.endMove(m, 0); err != nil {
				return err
			}
			d.showServer(m)
			return nil
		}
		if hasAncestorIn(map[string]bool{at: true}, m.To) {
			return d.moveAsideOwned(rt, m, at, asKnown) // a folder takes this file's name first
		}
		if d.spool.pendingAncestor(m.To) {
			return errSentBusy // the folder is made first
		}
		if !d.hasParent(rt, m.To) {
			if err := d.nsMkdirAll(rt, dirRelFromNFSPath(m.To), 0o755); err != nil {
				return err
			}
		}
		// Written down before it is sent, so that a lost answer does no harm.
		if len(m.Places) > 1 || m.Places[0] != at || !slices.Contains(m.Places, m.To) {
			m.Places = append(slices.DeleteFunc(slices.Clone(m.Places), func(p string) bool { return p == m.To }), m.To)
			if err := d.spool.putMoves([]metadata.WaitingMove{m}); err != nil {
				return err
			}
		}
		d.noteOwn(at)
		err := d.nsRename(rt, at, m.To, wire.RenameFlagNoReplace)
		if errors.Is(err, os.ErrExist) {
			beside, err := d.putBeside(rt, at, m.To, st)
			if err != nil {
				return err
			}
			jmlog.Warn("the new name of a file that was moved offline has another file on the server; the moved file gets a conflict name", "path", m.To, "conflict_copy", path.Base(beside))
			if err := d.endMove(m, 0); err != nil {
				return err
			}
			d.showServer(m, beside)
			return nil
		} else if err != nil {
			return err
		}
		if err := d.stillTheSame(rt, m, at, st, save != nil); err != nil {
			return err
		}
		d.spool.conflicts.renamed(at, m.To, true)
	}
	ctime := int64(0)
	if asKnown { // else a save that waits over it compares, and finds the teammate's change
		if now, err := d.lookNow(rt, m.To); err == nil && now.Ino == st.Ino && now.Size == st.Size && now.Mtim == st.Mtim {
			ctime = now.Ctim.Nano()
		}
	}
	if err := d.endMove(m, ctime); err != nil {
		return err
	}
	d.ns.store.NameArrived(m.File.Ino, m.To) // a listing from before the rename can have marked it
	if !asKnown {
		d.showServer(m)
	} else if row := d.ns.store.LookupByPath(m.To); row != nil && !d.spool.waitsForUpload(m.To) {
		_ = d.ns.keepRow(row) // a listing that was read before this must not take its place
	}
	d.ns.publishEvent(metadata.MetadataEvent{Op: "rename", Path: m.To, OldPath: at, Size: st.Size,
		Mtime: st.Mtim.Nano() / 1e9, MtimeNsec: uint32(st.Mtim.Nano() % 1e9), Inode: m.File.Ino})
	jmlog.Info("offline change: renamed on the server too", "old", at, "new", m.To)
	return nil
}

// stillTheSame looks, after the rename of the file st from at to m.To, whether the
// rename took that file. A teammate can have put another one at the name since the look,
// and that one goes back. So does the same file with other bytes when a save waits at
// its former name: it belongs there, and the save goes beside it.
func (d *Drainer) stillTheSame(rt drainRoute, m metadata.WaitingMove, at string, st *unix.Stat_t, saved bool) error {
	now, err := d.lookNow(rt, m.To)
	if err != nil {
		return errors.Join(err, errSentBusy) // both names are on record
	}
	if now.Ino == st.Ino && (!saved || now.Size == st.Size && now.Mtim == st.Mtim) {
		return nil
	}
	jmlog.Info("a teammate changed a file while the server got its new name; it goes back", "path", at, "new", m.To)
	if err := d.nsRename(rt, m.To, at, wire.RenameFlagNoReplace); err != nil {
		return errors.Join(err, errSentBusy)
	}
	return errSentBusy // decide again
}

func (d *Drainer) noteOwn(name string) { d.ns.store.NoteOwnWrite(name) }

// moveAside gives a file a name in between, because its new name is free only after
// another file has left it, and that one waits for this one's.
func (d *Drainer) moveAside(rt drainRoute, ino uint64) error {
	m, ok := d.spool.moveOf(ino)
	if !ok {
		return nil
	}
	op := d.ns.namespace.begin(moveNames(m))
	if op == nil {
		return errSentBusy
	}
	defer op.finish(nil)
	at, st, err := d.findMoved(rt, m)
	if err != nil {
		return err
	}
	if at == "" {
		return errSentBusy // settleMove has the rule
	}
	return d.moveAsideOwned(rt, m, at, isAsKnown(m, &st, at != m.Places[0]))
}

// asidePrefix starts the name in between. It is no stage of an upload: a sweep of
// those removes them.
const asidePrefix = ".juicemount-moving-"

func (d *Drainer) moveAsideOwned(rt drainRoute, m metadata.WaitingMove, at string, asKnown bool) error {
	if strings.HasPrefix(path.Base(at), asidePrefix) { // the answer to that rename was lost
		m.Places = []string{at}
		return d.spool.putMoves([]metadata.WaitingMove{m})
	}
	aside := path.Join(path.Dir(at), fmt.Sprintf("%s%d-%x", asidePrefix, m.File.Ino, time.Now().UnixNano()))
	m.Places = append(slices.Clone(m.Places), aside)
	if err := d.spool.putMoves([]metadata.WaitingMove{m}); err != nil {
		return err
	}
	d.noteOwn(at)
	if err := d.nsRename(rt, at, aside, wire.RenameFlagNoReplace); err != nil {
		return err
	}
	if asKnown { // it still is; the rename gave it another change time
		now, err := d.lookNow(rt, aside)
		if err != nil {
			return err
		}
		m.File.CtimeNs = -now.Ctim.Nano()
	}
	// Its former name is free now, for the file that waits for it.
	m.Places = []string{aside}
	return d.spool.putMoves([]metadata.WaitingMove{m})
}
