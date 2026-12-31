package nfs

import (
	"context"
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

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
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
//	replaced here by a moved file  the same, after the other one has its name
//	deleted or replaced here, and  it stays, as one that a teammate changed. The save
//	  nobody here has read it      or the file that took its name goes beside it
//	  (file_conflicts.go)
//
// So nothing goes away that this Mac has not shown.
//
// The server renames and deletes by name, and a look is another call. A teammate can
// save by rename between the two, and the act would then hit the new file. So a file
// first gets a name in between (asideName), which nobody else uses. What is there then
// is looked at: another file goes back to its name, and this one is renamed or
// deleted. For each file these are one rename and one look more. The record says
// before each step where the file can be, so a stop or a lost answer does no harm.
//
// One change is not seen: a teammate who, in the moment between the first look and the
// rename, writes as many bytes into the file and also sets its date back. The rename
// itself gives the file a new change time.
//
// A teammate who has the file open can still write into it after the last look. For a
// moved file that changes nothing. A deleted one is in the trash of the volume for as
// long as the volume keeps that, with these bytes: JuiceFS writes by number.

// settleWaitingMoves reports that some records wait still.
func (d *Drainer) settleWaitingMoves(rt drainRoute, sentWait map[string]bool) (wait bool) {
	spool := d.spool
	if d.ns == nil {
		return false
	}
	d.restoreNames(rt)
	if spool.moves.n.Load() == 0 {
		return false
	}
	var inos []uint64
	spool.eachMove(func(m metadata.WaitingMove) bool { inos = append(inos, m.File.Ino); return true })
	slices.Sort(inos)
	touched := func(ino uint64) []string {
		m, _ := spool.moveOf(ino)
		return moveNames(m)
	}
	if d.ns.store.CountWaitingAttrs() > 0 {
		var all []string
		for _, ino := range inos {
			all = append(all, touched(ino)...)
		}
		d.foldersReady(rt, all...)
	}
	var names []string // that wait, and why the last one does
	var why error
	defer func() { d.tellWaitingMoves(names, why) }()
	for _, ino := range inos {
		if ok, _ := rt.canDrain(); !ok || pin.IsOffline() || d.stopAsked() {
			return true
		}
		if slices.ContainsFunc(touched(ino), func(name string) bool { return len(d.unreadyAbove(name)) > 0 }) {
			wait = true // the change moves the date of its folder
			continue
		}
		done := d.ownChanges.begin(touched(ino)...)
		err := d.settleMove(rt, ino, sentWait, nil)
		done(err)
		if err == nil {
			continue
		}
		wait = true
		if m, ok := spool.moveOf(ino); ok {
			names, why = append(names, m.Shown), err
		}
		if d.moveFailed(ino, err) {
			d.giveUpMove(ino, err)
		}
	}
	return wait || spool.moves.n.Load() != 0 // one that moved aside goes on in the next round
}

var (
	errNoFreeName = errors.New("no free conflict name")
	// errFolderFirst: the folder of the new name is not on the server yet.
	errFolderFirst = errors.New("its folder is not on the server yet")
)

// newNameRefused reports that the server answered, and that the answer is no. A link
// that comes and goes gives other errors, and the change then waits for the link.
func newNameRefused(err error) bool {
	for _, no := range []error{errNoFreeName, errServerRefuses, syscall.EPERM, syscall.EACCES, syscall.EROFS, syscall.ENAMETOOLONG, syscall.EINVAL,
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

var (
	// moveGivesUpAfter is how long the server refuses a change before its record ends.
	// A project's lease can take some seconds to come back after the link.
	moveGivesUpAfter = time.Minute
	// moveStuckAfter is the same for any other error, with the link there all the
	// time: also for a server that is silent, and for a name that stays in use. The
	// programs that want the names wait for so long, and then get an answer.
	moveStuckAfter = 10 * time.Minute
)

// movesToldEvery is how often the log says what waits, and why.
const movesToldEvery = time.Minute

// moveFails is what the server said to one record since the link is there.
type moveFails struct {
	refusals int
	refused  time.Time // the first refusal
	since    time.Time // the first error of any kind
}

// tellWaitingMoves writes once a minute what waits, and why.
func (d *Drainer) tellWaitingMoves(names []string, why error) {
	now := time.Now()
	if len(names) == 0 {
		d.movesTold = time.Time{}
		return
	}
	if d.movesTold.IsZero() {
		d.movesTold = now.Add(10*time.Second - movesToldEvery) // most waits are over by then
	}
	if now.Sub(d.movesTold) < movesToldEvery {
		return
	}
	d.movesTold = now
	jmlog.Warn("names that were changed offline wait still; programs that want them, and uploads, wait too",
		"count", len(names), "paths", strings.Join(names[:min(3, len(names))], ", "), "reason", why.Error())
}

// moveFailed counts an error, and reports whether the record ends now. An error that
// only says that the server is away, or that a name is in use, is no refusal.
func (d *Drainer) moveFailed(ino uint64, err error) (last bool) {
	m, ok := d.spool.moveOf(ino)
	if !ok {
		return false
	}
	moves := &d.spool.moves
	moves.mu.Lock()
	defer moves.mu.Unlock()
	if moves.fails == nil {
		moves.fails = make(map[uint64]moveFails)
	}
	f, now := moves.fails[ino], time.Now()
	if f.since.IsZero() {
		f.since = now
	}
	if newNameRefused(err) && !errors.Is(err, errSentBusy) && !isInfraUnavailable(err) {
		if f.refusals++; f.refusals == 1 {
			f.refused = now
		}
	}
	moves.fails[ino] = f
	if m.Home != "" && m.To == m.Home {
		return false // it is on its way back, and there is no other place for it
	}
	return f.refusals >= sentTries && now.Sub(f.refused) >= moveGivesUpAfter || !f.since.IsZero() && now.Sub(f.since) >= moveStuckAfter
}

// moveStuck reports that not even giving up is possible.
func (s *SpoolStore) moveStuck(ino uint64) bool {
	s.moves.mu.RLock()
	defer s.moves.mu.RUnlock()
	f := s.moves.fails[ino]
	return !f.since.IsZero() && time.Since(f.since) >= moveStuckAfter
}

// forgetMoveFails starts the count again: without a link no answer counts.
func (s *SpoolStore) forgetMoveFails() {
	s.moves.mu.Lock()
	defer s.moves.mu.Unlock()
	s.moves.fails = nil
}

func (s *SpoolStore) moveOf(ino uint64) (metadata.WaitingMove, bool) {
	s.moves.mu.RLock()
	defer s.moves.mu.RUnlock()
	m, ok := s.moves.byIno[ino]
	return m, ok
}

// giveUpMove ends a record that the server refuses. The file keeps its name there,
// and this Mac shows it. One with a name in between goes back first.
func (d *Drainer) giveUpMove(ino uint64, cause error) {
	m, ok := d.spool.moveOf(ino)
	if !ok {
		return
	}
	jmlog.Warn("the server refuses a change of a name that was made offline; the file keeps its name there", "path", m.Shown, "new", m.To, "error", cause.Error())
	if err := d.keepName(ino); err != nil {
		return // the next round tries again
	}
	// A file that was moved over another one does not come, so that one stays. In a
	// circle the next file does not get this one's name either.
	names := serverNames(m)
	d.spool.eachMove(func(o metadata.WaitingMove) bool {
		if wasReplacedBy(o, m) || o.To != "" && o.Home != "" && slices.Contains(names, o.To) {
			_ = d.keepName(o.File.Ino)
		}
		return true
	})
}

// doesNotCome is for a file that does not get its new name after all. One that it was
// moved over stays then. The caller owns the names of m.
func (d *Drainer) doesNotCome(m metadata.WaitingMove) (err error) {
	d.spool.eachMove(func(o metadata.WaitingMove) bool {
		if !wasReplacedBy(o, m) {
			return true
		}
		jmlog.Warn("a file that was replaced offline stays on the server: the one that was moved over it does not come", "path", o.Shown)
		if err = d.spool.dropKept(&o); err != nil {
			return false
		}
		if goesBack(&o) {
			err = d.spool.putMoves([]metadata.WaitingMove{o})
		} else {
			err = d.endMove(o, 0)
		}
		return err == nil
	})
	if err != nil {
		return err
	}
	back, err := d.spool.keptComesBack(&m)
	if err != nil {
		return err
	}
	if err := d.endMove(m, 0); err != nil {
		return err
	}
	d.spool.keptListed(m, back)
	return nil
}

// wasReplacedBy reports that o goes away only because m was moved over it.
func wasReplacedBy(o, m metadata.WaitingMove) bool {
	return !o.IsDir && o.To == "" && m.To != "" && o.File.Ino != m.File.Ino && slices.Contains(serverNames(o), m.To)
}

// keepName ends the record of a file that stays where it is on the server. When it can
// have a name in between, the record goes on until the file is back.
func (d *Drainer) keepName(ino uint64) error {
	m, ok := d.spool.moveOf(ino)
	if !ok {
		return nil
	}
	op := d.ns.namespace.beginDrain(moveNames(m))
	if op == nil {
		return errSentBusy
	}
	defer op.finish(nil)
	if now, ok := d.spool.moveOf(ino); !ok || now.To != m.To {
		return errSentBusy
	}
	was := m
	back, err := d.spool.keptComesBack(&m)
	if err != nil {
		return err
	}
	if goesBack(&m) {
		err = d.spool.putMoves([]metadata.WaitingMove{m})
	} else {
		err = d.endMove(m, 0)
	}
	if err != nil {
		return err
	}
	d.spool.keptListed(was, back)
	if was.To == "" {
		was.To = m.Shown
	}
	d.showServer(m, was.To)
	return nil
}

// goesBack gives a file with a name in between its former name as the new one.
func goesBack(m *metadata.WaitingMove) bool {
	if m.Home == "" {
		return false
	}
	m.To, m.MovedNs = m.Home, 0
	return true
}

// moveNames are the names that a settle owns.
func moveNames(m metadata.WaitingMove) []string {
	names := slices.Clone(serverNames(m))
	if m.To != "" && !slices.Contains(names, m.To) {
		names = append(names, m.To)
	}
	return names
}

// endMove ends the record of m, and what it kept (keptComesBack takes that out first).
func (d *Drainer) endMove(m metadata.WaitingMove, ctimeNs int64) error {
	if err := d.spool.dropKept(&m); err != nil {
		return err
	}
	return d.spool.changeMoves(func() error { return d.spool.meta.WaitingMoveDone(m.File.Ino, ctimeNs) }, nil, m.File.Ino)
}

// showServer makes the list agree with the server at every name of m.
func (d *Drainer) showServer(m metadata.WaitingMove, also ...string) {
	d.listAgain(append(moveNames(m), also...)...)
}

func (d *Drainer) listAgain(names ...string) {
	folders := map[string]bool{}
	for _, name := range names {
		if err := d.ns.settleName(name); err != nil {
			jmlog.Info("the list of this Mac follows the server later", "path", name, "error", err.Error())
		}
		folders[path.Dir(name)] = true
	}
	if rc := d.ns.redisClient.Load(); rc != nil {
		for dir := range folders {
			rc.RereadFolder(dir)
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
	if m.IsDir {
		if m.To != "" {
			// Restoring a stepped-aside folder back to m.Home (goesBack): never
			// block restoration on child waiting moves.
			return d.settleFile(rt, ino, false)
		}
		// Wait for any begun uploads or child moves inside this folder before
		// checking emptiness and removing it on the server (SAVE-75).
		dirNames := serverNames(m)
		for p := range sentWait {
			for _, dir := range dirNames {
				if p == dir || strings.HasPrefix(p, dir+"/") {
					return errSentBusy
				}
			}
		}
		var childInos []uint64
		d.spool.eachMove(func(o metadata.WaitingMove) bool {
			if o.File.Ino == ino {
				return true
			}
			for _, dir := range dirNames {
				prefix := dir + "/"
				if strings.HasPrefix(o.To, prefix) || slices.ContainsFunc(serverNames(o), func(p string) bool { return strings.HasPrefix(p, prefix) }) {
					childInos = append(childInos, o.File.Ino)
					break
				}
			}
			return true
		})
		slices.Sort(childInos)
		for _, child := range childInos {
			if slices.Contains(before, child) || len(before) > 64 {
				return errSentBusy
			}
			if err := d.settleMove(rt, child, sentWait, append(before, ino)); err != nil {
				return err
			}
			if _, waits := d.spool.moveOf(child); waits {
				return errSentBusy
			}
		}
		if m, ok = d.spool.moveOf(ino); !ok {
			return nil
		}
		return d.settleFile(rt, ino, false)
	}
	if by, ok := d.spool.replacedBy(m); m.To == "" && ok && !slices.Contains(before, by.File.Ino) {
		// It goes away only for the other one, and after that one has its name.
		if err := d.settleMove(rt, by.File.Ino, sentWait, append(before, ino)); err != nil {
			return err
		} else if _, waits := d.spool.moveOf(by.File.Ino); waits {
			return errSentBusy
		}
	}
	if m.To != "" && sentWait[m.To] {
		return errSentBusy
	}
	for n := 0; m.To != ""; n++ {
		// The new name can have another file, which leaves it first.
		other, waits := d.spool.firstAt(m.To, ino)
		if !waits {
			break
		}
		first := other.File.Ino
		switch {
		case n > 8:
			return errSentBusy
		case other.To == "" && !other.IsDir:
			// It has its name in between until this one is there. When this one does not
			// come, it goes back (doesNotCome).
			if err := d.settleFile(rt, first, true); err != nil {
				return err
			}
		case slices.Contains(before, first) || len(before) > 64:
			// Two files that swap their names, or a longer circle.
			return d.settleFile(rt, ino, true)
		default:
			if err := d.settleMove(rt, first, sentWait, append(before, ino)); err != nil {
				return err
			}
		}
		if m, ok = d.spool.moveOf(ino); !ok {
			return nil // settled on the way round
		}
	}
	return d.settleFile(rt, ino, false)
}

// settleFile does for one file what its record says. leave: the file only leaves its
// name, because another one waits for that.
func (d *Drainer) settleFile(rt drainRoute, ino uint64, leave bool) error {
	for range 8 {
		if pin.IsOffline() {
			return errServerSilent // a call would hang, and the user's programs want the names
		}
		again, err := d.settleStep(rt, ino, leave)
		if err != nil || !again {
			return err
		}
	}
	return errSentBusy // a teammate changes it all the time
}

// settleStep decides once. again: a teammate did something meanwhile, or the file has
// another name now, and that decides again.
func (d *Drainer) settleStep(rt drainRoute, ino uint64, leave bool) (again bool, _ error) {
	m, ok := d.spool.moveOf(ino)
	if !ok {
		return false, nil
	}
	op := d.ns.namespace.beginDrain(moveNames(m))
	if op == nil {
		return false, errSentBusy
	}
	defer op.finish(nil)
	op.checkpoint("settle", m.Shown)
	if now, ok := d.spool.moveOf(ino); !ok || now.To != m.To || !slices.Equal(now.Places, m.Places) {
		return false, errSentBusy // the user went on
	}
	f, err := d.findMoved(rt, m)
	if err != nil {
		return false, err
	}
	if k := d.ns.sharedByNumber(m.File.Ino); k != nil && f.at == "" && f.other == "" && m.To == "" && sillyName(m.Places[0]) { // hidden_names.go
		st, err := settleLook(d, rt, path.Join(path.Dir(m.Places[0]), path.Base(k.name)))
		switch {
		case err == nil && uint64(st.Ino) == k.file: //nolint:unconvert // int types differ on Darwin
			d.ns.hiddenNameWent(k, &st)
		case err == nil || errors.Is(err, os.ErrNotExist):
			d.ns.dropHidden(k)
		default:
			return false, err
		}
	}
	switch {
	case f.other != "":
		return true, d.returnOther(rt, m, f.other)
	case f.at != "" && m.IsDir && m.To != "":
		return d.settleRestoreDir(rt, f)
	case f.at != "" && m.IsDir:
		return d.settleDeleteDir(rt, f)
	case f.at != "" && m.To != "":
		d.lookBeforeOwnChange(m.File.Ino, &f.st)
		return d.settleRenamed(rt, f, leave)
	case f.at != "":
		return d.settleDelete(rt, f, leave)
	case m.To == "" && m.MovedNs != 0 && !slices.Contains(serverNames(m), m.Shown):
		if again, done, err := d.keepMovedAlong(rt, m); again || done || err != nil {
			return again, err
		}
	}
	jmlog.Warn("a file that was moved or deleted offline is not on the server under its name any more; the server's names stay",
		"path", m.Shown, "new", m.To)
	if err := d.doesNotCome(m); err != nil {
		return false, err
	}
	d.showServer(m)
	return false, nil
}

// foundMove is the file of a record as the server has it.
type foundMove struct {
	metadata.WaitingMove
	at    string // its name now, "" when it is at none of its names
	st    unix.Stat_t
	known bool // it is as this Mac knew it
	// other is a name in between with another file: a teammate's, which came to the
	// former name just before the rename.
	other string
}

// name is the name that the others know: the former one of a file aside.
func (f *foundMove) name() string {
	if isAside(f.at) {
		return f.Home
	}
	return f.at
}

// findMoved looks for the file by its number, at each name that it can have.
func (d *Drainer) findMoved(rt drainRoute, m metadata.WaitingMove) (f foundMove, _ error) {
	f.WaitingMove = m
	names := slices.Clone(m.Places)
	if m.To != "" && !slices.Contains(names, m.To) {
		names = append(names, m.To)
	}
	wantType := uint32(unix.S_IFREG)
	if m.IsDir {
		wantType = unix.S_IFDIR
	}
	for _, name := range names {
		st, err := settleLook(d, rt, name)
		switch {
		case errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR):
		case err != nil:
			return f, err
		case uint64(st.Ino) == m.File.Ino && uint32(st.Mode&unix.S_IFMT) == wantType: //nolint:unconvert // int types differ on Darwin
			if m.IsDir {
				f.at, f.st, f.known = name, st, true
				return f, nil
			}
			f.at, f.st, f.known = name, st, isAsKnown(m, name, &st)
			// Not by its former name: that can have a newer version meanwhile.
			if m.To == "" && d.spool.conflicts.unreadAt(m.File.Ino, m.Places) {
				f.known = false
			}
			return f, nil
		case isAside(name):
			f.other = name
		}
	}
	return f, nil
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

// ownRenameTakes is longer than a rename takes. It counts as the end of the call after a
// stop in the middle of one, and after one that ran out of time and can still happen.
const ownRenameTakes = 5 * time.Second

// renameFound gives the file at f.at the name to, if that is free, and looks at what
// has the name then. same: it is the file that f says, and f.known says whether it is
// still as this Mac knew it. The record is written before and after.
func (d *Drainer) renameFound(rt drainRoute, f *foundMove, to string) (same bool, _ error) {
	m := &f.WaitingMove
	from, ours := f.at, uint64(f.st.Ino) == m.File.Ino //nolint:unconvert // int types differ on Darwin
	if !slices.Contains(m.Places, to) {
		m.Places = append(slices.Clone(m.Places), to)
	}
	if until, ok := d.ns.ownTimeUpper(time.Now().Add(ownRenameTakes)); ok {
		m.EndedNs = max(until.UnixNano(), 1)
	} else {
		m.EndedNs = 1
	}
	if err := d.spool.putMoves([]metadata.WaitingMove{*m}); err != nil {
		return false, err
	}
	d.noteOwn(from)
	err := settleRename(d, rt, from, to, wire.RenameFlagNoReplace)
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, enginehost.ErrCallEnded) {
		if now, ok := d.ns.ownTimeUpper(time.Now()); ok {
			m.EndedNs = max(now.UnixNano(), 1)
		} else {
			m.EndedNs = 1
		}
	}
	if err != nil {
		return false, errors.Join(err, d.spool.putMoves([]metadata.WaitingMove{*m}))
	}
	now, err := settleLook(d, rt, to)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil // the folder has another name now, or somebody was faster
	} else if err != nil {
		return false, err
	}
	wantType := uint32(unix.S_IFREG)
	if m.IsDir {
		wantType = unix.S_IFDIR
	}
	if now.Ino != f.st.Ino || uint32(now.Mode&unix.S_IFMT) != wantType { //nolint:unconvert // int types differ on Darwin
		return false, nil
	}
	if !m.IsDir {
		f.known = f.known && now.Size == f.st.Size && now.Mtim.Nano() == f.st.Mtim.Nano() && m.EndedNs > 1 && now.Ctim.Nano() <= m.EndedNs
	}
	f.at, f.st = to, now
	if !ours {
		return true, nil
	}
	f.keepAt()
	return true, d.spool.putMoves([]metadata.WaitingMove{*m})
}

// keepAt lets the record say what was found: the file is here, and nowhere else.
func (f *foundMove) keepAt() {
	if f.known {
		f.File.MtimeNs, f.File.CtimeNs, f.File.Len = f.st.Mtim.Nano(), f.st.Ctim.Nano(), f.st.Size
	}
	f.Places = []string{f.at}
}

// stepAside gives the file its name in between. Its former name is free then. gone: the
// file goes away.
func (d *Drainer) stepAside(rt drainRoute, f *foundMove, gone bool) (same bool, _ error) {
	if isAside(f.at) {
		if len(f.Places) > 1 { // the answer to that rename was lost
			f.keepAt()
			return true, d.spool.putMoves([]metadata.WaitingMove{f.WaitingMove})
		}
		return true, nil
	}
	f.Home = f.at
	same, err := d.renameFound(rt, f, d.asideName(f.at, f.File.Ino, gone))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil // it left the name after the look
	}
	return same, err
}

// returnOther brings a teammate's file back to the name that it had.
func (d *Drainer) returnOther(rt drainRoute, m metadata.WaitingMove, aside string) error {
	at, err := d.renameOrBeside(rt, aside, m.Home, "teammate")
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	jmlog.Info("a teammate saved a file just when the server renamed the one before; the new one has its name again", "path", at)
	m.Places = slices.DeleteFunc(slices.Clone(m.Places), func(p string) bool { return p == aside })
	if len(m.Places) == 0 {
		m.Places = []string{m.Home}
	}
	return d.spool.putMoves([]metadata.WaitingMove{m})
}

// goHome brings the file of f from its name in between back to its former one. When a
// teammate has a file there now, it gets a conflict name. A teammate has changed it.
func (d *Drainer) goHome(rt drainRoute, f *foundMove) (at string, _ error) {
	if !isAside(f.at) {
		return f.at, nil
	}
	same, err := d.renameFound(rt, f, f.Home)
	switch {
	case errors.Is(err, os.ErrExist):
		return d.renameBeside(rt, f.at, f.Home, "teammate")
	case err == nil && !same:
		err = errSentBusy
	}
	return f.at, err
}

func (d *Drainer) settleDelete(rt drainRoute, f foundMove, leave bool) (again bool, _ error) {
	save, setAside := d.saveAt(f.name())
	if save != nil {
		if save.DrainState == metadata.DrainDraining {
			return false, errSentBusy // it sees the record and goes back
		}
		base, _, err := d.spool.Meta().DrainBase(save.ID)
		if err != nil {
			return false, err
		}
		if o, ok := d.spool.moveOf(base.Ino); ok && o.To == f.name() && base.Ino != f.File.Ino {
			save = nil // it is over a file that gets this name next
		}
	}
	if (save != nil || setAside) && isAside(f.at) {
		// The save takes its place in one step, from its own name.
		if _, err := d.renameFound(rt, &f, f.Home); !errors.Is(err, os.ErrExist) {
			return err == nil, err
		}
		save, setAside = nil, false // it is over the file that has the name now
	}
	switch {
	case save != nil && f.known:
		if err := d.spool.dropKept(&f.WaitingMove); err != nil {
			return false, err
		}
		now := metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: f.File.Ino, MtimeNs: f.st.Mtim.Nano(), CtimeNs: f.st.Ctim.Nano(), Len: f.st.Size}
		return false, d.spool.changeMoves(func() error {
			replaced, err := d.spool.meta.WaitingMoveReplaced(f.at, now)
			if err == nil && !replaced { // its base is of another kind: its own upload decides
				err = d.spool.meta.WaitingMoveDone(f.File.Ino, 0)
			}
			return err
		}, nil, f.File.Ino)
	case save != nil || setAside:
		// The save becomes a conflict copy beside the file. One that was set aside is
		// on this Mac only, and without the file the server would have no version.
		jmlog.Warn("a file that was moved away and deleted offline stays on the server", "path", f.at, "changed_there", !f.known, "save_set_aside", setAside)
		return false, d.endMove(f.WaitingMove, 0)
	case f.known:
		if b, _ := readInBetween(f.at); isAside(f.at) && !b.gone {
			// It was to get another name, and was deleted then. The version history needs
			// the rename from its own name.
			if _, err := d.renameFound(rt, &f, f.Home); err == nil {
				return true, nil
			} else if !errors.Is(err, os.ErrExist) {
				return false, err
			}
		}
		// The file can have its own name there too, for a save that waits over it
		// (hidden_names.go): the change time that these steps give it is this Mac's own.
		k := d.ns.sharedByNumber(f.File.Ino)
		if k != nil && !expectOf(k.base).matches(&f.st) {
			k = nil
		}
		var wasOwn int64
		var preStamped bool
		if k != nil {
			wasOwn = ownNames.of(k.file)
			if until, ok := d.ns.ownTimeUpper(time.Now().Add(ownRenameTakes)); ok {
				ownNames.set(k.file, until)
				preStamped = true
			}
		}
		if same, err := d.stepAside(rt, &f, true); err != nil || !same || !f.known {
			return err == nil, err
		}
		if leave {
			return false, nil
		}
		if err := settleUnlink(d, rt, f.at); err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		if k != nil {
			if !d.ns.ownNameChanged(k.file) && preStamped {
				if wasOwn == 0 {
					ownNames.set(k.file, time.Time{})
				} else {
					ownNames.set(k.file, time.Unix(0, wasOwn))
				}
			}
			d.ns.dropHidden(k)
		}
		if err := d.endMove(f.WaitingMove, 0); err != nil {
			return false, err
		}
		d.ns.publishEvent(metadata.MetadataEvent{Op: "delete", Path: f.Home, Inode: f.File.Ino})
		jmlog.Info("offline change: deleted on the server too", "path", f.Home, "was", f.Shown)
		return false, nil
	}
	// The hidden name of an open file whose server file kept the name that this Mac
	// showed (hidden_names.go): that name has every byte of the change. The save there
	// becomes a conflict copy beside it; the hidden name goes.
	if sillyName(f.at) && f.Shown != f.at {
		if st, err := settleLook(d, rt, f.Shown); err == nil && st.Ino == f.st.Ino && st.Mode&unix.S_IFMT == unix.S_IFREG {
			if err := settleUnlink(d, rt, f.at); err != nil && !errors.Is(err, os.ErrNotExist) {
				return false, err
			}
			if k := d.ns.sharedByNumber(f.File.Ino); k != nil {
				d.ns.dropHidden(k)
			}
			jmlog.Info("offline change: a hidden name goes; the file keeps its own name with a teammate's change", "path", f.Shown, "hidden_name", path.Base(f.at))
			return false, d.endMove(f.WaitingMove, 0)
		}
	}
	// A teammate changed the file, and nobody here has seen that. It stays, under a
	// name that says what it is when the program had given it one of its own and took
	// the change along. A change after that was made under the new name, which stays.
	kept, after := f.name(), f.MovedNs != 0 && f.st.Ctim.Nano() > f.MovedNs
	var err error
	if kept != f.Shown && (!after || hiddenName(kept)) {
		var same bool
		if kept, same, err = d.keepTheirs(rt, f); err == nil && !same {
			return true, nil
		}
	} else {
		kept, err = d.goHome(rt, &f)
	}
	if err != nil {
		return false, err
	}
	jmlog.Warn("a file that was deleted offline has a teammate's newer version on the server; it stays", "path", kept, "was", f.Shown)
	if err := d.endMove(f.WaitingMove, 0); err != nil {
		return false, err
	}
	d.showServer(f.WaitingMove, kept)
	return false, nil
}

// keepMovedAlong is for a file that is not there. While the link was there, the program
// moved away what the server had at Shown. That can have been a teammate's new file,
// which nobody here has seen: it becomes a conflict copy of Shown. A file that a
// teammate put there later keeps its name.
func (d *Drainer) keepMovedAlong(rt drainRoute, m metadata.WaitingMove) (again, done bool, _ error) {
	at := m.Places[0]
	st, err := settleLook(d, rt, at)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		return false, false, nil
	} else if err != nil {
		return false, false, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Ctim.Nano() > m.MovedNs && !hiddenName(at) {
		return false, false, nil
	}
	beside, same, err := d.keepTheirs(rt, foundMove{WaitingMove: m, at: at, st: st})
	if err != nil || !same {
		return err == nil, false, err
	}
	jmlog.Warn("a program moved a teammate's version away that nobody here has read; it is a conflict copy now", "path", m.Shown, "conflict_copy", path.Base(beside))
	if err := d.endMove(m, 0); err != nil {
		return false, false, err
	}
	d.showServer(m, beside)
	return false, true, nil
}

// keepTheirs gives a teammate's version, which a program of this Mac moved to f.at, the
// name of a conflict copy of f.Shown.
func (d *Drainer) keepTheirs(rt drainRoute, f foundMove) (beside string, same bool, err error) {
	if uint64(f.st.Ino) == f.File.Ino { //nolint:unconvert // int types differ on Darwin
		f.MovedNs = 0 // decided, also after a stop
	}
	if same, err = d.stepAside(rt, &f, false); err != nil || !same {
		return "", same, err
	}
	if beside, err = d.renameBeside(rt, f.at, f.Shown, "teammate"); err == nil {
		d.spool.conflicts.over(f.name(), false)
	}
	return beside, true, err
}

// renameOrBeside renames at to name, or to a conflict name of it when that is taken.
func (d *Drainer) renameOrBeside(rt drainRoute, at, name, whose string) (string, error) {
	d.noteOwn(at)
	err := settleRename(d, rt, at, name, wire.RenameFlagNoReplace)
	if errors.Is(err, os.ErrExist) {
		return d.renameBeside(rt, at, name, whose)
	}
	return name, err
}

// renameBeside gives the server's file at a conflict name of name. The list of conflicts
// shows it.
func (d *Drainer) renameBeside(rt drainRoute, at, name, whose string) (string, error) {
	for n := 1; n <= besideNames; n++ {
		beside := conflictName(name, whose, n)
		if d.spool.waitsForUpload(beside) {
			continue
		}
		d.noteOwn(at)
		err := settleRename(d, rt, at, beside, wire.RenameFlagNoReplace)
		if err == nil {
			d.spool.noteKeptVersion(name, beside, 0)
			return beside, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return "", err
		}
	}
	return "", fmt.Errorf("%q: %w", name, errNoFreeName)
}

func (d *Drainer) settleRenamed(rt drainRoute, f foundMove, leave bool) (again bool, _ error) {
	moved := f.at != f.To
	if moved {
		if save, _ := d.saveAt(f.name()); save != nil && !f.known && f.To != f.Home {
			// A program put its new version in the place of the one it moved away, and
			// a teammate changed that one meanwhile. The save becomes a conflict copy
			// beside it, as after a save by rename. The old version is gone, as it is
			// after any save of a teammate.
			at, err := d.goHome(rt, &f)
			if err != nil {
				return false, err
			}
			jmlog.Warn("a teammate changed a file that a program moved away offline; it stays, and the save goes beside it", "path", at, "moved_to", f.To)
			if err := d.doesNotCome(f.WaitingMove); err != nil {
				return false, err
			}
			d.showServer(f.WaitingMove, at)
			return false, nil
		}
		leave = leave || !isAside(f.at) && hasAncestorIn(map[string]bool{f.at: true}, f.To) // a folder takes this file's name first
		if !leave {
			if d.spool.pendingAncestor(f.To) {
				return false, errFolderFirst
			}
			if !d.hasParent(rt, f.To) {
				if err := d.nsMkdirAll(rt, dirRelFromNFSPath(f.To), 0o755); err != nil {
					return false, err
				}
			}
		}
		knew := f.known
		if same, err := d.stepAside(rt, &f, false); err != nil || !same || knew && !f.known {
			return err == nil, err
		}
		if leave {
			return false, nil
		}
		same, err := d.renameFound(rt, &f, f.To)
		if errors.Is(err, os.ErrExist) {
			beside, err := d.putBeside(rt, f.at, f.To, &f.st)
			if err != nil {
				return false, err
			}
			jmlog.Warn("the new name of a file that was moved offline has another file on the server; the moved file gets a conflict name", "path", f.To, "conflict_copy", path.Base(beside))
			if err := d.endMove(f.WaitingMove, 0); err != nil {
				return false, err
			}
			d.showServer(f.WaitingMove, beside)
			return false, nil
		} else if err != nil {
			return false, err
		} else if !same {
			return true, nil // a teammate has replaced it there already
		}
	}
	ctime := int64(0)
	if f.known { // else a save that waits over it compares, and finds the teammate's change
		ctime = f.st.Ctim.Nano()
	}
	old := f.Home
	if old == "" {
		old = f.Shown // the call that ended without an answer did it
	}
	if old != f.To {
		d.spool.conflicts.renamed(old, f.To, true)
	}
	if err := d.endMove(f.WaitingMove, ctime); err != nil {
		return false, err
	}
	if moved && !f.known && f.To != f.Home {
		d.ns.noteTheirsMoved(old, f.To, f.File.Ino) // the program can delete it next (moved_away.go)
	}
	d.ns.store.NameArrived(f.File.Ino, f.To) // a listing from before the rename can have marked it
	if !f.known || f.To == f.Home {
		d.showServer(f.WaitingMove)
	} else if row := d.ns.store.LookupByPath(f.To); row != nil && !d.spool.waitsForUpload(f.To) {
		_ = d.ns.keepRow(row) // a listing that was read before this must not take its place
	}
	if f.To == f.Home || f.To == old {
		jmlog.Info("offline change: the file has its former name on the server again", "path", f.To)
		return false, nil
	}
	d.ns.publishEvent(metadata.MetadataEvent{Op: "rename", Path: f.To, OldPath: old, Size: f.st.Size,
		Mtime: f.st.Mtim.Nano() / 1e9, MtimeNsec: uint32(f.st.Mtim.Nano() % 1e9), Inode: f.File.Ino})
	jmlog.Info("offline change: renamed on the server too", "old", old, "new", f.To)
	return false, nil
}

func (d *Drainer) noteOwn(name string) { d.ns.store.NoteOwnWrite(name) }

// settleRestoreDir brings a stepped-aside folder back to its former name (m.Home)
// after giveUpMove or checkMoves decided not to delete it (SAVE-75).
func (d *Drainer) settleRestoreDir(rt drainRoute, f foundMove) (again bool, _ error) {
	kept, err := d.goHome(rt, &f)
	if err != nil {
		return false, err
	}
	if err := d.endMove(f.WaitingMove, 0); err != nil {
		return false, err
	}
	d.showServer(f.WaitingMove, kept)
	if rc := d.ns.redisClient.Load(); rc != nil {
		rc.RereadFolder(kept)
	}
	jmlog.Info("offline change: folder restored to its former name on the server", "path", kept)
	return false, nil
}

// settleDeleteDir removes an empty folder that this Mac itself created and
// removed offline (SAVE-75). It checks that the exact folder inode is still
// empty on the server, steps it aside to close any name-swap TOCTOU window,
// and calls rmdir. If a teammate added anything to the folder, it is restored
// to its original name and kept.
func (d *Drainer) settleDeleteDir(rt drainRoute, f foundMove) (again bool, _ error) {
	restore := func() (bool, error) {
		kept, err := d.goHome(rt, &f)
		if err != nil {
			return false, err
		}
		jmlog.Warn("an empty folder that was removed offline is not empty on the server; it stays", "path", kept)
		if err := d.endMove(f.WaitingMove, 0); err != nil {
			return false, err
		}
		d.showServer(f.WaitingMove, kept)
		if rc := d.ns.redisClient.Load(); rc != nil {
			rc.RereadFolder(kept)
		}
		return false, nil
	}
	ents, err := settleReadDir(d, rt, f.at)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if err := d.endMove(f.WaitingMove, 0); err != nil {
			return false, err
		}
		d.showServer(f.WaitingMove)
		return false, nil
	case errors.Is(err, syscall.ENOTDIR):
		return true, nil
	case err != nil:
		return false, err
	case len(ents) > 0:
		return restore()
	}
	if same, err := d.stepAside(rt, &f, true); err != nil || !same {
		return err == nil, err
	}
	err = settleRmdir(d, rt, f.at)
	if errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, syscall.EEXIST) {
		return restore()
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if err := d.endMove(f.WaitingMove, 0); err != nil {
		return false, err
	}
	d.ns.publishEvent(metadata.MetadataEvent{Op: "delete", Path: f.Home, Inode: f.File.Ino, IsDir: true})
	jmlog.Info("offline change: empty folder deleted on the server too", "path", f.Home)
	return false, nil
}

// The calls to the server of a settle. Tests act between them.
var (
	settleLook    = (*Drainer).lookNow
	settleRename  = (*Drainer).nsRename
	settleUnlink  = (*Drainer).nsUnlink
	settleRmdir   = (*Drainer).nsRmdir
	settleReadDir = (*Drainer).nsReadDir
)
