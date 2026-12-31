package nfs

import (
	"errors"
	"maps"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A FILE OF THE SERVER GETS ANOTHER NAME WITHOUT THE SERVER.
//
// Many programs save in this order, and TextEdit, Preview and Blender are three:
//
//	write NAME.tmp
//	rename NAME to NAME.old        a file that is on the server
//	rename NAME.tmp to NAME        the name is free now
//	delete NAME.old                or keep it as the backup
//
// Without a link the rename of NAME is done in the list of this Mac and written down
// (metadata.WaitingMove). So is the delete of a file that was moved this way. When
// the link is back the uploader brings the server in order before it uploads
// anything at these names (waiting_moves_settle.go). Moved away, replaced and deleted
// is one save over the old file for the server.
//
// The record is written before the list changes. Until the server is in order, news
// about these names stays out of the list (waitsForServer), and online every change of
// them is told to try later.
//
// A file only: a folder of the server keeps its name until the link is back, and
// `rm` of a file that no program has moved is refused, as before (offline_names.go).

// waitingMoves are the records in memory. Each lookup is one atomic load while there
// is none.
type waitingMoves struct {
	// changing comes before mu, and is held while the database is written. mu never is:
	// the metadata store looks here inside a transaction of its own, so each of them
	// waited for the other until SQLite gave up after 30 s or more.
	changing sync.Mutex

	mu     sync.RWMutex
	n      atomic.Int32 // len(byIno), or -1 before the first load
	byIno  map[uint64]metadata.WaitingMove
	byTo   map[string]uint64   // by the name on this Mac
	byAt   map[string][]uint64 // by each name that the file can have on the server
	loaded bool
	fails  map[uint64]moveFails // since the link is there (waiting_moves_settle.go)
	// Files that this Mac renamed online a moment ago: new name -> what it was.
	recent map[string]recentMove
	// Server inodes of folders that this Mac itself created (SAVE-75).
	ownDirs map[uint64]struct{}
}

type recentMove struct {
	was string
	at  time.Time
}

// recentMoveFor is how long a program takes from the first step of such a save to
// the last. A file that a person moves and deletes later is deleted by a person.
const recentMoveFor = time.Minute

func (s *SpoolStore) loadMovesLocked() error {
	if s.moves.loaded {
		s.moves.n.Store(int32(len(s.moves.byIno)))
		return nil
	}
	list, err := s.meta.WaitingMoves()
	if err != nil {
		return err
	}
	m := &s.moves
	m.byIno, m.byTo, m.byAt = make(map[uint64]metadata.WaitingMove, len(list)), make(map[string]uint64), make(map[string][]uint64)
	for _, w := range list {
		m.setLocked(w)
	}
	m.loaded = true
	m.n.Store(int32(len(list)))
	return nil
}

func (m *waitingMoves) setLocked(w metadata.WaitingMove) {
	m.dropLocked(w.File.Ino)
	m.byIno[w.File.Ino] = w
	if w.To != "" {
		m.byTo[w.To] = w.File.Ino
	}
	for _, p := range serverNames(w) {
		m.byAt[p] = append(m.byAt[p], w.File.Ino)
	}
}

// serverNames are the names that the file has, can have or goes back to on the server.
func serverNames(w metadata.WaitingMove) []string {
	if w.Home == "" || slices.Contains(w.Places, w.Home) {
		return w.Places
	}
	return append(slices.Clone(w.Places), w.Home)
}

func (m *waitingMoves) dropLocked(ino uint64) {
	w, ok := m.byIno[ino]
	if !ok {
		return
	}
	delete(m.byIno, ino)
	if m.byTo[w.To] == ino {
		delete(m.byTo, w.To)
	}
	for _, p := range serverNames(w) {
		if left := slices.DeleteFunc(m.byAt[p], func(i uint64) bool { return i == ino }); len(left) > 0 {
			m.byAt[p] = left
		} else {
			delete(m.byAt, p)
		}
	}
}

// look runs do on the records. It is not called while there is none, which costs one
// atomic load.
func (s *SpoolStore) look(do func(m *waitingMoves)) {
	if s == nil || s.moves.n.Load() == 0 {
		return
	}
	m := &s.moves
	if m.n.Load() < 0 {
		m.mu.Lock()
		err := s.loadMovesLocked()
		m.mu.Unlock()
		if err != nil {
			jmlog.Warn("cannot read which files wait for their name on the server", "error", err.Error())
			return
		}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	do(m)
}

// movesWaiting is the number of files whose name the server still has to change.
func (s *SpoolStore) movesWaiting() (n int) {
	s.look(func(m *waitingMoves) { n = len(m.byIno) })
	return n
}

// eachMove calls do for a copy of the records until it returns false.
func (s *SpoolStore) eachMove(do func(m metadata.WaitingMove) bool) {
	var list []metadata.WaitingMove
	s.look(func(m *waitingMoves) { list = slices.Collect(maps.Values(m.byIno)) })
	for _, m := range list {
		if !do(m) {
			return
		}
	}
}

// movedTo returns the file of the server that has name on this Mac only.
func (s *SpoolStore) movedTo(name string) (found metadata.WaitingMove, ok bool) {
	s.look(func(m *waitingMoves) {
		if ino, is := m.byTo[name]; is {
			found, ok = m.byIno[ino]
		}
	})
	return found, ok
}

// onlyMoved reports that name shows the server's file ino itself, and not a save that
// waits in its place.
func (s *SpoolStore) onlyMoved(name string, ino uint64) bool {
	m, ok := s.movedTo(name)
	return ok && m.File.Ino == ino && !s.HasPending(name) && !s.ReadFault(name)
}

// movedFrom reports that the server can have a file at name that this Mac shows
// under another name, or not at all.
func (s *SpoolStore) movedFrom(name string) (yes bool) {
	s.look(func(m *waitingMoves) {
		yes = slices.ContainsFunc(m.byAt[name], func(ino uint64) bool { return m.byIno[ino].To != name })
	})
	return yes
}

// firstAt returns another file than ino that has name on the server, when that one
// waits for a new name or its delete.
func (s *SpoolStore) firstAt(name string, ino uint64) (found metadata.WaitingMove, ok bool) {
	s.look(func(m *waitingMoves) {
		for _, i := range m.byAt[name] {
			if i != ino && slices.Contains(m.byIno[i].Places, name) {
				found, ok = m.byIno[i], true
			}
		}
	})
	return found, ok
}

// replacedBy returns the file that this Mac moved over m, when it waits for the name
// that m has, or had, on the server.
func (s *SpoolStore) replacedBy(m metadata.WaitingMove) (by metadata.WaitingMove, ok bool) {
	for _, name := range serverNames(m) {
		if by, ok = s.movedTo(name); ok && by.File.Ino != m.File.Ino {
			return by, true
		}
	}
	return by, false
}

// waitsForServer reports that the server has to change something at name first, or at
// a folder above it, which can have the name of a file that was moved away.
func (s *SpoolStore) waitsForServer(name string) (yes bool) {
	s.look(func(m *waitingMoves) {
		if _, yes = m.byTo[name]; yes {
			return
		}
		for p := name; p != "." && p != "/" && p != "" && !yes; p = path.Dir(p) {
			yes = len(m.byAt[p]) > 0
		}
	})
	return yes
}

// dirWaitBlocks reports whether materializing a pending folder at name must wait
// for a waiting move or offline folder delete to settle first. Regular files
// moved into a new folder of their former name (e.g. "d" -> "d/x") step aside
// intentionally so materializeDir("d") can run first, so non-dir moves block
// only while name is still in Places; dir deletes (IsDir) also block across
// step-aside (Home) so restore() never collides with a freshly created folder.
func (s *SpoolStore) dirWaitBlocks(name string) (busy bool) {
	s.look(func(m *waitingMoves) {
		for p := name; p != "." && p != "/" && p != "" && !busy; p = path.Dir(p) {
			for _, ino := range m.byAt[p] {
				w, ok := m.byIno[ino]
				if !ok {
					continue
				}
				if w.IsDir || slices.Contains(w.Places, p) {
					busy = true
					return
				}
			}
		}
	})
	return busy
}

// putMoves writes the records, in the database first.
func (s *SpoolStore) putMoves(put []metadata.WaitingMove, drop ...uint64) error {
	return s.changeMoves(func() error { return s.meta.PutWaitingMoves(put, drop...) }, put, drop...)
}

// putMovesFor is putMoves for a change that can still be refused here. The program
// then hears of a failure, and undo puts the records back: the server must not follow.
func (s *SpoolStore) putMovesFor(put []metadata.WaitingMove, drop ...uint64) (undo func() error, _ error) {
	var was []metadata.WaitingMove
	var added []uint64
	before := func(ino uint64) {
		if m, ok := s.moveOf(ino); ok {
			was = append(was, m)
		} else {
			added = append(added, ino)
		}
	}
	for _, m := range put {
		before(m.File.Ino)
	}
	for _, ino := range drop {
		before(ino)
	}
	return func() error { return s.putMoves(was, added...) }, s.putMoves(put, drop...)
}

func (s *SpoolStore) changeMoves(inDatabase func() error, put []metadata.WaitingMove, drop ...uint64) error {
	s.moves.changing.Lock()
	defer s.moves.changing.Unlock()
	s.moves.mu.Lock()
	err := s.loadMovesLocked()
	s.moves.mu.Unlock()
	if err != nil {
		return err
	}
	if err := inDatabase(); err != nil {
		return err
	}
	s.moves.mu.Lock()
	defer s.moves.mu.Unlock()
	for _, ino := range drop {
		s.moves.dropLocked(ino)
		delete(s.moves.fails, ino)
	}
	for _, m := range put {
		s.moves.setLocked(m)
	}
	s.moves.n.Store(int32(len(s.moves.byIno)))
	return nil
}

// checkMoves lets, at the start, the records agree with the list of this Mac: the app
// stopped between the record and the list, so the program got no answer, or an older
// app has used the files meanwhile. The file gets the name that the list has for it.
// When that is the server's, or the list has no name, the record is dropped.
func (h *JuiceMountHandler) checkMoves(spool *SpoolStore) {
	spool.moves.n.Store(-1)
	var drop []uint64
	var put, back []metadata.WaitingMove
	spool.eachMove(func(m metadata.WaitingMove) bool {
		if row, err := spool.Meta().LookupByPath(m.To); m.To != "" && err == nil && row != nil {
			if base, _, err := spool.Meta().DrainBase(row.ID); err == nil && base.Kind == metadata.SpoolBaseReplace && base.Ino == m.File.Ino {
				return true // the save over this file has its new name; the start ends the rename in the list
			}
		}
		listed := ""
		if row := h.store.LookupByInode(m.File.Ino); row != nil && h.fileOf(row.Inode) == m.File.Ino && !spool.waitsForUpload(row.Path) {
			listed = row.Path
		}
		stale := m.To != "" && h.store.LookupByPath(m.To) == nil
		if listed == m.To || listed == "" && !stale {
			return true
		}
		if len(m.Kept) > 0 && listed != "" && m.To != "" && !spool.waitsForUpload(m.To) {
			// The save at the new name has ended already, so the rename goes on.
			err := h.renameInList(listed, m.To)
			if err == nil {
				return true
			}
			jmlog.Warn("a rename from before the crash cannot go on in the list", "old", listed, "new", m.To, "error", err.Error())
		}
		if listed == "" || slices.Contains(serverNames(m), listed) { // it does not get its new name
			back = append(back, m)
			m.Kept = nil
		}
		switch {
		case !m.IsDir && listed != "" && !slices.Contains(serverNames(m), listed):
			m.To = listed
			put = append(put, m)
		case goesBack(&m):
			put = append(put, m)
		default:
			drop = append(drop, m.File.Ino)
		}
		jmlog.Warn("a change of a name that was made offline is dropped: the list of this Mac does not have it", "path", m.Shown, "new", m.To)
		return true
	})
	if len(drop)+len(put) > 0 {
		if err := spool.putMoves(put, drop...); err != nil {
			jmlog.Warn("cannot correct the record of a changed name", "error", err.Error())
			return
		}
	}
	for _, m := range back {
		spool.keptListed(m, m.Kept)
	}
}

// renameInList ends in the list of this Mac a rename that the crash has cut in two.
func (h *JuiceMountHandler) renameInList(from, to string) error {
	source, dest, err := h.store.CaptureRename(from, to)
	if err == nil {
		_, err = h.store.RenameExpected(source, dest)
	}
	return err
}

// serverChange is what a RENAME or REMOVE without a link leaves for the server.
type serverChange struct {
	spool *SpoolStore
	put   []metadata.WaitingMove
	drop  []uint64
	// own is the base of the save that moves together with the file it replaces.
	own *metadata.SpoolBase
	// sent: the upload of the save at the new name had begun, and what it left there
	// has to go (sent_files.go).
	sent *localSave
}

// fileOnServer describes the server's file that name stands for on this Mac: the one
// that got this name here, the one of row e, or the one that the save waiting here
// replaces. known is false when there can be one and this Mac cannot say which.
// There is none (Ino 0) when the save is on this Mac only.
func (h *JuiceMountHandler) fileOnServer(spool *SpoolStore, name string, e *metadata.Entry, save localSave) (m metadata.WaitingMove, known bool) {
	if m, moved := spool.movedTo(name); moved {
		return m, true
	}
	if save.waits && !save.overAFile() {
		return m, true // absent, or an upload has begun and sent_files.go knows
	}
	if save.waits && mirrorIsAnother(h.store, save.base, e) {
		return m, true // a teammate's file has the name now; the save moves alone
	}
	if e == nil || !e.Mode.IsRegular() {
		return m, false
	}
	base := h.knownBase(e, save)
	if base.Ino == 0 || base.Ino > 1<<62 {
		return m, false
	}
	base.Kind, base.Keep = metadata.SpoolBaseReplace, false
	return metadata.WaitingMove{File: base, Shown: name, Places: []string{name}, To: name}, true
}

// moveAlone plans the rename of oldpath to newpath without the server. nil, nil: the
// server has no part in it, or the save's upload replaces the file at newpath.
func (h *JuiceMountHandler) moveAlone(oldpath, newpath string, source, dest *metadata.Entry, save localSave) (*serverChange, error) {
	spool := h.spool.Load()
	if spool == nil {
		return nil, h.refuseOffline("rename", oldpath)
	}
	file, known := h.fileOnServer(spool, oldpath, source, save)
	if !known {
		return nil, h.refuseOffline("rename", oldpath)
	}
	c := &serverChange{spool: spool}
	if dest != nil && dest.Mode.IsRegular() {
		there := h.localSave(newpath)
		_, moved := spool.movedTo(newpath)
		old, known := h.fileOnServer(spool, newpath, dest, there)
		switch {
		case file.File.Ino == 0 && !moved:
			return nil, nil // offline_names.go has the rule
		case !known:
			return nil, h.refuseOffline("rename over", newpath)
		case old.File.Ino == 0:
			if there.waits && there.base.Kind == metadata.SpoolBaseClaimed {
				c.sent = &there
			}
		case old.File.Ino != file.File.Ino:
			old.To = ""
			if !there.waits {
				passKept(&old, &file)
				if h.unopened(dest) {
					old.File.CtimeNs = -1
				}
			}
			c.put = append(c.put, old)
		}
	} else if file.File.Ino == 0 {
		return nil, nil
	}
	if file.File.Ino == 0 {
		return c, nil
	}
	if save.waits {
		own := file.File
		own.Keep = save.base.Kind != metadata.SpoolBaseReplace || save.base.Keep // written inside the old file, or in place
		c.own = &own
	}
	if len(file.Places) == 1 && file.Places[0] == newpath && len(file.Kept) == 0 && (save.waits || !h.localSave(newpath).waits) {
		c.drop = append(c.drop, file.File.Ino) // it is back where it was, and over no save
	} else {
		file.To = newpath
		c.put = append(c.put, file)
	}
	return c, nil
}

// passKept: file takes the place of old. The saves that old was moved over come back when
// file does not come (kept_saves.go). A file without a number is a save: it ends them.
func passKept(old, file *metadata.WaitingMove) {
	if file.File.Ino != 0 {
		file.Kept, old.Kept = append(file.Kept[:len(file.Kept):len(file.Kept)], old.Kept...), nil
	}
}

// record writes the change down. The names are owned by the caller. until: the
// caller's rows have their new names. undo: see putMovesFor.
func (c *serverChange) record(newpath string) (until func(), undo func() error, err error) {
	until = func() {}
	undo = func() error { return nil }
	forget := func() error { return nil }
	if c.sent != nil {
		c.spool.sent.mu.Lock()
		until = sync.OnceFunc(c.spool.sent.mu.Unlock)
		former, err := c.spool.meta.SentFile(c.sent.base.Ino)
		if err == nil {
			err = c.spool.noteSent(newpath, *c.sent, true)
		}
		if err != nil {
			until()
			return until, undo, err
		}
		if former == nil {
			forget = func() error {
				f, err := c.spool.meta.SentFile(c.sent.base.Ino)
				if err != nil || f == nil {
					return err
				}
				return c.spool.forgetSent(f)
			}
		}
	}
	back, err := c.spool.putMovesFor(c.put, c.drop...)
	if err != nil {
		until()
		return until, undo, err
	}
	return until, func() error { return errors.Join(forget(), back()) }, nil
}

// afterFailedRename goes on without the server after the rename of a server's file
// ended without an answer and the link is gone. The file can have either name now.
// destSave is the save that waited at newpath before spool.renameOver ran.
// When until is non-noop, the caller must invoke it once keepReplaced(newpath) finishes.
func (h *JuiceMountHandler) afterFailedRename(oldpath, newpath string, source, dest *metadata.Entry, save, destSave localSave, migrated bool) (until func(), ok bool) {
	until = func() {}
	spool := h.spool.Load()
	if spool == nil || hiddenName(newpath) {
		return until, false
	}
	if save.waits && save.base.Kind == metadata.SpoolBaseClaimed {
		spool.sent.mu.Lock()
		defer spool.sent.mu.Unlock()
		return until, spool.noteSent(oldpath, save, true) == nil
	}
	file, known := h.fileOnServer(spool, oldpath, source, save)
	if !known || file.File.Ino == 0 {
		return until, false
	}
	endedNs := int64(1)
	if now, ok := h.ownTimeUpper(time.Now()); ok {
		endedNs = max(now.UnixNano(), 1)
	}
	file.Places, file.To, file.EndedNs = []string{oldpath, newpath}, newpath, endedNs
	var put []metadata.WaitingMove
	var sent *localSave
	if dest != nil && dest.Mode.IsRegular() {
		old, known := h.fileOnServer(spool, newpath, dest, destSave)
		if !known {
			return until, false
		}
		switch {
		case old.File.Ino == 0:
			if !migrated && destSave.waits && destSave.base.Kind == metadata.SpoolBaseClaimed {
				sent = &destSave
			}
		case old.File.Ino != file.File.Ino:
			old.To = ""
			if !destSave.waits {
				passKept(&old, &file) // as the offline way does
				if h.unopened(dest) {
					old.File.CtimeNs = -1
				}
			}
			put = append(put, old)
		}
	} else if dest != nil {
		return until, false
	}
	put = append(put, file)
	if sent != nil {
		spool.sent.mu.Lock()
		until = sync.OnceFunc(spool.sent.mu.Unlock)
		former, err := spool.meta.SentFile(sent.base.Ino)
		if err != nil || spool.noteSent(newpath, *sent, true) != nil {
			until()
			return func() {}, false
		}
		if err := spool.putMoves(put); err != nil {
			if former == nil {
				if f, ferr := spool.meta.SentFile(sent.base.Ino); ferr == nil && f != nil {
					_ = spool.forgetSent(f)
				}
			}
			until()
			jmlog.Warn("a rename ended without an answer and cannot wait for the server", "path", oldpath, "error", err.Error())
			return func() {}, false
		}
	} else if err := spool.putMoves(put); err != nil {
		jmlog.Warn("a rename ended without an answer and cannot wait for the server", "path", oldpath, "error", err.Error())
		return until, false
	}
	spool.SignalReady() // the link can be back already
	jmlog.Info("offline: a rename ended without an answer; it goes on here and the server follows", "old", oldpath, "new", newpath)
	return until, true
}

// deleteAlone writes down the delete of a file that a program moved away, without a
// link or after the call for it ended without an answer (asked). false: the usual
// answer. undo: see putMovesFor.
func (h *JuiceMountHandler) deleteAlone(name string, row *metadata.Entry, save localSave, asked bool) (done bool, undo func() error, err error) {
	return h.deleteAloneBounded(name, row, save, asked, 0)
}

func (h *JuiceMountHandler) deleteAloneBounded(name string, row *metadata.Entry, save localSave, asked bool, expectCtimeNs int64) (done bool, undo func() error, err error) {
	undo = func() error { return nil }
	spool := h.spool.Load()
	if spool == nil {
		return false, undo, nil
	}
	if !save.waits && h.isKeptUnshown(name, row) {
		return false, undo, nil
	}
	if save.waits && save.base.Kind == metadata.SpoolBaseClaimed {
		done, err = h.deleteMovedUpload(spool, name, save)
		return done, undo, err
	}
	// A hidden name: macOS made it, and the program has closed the file.
	if _, moved := spool.movedTo(name); !moved && !asked && !hiddenName(name) && !h.movedForSave(name) {
		return false, undo, nil
	}
	file, known := h.fileOnServer(spool, name, row, save)
	if !known || file.File.Ino == 0 {
		return false, undo, nil
	}
	file.To = ""
	if !save.waits && h.unopened(row) {
		file.File.CtimeNs = -1
	} else if expectCtimeNs > 0 {
		file.File.CtimeNs = expectCtimeNs
	} else if expectCtimeNs < 0 && (file.File.CtimeNs == 0 || (file.File.CtimeNs < 0 && expectCtimeNs > file.File.CtimeNs)) {
		file.File.CtimeNs = expectCtimeNs
	}
	if m, ok := h.recentMove(name); ok {
		file.Shown, file.MovedNs = m.was, m.at.UnixNano()
	}
	back, err := spool.putMovesFor([]metadata.WaitingMove{file})
	if err != nil {
		return false, undo, err
	}
	if asked {
		spool.SignalReady() // the link can be back already
	}
	jmlog.Info("offline: the delete of a file that was moved away waits for the server", "path", name, "was", file.Shown)
	return true, back, nil
}

// deleteMovedUpload is the delete of a save that a program moved away after its upload
// had begun. What the upload left is still under the former name (sent_files.go). When
// a new save has that name, its upload replaces it.
func (h *JuiceMountHandler) deleteMovedUpload(spool *SpoolStore, name string, save localSave) (bool, error) {
	spool.sent.mu.Lock()
	defer spool.sent.mu.Unlock()
	f, err := spool.Meta().SentFile(save.base.Ino)
	if err != nil || f == nil || !f.Moved || f.Name == name {
		return false, err
	}
	base := save.base
	base.Kind = metadata.SpoolBaseReplace
	if replaced, err := spool.meta.WaitingMoveReplaced(f.Name, base); err != nil || !replaced {
		return err == nil, err // without a save there, the next round removes the file
	}
	return true, spool.noteSent(f.Name, save, false)
}

// noteRecentMove remembers an online rename of a server's file for movedForSave.
func (s *SpoolStore) noteRecentMove(from, to string) {
	s.moves.mu.Lock()
	defer s.moves.mu.Unlock()
	was := from
	if m, ok := s.moves.recent[from]; ok && time.Since(m.at) < recentMoveFor {
		was = m.was // in two steps, as Preview's old file: NAME.sb-1, then a hidden name
		delete(s.moves.recent, from)
	}
	if s.moves.recent == nil || len(s.moves.recent) >= 1024 {
		s.moves.recent = make(map[string]recentMove) // thousands of renames in a minute are no saves
	}
	s.moves.recent[to] = recentMove{was: was, at: time.Now()}
}

func (s *SpoolStore) forgetRecentMove(name string) {
	s.moves.mu.Lock()
	delete(s.moves.recent, name)
	s.moves.mu.Unlock()
}

func (h *JuiceMountHandler) recentMove(name string) (m recentMove, ok bool) {
	spool := h.spool.Load()
	if spool == nil {
		return m, false
	}
	spool.moves.mu.RLock()
	defer spool.moves.mu.RUnlock()
	m, ok = spool.moves.recent[name]
	return m, ok && time.Since(m.at) < recentMoveFor
}

// movedForSave reports that a program moved the file to name a moment ago, while the
// link was there, and that its former name has a new file: the rest of such a save.
func (h *JuiceMountHandler) movedForSave(name string) bool {
	m, ok := h.recentMove(name)
	return ok && (h.store.LookupByPath(m.was) != nil || h.waitsHere(m.was))
}

const ownDirsMax = 4096

// noteOwnDir records that this Mac created the server folder with inode ino (SAVE-75).
func (s *SpoolStore) noteOwnDir(ino uint64) {
	if s == nil || ino == 0 || syntheticInode(ino) {
		return
	}
	s.moves.mu.Lock()
	defer s.moves.mu.Unlock()
	if s.moves.ownDirs == nil || len(s.moves.ownDirs) >= ownDirsMax {
		s.moves.ownDirs = make(map[uint64]struct{})
	}
	s.moves.ownDirs[ino] = struct{}{}
}

// isOwnDir reports whether this Mac created the server folder with inode ino.
func (s *SpoolStore) isOwnDir(ino uint64) bool {
	if s == nil || ino == 0 || syntheticInode(ino) {
		return false
	}
	s.moves.mu.RLock()
	defer s.moves.mu.RUnlock()
	_, ok := s.moves.ownDirs[ino]
	return ok
}

// hasWaitingChildUnder reports whether any waiting save, symlink, or moved file
// currently lives beneath dir on this Mac. Fails closed on DB error.
func (s *SpoolStore) hasWaitingChildUnder(dir string) (bool, error) {
	if s == nil {
		return false, nil
	}
	prefix := dir + "/"
	for _, e := range s.index.Snapshot() {
		if strings.HasPrefix(e.NFSPath(), prefix) {
			return true, nil
		}
	}
	rows, err := s.meta.ListAll()
	if err != nil {
		return false, err
	}
	for _, r := range rows {
		if r.RetiredBy == 0 && r.DrainState != metadata.DrainDone && strings.HasPrefix(r.NFSPath, prefix) {
			return true, nil
		}
	}
	links, err := s.meta.ListPendingSymlinks()
	if err != nil {
		return false, err
	}
	for _, l := range links {
		if strings.HasPrefix(l.LinkPath, prefix) {
			return true, nil
		}
	}
	hasMoved := false
	s.look(func(m *waitingMoves) {
		for to := range m.byTo {
			if strings.HasPrefix(to, prefix) {
				hasMoved = true
				return
			}
		}
	})
	return hasMoved, nil
}

// dirEmptyLocally reports whether dir has no known children on this Mac.
func (h *JuiceMountHandler) dirEmptyLocally(spool *SpoolStore, dir string) (bool, error) {
	children, err := h.store.ListChildren(dir)
	if err != nil {
		return false, err
	}
	if len(children) > 0 || spool.pendingAtOrUnderExcept(dir) {
		return false, nil
	}
	hasWaiting, err := spool.hasWaitingChildUnder(dir)
	if err != nil {
		return false, err
	}
	return !hasWaiting, nil
}

// deleteEmptyDirAlone queues the removal of an empty folder that this Mac itself
// created on the server (SAVE-75). Teammates' folders are never queued; non-empty
// folders fail with ENOTEMPTY; when the link returns the server side re-verifies the
// exact inode and emptiness before removing.
func (h *JuiceMountHandler) deleteEmptyDirAlone(name string, row *metadata.Entry, asked bool) (done bool, undo func() error, err error) {
	undo = func() error { return nil }
	spool := h.spool.Load()
	if spool == nil || row == nil || !row.IsDir {
		return false, undo, nil
	}
	ino := h.fileOf(row.Inode)
	if ino == 0 || syntheticInode(ino) || ino > 1<<62 || !spool.isOwnDir(ino) {
		return false, undo, nil
	}
	empty, err := h.dirEmptyLocally(spool, name)
	if err != nil {
		return false, undo, err
	}
	if !empty {
		return false, undo, syscall.ENOTEMPTY
	}
	m := metadata.WaitingMove{
		File:   metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: ino},
		Shown:  name,
		Places: []string{name},
		To:     "",
		IsDir:  true,
	}
	back, err := spool.putMovesFor([]metadata.WaitingMove{m})
	if err != nil {
		return false, undo, err
	}
	if asked {
		spool.SignalReady()
	}
	jmlog.Info("offline: the delete of an empty folder made by this Mac waits for the server", "path", name)
	return true, back, nil
}

// moveFolder follows the rename of a folder that is not on the server yet.
func (s *SpoolStore) moveFolder(from, to string) error {
	var put []metadata.WaitingMove
	s.eachMove(func(m metadata.WaitingMove) bool {
		if strings.HasPrefix(m.To, from+"/") {
			m.To = to + m.To[len(from):]
			put = append(put, m)
		}
		return true
	})
	if len(put) > 0 {
		if err := s.putMoves(put); err != nil {
			return err
		}
	}
	if s.movesWaiting() == 0 {
		return nil
	}
	return s.meta.RenameKept(from, to)
}

// movesFirst says "try later" for a change of a name that the server is still brought
// in order for. It is over within a moment, or the names are given up. When not even
// that is possible for ten minutes, the answer is an error: a program must not hang.
func (h *JuiceMountHandler) movesFirst(names ...string) error {
	spool := h.spool.Load()
	if spool == nil || spool.moves.n.Load() == 0 || pin.IsOffline() {
		return nil
	}
	var wait, stuck bool
	spool.eachMove(func(m metadata.WaitingMove) bool {
		for _, name := range names {
			name = cleanNamespaceName(name)
			at := func(p string) bool { return p == name || strings.HasPrefix(p, name+"/") }
			if at(m.To) || slices.ContainsFunc(serverNames(m), at) {
				wait, stuck = true, stuck || spool.moveStuck(m.File.Ino)
			}
		}
		return !stuck
	})
	if !wait {
		return nil
	}
	if stuck {
		return &os.PathError{Op: "change", Path: names[0], Err: syscall.EIO}
	}
	spool.SignalReady()
	return busyNamespace{msg: "nfs: waiting for pending move on " + cleanNamespaceName(names[0])}
}

// afterMoves is movesFirst for a rename or delete of a program, and waits here for that
// moment: a client that is told to try later comes back only after 4 s, then 8 s. The
// uploader, which brings the names in order, never waits here.
func (h *JuiceMountHandler) afterMoves(names ...string) error {
	hold := h.holdAnswer()
	defer hold.end()
	taken := func(name string) bool { held, _ := h.namespace.held(cleanNamespaceName(name), false); return held }
	for {
		err := h.movesFirst(names...)
		// The uploader holds the names a moment longer than the record.
		wait := errors.Is(err, errFUSETimeout) || err == nil && hold.holds && slices.ContainsFunc(names, taken)
		if !wait || !hold.pause() {
			return err
		}
	}
}

// movesFirstUnlessSaved is movesFirst for a write: one into a save that waits here
// needs nothing from the server.
func (h *JuiceMountHandler) movesFirstUnlessSaved(name string) error {
	if spool := h.spool.Load(); spool != nil {
		if _, saved := spool.LookupActive(strings.TrimPrefix(name, "/")); saved {
			return nil
		}
	}
	if err := h.movesFirst(name); err != nil {
		return err
	}
	return h.ownFileFirst(strings.TrimPrefix(name, "/")) // hidden_names.go
}

// showMoved writes the row of a file that has name on this Mac only.
func (h *JuiceMountHandler) showMoved(name string, m metadata.WaitingMove) error {
	if row := h.store.LookupByPath(name); row != nil && row.Mode.IsRegular() {
		return h.keepRow(row)
	}
	return h.settledRow(metadata.MakeEntry(name, false, m.File.Len, time.Unix(0, m.File.MtimeNs), m.File.Ino))
}

// movedGeneration marks a read of a moved file from this Mac's cache alone.
const movedGeneration = "moved on this Mac"

// movedResident reports that the local cache knows the blocks of the moved file at
// name. A read then takes them from there, or is refused. A pin is of the former name,
// and its proof is about the path; the blocks belong to the file, and only this Mac
// has moved it.
func (h *JuiceMountHandler) movedResident(name string, row *metadata.Entry) bool {
	spool := h.spool.Load()
	if spool == nil || row == nil || !pin.IsOffline() || !cacheReaderServeEnabled {
		return false
	}
	m, moved := spool.movedTo(name)
	reader := h.cacheReader.Load()
	if !moved || reader == nil || h.fileOf(row.Inode) != m.File.Ino || row.Size != m.File.Len {
		return false
	}
	id, known := h.store.LookupCachedFileIdentity(name)
	if !known {
		return false
	}
	token, err := reader.ResidentEOF(id.Inode, cache.ResidentAttr{Size: id.Size, MtimeNS: id.MtimeNS, Valid: true})
	return err == nil && token.Valid()
}

// isAsKnown reports whether st, found at the name at, is the file m as this Mac knew
// it. At another name than the first, this Mac's own rename has changed its change
// time since.
func isAsKnown(m metadata.WaitingMove, at string, st *unix.Stat_t) bool {
	want := expectOf(m.File)
	if at != m.Places[0] && want.ctimeNs != -1 {
		want.ctimeNs = min(-m.EndedNs, -1)
	}
	return want.matches(st)
}
