package nfs

import (
	"errors"
	"os"
	"path"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A SAVE THAT MOVES THE OLD VERSION AWAY.
//
// Some programs save in this order:
//
//	write NAME.tmp
//	rename NAME to NAME.old       takes whatever has the name on the server now
//	rename NAME.tmp to NAME       the name is free
//	delete NAME.old
//
// When a teammate saved a moment before, the first rename takes the teammate's
// version, and the delete removed it for good. The rename itself loses nothing. So
// this Mac remembers which file it showed at the name, and the delete looks at the
// file that it is about to remove. Another one than that goes to a conflict copy of
// NAME, and the program gets its answer.
//
// The look costs one question to the server, for a save of this kind only: the file
// was renamed at this Mac a moment ago, and its former name has a file again.

// movedAwayFor is how long a program takes from the first step to the last. A file
// that the user moves and then deletes is deleted.
const movedAwayFor = time.Minute

const movedAwayMax = 4096

type movedAway struct {
	mu    sync.Mutex
	files map[string]movedFile // by the new name
}

type movedFile struct {
	was   string // the former name
	shown shownFile
	file  uint64 // the number of the file shown, where its date is not exact; 0: not known
	at    time.Time
	// theirs: the file with this number got the name with a teammate's change in it
	// that this Mac had not shown.
	theirs uint64
}

// noteTheirsMoved records that a rename of from, done without a link, took a file along
// that a teammate had changed meanwhile.
func (h *JuiceMountHandler) noteTheirsMoved(from, to string, file uint64) {
	h.moves.put(to, movedFile{was: from, at: time.Now(), theirs: file})
}

// noteMovedAway records that this Mac renames the file that it shows at from.
func (h *JuiceMountHandler) noteMovedAway(from, to string, shown shownFile) {
	moved := movedFile{was: from, shown: shown, at: time.Now()}
	if !shown.save.waits && shown.entry != nil && !shown.entry.MtimeNsecKnown {
		moved.file = h.numberOnServer(shown.entry) // the save that comes to the name has a record of its own
	}
	h.moves.put(to, moved)
}

func (m *movedAway) put(to string, moved movedFile) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.files == nil {
		m.files = make(map[string]movedFile)
	}
	if len(m.files) >= movedAwayMax {
		for name, f := range m.files {
			if time.Since(f.at) > movedAwayFor {
				delete(m.files, name)
			}
		}
		if len(m.files) >= movedAwayMax {
			return // thousands of renames in a minute are no saves
		}
	}
	m.files[to] = moved
}

func (m *movedAway) forget(name string) {
	m.mu.Lock()
	delete(m.files, name)
	m.mu.Unlock()
}

// movedForASave returns what was renamed to name when a program saves that way.
func (h *JuiceMountHandler) movedForASave(name string) (movedFile, bool) {
	h.moves.mu.Lock()
	f, ok := h.moves.files[name]
	h.moves.mu.Unlock()
	return f, ok && time.Since(f.at) < movedAwayFor && !pin.IsOffline() &&
		h.drainer.Load() != nil && h.spool.Load() != nil && h.redisClient.Load() != nil &&
		(h.store.LookupByPath(f.was) != nil || h.waitsHere(f.was))
}

// removeKnown deletes the server's file at name, or keeps it as a conflict copy when
// it is a teammate's version that a program moved away without having seen it. row
// and save are what this Mac shows at name (delete_known.go). errTheirs: a teammate's
// version has the name, and it stays.
func (h *JuiceMountHandler) removeKnown(name string, row *metadata.Entry, save localSave) (err error) {
	f, moved := h.movedForASave(name)
	defer func() {
		if !errors.Is(err, errFUSETimeout) { // else the next try has to know it too
			h.moves.forget(name)
		}
	}()
	if done, err := h.removeHiddenName(name); done { // hidden_names.go
		return err
	}
	if !moved {
		return h.removeShown(name, shownFile{entry: row, save: save})
	}
	d := h.drainer.Load()
	rt := d.nsRoute()
	now, err := d.lookNow(rt, d.backendPath(name))
	switch {
	case errors.Is(err, os.ErrNotExist):
		return err
	case err != nil:
		return errNotSent
	}
	if now.Mode&unix.S_IFMT != unix.S_IFREG {
		return h.fsRemove(name)
	}
	if now.Size == 0 || h.isMoved(f, name, save, &now) {
		// The file that was looked at, and no other (delete_known.go).
		there := fileNow(&now)
		if err = h.fsRemoveOver(name, &there); nameTaken(err) {
			return errNotSent // it changed since the look: the next try looks again
		}
		return err
	}
	for n := 1; n <= besideNames; n++ {
		copied := conflictName(f.was, "teammate", n)
		free, err := d.nameIsFree(rt, copied)
		if err != nil {
			return errNotSent
		}
		if !free {
			continue
		}
		op := h.namespace.begin([]string{copied})
		if op == nil {
			return errNotSent
		}
		err = h.fsRenameNew(name, copied)
		op.finish(nil)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		if err == nil {
			jmlog.Warn("remove: a program moved a teammate's version away that nobody here has read; it is a conflict copy now",
				"path", f.was, "conflict_copy", path.Base(copied))
			h.spool.Load().conflicts.over(name, false)
			h.spool.Load().noteKeptVersion(f.was, copied, uint64(now.Ino)) //nolint:unconvert // int types differ on Darwin
			h.showAgain(copied)
		}
		return err
	}
	return errNotSent
}

// noteKeptVersion lists that a teammate's version of name is a conflict copy now.
func (s *SpoolStore) noteKeptVersion(name, copied string, inode uint64) {
	if err := s.meta.NoteKeptVersion(name, copied, inode); err != nil {
		jmlog.Warn("spool: a conflict copy is not in the list", "path", copied, "error", err.Error())
	}
}

// isMoved reports that the server's file at name is the one that this Mac showed
// under the former name, or a save of this Mac.
func (h *JuiceMountHandler) isMoved(f movedFile, name string, save localSave, now *unix.Stat_t) bool {
	if h.spool.Load().conflicts.unseen(name, h) != nil {
		return false
	}
	there := fileNow(now)
	if f.theirs != 0 {
		return there.Inode != f.theirs // it went, and what is there came by its own way
	}
	if f.shown.save.waits {
		// A save that arrived has compared the file that it replaced.
		return !save.waits || h.drainer.Load().saveIsAbout(h.drainer.Load().nsRoute(), save, h.drainer.Load().backendPath(name), now, true)
	}
	e := f.shown.entry
	if e == nil {
		return false
	}
	if over, known := f.shown.shown(h); known {
		return sameButForCtime(over, there)
	}
	return e.Size == there.Size && e.Mtime.Unix() == there.MtimeNs/1e9 && (f.file == 0 || f.file == there.Inode)
}

// sameButForCtime: a rename changes the ctime.
func sameButForCtime(a, b metadata.FileNow) bool {
	return a.Inode == b.Inode && a.Size == b.Size && a.MtimeNs == b.MtimeNs
}
