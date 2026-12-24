package nfs

import (
	"errors"
	"os"
	"path"
	"strconv"
	"strings"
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
// The list can also show the teammate's version already, seconds or hours before the
// program saves, and the program still has the one that it read. So this Mac
// remembers the file that was read or saved here last at a name (lastUsed). When the
// name has another one that nobody here read, that is a teammate's too, for every
// way to save by a rename (unopened). Any READ counts: some programs read only parts
// of what they open. Without a memory of the name, after a start for example, the
// file that the list shows counts.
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
	at    time.Time
}

const lastUsedMax = 8192

// lastUsed is the server's file that was read or saved at this Mac last, for each
// name.
type lastUsed struct {
	mu    sync.RWMutex
	files map[string]uint64
}

func (l *lastUsed) at(name string) uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.files[name]
}

// is records file at name; 0 forgets the name.
func (l *lastUsed) is(name string, file uint64) {
	if l.at(name) == file {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if file == 0 || syntheticInode(file) {
		delete(l.files, name)
		return
	}
	if l.files == nil {
		l.files = make(map[string]uint64)
	}
	for old := range l.files {
		if len(l.files) < lastUsedMax {
			break
		}
		delete(l.files, old)
	}
	l.files[name] = file
}

// renamed follows a rename at this Mac. A file that nobody read stays one.
func (l *lastUsed) renamed(from, to string) {
	file := l.at(from)
	l.is(from, 0)
	l.is(to, file)
}

// note records that this Mac renames the file that it shows at from.
func (m *movedAway) note(from, to string, shown shownFile) {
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
	m.files[to] = movedFile{was: from, shown: shown, at: time.Now()}
}

func (m *movedAway) forget(name string) {
	m.mu.Lock()
	delete(m.files, name)
	m.mu.Unlock()
}

// unopened reports that the list shows a teammate's file at a name, that this Mac read
// or saved another one there before, and that nobody here has read this one. A
// program can still have the one before.
func (h *JuiceMountHandler) unopened(e *metadata.Entry) bool {
	if h == nil || e == nil || !e.Mode.IsRegular() || e.LocalOnly || e.Size == 0 {
		return false
	}
	used, file := h.used.at(e.Path), h.fileOf(e.Inode)
	return used != 0 && file != 0 && !syntheticInode(file) && used != file
}

// noteSaveSent records the server's file of a finished upload: a program here has it.
func (d *Drainer) noteSaveSent(p *pendingDrain) {
	if d.ns == nil {
		return
	}
	_, inode, _ := strings.Cut(p.backingIdentity, ":")
	file, _ := strconv.ParseUint(inode, 10, 64) // 0, not known: the name is forgotten
	d.ns.used.is(strings.TrimPrefix(p.row.NFSPath, "/"), file)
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
// it is a teammate's version that a program moved away without having seen it. save
// is what waited at name.
func (h *JuiceMountHandler) removeKnown(name string, save localSave) error {
	f, moved := h.movedForASave(name)
	defer h.moves.forget(name)
	if !moved {
		return h.fsRemove(name)
	}
	d := h.drainer.Load()
	rt := d.nsRoute()
	now, err := d.lookNow(rt, d.backendPath(name))
	switch {
	case errors.Is(err, os.ErrNotExist):
		return h.fsRemove(name)
	case err != nil:
		return errFUSETimeout
	}
	if now.Mode&unix.S_IFMT != unix.S_IFREG || now.Size == 0 || h.isMoved(f, name, save, &now) {
		return h.fsRemove(name)
	}
	for n := 1; n <= besideNames; n++ {
		copied := conflictCopyPath(withoutConflictTag(f.was), "teammate", drainConflictNow(), n)
		free, err := d.nameIsFree(rt, copied)
		if err != nil {
			return errFUSETimeout
		}
		if !free {
			continue
		}
		op := h.namespace.begin([]string{copied})
		if op == nil {
			return errFUSETimeout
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
			h.showAgain(copied)
		}
		return err
	}
	return errFUSETimeout
}

// isMoved reports that the server's file at name is the one that this Mac showed
// under the former name, or a save of this Mac.
func (h *JuiceMountHandler) isMoved(f movedFile, name string, save localSave, now *unix.Stat_t) bool {
	if h.spool.Load().conflicts.unseen(name, h) != nil {
		return false
	}
	there := fileNow(now)
	if f.shown.save.waits {
		// A save that arrived has compared the file that it replaced.
		return !save.waits || h.drainer.Load().saveIsAbout(h.drainer.Load().nsRoute(), save, h.drainer.Load().backendPath(name), now, true)
	}
	e := f.shown.entry
	if used := h.used.at(name); e == nil || (used != 0 && used != there.Inode) {
		return false
	}
	if over, known := f.shown.shown(h); known {
		return sameButForCtime(over, there)
	}
	return e.Size == there.Size && e.Mtime.Unix() == there.MtimeNs/1e9
}

// sameButForCtime: a rename changes the ctime.
func sameButForCtime(a, b metadata.FileNow) bool {
	return a.Inode == b.Inode && a.Size == b.Size && a.MtimeNs == b.MtimeNs
}
