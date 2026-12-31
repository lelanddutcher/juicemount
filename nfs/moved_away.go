package nfs

import (
	"errors"
	"os"
	"path"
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
// remembers the server file version (inode, size and mtime) that was read or saved
// here last at a name (lastUsed). When the name has another version that nobody here
// read — whether replaced with a new inode or edited in place — that is a teammate's
// too, across every save path (unopened). Any READ counts: some programs read only
// parts of what they open. Without a memory of the name, after a start or for a fresh
// export over a never-opened file, the file that the list shows counts.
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

const lastUsedMax = 8192

// usedFile identifies the server file version last read or saved at this Mac.
type usedFile struct {
	file    uint64 // server inode (non-zero, non-synthetic)
	size    int64  // file size in bytes
	mtimeNs int64  // mtime in nanoseconds (or whole seconds*1e9 when !exact)
	exact   bool   // true when mtimeNs carries sub-second precision
}

type usedEntry struct {
	name       string
	val        usedFile
	seq        uint64
	prev, next *usedEntry // LRU list: head is newest, tail is oldest
}

// lastUsed tracks the server file version read or saved at this Mac last,
// per relative path, bounded by an LRU cap.
type lastUsed struct {
	mu    sync.RWMutex
	files map[string]*usedEntry
	head  *usedEntry
	tail  *usedEntry
	clock uint64
	max   int // 0 uses lastUsedMax; overridable in tests
}

func (l *lastUsed) limit() int {
	if l.max > 0 {
		return l.max
	}
	return lastUsedMax
}

func cleanUsedPath(name string) string {
	return strings.TrimPrefix(name, "/")
}

func (l *lastUsed) at(name string) (usedFile, bool) {
	name = cleanUsedPath(name)
	l.mu.RLock()
	e := l.files[name]
	if e == nil {
		l.mu.RUnlock()
		return usedFile{}, false
	}
	v := e.val
	l.mu.RUnlock()
	return v, true
}

func (l *lastUsed) linkFrontLocked(e *usedEntry) {
	e.prev = nil
	e.next = l.head
	if l.head != nil {
		l.head.prev = e
	} else {
		l.tail = e
	}
	l.head = e
}

func (l *lastUsed) unlinkLocked(e *usedEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		l.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		l.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

func (l *lastUsed) removeEntryLocked(e *usedEntry) {
	l.unlinkLocked(e)
	delete(l.files, e.name)
}

// is records v at name; a zero or synthetic inode forgets the name.
func (l *lastUsed) is(name string, v usedFile) {
	name = cleanUsedPath(name)
	if v.file == 0 || syntheticInode(v.file) {
		l.forget(name, false)
		return
	}
	capLimit := l.limit()
	l.mu.RLock()
	if e := l.files[name]; e != nil && e.val == v && l.clock-e.seq < uint64(max(capLimit/4, 1)) {
		l.mu.RUnlock()
		return
	}
	l.mu.RUnlock()

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.files == nil {
		l.files = make(map[string]*usedEntry)
	}
	l.clock++
	if e := l.files[name]; e != nil {
		e.val = v
		e.seq = l.clock
		l.unlinkLocked(e)
		l.linkFrontLocked(e)
		return
	}
	for len(l.files) >= capLimit && l.tail != nil {
		l.removeEntryLocked(l.tail)
	}
	e := &usedEntry{name: name, val: v, seq: l.clock}
	l.files[name] = e
	l.linkFrontLocked(e)
}

// retag updates the recorded mtime when this Mac explicitly updates the mtime
// of a file version it already knows (Chtimes or deferred in-place date reveal).
func (l *lastUsed) retag(name string, file uint64, size, mtimeNs int64) {
	if file == 0 || syntheticInode(file) {
		return
	}
	name = cleanUsedPath(name)
	l.mu.Lock()
	defer l.mu.Unlock()
	if e := l.files[name]; e != nil && e.val.file == file && e.val.size == size {
		e.val.mtimeNs = mtimeNs
		e.val.exact = true
	}
}

// forget drops name, and when below is true also every entry below name/.
func (l *lastUsed) forget(name string, below bool) {
	name = cleanUsedPath(name)
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.files) == 0 {
		return
	}
	if e := l.files[name]; e != nil {
		l.removeEntryLocked(e)
	}
	if !below {
		return
	}
	prefix := name + "/"
	for k, e := range l.files {
		if strings.HasPrefix(k, prefix) {
			l.removeEntryLocked(e)
		}
	}
}

// renamed follows a rename at this Mac. When dir is true, entries below from/
// move to to/ as well. A destination overwritten by an untracked file is
// forgotten so fresh renames do not inherit stale memory.
func (l *lastUsed) renamed(from, to string, dir bool) {
	from, to = cleanUsedPath(from), cleanUsedPath(to)
	if from == to {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.files) == 0 {
		return
	}
	if e := l.files[from]; e != nil {
		delete(l.files, from)
		if old := l.files[to]; old != nil {
			l.removeEntryLocked(old)
		}
		e.name = to
		l.files[to] = e
		l.clock++
		e.seq = l.clock
		l.unlinkLocked(e)
		l.linkFrontLocked(e)
	} else if old := l.files[to]; old != nil {
		l.removeEntryLocked(old)
	}
	if !dir {
		return
	}
	fromPrefix, toPrefix := from+"/", to+"/"
	var moved []*usedEntry
	for k, e := range l.files {
		if strings.HasPrefix(k, fromPrefix) {
			moved = append(moved, e)
		}
	}
	for k, e := range l.files {
		if strings.HasPrefix(k, toPrefix) && !strings.HasPrefix(k, fromPrefix) {
			l.removeEntryLocked(e)
		}
	}
	for _, e := range moved {
		delete(l.files, e.name)
	}
	for _, e := range moved {
		dst := to + e.name[len(from):]
		if old := l.files[dst]; old != nil && old != e {
			l.removeEntryLocked(old)
		}
		e.name = dst
		l.files[dst] = e
	}
}

func sameUsedMtime(used usedFile, mtimeNs int64, exact bool) bool {
	if used.exact && exact {
		return used.mtimeNs == mtimeNs
	}
	return time.Duration(mtimeNs-used.mtimeNs).Abs() <= 2*time.Second
}

func (h *JuiceMountHandler) usedMatchesEntry(used usedFile, file uint64, e *metadata.Entry) bool {
	if used.file != file {
		return false
	}
	if used.size == e.Size && sameUsedMtime(used, e.Mtime.UnixNano(), e.MtimeNsecKnown) {
		return true
	}
	return h.store != nil && h.store.OwnBytesMarked(e.Path, e.Size, e.Mtime)
}

func (h *JuiceMountHandler) usedMatchesNow(was string, used usedFile, there metadata.FileNow) bool {
	if used.file != there.Inode {
		return false
	}
	if used.size == there.Size && sameUsedMtime(used, there.MtimeNs, true) {
		return true
	}
	return h.store != nil && h.store.OwnBytesMarked(was, there.Size, time.Unix(0, there.MtimeNs))
}

// unopened reports that the list shows a teammate's file version at a name,
// that this Mac read or saved another version there before, and that nobody
// here has read this one. A program can still have the earlier version open.
func (h *JuiceMountHandler) unopened(e *metadata.Entry) bool {
	if h == nil || e == nil || !e.Mode.IsRegular() || e.LocalOnly || e.Size == 0 {
		return false
	}
	used, ok := h.used.at(e.Path)
	if !ok {
		return false
	}
	file := h.fileOf(e.Inode)
	if file == 0 || syntheticInode(file) {
		return false
	}
	return !h.usedMatchesEntry(used, file, e)
}

// noteSaveSent records the server file version of a finished upload so this
// Mac's own sequential saves do not conflict with themselves.
func (d *Drainer) noteSaveSent(p *pendingDrain, result metadata.DrainCommitResult) {
	if d.ns == nil {
		return
	}
	name := cleanUsedPath(p.row.NFSPath)
	file, ok := serverFileOf(p.backingIdentity)
	if !ok {
		file, ok = serverFileOf(result.BackingIdentity)
	}
	if !ok {
		d.ns.used.forget(name, false)
		return
	}
	mtime, exact := p.mtime, p.exact
	if mtime.IsZero() {
		mtime = result.Mtime
		exact = false
	}
	d.ns.used.is(name, usedFile{file: file, size: p.row.Size, mtimeNs: mtime.UnixNano(), exact: exact})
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
func (h *JuiceMountHandler) removeKnown(name string, row *metadata.Entry, save localSave, expectCtimeNs int64) (err error) {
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
		if expectCtimeNs < 0 {
			return errTheirs
		}
		return h.removeShown(name, shownFile{entry: row, save: save, ctimeNs: expectCtimeNs})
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
		if expectCtimeNs < 0 || f.theirs != 0 || f.shown.entry == nil || f.shown.entry.Mode.IsRegular() {
			return errTheirs
		}
		return h.fsRemove(name)
	}
	if expectCtimeNs < 0 {
		// Unprobed late retry on a moved-away file whose server entry diverged:
		// never unlink it. Keep it under name if empty or if it matches f.shown
		// (e.g., same-size preserved-mtime in-place edit); otherwise promote the
		// moved-away teammate file to a conflict copy beside f.was.
		if now.Size == 0 || h.isMoved(f, name, save, &now) {
			return errTheirs
		}
	} else {
		if expectCtimeNs != 0 && now.Ctim.Nano() != expectCtimeNs {
			return errTheirs
		}
		if now.Size == 0 || h.isMoved(f, name, save, &now) {
			// The file that was looked at, and no other (delete_known.go).
			there := fileNow(&now)
			if err = h.fsRemoveOver(name, &there); nameTaken(err) {
				return errNotSent // it changed since the look: the next try looks again
			}
			return err
		}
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
	if used, ok := h.used.at(name); ok && !h.usedMatchesNow(f.was, used, there) {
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
