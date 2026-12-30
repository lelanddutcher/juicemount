package nfs

import (
	"errors"
	"io"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// WHO HAS SEEN THE OTHER VERSION.
//
// After a conflict the name has a teammate's version. A program at this Mac can
// still have the version before open, and its next save must not replace what
// nobody here has read. This Mac cannot ask the program. It sees the READs: a
// program that opens the file reads it.
//
//	at least half of the file was read       somebody opened it; the next save
//	                                         replaces it
//	less: a preview, the head of a clip      the next save goes to the conflict copy
//	the name is removed or renamed here      the user decided about it
//	all of the file is written again         the save goes to the conflict copy
//	  (cp over it, save_in_place.go)
//	a part of the file is changed            refused until somebody has read it
//	  (a line added)
//
// A Finder preview of a small file reads all of it and counts as opened.

// fileConflicts are the conflicts whose other version nobody here has read.
type fileConflicts struct {
	mu     sync.Mutex
	open   []*openConflict
	n      atomic.Int64 // len(open): the READs look at this alone
	meta   *metadata.SpoolStore
	loaded bool
}

type openConflict struct {
	metadata.FileConflict
	unreadOnly bool
	size       int64 // of the version that read counts for
	inode      uint64
	read       []span
}

type span struct{ from, to int64 }

// spansMax bounds what is remembered of the READs of one file. A file that was read
// in more pieces counts as not read.
const spansMax = 4096

// reload takes the conflicts from the database.
func (c *fileConflicts) reload(meta *metadata.SpoolStore) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.loadLocked(meta)
}

func (c *fileConflicts) loadLocked(meta *metadata.SpoolStore) {
	c.meta = meta
	list, err := meta.UnseenFileConflicts()
	if err != nil {
		jmlog.Warn("spool: cannot read which conflicts nobody has seen", "error", err.Error())
		return
	}
	unread, uerr := meta.ListUnreadFiles()
	if uerr != nil {
		jmlog.Warn("spool: cannot read which files nobody has seen", "error", uerr.Error())
		return
	}
	was := make(map[int64]*openConflict, len(c.open))
	wasUnread := make(map[string]*openConflict)
	for _, o := range c.open {
		if o.unreadOnly {
			wasUnread[o.Path] = o
		} else {
			was[o.ID] = o
		}
	}
	c.open = c.open[:0:0]
	seenPath := make(map[string]struct{}, len(list))
	for _, f := range list {
		o := &openConflict{FileConflict: f}
		if old := was[f.ID]; old != nil {
			o.size, o.inode, o.read = old.size, old.inode, old.read
		}
		c.open = append(c.open, o)
		seenPath[f.Path] = struct{}{}
	}
	for _, u := range unread {
		if _, dup := seenPath[u.Path]; dup {
			continue
		}
		o := &openConflict{
			FileConflict: metadata.FileConflict{Path: u.Path, There: u.There, Unseen: true, CreatedAt: u.CreatedAt},
			unreadOnly:   true,
		}
		if old := wasUnread[u.Path]; old != nil {
			o.size, o.inode, o.read = old.size, old.inode, old.read
		}
		c.open = append(c.open, o)
	}
	c.n.Store(int64(len(c.open)))
}

// find returns the conflict at name. A teammate can have renamed the folder above
// it: then the file is known by its number.
func (c *fileConflicts) findLocked(name string, h *JuiceMountHandler) *openConflict {
	for _, o := range c.open {
		if o.Path == name {
			return o
		}
	}
	if h == nil {
		return nil
	}
	row := h.store.LookupByPath(name)
	if row == nil || row.IsDir {
		return nil
	}
	for _, o := range c.open {
		if o.There != 0 && o.There == h.fileOf(row.Inode) && path.Base(o.Path) == path.Base(name) && h.store.LookupByPath(o.Path) == nil {
			copied := o.Copy
			if copied != "" {
				copied = path.Join(path.Dir(name), path.Base(o.Copy))
			}
			c.moveLocked(o, name, copied)
			return o
		}
	}
	return nil
}

// unseen returns the conflict at name whose other version nobody here has read, or
// nil.
func (c *fileConflicts) unseen(name string, h *JuiceMountHandler) *metadata.FileConflict {
	if c.n.Load() == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if o := c.findLocked(name, h); o != nil {
		found := o.FileConflict
		return &found
	}
	return nil
}

// unreadAt reports that the server's file inode, which has one of names there, is a
// version that nobody here has read.
func (c *fileConflicts) unreadAt(inode uint64, names []string) bool {
	if c.n.Load() == 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.ContainsFunc(c.open, func(o *openConflict) bool { return o.There == inode || slices.Contains(names, o.Path) })
}

// sending reports that the save that brings the copy of f is still on its way.
func (c *fileConflicts) sending(f *metadata.FileConflict) bool {
	if f.RowID == 0 || f.Ino != 0 || c.meta == nil {
		return false
	}
	row, err := c.meta.Get(f.RowID)
	if err != nil || row == nil || row.RetiredBy != 0 {
		return false
	}
	switch row.DrainState {
	case metadata.DrainWriting, metadata.DrainReady, metadata.DrainDraining:
		return true
	}
	return false
}

// brings reports that the save rowID is the copy of an open conflict.
func (c *fileConflicts) brings(rowID int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.ContainsFunc(c.open, func(o *openConflict) bool { return o.RowID == rowID })
}

// follow says that the save id goes on under the number now (goesOnLocked). The
// database has it already.
func (c *fileConflicts) follow(id, now int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.open {
		if o.RowID == id {
			o.RowID = now
		}
	}
}

// sent records how the save rowID left the copy that it brought.
func (c *fileConflicts) sent(rowID int64, ino uint64, mtimeNs, length int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.open {
		if o.unreadOnly || o.RowID != rowID {
			continue
		}
		if err := c.meta.FileConflictSent(rowID, ino, mtimeNs, length); err != nil {
			jmlog.Warn("spool: a conflict copy is not recorded; the next save makes another one", "path", o.Copy, "error", err.Error())
			return
		}
		o.Ino, o.MtimeNs, o.Len = ino, mtimeNs, length
	}
}

// over ends the conflict at name, or those below it.
func (c *fileConflicts) over(name string, below bool) {
	if c.n.Load() == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	kept := c.open[:0:0]
	for _, o := range c.open {
		if o.Path != name && !(below && isUnder(o.Path, name)) {
			kept = append(kept, o)
			continue
		}
		var err error
		if o.unreadOnly {
			err = c.meta.UnreadFileOver(o.Path)
		} else {
			err = c.meta.FileConflictOver(o.Path)
		}
		if err != nil {
			jmlog.Warn("spool: a conflict that is over stays recorded", "path", o.Path, "error", err.Error())
			kept = append(kept, o)
		}
	}
	c.open = kept
	c.n.Store(int64(len(kept)))
}

// renamed follows a rename at this Mac. The name with the other version moves only
// with the server's file.
func (c *fileConflicts) renamed(from, to string, onVolume bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.open {
		name, copied := o.Path, o.Copy
		if onVolume && isUnder(name, from) {
			name = to + name[len(from):]
		}
		if !o.unreadOnly && isUnder(copied, from) {
			copied = to + copied[len(from):]
		}
		if name != o.Path || copied != o.Copy {
			c.moveLocked(o, name, copied)
		}
	}
}

func (c *fileConflicts) moveLocked(o *openConflict, name, copied string) {
	var err error
	if o.unreadOnly {
		err = c.meta.MoveUnreadFile(o.Path, name)
	} else {
		err = c.meta.MoveFileConflict(o.ID, name, copied)
	}
	if err != nil {
		jmlog.Warn("spool: a conflict keeps its former name in the record", "path", o.Path, "error", err.Error())
	}
	o.Path, o.Copy = name, copied
}

// usedVersion returns the server file version that f was opened for.
func (f *cachedFile) usedVersion() (usedFile, bool) {
	if f == nil || f.handler == nil {
		return usedFile{}, false
	}
	ino := f.entryInode
	if ino == 0 {
		ino = f.inode
	}
	file := f.handler.fileOf(ino)
	if file == 0 || syntheticInode(file) {
		return usedFile{}, false
	}
	if f.entryMtimeNs != 0 || f.entryMtimeExact {
		return usedFile{file: file, size: f.fileSize, mtimeNs: f.entryMtimeNs, exact: f.entryMtimeExact}, true
	}
	if f.cachedInfo != nil && !f.cachedInfo.mtime.IsZero() {
		return usedFile{file: file, size: f.fileSize, mtimeNs: f.cachedInfo.mtime.UnixNano(), exact: true}, true
	}
	if f.handler.store != nil {
		if row := f.handler.store.LookupByPath(strings.TrimPrefix(f.name, "/")); row != nil && f.handler.fileOf(row.Inode) == file && row.Size == f.fileSize {
			return usedFile{file: file, size: row.Size, mtimeNs: row.Mtime.UnixNano(), exact: row.MtimeNsecKnown}, true
		}
	}
	return usedFile{}, false
}

// NoteReadEOF records a zero-byte NFS READ that returned EOF without entering
// ReadAt (e.g. wide-read size clamp on an empty file in internal/nfs).
func (f *cachedFile) NoteReadEOF(off int64) {
	if f != nil && f.fileSize == 0 && off == 0 {
		f.noteRead(0, 0, io.EOF)
	}
}

// noteRead counts a READ that is answered with the bytes of the server's file.
func (f *cachedFile) noteRead(off int64, n int, readErr error) {
	if f == nil || f.handler == nil {
		return
	}
	if s := f.successor.Load(); s != nil {
		f = s
	}
	if n > 0 || (f.fileSize == 0 && off == 0 && (readErr == nil || errors.Is(readErr, io.EOF))) {
		if v, ok := f.usedVersion(); ok {
			f.handler.used.is(f.name, v)
		}
	}
	if spool := f.handler.spool.Load(); spool != nil && n > 0 {
		spool.conflicts.noteRead(f.name, f.inode, f.fileSize, off, int64(n))
	}
}

// unreadAtServer reports that a program is about to write into the server's file at
// name, and that this is a teammate's version which nobody here has read. The write
// would destroy it, and no copy of it exists. A program that empties the file first has
// a save by now (startOver). Offline, and when a save waits at the
// name, the bytes go to the save, which finds its place beside the other version.
func (h *JuiceMountHandler) unreadAtServer(name string) bool {
	spool := h.spool.Load()
	if spool == nil || spool.conflicts.n.Load() == 0 || pin.IsOffline() {
		return false
	}
	if _, waits := spool.LookupActive(name); waits {
		return false
	}
	return spool.conflicts.unseen(name, h) != nil
}

// noteRead counts a READ of the server's file at name.
func (c *fileConflicts) noteRead(name string, inode uint64, size, off, n int64) {
	if c.n.Load() == 0 {
		return
	}
	c.mu.Lock()
	seen := false
	for _, o := range c.open {
		if o.Path != name {
			continue
		}
		if o.inode != inode || o.size != size {
			o.inode, o.size, o.read = inode, size, nil // another version
		}
		o.add(span{off, off + n})
		seen = 2*o.covered() >= size
	}
	c.mu.Unlock()
	if seen {
		c.over(name, false)
	}
}

func (o *openConflict) add(s span) {
	if s.to <= s.from || len(o.read) >= spansMax {
		return
	}
	i := sort.Search(len(o.read), func(i int) bool { return o.read[i].to >= s.from })
	j := i
	for ; j < len(o.read) && o.read[j].from <= s.to; j++ {
		s.from, s.to = min(s.from, o.read[j].from), max(s.to, o.read[j].to)
	}
	o.read = append(o.read[:i], append([]span{s}, o.read[j:]...)...)
}

func (o *openConflict) covered() (n int64) {
	for _, s := range o.read {
		n += s.to - s.from
	}
	return n
}
