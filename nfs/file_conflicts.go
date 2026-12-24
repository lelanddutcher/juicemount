package nfs

import (
	"path"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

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
//
// Some programs save in another order: they move the old file away, put the new one
// at the name, and delete the old one. What they delete is then the version that
// nobody has read, so it goes to a conflict copy instead (movedForASave).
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
	size  int64 // of the version that read counts for
	inode uint64
	read  []span
	was   string    // the name before a rename at this Mac
	moved time.Time // that rename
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
	was := make(map[int64]*openConflict, len(c.open))
	for _, o := range c.open {
		was[o.ID] = o
	}
	c.open = c.open[:0:0]
	for _, f := range list {
		o := &openConflict{FileConflict: f}
		if old := was[f.ID]; old != nil {
			o.size, o.inode, o.read, o.was, o.moved = old.size, old.inode, old.read, old.was, old.moved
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
			c.moveLocked(o, name, path.Join(path.Dir(name), path.Base(o.Copy)))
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

// sent records how the save rowID left the copy that it brought.
func (c *fileConflicts) sent(rowID int64, ino uint64, mtimeNs, length int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.open {
		if o.RowID != rowID {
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
		if err := c.meta.FileConflictOver(o.Path); err != nil {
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
			if o.Path == from {
				o.was, o.moved = from, time.Now()
			}
		}
		if isUnder(copied, from) {
			copied = to + copied[len(from):]
		}
		if name != o.Path || copied != o.Copy {
			c.moveLocked(o, name, copied)
		}
	}
}

// savesByMoving is how long a program takes from the first step of such a save to
// the last. A file that the user moves and then deletes is deleted.
const savesByMoving = time.Minute

// movedForASave returns the former name of the unread version at name when a program
// has just moved it away.
func (c *fileConflicts) movedForASave(name string) string {
	if c.n.Load() == 0 {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.open {
		if o.Path == name && o.was != "" && time.Since(o.moved) < savesByMoving {
			return o.was
		}
	}
	return ""
}

func (c *fileConflicts) moveLocked(o *openConflict, name, copied string) {
	if err := c.meta.MoveFileConflict(o.ID, name, copied); err != nil {
		jmlog.Warn("spool: a conflict keeps its former name in the record", "path", o.Path, "error", err.Error())
	}
	o.Path, o.Copy = name, copied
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
