package nfs

import (
	"errors"
	"sync"
	"syscall"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A RENAME THAT HEARD "TRY LATER".
//
// While the upload of a program's new file is under way, its name is taken, and a rename
// of it over the document is told to try later. On a slow link that goes on for minutes:
// macOS sends the same request again every 4 to 30 seconds. The program decided when it
// asked first. What a teammate puts at the name after that, it has never seen.
//
// Each try reads the file list again. By then the list can show the teammate's version,
// and a rename replaces what the list shows (rename_known.go): the version was gone, with
// no conflict copy. So the first try writes down what this Mac showed at both names, and
// a later one goes by that:
//
//	the new name has a teammate's version   it stays, and the program's file goes to a
//	                                        conflict copy beside it
//	the old name has one                    it moves, as asked. The program deletes it
//	                                        next, and then it is kept (moved_away.go)
//
// A change that this Mac made itself is no teammate's: what was written down follows it.
// The memory does not outlive the app.

const (
	// firstTryKept is longer than macOS waits between two tries (30 s). A program that
	// gave up, and asks for the same rename again in that time, gets a conflict copy at
	// worst.
	firstTryKept = 2 * time.Minute
	firstTryMax  = 4096
)

// firstTry is what this Mac showed at the names of a rename when a program first asked
// for it. nil: nothing.
type firstTry struct {
	source, dest *metadata.Entry
	at           time.Time // of the last answer
}

type firstTries struct {
	mu  sync.Mutex
	all map[completedMutationKey]firstTry
	now func() time.Time // tests only
}

func (f *firstTries) clock() time.Time {
	if f.now != nil {
		return f.now()
	}
	return time.Now()
}

func (f *firstTries) of(key completedMutationKey) (firstTry, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	was, ok := f.all[key]
	return was, ok && f.clock().Sub(was.at) < firstTryKept
}

func (f *firstTries) put(key completedMutationKey, was firstTry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	was.at = f.clock()
	if f.all == nil {
		f.all = make(map[completedMutationKey]firstTry)
	}
	if _, ok := f.all[key]; !ok && len(f.all) >= firstTryMax {
		for k, old := range f.all {
			if was.at.Sub(old.at) >= firstTryKept {
				delete(f.all, k)
			}
		}
		if len(f.all) >= firstTryMax {
			return
		}
	}
	f.all[key] = was
}

// answered ends the memory of a rename, unless the client was told to try later.
func (f *firstTries) answered(key completedMutationKey, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	was, ok := f.all[key]
	if !ok {
		return
	}
	if !errors.Is(err, errFUSETimeout) && !errors.Is(err, nfslib.ErrBackendBlip) && !errors.Is(err, syscall.EAGAIN) {
		delete(f.all, key)
		return
	}
	was.at = f.clock()
	f.all[key] = was
}

// moved says that this Mac renamed from to to, which now shows row. nil: it shows another
// file than the one that was renamed.
func (f *firstTries) moved(from, to string, row *metadata.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for key, was := range f.all {
		switch {
		case key.to == from:
			was.dest = nil
		case row == nil:
			continue
		case key.to == to:
			was.dest = row
		case key.from == to:
			was.source = row
		default:
			continue
		}
		f.all[key] = was
	}
}

// tries runs one try of the rename of from to to.
func (jfs *juiceFS) tries(from, to string, try func() error) error {
	h, key := jfs.handler, jfs.mutationKey("rename", from, to)
	source, dest := h.shownRow(from), h.shownRow(to)
	if was, again := h.firstTries.of(key); again {
		source, dest = h.sinceFirst(from, was.source, source), h.sinceFirst(to, was.dest, dest)
	}
	h.firstTries.put(key, firstTry{source: source, dest: dest})
	err := try()
	h.firstTries.answered(key, err)
	return err
}

func (h *JuiceMountHandler) shownRow(name string) *metadata.Entry {
	row := h.store.LookupByPath(name)
	if row == nil {
		return nil
	}
	kept := *row
	return &kept
}

// sinceFirst is what to write down for name at a later try: first, or now when this Mac
// made the difference itself.
func (h *JuiceMountHandler) sinceFirst(name string, first, now *metadata.Entry) *metadata.Entry {
	if now == nil || h.byTeammate(name, first, now) {
		return first
	}
	return now
}

// byTeammate reports that row now of name shows a file, or a version of one, that a
// teammate made after this Mac showed first there.
func (h *JuiceMountHandler) byTeammate(name string, first, now *metadata.Entry) bool {
	if now == nil || !now.Mode.IsRegular() || now.LocalOnly || first != nil && h.sameVersion(first, now) {
		return false
	}
	return !h.madeHere(name, now)
}

func (h *JuiceMountHandler) sameVersion(a, b *metadata.Entry) bool {
	if a.Size != b.Size || !h.store.SameFile(a.Inode, b.Inode) {
		return false
	}
	if b.MtimeNsecKnown {
		return sameDate(a, b.Mtime.UnixNano())
	}
	return a.Mtime.Sub(b.Mtime).Abs() <= 2*time.Second // see sameDate
}

// madeHere reports that the version that row shows at name is this Mac's: a save that
// waits, one that arrived, or a write into the file.
func (h *JuiceMountHandler) madeHere(name string, row *metadata.Entry) bool {
	spool := h.spool.Load()
	if spool == nil {
		return false
	}
	if spool.waitsForUpload(name) || h.store.OwnBytesMarked(name, row.Size, row.Mtime) {
		return true
	}
	sent, err := spool.Meta().UploadedInode(name, row.Size)
	return err == nil && sent != 0 && sent == h.fileOf(row.Inode)
}

// teammateSince reports that name shows a teammate's version that was not there when the
// program first asked for this rename. first is what was there then.
func (jfs *juiceFS) teammateSince(from, to, name string) (first *metadata.Entry, yes bool) {
	was, ok := jfs.handler.firstTries.of(jfs.mutationKey("rename", from, to))
	if !ok {
		return nil, false
	}
	if first = was.dest; name == from {
		first = was.source
	}
	return first, jfs.handler.byTeammate(name, first, jfs.handler.store.LookupByPath(name))
}
