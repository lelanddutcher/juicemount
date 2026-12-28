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
// "Itself" needs a proof, and the same length and date are none:
//
//	a save that waits at the name       the row is this Mac's alone, or the queue has it
//	an upload that arrived              the number, the length and the date of the file as
//	                                    that upload left it (metadata/uploaded_as.go)
//	a rename                            told when it is done (moved)
//	a write, a cut, a date              told when it is done (changedHere), and only for
//	                                    the version that was written down: one of these
//	                                    on a teammate's version leaves it a teammate's
//
// Without a proof the version at the name keeps it, and the save goes beside it.
//
// Not solved here. The memory does not outlive the app: after a restart the next try is a
// first one. Its key is the two names: after a rename of their folder the next try is a
// first one too.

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
	// told counts the words about this Mac's own changes (moved, follow). A try that read
	// the rows before such a word must not write them down after it.
	told uint64
	now  func() time.Time // tests only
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

func (f *firstTries) words() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.told
}

// put writes was down. false: this Mac told of a change of its own since told was read
// (words), and was can be from before it. always: it is written down all the same.
func (f *firstTries) put(key completedMutationKey, was firstTry, told uint64, always bool) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.told != told && !always {
		return false
	}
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
			return true
		}
	}
	f.all[key] = was
	return true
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
	f.told++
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

// follow tells every remembered rename what this Mac did at name: next gets what is written
// down for name, and returns what to write down now.
func (f *firstTries) follow(name string, next func(was *metadata.Entry) *metadata.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock()
	for key, was := range f.all {
		if now.Sub(was.at) >= firstTryKept {
			delete(f.all, key) // or one rename that a program gave up costs every WRITE a row
			continue
		}
		source, dest := was.source, was.dest
		if key.to == name {
			was.dest = next(was.dest)
		}
		if key.from == name {
			was.source = next(was.source)
		}
		if was.source != source || was.dest != dest {
			f.all[key] = was
			f.told++
		}
	}
}

// none reports that no rename is remembered.
func (f *firstTries) none() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.all) == 0
}

// beforeChange is the row of name for changedHere, nil when no rename waits for it.
func (h *JuiceMountHandler) beforeChange(name string) *metadata.Entry {
	if h.firstTries.none() {
		return nil
	}
	return h.shownRow(name)
}

// changedHere says that this Mac changed the file at name where it is: before is the row
// that it showed there (beforeChange), after the row that it shows now. A rename that
// wrote before down follows. One that wrote another version down has not seen before,
// and still has not.
func (h *JuiceMountHandler) changedHere(name string, before, after *metadata.Entry) {
	if before == nil || after == nil {
		return
	}
	kept := *after
	h.firstTries.follow(name, func(was *metadata.Entry) *metadata.Entry {
		if was == nil || !h.sameVersion(was, before) {
			return was
		}
		return &kept
	})
}

// tries runs one try of the rename of from to to.
func (jfs *juiceFS) tries(from, to string, try func() error) error {
	h, key := jfs.handler, jfs.mutationKey("rename", from, to)
	for looks := 0; ; looks++ {
		told := h.firstTries.words()
		source, dest := h.shownRow(from), h.shownRow(to)
		if was, again := h.firstTries.of(key); again {
			source, dest = h.sinceFirst(from, was.source, source), h.sinceFirst(to, was.dest, dest)
		}
		// A file that this Mac writes into all the time must not hold the rename up.
		if h.firstTries.put(key, firstTry{source: source, dest: dest}, told, looks == 3) {
			break
		}
	}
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
// teammate made after this Mac showed first there. A folder or a link at the name is
// none: the rename gets the answer that it always got.
func (h *JuiceMountHandler) byTeammate(name string, first, now *metadata.Entry) bool {
	if now == nil || !now.Mode.IsRegular() || first != nil && h.sameVersion(first, now) {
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

// madeHere reports that row shows a whole file of this Mac at name: a save that waits, or
// one that arrived and is as its upload left it. The mark of an own write or date
// (metadata/own_marks.go) is no proof: it says who changed the file last, and not whose
// version was changed.
func (h *JuiceMountHandler) madeHere(name string, row *metadata.Entry) bool {
	if row.LocalOnly {
		return true
	}
	if spool := h.spool.Load(); spool != nil && spool.waitsForUpload(name) {
		return true
	}
	return h.store.UploadedAs(name, h.fileOf(row.Inode), row.Size, row.Mtime, row.MtimeNsecKnown)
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
