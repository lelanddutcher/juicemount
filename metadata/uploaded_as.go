package metadata

import (
	"sync"
	"time"
)

// THE SERVER'S FILE AS AN UPLOAD OF THIS RUN LEFT IT.
//
// A row of a finished upload says under which number the file went up, and how long it
// was (UploadedInode). A teammate who writes into that file keeps its number, and can
// keep its length. Only the date is then another one. So the end of an upload also
// notes the date, with the name: a file that a teammate moved to another name is his
// version there.
//
// The note is in memory. Who asks for it (nfs/late_rename.go) forgets with the app too.

const (
	uploadedKept = 10 * time.Minute // as long as the row of a finished upload lives
	uploadedMax  = 4096
)

type uploadedFile struct {
	name  string
	size  int64
	mtime time.Time
	exact bool // the server has mtime to the nanosecond
	at    time.Time
	seq   uint64 // monotonic upload sequence
}

type uploadNotes struct {
	mu      sync.Mutex
	m       map[uint64]uploadedFile
	nextSeq uint64
	now     func() time.Time // tests only
}

func (u *uploadNotes) clock() time.Time {
	if u.now != nil {
		return u.now()
	}
	return time.Now()
}

func (u *uploadNotes) note(inode uint64, f uploadedFile) {
	if inode <= 1 {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	u.nextSeq++
	f.seq = u.nextSeq
	f.at = u.clock()
	if u.m == nil {
		u.m = make(map[uint64]uploadedFile)
	}
	if _, ok := u.m[inode]; !ok && len(u.m) >= uploadedMax {
		for k, old := range u.m {
			if f.at.Sub(old.at) >= uploadedKept {
				delete(u.m, k)
			}
		}
		for k := range u.m { // still full: any one goes, and counts as a teammate's at worst
			if len(u.m) < uploadedMax {
				break
			}
			delete(u.m, k)
		}
	}
	u.m[inode] = f
}

func (u *uploadNotes) seq() uint64 {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.nextSeq
}

func (u *uploadNotes) forget(inode uint64) {
	if inode <= 1 {
		return
	}
	u.mu.Lock()
	delete(u.m, inode)
	u.mu.Unlock()
}

func (u *uploadNotes) forgetIfChanged(inode uint64, name string, size int64, mtime time.Time, exact bool) {
	if inode <= 1 {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	f, ok := u.m[inode]
	if !ok {
		return
	}
	if f.name == name && f.size == size && (!exact || !f.exact || f.mtime.Equal(mtime)) {
		return
	}
	delete(u.m, inode)
}

// UploadSeq returns the monotonic sequence number of the latest recorded upload note.
func (s *Store) UploadSeq() uint64 {
	return s.uploaded.seq()
}

// UploadedAs reports that the server's file inode at name, with this length and date,
// is as an upload of this run left it. exact: the date is the server's own, to the
// nanosecond. An upload whose date was not confirmed to the nanosecond does not
// authorize replacement across the two-second window.
func (s *Store) UploadedAs(name string, inode uint64, size int64, mtime time.Time, exact bool) bool {
	return s.UploadedAsAfter(name, inode, size, mtime, exact, 0)
}

// UploadedAsAfter is UploadedAs restricted to uploads recorded strictly after afterSeq.
func (s *Store) UploadedAsAfter(name string, inode uint64, size int64, mtime time.Time, exact bool, afterSeq uint64) bool {
	u := &s.uploaded
	u.mu.Lock()
	defer u.mu.Unlock()
	f, ok := u.m[inode]
	if !ok || !f.exact || f.seq <= afterSeq || f.name != name || f.size != size || u.clock().Sub(f.at) >= uploadedKept {
		return false
	}
	if exact {
		return f.mtime.Equal(mtime)
	}
	return f.mtime.Sub(mtime).Abs() <= 2*time.Second
}
