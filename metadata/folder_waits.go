package metadata

import (
	"sync"
	"time"
)

// folderWaits says whether a request may wait for the read of a changed folder
// (fresh_folder.go), and for how long. While a request waits, a program stands
// still. In 20 seconds, counted from the first wait, programs stand still for at
// most 1.5 seconds for one folder that goes on changing, and for at most
// 4 seconds for all folders together. After that they get the list as it is.
//
// The time counts once, however many requests wait together. A folder that was
// quiet for 3 seconds before its next change has its 1.5 seconds again: a
// teammate who saves now and then is not a copy that runs. The 4 seconds hold
// all the same.
//
// Nobody waits when it is known to be in vain:
//   - for a folder whose last read took longer than the time that is left;
//   - for any folder after one wait ended without its read, until a read ends
//     or 10 seconds have passed: Redis does not answer.
//
// At most 32 requests wait at a time. The NFS server works on 128 requests
// together, and one that waits keeps its place.
type folderWaits struct {
	mu      sync.Mutex
	sum     standstill               // for all folders together
	folders map[uint64]*waitedFolder // by inode
	vain    time.Time                // a wait ended without its read, and no read has ended since

	one, all time.Duration    // tests: other limits than the constants
	now      func() time.Time // tests: a clock of their own
}

const (
	folderWaitSpan  = 20 * time.Second
	FolderWaitOne   = 1500 * time.Millisecond // the longest wait of one request too
	folderWaitAll   = 4 * time.Second
	folderWaitQuiet = 3 * time.Second
	folderWaitVain  = 10 * time.Second
	folderWaiters   = 32
)

// standstill adds up the time in which at least one request waits.
type standstill struct {
	from    time.Time // the 20 seconds began
	used    time.Duration
	waiting int
	since   time.Time // the first of those that wait now began
}

type waitedFolder struct {
	standstill
	took    time.Duration // the last read of the folder
	changed time.Time     // the last change that Redis reported
}

func (s *standstill) over(now time.Time) bool {
	return s.waiting == 0 && now.Sub(s.from) >= folderWaitSpan
}

// left is how much of limit is left at now.
func (s *standstill) left(limit time.Duration, now time.Time) time.Duration {
	if s.over(now) {
		return limit
	}
	if s.waiting > 0 {
		limit -= now.Sub(s.since)
	}
	return limit - s.used
}

func (s *standstill) begin(now time.Time) {
	if s.over(now) {
		s.from, s.used = now, 0
	}
	if s.waiting == 0 {
		s.since = now
	}
	s.waiting++
}

func (s *standstill) end(now time.Time) {
	if s.waiting--; s.waiting == 0 {
		s.used += now.Sub(s.since)
	}
}

func (w *folderWaits) clock() time.Time {
	if w.now != nil {
		return w.now()
	}
	return time.Now()
}

func (w *folderWaits) folderLocked(inode uint64, now time.Time) *waitedFolder {
	f := w.folders[inode]
	if f == nil {
		if w.folders == nil {
			w.folders = make(map[uint64]*waitedFolder)
		}
		if len(w.folders) >= freshFolderKept { // keep those that have waited
			for i, old := range w.folders {
				if old.over(now) || old.waiting == 0 && old.used == 0 {
					delete(w.folders, i)
				}
			}
		}
		f = &waitedFolder{}
		w.folders[inode] = f
	}
	return f
}

// begin lets a request wait for folder inode, for at most limit. The request
// calls end when it goes on, and says whether it went without its read. A nil
// end means: do not wait.
func (w *folderWaits) begin(inode uint64) (limit time.Duration, end func(inVain bool)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.clock()
	one, all := w.one, w.all
	if one == 0 {
		one, all = FolderWaitOne, folderWaitAll
	}
	f := w.folderLocked(inode, now)
	limit = f.left(one, now)
	if left := w.sum.left(all, now); left < limit {
		limit = left
	}
	if limit <= 0 || f.took > limit || w.sum.waiting >= folderWaiters || now.Sub(w.vain) < folderWaitVain {
		return 0, nil
	}
	f.begin(now)
	w.sum.begin(now)
	return limit, func(inVain bool) {
		w.mu.Lock()
		defer w.mu.Unlock()
		now := w.clock()
		f.end(now)
		w.sum.end(now)
		if inVain {
			w.vain = now
		}
	}
}

// changed notes that Redis reported a change of folder inode.
func (w *folderWaits) changed(inode uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.clock()
	f := w.folderLocked(inode, now)
	if f.waiting == 0 && now.Sub(f.changed) >= folderWaitQuiet {
		f.used = 0
	}
	f.changed = now
}

// read notes that the read of folder inode ended (0: of a batch). A read that
// failed is no sign that Redis answers again.
func (w *folderWaits) read(inode uint64, took time.Duration, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err == nil {
		w.vain = time.Time{}
	}
	if inode != 0 {
		w.folderLocked(inode, w.clock()).took = took
	}
}

// took is how long the last read of folder inode took, 0 when nobody knows.
func (w *folderWaits) took(inode uint64) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if f := w.folders[inode]; f != nil {
		return f.took
	}
	return 0
}
