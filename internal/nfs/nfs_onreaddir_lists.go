package nfs

import (
	"container/list"
	"io/fs"
	"sort"
	"sync"
	"time"

	"github.com/zeebo/xxh3"
)

// A client reads a folder list in pages. It asks for the next page with the
// cookie of the last name it has. In between, programs make and delete files,
// and other programs list the same folder.
//
// The cookie therefore stands for a name, not for a place in the list: it is a
// hash of the name. The server finds the name in the folder of now and goes on
// with the first name after it. Names never change places with each other, so a
// file that stays is in the list exactly once, whichever version of the list
// each page came from. The cookie of a file that is there also survives a
// restart of the server.
//
// Only a name that has gone cannot be found again from its hash. DirLists
// remembers those.

// The cookies of the two entries that every folder has. All cookies have bit 62
// set: 0 means "from the start", and macOS compares only 32 bits of a cookie
// whose upper half is empty.
const (
	dotCookie    = 1<<62 | 1
	dotdotCookie = 1<<62 | 2
)

// nameCookie is the cookie of a name: 62 bits of hash. In a folder of 50,000
// names, two share one with a chance of 3 in 10 billion. A list that is
// continued at the second of them can then hold names twice, but misses none.
func nameCookie(name string) uint64 {
	return xxh3.HashString(name)&(1<<62-1) | 1<<62
}

// Limits of DirLists. Variables for the tests.
var (
	// dirListsMaxNames limits the names in all lists together. The folder used
	// least recently is forgotten first, the one in use now never.
	dirListsMaxNames = 500_000
	// dirListMaxGone limits the names that went away, for each folder. Up to
	// twice as many are kept.
	dirListMaxGone = 25_000
	// dirListsForget is when a folder that nobody lists is forgotten. A program
	// can take hours between two pages, when it copies the files in between.
	dirListsForget = 24 * time.Hour
)

// dirListWeight is what a folder counts beside its names, in names.
const dirListWeight = 8

// DirLists remembers what the lists of each folder showed. Folders are told
// apart by their handle: a new folder can get the path of an old one.
type DirLists struct {
	mu      sync.Mutex
	taken   uint64                   // the number of the last list begun
	names   int                      // in all folders
	folders map[string]*list.Element // of *dirList
	byUse   list.List                // the folder used last is in front
}

type dirList struct {
	handle string
	// entries is the newest list, in order; nil when it was dropped, and then
	// names holds its names. Neither slice is changed once it is here.
	entries  []fs.FileInfo
	names    []string
	path     string
	verifier uint64
	taken    uint64
	used     time.Time
	// ends is the place after the last name of each page sent from entries, so
	// that the next page needs no search.
	ends map[uint64]int
	// gone are the names that were in a list and no longer are, by cookie.
	// When gone is full it becomes goneBefore.
	gone, goneBefore map[uint64]string
	weight           int // what DirLists.names counts for this folder
}

func (l *dirList) length() int { return max(len(l.entries), len(l.names)) }

func (l *dirList) name(i int) string {
	if l.entries != nil {
		return l.entries[i].Name()
	}
	return l.names[i]
}

// folder returns what is known of a folder, or nil. Caller holds mu.
func (d *DirLists) folder(handle []byte) *dirList {
	e := d.folders[string(handle)]
	if e == nil {
		return nil
	}
	return e.Value.(*dirList)
}

// use returns what is known of a folder and marks it as used now.
func (d *DirLists) use(handle []byte) *dirList {
	e := d.folders[string(handle)]
	if e == nil {
		return nil
	}
	d.byUse.MoveToFront(e)
	l := e.Value.(*dirList)
	l.used = time.Now()
	return l
}

func (d *DirLists) forget(l *dirList) {
	d.names -= l.weight
	d.byUse.Remove(d.folders[l.handle])
	delete(d.folders, l.handle)
}

// begin returns the number of a list that is about to be read from the
// filesystem. Of two lists read at the same time, the one begun later is newer.
func (d *DirLists) begin() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.taken++
	return d.taken
}

// newest returns the newest list of the folder. It was read after every list
// began that a client can be in the middle of.
func (d *DirLists) newest(handle []byte, path string) (entries []fs.FileInfo, verifier uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	l := d.use(handle)
	if l == nil || l.path != path { // renamed: the entries hold the old path
		return nil, 0
	}
	return l.entries, l.verifier
}

// add stores a list that was just read, and remembers the names that the former
// one had and this one does not.
func (d *DirLists) add(handle []byte, path string, entries []fs.FileInfo, verifier, taken uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	l := d.use(handle)
	if l == nil {
		l = &dirList{handle: string(handle), used: time.Now()}
		if d.folders == nil {
			d.folders = map[string]*list.Element{}
		}
		d.folders[l.handle] = d.byUse.PushFront(l)
	}
	fresh := &dirList{entries: entries}
	if taken < l.taken { // another program's list is newer
		l.noteGone(fresh, l)
	} else {
		if verifier != l.verifier || l.path != path {
			l.noteGone(l, fresh)
		}
		l.entries, l.names, l.ends = entries, nil, nil
		l.path, l.verifier, l.taken = path, verifier, taken
	}
	d.names -= l.weight
	l.weight = dirListWeight + l.length() + len(l.gone) + len(l.goneBefore)
	d.names += l.weight
	for d.names > dirListsMaxNames && d.byUse.Len() > 1 {
		d.forget(d.byUse.Back().Value.(*dirList))
	}
}

// noteGone remembers the names of from that are not in now. Both are in order.
func (l *dirList) noteGone(from, now *dirList) {
	for i, j := 0, 0; i < from.length(); {
		name := from.name(i)
		if j < now.length() {
			other := now.name(j)
			if name == other {
				i, j = i+1, j+1
				continue
			}
			if readdirEntryLess(other, name) {
				j++
				continue
			}
		}
		if len(l.gone) >= dirListMaxGone {
			l.gone, l.goneBefore = nil, l.gone
		}
		if l.gone == nil {
			l.gone = map[uint64]string{}
		}
		l.gone[nameCookie(name)] = name
		i++
	}
}

// Sweep drops the attributes of lists that were not used for ttl, and forgets a
// folder that nobody listed for a day.
func (d *DirLists) Sweep(ttl time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	for _, e := range d.folders {
		l := e.Value.(*dirList)
		switch idle := now.Sub(l.used); {
		case idle > dirListsForget:
			d.forget(l)
		case idle > ttl && l.entries != nil:
			names := make([]string, len(l.entries))
			for i, e := range l.entries {
				names[i] = e.Name()
			}
			l.entries, l.names, l.ends = nil, names, nil
		}
	}
}

// ended notes that a page of the list ended before entries[next].
func (d *DirLists) ended(handle []byte, entries []fs.FileInfo, cookie uint64, next int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	l := d.folder(handle)
	if l == nil || !sameList(l.entries, entries) {
		return
	}
	if l.ends == nil {
		l.ends = map[uint64]int{}
	}
	l.ends[cookie] = next
}

func sameList(a, b []fs.FileInfo) bool {
	return len(a) == len(b) && len(a) > 0 && &a[0] == &b[0]
}

// after returns the place in entries of the first name after the one that the
// cookie stands for. ok is false when the server does not know the cookie: the
// name has gone and was forgotten, or another version of the app gave it.
func (d *DirLists) after(handle []byte, entries []fs.FileInfo, cookie uint64) (next int, ok bool) {
	if cookie == 0 || cookie == dotCookie || cookie == dotdotCookie || len(entries) == 0 {
		return 0, true
	}
	d.mu.Lock()
	var gone string
	if l := d.folder(handle); l != nil {
		if sameList(l.entries, entries) {
			next, ok = l.ends[cookie]
		}
		if gone = l.gone[cookie]; gone == "" {
			gone = l.goneBefore[cookie]
		}
	}
	d.mu.Unlock()
	if ok {
		return next, true
	}
	for i, e := range entries {
		if nameCookie(e.Name()) == cookie {
			return i + 1, true
		}
	}
	if gone == "" {
		return 0, false
	}
	return sort.Search(len(entries), func(i int) bool { return readdirEntryLess(gone, entries[i].Name()) }), true
}

// listPage is where a READDIR or READDIRPLUS goes on.
type listPage struct {
	lists    *DirLists
	handle   []byte
	entries  []fs.FileInfo
	verifier uint64
	next     int
	dot      bool // the page starts with "."
	dotdot   bool // the page has ".."
}

// listFrom finds the page after cookie. A list that starts reads the folder. A
// list that goes on uses the newest list of the folder, whatever verifier the
// client sends: Linux sends 0 after a refusal, and macOS the one that another
// program got last.
func listFrom(userHandle Handler, handle []byte, cookie uint64) (*listPage, error) {
	lists := &DirLists{}
	if vh, ok := userHandle.(CachingHandler); ok {
		lists = vh.DirLists()
	}
	entries, verifier, err := dirEntries(userHandle, lists, handle, cookie == 0)
	if err != nil {
		return nil, err
	}
	next, ok := lists.after(handle, entries, cookie)
	if !ok {
		// Not BAD_COOKIE: for that, macOS and Linux tell the program that the
		// list is whole, and it takes the rest of the files for deleted. This
		// is an error in the program, and it can begin again.
		Log.Warnf("folder list: a program goes on after a name that the server no longer knows, answering an I/O error")
		return nil, &NFSStatusError{NFSStatusIO, nil}
	}
	return &listPage{lists, handle, entries, verifier, next, cookie == 0, cookie == 0 || cookie == dotCookie}, nil
}

// stop notes that the page ended before entries[next].
func (p *listPage) stop(next int) {
	if next > 0 {
		p.lists.ended(p.handle, p.entries, nameCookie(p.entries[next-1].Name()), next)
	}
}
