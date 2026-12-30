package metadata

import (
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// WHEN DID THIS MAC LAST HEAR FROM THE SERVER?
//
// A save without a link replaces the version of a file that this Mac knew. At the
// upload a file that has the number, the length and the date of that version, but was
// changed after this Mac last heard from the server, is another version (knownBase in
// package nfs). It is not when the link went: the app notices that some seconds later, and
// after a sleep of the Mac hours later. An app that has not read all changes since its
// start goes by what the run before it wrote down here.
//
// The time is when a question was sent that the feed has answered. The answers come in
// the order of the changes, so no earlier change is missing. Without a feed of changes of
// files it is when the last complete SCAN began. A file that this Mac changed later is
// known as of that change. Both are written once in heardEvery, and when the link goes or
// the app stops, without a flush of their own. So after a kill or a power cut they can be
// a minute old, or older. That is the safe side: a file that changed in between, also by
// this Mac itself, is taken for a teammate's, and both versions stay.
//
// It is this Mac's clock, as OfflineSince is. The change times that it is compared with
// come from the clock of the Mac that made the change, read just before the change is
// sent: a change that was on its way when the link went can look heard. A time that lies
// ahead at the start says that the clock was set, and then nothing is known.

const metaKeyLastHeard = "last_heard_ns"

const (
	heardEvery = time.Minute
	// scanLongest is more than a SCAN can take: two attempts (scanContextTimeout), and
	// scanResumeMaxAge between them. Versions without metaKeyLastHeard only wrote down when
	// their last SCAN ended.
	scanLongest = 30 * time.Minute
	// neverHeard is before every change of a file.
	neverHeard = int64(1)
	// heardJust: the feed answers now. It is asked every 3 s, and a far server needs a
	// moment.
	heardJust = 10 * time.Second
	// ownKept bounds the files that are written down with the time.
	ownKept = 10_000
)

type lastHeard struct {
	mu sync.Mutex
	// earlier is up to when the runs before this one heard. It counts from follow on
	// until this run has heard of every change itself (whole).
	earlier         int64
	followed, whole bool
	at, saved       int64
	savedAt         time.Time // with Go's own clock, which nobody sets
	// own are the files that this Mac changed after at (before whole: all since earlier),
	// and when: it knows these versions. ownNew: some are not on the disk yet.
	own    map[uint64]int64
	ownNew bool
}

// followServer: the list of this store follows a server from now on. Before that, and
// without a server, every change comes from this Mac.
func (s *Store) followServer() {
	h := &s.heard
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.followed {
		return
	}
	h.followed = true
	h.earlier, h.own = s.heardBefore(time.Now())
}

// heardBefore reads what the last run wrote down: the time, and then the files that this
// Mac changed after it, each as number=time.
func (s *Store) heardBefore(now time.Time) (at int64, own map[uint64]int64) {
	read := func(key string) (int64, []string) {
		raw, ok, err := s.GetMeta(key)
		if err != nil || !ok {
			return 0, nil
		}
		words := strings.Fields(raw)
		if len(words) == 0 {
			return 0, nil
		}
		v, err := strconv.ParseInt(words[0], 10, 64)
		if err != nil {
			return 0, nil
		}
		return v, words[1:]
	}
	at, files := read(metaKeyLastHeard)
	if at <= 0 {
		if sec, _ := read(metaKeyLastSyncTime); sec > 0 && sec < 1<<33 {
			at = time.Unix(sec, 0).Add(-scanLongest).UnixNano()
		}
	}
	if at > now.UnixNano() {
		jmlog.Warn("this Mac's clock was set back since the app last heard from the server; saves without a link are kept beside the server's files",
			"last_heard", time.Unix(0, at).UTC().Format(time.RFC3339))
		return neverHeard, nil
	}
	own = map[uint64]int64{}
	for _, word := range files {
		number, when, _ := strings.Cut(word, "=")
		inode, err := strconv.ParseUint(number, 10, 64)
		changed, err2 := strconv.ParseInt(when, 10, 64)
		if err == nil && err2 == nil && changed <= now.UnixNano() {
			own[inode] = changed
		}
	}
	return max(at, neverHeard), own
}

// NoteHeard records that this Mac has heard of every change that was made before at.
func (s *Store) NoteHeard(at time.Time) {
	h := &s.heard
	h.mu.Lock()
	// A SCAN began before the last answers of a feed that was trusted all the time.
	h.whole, h.at = true, max(h.at, at.UnixNano())
	for inode, changed := range h.own {
		if changed <= h.at {
			delete(h.own, inode)
		}
	}
	due := h.savedAt.IsZero() || time.Since(h.savedAt) >= heardEvery
	h.mu.Unlock()
	if due {
		s.SaveHeard()
	}
}

// SaveHeard writes the time down now: the link is gone, or the app stops. A save that
// asks HeardUntil does not wait for the database.
func (s *Store) SaveHeard() {
	h := &s.heard
	h.mu.Lock()
	at := h.earlier
	if h.whole {
		at = h.at
	}
	if at == h.saved && !h.ownNew || !h.whole && !h.ownNew {
		h.mu.Unlock()
		return
	}
	text := strconv.AppendInt(nil, at, 10)
	kept := 0
	for inode, changed := range h.own {
		if kept++; kept > ownKept {
			break // the others get a second file at worst
		}
		text = strconv.AppendUint(append(text, ' '), inode, 10)
		text = strconv.AppendInt(append(text, '='), changed, 10)
	}
	h.ownNew = false
	h.mu.Unlock()
	if err := s.SetMeta(metaKeyLastHeard, string(text)); err != nil {
		jmlog.Warn("cannot write down when the server was last heard", "error", err.Error())
		h.mu.Lock()
		h.ownNew = true
		h.mu.Unlock()
		return
	}
	h.mu.Lock()
	h.saved, h.savedAt = at, time.Now()
	h.mu.Unlock()
}

// NoteUploaded records that the server's file inode is as this run of the app sent it. The
// upload compared the file before it wrote.
func (s *Store) NoteUploaded(inode uint64) {
	h := &s.heard
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.followed {
		h.noteOwnLocked(inode)
	}
}

// NoteVerifiedOwnChange records that this Mac just moved the change time of the
// server's file inode (for example by changing its rights or its date) after
// comparing the server's file against this Mac's known version right before the
// change. Because the file was verified before the change, it counts even while
// the feed is late or not whole yet, and is written down on stop so a restart
// before the first SCAN keeps it. Callers must only call this after a live
// comparison confirmed the server's file matched what this Mac knew.
func (s *Store) NoteVerifiedOwnChange(inode uint64) {
	h := &s.heard
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.followed {
		h.noteOwnLocked(inode)
	}
}

// NoteOwnChange records that this Mac itself just moved the change time of the server's
// file inode: a new name, rights, a date, a write in place. Nothing compared the file
// before that. So it counts only while the feed answers: then what the note can hide is a
// teammate's change since the last answer. While the feed is cut, or before this run has
// read what changed since the last one, that change could be hours old, and the file stays
// unknown.
func (s *Store) NoteOwnChange(inode uint64) {
	h := &s.heard
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.followed && time.Since(time.Unix(0, h.at)) < heardJust { // at is 0 before whole
		h.noteOwnLocked(inode)
	}
}

func (h *lastHeard) noteOwnLocked(inode uint64) {
	if inode == 0 {
		return
	}
	if h.own == nil {
		h.own = map[uint64]int64{}
	}
	h.own[inode], h.ownNew = time.Now().UnixNano(), true
}

// Followed reports whether this store is following a live server feed.
func (s *Store) Followed() bool {
	h := &s.heard
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.followed
}

// OpenedAt reports when this process opened the store and loaded persisted rows
// from SQLite. Zero for uninitialized stores.
func (s *Store) OpenedAt() time.Time {
	if s == nil {
		return time.Time{}
	}
	return s.openedAt
}

// HeardUntil is up to when this Mac heard of changes to the file inode. since is when the
// link went.
func (s *Store) HeardUntil(inode uint64, since time.Time) time.Time {
	h := &s.heard
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.followed {
		return since
	}
	at := h.earlier
	if h.whole {
		at = h.at
	}
	if at = max(at, h.own[inode]); at < since.UnixNano() {
		return time.Unix(0, at)
	}
	return since
}

// noteHeard is Store.NoteHeard for a time at which the link was there. Offline mode can be
// on while the link is not gone: the saves of that time go by its beginning, and so
// must those after a restart.
func (rc *RedisClient) noteHeard(at time.Time) {
	switch {
	case rc.store == nil:
	case pin.IsOffline():
		rc.store.SaveHeard()
	default:
		rc.store.NoteHeard(at)
	}
}
