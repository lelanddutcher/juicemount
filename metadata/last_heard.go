package metadata

import (
	"strconv"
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
// package nfs). While the app runs, "last heard" is when the link went. An app that
// starts without a link has heard nothing itself: it goes by what the run before it
// wrote down here.
//
// The time is when a question was sent that the feed has answered. The answers come in
// the order of the changes, so no earlier change is missing. Without a feed it is when
// the last complete SCAN began. It is written once in heardEvery, and when the link goes
// or the app stops, without a flush of its own. So after a kill or a power cut it can be
// a minute old, or older. That is the safe side: a file that changed in between, also by
// this Mac's own upload, is taken for a teammate's, and both versions stay.
//
// It is this Mac's clock, as OfflineSince is. The change times that it is compared with
// come from the clock of the Mac that made the change. A time that lies ahead at the start
// says that the clock was set, and then nothing is known.

const metaKeyLastHeard = "last_heard_ns"

const (
	heardEvery = time.Minute
	// scanLongest is more than a SCAN can take (scanContextTimeout). Versions without
	// metaKeyLastHeard only wrote down when their last SCAN ended.
	scanLongest = 10 * time.Minute
	// neverHeard is before every change of a file.
	neverHeard = int64(1)
)

type lastHeard struct {
	mu sync.Mutex
	// earlier is up to when the runs before this one heard. It counts from follow on
	// until this run has heard of every change itself (whole).
	earlier         int64
	followed, whole bool
	at, saved       int64
	savedAt         time.Time // with Go's own clock, which nobody sets
	// uploaded are files that this run sent before whole: it knows these versions.
	uploaded map[uint64]struct{}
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
	h.followed, h.earlier = true, s.heardBefore(time.Now())
}

// heardBefore reads what the last run wrote down.
func (s *Store) heardBefore(now time.Time) int64 {
	read := func(key string) int64 {
		raw, ok, err := s.GetMeta(key)
		if err != nil || !ok {
			return 0
		}
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return 0
		}
		return v
	}
	at := read(metaKeyLastHeard)
	if at <= 0 {
		if sec := read(metaKeyLastSyncTime); sec > 0 && sec < 1<<33 {
			at = time.Unix(sec, 0).Add(-scanLongest).UnixNano()
		}
	}
	if at > now.UnixNano() {
		jmlog.Warn("this Mac's clock was set back since the app last heard from the server; saves without a link are kept beside the server's files",
			"last_heard", time.Unix(0, at).UTC().Format(time.RFC3339))
		return neverHeard
	}
	return max(at, neverHeard)
}

// NoteHeard records that this Mac has heard of every change that was made before at.
func (s *Store) NoteHeard(at time.Time) {
	h := &s.heard
	h.mu.Lock()
	h.whole, h.at, h.uploaded = true, at.UnixNano(), nil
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
	at, done := h.at, h.at == h.saved
	h.mu.Unlock()
	if done {
		return
	}
	if err := s.SetMeta(metaKeyLastHeard, strconv.FormatInt(at, 10)); err != nil {
		jmlog.Warn("cannot write down when the server was last heard", "error", err.Error())
		return
	}
	h.mu.Lock()
	h.saved, h.savedAt = at, time.Now()
	h.mu.Unlock()
}

// NoteUploaded records that the server's file inode is as this run of the app sent it.
func (s *Store) NoteUploaded(inode uint64) {
	h := &s.heard
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.followed || h.whole {
		return
	}
	if h.uploaded == nil {
		h.uploaded = map[uint64]struct{}{}
	}
	h.uploaded[inode] = struct{}{}
}

// HeardUntil is up to when this Mac heard of changes to the file inode. since is when the
// link went.
func (s *Store) HeardUntil(inode uint64, since time.Time) time.Time {
	h := &s.heard
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ours := h.uploaded[inode]; ours || h.whole || !h.followed {
		return since
	}
	if at := time.Unix(0, h.earlier); at.Before(since) {
		return at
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
