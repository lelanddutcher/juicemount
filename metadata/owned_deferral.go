package metadata

import (
	"errors"
	"path"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

var publicationRaceRequeues atomic.Int64

func notePublicationRaceRequeue() { publicationRaceRequeues.Add(1) }

// OWNED DEFERRALS (review H1/M1/M2 of #100).
//
// A background publication that meets a path a foreground mutation owns
// (foreground_owner.go) is not a failure: the owner publishes its own result
// within seconds. It must not take the failure path (scheduleAttrRetry), which
// records baseline debt, marks push DEGRADED and arms full SCANs. Instead the
// folder or file is read again after attrRetryBase through whichever push
// session is live then. The queue belongs to the client, not to a session, so
// a resubscribe does not lose it: entries with no live consumer wait and are
// re-armed when the next session wires its coalescers.

type ownedDeferralQueue struct {
	mu    sync.Mutex
	dirs  map[uint64]struct{}
	files map[uint64]struct{}
	armed bool
	races map[uint64]int // consecutive publication-race requeues per folder

	// turn: a folder read that lost a race runs alone, and on a far link every
	// folder read does. Every publication
	// outdates every read that is under way, whatever folder it is of. On a
	// far link a read takes two round trips, and a teammate who saves a few
	// files a second publishes more often than that, so the read lost each
	// time, the budget ran out, and the whole feed counted as cut.
	turn sync.RWMutex
	// refresh: a refresh of files waits for a read that has the turn alone, but
	// not while that read asks the local mount (refreshesPass).
	refresh sync.RWMutex // taken after turn
}

// takeTurn is held by a background read from its first look at the server until
// it has published. Reads run side by side, but one that lost has the turn
// alone, and on a far link the read of a folder has it from the start: there it
// would nearly always lose first. SCANs do not take part.
func (rc *RedisClient) takeTurn(dirInode uint64) (alone bool, release func()) {
	q := &rc.ownedDeferrals
	q.mu.Lock()
	lost := q.races[dirInode] > 0
	q.mu.Unlock()
	if lost || onFarLink() {
		q.turn.Lock()
		q.refresh.Lock()
		return true, func() { q.refresh.Unlock(); q.turn.Unlock() }
	}
	q.turn.RLock()
	return false, q.turn.RUnlock
}

// refreshesPass runs ask, in which a folder read asks the local mount about
// names, and lets refreshes of files go on meanwhile: a slow mount takes many
// seconds. A refresh changes the size and date of a row and no folder's names,
// so the read stays valid when nothing else was published. A row that was
// refreshed is not removed: its version moved (DeletePathsConditional).
func (rc *RedisClient) refreshesPass(token *scanBaselineToken, ask func()) {
	rc.lifecycleMu.Lock()
	before := rc.refreshPublications
	rc.lifecycleMu.Unlock()
	if token.alone {
		rc.ownedDeferrals.refresh.Unlock()
	}
	ask()
	if token.alone {
		rc.ownedDeferrals.refresh.Lock()
	}
	rc.lifecycleMu.Lock()
	defer rc.lifecycleMu.Unlock()
	if token.publication+rc.refreshPublications-before == rc.publicationGeneration {
		token.publication = rc.publicationGeneration
	}
}

// publicationRaceBudget bounds the consecutive folder re-reads after a
// concurrent background publication; past it the failure path runs.
const publicationRaceBudget = 3

// requeueAfterPublicationRace: two background publications (the attr push of
// one file and a folder's update) ran at once, and every fenced publication
// moves publicationGeneration, so the slower one fails its token check. When
// nothing else moved (same debt, session and backend: no event was lost), the
// folder is read again after attrRetryBase like an owned wait, instead of
// recording baseline debt and marking push DEGRADED. Each abroad own save
// produces one deferred attr refresh, so this race became the common case
// (review H1 of #100, second lab round). Bounded by publicationRaceBudget.
func (rc *RedisClient) requeueAfterPublicationRace(dirInode uint64, parentPath string, token scanBaselineToken, err error) bool {
	if !errors.Is(err, errScanPublicationInvalidated) {
		return false
	}
	rc.lifecycleMu.Lock()
	onlyPublication := rc.backendAdmittedLocked(token.backend) && token.debt == rc.debtGeneration &&
		token.session == rc.sessionGeneration
	rc.lifecycleMu.Unlock()
	if !onlyPublication || rc.keyspaceRequeue.Load() == nil {
		return false
	}
	q := &rc.ownedDeferrals
	q.mu.Lock()
	if q.races == nil {
		q.races = make(map[uint64]int)
	}
	q.races[dirInode]++
	n := q.races[dirInode]
	if n > publicationRaceBudget {
		delete(q.races, dirInode)
	}
	q.mu.Unlock()
	if n > publicationRaceBudget {
		return false
	}
	notePublicationRaceRequeue()
	jmlog.Info("metadata keyspace push: reconcileDir raced another publication; reading the folder again",
		"parent", parentPath, "try", n)
	rc.deferOwnedDir(dirInode)
	return true
}

func (q *ownedDeferralQueue) clearRace(dirInode uint64) {
	q.mu.Lock()
	delete(q.races, dirInode)
	q.mu.Unlock()
}

var ownedDeferralsArmed func() // test hook: called when the timer is armed

// deferOwnedDir re-reads folder inode after attrRetryBase.
func (rc *RedisClient) deferOwnedDir(inode uint64) {
	rc.ownedDeferrals.add(rc, inode, true)
}

// deferOwnedFile re-reads file inode's attributes after attrRetryBase. Without
// a live attr push it falls back to the parent folder (see fire).
func (rc *RedisClient) deferOwnedFile(inode uint64) {
	rc.ownedDeferrals.add(rc, inode, false)
}

// deferOwnedPath re-reads the folder holding p (a SCAN row or a pub/sub event
// skipped while owned).
func (rc *RedisClient) deferOwnedPath(p string) {
	parent := path.Dir(p)
	if parent == "." || parent == "/" || parent == "" {
		rc.deferOwnedDir(1)
		return
	}
	if e := rc.store.LookupByPath(parent); e != nil && e.IsDir && e.Inode != 0 {
		rc.deferOwnedDir(e.Inode)
	}
}

func (q *ownedDeferralQueue) add(rc *RedisClient, inode uint64, dir bool) {
	if inode == 0 {
		return
	}
	q.mu.Lock()
	if q.dirs == nil {
		q.dirs, q.files = make(map[uint64]struct{}), make(map[uint64]struct{})
	}
	if dir {
		q.dirs[inode] = struct{}{}
	} else {
		q.files[inode] = struct{}{}
	}
	arm := !q.armed
	q.armed = true
	q.mu.Unlock()
	if arm {
		noteOwnedDeferral()
		if ownedDeferralsArmed != nil {
			ownedDeferralsArmed()
		}
		time.AfterFunc(attrRetryBase, func() { q.fire(rc) })
	}
}

// fire hands the queued inodes to the live coalescers. With none live it
// keeps them for resumeOwnedDeferrals.
func (q *ownedDeferralQueue) fire(rc *RedisClient) {
	select {
	case <-rc.stopCh:
		return
	default:
	}
	dirFn := rc.keyspaceRequeue.Load()
	attrFn := rc.attrRequeue.Load()
	q.mu.Lock()
	q.armed = false
	if dirFn == nil {
		q.mu.Unlock()
		return // no session: resumeOwnedDeferrals re-arms
	}
	dirs, files := q.dirs, q.files
	q.dirs, q.files = make(map[uint64]struct{}), make(map[uint64]struct{})
	q.mu.Unlock()
	for inode := range files {
		// The file's own attr read runs even when its folder is queued too:
		// only that read honours the own-change mark of the Mac's own save
		// (review M1 of the second #100 review; #99's late-commit check).
		if attrFn != nil {
			(*attrFn)(inode)
			continue
		}
		// No attr push (JM_METADATA_ATTR_PUSH=0, or notify flags the
		// principal cannot set): the folder's reconcile reads its attrs.
		if e := rc.store.LookupByInode(inode); e != nil {
			parent := path.Dir(e.Path)
			if parent == "." {
				dirs[1] = struct{}{}
			} else if p := rc.store.LookupByPath(parent); p != nil && p.IsDir {
				dirs[p.Inode] = struct{}{}
			}
		}
	}
	for inode := range dirs {
		(*dirFn)(inode)
	}
}

// resumeOwnedDeferrals re-arms entries that waited for a session. Called once
// a new session has wired its coalescers.
func (rc *RedisClient) resumeOwnedDeferrals() {
	q := &rc.ownedDeferrals
	q.mu.Lock()
	pending := len(q.dirs)+len(q.files) > 0 && !q.armed
	if pending {
		q.armed = true
	}
	q.mu.Unlock()
	if pending {
		time.AfterFunc(attrRetryBase, func() { q.fire(rc) })
	}
}
