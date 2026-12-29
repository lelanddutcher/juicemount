/*
 * JuiceMount: a pin fetch gives way to a person (patch 0059).
 *
 * The app keeps pinned folders on this machine by a fetch in the background
 * (jm_pin.go). On a far link a program can ask for something else meanwhile,
 * and that read must not share the link with the fetch.
 *
 * Before, a fetch block waited only while RANGED reads were under way
 * (patch 0020). A small file is one block and is read whole, so 500 small
 * files held nothing. And a block of 4 MiB that was on its way was never
 * stopped: on 10 Mbit/s it fills the link for 3.4 s, and a fetch that began on
 * the near link had eight of them.
 *
 * Now:
 *   - jmGiveWay counts every read of a program that waits for the object store
 *     (rSlice.ReadAt after a miss). What counts: a read of a program, whole or
 *     ranged, and the read-ahead that JuiceFS makes for it. What does not: the
 *     app's own read-ahead (PrefetchRange), the prefetcher, uploads, warmup and
 *     the fetches themselves.
 *   - Before a fetch block starts, and between the pieces of one that runs, the
 *     fetch stands aside while such a read is under way or ended less than
 *     jmGiveWayGrace ago. A running download is closed and keeps the bytes it
 *     has; the rest comes later with a ranged GET.
 *   - It has patience, for all fetches together: jmGiveWayMost at first. A
 *     second of standing aside costs a second, and jmGiveWayEarn seconds of
 *     downloading give one back. So beside a program that always reads a fetch
 *     takes half as long again and jmGiveWayMost, and it always ends.
 *   - A read of the block that the fetch itself downloads is served by that
 *     download: the fetch never stands aside for it, and goes on at once when
 *     one comes. The app's own read-ahead of that block does the same: a program
 *     can wait for it. And a canceled fetch still brings such a block.
 *   - Only on a far link: when the app asks for one download at a time
 *     (JMPinSetWorkers), or when a download of the fetch itself takes longer than
 *     a second. The second is needed when a laptop leaves the office while
 *     the fetch runs. Its eight downloads filled a link of 10 Mbit/s so much that
 *     the app's questions to the server got no answer. So the app did not learn
 *     that the link was slow, said "offline", and every file that was not pinned
 *     ended in an error (lab, 2026-12-28).
 *   - When the link turns out to be far, all downloads but one stop at once, and
 *     go on later, one after the other.
 *   - One moment of more than a second in the office must not leave the fetch with
 *     one download for ever. So each GET also says whether the link is near
 *     (learn): by its rate, the wait for the server included, or, for small
 *     blocks, by eight quick ones in a row. Behind a trip of 0.2 s a block of 4 MiB
 *     has at most 20 MiB/s, so a far link never looks near.
 *   - A place among the downloads belongs to the one fetch that downloads a block
 *     (jmPlace), and is taken inside the single flight. A second fetch of the same
 *     block waits without a place. It once held the only one, and the first
 *     fetch, which had left its own, waited for that: no fetch went on.
 *
 * JM_PIN_GIVE_WAY=0 brings the old rule back.
 */

package chunk

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/utils"
)

const (
	// jmGiveWayGrace: a program that opens a folder leaves gaps between two
	// reads (the open of the next file is a trip of its own).
	jmGiveWayGrace = 500 * time.Millisecond
	// jmGiveWayMost is the most patience. 500 small files on 10 Mbit/s need 40 s:
	// the last of them share the link with one download.
	jmGiveWayMost = 20 * time.Second
	// jmGiveWayEarn: so many seconds of downloading give a second of patience.
	// With 60 s and one for one, a fetch of 65 s took 185 s beside a program that
	// read one small file after the other, and that program was hardly faster: it
	// waited for the trips, not for the link (lab, 2026-12-28).
	jmGiveWayEarn = 2
	// jmGiveWayPiece is how much of a block comes between two looks.
	jmGiveWayPiece = 64 << 10
	// jmGiveWayAgain: a download that was stopped once is stopped again only
	// after this many more bytes, so each GET but the first brings some.
	jmGiveWayAgain = 1 << 20
	// jmGiveWayWorth: with less patience than this a running download is not
	// stopped. A new GET costs a trip and starts slowly, and the fetch of a
	// program that always reads would be cut into small pieces for nothing.
	jmGiveWayWorth = 5 * time.Second
	// jmGiveWayRest: a download with no more than this left goes on to its end.
	jmGiveWayRest = 128 << 10

	// jmPinSlowAfterDefault: eight blocks of 4 MiB at once in more than this are less
	// than 32 MiB/s, which the app calls a slow link, too.
	jmPinSlowAfterDefault = time.Second
	// jmPinNearRate, in bytes for each second: a GET of at least jmPinNearSize that is as
	// fast as this, the wait for its first byte included, came over a near link.
	jmPinNearRate = 30 << 20
	// jmPinNearTrip and jmPinNearCount: a small block says little about the rate. But
	// so many in a row that each took no longer than a short trip and their bytes at
	// that rate came over a near link, too.
	jmPinNearTrip  = 20 * time.Millisecond
	jmPinNearCount = 8
	jmPinNearSize  = 256 << 10
)

// jmPinSlowAfter is jmPinSlowAfterDefault. Tests make it short.
var jmPinSlowAfter = jmPinSlowAfterDefault

var jmGiveWayOn = os.Getenv("JM_PIN_GIVE_WAY") != "0"

type jmGiveWay struct {
	grace, most time.Duration

	mu      sync.Mutex
	reads   int            // of programs, that wait for the object store
	perKey  map[string]int // who waits for each block: those, and the app's read-ahead
	lastEnd time.Time      // when the last of them ended
	changed chan struct{}  // closed and replaced at each change

	patience time.Duration
	at       time.Time // up to when patience is counted
	aside    int       // fetches that stand aside
	parked   int       // fetches that left their place (back); it costs no patience
	running  int       // fetch downloads under way

	asked int  // the width that the app asked for (JMPinSetWorkers)
	slow  bool // a download of the fetch found the link slow
	quick int  // since then: small blocks in a row that came as on a near link

	writes *Controller // of blocks to the disk (jmPinWrite)
}

func newJMGiveWay() *jmGiveWay {
	return &jmGiveWay{grace: jmGiveWayGrace, most: jmGiveWayMost, patience: jmGiveWayMost, perKey: map[string]int{}, changed: make(chan struct{}), writes: NewController()}
}

func (g *jmGiveWay) signal() { // with mu held
	close(g.changed)
	g.changed = make(chan struct{})
}

// read marks a read of a program that waits for block key; call the result
// when it ends.
func (g *jmGiveWay) read(key string) (ended func()) { return g.mark(key, 1) }

// want marks the app's own read-ahead of block key. No fetch stands aside for
// it, but the fetch of this very block goes on at once: a program can wait for it.
func (g *jmGiveWay) want(key string) (ended func()) { return g.mark(key, 0) }

func (g *jmGiveWay) mark(key string, reads int) (ended func()) {
	if g == nil || !jmGiveWayOn {
		return func() {}
	}
	g.mu.Lock()
	g.reads += reads
	g.perKey[key]++
	if g.aside > 0 || g.parked > 0 {
		g.signal() // perhaps it waits for the block of a fetch that stands aside
	}
	g.mu.Unlock()
	return func() {
		g.mu.Lock()
		if g.perKey[key]--; g.perKey[key] == 0 {
			delete(g.perKey, key)
		}
		if reads > 0 {
			g.reads -= reads
			g.lastEnd = time.Now()
			if g.aside > 0 {
				g.signal()
			}
		}
		g.mu.Unlock()
	}
}

// gone is the error of ctx when the fetch of block key may end for it: not while
// somebody waits for that block.
func (g *jmGiveWay) gone(ctx context.Context, key string) error {
	err := ctx.Err()
	if err == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.perKey[key] > 0 {
		return nil
	}
	return err
}

// settle brings patience up to date. Called with mu held, before aside or
// running changes. The clock never goes back.
func (g *jmGiveWay) settle(now time.Time) {
	switch d := now.Sub(g.at); {
	case g.at.IsZero():
	case d <= 0:
		return
	case g.aside > 0:
		g.patience = max(0, g.patience-d)
	case g.running > 0:
		g.patience = min(g.most, g.patience+d/jmGiveWayEarn)
	}
	g.at = now
}

// hold is how long the fetch of block key must stand aside from now if nothing
// changes: 0 when it may go on. Called with mu held, after settle.
func (g *jmGiveWay) hold(key string, now time.Time) time.Duration {
	if g.patience <= 0 || !jmPinDownloads.one() || g.perKey[key] > 0 {
		return 0
	}
	if g.reads > 0 {
		return g.patience
	}
	if g.lastEnd.IsZero() {
		return 0
	}
	return max(0, min(g.patience, g.grace-now.Sub(g.lastEnd)))
}

// stop reports whether a running download of block key must stop now.
func (g *jmGiveWay) stop(key string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	g.settle(now)
	return g.patience >= min(jmGiveWayWorth, g.most/2) && g.hold(key, now) > 0
}

// wait stands aside as long as the fetch of block key must, and says how long
// that was. It returns at once when ctx is done.
func (g *jmGiveWay) wait(ctx context.Context, key string) time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	start := time.Now()
	g.settle(start)
	if g.hold(key, start) <= 0 {
		return 0
	}
	g.aside++
	for now := start; ctx.Err() == nil; {
		d := g.hold(key, now)
		if d <= 0 {
			break
		}
		changed := g.changed
		g.mu.Unlock()
		timer := time.NewTimer(d)
		select {
		case <-changed:
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
		g.mu.Lock()
		now = time.Now()
		g.settle(now)
	}
	g.settle(time.Now())
	g.aside--
	return time.Since(start)
}

// run marks a fetch download under way; call the result when it stops.
func (g *jmGiveWay) run() (stopped func()) {
	g.mu.Lock()
	g.settle(time.Now())
	g.running++
	g.mu.Unlock()
	return func() {
		g.mu.Lock()
		g.settle(time.Now())
		g.running--
		g.mu.Unlock()
	}
}

// JMPinSetWorkers says how many downloads of a fetch the app wants at once now:
// 1 on a slow or metered link. It holds for the fetches that run, too.
func (store *cachedStore) JMPinSetWorkers(workers int) {
	g := store.giveWay
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.asked == 1 && workers != 1 {
		g.slow = false // the app has seen the link change
	}
	g.asked = workers
	g.width()
}

// width brings the limit of all fetches up to date. Called with mu held.
func (g *jmGiveWay) width() {
	limit := jmPinMaxDownloads
	if g.asked == 1 || g.slow {
		limit = 1
	}
	jmPinDownloads.setLimit(limit)
	g.signal() // on a near link nobody stands aside
}

// found notes what a download of the fetch says about the link.
func (g *jmGiveWay) found(slow bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.slow == slow {
		return
	}
	g.slow, g.quick = slow, 0
	g.width()
	logger.Infof("pinned blocks: the link is slow: %v (the app asks for %d downloads at once)", slow, g.asked)
}

// learn notes a GET of the fetch that brought n bytes in used. After "slow" it can
// say that the link is a near one.
func (g *jmGiveWay) learn(n int, used time.Duration) {
	alone := time.Duration(float64(n) / jmPinNearRate * float64(time.Second)) // their bytes at that rate
	g.mu.Lock()
	near := false
	switch {
	case !g.slow || n <= 0:
	case n >= jmPinNearSize && used <= alone:
		near = true
	case used <= jmPinNearTrip+alone:
		g.quick++
		near = g.quick >= jmPinNearCount
	default:
		g.quick = 0
	}
	g.mu.Unlock()
	if near {
		g.found(false)
	}
}

// over gives the place of the download of block key back when there are too many
// on a slow link, and reports whether it did. A download that a read waits for
// keeps its place.
func (g *jmGiveWay) over(key string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.perKey[key] == 0 && jmPinDownloads.leaveOver()
}

// back takes a place for the download of block key, for the first time or after it
// left its own (over). Somebody who waits for this very block ends the wait: the
// download then runs beside the limit. When ctx is done it takes none.
func (g *jmGiveWay) back(ctx context.Context, key string) error {
	g.mu.Lock()
	g.parked++
	defer func() {
		g.parked--
		g.mu.Unlock()
	}()
	for {
		wanted := g.perKey[key] > 0
		if err := ctx.Err(); err != nil && !wanted {
			return err
		}
		wake, ok := jmPinDownloads.tryAcquire(wanted)
		if ok {
			return nil
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-wake:
		case <-changed:
		case <-ctx.Done():
		}
		g.mu.Lock()
	}
}

// jmPlace is the place among the downloads of the one fetch that downloads a block.
type jmPlace struct {
	g    *jmGiveWay
	key  string
	held bool
}

// take waits for a place, if this download has none.
func (p *jmPlace) take(ctx context.Context) error {
	if p.held {
		return nil
	}
	if err := p.g.back(ctx, p.key); err != nil {
		return err
	}
	p.held = true
	return nil
}

// leave gives the place back when there are too many downloads (over).
func (p *jmPlace) leave() bool {
	if p.held && p.g.over(p.key) {
		p.held = false
		return true
	}
	return false
}

func (p *jmPlace) give() {
	if p.held {
		p.held = false
		jmPinDownloads.release()
	}
}

// tryAcquire takes a place if there is one, or in any case with force. Without
// one it returns the channel that is closed at the next change.
func (l *jmLimiter) tryAcquire(force bool) (wake <-chan struct{}, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if force || l.n < l.limit {
		l.n++
		return nil, true
	}
	return l.wake, false
}

// leaveOver gives a place back when more are taken than the limit allows now,
// and reports whether it did.
func (l *jmLimiter) leaveOver() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.n <= l.limit {
		return false
	}
	l.n--
	l.signal()
	return true
}

// one reports whether the limit is one: the far link.
func (l *jmLimiter) one() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.limit == 1
}

// errJMGiveWay ends a GET that gives way to a read, errJMOnePlace one that is too
// many on a slow link and has left its place.
var (
	errJMGiveWay  = errors.New("the fetch gives way to a read")
	errJMOnePlace = errors.New("one download at a time on this link")
	// errJMPinGaveUp: the fetch that downloaded a block ended without it, because it was
	// canceled or has no room. It says nothing about the block.
	errJMPinGaveUp = errors.New("the fetch of this block ended")
)

// jmExecute is group.Execute for those who must have the block: one who joined a
// fetch that gave up downloads the block after all.
func (store *cachedStore) jmExecute(key string, fn func() (*Page, error)) (*Page, error) {
	for {
		mine := false
		block, err := store.group.Execute(key, func() (*Page, error) {
			mine = true
			return fn()
		})
		if mine || !errors.Is(err, errJMPinGaveUp) {
			return block, err
		}
		block.Release()
	}
}

// jmPinWrite writes a block to the disk, once for all fetches that have it now. Two
// writes at once use the same temporary name: one of them fails, and its fetch
// would download the block again.
func (store *cachedStore) jmPinWrite(m *cacheManager, key string, p *Page) error {
	none, err := store.giveWay.writes.Execute(key, func() (*Page, error) {
		if m.jmOnDisk(key) {
			return NewPage(nil), nil
		}
		return NewPage(nil), m.jmCacheSync(key, p)
	})
	none.Release()
	return err
}

// jmPinReady waits for a place and until no read that a person waits for is under
// way.
func (store *cachedStore) jmPinReady(ctx context.Context, place *jmPlace) error {
	if err := place.take(ctx); err != nil {
		return err
	}
	if waited := store.giveWay.wait(ctx, place.key); waited > 0 && readTimelineOn {
		readTimeline("rt jfs pin waits key=%s ms=%d", place.key, waited.Milliseconds())
	}
	return store.giveWay.gone(ctx, place.key)
}

// jmPinLoad downloads block key into p for a fetch that has a place, and gives way
// between the pieces. A block that is encrypted or compressed comes whole or not at
// all: its download is not stopped, but it learns the link like the others. With
// JM_PIN_GIVE_WAY=0 place is nil.
func (store *cachedStore) jmPinLoad(ctx context.Context, key string, p *Page, place *jmPlace) error {
	if !jmGiveWayOn {
		return store.load(key, p, false, false)
	}
	if !store.seekable || store.conf.Encrypted {
		defer store.giveWay.run()()
		slow := time.AfterFunc(jmPinSlowAfter, func() { store.giveWay.found(true) })
		defer slow.Stop()
		start := time.Now()
		err := store.load(key, p, false, false)
		if err == nil {
			store.giveWay.learn(len(p.Data), time.Since(start))
		}
		return err
	}
	if store.downLimit != nil {
		store.downLimit.Wait(int64(len(p.Data)))
	}
	got, again := 0, 0 // the bytes that are here; no stop before again
	for {
		// Before each GET: a place, and nobody who waits. A GET that must stop at
		// once would cost the person's link a trip for nothing.
		if err := store.jmPinReady(ctx, place); err != nil {
			return err
		}
		if place.leave() {
			continue
		}
		n, err := store.jmPinGet(ctx, key, p, place, got, again)
		got += n
		switch {
		case errors.Is(err, errJMOnePlace):
			if readTimelineOn {
				readTimeline("rt jfs pin left its place key=%s at=%d", key, got)
			}
		case errors.Is(err, errJMGiveWay):
			if n > 0 {
				again = min(got+jmGiveWayAgain, len(p.Data))
			}
			if readTimelineOn {
				readTimeline("rt jfs pin stopped key=%s at=%d", key, got)
			}
		default:
			return err
		}
	}
}

// jmPinGet is one GET of the rest of a block, from byte off. It returns how many
// bytes came, and errJMGiveWay when it stopped for a read. It does not stop
// before byte again. When ctx is done it ends with the next piece.
func (store *cachedStore) jmPinGet(ctx context.Context, key string, p *Page, place *jmPlace, off, again int) (int, error) {
	defer store.giveWay.run()()
	slow := time.AfterFunc(jmPinSlowAfter, func() { store.giveWay.found(true) })
	defer slow.Stop()
	var (
		reqID string
		sc    = object.DefaultStorageClass
		came  atomic.Int64
		start = time.Now()
		size  = len(p.Data)

		// A GET that ran into its time limit goes on for a moment without its
		// caller. It must not give the place back then, nor write what the caller reads.
		mu          sync.Mutex
		ended, left bool
	)
	leave := func() bool {
		mu.Lock()
		defer mu.Unlock()
		left = !ended && place.leave()
		return left
	}
	p.Acquire()
	err := utils.WithTimeout(func() error {
		defer p.Release()
		limit := int64(-1) // a whole block, with its checksum
		if off > 0 {
			limit = int64(size - off)
		}
		id, class := "", object.DefaultStorageClass
		in, err := store.storage.Get(key, int64(off), limit, object.WithRequestID(&id), object.WithStorageClass(&class))
		mu.Lock()
		if !ended {
			reqID, sc = id, class
		}
		mu.Unlock()
		if readTimelineOn {
			readTimeline("rt jfs pin get key=%s off=%d first_byte_ms=%d err=%v", key, off, time.Since(start).Milliseconds(), err)
		}
		if err != nil {
			return err
		}
		defer in.Close()
		for at := off; at < size; {
			if err := store.giveWay.gone(ctx, key); err != nil {
				return err
			}
			if size-at > jmGiveWayRest && leave() {
				return errJMOnePlace
			}
			if at >= again && size-at > jmGiveWayRest && store.giveWay.stop(key) {
				return errJMGiveWay
			}
			n, err := io.ReadFull(in, p.Data[at:min(at+jmGiveWayPiece, size)])
			at += n
			came.Add(int64(n))
			if err != nil {
				return err
			}
		}
		return nil
	}, store.getTimeout())
	mu.Lock()
	ended = true
	if left {
		err = errJMOnePlace
	}
	mu.Unlock()
	used, n := time.Since(start), int(came.Load())
	store.objectDataBytes.WithLabelValues("GET", sc).Add(float64(n))
	store.objectReqsHistogram.WithLabelValues("GET", sc).Observe(used.Seconds())
	stopped := errors.Is(err, errJMGiveWay) || errors.Is(err, errJMOnePlace)
	if err == nil || stopped {
		store.giveWay.learn(n, used)
	}
	if stopped || ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		logRequest("GET", key, "gives way ", reqID, nil, used)
		return n, err
	}
	logRequest("GET", key, "", reqID, err, used)
	if err != nil {
		store.objectReqErrors.Add(1)
		return n, err
	}
	return n, nil
}
