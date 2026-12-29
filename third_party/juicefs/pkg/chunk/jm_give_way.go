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
 *     one comes.
 *   - Only on a far link: when the app asks for one download at a time
 *     (JMPinSetWorkers), or when a download of the fetch itself takes longer than
 *     a second. The second is needed when a laptop leaves the office while
 *     the fetch runs. Its eight downloads filled a link of 10 Mbit/s so much that
 *     the app's questions to the server got no answer. So the app did not learn
 *     that the link was slow, said "offline", and every file that was not pinned
 *     ended in an error (lab, 2026-12-28).
 *   - When the link turns out to be far, all downloads but one stop at once, and
 *     go on later, one after the other.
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
	// jmPinNearBlock: a whole block, alone on the link, in less than this: the
	// link is a near one again. (4 MiB at 30 MiB/s take 133 ms.)
	jmPinNearBlock = 130 * time.Millisecond
	// jmPinNearSize: a smaller block says nothing about that.
	jmPinNearSize = 1 << 20
)

// jmPinSlowAfter is jmPinSlowAfterDefault. Tests make it short.
var jmPinSlowAfter = jmPinSlowAfterDefault

var jmGiveWayOn = os.Getenv("JM_PIN_GIVE_WAY") != "0"

type jmGiveWay struct {
	grace, most time.Duration

	mu      sync.Mutex
	reads   int            // of programs, that wait for the object store
	perKey  map[string]int // of those, for each block
	lastEnd time.Time      // when the last of them ended
	changed chan struct{}  // closed and replaced at each change

	patience time.Duration
	at       time.Time // up to when patience is counted
	aside    int       // fetches that stand aside
	parked   int       // fetches that left their place (back); it costs no patience
	running  int       // fetch downloads under way

	asked int  // the width that the app asked for (JMPinSetWorkers)
	slow  bool // a download of the fetch found the link slow
}

func newJMGiveWay() *jmGiveWay {
	return &jmGiveWay{grace: jmGiveWayGrace, most: jmGiveWayMost, patience: jmGiveWayMost, perKey: map[string]int{}, changed: make(chan struct{})}
}

func (g *jmGiveWay) signal() { // with mu held
	close(g.changed)
	g.changed = make(chan struct{})
}

// read marks a read of a program that waits for block key; call the result
// when it ends.
func (g *jmGiveWay) read(key string) (ended func()) {
	if g == nil || !jmGiveWayOn {
		return func() {}
	}
	g.mu.Lock()
	g.reads++
	g.perKey[key]++
	if g.aside > 0 || g.parked > 0 {
		g.signal() // perhaps it waits for the block of a fetch that stands aside
	}
	g.mu.Unlock()
	return func() {
		g.mu.Lock()
		g.reads--
		if g.perKey[key]--; g.perKey[key] == 0 {
			delete(g.perKey, key)
		}
		g.lastEnd = time.Now()
		if g.aside > 0 {
			g.signal()
		}
		g.mu.Unlock()
	}
}

// settle brings patience up to date. Called with mu held, before aside or
// running changes.
func (g *jmGiveWay) settle(now time.Time) {
	switch d := now.Sub(g.at); {
	case g.at.IsZero():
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
	now := time.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.settle(now)
	return g.patience >= min(jmGiveWayWorth, g.most/2) && g.hold(key, now) > 0
}

// wait stands aside as long as the fetch of block key must, and says how long
// that was. It returns at once when ctx is done.
func (g *jmGiveWay) wait(ctx context.Context, key string) time.Duration {
	start := time.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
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
	g.slow = slow
	g.width()
	logger.Infof("pinned blocks: the link is slow: %v (the app asks for %d downloads at once)", slow, g.asked)
}

// over gives the place of the download of block key back when there are too many
// on a slow link, and reports whether it did. A download that a read waits for
// keeps its place.
func (g *jmGiveWay) over(key string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.perKey[key] == 0 && jmPinDownloads.leaveOver()
}

// back waits until the download of block key may go on after it left its place
// (over). A read that waits for this very block ends the wait: the
// download then runs beside the limit.
func (g *jmGiveWay) back(ctx context.Context, key string) error {
	g.mu.Lock()
	g.parked++
	defer func() {
		g.parked--
		g.mu.Unlock()
	}()
	for {
		wake, ok := jmPinDownloads.tryAcquire(g.perKey[key] > 0)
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
		if err := ctx.Err(); err != nil {
			_, _ = jmPinDownloads.tryAcquire(true) // the caller gives a place back
			return err
		}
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
)

// jmPinLoad downloads block key into p for a fetch, and gives way between the
// pieces. A block that is encrypted or compressed comes whole or not at all: its
// download is not stopped.
func (store *cachedStore) jmPinLoad(ctx context.Context, key string, p *Page) error {
	if !jmGiveWayOn || !store.seekable || store.conf.Encrypted {
		defer store.giveWay.run()()
		return store.load(key, p, false, false)
	}
	if store.downLimit != nil {
		store.downLimit.Wait(int64(len(p.Data)))
	}
	got, again := 0, 0 // the bytes that are here; no stop before again
	left := false      // this download gave its place back
	for {
		if left || store.giveWay.over(key) {
			if readTimelineOn {
				readTimeline("rt jfs pin left its place key=%s at=%d", key, got)
			}
			if err := store.giveWay.back(ctx, key); err != nil {
				return err
			}
		}
		n, err := store.jmPinGet(key, p, got, again)
		got += n
		if left = errors.Is(err, errJMOnePlace); left {
			continue
		}
		if !errors.Is(err, errJMGiveWay) {
			return err
		}
		again = min(got+jmGiveWayAgain, len(p.Data))
		waited := store.giveWay.wait(ctx, key)
		if readTimelineOn {
			readTimeline("rt jfs pin stopped key=%s at=%d waited_ms=%d", key, got, waited.Milliseconds())
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// jmPinGet is one GET of the rest of a block, from byte off. It returns how many
// bytes came, and errJMGiveWay when it stopped for a read. It does not stop
// before byte again.
func (store *cachedStore) jmPinGet(key string, p *Page, off, again int) (int, error) {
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
		// caller. It must not give the place back then.
		mu          sync.Mutex
		ended, left bool
	)
	leave := func() bool {
		mu.Lock()
		defer mu.Unlock()
		left = !ended && store.giveWay.over(key)
		return left
	}
	p.Acquire()
	err := utils.WithTimeout(func() error {
		defer p.Release()
		limit := int64(-1) // a whole block, with its checksum
		if off > 0 {
			limit = int64(size - off)
		}
		in, err := store.storage.Get(key, int64(off), limit, object.WithRequestID(&reqID), object.WithStorageClass(&sc))
		if readTimelineOn {
			readTimeline("rt jfs pin get key=%s off=%d first_byte_ms=%d err=%v", key, off, time.Since(start).Milliseconds(), err)
		}
		if err != nil {
			return err
		}
		defer in.Close()
		for at := off; at < size; {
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
	if errors.Is(err, errJMGiveWay) || errors.Is(err, errJMOnePlace) {
		logRequest("GET", key, "gives way ", reqID, nil, used)
		return n, err
	}
	logRequest("GET", key, "", reqID, err, used)
	if err != nil {
		store.objectReqErrors.Add(1)
		return n, err
	}
	if off == 0 && size >= jmPinNearSize && used < jmPinNearBlock {
		store.giveWay.found(false)
	}
	return n, nil
}
