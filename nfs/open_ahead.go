package nfs

import (
	"context"
	"os"
	"path"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// Open ahead. A program that walks a folder and reads the start of each file
// (Finder when it first shows a folder, an editor that imports or relinks a
// bin) sends one READ per file, one after the other. NFSv3 has no OPEN, so
// each first READ of a file opens it on the volume: a lookup, an open and a
// release through the mount, each with its own round trips to the metadata
// server. That open, not the bytes, is most of such a READ (replay on Linux,
// 5,000 files of 9 bytes, volume cache warm: 1.2 ms of 1.8 ms), and the walk
// pays it 5,000 times in a row.
//
// When the first opens of a folder's files come in the folder's listing
// order, the server opens the next files before they are asked for, several
// at a time, and reads their first bytes. The handles go to the read pool
// that every READ uses, and are released at once: the READ that follows finds
// the handle there, as it does for a file that was read a moment ago.
//
// Nothing here answers a client. A file opened ahead is in the state of a
// file the client itself read a moment ago, and every rule about such a file
// (a teammate's change drops the handle, a save takes the read away from the
// volume) applies to it unchanged. A handle that the client does not use
// within openAheadKeep is closed again, so a file nobody read is opened anew,
// by its name, when it is read at last. The work is bounded: at most
// openAheadMost files ahead of the client, openAheadWorkers at a time, never
// offline and never on a slow or metered link. JM_OPEN_AHEAD=0 turns it off.
var openAheadOff = os.Getenv("JM_OPEN_AHEAD") == "0"

const (
	openAheadStart   = 3                      // first opens in listing order, in a row, before any open ahead
	openAheadFirst   = 8                      // files opened ahead of the client at first
	openAheadMost    = 96                     // and at most; the read pool holds 512 handles
	openAheadWorkers = 8                      // opens in flight
	openAheadHead    = 64 << 10               // bytes read of each file opened ahead
	openAheadGap     = 500 * time.Millisecond // a pause this long ends the walk
	openAheadOrder   = 5 * time.Second        // the listing order is read again after this time
	openAheadSlack   = 8                      // a client with several readers sends near names out of order
	openAheadKeep    = 10 * time.Second       // an unused handle opened ahead lives this long
)

type aheadOpenKey struct{}

// openAheadOpens counts files opened ahead, openAheadReads those whose first
// bytes were read too, openAheadDrops the handles that nobody used (tests and
// diagnostics).
var openAheadOpens, openAheadReads, openAheadDrops atomic.Int64

type aheadHandle struct {
	ino uint64
	at  time.Time // after the open-ahead gave its lease back
}

type openAhead struct {
	h     *JuiceMountHandler
	last  atomic.Pointer[string] // the last file noted: a READ of the same file costs one compare
	notes chan string
	jobs  chan string
	stop  chan struct{}
	once  sync.Once
	wg    sync.WaitGroup

	keptMu sync.Mutex
	kept   []aheadHandle // oldest first

	// Owned by follow's goroutine.
	dir     string
	names   []string       // the folder's files, in the order a READDIR gives
	index   map[string]int // name -> place in names
	listed  time.Time
	lastIdx int
	lastAt  time.Time
	run     int
	upto    int // files up to here are opened, or their opens are queued
}

func newOpenAhead(h *JuiceMountHandler) *openAhead {
	return &openAhead{h: h, notes: make(chan string, 256), jobs: make(chan string, 2*openAheadMost), stop: make(chan struct{})}
}

// note is called for every read handle a READ takes from the pool. It must
// cost next to nothing: a clip that plays takes hundreds of handles a second.
func (a *openAhead) note(rel string) {
	if a == nil || openAheadOff {
		return
	}
	if p := a.last.Load(); p != nil && *p == rel {
		return
	}
	a.last.Store(&rel)
	a.once.Do(a.start)
	select {
	case a.notes <- rel:
	default: // behind: this file is not counted, and the walk may lose its run
	}
}

func (a *openAhead) start() {
	a.wg.Add(1 + openAheadWorkers)
	go func() {
		defer a.wg.Done()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-a.stop:
				return
			case rel := <-a.notes:
				a.follow(rel, time.Now())
			case now := <-tick.C:
				a.sweep(now)
			}
		}
	}()
	for range openAheadWorkers {
		go func() {
			defer a.wg.Done()
			for {
				select {
				case <-a.stop:
					return
				case rel := <-a.jobs:
					a.open(rel)
				}
			}
		}()
	}
}

// end stops the workers and waits for them, at most for deadline.
func (a *openAhead) end(deadline time.Duration) bool {
	if a == nil {
		return true
	}
	a.once.Do(func() {}) // no start after this
	select {
	case <-a.stop:
	default:
		close(a.stop)
	}
	done := make(chan struct{})
	go func() { a.wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(deadline):
		return false
	}
}

// sweep closes the handles opened ahead more than openAheadKeep ago that
// nobody used since.
func (a *openAhead) sweep(now time.Time) {
	a.keptMu.Lock()
	n := 0
	for n < len(a.kept) && now.Sub(a.kept[n].at) >= openAheadKeep {
		n++
	}
	old := append([]aheadHandle(nil), a.kept[:n]...)
	a.kept = a.kept[n:]
	a.keptMu.Unlock()
	for _, k := range old {
		if a.h.reads.dropUnused(k.ino, k.at) {
			openAheadDrops.Add(1)
		}
	}
}

// allowed is the policy of all speculative work for a folder: a fast or
// medium link, and online.
func (a *openAhead) allowed() bool {
	return !pin.IsOffline() && allowSpeculativeDirectoryWarm(netprofile.Default().Class()) &&
		!a.h.testRefuseFUSEContentReads && a.h.reads != nil
}

// follow notes that the client took the read handle of rel, and queues the
// opens of the files after it once the client walks the folder in order.
func (a *openAhead) follow(rel string, now time.Time) {
	dir, base := path.Dir(rel), path.Base(rel)
	if cacheableMetaName(base) {
		return // "._" files and .DS_Store have their own cache, and do not end a walk
	}
	if !a.allowed() {
		a.run = 0
		return
	}
	if _, known := a.index[base]; dir != a.dir || !known || now.Sub(a.listed) > openAheadOrder {
		if dir != a.dir {
			a.run, a.lastIdx, a.upto = 0, -1-openAheadSlack, 0
		}
		last := ""
		if a.lastIdx >= 0 && a.lastIdx < len(a.names) {
			last = a.names[a.lastIdx]
		}
		a.order(dir, now)
		// The folder may have changed: find the place of the last file again,
		// and queue from the current file on.
		if i, ok := a.index[last]; ok && last != "" {
			a.lastIdx = i
		}
		a.upto = 0
	}
	idx, ok := a.index[base]
	if !ok {
		return
	}
	switch {
	case now.Sub(a.lastAt) > openAheadGap || idx > a.lastIdx+openAheadSlack || idx < a.lastIdx-openAheadSlack:
		a.run, a.upto = 1, 0 // a new walk, or no walk
	case idx > a.lastIdx:
		a.run++
	default:
		// A near name out of order: neither a step nor an end.
	}
	a.lastIdx, a.lastAt = max(a.lastIdx, idx), now
	if a.run == 1 {
		a.lastIdx = idx
	}
	if a.run < openAheadStart {
		return
	}
	lead := openAheadFirst << min(a.run-openAheadStart, 8)
	to := min(a.lastIdx+1+min(lead, openAheadMost), len(a.names))
	for i := max(a.upto, a.lastIdx+1); i < to; i++ {
		select {
		case a.jobs <- path.Join(dir, a.names[i]):
			a.upto = i + 1
		default:
			return // the workers are behind; the next note tries again from here
		}
	}
}

// order reads the folder's files in the order a READDIR gives them.
func (a *openAhead) order(dir string, now time.Time) {
	a.dir, a.listed, a.names, a.index = dir, now, a.names[:0], map[string]int{}
	children, err := a.h.store.ListChildrenForReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range children {
		if e != nil && !e.IsDir && e.Mode.IsRegular() && !cacheableMetaName(e.Name) {
			a.names = append(a.names, e.Name)
		}
	}
	sort.Strings(a.names)
	for i, name := range a.names {
		a.index[name] = i
	}
}

// open opens one file ahead of the client and reads its first bytes. It
// leaves out every file whose READ would not go to the volume, or should not.
func (a *openAhead) open(rel string) {
	h := a.h
	if !a.allowed() || h.cacheBackendError() != nil {
		return
	}
	e := h.store.LookupByPath(rel)
	if e == nil || e.IsDir || !e.Mode.IsRegular() || e.LocalOnly || syntheticInode(e.Inode) || h.hasActiveWriter(rel) {
		return
	}
	if spool := h.spool.Load(); spool != nil {
		// A save that waits, is written or is kept apart is read from the
		// spool, and the volume has the former version or nothing.
		if _, active := spool.LookupActive(rel); active || spool.KeepsName(rel) || spool.conflictRead(rel) != nil {
			return
		}
	}
	ref := readRefOf(h.contentInode(e), rel)
	if h.reads.pooled(ref.Ino) {
		return // the client, or an earlier pass, opened it
	}
	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), aheadOpenKey{}, true), readOpenTimeout())
	defer cancel()
	lease, err := h.reads.acquireCtx(ctx, ref)
	if err != nil {
		return // the READ itself will open it, and report what is wrong
	}
	openAheadOpens.Add(1)
	// The first bytes, on a fast link only: juicefs fetches a whole block for
	// them, which a client that reads this file next fetches in any case.
	if n := min(e.Size, openAheadHead); n > 0 && netprofile.Default().Class() == netprofile.ClassFast {
		if own := lease.Retain(); own != nil {
			// A read that passes its bound goes on with its own reference of
			// the handle and its own buffer.
			openAheadReads.Add(1)
			read, unused := leasedRead(own)
			_, _, _ = readAtCallBounded(read, make([]byte, n), 0, fuseReadTimeout(), nil)
			unused()
		}
	}
	ino := lease.Ino()
	lease.Release()
	a.keptMu.Lock()
	a.kept = append(a.kept, aheadHandle{ino, time.Now()})
	a.keptMu.Unlock()
}
