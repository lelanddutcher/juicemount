package chunk

import (
	"container/list"
	"os"
	"sync"
	"sync/atomic"
)

// jmFDCacheCap bounds the number of open read-only cached block file
// descriptors retained per cacheStore so repeated sub-reads of warm blocks
// avoid per-read open/fstat/close overhead without leaking descriptors.
const jmFDCacheCap = 64

type jmFDEntry struct {
	key       string
	wantLevel string
	cf        *cacheFile
	elem      *list.Element
	refs      int
	evicted   bool
}

type jmFDLRU struct {
	mu      sync.Mutex
	cap     int
	entries map[string]*jmFDEntry
	lru     *list.List
	seq     uint64
	closed  bool
}

func newJMFDLRU(capacity int) *jmFDLRU {
	return &jmFDLRU{
		cap:     capacity,
		entries: make(map[string]*jmFDEntry, capacity),
		lru:     list.New(),
	}
}

type jmPooledCacheFile struct {
	pool   *jmFDLRU
	entry  *jmFDEntry
	closed atomic.Bool
}

func (f *jmPooledCacheFile) ReadAt(p []byte, off int64) (int, error) {
	if f.closed.Load() {
		return 0, os.ErrClosed
	}
	return f.entry.cf.ReadAt(p, off)
}

func (f *jmPooledCacheFile) Close() error {
	if !f.closed.CompareAndSwap(false, true) {
		return nil
	}
	e := f.entry
	if f.pool == nil {
		return e.cf.Close()
	}
	var toClose *cacheFile
	f.pool.mu.Lock()
	e.refs--
	if e.refs == 0 && e.evicted {
		toClose = e.cf
	}
	f.pool.mu.Unlock()
	if toClose != nil {
		return toClose.Close()
	}
	return nil
}

// detachLocked removes e from the LRU and marks it evicted. If no leases are
// held, it returns e.cf so the caller closes it after releasing l.mu.
func (l *jmFDLRU) detachLocked(e *jmFDEntry) *cacheFile {
	delete(l.entries, e.key)
	if e.elem != nil {
		l.lru.Remove(e.elem)
		e.elem = nil
	}
	e.evicted = true
	if e.refs == 0 {
		return e.cf
	}
	return nil
}

func (l *jmFDLRU) get(key, wantLevel string) (*jmPooledCacheFile, uint64) {
	if l == nil {
		return nil, 0
	}
	var toClose *cacheFile
	l.mu.Lock()
	if l.closed {
		seq := l.seq
		l.mu.Unlock()
		return nil, seq
	}
	if e, ok := l.entries[key]; ok {
		if e.wantLevel == wantLevel {
			l.lru.MoveToFront(e.elem)
			e.refs++
			l.mu.Unlock()
			return &jmPooledCacheFile{pool: l, entry: e}, 0
		}
		toClose = l.detachLocked(e)
		l.seq++
	}
	seq := l.seq
	l.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
	return nil, seq
}

func (l *jmFDLRU) put(key, wantLevel string, cf *cacheFile, seq uint64) *jmPooledCacheFile {
	if l == nil {
		return &jmPooledCacheFile{entry: &jmFDEntry{cf: cf, refs: 1, evicted: true}}
	}
	var toClose []*cacheFile
	l.mu.Lock()
	if l.closed || l.seq != seq || l.cap <= 0 {
		l.mu.Unlock()
		return &jmPooledCacheFile{entry: &jmFDEntry{cf: cf, refs: 1, evicted: true}}
	}
	if existing, ok := l.entries[key]; ok {
		if existing.wantLevel == wantLevel {
			l.lru.MoveToFront(existing.elem)
			existing.refs++
			l.mu.Unlock()
			_ = cf.Close()
			return &jmPooledCacheFile{pool: l, entry: existing}
		}
		if c := l.detachLocked(existing); c != nil {
			toClose = append(toClose, c)
		}
	}
	for l.lru.Len() >= l.cap {
		back := l.lru.Back()
		if back == nil {
			break
		}
		if c := l.detachLocked(back.Value.(*jmFDEntry)); c != nil {
			toClose = append(toClose, c)
		}
	}
	e := &jmFDEntry{key: key, wantLevel: wantLevel, cf: cf, refs: 1}
	e.elem = l.lru.PushFront(e)
	l.entries[key] = e
	l.mu.Unlock()
	for _, c := range toClose {
		_ = c.Close()
	}
	return &jmPooledCacheFile{pool: l, entry: e}
}

func (l *jmFDLRU) evict(keys ...string) {
	if l == nil || len(keys) == 0 {
		return
	}
	var toClose []*cacheFile
	l.mu.Lock()
	l.seq++
	for _, key := range keys {
		if e, ok := l.entries[key]; ok {
			if c := l.detachLocked(e); c != nil {
				toClose = append(toClose, c)
			}
		}
	}
	l.mu.Unlock()
	for _, c := range toClose {
		_ = c.Close()
	}
}

func (l *jmFDLRU) closeAll() {
	if l == nil {
		return
	}
	var toClose []*cacheFile
	l.mu.Lock()
	l.closed = true
	l.seq++
	for _, e := range l.entries {
		if c := l.detachLocked(e); c != nil {
			toClose = append(toClose, c)
		}
	}
	l.mu.Unlock()
	for _, c := range toClose {
		_ = c.Close()
	}
}
