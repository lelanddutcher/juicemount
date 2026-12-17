package nfs

// invalidateDeferClose unmaps the handles of ino and of rel (and its subtree)
// and poisons their opens in flight, all in memory under the pool lock, then
// closes the idle ones on their own goroutine. A close is a FUSE call and the
// callers (metadata event intake, Store hooks) hold locks that must not wait
// on it. Like readHandlePool.invalidateInode plus invalidatePath, but no
// acquire after the return can lease an unmapped handle, and a handle opened
// later is never touched by the deferred close.
func (p *readHandlePool) invalidateDeferClose(ino uint64, rel string, subtree bool) {
	rel = normRel(rel)
	if p == nil || (ino == 0 && rel == "") {
		return
	}
	var toClose []ReadHandle
	p.mu.Lock()
	hit := map[uint64]bool{}
	if ino != 0 {
		hit[ino] = true
		p.unmapLocked(p.entries[ino], &toClose)
	}
	if rel != "" {
		for r, e := range p.byRel {
			if relMatches(r, rel, subtree) {
				hit[e.ino] = true
				p.unmapLocked(e, &toClose)
			}
		}
	}
	for fl := range p.activeFlights {
		if hit[fl.ino] || (ino != 0 && fl.ino == 0) || (rel != "" && relMatches(fl.rel, rel, subtree)) {
			fl.poisoned = true
		}
	}
	p.mu.Unlock()
	if len(toClose) > 0 {
		go closeHandles(toClose)
	}
}
