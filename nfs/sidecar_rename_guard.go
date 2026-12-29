package nfs

import (
	"path"
	"strings"
	"sync"
	"time"
)

// macOS XNU's vn_rename (bsd/vfs/kpi_vfs.c) removes a target's "._" AppleDouble
// sidecar whenever the rename source has no "._" sidecar of its own. That
// cleanup is right for atomic overwrites of a tagged file by an untagged
// temporary file, but because directory listings emit "._x" before "x" (so
// recursive deletes unlink "._x" before XNU auto-deletes it with "x"), a
// list-order rename loop moves "src/._x" to "dst/._x" first and then moves
// "src/x" to "dst/x". Because "src/._x" is already gone when "src/x" moves,
// XNU synchronously issues a follow-up REMOVE of "dst/._x" inside rename(2),
// which would silently destroy the sidecar that was just moved.
//
// sidecarRenameGuard correlates that exact two-step sequence:
//  1. RENAME src/._x -> dst/._x while src/x still exists records {src/x, dst/x}
//     together with dst/._x's current inode (TTL 60 s).
//  2. RENAME src/x -> dst/x consumes that record, verifies dst/._x still refers
//     to the same file, and arms a one-shot protection on dst/._x (TTL 5 s).
//  3. The immediate follow-up REMOVE dst/._x (never RMDIR) verifies the same
//     file identity and that dst/x still exists, consumes the one-shot guard,
//     and returns success without deleting dst/._x.
//
// Other operations stay untouched:
//   - Atomic overwrite of tagged dst/x by untagged src/x never ran step 1, so
//     stale dst/._x is still deleted.
//   - Explicit unlink / removexattr / rmtree of dst/._x after rename(2) returns
//     runs after XNU has consumed the one-shot guard, so dst/._x is deleted.
//   - Deleting or overwriting dst/._x before step 2 clears the correlation.
const (
	sidecarMoveTTL    = 60 * time.Second
	sidecarProtectTTL = 5 * time.Second
	sidecarGuardCap   = 4096
)

type sidecarMoveKey struct {
	oldPrincipal string
	newPrincipal string
}

type movedSidecarRecord struct {
	dstSidecar string
	inode      uint64
	expiresAt  time.Time
}

type protectedSidecarRecord struct {
	inode     uint64
	expiresAt time.Time
}

type sidecarRenameGuard struct {
	mu      sync.Mutex
	nowFunc func() time.Time // nil uses time.Now; tests may override
	moved   map[sidecarMoveKey]movedSidecarRecord
	protect map[string]protectedSidecarRecord
}

func (g *sidecarRenameGuard) now() time.Time {
	if g.nowFunc != nil {
		return g.nowFunc()
	}
	return time.Now()
}

func cleanGuardPath(p string) string {
	p = strings.TrimPrefix(p, "/")
	if p == "" || p == "." {
		return ""
	}
	return path.Clean(p)
}

// sidecarPrincipalPath maps "dir/._name" -> "dir/name" (or "._name" -> "name").
// Matches XNU's AppleDouble naming rules: rejects "._", "._.", "._..", and
// double-prefixed "._._name".
func sidecarPrincipalPath(p string) (string, bool) {
	p = cleanGuardPath(p)
	if p == "" {
		return "", false
	}
	base := path.Base(p)
	if !strings.HasPrefix(base, "._") || len(base) <= 2 {
		return "", false
	}
	principalBase := base[2:]
	if principalBase == "." || principalBase == ".." || strings.HasPrefix(principalBase, "._") {
		return "", false
	}
	return path.Join(path.Dir(p), principalBase), true
}

func sidecarPathForPrincipal(p string) (string, bool) {
	p = cleanGuardPath(p)
	if p == "" {
		return "", false
	}
	base := path.Base(p)
	if base == "." || base == ".." || base == "/" || strings.HasPrefix(base, "._") {
		return "", false
	}
	return path.Join(path.Dir(p), "._"+base), true
}

func (g *sidecarRenameGuard) clearLocked(sidecarPaths ...string) {
	for _, sp := range sidecarPaths {
		if sp == "" {
			continue
		}
		delete(g.protect, sp)
		for k, rec := range g.moved {
			if rec.dstSidecar == sp {
				delete(g.moved, k)
			}
		}
	}
}

func (g *sidecarRenameGuard) clearPrincipalLocked(principal string) {
	if principal == "" {
		return
	}
	for k := range g.moved {
		if k.oldPrincipal == principal || k.newPrincipal == principal {
			delete(g.moved, k)
		}
	}
	if sp, ok := sidecarPathForPrincipal(principal); ok {
		delete(g.protect, sp)
	}
}

func (g *sidecarRenameGuard) evictMovedLocked(now time.Time) {
	if len(g.moved) < sidecarGuardCap {
		return
	}
	for k, rec := range g.moved {
		if now.After(rec.expiresAt) {
			delete(g.moved, k)
		}
	}
	if len(g.moved) < sidecarGuardCap {
		return
	}
	var oldestKey sidecarMoveKey
	var oldestTime time.Time
	first := true
	for k, rec := range g.moved {
		if first || rec.expiresAt.Before(oldestTime) {
			oldestKey, oldestTime, first = k, rec.expiresAt, false
		}
	}
	if !first {
		delete(g.moved, oldestKey)
	}
}

func (g *sidecarRenameGuard) evictProtectLocked(now time.Time) {
	if len(g.protect) < sidecarGuardCap {
		return
	}
	for k, rec := range g.protect {
		if now.After(rec.expiresAt) {
			delete(g.protect, k)
		}
	}
	if len(g.protect) < sidecarGuardCap {
		return
	}
	var oldestKey string
	var oldestTime time.Time
	first := true
	for k, rec := range g.protect {
		if first || rec.expiresAt.Before(oldestTime) {
			oldestKey, oldestTime, first = k, rec.expiresAt, false
		}
	}
	if !first {
		delete(g.protect, oldestKey)
	}
}

func (h *JuiceMountHandler) sidecarGuardInode(rel string) uint64 {
	if rel == "" {
		return 0
	}
	if h.store != nil {
		if e := h.store.LookupByPath(rel); e != nil && e.Inode != 0 {
			return e.Inode
		}
	}
	if spool := h.spool.Load(); spool != nil {
		if active, ok := spool.LookupActive(rel); ok {
			return active.Inode()
		}
	}
	return 0
}

func (h *JuiceMountHandler) sidecarGuardExists(rel string) bool {
	if rel == "" {
		return false
	}
	if h.store != nil && h.store.LookupByPath(rel) != nil {
		return true
	}
	if spool := h.spool.Load(); spool != nil {
		if spool.HasPending(rel) {
			return true
		}
		if _, ok := spool.pendingDir(rel); ok {
			return true
		}
	}
	return false
}

func (h *JuiceMountHandler) sidecarGuardSameFile(a, b uint64) bool {
	if a == 0 || b == 0 {
		return false
	}
	if a == b {
		return true
	}
	return h.store != nil && h.store.SameFile(a, b)
}

// noteRenameForSidecarGuard updates the two-step sidecar-before-principal
// rename correlation after a successful RENAME oldpath -> newpath.
func (h *JuiceMountHandler) noteRenameForSidecarGuard(oldpath, newpath string) {
	oldClean := cleanGuardPath(oldpath)
	newClean := cleanGuardPath(newpath)
	if oldClean == "" || newClean == "" || oldClean == newClean {
		return
	}

	g := &h.sidecarRename
	now := g.now()
	oldP, oldIsSidecar := sidecarPrincipalPath(oldClean)
	newP, newIsSidecar := sidecarPrincipalPath(newClean)

	switch {
	case oldIsSidecar && newIsSidecar:
		principalExists := h.sidecarGuardExists(oldP)
		dstIno := h.sidecarGuardInode(newClean)
		g.mu.Lock()
		g.clearLocked(oldClean, newClean)
		if principalExists && dstIno != 0 {
			if g.moved == nil {
				g.moved = make(map[sidecarMoveKey]movedSidecarRecord)
			}
			g.evictMovedLocked(now)
			g.moved[sidecarMoveKey{oldPrincipal: oldP, newPrincipal: newP}] = movedSidecarRecord{
				dstSidecar: newClean,
				inode:      dstIno,
				expiresAt:  now.Add(sidecarMoveTTL),
			}
		}
		g.mu.Unlock()

	case !oldIsSidecar && !newIsSidecar:
		key := sidecarMoveKey{oldPrincipal: oldClean, newPrincipal: newClean}
		g.mu.Lock()
		rec, ok := g.moved[key]
		if ok {
			delete(g.moved, key)
		}
		// Any stale protection for the old principal's sidecar is no longer valid.
		if oldSidecar, hasOld := sidecarPathForPrincipal(oldClean); hasOld {
			delete(g.protect, oldSidecar)
		}
		g.mu.Unlock()

		if !ok || now.After(rec.expiresAt) {
			return
		}
		curIno := h.sidecarGuardInode(rec.dstSidecar)
		if !h.sidecarGuardSameFile(rec.inode, curIno) {
			return
		}
		g.mu.Lock()
		if g.protect == nil {
			g.protect = make(map[string]protectedSidecarRecord)
		}
		g.evictProtectLocked(now)
		g.protect[rec.dstSidecar] = protectedSidecarRecord{
			inode:     curIno,
			expiresAt: now.Add(sidecarProtectTTL),
		}
		g.mu.Unlock()

	default:
		g.mu.Lock()
		g.clearLocked(oldClean, newClean)
		g.mu.Unlock()
	}
}

// preserveMovedSidecarOnRemove returns true (consuming the one-shot guard) when
// filename is a "._" sidecar just moved ahead of its principal in a list-order
// rename loop and XNU is now issuing its synchronous vn_rename target-sidecar
// cleanup REMOVE.
func (h *JuiceMountHandler) preserveMovedSidecarOnRemove(filename string) bool {
	clean := cleanGuardPath(filename)
	principal, ok := sidecarPrincipalPath(clean)
	if !ok {
		return false
	}

	g := &h.sidecarRename
	now := g.now()

	g.mu.Lock()
	rec, armed := g.protect[clean]
	if armed && now.After(rec.expiresAt) {
		delete(g.protect, clean)
		armed = false
	}
	g.mu.Unlock()
	if !armed {
		return false
	}

	curIno := h.sidecarGuardInode(clean)
	principalExists := h.sidecarGuardExists(principal)
	same := h.sidecarGuardSameFile(rec.inode, curIno)

	g.mu.Lock()
	cur, stillArmed := g.protect[clean]
	if stillArmed && cur == rec {
		delete(g.protect, clean)
	}
	g.mu.Unlock()

	return stillArmed && cur == rec && principalExists && same
}

// noteRemoveForSidecarGuard clears any stale move correlation or protection
// after a real REMOVE/RMDIR of filename completes.
func (h *JuiceMountHandler) noteRemoveForSidecarGuard(filename string) {
	clean := cleanGuardPath(filename)
	if clean == "" {
		return
	}
	g := &h.sidecarRename
	g.mu.Lock()
	if _, isSidecar := sidecarPrincipalPath(clean); isSidecar {
		g.clearLocked(clean)
	} else {
		g.clearPrincipalLocked(clean)
	}
	g.mu.Unlock()
}
