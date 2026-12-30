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
//     together with both src/x's inode and dst/._x's inode plus the RPC
//     principal (TTL 60 s).
//  2. RENAME src/x -> dst/x consumes that record, evicts all stale records
//     touching src/x or dst/x (including any armed protection on dst/._x),
//     verifies both the moved principal and dst/._x still refer to the same
//     files via SameFile, and arms a one-shot protection on dst/._x (TTL 2 s).
//     If the RENAME reply was lost to NFS3ERR_JUKEBOX, completedMutations
//     remembers the armed protection for completedMutationTTL (40 s) and
//     re-arms it when the client receives the replayed NFS3_OK.
//  3. The immediate follow-up REMOVE dst/._x (never RMDIR) from the same RPC
//     principal verifies the same file identity and that dst/x still exists,
//     consumes the one-shot guard, advances dst's visibility mtime, and returns
//     success without deleting dst/._x.
//
// Other operations stay untouched:
//   - Atomic overwrite of tagged dst/x by untagged src/tmp clears any prior
//     protection on dst/._x and never ran step 1, so stale dst/._x is deleted.
//   - Moving src/x elsewhere or overwriting src/x evicts moved[{src/x, dst/x}]
//     and also fails srcInode SameFile verification.
//   - Listing dst (READDIR/READDIRPLUS, e.g. shutil.rmtree(dst) after a move
//     without an XNU REMOVE) clears armed protections for dst's children so
//     subsequent deletes and RMDIR never see a lingering guard or ENOTEMPTY.
//   - Explicit unlink / removexattr / rmtree of dst/._x after rename(2) returns
//     on macOS runs after XNU has consumed the one-shot guard, so dst/._x is
//     deleted normally.
const (
	sidecarMoveTTL    = 60 * time.Second
	sidecarProtectTTL = 2 * time.Second
	sidecarGuardCap   = 4096
)

type sidecarMoveKey struct {
	oldPrincipal string
	newPrincipal string
}

type movedSidecarRecord struct {
	dstSidecar string
	srcInode   uint64
	inode      uint64
	principal  string
	expiresAt  time.Time
}

type protectedSidecarRecord struct {
	inode     uint64
	principal string
	expiresAt time.Time
}

type sidecarReplayProtect struct {
	dstSidecar    string
	principalPath string
	inode         uint64
	principal     string
	expiresAt     time.Time
}

func (r sidecarReplayProtect) active() bool {
	return r.dstSidecar != "" && r.principalPath != "" && r.inode != 0
}

type sidecarRenameGuard struct {
	mu      sync.Mutex
	nowFunc func() time.Time // nil uses time.Now; tests may override
	moved   map[sidecarMoveKey]movedSidecarRecord
	protect map[string]protectedSidecarRecord
	replay  map[completedMutationKey]sidecarReplayProtect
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

func cleanGuardDir(dir string) string {
	dir = strings.TrimPrefix(dir, "/")
	if dir == "" || dir == "." {
		return "."
	}
	return path.Clean(dir)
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

func (g *sidecarRenameGuard) clearSidecarLocked(sidecarPaths ...string) {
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
		for k, rec := range g.replay {
			if rec.dstSidecar == sp {
				delete(g.replay, k)
			}
		}
	}
}

func (g *sidecarRenameGuard) clearPrincipalLocked(principals ...string) {
	for _, principal := range principals {
		if principal == "" {
			continue
		}
		for k := range g.moved {
			if k.oldPrincipal == principal || k.newPrincipal == principal {
				delete(g.moved, k)
			}
		}
		sp, hasSidecar := sidecarPathForPrincipal(principal)
		if hasSidecar {
			delete(g.protect, sp)
		}
		for k, rec := range g.replay {
			if rec.principalPath == principal || (hasSidecar && rec.dstSidecar == sp) {
				delete(g.replay, k)
			}
		}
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

func (g *sidecarRenameGuard) evictReplayLocked(now time.Time) {
	if len(g.replay) < completedMutationCap {
		return
	}
	for k, rec := range g.replay {
		if now.After(rec.expiresAt) {
			delete(g.replay, k)
		}
	}
	if len(g.replay) < completedMutationCap {
		return
	}
	var oldestKey completedMutationKey
	var oldestTime time.Time
	first := true
	for k, rec := range g.replay {
		if first || rec.expiresAt.Before(oldestTime) {
			oldestKey, oldestTime, first = k, rec.expiresAt, false
		}
	}
	if !first {
		delete(g.replay, oldestKey)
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
// rename correlation after a successful RENAME oldpath -> newpath. When step 2
// arms protection on dst/._x, it returns the replay descriptor so a JUKEBOX
// retry can re-arm protection when the replayed NFS3_OK is delivered.
func (h *JuiceMountHandler) noteRenameForSidecarGuard(oldpath, newpath, rpcPrincipal string) sidecarReplayProtect {
	oldClean := cleanGuardPath(oldpath)
	newClean := cleanGuardPath(newpath)
	if oldClean == "" || newClean == "" || oldClean == newClean {
		return sidecarReplayProtect{}
	}

	g := &h.sidecarRename
	now := g.now()
	oldP, oldIsSidecar := sidecarPrincipalPath(oldClean)
	newP, newIsSidecar := sidecarPrincipalPath(newClean)

	switch {
	case oldIsSidecar && newIsSidecar:
		principalExists := h.sidecarGuardExists(oldP)
		srcIno := h.sidecarGuardInode(oldP)
		dstIno := h.sidecarGuardInode(newClean)
		g.mu.Lock()
		g.clearSidecarLocked(oldClean, newClean)
		if principalExists && srcIno != 0 && dstIno != 0 {
			if g.moved == nil {
				g.moved = make(map[sidecarMoveKey]movedSidecarRecord)
			}
			g.evictMovedLocked(now)
			g.moved[sidecarMoveKey{oldPrincipal: oldP, newPrincipal: newP}] = movedSidecarRecord{
				dstSidecar: newClean,
				srcInode:   srcIno,
				inode:      dstIno,
				principal:  rpcPrincipal,
				expiresAt:  now.Add(sidecarMoveTTL),
			}
		}
		g.mu.Unlock()
		return sidecarReplayProtect{}

	case !oldIsSidecar && !newIsSidecar:
		movedPrincipalIno := h.sidecarGuardInode(newClean)
		key := sidecarMoveKey{oldPrincipal: oldClean, newPrincipal: newClean}
		g.mu.Lock()
		rec, ok := g.moved[key]
		// Always evict every move correlation and armed protection touching
		// either oldClean or newClean (covers moving src/x elsewhere,
		// overwriting src/x, and atomic untagged overwrites of dst/x).
		g.clearPrincipalLocked(oldClean, newClean)
		g.mu.Unlock()

		if !ok || now.After(rec.expiresAt) || rec.principal != rpcPrincipal {
			return sidecarReplayProtect{}
		}
		if !h.sidecarGuardSameFile(rec.srcInode, movedPrincipalIno) {
			return sidecarReplayProtect{}
		}
		curIno := h.sidecarGuardInode(rec.dstSidecar)
		if !h.sidecarGuardSameFile(rec.inode, curIno) {
			return sidecarReplayProtect{}
		}
		g.mu.Lock()
		if g.protect == nil {
			g.protect = make(map[string]protectedSidecarRecord)
		}
		g.evictProtectLocked(now)
		g.protect[rec.dstSidecar] = protectedSidecarRecord{
			inode:     curIno,
			principal: rpcPrincipal,
			expiresAt: now.Add(sidecarProtectTTL),
		}
		g.mu.Unlock()
		return sidecarReplayProtect{
			dstSidecar:    rec.dstSidecar,
			principalPath: newClean,
			inode:         curIno,
			principal:     rpcPrincipal,
		}

	default:
		g.mu.Lock()
		if oldIsSidecar {
			g.clearSidecarLocked(oldClean)
		} else {
			g.clearPrincipalLocked(oldClean)
		}
		if newIsSidecar {
			g.clearSidecarLocked(newClean)
		} else {
			g.clearPrincipalLocked(newClean)
		}
		g.mu.Unlock()
		return sidecarReplayProtect{}
	}
}

// rememberSidecarGuardForReplay persists a late-completed RENAME's armed
// sidecar protection for completedMutationTTL (40 s) so when macOS resends the
// RENAME after NFS3ERR_JUKEBOX backoff (4 s..30 s), rearmSidecarGuardOnReplay
// can refresh the one-shot protection right before XNU sends REMOVE dst/._x.
func (h *JuiceMountHandler) rememberSidecarGuardForReplay(key completedMutationKey, armed sidecarReplayProtect) {
	if !armed.active() {
		return
	}
	g := &h.sidecarRename
	now := g.now()
	armed.expiresAt = now.Add(completedMutationTTL)
	g.mu.Lock()
	if g.replay == nil {
		g.replay = make(map[completedMutationKey]sidecarReplayProtect)
	}
	g.evictReplayLocked(now)
	g.replay[key] = armed
	g.mu.Unlock()
}

// rearmSidecarGuardOnReplay refreshes protection when a JUKEBOX-timed-out
// RENAME replays NFS3_OK to the client.
func (h *JuiceMountHandler) rearmSidecarGuardOnReplay(key completedMutationKey, oldpath, newpath, rpcPrincipal string) sidecarReplayProtect {
	g := &h.sidecarRename
	now := g.now()

	oldClean := cleanGuardPath(oldpath)
	newClean := cleanGuardPath(newpath)
	if oldP, ok1 := sidecarPrincipalPath(oldClean); ok1 {
		if newP, ok2 := sidecarPrincipalPath(newClean); ok2 {
			moveKey := sidecarMoveKey{oldPrincipal: oldP, newPrincipal: newP}
			g.mu.Lock()
			if rec, ok := g.moved[moveKey]; ok && rec.principal == rpcPrincipal && !now.After(rec.expiresAt) {
				rec.expiresAt = now.Add(sidecarMoveTTL)
				g.moved[moveKey] = rec
			}
			g.mu.Unlock()
			return sidecarReplayProtect{}
		}
	}

	g.mu.Lock()
	saved, ok := g.replay[key]
	if ok {
		delete(g.replay, key)
	}
	g.mu.Unlock()

	if !ok || now.After(saved.expiresAt) || saved.principal != rpcPrincipal || !saved.active() {
		return sidecarReplayProtect{}
	}
	curIno := h.sidecarGuardInode(saved.dstSidecar)
	if !h.sidecarGuardSameFile(saved.inode, curIno) || !h.sidecarGuardExists(saved.principalPath) {
		return sidecarReplayProtect{}
	}
	g.mu.Lock()
	if g.protect == nil {
		g.protect = make(map[string]protectedSidecarRecord)
	}
	g.evictProtectLocked(now)
	g.protect[saved.dstSidecar] = protectedSidecarRecord{
		inode:     curIno,
		principal: rpcPrincipal,
		expiresAt: now.Add(sidecarProtectTTL),
	}
	g.mu.Unlock()
	saved.inode = curIno
	return saved
}

// noteReadDirForSidecarGuard clears armed one-shot protections for entries
// directly inside dir. XNU's vn_rename never runs READDIR on the target folder
// between RENAME and its synchronous REMOVE dst/._x, whereas shutil.rmtree(dst)
// always lists dst first; clearing here prevents a leftover guard from ever
// swallowing rmtree's deletes or causing NFS3ERR_NOTEMPTY on non-XNU clients.
func (h *JuiceMountHandler) noteReadDirForSidecarGuard(dirname string) {
	dir := cleanGuardDir(dirname)
	g := &h.sidecarRename
	g.mu.Lock()
	for sp := range g.protect {
		if path.Dir(sp) == dir {
			delete(g.protect, sp)
		}
	}
	g.mu.Unlock()
}

// preserveMovedSidecarOnRemove returns true (consuming the one-shot guard) when
// filename is a "._" sidecar just moved ahead of its principal in a list-order
// rename loop and XNU is now issuing its synchronous vn_rename target-sidecar
// cleanup REMOVE.
func (h *JuiceMountHandler) preserveMovedSidecarOnRemove(filename, rpcPrincipal string) bool {
	clean := cleanGuardPath(filename)
	principal, ok := sidecarPrincipalPath(clean)
	if !ok {
		return false
	}

	g := &h.sidecarRename
	now := g.now()

	g.mu.Lock()
	rec, armed := g.protect[clean]
	if armed && (now.After(rec.expiresAt) || rec.principal != rpcPrincipal) {
		if now.After(rec.expiresAt) {
			delete(g.protect, clean)
		}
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

// noteRemoveForSidecarGuard clears any stale move correlation, protection, or
// replay record after a real REMOVE/RMDIR of filename completes.
func (h *JuiceMountHandler) noteRemoveForSidecarGuard(filename string) {
	clean := cleanGuardPath(filename)
	if clean == "" {
		return
	}
	g := &h.sidecarRename
	g.mu.Lock()
	if _, isSidecar := sidecarPrincipalPath(clean); isSidecar {
		g.clearSidecarLocked(clean)
	} else {
		g.clearPrincipalLocked(clean)
	}
	g.mu.Unlock()
}
