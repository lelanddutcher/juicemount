package nfs

// pin_follow.go: keeps pinned folders and files pinned and ready when a
// teammate (or this client) renames the folder or an ancestor above it.
//
// Each pinned root records its backend inode in pinned_roots (pin.Store).
// When a rename arrives via the metadata feed (SetOnPeerSubtreeMoved /
// SetOnSubtreeRenamed) or is discovered after an offline window / restart
// (ReconcileRenamedPins via Store.OwnerOf or RedisClient.WhereIsFolder), the
// pin store atomically relocates the rows while keeping pin_inode intact so
// cached blocks and mappings are never dropped. Already-Ready pins whose
// in-memory ResidentToken is still valid are fast-reproved against Redis in
// batched round trips and re-admitted without re-downloading or re-hashing
// any bytes; all other moved entries wake the prefetcher immediately.

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"path"
	"strings"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

const (
	maxQueuedPinMoves       = 256
	pinFollowWhereTimeout   = 10 * time.Second
	pinFollowReproveTimeout = 10 * time.Second
)

type pinSubtreeMoveEvent struct {
	oldDir string
	newDir string
}

func pathWithinRel(p, dir string) bool {
	return p == dir || (len(p) > len(dir) && p[len(dir)] == '/' && p[:len(dir)] == dir)
}

func rebaseRelPath(p, oldDir, newDir string) string {
	if p == oldDir {
		return newDir
	}
	if len(p) > len(oldDir) && p[len(oldDir)] == '/' && p[:len(oldDir)] == oldDir {
		return newDir + p[len(oldDir):]
	}
	return p
}

// noteRootSuspect marks rootPath so the next ReconcileRenamedPins verifies its
// backend inode location with the server even if the local mirror still shows
// the stale pre-rename path (missed pub/sub event before SCAN).
func (p *OwnedPinProvider) noteRootSuspect(rootPath string) {
	if p == nil || rootPath == "" {
		return
	}
	p.moveMu.Lock()
	if p.suspectRoots == nil {
		p.suspectRoots = make(map[string]struct{})
	}
	p.suspectRoots[rootPath] = struct{}{}
	p.moveMu.Unlock()
}

func (p *OwnedPinProvider) takeSuspectRoots() map[string]struct{} {
	p.moveMu.Lock()
	out := p.suspectRoots
	p.suspectRoots = nil
	p.moveMu.Unlock()
	return out
}

// NoteSubtreeMoved queues a folder rename notification from the metadata store
// without doing SQLite or network I/O on the caller's goroutine.
func (p *OwnedPinProvider) NoteSubtreeMoved(oldDir, newDir string) {
	if p == nil || oldDir == "" || newDir == "" || oldDir == newDir {
		return
	}
	p.moveMu.Lock()
	if len(p.moves) >= maxQueuedPinMoves {
		p.rescanNeeded = true
	} else {
		p.moves = append(p.moves, pinSubtreeMoveEvent{oldDir: oldDir, newDir: newDir})
	}
	p.moveMu.Unlock()
	if p.moveNotify != nil {
		select {
		case p.moveNotify <- struct{}{}:
		default:
		}
	}
}

// MoveEvents returns the wakeup channel signalled when a folder rename is
// queued for pin reconciliation (pin.pinMoveNotifier).
func (p *OwnedPinProvider) MoveEvents() <-chan struct{} {
	if p == nil {
		return nil
	}
	return p.moveNotify
}

// DrainMovedPins processes queued folder rename notifications in arrival order.
// Returns the number of relocated entries that remain Pending for the worker.
func (p *OwnedPinProvider) DrainMovedPins(ctx context.Context) int {
	if p == nil || p.h == nil || p.pins == nil || ctx.Err() != nil {
		return 0
	}
	p.reconcileMu.Lock()
	defer p.reconcileMu.Unlock()
	return p.drainMovedLocked(ctx)
}

func (p *OwnedPinProvider) drainMovedLocked(ctx context.Context) int {
	p.moveMu.Lock()
	events := p.moves
	p.moves = nil
	rescan := p.rescanNeeded
	p.rescanNeeded = false
	p.moveMu.Unlock()

	if p.pins == nil || p.h == nil || p.pins != p.h.pinStore.Load() || ctx.Err() != nil {
		return 0
	}
	requeued := 0
	for _, ev := range events {
		if ctx.Err() != nil {
			break
		}
		requeued += p.followSubtreeEventLocked(ctx, ev.oldDir, ev.newDir)
	}
	if rescan && ctx.Err() == nil {
		requeued += p.reconcileByInodeLocked(ctx)
	}
	return requeued
}

// ReconcileRenamedPins drains queued rename events and then checks every
// tracked pinned root (and pinned file inode) against the mirror and, when
// online and missing from the mirror, against the backend server. This recovers
// renames that happened while offline, across restarts, or when a feed event
// was missed.
func (p *OwnedPinProvider) ReconcileRenamedPins(ctx context.Context) int {
	if p == nil || p.h == nil || p.pins == nil || ctx.Err() != nil {
		return 0
	}
	p.reconcileMu.Lock()
	defer p.reconcileMu.Unlock()
	requeued := p.drainMovedLocked(ctx)
	if ctx.Err() != nil || p.pins != p.h.pinStore.Load() {
		return requeued
	}
	requeued += p.reconcileByInodeLocked(ctx)
	return requeued
}

func (p *OwnedPinProvider) lookupBackendInode(rel string) uint64 {
	if p == nil || p.h == nil || p.h.store == nil || rel == "" || rel == "." {
		return 0
	}
	if ino := p.h.store.FolderNumberQuiet(rel); ino > 1 && !metadata.IsSyntheticInode(ino) {
		return ino
	}
	if ent := p.h.store.LookupByPath(rel); ent != nil && ent.Inode > 1 && !ent.LocalOnly && !metadata.IsSyntheticInode(ent.Inode) {
		return ent.Inode
	}
	return 0
}

func (p *OwnedPinProvider) recordRootInodeFromChain(pinRoot string, chain []metadata.CachePathNode) {
	if p == nil || p.pins == nil || pinRoot == "" || len(chain) == 0 {
		return
	}
	rootRel, ok := p.inMount(pinRoot)
	if !ok {
		return
	}
	for _, node := range chain {
		if node.Path == rootRel && node.Inode > 1 && !metadata.IsSyntheticInode(node.Inode) {
			_ = p.pins.EnsureRootInode(pinRoot, node.Inode)
			return
		}
	}
}

func (p *OwnedPinProvider) backfillRootInodes(roots []pin.RootRecord) {
	var missing map[string]int
	for i, r := range roots {
		if r.RootInode != 0 {
			continue
		}
		rel, ok := p.inMount(r.RootPath)
		if !ok {
			continue
		}
		if ino := p.lookupBackendInode(rel); ino != 0 {
			if p.pins.EnsureRootInode(r.RootPath, ino) == nil {
				roots[i].RootInode = ino
			}
			continue
		}
		if missing == nil {
			missing = make(map[string]int)
		}
		missing[r.RootPath] = i
	}
	if len(missing) == 0 {
		return
	}
	// Legacy pin DB upgraded after a teammate already renamed the folder:
	// recover the root's backend inode from any file witness under that root.
	entries, err := p.pins.All()
	if err != nil {
		return
	}
	for _, e := range entries {
		idx, need := missing[e.PinRoot]
		if !need || len(e.Authority) == 0 {
			continue
		}
		rootRel, ok := p.inMount(e.PinRoot)
		if !ok {
			delete(missing, e.PinRoot)
			continue
		}
		var w pinWitness
		if json.Unmarshal(e.Authority, &w) != nil || w.Version != 1 {
			continue
		}
		for _, node := range w.Observed.Chain {
			if node.Path == rootRel && node.Inode > 1 && !metadata.IsSyntheticInode(node.Inode) {
				if p.pins.EnsureRootInode(e.PinRoot, node.Inode) == nil {
					roots[idx].RootInode = node.Inode
				}
				delete(missing, e.PinRoot)
				break
			}
		}
		if len(missing) == 0 {
			return
		}
	}
}

func (p *OwnedPinProvider) followSubtreeEventLocked(ctx context.Context, oldDir, newDir string) int {
	oldDir = strings.Trim(path.Clean(oldDir), "/")
	newDir = strings.Trim(path.Clean(newDir), "/")
	if oldDir == "" || oldDir == "." || newDir == "" || newDir == "." || oldDir == newDir {
		return 0
	}
	if metadata.ScanFilteredPath(newDir) {
		return 0
	}
	roots, err := p.pins.TrackedRoots()
	if err != nil || len(roots) == 0 {
		return 0
	}
	p.backfillRootInodes(roots)

	oldCan := p.h.canonicalize(oldDir)
	newCan := p.h.canonicalize(newDir)

	var planned []pin.SubtreeMove
	rootMatched := false
	for _, r := range roots {
		rel, ok := p.inMount(r.RootPath)
		if !ok || !pathWithinRel(rel, oldDir) {
			continue
		}
		rootMatched = true
		if r.RootInode != 0 {
			if owner := p.h.store.OwnerOf(r.RootInode); owner != nil {
				if owner.Path == rel {
					// The tracked root's inode is still at its recorded path;
					// this rename belongs to another folder.
					continue
				}
				if metadata.ScanFilteredPath(owner.Path) {
					continue
				}
				planned = append(planned, pin.SubtreeMove{
					OldPrefix: r.RootPath,
					NewPrefix: p.h.canonicalize(owner.Path),
					RootInode: r.RootInode,
				})
				continue
			}
			if cur := p.h.store.LookupByPath(rel); cur != nil && cur.Inode == r.RootInode {
				continue
			}
		}
		newRel := rebaseRelPath(rel, oldDir, newDir)
		if metadata.ScanFilteredPath(newRel) {
			continue
		}
		ino := r.RootInode
		if ino == 0 {
			ino = p.lookupBackendInode(newRel)
		}
		planned = append(planned, pin.SubtreeMove{
			OldPrefix: r.RootPath,
			NewPrefix: p.h.canonicalize(newRel),
			RootInode: ino,
		})
	}

	// Subfolder renamed strictly inside an unchanged pinned root (e.g.
	// projects/day1 -> projects/day1-selects while /volume/projects is pinned).
	if !rootMatched {
		for _, r := range roots {
			if len(oldCan) > len(r.RootPath) && strings.HasPrefix(oldCan, r.RootPath+"/") {
				planned = append(planned, pin.SubtreeMove{
					OldPrefix: oldCan,
					NewPrefix: newCan,
				})
				break
			}
		}
	}

	if len(planned) == 0 {
		return 0
	}
	return p.applyMovesLocked(ctx, planned)
}

func (p *OwnedPinProvider) reconcileByInodeLocked(ctx context.Context) int {
	roots, err := p.pins.TrackedRoots()
	if err != nil || len(roots) == 0 {
		return 0
	}
	p.backfillRootInodes(roots)
	suspect := p.takeSuspectRoots()
	if failed, ferr := p.pins.FailedOldest(256); ferr == nil {
		for _, e := range failed {
			if e.PinRoot != "" {
				if suspect == nil {
					suspect = make(map[string]struct{})
				}
				suspect[e.PinRoot] = struct{}{}
			}
		}
	}

	var planned []pin.SubtreeMove
	for _, r := range roots {
		if r.RootInode == 0 {
			continue
		}
		rel, ok := p.inMount(r.RootPath)
		if !ok {
			continue
		}
		_, checkServer := suspect[r.RootPath]
		if cur := p.h.store.LookupByPath(rel); cur != nil && cur.Inode == r.RootInode && !checkServer {
			continue
		}
		if owner := p.h.store.OwnerOf(r.RootInode); owner != nil && owner.Path != rel {
			if !metadata.ScanFilteredPath(owner.Path) {
				planned = append(planned, pin.SubtreeMove{
					OldPrefix: r.RootPath,
					NewPrefix: p.h.canonicalize(owner.Path),
					RootInode: r.RootInode,
				})
			}
			continue
		}
		// Mirror does not yet know the moved folder's new path (e.g. feed event
		// missed while offline). Ask the metadata server by backend inode.
		if pin.IsOffline() || ctx.Err() != nil {
			continue
		}
		rc := p.h.redisClient.Load()
		if rc == nil {
			if b := p.h.cacheBinding.Load(); b != nil {
				rc = b.rc
			}
		}
		if rc == nil {
			continue
		}
		qCtx, cancel := context.WithTimeout(ctx, pinFollowWhereTimeout)
		place, werr := rc.WhereIsFolder(qCtx, r.RootInode)
		cancel()
		if werr != nil || place.Path == "" || place.Path == rel || metadata.ScanFilteredPath(place.Path) {
			continue
		}
		rc.ShowFolderAt(place)
		planned = append(planned, pin.SubtreeMove{
			OldPrefix: r.RootPath,
			NewPrefix: p.h.canonicalize(place.Path),
			RootInode: r.RootInode,
		})
	}

	requeued := 0
	if len(planned) > 0 {
		requeued += p.applyMovesLocked(ctx, planned)
	}

	// Reconcile individual pinned files whose subfolder inside an unchanged
	// pinned root was renamed while offline or without a feed event.
	entries, err := p.pins.All()
	if err != nil || len(entries) == 0 {
		return requeued
	}
	pinInodes, err := p.pins.PinInodes()
	if err != nil {
		return requeued
	}
	var fileMoves []pin.SubtreeMove
	for _, e := range entries {
		ino := pinInodes[e.Path]
		if ino == 0 && len(e.Authority) > 0 {
			var w pinWitness
			if json.Unmarshal(e.Authority, &w) == nil && w.Version == 1 {
				ino = w.Inode
			}
		}
		if ino <= 1 || metadata.IsSyntheticInode(ino) {
			continue
		}
		rel, ok := p.inMount(e.Path)
		if !ok {
			continue
		}
		if cur := p.h.store.LookupByPath(rel); cur != nil && cur.Inode == ino {
			continue
		}
		owner := p.h.store.OwnerOf(ino)
		if owner == nil || owner.IsDir || owner.Path == rel || metadata.ScanFilteredPath(owner.Path) {
			continue
		}
		newCan := p.h.canonicalize(owner.Path)
		if e.PinRoot != "" && newCan != e.PinRoot && !strings.HasPrefix(newCan, e.PinRoot+"/") {
			continue // moved outside its pinned root
		}
		fileMoves = append(fileMoves, pin.SubtreeMove{
			OldPrefix: e.Path,
			NewPrefix: newCan,
		})
	}
	if len(fileMoves) > 0 {
		requeued += p.applyMovesLocked(ctx, fileMoves)
	}
	return requeued
}

func (p *OwnedPinProvider) snapshotLiveForMoves(moves []pin.SubtreeMove) map[string]pinLiveAuthority {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if len(p.live) == 0 {
		return nil
	}
	saved := make(map[string]pinLiveAuthority)
	for key, live := range p.live {
		oldPath, _, ok := strings.Cut(key, "\x00")
		if !ok {
			continue
		}
		for _, mv := range moves {
			oldPrefix := strings.TrimRight(mv.OldPrefix, "/")
			if oldPath == oldPrefix || (len(oldPath) > len(oldPrefix) && oldPath[len(oldPrefix)] == '/' && oldPath[:len(oldPrefix)] == oldPrefix) {
				saved[key] = live
				break
			}
		}
	}
	return saved
}

func (p *OwnedPinProvider) applyMovesLocked(ctx context.Context, moves []pin.SubtreeMove) int {
	if len(moves) == 0 {
		return 0
	}
	savedLive := p.snapshotLiveForMoves(moves)
	moved, err := p.pins.MoveSubtrees(moves)
	if err != nil {
		jmlog.Warn("pin follow: move subtrees failed", "error", err.Error())
		return 0
	}
	if len(moved) == 0 {
		return 0
	}
	for _, mv := range moves {
		jmlog.Info("pin follow: pinned folder followed rename", "old", mv.OldPrefix, "new", mv.NewPrefix, "files", len(moved))
	}
	return p.reproveMoved(ctx, moved, savedLive)
}

// reproveMoved fast-reproves Ready pins whose folder moved while their bytes,
// inode, size, mtime, and in-memory cache ResidentToken remained unchanged.
// Each batch is verified against Redis via readProofs and persisted in
// cache_path_eligibility before RAM Ready admission. Any entry that cannot be
// fast-reproved stays StatusPending and is counted in the returned value so the
// caller wakes the prefetcher workers.
func (p *OwnedPinProvider) reproveMoved(ctx context.Context, moved []pin.MovedEntry, savedLive map[string]pinLiveAuthority) int {
	if len(moved) == 0 {
		return 0
	}
	b := p.h.cacheBinding.Load()
	if b == nil || b.paths == nil || b.session == nil || (b.readProofs == nil && b.readProof == nil) ||
		p.h.cacheBackendError() != nil || pin.IsOffline() || !b.beginWork() {
		return len(moved)
	}
	defer b.endWork()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(b.workCtx, cancel)()

	epoch, ready := b.session.RemoteObservation()
	binding, valid := b.session.SnapshotBinding()
	if !ready || !valid || ctx.Err() != nil {
		return len(moved)
	}
	selected := metadata.CachePathBinding{Digest: binding.Backend, FormatUUID: binding.UUID}
	r := p.h.cacheReader.Load()

	type candidate struct {
		moved    pin.MovedEntry
		oldLive  pinLiveAuthority
		newName  string
		identity metadata.CachedFileIdentity
		writerG  uint64
	}
	var candidates []candidate
	requeued := 0
	for _, m := range moved {
		if !m.WasReady || r == nil {
			requeued++
			continue
		}
		oldLive, ok := savedLive[m.OldPath+"\x00"+m.OldGeneration]
		if !ok || oldLive.reader != r || !oldLive.token.Valid() || oldLive.witness.Binding != binding ||
			oldLive.generation != m.OldGeneration || sha256.Sum256(m.OldAuthority) != oldLive.authorityDigest {
			requeued++
			continue
		}
		newName, ok := p.inMount(m.NewPath)
		if !ok || p.h.namespace.servingError(newName) != nil {
			requeued++
			continue
		}
		id, found := p.h.store.LookupCachedFileIdentity(newName)
		if !found || id.Inode != oldLive.witness.Inode || id.Size != oldLive.witness.Size || id.MtimeNS != oldLive.witness.MtimeNS {
			requeued++
			continue
		}
		if !p.noPendingWrites(newName, id.Size) {
			requeued++
			continue
		}
		writerGen, clear := p.writerSnapshot(newName)
		if !clear {
			requeued++
			continue
		}
		candidates = append(candidates, candidate{
			moved:    m,
			oldLive:  oldLive,
			newName:  newName,
			identity: id,
			writerG:  writerGen,
		})
	}

	for start := 0; start < len(candidates); start += metadata.MaxPathProofs {
		batch := candidates[start:min(start+metadata.MaxPathProofs, len(candidates))]
		batchCtx, batchCancel := context.WithTimeout(ctx, pinFollowReproveTimeout)
		names := make([]string, len(batch))
		for i, c := range batch {
			names[i] = c.newName
		}
		seen, errs := b.paths.CaptureCachePaths(batchCtx, names)
		var asked []int
		var questions []metadata.PathProofRequest
		for i, c := range batch {
			if errs[i] != nil {
				requeued++
				continue
			}
			asked = append(asked, i)
			questions = append(questions, metadata.PathProofRequest{
				Path:           c.newName,
				ExpectedInodes: seen[i].ExpectedInodes(),
			})
		}
		if len(questions) == 0 {
			batchCancel()
			continue
		}
		var answers []metadata.PathProofResult
		var qerr error
		if b.readProofs != nil {
			answers, qerr = b.readProofs(batchCtx, selected.FormatUUID, questions)
		} else {
			answers = make([]metadata.PathProofResult, len(questions))
			for i, q := range questions {
				proof, err := b.readProof(batchCtx, selected.FormatUUID, q.Path, q.ExpectedInodes)
				answers[i] = metadata.PathProofResult{Proof: proof, Err: err}
			}
		}
		if qerr != nil || len(answers) != len(questions) || !b.session.MatchesRemoteObservation(epoch) {
			batchCancel()
			requeued += len(asked)
			continue
		}
		var goodIdx []int
		var proven []metadata.ProvenCachePath
		for n, ans := range answers {
			if errors.Is(ans.Err, metadata.ErrReadProofVolume) {
				b.refuseIdentity(errors.Join(cache.ErrVolumeBinding, ans.Err))
				batchCancel()
				return requeued + (len(asked) - n) + (len(candidates) - (start + len(batch)))
			}
			obs := seen[asked[n]]
			if ans.Err != nil || !metadata.CachePathProofMatches(selected, obs, ans.Proof) {
				requeued++
				continue
			}
			goodIdx = append(goodIdx, asked[n])
			proven = append(proven, metadata.ProvenCachePath{Observed: obs, Proof: ans.Proof})
		}
		if len(proven) == 0 {
			batchCancel()
			continue
		}
		confirmErrs := b.paths.ConfirmCachePaths(batchCtx, selected, proven)
		batchCancel()
		for n, cerr := range confirmErrs {
			c := batch[goodIdx[n]]
			obs := proven[n].Observed
			if cerr != nil || !b.session.MatchesRemoteObservation(epoch) || !c.oldLive.token.Valid() || !p.noPendingWrites(c.newName, c.identity.Size) {
				requeued++
				continue
			}
			wGen, wClear := p.writerSnapshot(c.newName)
			liveID, liveFound := p.h.store.LookupCachedFileIdentity(c.newName)
			if !wClear || wGen != c.writerG || !liveFound || liveID != c.identity || !b.paths.CachePathHolds(selected, c.identity) {
				requeued++
				continue
			}
			newWitness := pinWitness{
				Version:  1,
				Binding:  binding,
				Observed: obs,
				Inode:    c.identity.Inode,
				Size:     c.identity.Size,
				MtimeNS:  c.identity.MtimeNS,
				Digest:   c.oldLive.witness.Digest,
			}
			newAuth, merr := json.Marshal(newWitness)
			if merr != nil {
				requeued++
				continue
			}
			committed, serr := p.pins.CompleteMovedReady(c.moved.Entry, newAuth)
			if serr != nil {
				requeued++
				continue
			}
			if !committed {
				// Worker already claimed or user unpinned concurrently.
				continue
			}
			e := c.moved.Entry
			e.Status = pin.StatusReady
			e.BytesCached = e.Size
			e.Authority = newAuth
			newLive := pinLiveAuthority{
				generation:       e.Generation,
				witness:          newWitness,
				authorityDigest:  sha256.Sum256(newAuth),
				identity:         c.identity,
				writerGeneration: c.writerG,
				reader:           c.oldLive.reader,
				token:            c.oldLive.token,
				blocks:           c.oldLive.blocks,
			}
			p.mu.Lock()
			p.live[e.Path+"\x00"+e.Generation] = newLive
			p.mu.Unlock()
			admitted, aerr := p.pins.AdmitReady(e)
			if aerr != nil || !admitted || !p.Current(e) {
				p.pins.RevokeReadyIfGeneration(e.Path, e.Generation)
				p.Revoke(e.Path, e.Generation)
				_, _ = p.pins.RequeueForRepair(e)
				requeued++
				continue
			}
			p.recordRootInodeFromChain(e.PinRoot, obs.Chain)
		}
	}
	return requeued
}
