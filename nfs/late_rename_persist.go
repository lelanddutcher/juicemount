package nfs

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io/fs"
	"path"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

const (
	lateRenamePayloadVersion = 1
	lateRenamePruneInterval  = 30 * time.Second
)

type persistedFirstTry struct {
	Version    int                  `json:"v"`
	Source     *persistedEntry      `json:"source,omitempty"`
	Dest       *persistedEntry      `json:"dest,omitempty"`
	SourceInfo persistedTrackedInfo `json:"source_info"`
	DestInfo   persistedTrackedInfo `json:"dest_info"`
}

type persistedEntry struct {
	Path           string `json:"path,omitempty"`
	Inode          uint64 `json:"inode"`
	Size           int64  `json:"size"`
	MtimeNs        int64  `json:"mtime_ns"`
	MtimeNsecKnown bool   `json:"mtime_nsec_known,omitempty"`
	Mode           uint32 `json:"mode"`
	IsDir          bool   `json:"is_dir,omitempty"`
	LocalOnly      bool   `json:"local_only,omitempty"`
}

type persistedSpoolBase struct {
	Kind          metadata.SpoolBaseKind `json:"kind"`
	Ino           uint64                 `json:"ino,omitempty"`
	MtimeNs       int64                  `json:"mtime_ns,omitempty"`
	CtimeNs       int64                  `json:"ctime_ns,omitempty"`
	Len           int64                  `json:"len,omitempty"`
	Staged        bool                   `json:"staged,omitempty"`
	SentSHA       string                 `json:"sent_sha,omitempty"`
	SentLen       int64                  `json:"sent_len,omitempty"`
	Earlier       string                 `json:"earlier,omitempty"`
	Keep          bool                   `json:"keep,omitempty"`
	Uploaded      bool                   `json:"uploaded,omitempty"`
	Finished      bool                   `json:"finished,omitempty"`
	Blocks        []byte                 `json:"blocks,omitempty"`
	BlocksCtimeNs int64                  `json:"blocks_ctime_ns,omitempty"`
}

type persistedTrackedInfo struct {
	Theirs         bool                `json:"theirs,omitempty"`
	CtimeNs        int64               `json:"ctime_ns,omitempty"`
	SHA256         []byte              `json:"sha256,omitempty"`
	HasHash        bool                `json:"has_hash,omitempty"`
	BlockSize      int64               `json:"block_size,omitempty"`
	BlockHashes    []byte              `json:"block_hashes,omitempty"`
	HasBlocks      bool                `json:"has_blocks,omitempty"`
	Unverified     bool                `json:"unverified,omitempty"`
	Probed         bool                `json:"probed,omitempty"`
	WantEvidence   bool                `json:"want_evidence,omitempty"`
	TrackedAtNs    int64               `json:"tracked_at_ns,omitempty"`
	HadWaitingSave bool                `json:"had_waiting_save,omitempty"`
	WaitingBase    *persistedSpoolBase `json:"waiting_base,omitempty"`
}

func (k lateRenameKey) toDB() metadata.LateRenameKey {
	return metadata.LateRenameKey{
		Principal:     k.principal,
		FromParentIno: k.from.parentIno,
		FromFallback:  k.from.fallbackDir,
		FromName:      k.from.name,
		ToParentIno:   k.to.parentIno,
		ToFallback:    k.to.fallbackDir,
		ToName:        k.to.name,
	}
}

func lateRenameKeyFromDB(k metadata.LateRenameKey) lateRenameKey {
	return lateRenameKey{
		principal: k.Principal,
		from: lateRenameEnd{
			parentIno:   k.FromParentIno,
			fallbackDir: k.FromFallback,
			name:        k.FromName,
		},
		to: lateRenameEnd{
			parentIno:   k.ToParentIno,
			fallbackDir: k.ToFallback,
			name:        k.ToName,
		},
	}
}

func encodePersistedEntry(e *metadata.Entry) *persistedEntry {
	if e == nil {
		return nil
	}
	return &persistedEntry{
		Path:           e.Path,
		Inode:          e.Inode,
		Size:           e.Size,
		MtimeNs:        e.Mtime.UnixNano(),
		MtimeNsecKnown: e.MtimeNsecKnown,
		Mode:           uint32(e.Mode),
		IsDir:          e.IsDir,
		LocalOnly:      e.LocalOnly,
	}
}

func decodePersistedEntry(pe *persistedEntry) (*metadata.Entry, error) {
	if pe == nil {
		return nil, nil
	}
	if pe.Size < 0 {
		return nil, fmt.Errorf("negative entry size %d", pe.Size)
	}
	e := &metadata.Entry{
		Path:           pe.Path,
		Name:           path.Base(pe.Path),
		ParentPath:     path.Dir(pe.Path),
		IsDir:          pe.IsDir,
		Size:           pe.Size,
		Mtime:          time.Unix(0, pe.MtimeNs),
		MtimeNsecKnown: pe.MtimeNsecKnown,
		Inode:          pe.Inode,
		Mode:           fs.FileMode(pe.Mode),
		LocalOnly:      pe.LocalOnly,
	}
	return e, nil
}

func encodePersistedTrackedInfo(info trackedInfo) persistedTrackedInfo {
	p := persistedTrackedInfo{
		Theirs:         info.theirs,
		CtimeNs:        info.ctimeNs,
		HasHash:        info.hasHash,
		Unverified:     info.unverified,
		Probed:         info.probed,
		WantEvidence:   info.wantEvidence,
		TrackedAtNs:    info.trackedAtNs,
		HadWaitingSave: info.hadWaitingSave,
	}
	if info.hadWaitingSave {
		wb := info.waitingBase
		var blocks []byte
		if len(wb.Blocks) > 0 {
			blocks = []byte(wb.Blocks)
		}
		p.WaitingBase = &persistedSpoolBase{
			Kind:          wb.Kind,
			Ino:           wb.Ino,
			MtimeNs:       wb.MtimeNs,
			CtimeNs:       wb.CtimeNs,
			Len:           wb.Len,
			Staged:        wb.Staged,
			SentSHA:       wb.SentSHA,
			SentLen:       wb.SentLen,
			Earlier:       wb.Earlier,
			Keep:          wb.Keep,
			Uploaded:      wb.Uploaded,
			Finished:      wb.Finished,
			Blocks:        blocks,
			BlocksCtimeNs: wb.BlocksCtimeNs,
		}
	}
	if info.hasHash {
		p.SHA256 = append([]byte(nil), info.sha256[:]...)
	}
	if info.blocks != nil {
		p.HasBlocks = true
		p.BlockSize = info.blocks.size
		if len(info.blocks.hashes) > 0 {
			raw := make([]byte, 0, len(info.blocks.hashes)*sha256.Size)
			for i := range info.blocks.hashes {
				raw = append(raw, info.blocks.hashes[i][:]...)
			}
			p.BlockHashes = raw
		}
	}
	return p
}

func decodePersistedTrackedInfo(p persistedTrackedInfo) (trackedInfo, error) {
	info := trackedInfo{
		theirs:         p.Theirs,
		ctimeNs:        p.CtimeNs,
		hasHash:        p.HasHash,
		unverified:     p.Unverified,
		probed:         p.Probed,
		wantEvidence:   p.WantEvidence,
		trackedAtNs:    p.TrackedAtNs,
		hadWaitingSave: p.HadWaitingSave,
	}
	if p.WaitingBase != nil {
		wb := p.WaitingBase
		info.waitingBase = metadata.SpoolBase{
			Kind:          wb.Kind,
			Ino:           wb.Ino,
			MtimeNs:       wb.MtimeNs,
			CtimeNs:       wb.CtimeNs,
			Len:           wb.Len,
			Staged:        wb.Staged,
			SentSHA:       wb.SentSHA,
			SentLen:       wb.SentLen,
			Earlier:       wb.Earlier,
			Keep:          wb.Keep,
			Uploaded:      wb.Uploaded,
			Finished:      wb.Finished,
			Blocks:        string(wb.Blocks),
			BlocksCtimeNs: wb.BlocksCtimeNs,
		}
	}
	if p.HasHash {
		if len(p.SHA256) != sha256.Size {
			return trackedInfo{}, fmt.Errorf("invalid sha256 length %d", len(p.SHA256))
		}
		copy(info.sha256[:], p.SHA256)
	}
	if p.HasBlocks {
		if p.BlockSize < 0 {
			return trackedInfo{}, fmt.Errorf("negative block size %d", p.BlockSize)
		}
		wantBlocks := numProofBlocks(p.BlockSize)
		if len(p.BlockHashes) != wantBlocks*sha256.Size {
			return trackedInfo{}, fmt.Errorf("invalid block hashes length %d, want %d", len(p.BlockHashes), wantBlocks*sha256.Size)
		}
		hashes := make([][32]byte, wantBlocks)
		for i := range wantBlocks {
			copy(hashes[i][:], p.BlockHashes[i*sha256.Size:(i+1)*sha256.Size])
		}
		info.blocks = &trackedBlocks{size: p.BlockSize, hashes: hashes}
	}
	return info, nil
}

func encodeFirstTryPayload(was firstTry) ([]byte, error) {
	p := persistedFirstTry{
		Version:    lateRenamePayloadVersion,
		Source:     encodePersistedEntry(was.source),
		Dest:       encodePersistedEntry(was.dest),
		SourceInfo: encodePersistedTrackedInfo(was.sourceInfo),
		DestInfo:   encodePersistedTrackedInfo(was.destInfo),
	}
	return json.Marshal(&p)
}

func decodeFirstTryPayload(raw []byte) (firstTry, error) {
	var p persistedFirstTry
	if err := json.Unmarshal(raw, &p); err != nil {
		return firstTry{}, err
	}
	if p.Version != lateRenamePayloadVersion {
		return firstTry{}, fmt.Errorf("unsupported payload version %d", p.Version)
	}
	src, err := decodePersistedEntry(p.Source)
	if err != nil {
		return firstTry{}, fmt.Errorf("source entry: %w", err)
	}
	dst, err := decodePersistedEntry(p.Dest)
	if err != nil {
		return firstTry{}, fmt.Errorf("dest entry: %w", err)
	}
	srcInfo, err := decodePersistedTrackedInfo(p.SourceInfo)
	if err != nil {
		return firstTry{}, fmt.Errorf("source info: %w", err)
	}
	dstInfo, err := decodePersistedTrackedInfo(p.DestInfo)
	if err != nil {
		return firstTry{}, fmt.Errorf("dest info: %w", err)
	}
	return firstTry{
		source:     src,
		dest:       dst,
		sourceInfo: srcInfo,
		destInfo:   dstInfo,
		persisted:  true,
	}, nil
}

// loadFirstTries restores unexpired late-rename observations from the spool DB
// on startup and prunes expired or corrupted rows. Runs without holding
// firstTries.mu across SQLite I/O.
func (h *JuiceMountHandler) loadFirstTries(spool *SpoolStore) {
	if spool == nil || spool.Meta() == nil {
		return
	}
	f := &h.firstTries
	f.persistMu.Lock()
	defer f.persistMu.Unlock()

	now := f.clock()
	nowNs := now.UnixNano()
	maxExpNs := now.Add(firstTryKept).UnixNano()
	rows, err := spool.Meta().LoadLateRenames(nowNs)
	if err != nil {
		jmlog.Warn("late rename: could not load observations from spool DB", "error", err.Error())
		return
	}
	if f.inDB == nil {
		f.inDB = make(map[lateRenameKey]dbLateRename)
	}
	f.lastPrune = now

	type loadedItem struct {
		key         lateRenameKey
		was         firstTry
		expiresAtNs int64
		origExpNs   int64
	}
	var loaded []loadedItem
	var clampedUpserts []metadata.LateRenameRow
	var corrupt []metadata.LateRenameKey

	for _, row := range rows {
		if row.ExpiresAtNs <= nowNs || row.ObservedAtNs <= 0 || row.ExpiresAtNs <= row.ObservedAtNs {
			corrupt = append(corrupt, row.Key)
			continue
		}
		was, decErr := decodeFirstTryPayload(row.Payload)
		if decErr != nil {
			jmlog.Warn("late rename: dropping corrupted persisted observation", "error", decErr.Error())
			corrupt = append(corrupt, row.Key)
			continue
		}
		// Any RPC from the prior process is no longer in flight; the next
		// request for this key in the new process is a retry.
		was.firstInFlight = false
		was.persisted = true
		was.sourceInfo.latchedUploadSeq = 0
		was.destInfo.latchedUploadSeq = 0
		if h.store != nil {
			if was.sourceInfo.hadWaitingSave && was.sourceInfo.waitingBase.Ino != 0 {
				was.sourceInfo.feedSeq = h.store.FeedTouchSeq(was.sourceInfo.waitingBase.Ino)
			} else if was.source != nil {
				was.sourceInfo.feedSeq = h.store.FeedTouchSeq(was.source.Inode)
			}
			if was.dest != nil {
				was.destInfo.feedSeq = h.store.FeedTouchSeq(was.dest.Inode)
			}
		}
		// Derive wall-clock observation time from expires_at_ns, clamped to
		// [now - firstTryKept, now] so a backward clock jump or corrupted
		// far-future expiry cannot extend TTL past firstTryKept in RAM or SQLite.
		expNs := row.ExpiresAtNs
		obsAt := time.Unix(0, expNs).Add(-firstTryKept)
		clamped := false
		if expNs > maxExpNs || obsAt.After(now) {
			obsAt = now
			expNs = maxExpNs
			clamped = true
		}
		was.at = obsAt
		if clamped {
			clampedRow := row
			clampedRow.ObservedAtNs = obsAt.UnixNano()
			clampedRow.ExpiresAtNs = expNs
			clampedUpserts = append(clampedUpserts, clampedRow)
		}
		loaded = append(loaded, loadedItem{
			key:         lateRenameKeyFromDB(row.Key),
			was:         was,
			expiresAtNs: expNs,
			origExpNs:   row.ExpiresAtNs,
		})
	}

	reconcileFailed := false
	if len(clampedUpserts) > 0 || len(corrupt) > 0 {
		if err := spool.Meta().SyncLateRenames(clampedUpserts, corrupt, 0); err != nil {
			reconcileFailed = true
			jmlog.Warn("late rename: could not reconcile loaded observations", "clamped", len(clampedUpserts), "corrupt", len(corrupt), "error", err.Error())
		}
	}

	if len(loaded) > 0 {
		f.mu.Lock()
		if f.all == nil {
			f.all = make(map[lateRenameKey]firstTry, len(loaded))
		}
		for _, item := range loaded {
			dbExpNs := item.expiresAtNs
			if reconcileFailed {
				// SQLite still holds the unclamped expires_at_ns if the rewrite failed.
				dbExpNs = item.origExpNs
			}
			if _, exists := f.all[item.key]; exists {
				// Keep a live in-memory entry if one arrived before SetSpool,
				// but mark the DB row present (gen 0) so the next sync reconciles it.
				f.inDB[item.key] = dbLateRename{gen: 0, expiresAtNs: dbExpNs}
				continue
			}
			if len(f.all) >= firstTryMax {
				break
			}
			f.nextGen++
			item.was.gen = f.nextGen
			f.all[item.key] = item.was
			f.inDB[item.key] = dbLateRename{gen: item.was.gen, expiresAtNs: dbExpNs}
		}
		f.count.Store(int32(len(f.all)))
		f.mu.Unlock()
	}
}

// syncLateRenames writes the latest RAM state of keys to the spool SQLite DB
// without holding firstTries.mu across SQLite I/O. Lock order:
// persistMu -> brief f.mu snapshot -> SpoolStore.lateRenamesMu.
func (h *JuiceMountHandler) syncLateRenames(pruneNow bool, keys ...lateRenameKey) {
	if !pruneNow && len(keys) == 0 {
		return
	}
	spool := h.spool.Load()
	if spool == nil || spool.Meta() == nil {
		return
	}
	f := &h.firstTries
	f.persistMu.Lock()
	defer f.persistMu.Unlock()

	if f.inDB == nil {
		f.inDB = make(map[lateRenameKey]dbLateRename)
	}
	now := f.clock()

	type snap struct {
		key    lateRenameKey
		was    firstTry
		exists bool
	}
	snaps := make([]snap, 0, len(keys))
	seen := make(map[lateRenameKey]struct{}, len(keys))
	f.mu.Lock()
	addSnapLocked := func(k lateRenameKey) {
		if _, dup := seen[k]; dup {
			return
		}
		seen[k] = struct{}{}
		was, ok := f.all[k]
		if ok && now.Sub(was.at) >= firstTryKept {
			delete(f.all, k)
			ok = false
		}
		snaps = append(snaps, snap{key: k, was: was, exists: ok})
	}
	for _, k := range keys {
		addSnapLocked(k)
		if ck := f.canonicalKeyLocked(k); ck != k {
			addSnapLocked(ck)
		}
	}
	f.count.Store(int32(len(f.all)))
	f.mu.Unlock()

	var upserts []metadata.LateRenameRow
	var upsertKeys []lateRenameKey
	var upsertRecs []dbLateRename
	var deletes []metadata.LateRenameKey
	var deleteKeys []lateRenameKey

	for _, s := range snaps {
		if s.exists && s.was.persisted {
			if rec, stored := f.inDB[s.key]; stored && rec.gen == s.was.gen && rec.gen != 0 {
				continue
			}
			payload, err := encodeFirstTryPayload(s.was)
			if err != nil {
				jmlog.Warn("late rename: encode observation failed", "error", err.Error())
				continue
			}
			obsNs := s.was.at.UnixNano()
			expNs := s.was.at.Add(firstTryKept).UnixNano()
			upserts = append(upserts, metadata.LateRenameRow{
				Key:          s.key.toDB(),
				ObservedAtNs: obsNs,
				ExpiresAtNs:  expNs,
				Payload:      payload,
			})
			upsertKeys = append(upsertKeys, s.key)
			upsertRecs = append(upsertRecs, dbLateRename{gen: s.was.gen, expiresAtNs: expNs})
		} else {
			if _, stored := f.inDB[s.key]; !stored {
				continue
			}
			deletes = append(deletes, s.key.toDB())
			deleteKeys = append(deleteKeys, s.key)
		}
	}

	var pruneBeforeNs int64
	if pruneNow || now.Sub(f.lastPrune) >= lateRenamePruneInterval {
		pruneBeforeNs = now.UnixNano()
	}
	if len(upserts) == 0 && len(deletes) == 0 && pruneBeforeNs == 0 {
		return
	}

	if err := spool.Meta().SyncLateRenames(upserts, deletes, pruneBeforeNs); err != nil {
		jmlog.Warn("late rename: spool DB sync failed", "upserts", len(upserts), "deletes", len(deletes), "error", err.Error())
		return
	}
	for i, k := range upsertKeys {
		f.inDB[k] = upsertRecs[i]
	}
	for _, k := range deleteKeys {
		delete(f.inDB, k)
	}
	if pruneBeforeNs > 0 {
		f.lastPrune = now
		// Only remove inDB entries whose persisted expires_at_ns actually fell
		// at or before pruneBeforeNs (matching SQLite's DELETE WHERE
		// expires_at_ns <= ?). Unexpired keys concurrently removed from RAM
		// must stay in inDB so their pending sync deletes them from SQLite.
		for k, rec := range f.inDB {
			if rec.expiresAtNs <= pruneBeforeNs {
				delete(f.inDB, k)
			}
		}
		f.mu.Lock()
		for k, was := range f.all {
			if now.Sub(was.at) >= firstTryKept {
				delete(f.all, k)
			}
		}
		f.count.Store(int32(len(f.all)))
		f.mu.Unlock()
	}
}

// pruneExpiredFirstTries removes expired late-rename observations from RAM and
// deletes expired rows from the spool SQLite DB. Scheduled periodically by the
// spool sweeper's GC tick (nfs/spool.go) in addition to startup/sync pruning.
func (h *JuiceMountHandler) pruneExpiredFirstTries() (int64, error) {
	f := &h.firstTries
	f.persistMu.Lock()
	defer f.persistMu.Unlock()

	now := f.clock()
	cutoff := now.UnixNano()
	f.mu.Lock()
	for k, was := range f.all {
		if now.Sub(was.at) >= firstTryKept {
			delete(f.all, k)
		}
	}
	f.count.Store(int32(len(f.all)))
	f.mu.Unlock()

	spool := h.spool.Load()
	if spool == nil || spool.Meta() == nil {
		return 0, nil
	}
	n, err := spool.Meta().DeleteExpiredLateRenames(cutoff)
	if err != nil {
		return 0, err
	}
	f.lastPrune = now
	if f.inDB != nil {
		// Only drop inDB entries that actually expired at or before cutoff;
		// unexpired keys concurrently consumed/rekeyed in RAM stay in inDB
		// until their own sync deletes them from SQLite.
		for k, rec := range f.inDB {
			if rec.expiresAtNs <= cutoff {
				delete(f.inDB, k)
			}
		}
	}
	return n, nil
}
