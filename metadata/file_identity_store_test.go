package metadata

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func openPersistentStoreWithSpool(t *testing.T, dbPath string) (*Store, *SpoolStore) {
	t.Helper()
	s, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := InitSpoolSchema(s.DB()); err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	sp := NewSpoolStore(s.DB())
	s.SetSpoolStore(sp)
	return s, sp
}

// SAVE-14: offline save over clip.mov, teammate renames former version to
// clip_v1.mov, upload finishes, Store restarts without any handle log.
// The open handle carrying formerInode must resolve to clip.mov (or nil/ESTALE
// if clip.mov was deleted) and NEVER to clip_v1.mov.
func TestFileIdentitiesPersistAcrossRestart(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "mirror.db")
	s, sp := openPersistentStoreWithSpool(t, dbPath)

	// Offline save over clip.mov holding formerInode (42).
	id := seedReadyRow(t, s, sp, "clip.mov", 4096)
	mine := MakeEntry("clip.mov", false, 4096, time.Unix(1700000000, 0), formerInode)
	mine.LocalOnly = true
	if err := s.Insert(mine); err != nil {
		t.Fatal(err)
	}
	// Teammate renamed the former version to clip_v1.mov (still inode 42 on volume).
	former := MakeEntry("clip_v1.mov", false, 6, time.Unix(1690000000, 0), formerInode)
	s.YieldInode(former, 1)
	if !syntheticInode(former.Inode) {
		t.Fatalf("expected synthetic inode for clip_v1.mov, got %x", former.Inode)
	}
	localFormer := former.Inode
	if _, err := s.InsertFromFeed(former); err != nil {
		t.Fatal(err)
	}

	// Upload finishes: clip.mov lands as uploadedInode (77).
	res, err := s.DrainComplete(DrainCommitItem{
		SpoolID:         id,
		NFSPath:         "clip.mov",
		SpoolFile:       "/spool/files/clip.mov",
		Size:            4096,
		Mtime:           time.Unix(1700000500, 0),
		BackingIdentity: fmt.Sprintf("1:%d", uploadedInode),
		Inode:           formerInode,
	})
	if err != nil || !res.Done || res.Inode != uploadedInode {
		t.Fatalf("DrainComplete: %+v, %v", res, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Restart: reopen from SQLite only (no handle log).
	s2, _ := openPersistentStoreWithSpool(t, dbPath)
	defer s2.Close()

	if e := s2.LookupByInode(formerInode); e == nil || e.Path != "clip.mov" || e.Inode != uploadedInode {
		t.Fatalf("after restart: LookupByInode(%d) = %+v, want clip.mov (%d)", formerInode, e, uploadedInode)
	}
	if e := s2.LookupByInode(localFormer); e == nil || e.Path != "clip_v1.mov" {
		t.Fatalf("after restart: LookupByInode(%x) = %+v, want clip_v1.mov", localFormer, e)
	}
	if !s2.SameFile(formerInode, uploadedInode) {
		t.Error("after restart: formerInode and uploadedInode are not SameFile")
	}
	if s2.SameFile(localFormer, uploadedInode) {
		t.Error("after restart: clip_v1.mov and uploaded clip.mov are wrongly SameFile")
	}
	if at, known := s2.FileOnVolume(localFormer); at != formerInode || !known {
		t.Errorf("after restart: FileOnVolume(%x) = (%d, %v), want (%d, true)", localFormer, at, known, formerInode)
	}
	if at, known := s2.FileOnVolume(formerInode); at != uploadedInode || !known {
		t.Errorf("after restart: FileOnVolume(%d) = (%d, %v), want (%d, true)", formerInode, at, known, uploadedInode)
	}
	if shown := s2.ShownInode(uploadedInode); shown != formerInode {
		t.Errorf("after restart: ShownInode(%d) = %d, want %d", uploadedInode, shown, formerInode)
	}

	// Folder read after restart reports clip_v1.mov with volume inode 42: it must
	// still yield 42 and keep its temporary inode, never hijacking handle 42.
	reread := MakeEntry("clip_v1.mov", false, 6, time.Unix(1690000000, 0), formerInode)
	s2.YieldInode(reread, 1)
	if reread.Inode != localFormer {
		t.Fatalf("after restart folder read: clip_v1.mov got inode %x, want %x", reread.Inode, localFormer)
	}
	if _, err := s2.InsertFromFeed(reread); err != nil {
		t.Fatal(err)
	}
	if e := s2.LookupByInode(formerInode); e == nil || e.Path != "clip.mov" {
		t.Fatalf("after restart folder read: LookupByInode(%d) = %+v, want clip.mov", formerInode, e)
	}

	// Even if clip.mov (77) is deleted, a subsequent folder read of clip_v1.mov (42)
	// must NOT let handle 42 resolve to clip_v1.mov; it must return nil (ESTALE).
	if err := s2.Delete("clip.mov"); err != nil {
		t.Fatal(err)
	}
	rereadDeleted := MakeEntry("clip_v1.mov", false, 6, time.Unix(1690000000, 0), formerInode)
	s2.YieldInode(rereadDeleted, 1)
	if !syntheticInode(rereadDeleted.Inode) {
		t.Fatalf("after clip.mov delete: clip_v1.mov stole formerInode %d", rereadDeleted.Inode)
	}
	if _, err := s2.InsertFromFeed(rereadDeleted); err != nil {
		t.Fatal(err)
	}
	if e := s2.LookupByInode(formerInode); e != nil {
		t.Fatalf("after clip.mov delete: LookupByInode(%d) = %+v, want nil (ESTALE)", formerInode, e)
	}
}

// SAVE-14: local and shown mappings for offline-created files persist across
// restart (both RAM and SQLite serve fallback paths) without a handle log.
func TestFileIdentitiesPersistLocalAndShownAcrossRestart(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "mirror.db")
	s, sp := openPersistentStoreWithSpool(t, dbPath)

	local := NewSyntheticInode()
	id := seedReadyRow(t, s, sp, "new.mov", 2048)
	created := MakeEntry("new.mov", false, 2048, time.Unix(1700000000, 0), local)
	created.LocalOnly = true
	if err := s.Insert(created); err != nil {
		t.Fatal(err)
	}
	s.RecordSyntheticHandle(local, "new.mov")

	const landed = uint64(88)
	res, err := s.DrainComplete(DrainCommitItem{
		SpoolID:         id,
		NFSPath:         "new.mov",
		SpoolFile:       "/spool/files/new.mov",
		Size:            2048,
		Mtime:           time.Unix(1700000500, 0),
		BackingIdentity: fmt.Sprintf("1:%d", landed),
		Inode:           local,
	})
	if err != nil || !res.Done {
		t.Fatalf("DrainComplete: %+v, %v", res, err)
	}
	if err := s.Insert(MakeEntry("new.mov", false, 2048, time.Unix(1700000500, 0), landed)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if got := s2.ShownInode(landed); got != local {
		t.Errorf("after restart: ShownInode(%d) = %x, want %x", landed, got, local)
	}
	if e := s2.LookupByInode(local); e == nil || e.Path != "new.mov" || e.Inode != landed {
		t.Errorf("after restart: LookupByInode(%x) = %+v, want new.mov (%d)", local, e, landed)
	}
	if at, known := s2.FileOnVolume(local); at != landed || !known {
		t.Errorf("after restart: FileOnVolume(%x) = (%d, %v), want (%d, true)", local, at, known, landed)
	}

	// Evicted RAM cache fallback (SQLite serve path) still resolves local -> landed.
	s2.cacheEvicted.Store(true)
	s2.mu.Lock()
	clear(s2.inodeCache)
	clear(s2.pathCache)
	s2.mu.Unlock()
	if e := s2.LookupByInode(local); e == nil || e.Path != "new.mov" || e.Inode != landed {
		t.Errorf("after restart + cache eviction: LookupByInode(%x) = %+v, want new.mov (%d)", local, e, landed)
	}
}

// SAVE-14: hardlinks keep their apart mappings across restart.
func TestFileIdentitiesHardlinksPersistAcrossRestart(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "mirror.db")
	s, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	first := MakeEntry("a.mov", false, 64, time.Unix(1700000000, 0), formerInode)
	if err := s.Insert(first); err != nil {
		t.Fatal(err)
	}
	second := MakeEntry("b.mov", false, 64, time.Unix(1700000000, 0), formerInode)
	s.YieldInode(second, 2)
	if !syntheticInode(second.Inode) {
		t.Fatalf("expected temporary inode for second hardlink, got %x", second.Inode)
	}
	if _, err := s.InsertFromFeed(second); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if e := s2.LookupByInode(formerInode); e == nil || e.Path != "a.mov" {
		t.Errorf("after restart: LookupByInode(%d) = %+v, want a.mov", formerInode, e)
	}
	if e := s2.LookupByInode(second.Inode); e == nil || e.Path != "b.mov" {
		t.Errorf("after restart: LookupByInode(%x) = %+v, want b.mov", second.Inode, e)
	}
	if !s2.SameFile(second.Inode, formerInode) {
		t.Error("after restart: hardlinks are not SameFile")
	}
	if at, known := s2.FileOnVolume(second.Inode); at != formerInode || !known {
		t.Errorf("after restart: FileOnVolume(%x) = (%d, %v), want (%d, true)", second.Inode, at, known, formerInode)
	}
}

// SAVE-14: schema migration is idempotent across upgrades and safe across
// downgrades (unknown future kinds ignored; stale downgrade row at formerInode
// cannot hijack clip.mov's superseded handle).
func TestFileIdentitiesUpgradeAndDowngradeSafety(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "mirror.db")
	s, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate upgrading from a pre-SAVE-14 DB that lacks file_identities.
	if _, err := s.DB().Exec(`DROP TABLE file_identities`); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = Open(dbPath)
	if err != nil {
		t.Fatalf("upgrade open failed: %v", err)
	}
	if err := s.Insert(MakeEntry("clip.mov", false, 4096, time.Now(), uploadedInode)); err != nil {
		t.Fatal(err)
	}
	s.NoteFileInode("clip.mov", formerInode, uploadedInode)
	// Simulate a future schema writing an unknown kind AND an older binary
	// during downgrade inserting clip_v1.mov directly with formerInode.
	if _, err := s.DB().Exec(
		`INSERT INTO file_identities(kind, src_inode, dst_inode, updated_ns) VALUES('Z', 999, 1000, ?)`,
		time.Now().UnixNano(),
	); err != nil {
		t.Fatal(err)
	}
	if err := s.Insert(MakeEntry("clip_v1.mov", false, 6, time.Now(), formerInode)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: unknown kind ignored cleanly, and handle formerInode still reaches
	// clip.mov (77) rather than clip_v1.mov (42).
	s2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen after downgrade/future-kind failed: %v", err)
	}
	defer s2.Close()

	if e := s2.LookupByInode(formerInode); e == nil || e.Path != "clip.mov" || e.Inode != uploadedInode {
		t.Fatalf("LookupByInode(%d) = %+v, want clip.mov (%d)", formerInode, e, uploadedInode)
	}
}

// SAVE-14: file_identities is bounded and prunes orphan rows before live rows,
// preserving graph consistency.
func TestFileIdentitiesPruningBoundsTableAndKeepsLive(t *testing.T) {
	origLimit := maxPersistedFileIdentities
	maxPersistedFileIdentities = 20
	defer func() { maxPersistedFileIdentities = origLimit }()

	dbPath := filepath.Join(t.TempDir(), "mirror.db")
	s, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}

	// Live pair: clip.mov (42 -> 77) and clip_v1.mov (apart local -> 42).
	if err := s.Insert(MakeEntry("clip.mov", false, 4096, time.Now(), uploadedInode)); err != nil {
		t.Fatal(err)
	}
	s.NoteFileInode("clip.mov", formerInode, uploadedInode)
	former := MakeEntry("clip_v1.mov", false, 6, time.Now(), formerInode)
	s.YieldInode(former, 1)
	if _, err := s.InsertFromFeed(former); err != nil {
		t.Fatal(err)
	}

	// Flood with 60 orphan volume transitions for deleted/non-existent files.
	for i := uint64(0); i < 60; i++ {
		s.NoteFileInode("gone.mov", 1000+i*2, 1001+i*2)
	}

	var count int
	if err := s.DB().QueryRow(`SELECT COUNT(*) FROM file_identities`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count > fileIdentitiesPruneThreshold() {
		t.Fatalf("file_identities grew to %d rows, want <= %d", count, fileIdentitiesPruneThreshold())
	}

	// Reopen enforces <= maxPersistedFileIdentities and keeps live mappings intact.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if err := s2.DB().QueryRow(`SELECT COUNT(*) FROM file_identities`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count > maxPersistedFileIdentities {
		t.Fatalf("after reopen: file_identities has %d rows, want <= %d", count, maxPersistedFileIdentities)
	}
	if e := s2.LookupByInode(formerInode); e == nil || e.Path != "clip.mov" || e.Inode != uploadedInode {
		t.Fatalf("live mapping lost during prune: LookupByInode(%d) = %+v", formerInode, e)
	}
	if at, known := s2.FileOnVolume(former.Inode); at != formerInode || !known {
		t.Fatalf("live apart mapping lost during prune: FileOnVolume(%x) = (%d, %v)", former.Inode, at, known)
	}

	// Verify graph consistency: no dangling S without L, no dangling V without N.
	var danglingS, danglingV int
	if err := s2.DB().QueryRow(`
		SELECT COUNT(*) FROM file_identities s
		WHERE s.kind = 'S' AND NOT EXISTS (
			SELECT 1 FROM file_identities l
			WHERE l.kind = 'L' AND l.src_inode = s.dst_inode AND l.dst_inode = s.src_inode
		)`).Scan(&danglingS); err != nil {
		t.Fatal(err)
	}
	if err := s2.DB().QueryRow(`
		SELECT COUNT(*) FROM file_identities v
		WHERE v.kind = 'V' AND NOT EXISTS (
			SELECT 1 FROM file_identities n
			WHERE n.kind = 'N' AND n.src_inode = v.dst_inode
		)`).Scan(&danglingV); err != nil {
		t.Fatal(err)
	}
	if danglingS != 0 || danglingV != 0 {
		t.Fatalf("dangling rows after prune: S=%d V=%d", danglingS, danglingV)
	}
}

// SAVE-14 review finding 1: SettleSpoolReplacement must persist file_identities
// in the same SQLite transaction so the mapping survives restart without a handle log.
func TestFileIdentitiesPersistReplacementSettlementAcrossRestart(t *testing.T) {
	f, _, committed, gate, captured, proof, graph := committedSettlementFixture(t)
	settled, err := gate.SettleSpoolReplacement(committed, captured, proof, proof, graph, func() error { return nil })
	if err != nil || settled == nil || settled.Phase != ReplacementPublicationSettled {
		t.Fatalf("settle=%+v err=%v", settled, err)
	}
	was := captured.Chain[len(captured.Chain)-1].Inode
	now := proof.Nodes[len(proof.Nodes)-1].Inode
	targetPath := captured.Path
	if err := f.store.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := Open(f.dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if !s2.SameFile(was, now) {
		t.Fatalf("after restart: SameFile(%x, %d) = false, want true", was, now)
	}
	if at, known := s2.FileOnVolume(was); at != now || !known {
		t.Fatalf("after restart: FileOnVolume(%x) = (%d, %v), want (%d, true)", was, at, known, now)
	}
	if got := s2.ShownInode(now); got != was {
		t.Fatalf("after restart: ShownInode(%d) = %x, want %x", now, got, was)
	}
	if e := s2.LookupByInode(was); e == nil || e.Path != targetPath || e.Inode != now {
		t.Fatalf("after restart: LookupByInode(%x) = %+v, want %q (%d)", was, e, targetPath, now)
	}
}

// SAVE-14 review finding 2: Tier 1 orphan pruning must keep multi-hop chains
// reachable from live apart rows even after clip.mov is deleted, and
// cleanupConsistency must symmetrically remove N rows lacking V.
func TestFileIdentitiesPruningProtectsMultiHopApartChainsAndSymmetricCleanup(t *testing.T) {
	origLimit := maxPersistedFileIdentities
	maxPersistedFileIdentities = 14
	defer func() { maxPersistedFileIdentities = origLimit }()

	dbPath := filepath.Join(t.TempDir(), "mirror.db")
	s, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}

	const hop1, hop2, hop3 = uint64(42), uint64(77), uint64(99)
	if err := s.Insert(MakeEntry("clip.mov", false, 4096, time.Now(), hop1)); err != nil {
		t.Fatal(err)
	}
	s.NoteFileInode("clip.mov", hop1, hop2)
	// Second offline save over clip.mov (holding hop2) while teammate renames hop2 to clip_v2.mov.
	mine2 := MakeEntry("clip.mov", false, 4096, time.Now(), hop2)
	mine2.LocalOnly = true
	if err := s.Insert(mine2); err != nil {
		t.Fatal(err)
	}
	v2 := MakeEntry("clip_v2.mov", false, 6, time.Now(), hop2)
	s.YieldInode(v2, 1)
	if !syntheticInode(v2.Inode) {
		t.Fatalf("expected synthetic inode for clip_v2.mov, got %x", v2.Inode)
	}
	if _, err := s.InsertFromFeed(v2); err != nil {
		t.Fatal(err)
	}
	// Second save uploads as hop3, then clip.mov (hop3) is deleted.
	s.NoteFileInode("clip.mov", hop2, hop3)
	if err := s.Insert(MakeEntry("clip.mov", false, 4096, time.Now(), hop3)); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("clip.mov"); err != nil {
		t.Fatal(err)
	}

	// Flood orphans to trigger Tier 1 pruning.
	for i := uint64(0); i < 40; i++ {
		s.NoteFileInode("orphan.mov", 5000+i*2, 5001+i*2)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if at, known := s2.FileOnVolume(hop2); at != hop3 || !known {
		t.Fatalf("multi-hop V(77->42)/N(42->99) lost during prune: FileOnVolume(%d) = (%d, %v), want (%d, true)", hop2, at, known, hop3)
	}
	if at, known := s2.FileOnVolume(v2.Inode); at != hop2 || !known {
		t.Fatalf("live apart row lost: FileOnVolume(%x) = (%d, %v)", v2.Inode, at, known)
	}
	// Next folder read of clip_v2.mov (hop2) must still yield hop2.
	reread := MakeEntry("clip_v2.mov", false, 6, time.Now(), hop2)
	s2.YieldInode(reread, 1)
	if reread.Inode != v2.Inode {
		t.Fatalf("clip_v2.mov stole superseded inode %d (got %x, want %x)", hop2, reread.Inode, v2.Inode)
	}

	// Symmetric cleanupConsistency: inject a dangling N row with no V and verify prune removes it.
	if _, err := s2.DB().Exec(
		`INSERT OR REPLACE INTO file_identities(kind, src_inode, dst_inode, updated_ns) VALUES('N', 80001, 80002, 1)`,
	); err != nil {
		t.Fatal(err)
	}
	tx, err := s2.DB().Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pruneFileIdentitiesTx(tx, 1); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var danglingN int
	if err := s2.DB().QueryRow(`
		SELECT COUNT(*) FROM file_identities n
		WHERE n.kind = 'N' AND (
			NOT EXISTS (SELECT 1 FROM file_identities v WHERE v.kind = 'V' AND v.src_inode = n.dst_inode)
			OR NOT EXISTS (SELECT 1 FROM file_identities v WHERE v.kind = 'V' AND v.dst_inode = n.src_inode)
		)`).Scan(&danglingN); err != nil {
		t.Fatal(err)
	}
	if danglingN != 0 {
		t.Fatalf("dangling N rows remained after prune: %d", danglingN)
	}
}

// SAVE-14 review finding 3: when clip.mov (uploadedInode) is deleted and a stale
// downgrade row sits directly at formerInode (LocalOnly=false), LookupByInode
// must return nil (ESTALE) and YieldInode must re-home it onto an apart inode.
func TestFileIdentitiesDowngradeStaleRowWhenClipDeletedReturnsStale(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "mirror.db")
	s, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Insert(MakeEntry("clip.mov", false, 4096, time.Now(), uploadedInode)); err != nil {
		t.Fatal(err)
	}
	s.NoteFileInode("clip.mov", formerInode, uploadedInode)
	// Simulate downgrade binary inserting clip_v1.mov directly at formerInode and deleting clip.mov.
	if err := s.Insert(MakeEntry("clip_v1.mov", false, 6, time.Now(), formerInode)); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("clip.mov"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if e := s2.LookupByInode(formerInode); e != nil {
		t.Fatalf("stale downgrade row hijacked superseded handle %d: got %+v, want nil (ESTALE)", formerInode, e)
	}
	// Subsequent folder read of clip_v1.mov must move it onto a temporary apart inode.
	reread := MakeEntry("clip_v1.mov", false, 6, time.Now(), formerInode)
	s2.YieldInode(reread, 1)
	if !syntheticInode(reread.Inode) {
		t.Fatalf("saveHolds failed to yield superseded inode %d for stale downgrade row: got %x", formerInode, reread.Inode)
	}
}

// SAVE-14 review finding 4: non-exact BatchDrainComplete with RAM cache evicted
// must still persist it.Inode -> landed in SQLite so RAM and SQLite do not diverge.
func TestFileIdentitiesBatchDrainCompleteEvictedCachePersists(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "mirror.db")
	s, sp := openPersistentStoreWithSpool(t, dbPath)

	id := seedReadyRow(t, s, sp, "clip.mov", 4096)
	if err := s.Insert(MakeEntry("clip.mov", false, 4096, time.Unix(1700000000, 0), formerInode)); err != nil {
		t.Fatal(err)
	}
	// Evict clip.mov from RAM pathCache before non-exact BatchDrainComplete.
	s.mu.Lock()
	delete(s.pathCache, "clip.mov")
	delete(s.inodeCache, formerInode)
	s.mu.Unlock()

	results, err := s.BatchDrainComplete([]DrainCommitItem{{
		SpoolID:         id,
		NFSPath:         "clip.mov",
		SpoolFile:       "/spool/files/clip.mov",
		Size:            4096,
		Mtime:           time.Unix(1700000500, 0),
		BackingIdentity: fmt.Sprintf("1:%d", uploadedInode),
		Inode:           formerInode,
	}})
	if err != nil || len(results) != 1 || !results[0].Done {
		t.Fatalf("BatchDrainComplete: %+v, %v", results, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if !s2.SameFile(formerInode, uploadedInode) {
		t.Fatalf("after restart: evicted non-exact BatchDrainComplete lost %d -> %d mapping", formerInode, uploadedInode)
	}
}

// SAVE-14 review finding 5: bulkInsertBatchWithEpoch must NOT mutate RAM or
// persist apart rows for entries skipped as foreground-owned.
func TestFileIdentitiesBulkInsertSkipsApartForForegroundOwned(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "mirror.db")
	s, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	mine := MakeEntry("clip.mov", false, 4096, time.Now(), formerInode)
	mine.LocalOnly = true
	if err := s.Insert(mine); err != nil {
		t.Fatal(err)
	}
	s.SetForegroundOwner(func(p string) bool { return p == "clip_v1.mov" })

	epoch, err := s.CaptureStoreEpoch()
	if err != nil {
		t.Fatal(err)
	}
	incoming := MakeEntry("clip_v1.mov", false, 6, time.Now(), formerInode)
	_, owned, err := s.ReconcileUpsertBatchOwned([]*Entry{incoming}, epoch)
	if err != nil {
		t.Fatal(err)
	}
	if len(owned) != 1 || owned[0] != "clip_v1.mov" {
		t.Fatalf("expected clip_v1.mov skipped as owned, got %v", owned)
	}
	var apartCount int
	if err := s.DB().QueryRow(`SELECT COUNT(*) FROM file_identities WHERE kind = 'A'`).Scan(&apartCount); err != nil {
		t.Fatal(err)
	}
	s.mu.RLock()
	ramApart := len(s.fileInodes.apart)
	s.mu.RUnlock()
	if apartCount != 0 || ramApart != 0 {
		t.Fatalf("spurious apart mapping persisted for skipped foreground-owned row: sql=%d ram=%d", apartCount, ramApart)
	}
}

// SAVE-14 review finding 6: yieldInode serializes RAM and SQLite updates under
// writeMu so concurrent NoteFileInode cannot reorder SQLite opposite to RAM.
func TestFileIdentitiesConcurrentYieldAndNoteFileOrderSafe(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "mirror.db")
	s, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	mine := MakeEntry("clip.mov", false, 4096, time.Now(), formerInode)
	mine.LocalOnly = true
	if err := s.Insert(mine); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				e := MakeEntry(fmt.Sprintf("v_%d_%d.mov", g, i), false, 6, time.Now(), formerInode)
				s.YieldInode(e, 1)
				s.NoteFileInode(e.Path, e.Inode, 9000+uint64(g*100+i))
			}
		}(g)
	}
	wg.Wait()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	for g := 0; g < 4; g++ {
		for i := 0; i < 20; i++ {
			vol := 9000 + uint64(g*100+i)
			if _, ok := s2.fileInodes.apart[vol]; ok {
				t.Fatalf("unexpected apart on volume inode %d", vol)
			}
		}
	}
}

// SAVE-14: when a file born under a local synthetic handle (shown[former]=syn)
// is superseded by a new volume inode while its row still holds syn (or now),
// ShownInode hands out former directly for a separate row restored at former
// (e.g. after a refused offline move), and LookupByInode(former) must resolve
// that restored row instead of returning nil (ESTALE) or misdirecting to the save.
func TestFileIdentitiesLookupByInodeResolvesRestoredRowBesideBornSyntheticShown(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "mirror.db")
	s, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	syn := NewSyntheticInode()
	if err := s.Insert(MakeEntry("x", false, 10, time.Now(), syn)); err != nil {
		t.Fatal(err)
	}
	// File born locally as syn, uploaded as formerInode, then an in-place save at x
	// uploads as uploadedInode while x still keeps its synthetic inode syn.
	s.NoteFileInode("x", syn, formerInode)
	s.NoteFileInode("x", syn, uploadedInode)
	// Refused offline move restores f directly at formerInode.
	if err := s.Insert(MakeEntry("f", false, 5000, time.Now(), formerInode)); err != nil {
		t.Fatal(err)
	}
	check := func(when string, st *Store) {
		t.Helper()
		if got := st.ShownInode(formerInode); got != formerInode {
			t.Fatalf("%s: ShownInode(%d) = %x, want %x", when, formerInode, got, formerInode)
		}
		if e := st.LookupByInode(formerInode); e == nil || e.Path != "f" || e.Size != 5000 {
			t.Fatalf("%s: LookupByInode(%d) = %+v, want f (5000)", when, formerInode, e)
		}
		if e := st.LookupByInode(syn); e == nil || e.Path != "x" || e.Size != 10 {
			t.Fatalf("%s: LookupByInode(%x) = %+v, want x (10)", when, syn, e)
		}
	}
	check("before restart", s)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	check("after restart", s2)
}
