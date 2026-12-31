package respproxy

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
)

// TestEnforceHardLinkFinalUnlink verifies PROXY-3: in enforce mode with trash
// enabled, deleting both names of 100 hard-linked files succeeds with zero
// refusals, bg trash cleanup reclaims all metadata and space, and trash-only
// and unpaired trash/parent writes remain strictly refused.
func TestEnforceHardLinkFinalUnlink(t *testing.T) {
	r, db := cleanupScopeRig(t, 1)
	ctx := context.Background()
	mctx := meta.Background()

	ma := scopeClient(t, r, "mac1", nil)
	bg := scopeClient(t, r, "bg1", func(c *meta.Config) { c.MaxDeletes = 2 })

	baseSpace, err := db.Get(ctx, "usedSpace").Int64()
	if err != nil {
		t.Fatalf("read baseline usedSpace: %v", err)
	}
	baseInodes, err := db.Get(ctx, "totalInodes").Int64()
	if err != nil {
		t.Fatalf("read baseline totalInodes: %v", err)
	}

	const count = 100
	inodes := make([]meta.Ino, count)
	for i := 0; i < count; i++ {
		var ino meta.Ino
		var attr meta.Attr
		nameA := fmt.Sprintf("hl-%03d-a", i)
		nameB := fmt.Sprintf("hl-%03d-b", i)
		parentB := meta.Ino(3)
		if i%2 == 1 {
			parentB = 5 // subdir inside the same project A
		}
		if st := ma.Create(mctx, 3, nameA, 0o644, 0, 0, &ino, &attr); st != 0 {
			t.Fatalf("create %s: %v", nameA, st)
		}
		var id uint64
		if st := ma.NewSlice(mctx, &id); st != 0 {
			t.Fatalf("new slice %d: %v", i, st)
		}
		if st := ma.Write(mctx, ino, 0, 0, meta.Slice{Id: id, Size: 4096, Len: 4096}, time.Now()); st != 0 {
			t.Fatalf("write %s: %v", nameA, st)
		}
		_ = ma.Close(mctx, ino)
		if st := ma.Link(mctx, ino, parentB, nameB, &attr); st != 0 {
			t.Fatalf("link %s -> %s: %v", nameA, nameB, st)
		}
		inodes[i] = ino

		// Delete first link (moves link A into hourly trash dir; p<ino> now holds
		// both the live parent and the trash parent).
		if st := ma.Unlink(mctx, 3, nameA); st != 0 {
			t.Fatalf("first unlink %s: %v", nameA, st)
		}
		// While the second link is still live, deleting the second (final) link
		// must succeed without BG_ONLY refusal.
		if st := ma.Unlink(mctx, parentB, nameB); st != 0 {
			t.Fatalf("second (final) unlink %s: %v", nameB, st)
		}
	}

	noRefusals(t, r, "mac1", "100 hard-linked files unlinked completely")

	// After both live links are deleted, the file lives solely in ns:trash:
	// mac1 must still be refused BG_ONLY on any non-restore write to it.
	trashed := inodes[0]
	rc1 := r.conn(t, "mac1")
	wantDeny(t, rc1.do("HSET", "x"+inoStr(uint64(trashed)), "user.k", "v"), ReasonBGOnly, "write to completely trashed hard-linked inode")
	wantDeny(t, txn(rc1, []string{"DEL", "p" + inoStr(uint64(trashed))}), ReasonBGOnly, "DEL p<ino> on completely trashed inode")

	// bg cleans up the expired hourly trash directory; all inodes, parent maps,
	// chunks, delfiles, and space must be reclaimed.
	var deleted int64
	bg.CleanupTrashBefore(mctx, time.Now().Add(2*time.Hour), func(n int) { deleted += int64(n) })
	if deleted < count*2 {
		t.Fatalf("bg trash cleanup deleted %d entries, want at least %d", deleted, count*2)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && db.ZCard(ctx, "delfiles").Val() != 0 {
		time.Sleep(25 * time.Millisecond)
	}
	if n := db.ZCard(ctx, "delfiles").Val(); n != 0 {
		t.Fatalf("delfiles not drained after bg cleanup: %d remaining", n)
	}
	for _, ino := range inodes {
		s := inoStr(uint64(ino))
		if db.Exists(ctx, "i"+s, "p"+s, "c"+s+"_0").Val() != 0 {
			t.Fatalf("metadata remained for inode %s after bg trash cleanup", s)
		}
	}
	afterSpace, err := db.Get(ctx, "usedSpace").Int64()
	if err != nil {
		t.Fatalf("read after usedSpace: %v", err)
	}
	afterInodes, err := db.Get(ctx, "totalInodes").Int64()
	if err != nil {
		t.Fatalf("read after totalInodes: %v", err)
	}
	if afterSpace != baseSpace {
		t.Fatalf("usedSpace = %d, want baseline %d (space not reclaimed)", afterSpace, baseSpace)
	}
	if afterInodes != baseInodes {
		t.Fatalf("totalInodes = %d, want baseline %d (inodes not reclaimed)", afterInodes, baseInodes)
	}
	noRefusals(t, r, "bg1", "bg trash cleanup of hard-linked files")
}

// TestEnforceHardLinkTrashSecurityWalls verifies that allowing writes/unlinks
// on a hard-linked file with a remaining live link never permits unauthorized
// trash purges, forged trash entries, trash parent-map tampering, hiding p<n>,
// cross-project deletes, or bypassing lease checks.
func TestEnforceHardLinkTrashSecurityWalls(t *testing.T) {
	r, db := cleanupScopeRig(t, 1)
	ctx := context.Background()
	mctx := meta.Background()

	ma := scopeClient(t, r, "mac1", nil)
	var ino meta.Ino
	var attr meta.Attr
	if st := ma.Create(mctx, 3, "keep-a", 0o644, 0, 0, &ino, &attr); st != 0 {
		t.Fatalf("create: %v", st)
	}
	_ = ma.Close(mctx, ino)
	if st := ma.Link(mctx, ino, 3, "keep-b", &attr); st != 0 {
		t.Fatalf("link: %v", st)
	}
	if st := ma.Unlink(mctx, 3, "keep-a"); st != 0 {
		t.Fatalf("first unlink: %v", st)
	}

	// Find the hourly trash directory and trashed entry name.
	var trashDir uint64
	for _, raw := range db.HGetAll(ctx, "d"+inoStr(TrashInode)).Val() {
		if n, ok := entryInode([]byte(raw)); ok {
			trashDir = n
		}
	}
	if trashDir <= TrashInode {
		t.Fatalf("expected hourly trash dir, got %d", trashDir)
	}
	trashName := fmt.Sprintf("3-%d-keep-a", ino)
	if !db.HExists(ctx, "d"+inoStr(trashDir), trashName).Val() {
		t.Fatalf("expected trash entry %q in d%d", trashName, trashDir)
	}
	n := uint64(ino)
	rc1 := r.conn(t, "mac1")
	rc2 := r.conn(t, "mac2")

	// Live link in A is still writable by mac1 (its holder), not by mac2.
	mustOK(t, rc1.do("HSET", "x"+inoStr(n), "user.ok", "1"), "mac1 writes live+trashed hard-linked file")
	wantDeny(t, rc2.do("HSET", "x"+inoStr(n), "user.bad", "1"), ReasonLeaseHeld, "mac2 writes mac1's live+trashed file")
	wantDeny(t, txn(rc2,
		[]string{"HDEL", "d3", "keep-b"},
		[]string{"SET", "i" + inoStr(n), string((&meta.Attr{Typ: meta.TypeFile, Mode: 0o644, Nlink: 2}).Marshal())},
		[]string{"HSET", "d" + inoStr(trashDir), fmt.Sprintf("3-%d-keep-b", ino), mkEntry(typeFile, n)},
		[]string{"HINCRBY", "p" + inoStr(n), inoStr(trashDir), "1"},
		[]string{"HINCRBY", "p" + inoStr(n), "3", "-1"},
	), ReasonLeaseHeld, "mac2 unlinks mac1's live+trashed file")

	// Cross-project hard link into B (held by mac2) stays refused XPROJECT.
	wantDeny(t, txn(rc1,
		[]string{"SET", "i" + inoStr(n), string((&meta.Attr{Typ: meta.TypeFile, Mode: 0o644, Nlink: 3}).Marshal())},
		[]string{"HSET", "d4", "xproj", mkEntry(typeFile, n)},
		[]string{"HINCRBY", "p" + inoStr(n), "4", "1"},
	), ReasonXProject, "cross-project link from live+trashed file")

	// mac1 (even while holding A) cannot tamper with trash entries or trash parent counts.
	wantDeny(t, txn(rc1, []string{"HDEL", "d" + inoStr(trashDir), trashName}), ReasonBGOnly, "purge trash entry without restore")
	wantDeny(t, txn(rc1, []string{"HSET", "d" + inoStr(trashDir), fmt.Sprintf("3-%d-forged", ino), mkEntry(typeFile, n)}), ReasonBGOnly, "forged trash entry without unlink")
	wantDeny(t, txn(rc1, []string{"DEL", "p" + inoStr(n)}), ReasonBGOnly, "DEL p<n> while trash parent active")
	wantDeny(t, txn(rc1, []string{"HINCRBY", "p" + inoStr(n), inoStr(trashDir), "-1"}), ReasonBGOnly, "decrement trash parent without restore")
	wantDeny(t, txn(rc1, []string{"HDEL", "p" + inoStr(n), inoStr(trashDir)}), ReasonBGOnly, "HDEL trash parent field")
	wantDeny(t, txn(rc1, []string{"HSET", "p" + inoStr(n), inoStr(trashDir), "0"}), ReasonBGOnly, "HSET trash parent field")
	wantDeny(t, txn(rc1, []string{"HINCRBY", "p" + inoStr(n), inoStr(trashDir), "1"}), ReasonBGOnly, "increment trash parent without trash dentry")
	wantDeny(t, txn(rc1,
		[]string{"HSET", "d3", "keep-c", mkEntry(typeFile, n)},
		[]string{"SET", "i" + inoStr(n), string((&meta.Attr{Typ: meta.TypeFile, Mode: 0o644, Nlink: 1, Parent: 3}).Marshal())},
	), ReasonUnknownKey, "reset Attr.Parent != 0 while trash parent active")

	// A single-link trashed file remains strictly BG_ONLY outside a restore.
	var single meta.Ino
	if st := ma.Create(mctx, 3, "single", 0o644, 0, 0, &single, &attr); st != 0 {
		t.Fatalf("create single: %v", st)
	}
	_ = ma.Close(mctx, single)
	if st := ma.Unlink(mctx, 3, "single"); st != 0 {
		t.Fatalf("unlink single: %v", st)
	}
	wantDeny(t, rc1.do("HSET", "x"+inoStr(uint64(single)), "user.bad", "1"), ReasonBGOnly, "write to single-link trashed file")

	// Finally, legitimate final-link deletion of keep-b still succeeds.
	if st := ma.Unlink(mctx, 3, "keep-b"); st != 0 {
		t.Fatalf("final unlink keep-b: %v", st)
	}
	// And once keep-b is gone, keep-a/keep-b inode is now trash-only -> BG_ONLY.
	wantDeny(t, rc1.do("HSET", "x"+inoStr(n), "user.after", "1"), ReasonBGOnly, "write after final link deleted")
}

// TestEnforceHardLinkTrashedInodeAndDeltaGuards covers the adversarial review
// findings for PROXY-3:
//  1. Non-SET/SETNX writes on i<n> (DEL, UNLINK, EXPIRE, PEXPIRE, RENAME) are
//     refused BG_ONLY while hasTrashParent is true, even if a live link exists.
//  2. Trash-parent HINCRBY deltas on p<n> must match the exact net count of
//     distinct trash entries placed minus removed in that trashDir (blocking
//     over-decrement on partial restore, duplicate HDEL inflation, and
//     over-increment on unlink).
func TestEnforceHardLinkTrashedInodeAndDeltaGuards(t *testing.T) {
	r, db := cleanupScopeRig(t, 1)
	ctx := context.Background()
	mctx := meta.Background()

	ma := scopeClient(t, r, "mac1", nil)
	var ino meta.Ino
	var attr meta.Attr
	if st := ma.Create(mctx, 3, "l1", 0o644, 0, 0, &ino, &attr); st != 0 {
		t.Fatalf("create: %v", st)
	}
	var id uint64
	if st := ma.NewSlice(mctx, &id); st != 0 {
		t.Fatalf("new slice: %v", st)
	}
	if st := ma.Write(mctx, ino, 0, 0, meta.Slice{Id: id, Size: 4096, Len: 4096}, time.Now()); st != 0 {
		t.Fatalf("write: %v", st)
	}
	_ = ma.Close(mctx, ino)
	if st := ma.Link(mctx, ino, 3, "l2", &attr); st != 0 {
		t.Fatalf("link l2: %v", st)
	}
	if st := ma.Link(mctx, ino, 3, "l3", &attr); st != 0 {
		t.Fatalf("link l3: %v", st)
	}
	// Move l1 and l2 into trash; l3 remains live so p<ino> = {3: 1, trashDir: 2}.
	if st := ma.Unlink(mctx, 3, "l1"); st != 0 {
		t.Fatalf("unlink l1: %v", st)
	}
	if st := ma.Unlink(mctx, 3, "l2"); st != 0 {
		t.Fatalf("unlink l2: %v", st)
	}

	var trashDir uint64
	for _, raw := range db.HGetAll(ctx, "d"+inoStr(TrashInode)).Val() {
		if n, ok := entryInode([]byte(raw)); ok {
			trashDir = n
		}
	}
	if trashDir <= TrashInode {
		t.Fatalf("expected hourly trash dir, got %d", trashDir)
	}
	n := uint64(ino)
	rc1 := r.conn(t, "mac1")
	trash1 := fmt.Sprintf("3-%d-l1", ino)
	trash2 := fmt.Sprintf("3-%d-l2", ino)

	// Finding 1.1 & R2-1.1: DEL / UNLINK and SET with expiry options (PX/EX/PXAT/EXAT)
	// on i<n> while hasTrashParent == true are refused BG_ONLY for mac1 (and
	// EXPIRE/PEXPIRE/RENAME are refused even earlier by keepsKind with FILES_ONLY).
	validHardlinkAttr := string((&meta.Attr{Typ: meta.TypeFile, Mode: 0o644, Nlink: 3}).Marshal())
	wantDeny(t, txn(rc1,
		[]string{"DEL", "i" + inoStr(n)},
		[]string{"ZADD", "delfiles", "1700000000", inoStr(n) + ":4096"},
	), ReasonBGOnly, "mac1 DEL i<n> + ZADD delfiles while trash parent active")
	wantDeny(t, txn(rc1, []string{"UNLINK", "i" + inoStr(n)}), ReasonBGOnly, "mac1 UNLINK i<n> while trash parent active")
	wantDeny(t, rc1.do("SET", "i"+inoStr(n), validHardlinkAttr, "PX", "10"), ReasonBGOnly, "mac1 SET i<n> PX 10 while trash parent active")
	wantDeny(t, rc1.do("SET", "i"+inoStr(n), validHardlinkAttr, "EX", "1"), ReasonBGOnly, "mac1 SET i<n> EX 1 while trash parent active")
	wantDeny(t, rc1.do("SET", "i"+inoStr(n), validHardlinkAttr, "PXAT", "1"), ReasonBGOnly, "mac1 SET i<n> PXAT 1 while trash parent active")
	wantDeny(t, rc1.do("SET", "i"+inoStr(n), validHardlinkAttr, "EXAT", "1"), ReasonBGOnly, "mac1 SET i<n> EXAT 1 while trash parent active")
	wantDeny(t, rc1.do("EXPIRE", "i"+inoStr(n), "1"), ReasonFilesOnly, "mac1 EXPIRE i<n> while trash parent active")
	wantDeny(t, rc1.do("PEXPIRE", "i"+inoStr(n), "100"), ReasonFilesOnly, "mac1 PEXPIRE i<n> while trash parent active")
	wantDeny(t, rc1.do("RENAME", "i"+inoStr(n), "i999999"), ReasonFilesOnly, "mac1 RENAME i<n> while trash parent active")

	// For non-Mac principals (farm1, which bypasses Mac-only keepsKind), our
	// placeUnit nonSetInode guard catches ALL non-SET/SETNX writes (DEL, UNLINK,
	// EXPIRE, PEXPIRE, RENAME) on i<n> with BG_ONLY while hasTrashParent is true.
	farm := scopeClient(t, r, "farm1", nil)
	var jmDir, derivDir, assetDir, dIno meta.Ino
	if st := farm.Mkdir(mctx, 1, ".juicemount", 0o755, 0, 0, &jmDir, &attr); st != 0 {
		t.Fatalf("mkdir .juicemount: %v", st)
	}
	if st := farm.Mkdir(mctx, jmDir, "derivatives", 0o755, 0, 0, &derivDir, &attr); st != 0 {
		t.Fatalf("mkdir derivatives: %v", st)
	}
	if st := farm.Mkdir(mctx, derivDir, "asset1", 0o755, 0, 0, &assetDir, &attr); st != 0 {
		t.Fatalf("mkdir asset1: %v", st)
	}
	if st := farm.Create(mctx, assetDir, "d1", 0o644, 0, 0, &dIno, &attr); st != 0 {
		t.Fatalf("farm create d1: %v", st)
	}
	_ = farm.Close(mctx, dIno)
	if st := farm.Link(mctx, dIno, assetDir, "d2", &attr); st != 0 {
		t.Fatalf("farm link d2: %v", st)
	}
	if st := farm.Unlink(mctx, assetDir, "d1"); st != 0 {
		t.Fatalf("farm unlink d1 into trash: %v", st)
	}
	dn := uint64(dIno)
	farmRC := r.conn(t, "farm1")
	wantDeny(t, txn(farmRC, []string{"DEL", "i" + inoStr(dn)}), ReasonBGOnly, "farm DEL i<n> while trash parent active")
	wantDeny(t, txn(farmRC, []string{"UNLINK", "i" + inoStr(dn)}), ReasonBGOnly, "farm UNLINK i<n> while trash parent active")
	wantDeny(t, farmRC.do("EXPIRE", "i"+inoStr(dn), "1"), ReasonBGOnly, "farm EXPIRE i<n> while trash parent active")
	wantDeny(t, farmRC.do("PEXPIRE", "i"+inoStr(dn), "100"), ReasonBGOnly, "farm PEXPIRE i<n> while trash parent active")
	wantDeny(t, farmRC.do("RENAME", "i"+inoStr(dn), "i999999"), ReasonBGOnly, "farm RENAME i<n> while trash parent active")
	if db.Exists(ctx, "i"+inoStr(n)).Val() != 1 || db.Exists(ctx, "i"+inoStr(dn)).Val() != 1 {
		t.Fatalf("trashed inode was deleted despite BG_ONLY guard")
	}

	// Finding 1.2: Over-decrement p<n>[trashDir] on partial restore (1 entry restored, -2 delta).
	wantDeny(t, txn(rc1,
		[]string{"HDEL", "d" + inoStr(trashDir), trash1},
		[]string{"HSET", "d3", "l1-restored", mkEntry(typeFile, n)},
		[]string{"HINCRBY", "p" + inoStr(n), inoStr(trashDir), "-2"},
		[]string{"HINCRBY", "p" + inoStr(n), "3", "1"},
	), ReasonBGOnly, "over-decrement p<n>[trashDir] by -2 on single restore")

	// Multi-command split over-decrement (two -1s for a single restore).
	wantDeny(t, txn(rc1,
		[]string{"HDEL", "d" + inoStr(trashDir), trash1},
		[]string{"HSET", "d3", "l1-restored", mkEntry(typeFile, n)},
		[]string{"HINCRBY", "p" + inoStr(n), inoStr(trashDir), "-1"},
		[]string{"HINCRBY", "p" + inoStr(n), inoStr(trashDir), "-1"},
		[]string{"HINCRBY", "p" + inoStr(n), "3", "1"},
	), ReasonBGOnly, "split -1/-1 over-decrement on single restore")

	// Duplicate HDEL of the same trash entry name must not inflate removed count to 2.
	wantDeny(t, txn(rc1,
		[]string{"HDEL", "d" + inoStr(trashDir), trash1},
		[]string{"HDEL", "d" + inoStr(trashDir), trash1},
		[]string{"HSET", "d3", "l1-restored", mkEntry(typeFile, n)},
		[]string{"HINCRBY", "p" + inoStr(n), inoStr(trashDir), "-2"},
		[]string{"HINCRBY", "p" + inoStr(n), "3", "1"},
	), ReasonBGOnly, "duplicate HDEL inflating removed count to -2")

	// Over-increment p<n>[trashDir] on unlink (+999999 for 1 trash entry placed).
	wantDeny(t, txn(rc1,
		[]string{"HDEL", "d3", "l3"},
		[]string{"HSET", "d" + inoStr(trashDir), fmt.Sprintf("3-%d-l3", ino), mkEntry(typeFile, n)},
		[]string{"HINCRBY", "p" + inoStr(n), inoStr(trashDir), "999999"},
		[]string{"HINCRBY", "p" + inoStr(n), "3", "-1"},
	), ReasonBGOnly, "over-increment p<n>[trashDir] by +999999 on single unlink")

	// Exact legitimate partial restore (-1 for 1 entry restored) succeeds, leaving trash2 intact.
	mustOK(t, txn(rc1,
		[]string{"HDEL", "d" + inoStr(trashDir), trash1},
		[]string{"HSET", "d3", "l1-restored", mkEntry(typeFile, n)},
		[]string{"HINCRBY", "p" + inoStr(n), inoStr(trashDir), "-1"},
		[]string{"HINCRBY", "p" + inoStr(n), "3", "1"},
	), "legitimate single restore with exact -1 delta")
	if got := db.HGet(ctx, "p"+inoStr(n), inoStr(trashDir)).Val(); got != "1" {
		t.Fatalf("p%d[%d] = %q, want 1", n, trashDir, got)
	}
	if !db.HExists(ctx, "d"+inoStr(trashDir), trash2).Val() {
		t.Fatalf("trash entry %q missing", trash2)
	}
	// DEL p<n> is still refused because trash2 still holds p<n>[trashDir] == 1.
	wantDeny(t, txn(rc1, []string{"DEL", "p" + inoStr(n)}), ReasonBGOnly, "DEL p<n> while second trash link still active")
}
