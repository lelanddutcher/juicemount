package respproxy

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
)

// TestEnforceFarmDerivativeCleanup verifies PROXY-4: in enforce mode, when the
// farm removes or replaces derivative files without trash under
// /.juicemount/derivatives/, its deleteChunk transactions (DEL c<ino>_<idx> +
// HINCRBY sliceRef -1) and delfiles/sliceRef drops succeed with zero
// UNKNOWN_KEY refusals and reclaim all chunk/delfiles/space state.
func TestEnforceFarmDerivativeCleanup(t *testing.T) {
	t.Run("unlink_without_trash_1000_thumbnails", func(t *testing.T) {
		r, db := cleanupScopeRig(t, 1)
		ctx := context.Background()
		mctx := meta.Background()

		farm := scopeClient(t, r, "farm1", func(c *meta.Config) {
			c.MaxDeletes = 2
		})
		// Set up /.juicemount/derivatives/asset1 under root (1).
		var jmDir, derivDir, assetDir meta.Ino
		var attr meta.Attr
		if st := farm.Mkdir(mctx, 1, ".juicemount", 0o755, 0, 0, &jmDir, &attr); st != 0 {
			t.Fatalf("mkdir .juicemount: %v", st)
		}
		if st := farm.Mkdir(mctx, jmDir, "derivatives", 0o755, 0, 0, &derivDir, &attr); st != 0 {
			t.Fatalf("mkdir derivatives: %v", st)
		}
		if st := farm.Mkdir(mctx, derivDir, "asset1", 0o755, 0, 0, &assetDir, &attr); st != 0 {
			t.Fatalf("mkdir asset1: %v", st)
		}

		// Record baseline after creating the derivative directories.
		baseSpace, err := db.Get(ctx, "usedSpace").Int64()
		if err != nil {
			t.Fatalf("baseline usedSpace: %v", err)
		}
		baseInodes, err := db.Get(ctx, "totalInodes").Int64()
		if err != nil {
			t.Fatalf("baseline totalInodes: %v", err)
		}

		const count = 1000
		for i := 0; i < count; i++ {
			var ino meta.Ino
			name := fmt.Sprintf("thumb-%04d.jpg", i)
			if st := farm.Create(mctx, assetDir, name, 0o644, 0, 0, &ino, &attr); st != 0 {
				t.Fatalf("create %s: %v", name, st)
			}
			var id uint64
			if st := farm.NewSlice(mctx, &id); st != 0 {
				t.Fatalf("new slice %d: %v", i, st)
			}
			if st := farm.Write(mctx, ino, 0, 0, meta.Slice{Id: id, Size: 4096, Len: 4096}, time.Now()); st != 0 {
				t.Fatalf("write %s: %v", name, st)
			}
			_ = farm.Close(mctx, ino)
			// Remove without trash (skipCheckTrash = true).
			if st := farm.Unlink(mctx, assetDir, name, true); st != 0 {
				t.Fatalf("unlink without trash %s: %v", name, st)
			}
		}

		// Wait for JuiceFS's async doDeleteFileData_ to finish all 1,000 deletions.
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) && db.ZCard(ctx, "delfiles").Val() != 0 {
			time.Sleep(25 * time.Millisecond)
		}
		if n := db.ZCard(ctx, "delfiles").Val(); n != 0 {
			t.Fatalf("delfiles still has %d entries after farm cleanup", n)
		}
		if keys := db.Keys(ctx, "c*_*").Val(); len(keys) != 0 {
			t.Fatalf("chunk lists remained after farm cleanup: %d keys (first: %s)", len(keys), keys[0])
		}
		afterSpace, _ := db.Get(ctx, "usedSpace").Int64()
		afterInodes, _ := db.Get(ctx, "totalInodes").Int64()
		if afterSpace != baseSpace || afterInodes != baseInodes {
			t.Fatalf("space/inodes not reclaimed: got (%d, %d), want (%d, %d)", afterSpace, afterInodes, baseSpace, baseInodes)
		}

		noRefusals(t, r, "farm1", "1000 derivative thumbnails removed without trash")

		// Validity gate: prove DEL c<ino>_<idx> txn actually executed for all 1,000 files.
		var delChunks int64
		for _, row := range r.tp.Stats.Snapshot().Rows {
			if row.Cmd == "DEL" && row.Shape == ShapeChunk && row.Ctx == "txn" {
				delChunks += row.Count
			}
		}
		if delChunks < count {
			t.Fatalf("expected at least %d DEL c<ino>_<idx> txns, saw %d", count, delChunks)
		}
	})

	t.Run("atomic_rename_replace_trash_disabled", func(t *testing.T) {
		r, db := cleanupScopeRig(t, 0)
		ctx := context.Background()
		mctx := meta.Background()

		farm := scopeClient(t, r, "farm1", func(c *meta.Config) {
			c.MaxDeletes = 2
		})
		var jmDir, derivDir, assetDir meta.Ino
		var attr meta.Attr
		if st := farm.Mkdir(mctx, 1, ".juicemount", 0o755, 0, 0, &jmDir, &attr); st != 0 {
			t.Fatalf("mkdir .juicemount: %v", st)
		}
		if st := farm.Mkdir(mctx, jmDir, "derivatives", 0o755, 0, 0, &derivDir, &attr); st != 0 {
			t.Fatalf("mkdir derivatives: %v", st)
		}
		if st := farm.Mkdir(mctx, derivDir, "asset1", 0o755, 0, 0, &assetDir, &attr); st != 0 {
			t.Fatalf("mkdir asset1: %v", st)
		}

		writeDeriv := func(name string) meta.Ino {
			t.Helper()
			var ino meta.Ino
			if st := farm.Create(mctx, assetDir, name, 0o644, 0, 0, &ino, &attr); st != 0 {
				t.Fatalf("create %s: %v", name, st)
			}
			var id uint64
			if st := farm.NewSlice(mctx, &id); st != 0 {
				t.Fatalf("new slice: %v", st)
			}
			if st := farm.Write(mctx, ino, 0, 0, meta.Slice{Id: id, Size: 4096, Len: 4096}, time.Now()); st != 0 {
				t.Fatalf("write %s: %v", name, st)
			}
			_ = farm.Close(mctx, ino)
			return ino
		}

		first := writeDeriv("thumb.jpg")
		baseSpace, _ := db.Get(ctx, "usedSpace").Int64()
		baseInodes, _ := db.Get(ctx, "totalInodes").Int64()

		var replaced []meta.Ino
		replaced = append(replaced, first)
		for i := 0; i < 20; i++ {
			tmp := writeDeriv(fmt.Sprintf(".thumb.tmp-%d", i))
			if st := farm.Rename(mctx, assetDir, fmt.Sprintf(".thumb.tmp-%d", i), assetDir, "thumb.jpg", 0, nil, nil); st != 0 {
				t.Fatalf("rename replace %d: %v", i, st)
			}
			if i < 19 {
				replaced = append(replaced, tmp)
			}
		}

		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) && db.ZCard(ctx, "delfiles").Val() != 0 {
			time.Sleep(25 * time.Millisecond)
		}
		if n := db.ZCard(ctx, "delfiles").Val(); n != 0 {
			t.Fatalf("delfiles still has %d entries after rename replace", n)
		}
		for _, ino := range replaced {
			if db.Exists(ctx, "c"+inoStr(uint64(ino))+"_0").Val() != 0 {
				t.Fatalf("replaced chunk c%d_0 remained", ino)
			}
		}
		afterSpace, _ := db.Get(ctx, "usedSpace").Int64()
		afterInodes, _ := db.Get(ctx, "totalInodes").Int64()
		if afterSpace != baseSpace || afterInodes != baseInodes {
			t.Fatalf("space/inodes drifted after replace: got (%d, %d), want (%d, %d)", afterSpace, afterInodes, baseSpace, baseInodes)
		}
		noRefusals(t, r, "farm1", "atomic derivative rename replace")
	})
}

// TestEnforceAbsentChunkCleanupSecurityWalls verifies that allowing a
// principal's own deleteChunk for an inode it deleted with ZADD delfiles +
// DEL i<ino> never weakens UNKNOWN_KEY, lease, or principal-isolation walls.
func TestEnforceAbsentChunkCleanupSecurityWalls(t *testing.T) {
	r, db := cleanupScopeRig(t, 1)
	ctx := context.Background()

	farmRC := r.conn(t, "farm1")
	mac1RC := r.conn(t, "mac1")
	mac2RC := r.conn(t, "mac2")
	davRC := r.conn(t, "dav1")

	// Prepare /.juicemount/derivatives/asset1 and a derivative file owned by farm1.
	lo, _ := allocInodes(t, farmRC)
	dirAttr := func(parent uint64) string {
		return string((&meta.Attr{Typ: meta.TypeDirectory, Mode: 0o755, Nlink: 2, Parent: meta.Ino(parent), Length: 4096}).Marshal())
	}
	fileAttr := func(parent uint64) string {
		return string((&meta.Attr{Typ: meta.TypeFile, Mode: 0o644, Nlink: 1, Parent: meta.Ino(parent), Length: 4096}).Marshal())
	}
	jmIno, derivIno, assetIno, fileIno := lo, lo+1, lo+2, lo+3
	mustOK(t, txn(farmRC, []string{"SET", "i" + inoStr(jmIno), dirAttr(1)}, []string{"HSET", "d1", ".juicemount", mkEntry(typeDir, jmIno)}), "mkdir .juicemount")
	mustOK(t, txn(farmRC, []string{"SET", "i" + inoStr(derivIno), dirAttr(jmIno)}, []string{"HSET", "d" + inoStr(jmIno), "derivatives", mkEntry(typeDir, derivIno)}), "mkdir derivatives")
	mustOK(t, txn(farmRC, []string{"SET", "i" + inoStr(assetIno), dirAttr(derivIno)}, []string{"HSET", "d" + inoStr(derivIno), "asset1", mkEntry(typeDir, assetIno)}), "mkdir asset1")
	mustOK(t, txn(farmRC, []string{"SET", "i" + inoStr(fileIno), fileAttr(assetIno)}, []string{"HSET", "d" + inoStr(assetIno), "t.jpg", mkEntry(typeFile, fileIno)}), "create t.jpg")

	// Seed a chunk directly in Redis for fileIno and for live project B file (11).
	chunkKey := "c" + inoStr(fileIno) + "_0"
	sliceVal := mkSlice(9001, 4096)
	db.RPush(ctx, chunkKey, sliceVal)
	db.HSet(ctx, "sliceRef", "k9001_4096", "0")
	db.RPush(ctx, "c11_0", mkSlice(9002, 4096))

	// 1. Arbitrary unknown key and non-existent inode chunks remain UNKNOWN_KEY.
	wantDeny(t, farmRC.do("DEL", "not_a_juicefs_key"), ReasonUnknownKey, "farm arbitrary unknown key")
	mustOK(t, farmRC.do("WATCH", "c999999_0"), "WATCH non-existent")
	wantDeny(t, txn(farmRC, []string{"DEL", "c999999_0"}), ReasonUnknownKey, "farm DEL chunk of never-deleted absent inode")
	mustOK(t, farmRC.do("UNWATCH"), "UNWATCH")

	// 2. Live file in project B (held by mac2) cannot be deleted by farm1.
	mustOK(t, farmRC.do("WATCH", "c11_0"), "WATCH c11_0")
	wantDeny(t, txn(farmRC, []string{"DEL", "c11_0"}), ReasonLeaseHeld, "farm DEL chunk of live project B file")
	mustOK(t, farmRC.do("UNWATCH"), "UNWATCH")

	// 3. farm1 commits an admitted unlink without trash (DEL i<fileIno> + ZADD delfiles).
	member := inoStr(fileIno) + ":4096"
	mustOK(t, txn(farmRC,
		[]string{"HDEL", "d" + inoStr(assetIno), "t.jpg"},
		[]string{"ZADD", "delfiles", "1700000000", member},
		[]string{"DEL", "i" + inoStr(fileIno)},
		[]string{"INCRBY", "usedSpace", "-4096"},
		[]string{"DECR", "totalInodes"},
	), "farm un-trashed unlink of t.jpg")

	// 4. Another principal (mac2) CANNOT delete farm1's absent chunk.
	mustOK(t, mac2RC.do("WATCH", chunkKey), "mac2 WATCH")
	wantDeny(t, txn(mac2RC, []string{"DEL", chunkKey}, []string{"HINCRBY", "sliceRef", "k9001_4096", "-1"}),
		ReasonUnknownKey, "mac2 DEL chunk of farm1's deleted file")
	mustOK(t, mac2RC.do("UNWATCH"), "mac2 UNWATCH")

	// 5. WebDAV stays PRINCIPAL_READONLY even on absent chunks.
	wantDeny(t, davRC.do("DEL", chunkKey), ReasonPrincipalReadonly, "webdav DEL chunk")

	// 6. Bare DEL outside MULTI is refused even for farm1 itself.
	wantDeny(t, farmRC.do("DEL", chunkKey), ReasonUnknownKey, "farm bare DEL of own absent chunk")

	// 7. Un-WATCHed chunk with sliceRef decrement is still refused BG_ONLY by Guard.
	wantDeny(t, txn(farmRC, []string{"DEL", chunkKey}, []string{"HINCRBY", "sliceRef", "k9001_4096", "-1"}),
		ReasonBGOnly, "farm un-WATCHed deleteChunk with sliceRef decrement")

	// 8. Legitimate WATCHed deleteChunk by farm1 succeeds!
	mustOK(t, farmRC.do("WATCH", chunkKey), "farm WATCH own chunk")
	mustOK(t, txn(farmRC, []string{"DEL", chunkKey}, []string{"HINCRBY", "sliceRef", "k9001_4096", "-1"}),
		"farm WATCHed deleteChunk")

	// 9. farm1's bare ZREM delfiles succeeds and revokes absent-chunk ownership for fileIno.
	mustOK(t, farmRC.do("ZREM", "delfiles", member), "farm ZREM own delfiles")
	mustOK(t, farmRC.do("WATCH", chunkKey), "farm WATCH after ZREM")
	wantDeny(t, txn(farmRC, []string{"DEL", chunkKey}), ReasonUnknownKey, "farm DEL chunk after delfiles ZREM completed")
	mustOK(t, farmRC.do("UNWATCH"), "farm UNWATCH")

	// 10. A txn that queues delfiles with SET i<n> (WITHOUT DEL i<n>) must NOT
	// grant absent-chunk cleanup after i<n> is later removed by someone else.
	mac1Lo, _ := allocInodes(t, mac1RC)
	mustOK(t, txn(mac1RC, []string{"SET", "i" + inoStr(mac1Lo), fileAttr(3)}, []string{"HSET", "d3", "sneaky", mkEntry(typeFile, mac1Lo)}), "mac1 create sneaky")
	mustOK(t, txn(mac1RC,
		[]string{"SET", "i" + inoStr(mac1Lo), fileAttr(3)},
		[]string{"ZADD", "delfiles", "1700000000", inoStr(mac1Lo) + ":4096"},
	), "mac1 ZADD delfiles without DEL i<n>")
	// Simulate i<mac1Lo> later being removed externally.
	db.Del(ctx, "i"+inoStr(mac1Lo))
	db.RPush(ctx, "c"+inoStr(mac1Lo)+"_0", mkSlice(9003, 4096))
	mustOK(t, mac1RC.do("WATCH", "c"+inoStr(mac1Lo)+"_0"), "mac1 WATCH sneaky chunk")
	wantDeny(t, txn(mac1RC, []string{"DEL", "c" + inoStr(mac1Lo) + "_0"}),
		ReasonUnknownKey, "mac1 DEL absent chunk without having committed DEL i<n>")
	mustOK(t, mac1RC.do("UNWATCH"), "mac1 UNWATCH")
}

// TestEnforcePendingDelPerPrincipalCapTTLAndWatchAbort verifies Finding 2.1:
//  1. A principal flooding delfiles entries hits its own per-principal FIFO cap
//     and can NEVER evict another principal's active pendingDel / pendingDelIno.
//  2. Ownership works across pooled connections of the same principal (not tied
//     to one TCP socket).
//  3. Orphaned entries expire automatically after pendingDelTTL.
//  4. A WATCH-aborted EXEC leaves ownsPendingDel == false.
func TestEnforcePendingDelPerPrincipalCapTTLAndWatchAbort(t *testing.T) {
	r, db := cleanupScopeRig(t, 1)
	ctx := context.Background()

	var clock atomic.Int64
	clock.Store(time.Now().UnixNano())
	r.tp.Guard.pendingDelCap = 32
	r.tp.Guard.pendingDelTTL = 10 * time.Minute
	r.tp.Guard.now = func() time.Time { return time.Unix(0, clock.Load()) }

	farmRC1 := r.conn(t, "farm1")
	farmRC2 := r.conn(t, "farm1") // second pooled connection of farm1
	mac2RC := r.conn(t, "mac2")

	lo, _ := allocInodes(t, farmRC1)
	dirAttr := func(parent uint64) string {
		return string((&meta.Attr{Typ: meta.TypeDirectory, Mode: 0o755, Nlink: 2, Parent: meta.Ino(parent), Length: 4096}).Marshal())
	}
	fileAttr := func(parent uint64) string {
		return string((&meta.Attr{Typ: meta.TypeFile, Mode: 0o644, Nlink: 1, Parent: meta.Ino(parent), Length: 4096}).Marshal())
	}
	jmIno, derivIno, assetIno, f1, f2, f3 := lo, lo+1, lo+2, lo+3, lo+4, lo+5
	mustOK(t, txn(farmRC1, []string{"SET", "i" + inoStr(jmIno), dirAttr(1)}, []string{"HSET", "d1", ".juicemount", mkEntry(typeDir, jmIno)}), "mkdir .juicemount")
	mustOK(t, txn(farmRC1, []string{"SET", "i" + inoStr(derivIno), dirAttr(jmIno)}, []string{"HSET", "d" + inoStr(jmIno), "derivatives", mkEntry(typeDir, derivIno)}), "mkdir derivatives")
	mustOK(t, txn(farmRC1, []string{"SET", "i" + inoStr(assetIno), dirAttr(derivIno)}, []string{"HSET", "d" + inoStr(derivIno), "asset1", mkEntry(typeDir, assetIno)}), "mkdir asset1")
	for idx, fi := range []uint64{f1, f2, f3} {
		name := fmt.Sprintf("t%d.jpg", idx)
		mustOK(t, txn(farmRC1, []string{"SET", "i" + inoStr(fi), fileAttr(assetIno)}, []string{"HSET", "d" + inoStr(assetIno), name, mkEntry(typeFile, fi)}), "create "+name)
		db.RPush(ctx, "c"+inoStr(fi)+"_0", mkSlice(uint64(9100+idx), 4096))
		db.HSet(ctx, "sliceRef", fmt.Sprintf("k%d_4096", 9100+idx), "0")
	}

	// 1. farm1 commits un-trashed unlink of f1 and f2 on farmRC1.
	m1 := inoStr(f1) + ":4096"
	m2 := inoStr(f2) + ":4096"
	mustOK(t, txn(farmRC1,
		[]string{"HDEL", "d" + inoStr(assetIno), "t0.jpg"},
		[]string{"ZADD", "delfiles", "1700000000", m1},
		[]string{"DEL", "i" + inoStr(f1)},
	), "farm unlink f1")
	mustOK(t, txn(farmRC1,
		[]string{"HDEL", "d" + inoStr(assetIno), "t1.jpg"},
		[]string{"ZADD", "delfiles", "1700000000", m2},
		[]string{"DEL", "i" + inoStr(f2)},
	), "farm unlink f2")

	// 2. mac2 floods 100 distinct delfiles entries (> 3x per-principal cap of 32).
	zaddArgs := []string{"ZADD", "delfiles"}
	for i := 1; i <= 100; i++ {
		zaddArgs = append(zaddArgs, "1700000000", fmt.Sprintf("11:%d", i))
	}
	mustOK(t, txn(mac2RC, []string{"SET", "i11", fileAttr(4)}, zaddArgs), "mac2 flood delfiles")

	// mac2's oldest entries were FIFO-evicted while its newest remain within cap.
	wantDeny(t, mac2RC.do("ZREM", "delfiles", "11:1"), ReasonBGOnly, "mac2 evicted oldest pendingDel")
	mustOK(t, mac2RC.do("ZREM", "delfiles", "11:100"), "mac2 newest pendingDel still admitted")

	// farm1's active entries MUST survive mac2's flood and work on a DIFFERENT pooled connection (farmRC2)!
	mustOK(t, farmRC2.do("WATCH", "c"+inoStr(f1)+"_0"), "farm2 WATCH f1")
	mustOK(t, txn(farmRC2, []string{"DEL", "c" + inoStr(f1) + "_0"}, []string{"HINCRBY", "sliceRef", "k9100_4096", "-1"}),
		"farm2 deleteChunk survives mac2 flood across pooled conn")
	mustOK(t, farmRC2.do("ZREM", "delfiles", m1), "farm2 ZREM f1 survives mac2 flood")

	// 3. TTL expiration: advance clock past 10m; orphaned f2 expires cleanly.
	clock.Add(int64(11 * time.Minute))
	mustOK(t, farmRC2.do("WATCH", "c"+inoStr(f2)+"_0"), "farm2 WATCH expired f2")
	wantDeny(t, txn(farmRC2, []string{"DEL", "c" + inoStr(f2) + "_0"}, []string{"HINCRBY", "sliceRef", "k9101_4096", "-1"}),
		ReasonUnknownKey, "expired pendingDelIno refused")
	mustOK(t, farmRC2.do("UNWATCH"), "farm2 UNWATCH")
	wantDeny(t, farmRC2.do("ZREM", "delfiles", m2), ReasonBGOnly, "expired pendingDel ZREM refused")

	// 4. WATCH-aborted EXEC leaves ownsPendingDel == false.
	mustOK(t, farmRC1.do("WATCH", "i"+inoStr(f3)), "farm1 WATCH f3")
	// Mutate i<f3> directly in Redis so farmRC1's EXEC aborts (Null Array).
	db.Set(ctx, "i"+inoStr(f3), fileAttr(assetIno), 0)
	v := txn(farmRC1,
		[]string{"HDEL", "d" + inoStr(assetIno), "t2.jpg"},
		[]string{"ZADD", "delfiles", "1700000000", inoStr(f3) + ":4096"},
		[]string{"DEL", "i" + inoStr(f3)},
	)
	if !v.Null {
		t.Fatalf("expected WATCH-aborted null EXEC, got %s", show(v))
	}
	// Verify Guard did not record ownsPendingDel on WATCH abort, and after
	// i<f3> is removed through the proxy (invalidating ancestry cache), farm1
	// is refused UNKNOWN_KEY on DEL c<f3>_0.
	if r.tp.Guard.ownsPendingDel("farm1", f3) {
		t.Fatalf("WATCH-aborted unlink set ownsPendingDel(farm1, %d)", f3)
	}
	bgRC := r.conn(t, "bg1")
	mustOK(t, txn(bgRC, []string{"DEL", "i" + inoStr(f3)}), "bg1 delete i<f3>")
	mustOK(t, farmRC1.do("WATCH", "c"+inoStr(f3)+"_0"), "farm1 WATCH f3 chunk after abort")
	wantDeny(t, txn(farmRC1, []string{"DEL", "c" + inoStr(f3) + "_0"}),
		ReasonUnknownKey, "WATCH-aborted unlink must not grant ownsPendingDel")
	mustOK(t, farmRC1.do("UNWATCH"), "farm1 UNWATCH")
}
