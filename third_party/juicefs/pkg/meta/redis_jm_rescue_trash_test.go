/*
 * JuiceMount-owned test (patch 0060). Not part of upstream JuiceFS.
 *
 * Needs JM_WATCH_BATCH_TEST_REDIS_URL, as redis_watch_batch_test.go.
 */

package meta

import (
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"
)

// A teammate writes into an inode after an upload's replacing rename moved it
// to the trash. A non-root caller rescues it back into its original folder as
// a conflict copy with zero lost bytes, and subsequent writes from the
// teammate's open descriptor continue landing in the rescued file.
func TestJMRescueTrashMovesModifiedFileBack(t *testing.T) {
	m, _ := countedMeta(t)
	withTrash(t, m)
	setWatchBatch(t, true)
	bg := Background()

	var dir Ino
	var dattr Attr
	if st := m.Mkdir(bg, RootInode, "proj", 0o777, 0, 0, &dir, &dattr); st != 0 {
		t.Fatalf("mkdir proj: %v", st)
	}
	var oldIno, stageIno Ino
	var oldAttr, stageAttr Attr
	if st := m.Create(bg, dir, "clip.mov", 0o666, 0, 0, &oldIno, &oldAttr); st != 0 {
		t.Fatalf("create clip.mov: %v", st)
	}
	if st := m.doWrite(bg, oldIno, 0, 0, Slice{Id: 11, Size: 8, Len: 8}, time.Unix(1700000000, 0), new(int), &dirStat{}, &oldAttr); st != 0 {
		t.Fatalf("write initial: %v", st)
	}
	stageName := jmStagePrefix + "0123456789abcdef-1-2-3-clip.mov"
	if st := m.Create(bg, dir, stageName, 0o666, 0, 0, &stageIno, &stageAttr); st != 0 {
		t.Fatalf("create stage: %v", st)
	}

	// Replace clip.mov atomically (patch 0048).
	m.JMRenameExpect(stageIno, JMRenameExpectation{
		Inode:   oldIno,
		MtimeNs: oldAttr.Mtime*1e9 + int64(oldAttr.Mtimensec),
		CtimeNs: oldAttr.Ctime*1e9 + int64(oldAttr.Ctimensec),
		Length:  oldAttr.Length,
	})
	if st := m.Rename(bg, dir, stageName, dir, "clip.mov", 0, nil, nil); st != 0 {
		t.Fatalf("replace rename: %v", st)
	}

	// Verify oldIno is in trash with unchanged size and mtime.
	var trashed Attr
	if st := m.doGetAttr(bg, oldIno, &trashed); st != 0 {
		t.Fatalf("getattr trashed: %v", st)
	}
	if !trashed.Parent.IsTrash() || trashed.Length != 8 || trashed.Mtime != 1700000000 {
		t.Fatalf("unexpected trashed state: %+v", trashed)
	}
	trashDir := trashed.Parent
	trashLeaf := m.trashEntry(dir, oldIno, "clip.mov")

	// Teammate's open fd flushes a late write into oldIno AFTER the rename.
	lateTime := time.Unix(1700000005, 456)
	if st := m.doWrite(bg, oldIno, 0, 8, Slice{Id: 22, Size: 12, Len: 12}, lateTime, new(int), &dirStat{}, &trashed); st != 0 {
		t.Fatalf("teammate late write: %v", st)
	}
	if trashed.Length != 20 || trashed.Mtime != 1700000005 {
		t.Fatalf("late write did not update trashed inode: %+v", trashed)
	}

	// Non-root user rescues oldIno back into dir as a conflict copy.
	userCtx := NewContext(1234, 501, []uint32{20})
	conflict := "clip (conflict teammate 2026-12-29 210000).mov"
	var rescued Attr
	if st := m.JMRescueTrash(userCtx, trashDir, trashLeaf, oldIno, dir, conflict, &rescued); st != 0 {
		t.Fatalf("JMRescueTrash: %v", st)
	}
	if rescued.Parent != dir || rescued.Length != 20 || rescued.Mtime != 1700000005 {
		t.Fatalf("rescued attr mismatch: %+v", rescued)
	}
	// GetAttr (including openfiles cache) must reflect the post-rescue Parent/Length.
	var afterAttr Attr
	if st := m.GetAttr(userCtx, oldIno, &afterAttr); st != 0 || afterAttr.Parent != dir || afterAttr.Length != 20 {
		t.Fatalf("GetAttr after rescue = %+v, st=%v; want parent=%d len=20", afterAttr, st, dir)
	}

	// Trash entry is gone; conflict copy points to oldIno; clip.mov still points to stageIno.
	var got Ino
	if st := m.doLookup(bg, trashDir, trashLeaf, &got, &Attr{}); st != syscall.ENOENT {
		t.Fatalf("trash entry still present: ino=%d st=%v", got, st)
	}
	if st := m.doLookup(bg, dir, conflict, &got, &Attr{}); st != 0 || got != oldIno {
		t.Fatalf("conflict lookup: ino=%d st=%v want %d", got, st, oldIno)
	}
	if st := m.doLookup(bg, dir, "clip.mov", &got, &Attr{}); st != 0 || got != stageIno {
		t.Fatalf("clip.mov lookup: ino=%d st=%v want %d", got, st, stageIno)
	}

	// Teammate's still-open fd writes a second chunk; it lands directly in the rescued conflict copy.
	if st := m.doWrite(bg, oldIno, 0, 20, Slice{Id: 33, Size: 10, Len: 10}, time.Unix(1700000009, 789), new(int), &dirStat{}, &rescued); st != 0 {
		t.Fatalf("teammate follow-up write: %v", st)
	}
	var finalAttr Attr
	if st := m.doGetAttr(bg, oldIno, &finalAttr); st != 0 || finalAttr.Length != 30 || finalAttr.Parent != dir {
		t.Fatalf("final rescued attr: %+v st=%v", finalAttr, st)
	}
	assertNoWatches(t, m)
}

// A concurrent teammate doWrite inside the doRename Redis WATCH window forces a
// transaction retry and fails with EBUSY without moving the file to trash.
func TestJMRescueTrashRenameWatchAbortsOnConcurrentWrite(t *testing.T) {
	e := newExpectTest(t, "new", "old")
	other, _ := newRedisMeta("redis", watchBatchURL(t)[len("redis://"):], testConfig())
	theirs := other.(*redisMeta)
	defer theirs.rdb.Close()
	if _, err := theirs.Load(false); err != nil {
		t.Fatal(err)
	}
	want := e.state(e.inos["old"])
	e.m.JMRenameExpect(e.inos["new"], want)
	once := false
	jmBeforeExec = func() {
		if !once {
			once = true
			if st := theirs.doWrite(Background(), e.inos["old"], 0, 0, Slice{Id: 91, Size: 12, Len: 12}, time.Now(), new(int), &dirStat{}, &Attr{}); st != 0 {
				t.Errorf("concurrent doWrite: %v", st)
			}
		}
	}
	defer func() { jmBeforeExec = nil }()
	if st := e.rename("new", "old", 0); st != syscall.EBUSY || !once {
		t.Fatalf("rename: %v (once=%v), want EBUSY", st, once)
	}
	if e.at("old") != e.inos["old"] || e.at("new") != e.inos["new"] {
		t.Fatalf("unexpected entries after abort: old=%d new=%d", e.at("old"), e.at("new"))
	}
	var got Attr
	if st := e.m.doGetAttr(Background(), e.inos["old"], &got); st != 0 || got.Length != 12 {
		t.Fatalf("teammate write missing: %+v st=%v", got, st)
	}
	assertNoWatches(t, e.m)
}

func TestJMRescueTrashRefusesUnsafeAndEdgeCases(t *testing.T) {
	m, _ := countedMeta(t)
	withTrash(t, m)
	setWatchBatch(t, true)
	bg := Background()

	var dirA, dirB, roDir Ino
	if st := m.Mkdir(bg, RootInode, "a", 0o777, 0, 0, &dirA, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Mkdir(bg, RootInode, "b", 0o777, 0, 0, &dirB, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Mkdir(bg, RootInode, "ro", 0o555, 0, 0, &roDir, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	var f1, fExisting, subDir Ino
	if st := m.Create(bg, dirA, "doc.txt", 0o666, 0, 0, &f1, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Create(bg, dirA, "taken.txt", 0o666, 0, 0, &fExisting, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Mkdir(bg, dirA, "sub", 0o755, 0, 0, &subDir, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Unlink(bg, dirA, "doc.txt"); st != 0 {
		t.Fatal(st)
	}
	if st := m.Rmdir(bg, dirA, "sub"); st != 0 {
		t.Fatal(st)
	}
	var a1, aSub Attr
	if st := m.doGetAttr(bg, f1, &a1); st != 0 || !a1.Parent.IsTrash() {
		t.Fatalf("f1 not in trash: %+v st=%v", a1, st)
	}
	if st := m.doGetAttr(bg, subDir, &aSub); st != 0 || !aSub.Parent.IsTrash() {
		t.Fatalf("subDir not in trash: %+v st=%v", aSub, st)
	}
	trashDir := a1.Parent
	leaf1 := m.trashEntry(dirA, f1, "doc.txt")
	leafSub := m.trashEntry(dirA, subDir, "sub")
	userCtx := NewContext(100, 501, []uint32{20})

	// 1. Existing target name is refused with EEXIST; file stays in trash.
	if st := m.JMRescueTrash(userCtx, trashDir, leaf1, f1, dirA, "taken.txt", &Attr{}); st != syscall.EEXIST {
		t.Fatalf("existing target: got %v want EEXIST", st)
	}
	// 2. Cross-directory rescue into dirB is refused with EINVAL.
	if st := m.JMRescueTrash(userCtx, trashDir, leaf1, f1, dirB, "stolen.txt", &Attr{}); st != syscall.EINVAL {
		t.Fatalf("cross-dir rescue: got %v want EINVAL", st)
	}
	// 3. Non-trash trashDir refused with EINVAL.
	if st := m.JMRescueTrash(userCtx, dirA, leaf1, f1, dirA, "c.txt", &Attr{}); st != syscall.EINVAL {
		t.Fatalf("non-trash src: got %v want EINVAL", st)
	}
	// 4. Trashed directory refused with ENOENT (regular files only).
	if st := m.JMRescueTrash(userCtx, aSub.Parent, leafSub, subDir, dirA, "sub-conflict", &Attr{}); st != syscall.ENOENT {
		t.Fatalf("trashed dir: got %v want ENOENT", st)
	}
	// 5. Read-only destination folder refused with EACCES for non-root caller.
	var fRo Ino
	if st := m.Create(bg, roDir, "x.txt", 0o644, 0, 0, &fRo, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Unlink(bg, roDir, "x.txt"); st != 0 {
		t.Fatal(st)
	}
	var aRo Attr
	if st := m.doGetAttr(bg, fRo, &aRo); st != 0 {
		t.Fatal(st)
	}
	if st := m.JMRescueTrash(userCtx, aRo.Parent, m.trashEntry(roDir, fRo, "x.txt"), fRo, roDir, "x-conflict.txt", &Attr{}); st != syscall.EACCES {
		t.Fatalf("read-only dir: got %v want EACCES", st)
	}
	// 6. Read-only volume refused with EROFS.
	m.conf.ReadOnly = true
	if st := m.JMRescueTrash(userCtx, trashDir, leaf1, f1, dirA, "ro-vol.txt", &Attr{}); st != syscall.EROFS {
		t.Fatalf("read-only vol: got %v want EROFS", st)
	}
	m.conf.ReadOnly = false

	// 7. Long filename truncated to 255 bytes in trash still rescues cleanly.
	longName := strings.Repeat("a", 250) + ".mov"
	var fLong Ino
	if st := m.Create(bg, dirA, longName, 0o666, 0, 0, &fLong, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Unlink(bg, dirA, longName); st != 0 {
		t.Fatal(st)
	}
	var aLong Attr
	if st := m.doGetAttr(bg, fLong, &aLong); st != 0 {
		t.Fatal(st)
	}
	longLeaf := m.trashEntry(dirA, fLong, longName)
	if len(longLeaf) != MaxName {
		t.Fatalf("expected truncated 255-byte trash entry, got %d", len(longLeaf))
	}
	if st := m.JMRescueTrash(userCtx, aLong.Parent, longLeaf, fLong, dirA, "rescued-long.mov", &Attr{}); st != 0 {
		t.Fatalf("truncated trash entry rescue: %v", st)
	}

	// 8. Rescue f1 once succeeds, second attempt returns ENOENT.
	if st := m.JMRescueTrash(userCtx, trashDir, leaf1, f1, dirA, "doc-rescued.txt", &Attr{}); st != 0 {
		t.Fatalf("first rescue: %v", st)
	}
	if st := m.JMRescueTrash(userCtx, trashDir, leaf1, f1, dirA, "doc-rescued-2.txt", &Attr{}); st != syscall.ENOENT {
		t.Fatalf("second rescue: got %v want ENOENT", st)
	}

	// 9. Trashed parent directory returns ENOENT.
	var dirDel, fDel Ino
	if st := m.Mkdir(bg, RootInode, "gone", 0o777, 0, 0, &dirDel, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Create(bg, dirDel, "f.txt", 0o666, 0, 0, &fDel, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Unlink(bg, dirDel, "f.txt"); st != 0 {
		t.Fatal(st)
	}
	if st := m.Rmdir(bg, RootInode, "gone"); st != 0 {
		t.Fatal(st)
	}
	var aDel Attr
	if st := m.doGetAttr(bg, fDel, &aDel); st != 0 {
		t.Fatal(st)
	}
	leafDel := fmt.Sprintf("%d-%d-f.txt", dirDel, fDel)
	if st := m.JMRescueTrash(userCtx, aDel.Parent, leafDel, fDel, dirDel, "f-rescued.txt", &Attr{}); st != syscall.ENOENT {
		t.Fatalf("trashed parent: got %v want ENOENT", st)
	}
	assertNoWatches(t, m)
}

// F1: --subdir mounts must resolve destParent via m.checkRoot before verifying
// the trash entry prefix, preventing cross-subdir exfiltration from the real
// volume root (1) while allowing legitimate rescues into the subdir mount root.
func TestJMRescueTrashSubdirIsolation(t *testing.T) {
	m, _ := countedMeta(t)
	withTrash(t, m)
	setWatchBatch(t, true)
	bg := Background()

	var dirA, secIno, legitIno Ino
	if st := m.Mkdir(bg, RootInode, "teamA", 0o777, 0, 0, &dirA, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Create(bg, RootInode, "root-secret.txt", 0o666, 0, 0, &secIno, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Create(bg, dirA, "legit.txt", 0o666, 0, 0, &legitIno, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Unlink(bg, RootInode, "root-secret.txt"); st != 0 {
		t.Fatal(st)
	}
	if st := m.Unlink(bg, dirA, "legit.txt"); st != 0 {
		t.Fatal(st)
	}
	var secAttr, legitAttr Attr
	if st := m.doGetAttr(bg, secIno, &secAttr); st != 0 || !secAttr.Parent.IsTrash() {
		t.Fatalf("secIno not in trash: %+v st=%v", secAttr, st)
	}
	if st := m.doGetAttr(bg, legitIno, &legitAttr); st != 0 || !legitAttr.Parent.IsTrash() {
		t.Fatalf("legitIno not in trash: %+v st=%v", legitAttr, st)
	}

	// Open a second client chrooted to /teamA (--subdir /teamA).
	subIface, err := newRedisMeta("redis", watchBatchURL(t)[len("redis://"):], testConfig())
	if err != nil {
		t.Fatal(err)
	}
	mSub := subIface.(*redisMeta)
	defer mSub.rdb.Close()
	if _, err := mSub.Load(false); err != nil {
		t.Fatal(err)
	}
	if st := mSub.Chroot(bg, "/teamA"); st != 0 {
		t.Fatalf("chroot /teamA: %v", st)
	}

	userCtx := NewContext(100, 501, []uint32{20})

	// Cross-tenant escape attempt: rescue volume-root file into subdir mount root (1).
	secLeaf := m.trashEntry(RootInode, secIno, "root-secret.txt")
	if st := mSub.JMRescueTrash(userCtx, secAttr.Parent, secLeaf, secIno, RootInode, "exfil.txt", &Attr{}); st != syscall.EINVAL {
		t.Fatalf("subdir cross-tenant rescue: got %v want EINVAL", st)
	}
	if st := m.doLookup(bg, dirA, "exfil.txt", new(Ino), &Attr{}); st != syscall.ENOENT {
		t.Fatalf("exfiltrated file landed in /teamA: st=%v", st)
	}

	// Legitimate subdir-root rescue: client passes mount root (1) with trash entry <dirA>-<legitIno>-legit.txt.
	legitLeaf := m.trashEntry(dirA, legitIno, "legit.txt")
	var rescued Attr
	if st := mSub.JMRescueTrash(userCtx, legitAttr.Parent, legitLeaf, legitIno, RootInode, "legit-rescued.txt", &rescued); st != 0 {
		t.Fatalf("legitimate subdir-root rescue: got %v want 0", st)
	}
	if rescued.Parent != dirA {
		t.Fatalf("rescued parent = %d, want %d", rescued.Parent, dirA)
	}
	var got Ino
	if st := m.doLookup(bg, dirA, "legit-rescued.txt", &got, &Attr{}); st != 0 || got != legitIno {
		t.Fatalf("lookup legit-rescued.txt: ino=%d st=%v want %d", got, st, legitIno)
	}
	assertNoWatches(t, mSub)
}

// F2: Stale OpenCache must never bypass chmod 0555; non-root user B must never
// resurrect user A's private 0600 file or violate a sticky 01777 dir when
// OneOwner is false; meta-layer name validation must reject ".", "..", >255B,
// ".control", and internal inodes; non-regular inodes must be rejected.
func TestJMRescueTrashSecurityAndPermissions(t *testing.T) {
	m, _ := countedMeta(t)
	withTrash(t, m)
	setWatchBatch(t, true)
	bg := Background()

	// Second client for external admin chmod without touching m's OpenCache.
	adminIface, err := newRedisMeta("redis", watchBatchURL(t)[len("redis://"):], testConfig())
	if err != nil {
		t.Fatal(err)
	}
	admin := adminIface.(*redisMeta)
	defer admin.rdb.Close()
	if _, err := admin.Load(false); err != nil {
		t.Fatal(err)
	}

	alice := NewContext(101, 1000, []uint32{1000})
	bob := NewContext(102, 501, []uint32{20})

	// 1. Stale OpenCache bypass check: cache 0777 dir in m.of, admin chmods to 0555.
	m.conf.OpenCache = time.Minute
	var cacheDir, fCache Ino
	var cacheAttr Attr
	if st := m.Mkdir(bg, RootInode, "cached", 0o777, 0, 0, &cacheDir, &cacheAttr); st != 0 {
		t.Fatal(st)
	}
	m.of.Open(cacheDir, &cacheAttr) // prime stale OpenCache with 0777
	if st := m.Create(bob, cacheDir, "c.txt", 0o644, 0, 0, &fCache, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Unlink(bob, cacheDir, "c.txt"); st != 0 {
		t.Fatal(st)
	}
	var aCache Attr
	if st := m.doGetAttr(bg, fCache, &aCache); st != 0 {
		t.Fatal(st)
	}
	roAttr := Attr{Mode: 0o555}
	if st := admin.SetAttr(bg, cacheDir, SetAttrMode, 0, &roAttr); st != 0 {
		t.Fatalf("admin chmod 0555: %v", st)
	}
	if st := m.JMRescueTrash(bob, aCache.Parent, m.trashEntry(cacheDir, fCache, "c.txt"), fCache, cacheDir, "c-rescued.txt", &Attr{}); st != syscall.EACCES {
		t.Fatalf("stale OpenCache bypass of chmod 0555: got %v want EACCES", st)
	}
	m.conf.OpenCache = 0

	// 2. Cross-user 0600 private files (shared 0777 and sticky 01777) & sticky 0644.
	var sharedDir, stickyDir Ino
	if st := m.Mkdir(bg, RootInode, "shared", 0o777, 0, 0, &sharedDir, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Mkdir(bg, RootInode, "sticky", 0o1777, 0, 0, &stickyDir, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	var fSharedPriv, fStickyPriv, fStickyPub Ino
	if st := m.Create(alice, sharedDir, "priv.txt", 0o600, 0, 0, &fSharedPriv, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Create(alice, stickyDir, "priv.txt", 0o600, 0, 0, &fStickyPriv, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Create(alice, stickyDir, "pub.txt", 0o644, 0, 0, &fStickyPub, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	for _, pair := range []struct {
		dir  Ino
		name string
	}{{sharedDir, "priv.txt"}, {stickyDir, "priv.txt"}, {stickyDir, "pub.txt"}} {
		if st := m.Unlink(alice, pair.dir, pair.name); st != 0 {
			t.Fatal(st)
		}
	}
	var aSP, aStP, aStPub Attr
	_ = m.doGetAttr(bg, fSharedPriv, &aSP)
	_ = m.doGetAttr(bg, fStickyPriv, &aStP)
	_ = m.doGetAttr(bg, fStickyPub, &aStPub)

	if st := m.JMRescueTrash(bob, aSP.Parent, m.trashEntry(sharedDir, fSharedPriv, "priv.txt"), fSharedPriv, sharedDir, "bob-sp.txt", &Attr{}); st != syscall.EACCES {
		t.Fatalf("bob resurrected alice 0600 in 0777 dir: got %v want EACCES", st)
	}
	if st := m.JMRescueTrash(bob, aStP.Parent, m.trashEntry(stickyDir, fStickyPriv, "priv.txt"), fStickyPriv, stickyDir, "bob-stp.txt", &Attr{}); st != syscall.EACCES {
		t.Fatalf("bob resurrected alice 0600 in sticky dir: got %v want EACCES", st)
	}
	if st := m.JMRescueTrash(bob, aStPub.Parent, m.trashEntry(stickyDir, fStickyPub, "pub.txt"), fStickyPub, stickyDir, "bob-stpub.txt", &Attr{}); st != syscall.EACCES {
		t.Fatalf("bob bypassed sticky bit on alice 0644 file: got %v want EACCES", st)
	}
	// Under OneOwner (Mac team mode), bob can rescue alice's file cleanly.
	m.conf.OneOwner = true
	if st := m.JMRescueTrash(bob, aSP.Parent, m.trashEntry(sharedDir, fSharedPriv, "priv.txt"), fSharedPriv, sharedDir, "oneowner-ok.txt", &Attr{}); st != 0 {
		t.Fatalf("OneOwner rescue failed: %v", st)
	}
	m.conf.OneOwner = false

	// 3. Meta-layer strict name & inode validation.
	var fVal Ino
	if st := m.Create(bob, sharedDir, "v.txt", 0o644, 0, 0, &fVal, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Unlink(bob, sharedDir, "v.txt"); st != 0 {
		t.Fatal(st)
	}
	var aVal Attr
	_ = m.doGetAttr(bg, fVal, &aVal)
	leafVal := m.trashEntry(sharedDir, fVal, "v.txt")
	for _, tc := range []struct {
		name     string
		destName string
		want     syscall.Errno
	}{
		{"dot", ".", syscall.EINVAL},
		{"dotdot", "..", syscall.EINVAL},
		{"over_255", strings.Repeat("x", MaxName+1), syscall.ENAMETOOLONG},
		{"control", ".control", syscall.EPERM},
		{"jmcontrol", ".jmcontrol", syscall.EPERM},
	} {
		if st := m.JMRescueTrash(bob, aVal.Parent, leafVal, fVal, sharedDir, tc.destName, &Attr{}); st != tc.want {
			t.Fatalf("destName %s: got %v want %v", tc.name, st, tc.want)
		}
	}
	// Internal inode below TrashInode rejected.
	if st := m.JMRescueTrash(bob, aVal.Parent, "2-1-a", minInternalMetaInode+2, sharedDir, "bad.txt", &Attr{}); st != syscall.EINVAL {
		t.Fatalf("internal expectedIno: got %v want EINVAL", st)
	}
	// Non-regular types (symlink, FIFO) refused atomically with ENOENT.
	var symIno, fifoIno Ino
	if st := m.Symlink(bob, sharedDir, "lnk", "/etc/passwd", &symIno, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Mknod(bob, sharedDir, "pipe", TypeFIFO, 0o644, 0, 0, "", &fifoIno, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	_ = m.Unlink(bob, sharedDir, "lnk")
	_ = m.Unlink(bob, sharedDir, "pipe")
	var aSym, aFifo Attr
	_ = m.doGetAttr(bg, symIno, &aSym)
	_ = m.doGetAttr(bg, fifoIno, &aFifo)
	if st := m.JMRescueTrash(bob, aSym.Parent, m.trashEntry(sharedDir, symIno, "lnk"), symIno, sharedDir, "lnk-rescued", &Attr{}); st != syscall.ENOENT {
		t.Fatalf("symlink rescue: got %v want ENOENT", st)
	}
	if st := m.JMRescueTrash(bob, aFifo.Parent, m.trashEntry(sharedDir, fifoIno, "pipe"), fifoIno, sharedDir, "pipe-rescued", &Attr{}); st != syscall.ENOENT {
		t.Fatalf("fifo rescue: got %v want ENOENT", st)
	}
	assertNoWatches(t, m)
}

// F3: With DirStats enabled, JMRescueTrash must update dirStats on destParent
// only and never decrement trashDir dirStats into negative underflow.
func TestJMRescueTrashDirStatsNoTrashUnderflow(t *testing.T) {
	m, _ := countedMeta(t)
	setWatchBatch(t, true)
	bg := Background()
	if err := m.Init(&Format{Name: "test-dirstats", BlockSize: 4096, Capacity: 1 << 30, TrashDays: 1, DirStats: true}, true); err != nil {
		t.Fatal(err)
	}
	var dir, oldIno, stageIno Ino
	if st := m.Mkdir(bg, RootInode, "proj", 0o777, 0, 0, &dir, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Create(bg, dir, "clip.mov", 0o666, 0, 0, &oldIno, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.doWrite(bg, oldIno, 0, 0, Slice{Id: 71, Size: 8192, Len: 8192}, time.Now(), new(int), &dirStat{}, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Create(bg, dir, "stage.tmp", 0o666, 0, 0, &stageIno, &Attr{}); st != 0 {
		t.Fatal(st)
	}
	if st := m.Rename(bg, dir, "stage.tmp", dir, "clip.mov", 0, nil, nil); st != 0 {
		t.Fatal(st)
	}
	var trashed Attr
	if st := m.doGetAttr(bg, oldIno, &trashed); st != 0 || !trashed.Parent.IsTrash() {
		t.Fatalf("oldIno not in trash: %+v st=%v", trashed, st)
	}
	trashDir := trashed.Parent
	m.doFlushDirStat()

	userCtx := NewContext(100, 501, []uint32{20})
	if st := m.JMRescueTrash(userCtx, trashDir, m.trashEntry(dir, oldIno, "clip.mov"), oldIno, dir, "clip-rescued.mov", &Attr{}); st != 0 {
		t.Fatalf("JMRescueTrash: %v", st)
	}
	m.doFlushDirStat()

	// trashDir dirStats must never go negative.
	if v, err := m.rdb.HGet(bg, m.dirUsedInodesKey(), trashDir.String()).Int64(); err == nil && v < 0 {
		t.Fatalf("trashDir dirUsedInodes underflowed to %d", v)
	}
	if v, err := m.rdb.HGet(bg, m.dirUsedSpaceKey(), trashDir.String()).Int64(); err == nil && v < 0 {
		t.Fatalf("trashDir dirUsedSpace underflowed to %d", v)
	}
	// destParent dirStats must reflect the rescued file.
	if v, err := m.rdb.HGet(bg, m.dirUsedInodesKey(), dir.String()).Int64(); err != nil || v < 2 {
		t.Fatalf("destParent dirUsedInodes = %d, err=%v; want >= 2", v, err)
	}
	if v, err := m.rdb.HGet(bg, m.dirUsedSpaceKey(), dir.String()).Int64(); err != nil || v < 8192 {
		t.Fatalf("destParent dirUsedSpace = %d, err=%v; want >= 8192", v, err)
	}
	assertNoWatches(t, m)
}
