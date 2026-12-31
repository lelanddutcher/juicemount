package metadata

import (
	"path/filepath"
	"testing"
	"time"
)

func TestEntryCtimePersistsAcrossRAMSQLiteAndScanUpsert(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	oldMtime := time.Date(2020, 1, 1, 0, 0, 0, 111222333, time.UTC)
	freshCtime := time.Date(2026, 12, 29, 10, 20, 30, 444555666, time.UTC)

	e := MakeEntry("proj/._clip.mov", false, 4096, oldMtime, 1001)
	e.MtimeNsecKnown = true
	e.Ctime = freshCtime
	if err := store.Insert(e); err != nil {
		t.Fatal(err)
	}

	// Verify RAM serving and FileInfo.ChangeTime().
	got := store.LookupByPath("proj/._clip.mov")
	if got == nil {
		t.Fatal("missing entry in RAM")
	}
	if !got.Ctime.Equal(freshCtime) {
		t.Fatalf("RAM Ctime = %v, want %v", got.Ctime, freshCtime)
	}
	if !got.FileInfo().ChangeTime().Equal(freshCtime) {
		t.Fatalf("FileInfo.ChangeTime() = %v, want %v", got.FileInfo().ChangeTime(), freshCtime)
	}
	// Backdated mtimeOverride must keep fresh Ctime; newer override advances it.
	older := oldMtime.Add(-time.Hour)
	if !got.FileInfoWithModTime(older).ChangeTime().Equal(freshCtime) {
		t.Fatalf("backdated mtimeOverride lowered ChangeTime to %v", got.FileInfoWithModTime(older).ChangeTime())
	}
	newer := freshCtime.Add(time.Minute)
	if !got.FileInfoWithModTime(newer).ChangeTime().Equal(newer) {
		t.Fatalf("newer mtimeOverride ChangeTime = %v, want %v", got.FileInfoWithModTime(newer).ChangeTime(), newer)
	}

	// Verify SQLite-direct serving parity (LookupByPath, LookupByInode, ListChildrenPage).
	t.Setenv("JM_SERVE_FROM_SQLITE", "1")
	gotSQL := store.LookupByPath("proj/._clip.mov")
	if gotSQL == nil || !gotSQL.Ctime.Equal(freshCtime) {
		t.Fatalf("SQLite LookupByPath Ctime = %v, want %v", gotSQL, freshCtime)
	}
	gotIno := store.LookupByInode(1001)
	if gotIno == nil || !gotIno.Ctime.Equal(freshCtime) {
		t.Fatalf("SQLite LookupByInode Ctime = %v, want %v", gotIno, freshCtime)
	}
	page, _, err := store.ListChildrenPage("proj", "", 10)
	if err != nil || len(page) != 1 || !page[0].Ctime.Equal(freshCtime) {
		t.Fatalf("ListChildrenPage = %v (err=%v), want Ctime %v", page, err, freshCtime)
	}
	t.Setenv("JM_SERVE_FROM_SQLITE", "0")

	// A SCAN upsert for the same (path, inode, is_dir) without Ctime must preserve
	// the previously stored ctime_ns in both SQLite and RAM.
	scanEntry := MakeEntry("proj/._clip.mov", false, 4096, oldMtime.Truncate(time.Second), 1001)
	if err := store.BulkInsert([]*Entry{scanEntry}, 10); err != nil {
		t.Fatal(err)
	}
	afterScan := store.LookupByPath("proj/._clip.mov")
	if afterScan == nil || !afterScan.Ctime.Equal(freshCtime) {
		t.Fatalf("after SCAN upsert without Ctime: got %v, want preserved %v", afterScan.Ctime, freshCtime)
	}

	// Reopen from disk to confirm durable ctime_ns persistence.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	gotDisk := reopened.LookupByPath("proj/._clip.mov")
	if gotDisk == nil || !gotDisk.Ctime.Equal(freshCtime) {
		t.Fatalf("after reopen: Ctime = %v, want %v", gotDisk, freshCtime)
	}
}

func TestSetOwnMtimeAndUpdateModeAdvanceCtime(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	oldMtime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	e := MakeEntry("._a.txt", false, 128, oldMtime, 2001)
	e.Ctime = oldMtime
	if err := store.Insert(e); err != nil {
		t.Fatal(err)
	}

	before := time.Now().Add(-time.Second)
	if err := store.SetOwnMtime("._a.txt", 2001, oldMtime); err != nil {
		t.Fatal(err)
	}
	got := store.LookupByPath("._a.txt")
	if !got.Mtime.Equal(oldMtime) {
		t.Fatalf("Mtime = %v, want %v", got.Mtime, oldMtime)
	}
	if got.Ctime.Before(before) {
		t.Fatalf("SetOwnMtime did not advance Ctime: got %v, want >= %v", got.Ctime, before)
	}

	prevCtime := got.Ctime
	time.Sleep(2 * time.Millisecond)
	if err := store.UpdateMode("._a.txt", 0o600); err != nil {
		t.Fatal(err)
	}
	got2 := store.LookupByPath("._a.txt")
	if !got2.Ctime.After(prevCtime) {
		t.Fatalf("UpdateMode did not advance Ctime: got %v, prev %v", got2.Ctime, prevCtime)
	}
}

func TestDrainCompletePropagatesServerCtime(t *testing.T) {
	store, ss := openStoreWithSpool(t)

	oldMtime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	serverCtime := time.Date(2026, 12, 29, 15, 0, 0, 123000000, time.UTC)

	localIno := NewSyntheticInode()
	e := MakeEntry("._tag.txt", false, 0, oldMtime, localIno)
	e.LocalOnly = true
	if err := store.Insert(e); err != nil {
		t.Fatal(err)
	}
	id, err := ss.Insert("._tag.txt", "/tmp/spool-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := ss.MarkReady(id, 4096, []byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	if ok, err := ss.MarkDraining(id); err != nil || !ok {
		t.Fatalf("MarkDraining: ok=%v err=%v", ok, err)
	}

	res, err := store.DrainComplete(DrainCommitItem{
		SpoolID:         id,
		SpoolFile:       "/tmp/spool-1",
		NFSPath:         "._tag.txt",
		Size:            4096,
		Mtime:           oldMtime,
		MtimeExact:      true,
		Ctime:           serverCtime,
		BackingIdentity: "1:9001",
		Inode:           localIno,
	})
	if err != nil || !res.Done {
		t.Fatalf("DrainComplete: res=%+v err=%v", res, err)
	}
	if !res.Ctime.Equal(serverCtime) {
		t.Fatalf("result Ctime = %v, want %v", res.Ctime, serverCtime)
	}
	got := store.LookupByPath("._tag.txt")
	if got == nil || !got.Mtime.Equal(oldMtime) || !got.Ctime.Equal(serverCtime) {
		t.Fatalf("post-drain entry Mtime=%v Ctime=%v, want Mtime=%v Ctime=%v", got.Mtime, got.Ctime, oldMtime, serverCtime)
	}
}

func TestBuildReconcileChildEntriesPropagatesCtime(t *testing.T) {
	oldMtime := time.Date(2020, 1, 1, 0, 0, 0, 500, time.UTC)
	freshCtime := time.Date(2026, 12, 29, 18, 0, 0, 900, time.UTC)
	raw := []byte(jfsAttr(oldMtime, freshCtime, 4096))

	upserts, _ := buildReconcileChildEntries(
		[]dirChild{{childPath: "dir/._file", inode: 555, mode: 0o644}},
		map[uint64][]byte{555: raw},
		func(string) *Entry { return nil },
	)
	if len(upserts) != 1 {
		t.Fatalf("len(upserts) = %d, want 1", len(upserts))
	}
	if !upserts[0].Mtime.Equal(oldMtime) {
		t.Fatalf("Mtime = %v, want %v", upserts[0].Mtime, oldMtime)
	}
	if !upserts[0].Ctime.Equal(freshCtime) {
		t.Fatalf("Ctime = %v, want %v", upserts[0].Ctime, freshCtime)
	}
}

func TestPeerEditWithoutCtimeDoesNotFreezePriorCtime(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	t0 := time.Date(2026, 12, 29, 10, 0, 0, 100000000, time.UTC)
	initEntry := MakeEntry("edit.mov", false, 65536, t0, 3001)
	initEntry.MtimeNsecKnown = true
	initEntry.Ctime = t0
	if err := store.Insert(initEntry); err != nil {
		t.Fatal(err)
	}

	// Sub-second in-place peer edit without Ctime: must NOT keep frozen Ctime=t0.
	t1 := t0.Add(250 * time.Microsecond)
	inPlace := MakeEntry("edit.mov", false, 65536, t1, 3001)
	inPlace.MtimeNsecKnown = true
	if err := store.Insert(inPlace); err != nil {
		t.Fatal(err)
	}
	got1 := store.LookupByPath("edit.mov")
	if !got1.FileInfo().ChangeTime().After(t0) {
		t.Fatalf("sub-second peer edit froze ChangeTime at %v (Mtime=%v)", got1.FileInfo().ChangeTime(), got1.Mtime)
	}

	// Peer append via BulkInsert (SCAN-like, no Ctime): must NOT keep old Ctime.
	t2 := t0.Add(10 * time.Second)
	appendEntry := MakeEntry("edit.mov", false, 131072, t2, 3001)
	if err := store.BulkInsert([]*Entry{appendEntry}, 10); err != nil {
		t.Fatal(err)
	}
	got2 := store.LookupByPath("edit.mov")
	if !got2.FileInfo().ChangeTime().After(t1) {
		t.Fatalf("peer append via SCAN froze ChangeTime at %v (Mtime=%v)", got2.FileInfo().ChangeTime(), got2.Mtime)
	}

	// Peer edit delivered via Redis pub/sub applyFeedEventLocked (no Ctime in MetadataEvent).
	rc := &RedisClient{store: store}
	t3 := t2.Add(5 * time.Second)
	rc.applyFeedEventLocked(MetadataEvent{
		Op:        "update",
		Path:      "edit.mov",
		Size:      131072,
		Mtime:     t3.Unix(),
		MtimeNsec: uint32(t3.Nanosecond()),
		Inode:     3001,
	}, 0, false)
	got3 := store.LookupByPath("edit.mov")
	if !got3.FileInfo().ChangeTime().After(t2) {
		t.Fatalf("pub/sub peer edit froze ChangeTime at %v (Mtime=%v)", got3.FileInfo().ChangeTime(), got3.Mtime)
	}
}

func TestZeroEpochCtimeTreatedAsUnset(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	oldMtime := time.Date(2020, 6, 15, 0, 0, 0, 0, time.UTC)
	e := MakeEntry("._zero.mov", false, 64, oldMtime, 4001)
	e.MtimeNsecKnown = true
	e.Ctime = time.Unix(0, 0)
	if err := store.Insert(e); err != nil {
		t.Fatal(err)
	}
	got := store.LookupByPath("._zero.mov")
	if !got.NFSCtime().Equal(oldMtime) || !got.FileInfo().ChangeTime().Equal(oldMtime) {
		t.Fatalf("epoch-0 Ctime leaked: NFSCtime=%v ChangeTime=%v, want %v", got.NFSCtime(), got.FileInfo().ChangeTime(), oldMtime)
	}

	// Simulate a corrupt/legacy ctime_ns=0 row directly in SQLite.
	if _, err := store.DB().Exec(`UPDATE entries SET ctime_ns = 0 WHERE path = '._zero.mov'`); err != nil {
		t.Fatal(err)
	}
	t.Setenv("JM_SERVE_FROM_SQLITE", "1")
	gotSQL := store.LookupByPath("._zero.mov")
	if gotSQL == nil || !gotSQL.NFSCtime().Equal(oldMtime) || !gotSQL.FileInfo().ChangeTime().Equal(oldMtime) {
		t.Fatalf("SQLite ctime_ns=0 leaked: got %+v", gotSQL)
	}
	t.Setenv("JM_SERVE_FROM_SQLITE", "0")

	// decodeInodeAttrCtime must treat 0 seconds + 0 nsec as absent.
	raw := []byte(jfsAttr(oldMtime, time.Unix(0, 0), 64))
	if ct, ok := decodeInodeAttrCtime(raw); ok || !ct.IsZero() {
		t.Fatalf("decodeInodeAttrCtime(epoch 0) = (%v, %v), want (zero, false)", ct, ok)
	}
}
