package metadata

import (
	"context"
	"encoding/binary"
	"io/fs"
	"testing"
	"time"
)

func openWithSpool(t *testing.T, path string) (*Store, *SpoolStore) {
	t.Helper()
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	return store, NewSpoolStore(store.DB())
}

// What waits outlives a restart of the app, and moves with the number of its folder.
func TestWaitingAttrsOutliveARestart(t *testing.T) {
	path := t.TempDir() + "/meta.db"
	store, _ := openWithSpool(t, path)
	put := func(ino uint64, change func(w *WaitingAttrs)) {
		t.Helper()
		if err := store.ChangeWaitingAttrs(ino, change); err != nil {
			t.Fatal(err)
		}
	}
	want := WaitingAttrs{Inode: 1<<63 + 7, Path: "a/b", Dir: true, OnServer: 1<<63 - 1, SetsMode: true, Mode: 0o555, Open: 0o755, ModeAt: 5,
		SetsDate: true, Date: -12, Was: 1<<62 + 1, DateAt: 9, Ours: true}
	put(want.Inode, func(w *WaitingAttrs) { w.SetsMode, w.Mode = true, 0o500 })
	put(want.Inode, func(w *WaitingAttrs) { *w = want })
	put(9, func(w *WaitingAttrs) { w.SetsDate = true })
	put(9, func(w *WaitingAttrs) { w.SetsDate = false }) // nothing is left
	put(10, func(w *WaitingAttrs) { w.SetsMode, w.Mode, w.Date = true, 0o500, 77 })
	put(10, func(w *WaitingAttrs) { w.Inode = 11 })
	put(12, func(w *WaitingAttrs) {}) // there was none, and there is none
	store.Close()
	store, _ = openWithSpool(t, path)
	defer store.Close()
	if got, ok := store.WaitingAttrsOf(want.Inode); !ok || got != want {
		t.Errorf("after a restart: %+v, %v", got, ok)
	}
	if got, ok := store.WaitingAttrsOf(11); !ok || got != (WaitingAttrs{Inode: 11, SetsMode: true, Mode: 0o500}) {
		t.Errorf("the moved one: %+v, %v", got, ok)
	}
	if n := store.CountWaitingAttrs(); n != 2 || len(store.ListWaitingAttrs()) != 2 {
		t.Errorf("%d wait: %+v", n, store.ListWaitingAttrs())
	}
}

func TestUploadWaitsBelow(t *testing.T) {
	store, s := openWithSpool(t, t.TempDir()+"/meta.db")
	defer store.Close()
	want := func(when, dir string, want bool) {
		t.Helper()
		if got, err := s.UploadWaitsBelow(dir); err != nil || got != want {
			t.Errorf("%s: below %s waits %v, %v", when, dir, got, err)
		}
	}
	want("empty", "d", false)
	for _, name := range []string{"d", "d-2/x", "d0", "d.mov"} { // not below d
		if _, err := s.InsertWithBase(name, "/spool/"+name, SpoolBase{Kind: SpoolBaseAbsent}, 1); err != nil {
			t.Fatal(err)
		}
	}
	want("beside", "d", false)
	id, err := s.InsertWithBase("d/sub/é.mov", "/spool/1", SpoolBase{Kind: SpoolBaseAbsent}, 1)
	if err != nil {
		t.Fatal(err)
	}
	want("writing", "d", true)
	want("writing", "d/sub", true)
	if err := s.MarkReady(id, 9, make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	want("ready", "d", true)
	if ok, err := s.MarkDraining(id); err != nil || !ok {
		t.Fatal(ok, err)
	}
	want("on its way", "d", true)
	if _, err := s.MarkFailed(id, "no"); err != nil {
		t.Fatal(err)
	}
	want("failed", "d", false)
	if _, err := s.PutPendingDir("d/new", 5, false); err != nil {
		t.Fatal(err)
	}
	want("a folder", "d", true)
	if err := s.PutPendingSymlink("e/link", "x"); err != nil {
		t.Fatal(err)
	}
	want("a link", "e", true)
	// Files of the server that this Mac moved or deleted without a link.
	file := func(ino uint64, to string, at ...string) WaitingMove {
		return WaitingMove{File: SpoolBase{Kind: SpoolBaseReplace, Ino: ino, MtimeNs: 1, CtimeNs: 1}, Shown: at[0], Places: at, To: to}
	}
	if err := s.PutWaitingMoves([]WaitingMove{file(7, "in/a", "x/a", "from/b/a"), file(8, "", "gone/a"), file(9, "f0", "f", "f-/a")}); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"in", "from", "from/b", "x", "gone"} {
		want("a file that changes its name", dir, true)
	}
	want("a file beside it", "f", false)
	if err := s.PutWaitingMoves(nil, 7, 8, 9); err != nil {
		t.Fatal(err)
	}
	want("the server has the name", "in", false)
	want("the server has the name", "from", false)
	// The file of a begun upload whose save has another name now.
	sent := SentFile{Name: "g/a", Claim: SpoolBase{Kind: SpoolBaseClaimed, Ino: 5, MtimeNs: 1, CtimeNs: 1}}
	for _, moved := range []bool{false, true} {
		sent.Moved = moved
		if _, err := s.NoteSentFile(sent); err != nil {
			t.Fatal(err)
		}
		want("a file of a begun upload", "g", moved)
	}
	if err := s.ForgetSentFile(5); err != nil {
		t.Fatal(err)
	}
	want("it is removed", "g", false)
}

// While its rights wait, the volume shows a folder more open than this Mac does. No
// answer from the volume changes that here; afterwards it does.
func TestMirrorKeepsFolderRightsThatWait(t *testing.T) {
	db := liveRedisOrSkip(t)
	ctx := context.Background()
	store, err := Open(t.TempDir() + "/meta.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rc := &RedisClient{store: store, stopCh: make(chan struct{})}
	rc.rdb.Store(db)
	clean := func() { db.Del(ctx, "d880101", "i880101", "i880103") }
	clean()
	t.Cleanup(clean)
	db.HSet(ctx, "d880101", "sub", binary.BigEndian.AppendUint64([]byte{2}, 880103))
	db.Set(ctx, "i880103", attrWithRights(2, 0o755, 4096), 0)
	if err := store.Insert(MakeEntry("theirs", true, 4096, time.Unix(1700000000, 0), 880101)); err != nil {
		t.Fatal(err)
	}
	generation, _, _ := rc.backendAdmission()
	read := func(when string, want fs.FileMode) {
		t.Helper()
		if err := rc.reconcileDirWithBackend(880101, generation); err != nil {
			t.Fatal(err)
		}
		if _, _, err := rc.reconcileFileAttrsOwned([]uint64{880103}, generation); err != nil {
			t.Fatal(err)
		}
		if e := store.LookupByPath("theirs/sub"); e == nil || e.Mode != want|fs.ModeDir {
			t.Errorf("%s the folder is %+v, want %v", when, e, want)
		}
	}
	read("before", 0o755)
	if err := store.ChangeWaitingAttrs(880103, func(w *WaitingAttrs) {
		w.Path, w.Dir, w.SetsMode, w.Mode, w.Open = "theirs/sub", true, true, 0o555, 0o755
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpdateMode("theirs/sub", 0o555); err != nil {
		t.Fatal(err)
	}
	read("while they wait", 0o555)
	attr := []byte(attrWithRights(2, 0o755, 4096)) // an upload into it gave it another date
	binary.BigEndian.PutUint64(attr[23:], 1700000555)
	db.Set(ctx, "i880103", string(attr), 0)
	read("after an upload", 0o555)
	if err := store.ChangeWaitingAttrs(880103, func(w *WaitingAttrs) { w.SetsMode = false }); err != nil {
		t.Fatal(err)
	}
	read("afterwards", 0o755)
}
