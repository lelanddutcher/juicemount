//go:build linux || darwin || windows

package voltrash

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
)

var bg = context.Background()

func TestRestoreFileKeepsEverything(t *testing.T) {
	w := newVol(t)
	ino := w.file("/data/film/clip.mov", 70000)
	w.ok(w.m.SetXattr(w.ctx, ino, "com.apple.metadata:_kMDItemUserTags", []byte{1, 0, 2}, 0), "xattr")
	w.ok(w.m.SetAttr(w.ctx, ino, meta.SetAttrMtime|meta.SetAttrUID|meta.SetAttrGID|meta.SetAttrMode, 0,
		&meta.Attr{Mtime: 1500000000, Mtimensec: 123, Uid: 501, Gid: 20, Mode: 0o604}), "setattr")
	dir, _, _ := w.at("/data/film")
	w.ok(w.m.Symlink(w.ctx, dir, "link", "../elsewhere", nil, nil), "symlink")
	w.ok(w.m.Link(w.ctx, w.file("/data/film/one", 10), dir, "two", nil), "link")
	w.file("/data/film/empty", 0)
	want := w.state("/data/film")
	delete(want, "/data/film") // the live folder's own time moves
	for _, n := range []string{"clip.mov", "link", "two", "empty"} {
		w.rm("/data/film/" + n)
	}
	for _, n := range []string{"clip.mov", "link", "two", "empty"} {
		r := w.restore(n)
		if r.Path != "/data/film/"+n || r.Renamed || r.FolderGone {
			t.Errorf("%s: %+v", n, r)
		}
	}
	got := w.state("/data/film")
	delete(got, "/data/film")
	same(t, want, got)
	if n := w.count(); n != 0 {
		t.Errorf("%d entries still in the trash", n)
	}
}

func TestRestoreNeverReplaces(t *testing.T) {
	w := newVol(t)
	old := w.state("/data")
	w.file("/data/film/clip.mov", 100)
	w.rm("/data/film/clip.mov")
	w.file("/data/film/clip.mov", 200)
	old = w.state("/data/film/clip.mov")
	w.v.Now = func() time.Time { return time.Date(2026, 12, 23, 14, 5, 6, 0, time.UTC) }
	w.file("/data/film/clip (restored 2026-12-23 14-05-06).mov", 1) // and that name too
	r := w.restore("clip.mov")
	if r.Path != "/data/film/clip (restored 2026-12-23 14-05-06 2).mov" || !r.Renamed {
		t.Errorf("got %+v", r)
	}
	same(t, old, w.state("/data/film/clip.mov"))
}

func TestNewName(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for in, want := range map[string]string{
		"a.mov":    "a (restored 2026-01-02 03-04-05).mov",
		".profile": ".profile (restored 2026-01-02 03-04-05)",
		"Project":  "Project (restored 2026-01-02 03-04-05)",
	} {
		if got := newName(in, at, 1); got != want {
			t.Errorf("%s: %s", in, got)
		}
	}
	long := newName(strings.Repeat("é", 120)+".mov", at, 3)
	if len(long) > meta.MaxName || !strings.HasSuffix(long, "é (restored 2026-01-02 03-04-05 3).mov") {
		t.Errorf("long name: %d bytes, %s", len(long), long)
	}
}

// buildTree makes a folder with subfolders, and returns its state.
func buildTree(w *vol) map[string]string {
	for i := range 4 {
		for j := range 3 {
			w.file(fmt.Sprintf("/data/film/sub%d/deep/f%d.mov", i, j), uint32(100*i+j+1))
		}
	}
	w.dir("/data/film/no files")
	w.file("/data/film/top.prproj", 7)
	return w.state("/data/film")
}

func noTimes(m map[string]string) map[string]string {
	out := map[string]string{}
	for p, s := range m {
		if strings.Contains(s, "typ=2 ") { // rm moves a folder's time with each name
			a, b, _ := strings.Cut(s, " mtime=")
			_, b, _ = strings.Cut(b, " ")
			s = a + " " + b
		}
		out[p] = s
	}
	return out
}

func TestRestoreFolderTree(t *testing.T) {
	w := newVol(t)
	want := buildTree(w)
	// Older versions of a name, and a file that was deleted long before.
	w.rm("/data/film/top.prproj")
	w.file("/data/film/top.prproj", 8)
	want["/data/film/top.prproj"] = w.state("/data/film/top.prproj")["/data/film/top.prproj"]
	w.rmtree("/data/film")
	rows := w.list(Query{})
	if len(rows) != 1 || rows[0].Name != "film" || rows[0].OriginalPath != "/data/film" || rows[0].Kind != KindFolder {
		t.Fatalf("the list should show the folder alone: %+v", rows)
	}
	trashedTime := rows[0].mtime
	if in := w.list(Query{Folder: rows[0].Ino}); len(in) != 7 { // 2 versions, 5 folders
		t.Errorf("inside the folder: %d rows", len(in))
	}
	r := w.restore("film")
	if r.Path != "/data/film" || r.Left != 1 || r.Items != 12+4*2+1+1+1 || r.Lost != 0 {
		t.Errorf("got %+v", r)
	}
	same(t, noTimes(want), noTimes(w.state("/data/film")))
	if _, a, _ := w.at("/data/film"); !time.Unix(a.Mtime, int64(a.Mtimensec)).Equal(trashedTime) {
		t.Errorf("the folder has the time of the restore")
	}
	if n := w.count(); n != 1 { // the older top.prproj
		t.Errorf("%d entries left", n)
	}
}

func TestRestoreFolderWhosePlaceIsTaken(t *testing.T) {
	w := newVol(t)
	buildTree(w)
	w.rmtree("/data/film")
	w.file("/data/film/new.mov", 5)
	now := w.state("/data/film")
	r := w.restore("film")
	if !r.Renamed || !strings.HasPrefix(r.Path, "/data/film (restored ") {
		t.Errorf("got %+v", r)
	}
	same(t, now, w.state("/data/film"))
	if n := len(w.state(r.Path)); n != 12+4*2+1+1+1 {
		t.Errorf("%d things in the restored folder", n)
	}
}

func TestRestoreFileWhoseFolderIsInTheTrash(t *testing.T) {
	w := newVol(t)
	w.file("/data/film/a/b/clip.mov", 9)
	w.file("/data/film/a/b/other.mov", 9)
	film, _, _ := w.at("/data/film")
	want := w.state("/data/film/a/b/clip.mov")
	w.rmtree("/data/film")
	if row := w.entry("clip.mov"); row.OriginalPath != "/data/film/a/b/clip.mov" || row.FolderState != FolderTrashed {
		t.Errorf("row: %+v", row)
	}
	r := w.restore("clip.mov")
	if r.Path != "/data/film/a/b/clip.mov" || r.FolderGone {
		t.Errorf("got %+v", r)
	}
	same(t, want, w.state("/data/film/a/b/clip.mov"))
	if now, _, _ := w.at("/data/film"); now != film {
		t.Errorf("the folder is not the one that was deleted")
	}
	// The rest shows on its own now, and goes to the same folder.
	if r := w.restore("other.mov"); r.Path != "/data/film/a/b/other.mov" {
		t.Errorf("got %+v", r)
	}
}

func TestRestoreIntoAFolderMadeAgain(t *testing.T) {
	w := newVol(t)
	w.file("/data/film/a/clip.mov", 9)
	w.rmtree("/data/film")
	w.file("/data/film/a/new.mov", 5)
	again, _, _ := w.at("/data/film/a")
	r := w.restore("clip.mov")
	if r.Path != "/data/film/a/clip.mov" || r.Renamed {
		t.Errorf("got %+v", r)
	}
	if now, _, _ := w.at("/data/film/a"); now != again {
		t.Error("the present folder was replaced")
	}
}

func TestRestoreWhenTheFolderIsGone(t *testing.T) {
	w := newVol(t)
	w.file("/data/film/clip.mov", 9)
	w.rmtree("/data/film")
	film := w.entry("film")
	w.ok(w.m.Rmdir(w.ctx, meta.Ino(film.hourIno), film.ID.Leaf, true), "purge the folder")
	if row := w.entry("clip.mov"); row.FolderState != FolderGone || row.OriginalPath != "" {
		t.Errorf("row: %+v", row)
	}
	r := w.restore("clip.mov")
	if r.Path != "/"+RecoveredDir+"/clip.mov" || !r.FolderGone {
		t.Errorf("got %+v", r)
	}
	if _, _, ok := w.at(r.Path); !ok {
		t.Error("it is not there")
	}
}

func TestRestoreBringsTheSidecar(t *testing.T) {
	w := newVol(t)
	for i := range 2 { // two versions, each with its own sidecar
		w.file("/data/clip [1]*.mov", uint32(10+i))
		w.file("/data/._clip [1]*.mov", uint32(20+i))
		w.rm("/data/clip [1]*.mov")
		w.rm("/data/._clip [1]*.mov")
		time.Sleep(20 * time.Millisecond)
	}
	rows := w.list(Query{})
	if len(rows) != 2 {
		t.Fatalf("sidecars are listed: %+v", rows)
	}
	r, err := w.v.Restore(bg, rows[1].ID, 0) // the older one
	if err != nil {
		t.Fatal(err)
	}
	if _, a, ok := w.at("/data/._clip [1]*.mov"); r.Path != "/data/clip [1]*.mov" || !ok || a.Length != 20 {
		t.Errorf("%+v, sidecar %v %d", r, ok, a.Length)
	}
}

func TestListPages(t *testing.T) {
	w := newVol(t)
	want := map[string]bool{}
	for i := range 230 {
		n := fmt.Sprintf("f%03d", i)
		w.file("/data/"+n, 1)
		want[n] = true
	}
	for n := range want {
		w.rm("/data/" + n)
	}
	got := map[string]bool{}
	last := time.Now().Add(time.Hour)
	q := Query{Limit: 50}
	for pages := 0; ; pages++ {
		p, err := w.v.List(bg, q)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range p.Rows {
			if got[r.Name] || r.Deleted.After(last) || r.OriginalPath != "/data/"+r.Name {
				t.Errorf("twice, out of order or wrong path: %+v", r)
			}
			got[r.Name], last = true, r.Deleted
		}
		if p.Next == "" {
			break
		}
		// What leaves the trash between two pages must not shift the rest.
		if _, err := w.v.Restore(bg, p.Rows[0].ID, 0); err != nil {
			t.Fatal(err)
		}
		q.Cursor = p.Next
	}
	if len(got) != len(want) {
		t.Errorf("%d of %d seen", len(got), len(want))
	}
	if _, err := w.v.List(bg, Query{Cursor: "x"}); err != ErrCursor {
		t.Errorf("bad cursor: %v", err)
	}
}

func TestTwoRestoresAtOnce(t *testing.T) {
	w := newVol(t)
	other, err := OpenMover(w.url)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	for i := range 20 {
		n := fmt.Sprintf("clip%d.mov", i)
		w.file("/data/"+n, 5)
		w.rm("/data/" + n)
		id := w.entry(n).ID
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for k, m := range []*Mover{w.v, other} {
			wg.Add(1)
			go func() { defer wg.Done(); _, errs[k] = m.Restore(bg, id, 0) }()
		}
		wg.Wait()
		won := 0
		for _, err := range errs {
			var e *Error
			switch {
			case err == nil:
				won++
			case !errors.As(err, &e) || e.Code != CodeGone || e.Where != "/data/"+n:
				t.Errorf("the other person reads: %v", err)
			}
		}
		if _, _, ok := w.at("/data/" + n); won != 1 || !ok {
			t.Errorf("%s: %d won, there: %v", n, won, ok)
		}
	}
}

// places counts how often each inode has a place in the volume or the trash,
// at any depth: a half-filled folder in the trash has contents.
func (w *vol) places() map[uint64]int {
	n := map[uint64]int{}
	var walk func(ino meta.Ino)
	walk = func(ino meta.Ino) {
		var es []*meta.Entry
		w.ok(w.m.Readdir(w.ctx, ino, 0, &es), "readdir")
		for _, e := range es {
			if s := string(e.Name); s != "." && s != ".." {
				n[uint64(e.Inode)]++
				if e.Attr.Typ == meta.TypeDirectory {
					walk(e.Inode)
				}
			}
		}
	}
	walk(meta.RootInode)
	if err := w.v.scanAll(bg, "*", func(es []Entry) error {
		for _, e := range es {
			n[e.Ino]++
			if e.Kind == KindFolder {
				walk(meta.Ino(e.Ino))
			}
		}
		return nil
	}); err != nil {
		w.t.Fatal(err)
	}
	return n
}

func TestFolderRestoreStoppedAnywhere(t *testing.T) {
	said := false
	for stop := 1; ; stop++ {
		w := newVol(t)
		w.dir("/data")
		want := noTimes(buildTree(w))
		before := w.places()
		w.rmtree("/data/film")
		ctx, cancel := context.WithCancel(bg)
		n := 0
		w.v.step = func() {
			if n++; n == stop {
				cancel()
			}
		}
		id := w.entry("film").ID
		_, err := w.v.Restore(ctx, id, 0)
		cancel()
		w.v.step = nil
		after := w.places()
		for ino := range before {
			if after[ino] != 1 {
				t.Fatalf("stopped at %d: inode %d has %d places", stop, ino, after[ino])
			}
		}
		if err == nil {
			if stop < 20 || !said {
				t.Fatalf("%d steps; a row said that a restore was interrupted: %v", stop, said)
			}
			return
		}
		if _, _, ok := w.at("/data/film"); ok {
			t.Fatalf("stopped at %d: a part of the folder is visible", stop)
		}
		said = said || w.entry("film").Inside > 0
		w.restore("film")
		same(t, want, noTimes(w.state("/data/film")))
		if t.Failed() {
			t.Fatalf("stopped at %d", stop)
		}
	}
}

// TestRestoreMeetsTheCleanUp runs JuiceFS's own clean-up of the whole trash at
// the same time as restores: every file ends in one place only, or was removed
// by the clean-up and the restore says so.
func TestRestoreMeetsTheCleanUp(t *testing.T) {
	w := newVol(t)
	const n = 60
	inos := map[string]meta.Ino{}
	ids := map[string]ID{}
	for i := range n {
		name := fmt.Sprintf("f%02d", i)
		inos[name] = w.file("/data/"+name, 5)
		w.rm("/data/" + name)
		ids[name] = w.entry(name).ID
	}
	done := make(chan struct{})
	go func() { defer close(done); w.m.CleanupTrashBefore(w.ctx, time.Now().Add(2*time.Hour), nil) }()
	won := 0
	for name, id := range ids {
		r, err := w.v.Restore(bg, id, 0)
		var e *Error
		if err != nil && (!errors.As(err, &e) || e.Code != CodeGone || e.Where != "") {
			t.Errorf("%s: %v", name, err)
		}
		if ino, _, ok := w.at("/data/" + name); ok != (err == nil) || ok && (ino != inos[name] || r.Path != "/data/"+name) {
			t.Errorf("%s: restored=%v there=%v", name, err == nil, ok)
		}
		if err == nil {
			won++
		}
	}
	<-done
	t.Logf("the restore won %d of %d", won, n)
	if left := w.count(); left != 0 {
		t.Errorf("%d left", left)
	}
}

func TestRemoveOnlyWhatWasConfirmed(t *testing.T) {
	w := newVol(t)
	buildTree(w)
	w.file("/data/keep.mov", 5)
	w.file("/data/again.mov", 5)
	w.rmtree("/data/film")
	w.rm("/data/again.mov")
	before := w.used()
	sel, err := w.v.Select(bg, nil)
	if err != nil || sel.Count != 12+4*2+1+1+1+1 {
		t.Fatalf("%+v %v", sel, err)
	}
	// After the user looked: one more deletion, and one entry that was
	// restored and deleted again.
	w.rm("/data/keep.mov")
	w.restore("again.mov")
	w.rm("/data/again.mov")
	r, err := w.v.Remove(bg, sel.Marks)
	if err != nil || r.Count != sel.Count-1 || r.Failed != 0 {
		t.Errorf("%+v %v", r, err)
	}
	rows := w.list(Query{})
	if len(rows) != 2 {
		t.Errorf("left: %+v", rows)
	}
	if now := w.used(); now >= before {
		t.Errorf("used space %d, was %d", now, before)
	}
}

func TestSeveralNamesOfOneFile(t *testing.T) {
	w := newVol(t)
	three := func() {
		dir := w.dir("/data")
		ino := w.file("/data/one", 5)
		w.ok(w.m.Link(w.ctx, ino, dir, "two", nil), "link")
		w.ok(w.m.Link(w.ctx, ino, dir, "three", nil), "link")
		w.rm("/data/one")
		w.rm("/data/two")
		w.rm("/data/three")
	}
	three()
	for _, r := range w.list(Query{}) { // one list, then one restore after the other
		if _, err := w.v.Restore(bg, r.ID, r.Stamp()); err != nil {
			t.Errorf("%s: %v", r.Name, err)
		}
	}
	if _, a, _ := w.at("/data/two"); a.Nlink != 3 {
		t.Errorf("%d names", a.Nlink)
	}
	w.rm("/data/one")
	w.rm("/data/two")
	w.rm("/data/three")
	sel, err := w.v.Select(bg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := w.v.Remove(bg, sel.Marks); err != nil || r.Count != 3 || w.count() != 0 {
		t.Errorf("%+v %v, %d left", r, err, w.count())
	}
}

func (w *vol) used() int64 {
	n, err := w.v.rdb.Get(bg, "usedSpace").Int64()
	if err != nil {
		w.t.Fatal(err)
	}
	return n
}

func TestSelectOneFolder(t *testing.T) {
	w := newVol(t)
	buildTree(w)
	w.file("/data/other.mov", 5)
	w.rmtree("/data/film")
	w.rm("/data/other.mov")
	sel, err := w.v.Select(bg, []ID{w.entry("film").ID})
	if err != nil || sel.Count != 12+4*2+1+1+1 {
		t.Fatalf("%+v %v", sel, err)
	}
	if r, err := w.v.Remove(bg, sel.Marks); err != nil || r.Count != sel.Count {
		t.Fatalf("%+v %v", r, err)
	}
	if rows := w.list(Query{}); len(rows) != 1 || rows[0].Name != "other.mov" {
		t.Errorf("left: %+v", rows)
	}
}

func TestRestoreFromALiveFolder(t *testing.T) {
	w := newVol(t)
	buildTree(w)
	now := w.file("/data/film/again.mov", 3)
	w.rm("/data/film/again.mov")
	now = w.file("/data/film/again.mov", 4)
	w.rm("/data/film/top.prproj")
	w.rmtree("/data/film/sub1")
	film, _, _ := w.at("/data/film")
	r, err := w.v.RestoreFrom(bg, uint64(film))
	if err != nil || r.Items != 1+3+2 || r.Left != 1 || r.Path != "/data/film" {
		t.Fatalf("%+v %v", r, err)
	}
	if ino, _, _ := w.at("/data/film/again.mov"); ino != now {
		t.Error("the present file was replaced")
	}
	if _, _, ok := w.at("/data/film/sub1/deep/f2.mov"); !ok {
		t.Error("the subfolder is not whole")
	}
}

func TestRestoreRefusesAnotherOne(t *testing.T) {
	w := newVol(t)
	w.file("/data/clip.mov", 5)
	w.rm("/data/clip.mov")
	old := w.entry("clip.mov")
	w.restore("clip.mov")
	w.rm("/data/clip.mov")
	_, err := w.v.Restore(bg, old.ID, old.Stamp())
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeChanged {
		t.Errorf("got %v", err)
	}
}

func TestShortenedNames(t *testing.T) {
	w := newVol(t)
	base := strings.Repeat("日", 82) // 246 bytes
	w.file("/data/film/"+base+"1.mov", 1)
	w.file("/data/film/"+base+"2.mov", 2)
	w.rmtree("/data/film")
	r := w.restore("film")
	got := w.state("/data/film")
	// Two files, one shortened name: one goes back, the other is not lost.
	if len(got)+r.Left != 3 {
		t.Fatalf("%+v %v", r, got)
	}
	for _, row := range w.list(Query{}) {
		if !row.Cut {
			t.Errorf("row does not say that the name was shortened: %+v", row)
		}
		if x, err := w.v.Restore(bg, row.ID, 0); err != nil || !x.NameCut || !x.Renamed {
			t.Errorf("%+v %v", x, err)
		}
	}
	if got := w.state("/data/film"); len(got) != 3 {
		t.Errorf("%v", got)
	}
}

func TestQuotaCountsWhatComesBack(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	if err := w.m.HandleQuota(w.ctx, meta.QuotaSet, "/data/film", map[string]*meta.Quota{"/data/film": {MaxSpace: 1 << 30, MaxInodes: 1000}}, false, false, false); err != nil {
		t.Fatal(err)
	}
	v, err := OpenMover(w.url) // reads the quotas as a new helper does
	if err != nil {
		t.Fatal(err)
	}
	w.file("/data/film/clip.mov", 100000)
	w.rm("/data/film/clip.mov")
	if _, err := v.Restore(bg, w.entry("clip.mov").ID, 0); err != nil {
		t.Fatal(err)
	}
	v.Close()
	// The volume's own client saw +1 and -1; the helper's +1 remains.
	w.m.FlushSession()
	n, err := w.v.rdb.HGet(bg, "dirQuotaUsedInodes", film.String()).Int64()
	if err != nil || n != 1 {
		t.Errorf("the quota counts %d files, want 1 (%v)", n, err)
	}
}

func TestProjectGuard(t *testing.T) {
	req := Request{ProjectDepth: 2, Projects: []string{"/data/film"}}
	for p, want := range map[string]bool{"/data/film": true, "/data/film/a/b": true, "/data/filmer": false, "/data": true, "/data/x/y": false} {
		if req.allowed(p) != want {
			t.Errorf("%s: %v", p, !want)
		}
	}
	w := newVol(t)
	w.file("/data/other/clip.mov", 5)
	w.rm("/data/other/clip.mov")
	w.v.Allowed = req.allowed
	_, err := w.v.Restore(bg, w.entry("clip.mov").ID, 0)
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeProject || w.count() != 1 {
		t.Errorf("got %v", err)
	}
}

func TestIDs(t *testing.T) {
	id := ID{"2026-12-23-14", "1-5-caf\xe9.mov"}
	if got, err := ParseID(id.String()); err != nil || got != id {
		t.Errorf("%v %v", got, err)
	}
	for _, bad := range []string{".trash/2026-12-23-14", ".trash/x/1-2-a", "data/film", ".trash/2026-12-23-14/a/b", ".trash/2026-12-23-14/"} {
		if _, err := IDFromPath(bad); err == nil {
			t.Errorf("%s was accepted", bad)
		}
	}
}
