//go:build linux || darwin || windows

package voltrash

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/redis/go-redis/v9"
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

func TestRestoreFolderLeavesOtherFoldersAlone(t *testing.T) {
	w := newVol(t)
	w.file("/data/film/clip.mov", 1)
	w.file("/data/other/clip.mov", 2) // its folder stays
	w.rm("/data/other/clip.mov")
	w.file("/data/gone/sub/clip.mov", 3) // its folder goes too
	w.rmtree("/data/gone")
	w.rmtree("/data/film")
	if r := w.restore("film"); r.Items != 2 || r.Left != 0 || r.Lost != 0 {
		t.Errorf("got %+v", r)
	}
	if n := w.count(); n != 4 {
		t.Errorf("%d entries in the trash, want the 4 of the other folders", n)
	}
	if got := w.state("/data"); len(got) != 4 { // data, film, film/clip.mov, other
		t.Errorf("in the volume: %v", got)
	}
}

// A subfolder whose name is in use in the folder that is restored stays in the
// trash, with everything that was in it.
func TestRestoreFolderWithATakenSubfolder(t *testing.T) {
	w := newVol(t)
	w.file("/data/film/sub/old.mov", 1)
	w.rmtree("/data/film/sub")
	w.file("/data/film/sub/new.mov", 2)
	film, _, _ := w.at("/data/film")
	now := w.state("/data/film")
	r, err := w.v.RestoreFrom(bg, uint64(film))
	if err != nil || r.Items != 0 || r.Left != 1 {
		t.Errorf("%+v %v", r, err)
	}
	same(t, now, w.state("/data/film"))
	if row := w.entry("sub"); w.count() != 2 || row.Inside != 0 {
		t.Errorf("%d entries, the old folder: %+v", w.count(), row)
	}
}

func TestRestoreWhenAFileHasTheFoldersName(t *testing.T) {
	w := newVol(t)
	w.file("/data/film/clip.mov", 5)
	w.rmtree("/data/film")
	w.file("/data/film", 9)
	now := w.state("/data/film")
	r := w.restore("clip.mov")
	if !strings.HasPrefix(r.Path, "/data/film (restored ") || !strings.HasSuffix(r.Path, ")/clip.mov") {
		t.Errorf("got %+v", r)
	}
	if _, _, ok := w.at(r.Path); !ok {
		t.Errorf("nothing at %s", r.Path)
	}
	same(t, now, w.state("/data/film"))
}

// Another person takes a file out of the trash while its folder is restored,
// and removes one while the trash is emptied: neither is counted.
func TestWhatSomebodyElseTookIsNotCounted(t *testing.T) {
	w := newVol(t)
	w.file("/data/film/a.mov", 5)
	w.rmtree("/data/film")
	purge := func(name string) {
		e := w.entry(name)
		w.ok(w.m.Unlink(w.ctx, meta.Ino(e.hourIno), e.ID.Leaf, true), "purge")
	}
	w.v.step = func() { w.v.step = nil; purge("a.mov") }
	if r := w.restore("film"); r.Items != 1 || r.Lost != 1 {
		t.Errorf("restore: %+v", r)
	}
	w.file("/data/b.mov", 5)
	w.rm("/data/b.mov")
	sel, err := w.v.Select(bg, nil)
	if err != nil {
		t.Fatal(err)
	}
	w.v.step = func() { w.v.step = nil; purge("b.mov") }
	if r, err := w.v.Remove(bg, sel.Marks); err != nil || r.Count != 0 || r.Bytes != 0 || r.Failed != 0 {
		t.Errorf("remove: %+v %v", r, err)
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

// beforeMGet runs do once, before the next read of attributes.
type beforeMGet struct{ do func() }

func (h *beforeMGet) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *beforeMGet) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *beforeMGet) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if do := h.do; do != nil && cmd.Name() == "mget" {
			h.do = nil
			do()
		}
		return next(ctx, cmd)
	}
}

// Another restore moves the entry between the read of its name and the read of
// its time: the person reads where the file is, not that it was deleted again.
func TestRestoreMeetsAnotherWhileItReads(t *testing.T) {
	w := newVol(t)
	other, err := OpenMover(w.url)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	w.file("/data/clip.mov", 5)
	w.rm("/data/clip.mov")
	row := w.entry("clip.mov")
	w.v.rdb.AddHook(&beforeMGet{do: func() {
		if _, err := other.Restore(bg, row.ID, row.Stamp()); err != nil {
			t.Error(err)
		}
	}})
	_, err = w.v.Restore(bg, row.ID, row.Stamp())
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeGone || e.Where != "/data/clip.mov" {
		t.Errorf("got %v", err)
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

// stopRestoreAt restores a folder and stops before change number n.
func (w *vol) stopRestoreAt(name string, n int) {
	w.t.Helper()
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	k := 0
	w.v.step = func() {
		if k++; k == n-1 { // the step runs after the check for a stop
			cancel()
		}
	}
	defer func() { w.v.step = nil }()
	if _, err := w.v.Restore(ctx, w.entry(name).ID, 0); err == nil {
		w.t.Fatalf("the restore ended before change %d", n)
	}
}

// missing counts the inodes that have no place any more.
func missing(before, after map[uint64]int) (n int) {
	for ino := range before {
		if after[ino] == 0 {
			n++
		}
	}
	return n
}

// An interrupted restore leaves things inside the trashed folder that are no
// entries of the trash. Wherever it stops, the row and the count include them,
// and a removal takes what was counted: not one thing more.
func TestRemoveCountsWhatAnInterruptedRestoreLeftInside(t *testing.T) {
	const things = 12 + 4*2 + 1 + 1 + 1
	for _, stop := range []int{2, 8, 13, 18, things} { // one file in, half the files, all, half the folders, all but film
		for _, all := range []bool{false, true} {
			w := newVol(t)
			w.dir("/data")
			buildTree(w)
			w.file("/data/live.mov", 5)
			live := w.state("/data/live.mov")
			before := w.places()
			w.rmtree("/data/film")
			full, err := w.v.Select(bg, nil)
			if err != nil {
				t.Fatal(err)
			}
			w.stopRestoreAt("film", stop)
			row := w.entry("film")
			if row.Inside != int64(stop-1) {
				t.Errorf("stopped at %d: the row says %d inside", stop, row.Inside)
			}
			ids := []ID{row.ID}
			if all {
				ids = nil
			}
			sel, err := w.v.Select(bg, ids)
			if err != nil || sel.Count != things || sel.Inside != stop-1 || sel.Bytes != full.Bytes {
				t.Fatalf("stopped at %d: %d counted, %d inside, %d bytes of %d, %v", stop, sel.Count, sel.Inside, sel.Bytes, full.Bytes, err)
			}
			r, err := w.v.Remove(bg, sel.Marks)
			if err != nil || r.Count != sel.Count || r.Bytes != sel.Bytes || r.Failed != 0 {
				t.Errorf("stopped at %d: %+v %v", stop, r, err)
			}
			if lost := missing(before, w.places()); lost != sel.Count {
				t.Errorf("stopped at %d: %d counted, %d gone", stop, sel.Count, lost)
			}
			same(t, live, w.state("/data/live.mov"))
			if n := w.count(); n != 0 {
				t.Errorf("stopped at %d: %d entries left", stop, n)
			}
		}
	}
}

// A restore that is interrupted after the count moves counted entries into the
// folder. An old confirmation takes none of them, and not the folder.
func TestRemoveKeepsWhatCameIntoTheFolderSince(t *testing.T) {
	w := newVol(t)
	for i := range 6 {
		w.file(fmt.Sprintf("/data/film/f%d", i), 5)
	}
	before := w.places()
	w.rmtree("/data/film")
	sel, err := w.v.Select(bg, nil)
	if err != nil || sel.Count != 7 {
		t.Fatalf("%+v %v", sel, err)
	}
	w.stopRestoreAt("film", 4)
	r, err := w.v.Remove(bg, sel.Marks)
	if err != nil || r.Count != 3 || missing(before, w.places()) != 3 {
		t.Errorf("%+v %v, %d gone", r, err, missing(before, w.places()))
	}
	// The same when they come in at the moment the folder is removed.
	w = newVol(t)
	w.file("/data/film/f", 5)
	w.dir("/data/film/sub")
	w.rmtree("/data/film")
	film, f, sub := w.entry("film"), w.entry("f"), w.entry("sub")
	w.v.step = func() {
		w.v.step = nil
		for _, e := range []Row{f, sub} {
			w.ok(w.m.Rename(w.ctx, meta.Ino(e.hourIno), e.ID.Leaf, meta.Ino(film.Ino), e.Name, meta.RenameNoReplace|meta.RenameRestore, nil, nil), "a restore of somebody else")
		}
	}
	r, err = w.v.Remove(bg, []uint64{film.mark()})
	if err != nil || r.Count != 0 || r.Failed != 1 || !strings.Contains(r.Error, "film holds something") {
		t.Errorf("%+v %v", r, err)
	}
	if w.restore("film"); len(w.state("/data/film")) != 3 {
		t.Error("the folder did not stay whole")
	}
}

// Somebody brings the folder back while the things inside it are removed: what
// is in the volume again is left alone.
func TestRemoveStopsWhenTheFolderIsBack(t *testing.T) {
	w := newVol(t)
	for i := range 6 {
		w.file(fmt.Sprintf("/data/film/f%d", i), 5)
	}
	w.rmtree("/data/film")
	w.stopRestoreAt("film", 7) // everything is inside
	sel, err := w.v.Select(bg, nil)
	if err != nil || sel.Count != 7 {
		t.Fatalf("%+v %v", sel, err)
	}
	other, err := OpenMover(w.url)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	film := w.entry("film")
	k := 0
	w.v.step = func() {
		if k++; k == 3 { // the folder itself, then f, then this one
			if _, err := other.Restore(bg, film.ID, 0); err != nil {
				t.Error(err)
			}
		}
	}
	r, err := w.v.Remove(bg, sel.Marks)
	w.v.step = nil
	if err != nil || r.Count > 2 || len(w.state("/data/film")) != 7-r.Count {
		t.Errorf("%+v %v, in the volume: %d", r, err, len(w.state("/data/film")))
	}
}

// An interrupted removal leaves nothing without the folder that stands for it.
func TestRemoveTakesFoldersLast(t *testing.T) {
	w := newVol(t)
	buildTree(w)
	w.rmtree("/data/film")
	sel, err := w.v.Select(bg, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	k := 0
	w.v.step = func() {
		if k++; k == 8 {
			cancel()
		}
	}
	r, err := w.v.Remove(ctx, sel.Marks)
	w.v.step = nil
	if err == nil || r.Count != 8 {
		t.Fatalf("%+v %v", r, err)
	}
	for _, e := range w.list(Query{Match: "f"}) {
		if e.OriginalPath == "" || e.FolderState == FolderGone {
			t.Errorf("%s has no folder any more", e.Name)
		}
	}
	if rows := w.list(Query{}); len(rows) != 1 || rows[0].Name != "film" {
		t.Errorf("the list: %+v", rows)
	}
}

// An old confirmation does not remove a file that was restored and deleted
// again since, also not when that happens during the removal, and also not one
// of several names of a file.
func TestRemoveLeavesWhatWasDeletedAgain(t *testing.T) {
	again := func(w *vol, name string) {
		w.restore(name)
		time.Sleep(2 * time.Millisecond)
		w.rm("/data/" + name)
	}
	for _, linked := range []bool{false, true} {
		w := newVol(t)
		ino := w.file("/data/one", 5)
		if linked {
			w.ok(w.m.Link(w.ctx, ino, w.dir("/data"), "three", nil), "link")
			w.ok(w.m.Link(w.ctx, ino, w.dir("/data"), "live", nil), "link")
		} else {
			w.file("/data/three", 5)
		}
		w.rm("/data/one")
		w.rm("/data/three")
		sel, err := w.v.Select(bg, []ID{w.entry("one").ID})
		if err != nil || sel.Count != 1 {
			t.Fatalf("%+v %v", sel, err)
		}
		again(w, "one")
		if r, err := w.v.Remove(bg, sel.Marks); err != nil || r.Count != 0 || w.count() != 2 {
			t.Errorf("linked=%v: %+v %v, %d left", linked, r, err, w.count())
		}
	}
	// During the removal: the second entry was read together with the first.
	w := newVol(t)
	for _, n := range []string{"a", "b", "c"} {
		w.file("/data/"+n, 5)
		w.rm("/data/" + n)
	}
	sel, err := w.v.Select(bg, nil)
	if err != nil || sel.Count != 3 {
		t.Fatalf("%+v %v", sel, err)
	}
	w.v.step = func() {
		w.v.step = nil
		again(w, "c") // a small folder is scanned in the order of its entries
	}
	if r, err := w.v.Remove(bg, sel.Marks); err != nil || r.Count != 2 || w.count() != 1 {
		t.Errorf("%+v %v, %d left", r, err, w.count())
	}
	w.entry("c")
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

// JuiceFS keeps 255 bytes of a name together with its two numbers, so the
// longest names lose their end.
func TestShortenedNames(t *testing.T) {
	w := newVol(t)
	base := strings.Repeat("日", 81) + "abcdefgh" // 251 bytes
	for i, n := range []string{base + ".moA", base + ".moB", strings.Repeat("日", 85)} {
		if len(n) != meta.MaxName {
			t.Fatalf("%d bytes", len(n))
		}
		w.file("/data/film/"+n, uint32(i+1))
	}
	w.rmtree("/data/film")
	film := w.entry("film")
	for _, row := range w.list(Query{Folder: film.Ino}) {
		if !row.Cut || len(row.ID.Leaf) != meta.MaxName || !utf8.ValidString(row.Name) || strings.Contains(row.Name, ".mo") {
			t.Errorf("not a shortened name, or it is not said: %+v", row)
		}
	}
	r := w.restore("film")
	got := w.state("/data/film")
	// Two files, one shortened name: one goes back, the other is not lost.
	if len(got) != 3 || r.Left != 1 {
		t.Fatalf("%+v %v", r, got)
	}
	left := w.list(Query{})
	if len(left) != 1 {
		t.Fatalf("left: %+v", left)
	}
	if x, err := w.v.Restore(bg, left[0].ID, 0); err != nil || !x.NameCut || !x.Renamed {
		t.Errorf("%+v %v", x, err)
	}
	if got := w.state("/data/film"); len(got) != 4 {
		t.Errorf("%v", got)
	}
}

// The numbers in front of a name count only when they are the entry's own.
func TestEntryNames(t *testing.T) {
	val := string(append([]byte{meta.TypeFile}, 0, 0, 0, 0, 0, 0, 0, 5))
	for leaf, want := range map[string]Entry{
		"3-5-a-b.mov": {Folder: 3, Name: "a-b.mov"},
		"3-6-a.mov":   {Name: "3-6-a.mov"}, // the entry is number 5
		"3-5-":        {Name: "3-5-"},
		"x-5-a.mov":   {Name: "x-5-a.mov"},
	} {
		if e, ok := newEntry(hourDir{"2026-12-23-14", 9}, leaf, val); !ok || e.Folder != want.Folder || e.Name != want.Name || e.Ino != 5 || e.Cut {
			t.Errorf("%s: %+v", leaf, e)
		}
	}
}

// The helper does one thing and ends: the volume's own client cleans up.
func TestTheHelperRunsNoBackgroundJobs(t *testing.T) {
	if c := moverConf(); !c.NoBGJob || c.MaxDeletes != 0 {
		t.Errorf("%+v", c)
	}
}

// The end of its input means that the Manager is gone.
func TestTheHelperStopsWithTheManager(t *testing.T) {
	w := newVol(t)
	for i := range 5 {
		w.file(fmt.Sprintf("/data/f%d", i), 5)
		w.rm(fmt.Sprintf("/data/f%d", i))
	}
	sel, err := w.v.Select(bg, nil)
	if err != nil {
		t.Fatal(err)
	}
	line, _ := json.Marshal(Request{MetaURL: w.url, Op: OpRemove, Marks: PackMarks(sel.Marks)})
	run := func(in io.Reader) *Reply {
		var out bytes.Buffer
		if err := Serve(in, &out); err != nil {
			t.Fatal(err)
		}
		var last event
		for dec := json.NewDecoder(&out); dec.More(); {
			if err := dec.Decode(&last); err != nil {
				t.Fatal(err)
			}
		}
		return last.Reply
	}
	if r := run(bytes.NewReader(line)); r.Err == nil || r.Err.Code != CodeInterrupt || w.count() != 5 {
		t.Errorf("the input ended: %+v, %d left", r, w.count())
	}
	in, stop := io.Pipe()
	go func() { _, _ = stop.Write(append(line, '\n')) }()
	defer stop.Close()
	if r := run(in); r.Err != nil || r.Removed.Count != 5 || w.count() != 0 {
		t.Errorf("%+v, %d left", r, w.count())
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

// A slice leads to the files that use it, also through a clone, a hard link
// and the trash.
func TestFilesOf(t *testing.T) {
	w := newVol(t)
	slice := func(path string) uint64 {
		ino, _, _ := w.at(path)
		l, err := w.v.rdb.LRange(bg, fmt.Sprintf("c%d_0", ino), 0, -1).Result()
		if err != nil || len(l) == 0 {
			t.Fatalf("%s: %v %v", path, l, err)
		}
		return binary.BigEndian.Uint64([]byte(l[0][4:12]))
	}
	for i := range 30 {
		w.file(fmt.Sprintf("/data/film/other%d", i), 10)
	}
	ids := map[uint64]bool{}
	w.file("/data/film/a b.mov", 100)
	ids[slice("/data/film/a b.mov")] = true
	linked := w.file("/data/film/one", 10)
	dir, _, _ := w.at("/data/film")
	w.ok(w.m.Link(w.ctx, linked, dir, "two", nil), "link")
	ids[slice("/data/film/one")] = true
	w.file("/data/film/gone.mov", 10)
	ids[slice("/data/film/gone.mov")] = true
	w.rm("/data/film/gone.mov")
	names, total, err := w.v.FilesOf(bg, ids, 20)
	want := []string{"/data/film/a b.mov", "/data/film/one", "/data/film/gone.mov (in the trash)"}
	if err != nil || total != 3 || !slices.Equal(names, want) {
		t.Errorf("%q, %d files, %v; want %q", names, total, err, want)
	}
	if names, total, err := w.v.FilesOf(bg, ids, 1); err != nil || total != 3 || len(names) != 1 {
		t.Errorf("limit 1: %q, %d files, %v", names, total, err)
	}
	if names, total, err := w.v.FilesOf(bg, map[uint64]bool{1 << 40: true}, 20); err != nil || total != 0 || len(names) != 0 {
		t.Errorf("a slice of no file: %q, %d, %v", names, total, err)
	}
}
