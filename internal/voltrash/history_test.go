//go:build linux || darwin || windows

package voltrash

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/historypath"
)

// save replaces a file the way most programs do: a temporary file and a
// rename. It returns the new file's number.
func (w *vol) save(p string, n uint32) meta.Ino {
	w.t.Helper()
	tmp := path.Join(path.Dir(p), "saving.tmp")
	ino := w.file(tmp, n)
	w.mv(tmp, p)
	return ino
}

func (w *vol) mv(from, to string) {
	w.t.Helper()
	a, _, _ := w.at(path.Dir(from))
	b := w.dir(path.Dir(to))
	w.ok(w.m.Rename(w.ctx, a, path.Base(from), b, path.Base(to), 0, nil, nil), "rename "+from+" to "+to)
}

// rules has the top-level folder /data switched on.
func (w *vol) rules() HistoryRules {
	r := DefaultHistoryRules()
	r.Folders = []uint64{uint64(w.dir("/data"))}
	return r
}

func (w *vol) pass(req HistoryRequest) *HistoryReport {
	w.t.Helper()
	r, err := w.v.History(bg, &req)
	if err != nil {
		w.t.Fatal(err)
	}
	if r.Failed > 0 {
		w.t.Fatalf("%d failed: %s", r.Failed, r.Error)
	}
	return r
}

func (w *vol) keep() *HistoryReport { w.t.Helper(); return w.pass(HistoryRequest{Rules: w.rules()}) }

func (w *vol) versions(folder meta.Ino, name string) []Version {
	w.t.Helper()
	r := w.rules()
	vs, err := w.v.HistoryVersions(bg, uint64(folder), name, &r)
	if err != nil {
		w.t.Fatal(err)
	}
	return vs
}

func (w *vol) listing(folder meta.Ino) *HistoryListing {
	w.t.Helper()
	r := w.rules()
	l, err := w.v.HistoryFolder(bg, uint64(folder), &r)
	if err != nil {
		w.t.Fatal(err)
	}
	return l
}

// content is what a copy must have in common with its version.
func (w *vol) content(ino meta.Ino) string {
	w.t.Helper()
	var a meta.Attr
	w.ok(w.m.GetAttr(w.ctx, ino, &a), "getattr")
	var sl []meta.Slice
	w.ok(w.m.Read(w.ctx, ino, 0, &sl), "read")
	var tag []byte
	w.m.GetXattr(w.ctx, ino, "user.tag", &tag)
	return fmt.Sprintf("mode=%o uid=%d gid=%d len=%d mtime=%d.%d tag=%s slices=%v", a.Mode, a.Uid, a.Gid, a.Length, a.Mtime, a.Mtimensec, tag, sl)
}

func (w *vol) dress(ino meta.Ino, i int) {
	w.t.Helper()
	w.ok(w.m.SetAttr(w.ctx, ino, meta.SetAttrMtime|meta.SetAttrUID|meta.SetAttrMode, 0,
		&meta.Attr{Mtime: 1760000000 + int64(i)*60, Mtimensec: 123456789, Uid: 501, Mode: 0o600 + uint16(i%8)}), "setattr")
	w.ok(w.m.SetXattr(w.ctx, ino, "user.tag", fmt.Appendf(nil, "red %d", i), 0), "xattr")
}

func TestHistoryKeepsEachSave(t *testing.T) {
	w := newVol(t)
	const n = 100
	want := map[string]string{}
	var before map[string]string
	for i := range n + 1 {
		ino := w.save("/data/film/Cut.prproj", uint32(1000+i))
		w.dress(ino, i)
		if i < n {
			want[fmt.Sprint(ino)] = w.content(ino)
		}
	}
	film := w.dir("/data/film")
	before = w.state("/data")
	if r := w.keep(); r.Moved != n || r.Waiting != 0 || len(r.Skipped) != 0 {
		t.Fatalf("%+v", r)
	}
	if w.count() != 0 {
		t.Errorf("%d entries are still in the trash", w.count())
	}
	vs := w.versions(film, "Cut.prproj")
	if len(vs) != n {
		t.Fatalf("%d versions of %d", len(vs), n)
	}
	for i, x := range vs {
		if x.ID.Hour != "" {
			t.Errorf("version %d is still in the trash", i)
		}
		if got := w.content(meta.Ino(x.Ino)); got != want[fmt.Sprint(x.Ino)] {
			t.Errorf("version %d: %s, saved as %s", i, got, want[fmt.Sprint(x.Ino)])
		}
		r, err := w.v.RestoreVersion(bg, x.ID)
		if err != nil {
			t.Fatal(err)
		}
		if name := versionName("Cut.prproj", x.Saved, 1); r.Path != "/data/film/"+name {
			t.Errorf("came back as %s, want %s", r.Path, name)
		}
		ino, _, ok := w.at(r.Path)
		if !ok || w.content(ino) != want[fmt.Sprint(x.Ino)] || uint64(ino) == x.Ino {
			t.Errorf("%s is not a copy of its version", r.Path)
		}
	}
	after := w.state("/data")
	maps.DeleteFunc(after, func(p, _ string) bool { return strings.Contains(p, "(version ") })
	// The folder's own date moves: copies came into it.
	delete(before, "/data/film")
	delete(after, "/data/film")
	same(t, before, after)
	if len(w.versions(film, "Cut.prproj")) != n {
		t.Error("a restore used up a version")
	}
}

func TestHistoryNeverTouchesALiveFile(t *testing.T) {
	w := newVol(t)
	for i := range 5 {
		w.save("/data/film/Cut.prproj", uint32(i+1))
		w.save("/data/film/notes.txt", uint32(i+1))
		w.save("/data/film/clip.mov", uint32(i+1))
	}
	w.file("/other/a.prproj", 9)
	before, other := w.state("/data"), w.state("/other")
	w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	same(t, before, w.state("/data"))
	same(t, other, w.state("/other"))
}

func TestWhatIsAVersion(t *testing.T) {
	for name, want := range map[string]string{
		"Cut.prproj": "prproj", "CUT.PRPROJ": "prproj", "Cut.prproj.bak": "prproj", "notes.txt~": "txt", "a.b.psd": "psd", "README": "",
		"clip.mov": "mov", "._Cut.prproj": "-", ".Cut.prproj": "-", "~$plan.docx": "-", "~WRL0001.docx": "-", ".~lock.a.odt#": "-",
	} {
		kind, ok := kindOfName(name)
		if !ok {
			kind = "-"
		}
		if kind != want {
			t.Errorf("%s: %q, want %q", name, kind, want)
		}
	}
	for name, want := range map[string]bool{"Adobe Premiere Pro Auto-Save": true, "Auto Saves": true, "autosave": true, "Avid Attic": true,
		".cache": true, "Footage": false, "Author saves": false, "Save the date": false} {
		if skipFolder(name) != want {
			t.Errorf("%s: %v", name, !want)
		}
	}

	w := newVol(t)
	twice := func(p string, n uint32) { w.save(p, n); w.save(p, n) }
	twice("/data/film/Cut.prproj", 10)
	twice("/data/film/clip.mov", 10)
	twice("/data/film/clip2.mov", 10)
	twice("/data/film/huge.psd", 3000)
	twice("/data/film/._Loose.prproj", 10) // of a file that has no version
	twice("/data/film/~$plan.docx", 10)
	twice("/data/film/Adobe Premiere Pro Auto-Save/Cut-1.prproj", 10)
	twice("/data/film/.cache/deep/x.prproj", 10)
	twice("/data/film/"+strings.Repeat("n", 247)+".prproj", 10)
	twice("/other/film/Cut.prproj", 10)
	twice("/other/film/clip.mov", 10)
	film, _, _ := w.at("/data/film")
	a := w.file("/data/film/two.prproj", 10)
	w.ok(w.m.Link(w.ctx, a, film, "names.prproj", nil), "link")
	w.save("/data/film/two.prproj", 10)
	rules := w.rules()
	rules.MaxSize = 2999
	r := w.pass(HistoryRequest{Rules: rules})
	if want := map[string]int{SkipKind: 2, SkipSize: 1, SkipName: 1, SkipLinked: 1, SkipFolder: 2}; r.Moved != 1 || !maps.Equal(r.Skipped, want) {
		t.Errorf("moved %d, skipped %v, want %v", r.Moved, r.Skipped, want)
	}
	if !maps.Equal(r.Kinds, map[string]int{"mov": 2}) {
		t.Errorf("kinds: %v", r.Kinds)
	}
	if len(w.versions(film, "Cut.prproj")) != 1 {
		t.Error("the one version is not listed")
	}
	// Switched on later, the ones that are still in the trash come too.
	rules.Folders = append(rules.Folders, uint64(w.dir("/other")))
	rules.Kinds = append(rules.Kinds, "mov")
	if r := w.pass(HistoryRequest{Rules: rules}); r.Moved != 4 {
		t.Errorf("moved %d", r.Moved)
	}
}

func TestHistoryBelongsToFolderAndName(t *testing.T) {
	w := newVol(t)
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	film := w.dir("/data/film")
	w.keep()
	n := func(name string) int { return len(w.versions(film, name)) }
	// The folder gets another name and another place, and stays the same.
	w.mv("/data/film", "/data/2026/film b")
	w.save("/data/2026/film b/Cut.prproj", 3)
	w.keep()
	if n("Cut.prproj") != 2 || w.listing(film).Path != "/data/2026/film b" {
		t.Fatalf("%d versions after the folder moved", n("Cut.prproj"))
	}
	// The file gets another name: the history stays with the old one.
	w.mv("/data/2026/film b/Cut.prproj", "/data/2026/film b/Final.prproj")
	if n("Cut.prproj") != 2 || n("Final.prproj") != 0 {
		t.Error("the history went with the file")
	}
	l := w.listing(film)
	if len(l.Files) != 2 || l.Files[0].Name != "Cut.prproj" || l.Files[0].Live || l.Files[0].Versions != 2 || !l.Files[1].Live || l.Files[1].Versions != 0 {
		t.Errorf("%+v", l.Files)
	}
	// Made again: the history goes on.
	w.save("/data/2026/film b/Cut.prproj", 4)
	w.save("/data/2026/film b/Cut.prproj", 5)
	w.keep()
	if n("Cut.prproj") != 3 {
		t.Errorf("%d versions after the file was made again", n("Cut.prproj"))
	}
	// Two files swap names: nothing is replaced, each name keeps its list.
	w.mv("/data/2026/film b/Cut.prproj", "/data/2026/film b/x.tmp")
	w.mv("/data/2026/film b/Final.prproj", "/data/2026/film b/Cut.prproj")
	w.mv("/data/2026/film b/x.tmp", "/data/2026/film b/Final.prproj")
	if r := w.keep(); r.Moved != 0 || n("Cut.prproj") != 3 || n("Final.prproj") != 0 {
		t.Error("a swap changed a history")
	}
	// The folder is deleted for good: its versions are found by its last path.
	w.rmtree("/data/2026/film b")
	w.pass(HistoryRequest{Rules: w.rules(), TakeWaiting: true})
	gone, err := w.v.HistoryGone(bg)
	if err != nil || len(gone) != 1 || gone[0].Name != "/data/2026/film b" || gone[0].Ino != uint64(film) {
		t.Fatalf("gone: %+v, %v", gone, err)
	}
	if n("Cut.prproj") != 4 || n("Final.prproj") != 1 {
		t.Errorf("%d and %d versions of a deleted folder", n("Cut.prproj"), n("Final.prproj"))
	}
	r, err := w.v.RestoreVersion(bg, w.versions(film, "Cut.prproj")[0].ID)
	if err != nil || !r.FolderGone || path.Dir(r.Path) != "/"+RestoredVersionsDir {
		t.Fatalf("%+v, %v", r, err)
	}
	// The folder comes back from the trash with its number: and its history.
	w.restore("film b")
	if gone, _ := w.v.HistoryGone(bg); len(gone) != 0 || w.listing(film).State != FolderLive {
		t.Errorf("still gone: %+v", gone)
	}
}

func TestADeletedFileWaitsInTheTrash(t *testing.T) {
	w := newVol(t)
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	w.save("/data/film/Cut.prproj", 3)
	w.file("/data/film/._Cut.prproj", 7)
	before := w.state("/data")
	film := w.dir("/data/film")
	w.rmtree("/data/film")
	r := w.keep()
	if r.Moved != 2 || r.Waiting != 1 {
		t.Fatalf("%+v", r)
	}
	vs := w.versions(film, "Cut.prproj")
	if len(vs) != 3 || vs[0].ID.Hour == "" || vs[1].ID.Hour != "" {
		t.Fatalf("the list must show what waits: %+v", vs)
	}
	// The Trash tab brings the whole folder back.
	w.restore("film")
	after := w.state("/data")
	for _, dir := range []string{"/data", "/data/film"} { // rm moved their dates
		delete(before, dir)
		delete(after, dir)
	}
	same(t, before, after)
	if got := len(w.versions(film, "Cut.prproj")); got != 2 {
		t.Errorf("%d versions after the restore", got)
	}
	// Deleted again, and nobody comes for it: before the trash lets it go, the
	// history takes it, with its "._" file.
	w.rmtree("/data/film")
	at := func(d time.Duration) { w.v.Now = func() time.Time { return time.Now().Add(d) } }
	at(5 * 24 * time.Hour)
	if r := w.keep(); r.Moved != 0 || r.Waiting != 1 {
		t.Errorf("after 5 of 7 days: %+v", r)
	}
	// The setting is about to be lowered to 6 days.
	if r := w.pass(HistoryRequest{Rules: w.rules(), TrashDays: 6}); r.Moved != 1 || r.Waiting != 0 {
		t.Errorf("with 6 days of trash: %+v", r)
	}
	w.restore("film")
	w.save("/data/film/Cut.prproj", 4)
	w.rm("/data/film/Cut.prproj")
	at(6 * 24 * time.Hour)
	if r := w.keep(); r.Moved != 1 || r.Waiting != 0 {
		t.Errorf("after 6 of 7 days: %+v", r)
	}
	if vs := w.versions(film, "Cut.prproj"); len(vs) != 4 || slices.ContainsFunc(vs, func(v Version) bool { return v.ID.Hour != "" }) {
		t.Errorf("%+v", vs)
	}
}

func TestOldVersionsLeave(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.Local)
	r := DefaultHistoryRules()
	v := func(day, hour, min int) Version { // that many days ago
		at := time.Date(2026, 12, 23-day, hour, min, 0, 0, time.Local)
		return Version{Replaced: at, Taken: at}
	}
	vs := []Version{v(0, 9, 5), v(0, 9, 0), v(6, 9, 5), v(6, 9, 0), v(10, 14, 30), v(10, 14, 5), v(10, 13, 5), v(50, 18, 0), v(50, 9, 0), v(51, 9, 0)}
	want := []bool{false, false, false, false, false, true, false, false, true, false}
	if got := r.thin(vs, now); !slices.Equal(got, want) {
		t.Errorf("%v, want %v", got, want)
	}
	r.AllDays = -1
	if slices.Contains(r.thin(vs, now), true) {
		t.Error("keep all does not keep all")
	}
	// The clock of a Mac was a year behind: the version came today.
	r = DefaultHistoryRules()
	a, b := v(365, 9, 0), v(365, 9, 1)
	a.Taken, b.Taken = now, now
	if slices.Contains(r.thin([]Version{b, a}, now), true) {
		t.Error("a wrong clock made a version old")
	}

	w := newVol(t)
	for i := range 6 {
		w.save("/data/film/Cut.prproj", uint32(i+1))
	}
	w.save("/data/film/One.prproj", 1)
	w.save("/data/film/One.prproj", 2)
	film := w.dir("/data/film")
	rep := w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	if rep.Thinned != 0 || rep.Usage.Versions != 6 || rep.Usage.Files != 2 || rep.Usage.Bytes != 1+2+3+4+5+1 {
		t.Fatalf("%+v %+v", rep, rep.Usage)
	}
	w.v.Now = func() time.Time { return time.Now().Add(20 * 24 * time.Hour) }
	rep = w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	if left := len(w.versions(film, "Cut.prproj")); left > 2 || left < 1 || rep.Thinned != 5-left || len(w.versions(film, "One.prproj")) != 1 {
		t.Fatalf("%d left, %+v", left, rep) // 2 when the hour changed in between
	}
	// They are in the trash, and the next passes leave them there.
	if n := w.count(); n != int64(rep.Thinned) {
		t.Errorf("%d in the trash", n)
	}
	if r := w.pass(HistoryRequest{Rules: w.rules(), TakeWaiting: true}); r.Moved != 0 {
		t.Errorf("the mover took %d back", r.Moved)
	}
}

func TestHistorySpaceLimit(t *testing.T) {
	w := newVol(t)
	for i := range 5 {
		w.save("/data/film/A.prproj", 100)
		w.keep()
		if i < 3 {
			w.save("/data/film/B.prproj", 100)
			w.keep()
		}
	}
	film := w.dir("/data/film") // 4 versions of A, 2 of B
	oldest := w.versions(film, "A.prproj")[3].Ino
	rules := w.rules()
	rules.SpaceLimit = 500
	r := w.pass(HistoryRequest{Rules: rules, Thin: true})
	if r.OverSpace != 1 || r.Usage.Bytes != 500 || r.StillOver || slices.ContainsFunc(w.versions(film, "A.prproj"), func(v Version) bool { return v.Ino == oldest }) {
		t.Fatalf("%+v %+v", r, r.Usage)
	}
	rules.SpaceLimit = 1
	r = w.pass(HistoryRequest{Rules: rules, Thin: true})
	if !r.StillOver || len(w.versions(film, "A.prproj")) != 1 || len(w.versions(film, "B.prproj")) != 1 {
		t.Errorf("the last version of each file must stay: %+v", r)
	}
}

func TestEmptyHistoryFoldersGo(t *testing.T) {
	w := newVol(t)
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	w.keep()
	dir := fmt.Sprintf("%s/%d", historypath.Dir, w.dir("/data/film"))
	w.rm(dir + "/Cut.prproj/" + string(w.versions(w.dir("/data/film"), "Cut.prproj")[0].ID.Leaf))
	n := w.count()
	w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	if _, _, ok := w.at(dir); ok || w.count() != n {
		t.Errorf("the empty folder is there: %v, in the trash: %d, before %d", ok, w.count(), n)
	}
	w.save("/data/film/Cut.prproj", 3)
	if r := w.keep(); r.Moved != 1 {
		t.Errorf("%+v", r)
	}
}

func TestSidecarsGoWithTheirVersion(t *testing.T) {
	at := func(s int) time.Time { return time.Unix(1760000000+int64(s), 0) }
	sides := []sidecar{{written: at(0), until: at(100)}, {written: at(100), until: at(1000)}, {written: at(1000)}}
	for _, c := range []struct{ replaced, want int }{{101, 0}, {99, 0}, {500, 1}, {998, 1}, {5000, 2}} {
		if got := sidecarOf(at(c.replaced), sides); got != c.want {
			t.Errorf("replaced at %d: %d, want %d", c.replaced, got, c.want)
		}
	}
	if sidecarOf(at(500), sides[2:]) != -1 || sidecarOf(at(500), sides[:1]) != -1 {
		t.Error("a \"._\" file of another time")
	}

	w := newVol(t)
	film := w.dir("/data/film")
	tags := []string{}
	for i := range 3 {
		s := w.save("/data/film/._Cut.prproj", uint32(50+i))
		w.dress(s, i)
		w.ok(w.m.SetAttr(w.ctx, s, meta.SetAttrMtimeNow, 0, &meta.Attr{}), "now")
		tags = append(tags, w.content(s))
		w.save("/data/film/Cut.prproj", uint32(i+1))
		w.keep()
	}
	// The third "._" file replaced the second one together with the file.
	vs := w.versions(film, "Cut.prproj")
	if len(vs) != 2 {
		t.Fatalf("%d versions", len(vs))
	}
	for i, x := range vs {
		r, err := w.v.RestoreVersion(bg, x.ID)
		if err != nil {
			t.Fatal(err)
		}
		dir, base := path.Split(r.Path)
		ino, _, ok := w.at(dir + "._" + base)
		if !ok || w.content(ino) != tags[1-i] {
			t.Errorf("version %d came back without its \"._\" file", i)
		}
	}
	// A "._" file that no version needs leaves after a day.
	dir := fmt.Sprintf("%s/%d/Cut.prproj/", historypath.Dir, film)
	w.rm(dir + string(vs[1].ID.Leaf))
	count := func() (n int) {
		for p := range w.state(strings.TrimSuffix(dir, "/")) {
			if strings.HasPrefix(path.Base(p), "._") {
				n++
			}
		}
		return n
	}
	n := count()
	w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	if count() != n {
		t.Error("a new \"._\" file left at once")
	}
	w.v.Now = func() time.Time { return time.Now().Add(25 * time.Hour) }
	w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	if count() != n-1 {
		t.Errorf("%d \"._\" files, before %d", count(), n)
	}
}

func TestRestoreVersionNeverReplaces(t *testing.T) {
	w := newVol(t)
	w.dress(w.save("/data/film/Cut.prproj", 1), 0)
	w.save("/data/film/Cut.prproj", 2)
	film := w.dir("/data/film")
	fromTrash := w.versions(film, "Cut.prproj")[0] // before the mover ran
	if fromTrash.ID.Hour == "" {
		t.Fatal("not in the trash")
	}
	id, err := ParseVersionID(fromTrash.ID.String())
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range []VersionID{id, id, id} {
		if i == 1 {
			w.keep() // the mover takes it, and the id of the old list still works
		}
		r, err := w.v.RestoreVersion(bg, id)
		if err != nil {
			t.Fatal(err)
		}
		if want := "/data/film/" + versionName("Cut.prproj", fromTrash.Saved, i+1); r.Path != want {
			t.Errorf("%s, want %s", r.Path, want)
		}
	}
	id.Leaf = []byte(versionLeaf(time.Now(), 99, 1))
	id.Hour = ""
	var e *Error
	if _, err := w.v.RestoreVersion(bg, id); !errors.As(err, &e) || e.Code != CodeGone {
		t.Errorf("a version that is not there: %v", err)
	}
	w.v.Allowed = func(string) bool { return false }
	if _, err := w.v.RestoreVersion(bg, w.versions(film, "Cut.prproj")[0].ID); !errors.As(err, &e) || e.Code != CodeProject {
		t.Errorf("a project that is not checked out: %v", err)
	}
	if got := versionName(strings.Repeat("é", 120)+".prproj", time.Now(), 12); len(got) > 255 || !strings.HasSuffix(got, " 12).prproj") {
		t.Errorf("%d bytes: %s", len(got), got)
	}
	for _, bad := range []string{"", "e30", VersionID{Folder: 1, Name: []byte("a/b"), Leaf: []byte(versionLeaf(time.Now(), 1, 1))}.String(),
		VersionID{Folder: 1, Name: []byte("a"), Leaf: []byte("Cut.prproj")}.String(), VersionID{Folder: 1, Name: []byte("a"), Leaf: []byte("x"), Hour: "../.."}.String()} {
		if _, err := ParseVersionID(bad); err == nil {
			t.Errorf("%q is accepted", bad)
		}
	}
}

func TestHistoryInOddMoments(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	home := fmt.Sprintf("%s/%d/", historypath.Dir, film)
	// The name of the version is taken.
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	v := w.versions(film, "Cut.prproj")[0]
	taken := home + "Cut.prproj/" + versionLeaf(v.Replaced, v.Ino, 1)
	other := w.file(taken, 9)
	if r := w.keep(); r.Moved != 1 {
		t.Errorf("%+v", r)
	}
	if ino, _, _ := w.at(taken); ino != other || len(w.versions(film, "Cut.prproj")) != 2 {
		t.Error("the version took the place of a file that was there")
	}
	// The folder of a file's history leaves while the mover works.
	w.save("/data/film/Two.prproj", 1)
	w.save("/data/film/Two.prproj", 2)
	w.save("/data/film/Two.prproj", 3)
	gone := false
	w.v.step = func() {
		if vs := w.state(home + "Two.prproj"); !gone && len(vs) == 2 { // the folder and one version
			gone = true
			w.rmtree(home + "Two.prproj")
		}
	}
	r := w.keep()
	w.v.step = nil
	if !gone || r.Moved != 2 || len(w.versions(film, "Two.prproj")) != 1 {
		t.Errorf("removed: %v, %+v", gone, r)
	}
	// Only the "._" file was replaced: it stays in the trash.
	w.file("/data/film/Tag.prproj", 1)
	w.save("/data/film/._Tag.prproj", 5)
	w.save("/data/film/._Tag.prproj", 6)
	w.keep()
	if _, _, ok := w.at(home + "Tag.prproj"); ok {
		t.Error("a history without a version")
	}
	// The mover takes a version between the two looks of a list.
	w.save("/data/film/Cut.prproj", 3)
	v = w.versions(film, "Cut.prproj")[0]
	leaf := w.dir(home + "Cut.prproj")
	val := w.v.rdb.HGet(bg, dirKey(v.hour(w)), string(v.ID.Leaf)).Val()
	w.v.rdb.HSet(bg, dirKey(uint64(leaf)), versionLeaf(v.Replaced, v.Ino, 1), val)
	if vs := w.versions(film, "Cut.prproj"); len(vs) != 3 {
		t.Errorf("%d versions, want 3", len(vs))
	}
}

// hour is the number of the trash folder that a version waits in.
func (x Version) hour(w *vol) uint64 {
	w.t.Helper()
	hs, err := w.v.hours(bg)
	for _, h := range hs {
		if h.name == x.ID.Hour {
			return h.ino
		}
	}
	w.t.Fatal("no such hour", err)
	return 0
}

// inos counts the names of every file, live, in the history and in the trash.
func (w *vol) filesOnce(want map[uint64]bool) {
	w.t.Helper()
	got := w.places()
	for ino := range want {
		if got[ino] != 1 {
			w.t.Errorf("file %d has %d names", ino, got[ino])
		}
	}
}

func TestHistoryStoppedAnywhere(t *testing.T) {
	for n := 1; ; n++ {
		w := newVol(t)
		files := map[uint64]bool{}
		for i := range 3 {
			for _, name := range []string{"A.prproj", "B.psd", "._A.prproj"} {
				files[uint64(w.save("/data/film/"+name, uint32(i+1)))] = true
			}
		}
		live := w.state("/data")
		ctx, cancel := context.WithCancel(bg)
		steps := 0
		w.v.step = func() {
			if steps++; steps == n {
				cancel()
			}
		}
		rules := w.rules()
		_, err := w.v.History(ctx, &HistoryRequest{Rules: rules, Thin: true})
		w.v.step = nil
		w.filesOnce(files)
		same(t, live, w.state("/data"))
		if err == nil && steps < n {
			if n < 10 {
				t.Fatalf("only %d steps", steps)
			}
			return
		}
		w.pass(HistoryRequest{Rules: rules, Thin: true})
		w.filesOnce(files)
		film := w.dir("/data/film")
		if a, b := len(w.versions(film, "A.prproj")), len(w.versions(film, "B.psd")); a != 2 || b != 2 {
			t.Fatalf("stopped at step %d: %d and %d versions after the next pass", n, a, b)
		}
		if t.Failed() {
			t.Fatalf("stopped at step %d", n)
		}
	}
}

func TestTwoHistoryMoversAtOnce(t *testing.T) {
	w := newVol(t)
	files := map[uint64]bool{}
	for i := range 120 {
		files[uint64(w.save(fmt.Sprintf("/data/film/%d.prproj", i%4), uint32(i+1)))] = true
	}
	rules := w.rules()
	if _, err := w.v.makeRoot(bg); err != nil {
		t.Fatal(err)
	}
	// Both have read the whole trash before one of them changes anything.
	var both sync.WaitGroup
	both.Add(2)
	var movers [2]*Mover
	for i := range movers {
		m, err := OpenMover(w.url)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		m.step = sync.OnceFunc(func() { both.Done(); both.Wait() })
		movers[i] = m
	}
	var wg sync.WaitGroup
	var moved [2]int
	for i, m := range movers {
		wg.Go(func() {
			r, err := m.History(bg, &HistoryRequest{Rules: rules, Thin: true})
			if err != nil || r.Failed > 0 {
				t.Errorf("%v %+v", err, r)
			}
			moved[i] = r.Moved
		})
	}
	wg.Wait()
	w.filesOnce(files)
	if moved[0]+moved[1] != 116 {
		t.Errorf("moved %v of 116", moved)
	}
}

// JuiceFS's own clone lets two of them take one name at the same moment.
func TestRestoresAtTheSameMoment(t *testing.T) {
	w := newVol(t)
	const n = 24
	want := map[string]bool{}
	for i := range n + 1 {
		ino := w.save("/data/film/Cut.prproj", uint32(i+1))
		w.ok(w.m.SetAttr(w.ctx, ino, meta.SetAttrMtime, 0, &meta.Attr{Mtime: 1760000000}), "mtime")
		if i < n {
			want[w.content(ino)] = true
		}
	}
	w.keep()
	vs := w.versions(w.dir("/data/film"), "Cut.prproj")
	paths := make([]string, n)
	var wg sync.WaitGroup
	for k := range 4 {
		m, err := OpenMover(w.url)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		wg.Go(func() {
			for i := k; i < n; i += 4 {
				r, err := m.RestoreVersion(bg, vs[i].ID)
				if err != nil {
					t.Error(err)
					return
				}
				paths[i] = r.Path
			}
		})
	}
	wg.Wait()
	for _, p := range paths {
		ino, _, ok := w.at(p)
		if !ok {
			t.Fatalf("%s is not there", p)
		}
		c := w.content(ino)
		if !want[c] {
			t.Errorf("%s has the content of another copy, or of none", p)
		}
		delete(want, c)
	}
	// A restore that was killed leaves its copy; a later pass removes it.
	root, _, _ := w.at(historypath.Dir)
	left := func() (n int) {
		for p := range w.state(historypath.Dir) {
			if strings.Contains(p, restoringPrefix) {
				n++
			}
		}
		return n
	}
	if left() != 0 {
		t.Errorf("%d copies without a name", left())
	}
	now := time.Now()
	for _, age := range []time.Duration{time.Minute, 2 * time.Hour} {
		w.v.clone(bg, vs[0].Ino, uint64(root), fmt.Sprintf("%s7-%d", restoringPrefix, now.Add(-age).UnixNano()))
	}
	trash := w.count()
	w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	if left() != 1 || w.count() != trash {
		t.Errorf("%d copies without a name, %d entries in the trash", left(), w.count())
	}
}

func TestHistoryTakesTheOldestFirst(t *testing.T) {
	defer func(n int) { historyBatch = n }(historyBatch)
	historyBatch = 3
	w := newVol(t)
	var inos []uint64
	for i := range 6 {
		inos = append(inos, uint64(w.save("/data/film/Cut.prproj", uint32(i+1))))
	}
	// The entries are all of one hour. Put the last two in an older one.
	hs, err := w.v.hours(bg)
	if err != nil || len(hs) != 1 {
		t.Skip("the hour changed")
	}
	old := time.Now().UTC().Add(-48 * time.Hour).Format(hourLayout)
	val := w.v.rdb.HGet(bg, dirKey(trashIno), hs[0].name).Val()
	ino := uint64(trashIno) + 1000
	w.v.rdb.HSet(bg, dirKey(trashIno), old, string(val[:1])+string(be64(ino)))
	w.v.rdb.Set(bg, attrKey(ino), w.v.rdb.Get(bg, attrKey(hs[0].ino)).Val(), 0)
	for _, i := range inos[3:5] {
		leaf := fmt.Sprintf("%d-%d-Cut.prproj", w.dir("/data/film"), i)
		w.v.rdb.HSet(bg, dirKey(ino), leaf, w.v.rdb.HGet(bg, dirKey(hs[0].ino), leaf).Val())
		w.v.rdb.HDel(bg, dirKey(hs[0].ino), leaf)
	}
	r := w.keep()
	if r.Moved != 3 || !r.More {
		t.Fatalf("%+v", r)
	}
	kept := map[uint64]bool{}
	for _, v := range w.versions(w.dir("/data/film"), "Cut.prproj") {
		kept[v.Ino] = v.ID.Hour == ""
	}
	if !kept[inos[3]] || !kept[inos[4]] {
		t.Error("the oldest are still in the trash")
	}
	if r := w.keep(); r.Moved != 2 || r.More {
		t.Errorf("%+v", r)
	}
}

func be64(n uint64) []byte {
	return []byte{byte(n >> 56), byte(n >> 48), byte(n >> 40), byte(n >> 32), byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}
}

func TestTheHistoryFolder(t *testing.T) {
	w := newVol(t)
	w.ok(w.m.SetAttr(w.ctx, meta.RootInode, meta.SetAttrMode|meta.SetAttrUID, 0, &meta.Attr{Mode: 0o777, Uid: 501}), "mode")
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	// Nothing is made as long as nothing is switched on.
	if r := w.pass(HistoryRequest{Rules: DefaultHistoryRules(), Thin: true}); r.Root != 0 {
		t.Errorf("%+v", r)
	}
	if _, _, ok := w.at("/.juicemount"); ok {
		t.Error("a folder was made")
	}
	root := w.keep().Root
	_, up, _ := w.at("/.juicemount")
	ino, a, _ := w.at(historypath.Dir)
	if uint64(ino) != root || a.Mode != 0o700 || a.Uid != 0 || up.Mode != 0o777 || up.Uid != 501 {
		t.Errorf("history %d %o of %d, above it %o of %d", ino, a.Mode, a.Uid, up.Mode, up.Uid)
	}
	// Somebody moves it away, and then deletes it.
	refused := func(what string, words string) {
		t.Helper()
		_, err := w.v.History(bg, &HistoryRequest{Rules: w.rules(), Root: root})
		var e *Error
		if !errors.As(err, &e) || e.Code != CodeMovedAway || !strings.Contains(e.Msg, words) {
			t.Errorf("%s: %v", what, err)
		}
		if _, _, ok := w.at(historypath.Dir); ok {
			t.Errorf("%s: a new one was made", what)
		}
	}
	w.mv(historypath.Dir, "/data/mine")
	refused("moved", "/data/mine")
	w.mv("/data/mine", historypath.Dir)
	if r := w.pass(HistoryRequest{Rules: w.rules(), Root: root}); r.Root != root {
		t.Error("back at its place, it is not taken")
	}
	w.rmtree(historypath.Dir)
	refused("deleted", "Restore it in the Trash tab")
	// It is gone for good: a new one starts.
	w.v.rdb.Del(bg, attrKey(root))
	if r := w.pass(HistoryRequest{Rules: w.rules(), Root: root}); r.Root == root || r.Root == 0 {
		t.Errorf("%+v", r)
	}
}

func TestHistoryNeedsTheTrash(t *testing.T) {
	w := newVol(t)
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	w.rm("/data/film/Cut.prproj")
	f := w.m.GetFormat()
	f.TrashDays = 0
	w.ok(w.setFormat(&f), "format")
	m, err := OpenMover(w.url)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	var e *Error
	if r, err := m.History(bg, &HistoryRequest{Rules: w.rules(), Thin: true}); !errors.As(err, &e) || e.Code != CodeTrashOff || r.Moved != 2 || r.Usage != nil {
		t.Errorf("%+v, %v", r, err)
	}
}

func (w *vol) setFormat(f *meta.Format) syscall.Errno {
	if err := w.m.Init(f, false); err != nil {
		w.t.Fatal(err)
	}
	return 0
}

func TestFolderList(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	w.dir("/data/film/sub")
	w.dir("/data/film/.hidden")
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	in := w.save("/data/film/Inplace.prproj", 1)
	in = w.save("/data/film/Inplace.prproj", 1)
	w.ok(w.m.SetAttr(w.ctx, in, meta.SetAttrMtime, 0, &meta.Attr{Mtime: time.Now().Add(time.Hour).Unix()}), "mtime")
	w.file("/data/film/New.prproj", 1)
	w.file("/data/film/clip.mov", 1)
	w.file("/data/film/clip2.mov", 1)
	w.file("/data/film/._New.prproj", 1)
	w.file("/data/film/"+strings.Repeat("n", 230)+".psd", 1)
	w.file("/data/film/big.psd", 100)
	for _, moved := range []bool{false, true} { // in the trash, and in the history
		if moved {
			w.keep()
		}
		r := w.rules()
		r.MaxSize = 99
		l, err := w.v.HistoryFolder(bg, uint64(film), &r)
		if err != nil {
			t.Fatal(err)
		}
		got := []string{}
		for _, f := range l.Files {
			got = append(got, fmt.Sprintf("%.7s %v %d %q %v", f.Name, f.Live, f.Versions, f.Skip, f.InPlace))
		}
		want := []string{`big.psd true 0 "size" false`, `Cut.prp true 1 "" false`, `Inplace true 1 "" true`, `New.prp true 0 "" false`, `nnnnnnn true 0 "name" false`}
		if !slices.Equal(got, want) || l.Path != "/data/film" || l.Skip != "" || l.State != FolderLive || !maps.Equal(l.Kinds, map[string]int{"mov": 2}) {
			t.Errorf("moved %v: %q %+v", moved, got, l)
		}
		if len(l.Folders) != 1 || l.Folders[0].Name != "sub" {
			t.Errorf("%+v", l.Folders)
		}
	}
	if l := w.listing(w.dir("/other/x")); l.Skip != SkipOff {
		t.Errorf("%+v", l)
	}
	if l := w.listing(w.dir("/data/film/Auto-Save")); l.Skip != SkipFolder {
		t.Errorf("%+v", l)
	}
	top, err := w.v.HistoryTop(bg)
	if err != nil || len(top) != 2 || top[0].Name != "data" || top[1].Name != "other" {
		t.Errorf("%+v, %v", top, err)
	}
}
