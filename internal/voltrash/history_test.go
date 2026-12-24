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
	"github.com/redis/go-redis/v9"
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
	f, err := w.v.HistoryVersions(bg, uint64(folder), name, &r)
	if err != nil {
		w.t.Fatal(err)
	}
	return f.Versions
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

func (w *vol) back(id VersionID, zone *time.Location) (*Restored, error) {
	w.t.Helper()
	r := w.rules()
	return w.v.RestoreVersion(bg, id, zone, &r)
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
		r, err := w.back(x.ID, time.Local)
		if err != nil {
			t.Fatal(err)
		}
		if name := versionName("Cut.prproj", x.Saved.Local(), 1); r.Path != "/data/film/"+name {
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
		"proj.blend1": "blend", "proj.BLEND32": "blend", "proj.blend33": "blend33", "proj.blend0": "blend0", "a.psd.bak~": "psd", "note.txt.sb-1a2b3c4d-xY9zQ1": "txt", "drawing.bak": "bak",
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
	for name, want := range map[string]bool{"Adobe Premiere Pro Auto-Save": true, "Auto Saves": true, "autosave": true, "Avid Attic": true, "note.txt.sb-1a2b3c4d-xY9zQ1": true,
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
	r, err := w.back(w.versions(film, "Cut.prproj")[0].ID, time.Local)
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
	// It goes to the trash, where it stands for the version: a restore brings
	// both back to the history.
	if _, _, ok := w.at(dir + "/Cut.prproj"); ok || w.count() != n+1 {
		t.Errorf("the empty folder is there: %v, in the trash: %d, before %d", ok, w.count(), n)
	}
	if gone, err := w.v.HistoryGone(bg); err != nil || len(gone) != 0 {
		t.Errorf("%v %v", gone, err)
	}
	w.restore("Cut.prproj")
	if len(w.versions(w.dir("/data/film"), "Cut.prproj")) != 1 {
		t.Error("the restore did not bring the version back")
	}
	w.rmtree(dir + "/Cut.prproj")
	// The folder above it leaves when nothing in the trash can need it.
	w.v.Now = func() time.Time { return time.Now().Add(7 * 24 * time.Hour) }
	w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	if _, _, ok := w.at(dir); !ok {
		t.Error("the folder left too early")
	}
	w.v.Now = func() time.Time { return time.Now().Add(9 * 24 * time.Hour) }
	n = w.count()
	w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	if _, _, ok := w.at(dir); ok || w.count() != n {
		t.Error("the empty folder is still there, or in the trash")
	}
	w.v.Now = time.Now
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
		r, err := w.back(x.ID, time.Local)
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
		r, err := w.back(id, time.Local)
		if err != nil {
			t.Fatal(err)
		}
		if want := "/data/film/" + versionName("Cut.prproj", fromTrash.Saved.Local(), i+1); r.Path != want {
			t.Errorf("%s, want %s", r.Path, want)
		}
	}
	id.Leaf = []byte(versionLeaf(time.Now(), 99, 1))
	id.Hour = ""
	var e *Error
	if _, err := w.back(id, time.Local); !errors.As(err, &e) || e.Code != CodeGone {
		t.Errorf("a version that is not there: %v", err)
	}
	w.v.Allowed = func(string) bool { return false }
	if _, err := w.back(w.versions(film, "Cut.prproj")[0].ID, time.Local); !errors.As(err, &e) || e.Code != CodeProject {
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
	vs, rules := w.versions(w.dir("/data/film"), "Cut.prproj"), w.rules()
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
				r, err := m.RestoreVersion(bg, vs[i].ID, time.Local, &rules)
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
	w.dir("/data/film/a.txt.sb-1a2b3c4d-xY9zQ1")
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

// blender saves the way Blender does (measured on a Mac): the new file under
// another name, the old one to .blend1, the new one to its place.
func (w *vol) blender(p string, n uint32) meta.Ino {
	w.t.Helper()
	ino := w.file(p+"@", n)
	if _, _, ok := w.at(p); ok {
		w.mv(p, p+"1")
	}
	w.mv(p+"@", p)
	return ino
}

func (w *vol) history(folder meta.Ino, name string) *FileHistory {
	w.t.Helper()
	r := w.rules()
	f, err := w.v.HistoryVersions(bg, uint64(folder), name, &r)
	if err != nil {
		w.t.Fatal(err)
	}
	return f
}

func (w *vol) rows(folder meta.Ino) string {
	w.t.Helper()
	var out []string
	for _, f := range w.listing(folder).Files {
		s := fmt.Sprintf("%s %v %d", f.Name, f.Live, f.Versions)
		for _, b := range f.Beside {
			s += " +" + b.Name
		}
		out = append(out, s)
	}
	return strings.Join(out, ", ")
}

func TestFormerSavesBelongToTheirFile(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	const n = 20
	want := map[string]bool{}
	for i := range n {
		ino := w.blender("/data/film/proj.blend", uint32(100+i))
		w.dress(ino, i)
		if i < n-2 {
			want[w.content(ino)] = true
		}
	}
	before := w.state("/data")
	for _, moved := range []bool{false, true} { // in the trash, and in the history
		if moved {
			if r := w.keep(); r.Moved != n-2 || len(r.Skipped) != 0 {
				t.Fatalf("%+v", r)
			}
		}
		if got := w.rows(film); got != "proj.blend true 18 +proj.blend1" {
			t.Errorf("moved %v: %s", moved, got)
		}
		for _, name := range []string{"proj.blend", "proj.blend1"} {
			f := w.history(film, name)
			if f.Name != "proj.blend" || !f.Live || len(f.Versions) != n-2 || len(f.Beside) != 1 || f.Beside[0].Name != "proj.blend1" || f.Beside[0].Size != 100+n-2 {
				t.Fatalf("moved %v: %+v", moved, f)
			}
		}
	}
	same(t, before, w.state("/data"))
	last := time.Now()
	for _, x := range w.versions(film, "proj.blend") {
		if !x.Saved.Before(last) {
			t.Error("the list is not in the order of time")
		}
		last = x.Saved
		r, err := w.back(x.ID, time.UTC)
		if err != nil {
			t.Fatal(err)
		}
		if want := "/data/film/" + versionName("proj.blend", x.Saved.UTC(), 1); r.Path != want || path.Ext(r.Path) != ".blend" {
			t.Errorf("%s, want %s", r.Path, want)
		}
		ino, _, _ := w.at(r.Path)
		if c := w.content(ino); !want[c] {
			t.Errorf("%s has another content", r.Path)
		} else {
			delete(want, c)
		}
	}
	// Both are deleted at the same moment: the file is newer than its former
	// save, and in the end it is the one that stays of that hour.
	w.rm("/data/film/proj.blend")
	w.rm("/data/film/proj.blend1")
	w.pass(HistoryRequest{Rules: w.rules(), TakeWaiting: true})
	f := w.history(film, "proj.blend")
	if f.Live || len(f.Beside) != 0 || len(f.Versions) != n || string(f.Versions[0].ID.Name) != "proj.blend" || string(f.Versions[1].ID.Name) != "proj.blend1" {
		t.Fatalf("%+v", f)
	}
	hours := map[string]bool{} // two when the hour changed meanwhile
	for _, x := range f.Versions {
		hours[x.Replaced.Local().Format("15")] = true
	}
	w.v.Now = func() time.Time { return time.Now().Add(20 * 24 * time.Hour) }
	w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	if vs := w.versions(film, "proj.blend"); len(vs) != len(hours) || string(vs[0].ID.Name) != "proj.blend" {
		t.Errorf("%+v", vs)
	}
}

func TestWhoseFormerSave(t *testing.T) {
	has := func(names ...string) func(string) bool {
		return func(n string) bool { return slices.Contains(names, n) }
	}
	for _, c := range []struct {
		name, want string
		has        func(string) bool
	}{
		{"x.blend1", "x.blend", has()}, {"x.blend32", "x.blend", has()}, {"x.blend33", "x.blend33", has("x.blend", "x.blend3")},
		{"x.prproj.bak", "x.prproj", has("x.prproj")}, {"x.prproj.bak", "x.prproj.bak", has()}, {"X.BAK", "X", has("X")},
		{"x.txt~", "x.txt", has("x.txt")}, {"x.txt~", "x.txt~", has()}, {"x.psd.bak~", "x.psd", has("x.psd")}, {"x.psd.bak~", "x.psd.bak", has("x.psd.bak")},
		{"note.txt.sb-1a2b3c4d-xY9zQ1", "note.txt", has()}, {"note.txt.sb-1a2b", "note.txt.sb-1a2b", has("note.txt")}, {".sb-1a2b3c4d-xY9zQ1", ".sb-1a2b3c4d-xY9zQ1", has("")},
		{"~", "~", has("")}, {".bak", ".bak", has("")}, {"x.psd", "x.psd", has("x")},
	} {
		if got := fileOf(c.name, c.has); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}

	w := newVol(t)
	film := w.dir("/data/film")
	twice := func(p string) { w.save(p, 1); w.save(p, 2) }
	twice("/data/film/real.prproj.bak") // a file that a person named so
	twice("/data/film/Cut.prproj.bak")
	w.file("/data/film/Cut.prproj", 3)
	twice("/data/film/notes.txt")
	w.file("/data/film/notes.txt~", 3)
	w.file("/data/film/alone.blend1", 3)
	for range 2 {
		if got := w.rows(film); got != "alone.blend1 true 0, Cut.prproj true 1 +Cut.prproj.bak, notes.txt true 1 +notes.txt~, real.prproj.bak true 1" {
			t.Error(got)
		}
		w.keep()
	}
	f := w.history(film, "real.prproj.bak")
	if f.Name != "real.prproj.bak" || !f.Live || len(f.Versions) != 1 {
		t.Fatalf("%+v", f)
	}
	r, err := w.back(f.Versions[0].ID, time.Local)
	if err != nil || path.Ext(r.Path) != ".bak" {
		t.Errorf("%+v %v", r, err)
	}
	// A former save that is its file's only version keeps the last version of
	// the file, not one of its own.
	rules := w.rules()
	rules.SpaceLimit = 1
	w.pass(HistoryRequest{Rules: rules, Thin: true})
	if got := w.rows(film); !strings.Contains(got, "Cut.prproj true 1 +Cut.prproj.bak") {
		t.Error(got)
	}
}

func TestVersionsOfAGoneFileLeave(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	names := []string{"Deleted.prproj", "Renamed.prproj", "Back.prproj", "There.prproj", "Again.prproj", "gone.blend"}
	for _, name := range names[:5] {
		w.save("/data/film/"+name, 10)
		w.save("/data/film/"+name, 11)
	}
	w.file("/data/film/._Deleted.prproj", 4)
	for range 4 {
		w.blender("/data/film/gone.blend", 10)
	}
	other := w.dir("/data/old")
	w.save("/data/old/a.psd", 1)
	w.save("/data/old/a.psd", 1)
	w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	left := func() string {
		var out []string
		for _, name := range names {
			out = append(out, fmt.Sprint(len(w.versions(film, name))))
		}
		return strings.Join(append(out, fmt.Sprint(len(w.versions(other, "a.psd")))), " ")
	}
	if got := left(); got != "1 1 1 1 1 2 1" {
		t.Fatal(got)
	}
	start, days := time.Now(), 0
	thin := func(day int, more ...func(*HistoryRules)) *HistoryReport {
		t.Helper()
		days = day
		w.v.Now = func() time.Time { return time.Now().Add(time.Duration(days) * 24 * time.Hour) }
		rules := w.rules()
		rules.AllDays = -1 // else the versions of one hour leave by age
		for _, f := range more {
			f(&rules)
		}
		return w.pass(HistoryRequest{Rules: rules, Thin: true, TakeWaiting: true})
	}
	w.rm("/data/film/Deleted.prproj")
	w.rm("/data/film/._Deleted.prproj")
	w.mv("/data/film/Renamed.prproj", "/data/film/New name.prproj")
	w.mv("/data/film/Back.prproj", "/data/film/Back2.prproj")
	w.mv("/data/film/Again.prproj", "/data/film/Again2.prproj")
	w.rm("/data/film/gone.blend")
	w.rmtree("/data/old")
	if r := thin(0); r.Gone != 0 {
		t.Errorf("%+v", r)
	}
	if f := w.history(film, "Renamed.prproj"); f.Live || f.GoneSince.Sub(start).Abs() > time.Minute {
		t.Errorf("%+v", f)
	}
	if f := w.history(film, "There.prproj"); !f.GoneSince.IsZero() {
		t.Errorf("%+v", f)
	}
	// Two come back after 50 days. One of them goes again after 80.
	w.mv("/data/film/Back2.prproj", "/data/film/Back.prproj")
	w.mv("/data/film/Again2.prproj", "/data/film/Again.prproj")
	thin(50)
	w.mv("/data/film/Again.prproj", "/data/film/Again2.prproj")
	thin(80)
	w.v.rdb.HSet(bg, "x"+fmt.Sprint(w.dir(fmt.Sprintf("%s/%d/There.prproj", historypath.Dir, film))), goneAttr, "1") // left from a pass that was cut off
	if r := thin(89); r.Gone != 0 || left() != "2 1 1 1 1 3 2" {
		t.Errorf("after 89 days: %s, %+v", left(), r)
	}
	if r := thin(91, func(r *HistoryRules) { r.GoneDays = -1 }); r.Gone != 0 {
		t.Errorf("for ever: %+v", r)
	}
	// The former save of gone.blend is still there, so it is not gone.
	live, trash := w.state("/data"), w.count()
	if r := thin(91); r.Gone != 5 || left() != "0 0 1 1 1 3 0" {
		t.Errorf("after 91 days: %s, %+v", left(), r)
	}
	same(t, live, w.state("/data"))
	if n := w.count() - trash; n < 5 {
		t.Errorf("%d went to the trash", n)
	}
	if r := thin(92); r.Moved != 0 || r.Gone != 0 {
		t.Errorf("the mover took them back: %+v", r)
	}
	w.rm("/data/film/gone.blend1")
	thin(100)
	if r := thin(171); r.Gone != 1 || left() != "0 0 1 1 0 4 0" {
		t.Errorf("after 171 days: %s, %+v", left(), r)
	}
	if r := thin(191); r.Gone != 4 || r.Usage.Files != 2 {
		t.Errorf("after 191 days: %s, %+v %+v", left(), r, r.Usage)
	}
}

// taken sets when a version came into the history.
func (w *vol) taken(x Version, at time.Time) {
	w.t.Helper()
	as, err := w.v.attrs(bg, []uint64{x.Ino})
	if err != nil {
		w.t.Fatal(err)
	}
	as[0].Ctime, as[0].Ctimensec = at.Unix(), 0
	w.v.rdb.Set(bg, attrKey(x.Ino), as[0].Marshal(), 0)
}

// The Manager was away while a file came back and went again: the time that it
// noted before is not the one that counts.
func TestAFileThatCameBackInBetween(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	ago := func(days int) time.Time { return time.Now().Add(-time.Duration(days) * 24 * time.Hour) }
	thin := func() *HistoryReport {
		t.Helper()
		rules := w.rules()
		rules.AllDays = -1
		return w.pass(HistoryRequest{Rules: rules, Thin: true, TakeWaiting: true})
	}
	w.file("/data/film/Cut.prproj", 1)
	w.rm("/data/film/Cut.prproj")
	w.v.Now = func() time.Time { return ago(100) }
	thin()
	w.taken(w.versions(film, "Cut.prproj")[0], ago(101))
	w.v.Now = time.Now
	w.file("/data/film/Cut.prproj", 2)
	w.rm("/data/film/Cut.prproj")
	if r := thin(); r.Gone != 0 || len(w.versions(film, "Cut.prproj")) != 2 {
		t.Fatalf("%+v", r)
	}
	if f := w.history(film, "Cut.prproj"); time.Since(f.GoneSince) > time.Hour {
		t.Errorf("gone since %v", f.GoneSince)
	}
	w.taken(w.versions(film, "Cut.prproj")[0], ago(91))
	if r := thin(); r.Gone != 2 {
		t.Errorf("%+v", r)
	}
}

func TestSpaceLimitTakesGoneFilesFirst(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	for i := range 4 {
		w.save("/data/film/There.prproj", 100)
		w.keep()
		if i > 1 {
			w.save("/data/film/Gone.prproj", 100)
			w.keep()
		}
	}
	w.rm("/data/film/Gone.prproj")
	w.pass(HistoryRequest{Rules: w.rules(), TakeWaiting: true}) // 3 of There, and 2 newer ones of Gone
	n := func() string {
		return fmt.Sprint(len(w.versions(film, "There.prproj")), len(w.versions(film, "Gone.prproj")))
	}
	rules := w.rules()
	for _, c := range []struct {
		limit int64
		want  string
		over  bool
		files int64
	}{{400, "3 1", false, 2}, {300, "3 0", false, 1}, {200, "2 0", false, 1}, {1, "1 0", true, 1}} {
		rules.SpaceLimit = c.limit
		r := w.pass(HistoryRequest{Rules: rules, Thin: true})
		if n() != c.want || r.StillOver != c.over || r.Usage.Files != c.files {
			t.Errorf("limit %d: %s, %+v %+v", c.limit, n(), r, r.Usage)
		}
	}
}

func TestRemoveTheVersionsOfAFile(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	for i := range 6 {
		w.blender("/data/film/proj.blend", uint32(100+i))
		w.save("/data/film/other.psd", 7)
	}
	w.save("/data/film/._proj.blend1", 3)
	w.save("/data/film/._proj.blend1", 3)
	w.keep()
	w.blender("/data/film/proj.blend", 200) // one more waits for the next pass
	live, before := w.state("/data"), len(w.versions(film, "other.psd"))
	rules := w.rules()
	var e *Error
	if _, err := w.v.RemoveVersions(bg, uint64(film), "proj.blend", 4, &HistoryRequest{Rules: rules}); !errors.As(err, &e) || e.Code != CodeChanged || len(w.versions(film, "proj.blend")) != 5 {
		t.Fatalf("another number than the user saw: %v", err)
	}
	r, err := w.v.RemoveVersions(bg, uint64(film), "proj.blend", 5, &HistoryRequest{Rules: rules})
	if err != nil || r.Count != 5 || r.Bytes != 100+101+102+103+104 {
		t.Fatalf("%+v %v", r, err)
	}
	same(t, live, w.state("/data"))
	for range 2 {
		if f := w.history(film, "proj.blend"); len(f.Versions) != 0 || !f.Live || len(w.versions(film, "other.psd")) != before {
			t.Errorf("%+v", f)
		}
		if r := w.pass(HistoryRequest{Rules: rules, Thin: true, TakeWaiting: true}); r.Moved != 0 {
			t.Errorf("the mover took %d back", r.Moved)
		}
	}
	// Like any deleted file: the Trash tab brings them back, to the history.
	w.restore("proj.blend1")
	if n := len(w.versions(film, "proj.blend")); n != 5 {
		t.Errorf("%d versions after the restore from the trash", n)
	}
	// A deleted file whose last content waits in the trash.
	w.file("/data/film/Gone.prproj", 5)
	w.rm("/data/film/Gone.prproj")
	if r, err := w.v.RemoveVersions(bg, uint64(film), "Gone.prproj", 1, &HistoryRequest{Rules: rules}); err != nil || r.Count != 1 {
		t.Errorf("%+v %v", r, err)
	}
	if r := w.pass(HistoryRequest{Rules: rules, TakeWaiting: true}); r.Moved != 0 || len(w.versions(film, "Gone.prproj")) != 0 {
		t.Errorf("%+v", r)
	}
	// Nothing is left of a folder that is gone: the page does not list it.
	old := w.dir("/data/old")
	w.file("/data/old/a.psd", 1)
	w.rmtree("/data/old")
	w.pass(HistoryRequest{Rules: rules, TakeWaiting: true})
	if gone, err := w.v.HistoryGone(bg); err != nil || len(gone) != 1 {
		t.Errorf("%v %v", gone, err)
	}
	if _, err := w.v.RemoveVersions(bg, uint64(old), "a.psd", 1, &HistoryRequest{Rules: rules}); err != nil {
		t.Error(err)
	}
	if gone, err := w.v.HistoryGone(bg); err != nil || len(gone) != 0 {
		t.Errorf("%v %v", gone, err)
	}
}

func TestPutTheHistoryFolderBack(t *testing.T) {
	w := newVol(t)
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	root := w.keep().Root
	if err := w.v.HistoryBack(bg, root); err != nil {
		t.Error("at its place:", err)
	}
	w.mv(historypath.Dir, "/data/mine")
	w.save("/data/film/Cut.prproj", 3)
	rules := w.rules()
	var e *Error
	if _, err := w.v.RemoveVersions(bg, uint64(w.dir("/data/film")), "Cut.prproj", 1, &HistoryRequest{Rules: rules, Root: root}); !errors.As(err, &e) || e.Code != CodeMovedAway {
		t.Errorf("remove while the folder is away: %v", err)
	}
	if _, _, ok := w.at(historypath.Dir); ok {
		t.Error("a new folder was made")
	}
	w.dir(historypath.Dir + "/5")
	if err := w.v.HistoryBack(bg, root); !errors.As(err, &e) || e.Code != CodeChanged {
		t.Errorf("something else is there: %v", err)
	}
	w.rmtree(historypath.Dir + "/5") // an empty one is no reason
	if err := w.v.HistoryBack(bg, root); err != nil {
		t.Fatal(err)
	}
	if ino, _, _ := w.at(historypath.Dir); uint64(ino) != root || len(w.versions(w.dir("/data/film"), "Cut.prproj")) != 2 {
		t.Error("it is not back")
	}
	w.rmtree(historypath.Dir)
	if err := w.v.HistoryBack(bg, root); !errors.As(err, &e) || e.Code != CodeGone {
		t.Errorf("deleted: %v", err)
	}
}

// Deleted files that wait must not keep the mover from the others.
func TestWaitingFilesDoNotFillAPass(t *testing.T) {
	defer func(n int) { historyBatch = n }(historyBatch)
	historyBatch = 3
	w := newVol(t)
	for i := range 8 {
		p := fmt.Sprintf("/data/film/%d.prproj", i)
		w.file(p, 1)
		w.rm(p)
	}
	for range 5 {
		w.save("/data/film/Cut.prproj", 1)
	}
	hour := TrashHour(time.Now())
	r := w.keep()
	if r.Moved != 3 || !r.More || r.LeftHour != hour {
		t.Errorf("%+v", r)
	}
	r = w.keep()
	if r.Moved != 1 || r.More || r.LeftHour != "" || r.Waiting != 8 || r.WaitHours[hour] != 8 {
		t.Errorf("%+v", r)
	}
	if len(w.versions(w.dir("/data/film"), "Cut.prproj")) != 4 {
		t.Error("versions are missing")
	}
}

func TestABusyFile(t *testing.T) {
	now := time.Date(2026, 12, 23, 23, 0, 0, 0, time.Local)
	r := DefaultHistoryRules()
	run := func(n int, step time.Duration) (left, lastHour int) {
		var vs []Version
		for i := range n {
			at := now.Add(-time.Duration(i) * step)
			vs = append(vs, Version{Replaced: at, Taken: at})
		}
		for i, d := range r.thin(vs, now) {
			if !d {
				left++
				if now.Sub(vs[i].Taken) <= time.Hour {
					lastHour++
				}
			}
		}
		return left, lastHour
	}
	if left, _ := run(busyDay, 4*time.Minute); left != busyDay {
		t.Errorf("%d of %d saves of one day stay", left, busyDay)
	}
	// Every 5 seconds for 20 hours.
	if left, lastHour := run(14400, 5*time.Second); lastHour != 721 || left < lastHour+19*6 || left > lastHour+19*6+1 {
		t.Errorf("%d stay, %d of the last hour", left, lastHour)
	}
	r.AllDays = -1
	if left, _ := run(1000, time.Minute); left != 1000 {
		t.Error("keep all does not keep all")
	}
}

func TestLostVersions(t *testing.T) {
	w := newVol(t)
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	w.save("/data/film/clip.mov", 2)
	w.save("/data/film/clip.mov", 2)
	w.file("/data/film/Gone.prproj", 1)
	w.file("/data/film/._Gone.prproj", 1)
	w.rm("/data/film/Gone.prproj")
	w.rm("/data/film/._Gone.prproj")
	count := func(waiting bool, ids ...ID) int {
		t.Helper()
		sel, err := w.v.Select(bg, ids)
		if err != nil {
			t.Fatal(err)
		}
		n, err := w.v.LostVersions(bg, w.rules(), 7, waiting, sel.In)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := count(false); n != 2 {
		t.Errorf("all of the trash: %d", n)
	}
	if n := count(true); n != 1 {
		t.Errorf("what a pass leaves: %d", n)
	}
	if n := count(true, w.entry("Cut.prproj").ID, w.entry("clip.mov").ID); n != 0 {
		t.Errorf("chosen: %d", n)
	}
	if n := count(true, w.entry("Gone.prproj").ID); n != 1 {
		t.Errorf("chosen: %d", n)
	}
}

// The Trash tab knows what the history took.
func TestTheTrashTabNamesTheHistory(t *testing.T) {
	w := newVol(t)
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	e := w.entry("Cut.prproj")
	w.save("/data/film/clip.mov", 2)
	w.save("/data/film/own.txt.bak", 1) // a file of its own
	w.save("/data/film/own.txt.bak", 1)
	w.keep()
	w.mv("/data/film/Cut.prproj", "/data/film/Cut2.prproj")
	_, err := w.v.Restore(bg, e.ID, e.Stamp())
	if err == nil || !strings.Contains(err.Error(), "a version of /data/film/Cut.prproj in the version history") {
		t.Error(err)
	}
	w.file("/data/film/Last.prproj", 1)
	w.rmtree("/data/film")
	if r := w.restore("film"); r.InHistory != 1 { // Cut.prproj has a version and is not there
		t.Errorf("%+v", r)
	}
	w.rmtree("/data/film")
	w.pass(HistoryRequest{Rules: w.rules(), TakeWaiting: true})
	if r := w.restore("film"); r.InHistory != 4 { // and Cut2, Last, own.txt.bak
		t.Errorf("%+v", r)
	}
	if r, err := w.v.RestoreFrom(bg, uint64(w.dir("/data/film"))); err != nil || r.InHistory != 4 {
		t.Errorf("%+v %v", r, err)
	}
}

// Rules that a review took out without any test failing.
func TestHistoryLeavesForeignFilesAlone(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	w.keep()
	foreign := fmt.Sprintf("%s/%d/Cut.prproj/read me.txt", historypath.Dir, film)
	w.file(foreign, 1)
	w.file(fmt.Sprintf("%s/%d/loose.txt", historypath.Dir, film), 1)
	w.v.Now = func() time.Time { return time.Now().Add(400 * 24 * time.Hour) }
	w.mv("/data/film/Cut.prproj", "/data/film/x.prproj")
	w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	w.v.Now = func() time.Time { return time.Now().Add(800 * 24 * time.Hour) }
	w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	if _, _, ok := w.at(foreign); !ok || len(w.versions(film, "Cut.prproj")) != 0 {
		t.Error("a file that is no version is gone, or counts as one")
	}

	// A "._" file waits when its file is deleted, not when it is.
	w = newVol(t)
	w.file("/data/film/A.prproj", 1)
	w.save("/data/film/A.prproj", 1)
	w.keep()
	w.file("/data/film/._A.prproj", 5)
	w.rm("/data/film/._A.prproj")
	w.rm("/data/film/A.prproj")
	w.file("/data/film/._A.prproj", 5) // Finder made a new one meanwhile
	n := w.count()
	if w.keep(); w.count() != n {
		t.Error("the \"._\" file of a deleted file did not wait with it")
	}

	// What waits in the trash and is of another kind, or too large, is none.
	w.file("/data/film/clip.mov", 5)
	w.rm("/data/film/clip.mov")
	w.file("/data/film/big.psd", 500)
	w.rm("/data/film/big.psd")
	rules := w.rules()
	rules.MaxSize = 499
	for _, name := range []string{"clip.mov", "big.psd"} {
		if f, err := w.v.HistoryVersions(bg, uint64(w.dir("/data/film")), name, &rules); err != nil || len(f.Versions) != 0 {
			t.Errorf("%s: %+v %v", name, f, err)
		}
	}
}

func TestTheVolumesOwnLimit(t *testing.T) {
	if e := asError(opError(syscall.ENOSPC)); e.Code != CodeFull || !strings.Contains(e.Msg, "volume") {
		t.Error(e)
	}
	if e := asError(opError(syscall.EDQUOT)); e.Code != CodeDenied || !strings.Contains(e.Msg, "folder has a size limit") {
		t.Error(e)
	}
}

// textEdit and preview save the way these programs do (measured on a Mac): the
// old file goes away first, and is deleted under another name.
func (w *vol) textEdit(p string, n uint32, i int) meta.Ino {
	w.t.Helper()
	sb := fmt.Sprintf("%s.sb-%08x-xY9z%02d", p, i, i)
	ino := w.file(sb+"/"+path.Base(p), n)
	if _, _, ok := w.at(p); !ok {
		w.mv(sb+"/"+path.Base(p), p)
	} else {
		old := fmt.Sprintf("%s.sb-%08x-aB1c%02d", p, i, i)
		w.mv(p, old)
		w.mv(sb+"/"+path.Base(p), p)
		w.rm(old)
	}
	w.rmtree(sb)
	return ino
}

func (w *vol) preview(p string, n uint32, i int) meta.Ino {
	w.t.Helper()
	ino := w.file(path.Dir(p)+"/new.tmp", n)
	if _, _, ok := w.at(p); ok {
		was, hidden := path.Base(p), fmt.Sprintf("%s/.nfs.%08X", path.Dir(p), 0x2003AF00+i)
		if i == 1 { // the first save goes over two names
			was += ".sb-1a2b3c4d-xY9zQ1"
			w.mv(p, path.Dir(p)+"/"+was)
		}
		w.mv(path.Dir(p)+"/"+was, hidden) // JuiceFS writes the name down
		defer w.rm(hidden)
	}
	w.mv(path.Dir(p)+"/new.tmp", p)
	return ino
}

func TestProgramsThatMoveTheOldFileAway(t *testing.T) {
	const n = 20
	for name, save := range map[string]func(w *vol, i int) meta.Ino{
		"note.txt": func(w *vol, i int) meta.Ino { return w.textEdit("/data/film/note.txt", uint32(100+i), i) },
		"shot.psd": func(w *vol, i int) meta.Ino { return w.preview("/data/film/shot.psd", uint32(100+i), i) },
	} {
		w := newVol(t)
		film := w.dir("/data/film")
		want := map[string]bool{}
		for i := range n + 1 {
			ino := save(w, i)
			w.dress(ino, i)
			if i < n {
				want[w.content(ino)] = true
			}
		}
		live := w.state("/data")
		for _, moved := range []bool{false, true} {
			if moved {
				if r := w.keep(); r.Moved != n || r.Waiting != 0 || len(r.Skipped) != 0 {
					t.Fatalf("%s: %+v", name, r)
				}
			}
			if got := w.rows(film); got != name+" true 20" {
				t.Errorf("moved %v: %s", moved, got)
			}
			if f := w.history(film, name); len(f.Versions) != n || len(f.Beside) != 0 {
				t.Fatalf("%s, moved %v: %+v", name, moved, f)
			}
		}
		// All of them in one folder of the history.
		if home := w.state(fmt.Sprintf("%s/%d", historypath.Dir, film)); len(home) != n+2 {
			t.Errorf("%s: %d names in the history", name, len(home))
		}
		same(t, live, w.state("/data"))
		for _, x := range w.versions(film, name) {
			r, err := w.back(x.ID, time.Local)
			if err != nil {
				t.Fatal(err)
			}
			ino, _, _ := w.at(r.Path)
			if c := w.content(ino); !want[c] || path.Ext(r.Path) != path.Ext(name) {
				t.Errorf("%s has another content", r.Path)
			} else {
				delete(want, c)
			}
			if st := w.m.GetXattr(w.ctx, ino, historypath.FormerNameAttr, new([]byte)); st != meta.ENOATTR {
				t.Errorf("%s has the attribute of its version: %v", r.Path, st)
			}
		}
		// Deleted, the last content waits, and all of them can be removed.
		w.rm("/data/film/" + name)
		if r := w.keep(); r.Moved != 0 || r.Waiting != 1 {
			t.Errorf("%s: %+v", name, r)
		}
	}
}

// JuiceFS (patch 0045) writes what this package reads: the same attribute, the
// same value, for the same names.
func TestJuiceFSWritesTheFormerName(t *testing.T) {
	if meta.JMFormerNameAttr != historypath.FormerNameAttr {
		t.Fatal(meta.JMFormerNameAttr)
	}
	w := newVol(t)
	film := w.dir("/data/film")
	for i, hidden := range []string{".nfs.20051234", ".nfs00000000000a1b2c00000001", ".nfsAbC.", ".nfs", ".nfs.g", "nfs.1", ".nfs.1 ", "x.nfs.1"} {
		name := fmt.Sprintf("Caf\u00e9 %d.prproj", i)
		ino := w.file("/data/film/"+name, uint32(1+i))
		w.mv("/data/film/"+name, "/data/film/"+hidden)
		var val []byte
		st := w.m.GetXattr(w.ctx, ino, historypath.FormerNameAttr, &val)
		if !hiddenRe.MatchString(hidden) {
			if st != meta.ENOATTR {
				t.Errorf("%s: %q %v", hidden, val, st)
			}
			continue
		}
		if folder, was, ok := historypath.ParseFormerName(val); st != 0 || !ok || folder != uint64(film) || was != name {
			t.Errorf("%s: %q %v", hidden, val, st)
		}
		w.rm("/data/film/" + hidden)
	}
	if r := w.keep(); r.Waiting != 3 || r.Skipped[SkipHidden] != 0 {
		t.Errorf("%+v", r)
	}
	// It has a normal name again: the next history is that of the new name.
	w.file("/data/film/A.prproj", 100)
	w.mv("/data/film/A.prproj", "/data/film/.nfs.00000001")
	w.mv("/data/film/.nfs.00000001", "/data/film/B.prproj")
	w.mv("/data/film/B.prproj", "/data/film/.nfs.00000002")
	w.file("/data/film/B.prproj", 200)
	w.rm("/data/film/.nfs.00000002")
	if w.keep(); len(w.versions(film, "A.prproj")) != 0 || len(w.versions(film, "B.prproj")) != 1 {
		t.Error("the version is not in the list of the name that the file had last")
	}
}

func TestAHiddenNameIsNotTrusted(t *testing.T) {
	w := newVol(t)
	film, off := w.dir("/data/film"), w.dir("/other")
	hide := func(i int, val []byte) {
		p := fmt.Sprintf("/data/film/.nfs.%08X", i)
		ino := w.file(p, uint32(i))
		if val != nil {
			w.ok(w.m.SetXattr(w.ctx, ino, historypath.FormerNameAttr, val, 0), "xattr")
		}
		w.rm(p)
	}
	w.file("/data/film/Cut.prproj", 1)
	w.file("/data/film/cache.dat", 1)
	hide(1, nil)
	hide(2, []byte("somewhere/../Cut.prproj"))
	hide(3, historypath.FormerName(uint64(off), "Cut.prproj"))        // switched off
	hide(4, historypath.FormerName(uint64(film), "cache.dat"))        // no kind of the list
	hide(5, historypath.FormerName(uint64(film), ".nfs.00000009"))    // hidden itself
	hide(6, historypath.FormerName(999999, "Cut.prproj"))             // no such folder
	hide(7, historypath.FormerName(uint64(film), "Cut.prproj"))       // a real one
	w.file("/data/film/Cut.prproj.sb-1a2b3c4d-xY9zQ1/left.prproj", 1) // left in the folder of a save
	w.rm("/data/film/Cut.prproj.sb-1a2b3c4d-xY9zQ1/left.prproj")
	r := w.keep()
	if want := map[string]int{SkipHidden: 4, SkipKind: 1, SkipFolder: 1}; r.Moved != 1 || !maps.Equal(r.Skipped, want) || r.Kinds["dat"] != 1 {
		t.Errorf("%+v", r)
	}
	if vs := w.versions(film, "Cut.prproj"); len(vs) != 1 || vs[0].Size != 7 {
		t.Errorf("%+v", vs)
	}
	// A file that has such an attribute and a name of its own keeps that.
	ino := w.file("/data/film/B.prproj", 1)
	w.ok(w.m.SetXattr(w.ctx, ino, historypath.FormerNameAttr, historypath.FormerName(uint64(film), "Cut.prproj"), 0), "xattr")
	w.save("/data/film/B.prproj", 2)
	if w.keep(); len(w.versions(film, "Cut.prproj")) != 1 || len(w.versions(film, "B.prproj")) != 1 {
		t.Error("the attribute counted although the file had its name")
	}
	// Removed before the mover came: also those with a hidden name.
	hide(8, historypath.FormerName(uint64(film), "Cut.prproj"))
	rules := w.rules()
	if r, err := w.v.RemoveVersions(bg, uint64(film), "Cut.prproj", 2, &HistoryRequest{Rules: rules}); err != nil || r.Count != 2 {
		t.Errorf("%+v %v", r, err)
	}
	if r := w.keep(); r.Moved != 0 || len(w.versions(film, "Cut.prproj")) != 0 {
		t.Errorf("%+v", r)
	}
}

// Last contents that the trash should have let go already and that this pass
// still got are counted: the Manager must not call them lost.
func TestSavedAtTheLastMoment(t *testing.T) {
	w := newVol(t)
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2) // replaced, so it never waited
	w.file("/data/film/Gone.prproj", 1)
	w.rm("/data/film/Gone.prproj")
	hs, err := w.v.hours(bg)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hs {
		val := w.v.rdb.HGet(bg, dirKey(trashIno), h.name).Val()
		at, _ := TrashLeaves(h.name, 0)
		w.v.rdb.HDel(bg, dirKey(trashIno), h.name)
		w.v.rdb.HSet(bg, dirKey(trashIno), TrashHour(at.Add(-8*24*time.Hour)), val)
	}
	if r := w.keep(); r.Moved != 2 || r.Late != 1 {
		t.Errorf("%+v", r)
	}
}

// A login can write any folder into the attribute. It must not get a version
// into the list of a file in a folder where it cannot save: many of them would
// push the real ones out.
func TestAHiddenNameCountsOnlyInItsOwnFolder(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	for i := range 3 {
		w.save("/data/film/Cut.prproj", uint32(10+i))
	}
	w.keep()
	for i, dir := range []string{"/data/scratch", "/other/x", "/data/.hidden", "/data/film/sub", "/data"} {
		p := fmt.Sprintf("%s/.nfs.%08X", dir, i)
		ino := w.file(p, uint32(1000+i))
		w.ok(w.m.SetXattr(w.ctx, ino, historypath.FormerNameAttr, historypath.FormerName(uint64(film), "Cut.prproj"), 0), "xattr")
		w.rm(p)
	}
	n := w.count()
	r := w.pass(HistoryRequest{Rules: w.rules(), Thin: true, TakeWaiting: true})
	if vs := w.versions(film, "Cut.prproj"); r.Moved != 0 || w.count() != n || len(vs) != 2 || vs[0].Size != 11 || vs[1].Size != 10 || r.Skipped[SkipHidden] != 3 {
		t.Errorf("%+v %+v", r, vs)
	}
}

// goneAt sets or reads the note of a file's folder in the history.
func (w *vol) goneAt(folder meta.Ino, name string, at ...time.Time) time.Time {
	w.t.Helper()
	ino, _, ok := w.at(fmt.Sprintf("%s/%d/%s", historypath.Dir, folder, name))
	if !ok {
		w.t.Fatal("no history of " + name)
	}
	for _, t := range at {
		w.v.rdb.HSet(bg, fmt.Sprintf("x%d", ino), goneAttr, fmt.Sprint(t.UnixMilli()))
	}
	ts, err := w.v.goneMarks(bg, []historyDir{{name, uint64(ino)}})
	if err != nil {
		w.t.Fatal(err)
	}
	return ts[0]
}

// Each name that the list of a file covers says that the file is there: for the
// clean-up and for the page.
func TestAFileIsThereUnderEachOfItsNames(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	two := func(name string, n uint32) { w.save("/data/film/"+name, n); w.save("/data/film/"+name, n+1) }
	pairs := map[string]string{"Budget.xlsx": "Budget.xlsx.BAK", "n.txt": "n.txt.bak~", "Plan.xlsx": "Plan.xlsx.bak"}
	for main, save := range pairs {
		two(main, 10)
		two(save, 20)
	}
	// These former saves have no versions of their own.
	two("a.psd", 30)
	w.file("/data/film/a.psd.BAK~", 1)
	two("b.blend", 30)
	w.file("/data/film/b.blend7.bak", 1)
	pairs["a.psd"], pairs["b.blend"] = "a.psd.BAK~", "b.blend7.bak"
	// Two files that no c.txt joins: the one that is there says nothing of the other.
	two("c.txt.bak", 40)
	w.file("/data/film/c.txt~", 1)
	days := 0
	w.v.Now = func() time.Time { return time.Now().Add(time.Duration(days) * 24 * time.Hour) }
	thin := func(day int, limit int64) *HistoryReport {
		t.Helper()
		days = day
		rules := w.rules()
		rules.AllDays, rules.SpaceLimit = -1, limit
		return w.pass(HistoryRequest{Rules: rules, Thin: true, TakeWaiting: true})
	}
	thin(0, 0)
	for main := range pairs {
		w.rm("/data/film/" + main)
	}
	w.rm("/data/film/c.txt.bak")
	live := w.state("/data")
	thin(0, 0)
	count := map[string]int{}
	for main, save := range pairs {
		f := w.history(film, save)
		if f.Name != main || f.Live || !f.GoneSince.IsZero() || len(f.Beside) != 1 || !w.goneAt(film, main).IsZero() {
			t.Errorf("%s is there: %+v", save, f)
		}
		count[main] = len(f.Versions)
	}
	if f := w.history(film, "c.txt.bak"); f.GoneSince.IsZero() || len(f.Beside) != 0 || len(f.Versions) != 2 {
		t.Errorf("%+v", f)
	}
	if r := thin(91, 0); r.Gone != 2 || len(w.versions(film, "c.txt.bak")) != 0 {
		t.Errorf("%+v", r)
	}
	for main := range pairs {
		if n := len(w.versions(film, main)); n != count[main] || n < 2 {
			t.Errorf("%s: %d versions, before %d", main, n, count[main])
		}
	}
	// The last version of a file that is there stays, also above the limit.
	if r := thin(91, 1); !r.StillOver || r.Usage.Files != int64(len(pairs)) || r.Usage.Versions != int64(len(pairs)) {
		t.Errorf("%+v %+v", r, r.Usage)
	}
	same(t, live, w.state("/data"))
}

// The file came back and went again between two looks. What it had then is
// still in the trash, which knows when it went there.
func TestTheTrashKnowsALaterEnd(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	ago := func(days int) time.Time { return time.Now().Add(-time.Duration(days) * 24 * time.Hour) }
	thin := func() *HistoryReport {
		t.Helper()
		rules := w.rules()
		rules.AllDays, rules.MaxSize = -1, 1000
		return w.pass(HistoryRequest{Rules: rules, Thin: true})
	}
	for range 5 {
		w.blender("/data/film/proj.blend", 1)
		w.save("/data/film/Old.prproj", 1)
	}
	thin()
	w.save("/data/film/proj.blend", 1) // so that both names have versions
	thin()
	w.rm("/data/film/proj.blend1")
	w.rm("/data/film/proj.blend")
	w.rm("/data/film/Old.prproj")
	w.pass(HistoryRequest{Rules: w.rules(), TakeWaiting: true})
	for _, name := range []string{"proj.blend", "Old.prproj"} {
		for _, x := range w.versions(film, name) {
			w.taken(x, ago(120))
		}
		w.goneAt(film, name, ago(91))
	}
	w.goneAt(film, "proj.blend1", ago(91))
	n := len(w.versions(film, "proj.blend"))
	// Of this one only the former save was known. The file itself was there
	// today, so the two are one list now.
	w.save("/data/film/own.txt.bak", 1)
	w.save("/data/film/own.txt.bak", 1)
	w.keep()
	w.mv("/data/film/own.txt.bak", "/data/film/away.txt")
	w.taken(w.versions(film, "own.txt.bak")[0], ago(120))
	w.goneAt(film, "own.txt.bak", ago(91))
	w.file("/data/film/own.txt", 1)
	w.rm("/data/film/own.txt")
	// Back 40 minutes ago, too large for the history, and deleted again.
	ino := w.file("/data/film/proj.blend", 5000)
	w.rm("/data/film/proj.blend")
	if f := w.history(film, "proj.blend"); time.Since(f.GoneSince) > time.Hour {
		t.Errorf("the page: gone since %v", f.GoneSince)
	}
	if r := thin(); r.Gone != 5 || n != 6 || len(w.versions(film, "proj.blend")) != n+1 { // and what waits
		t.Fatalf("only the other file is gone for 91 days: %+v", r)
	}
	// The trash lets go of it, and the time stays.
	id := w.entry("proj.blend").ID
	w.v.rdb.HDel(bg, dirKey(Version{ID: VersionID{Hour: id.Hour}}.hour(w)), id.Leaf)
	w.v.rdb.Del(bg, attrKey(uint64(ino)))
	if r := thin(); r.Gone != 0 {
		t.Fatalf("%+v", r)
	}
	// The clock of the Mac that deleted it is a year ahead.
	w.goneAt(film, "proj.blend", ago(91))
	w.goneAt(film, "proj.blend1", ago(91))
	ino = w.file("/data/film/proj.blend1", 1)
	w.rm("/data/film/proj.blend1")
	w.taken(Version{Ino: uint64(ino)}, time.Now().Add(365*24*time.Hour))
	if r := thin(); r.Gone != 0 {
		t.Fatalf("%+v", r)
	}
	if len(w.versions(film, "own.txt.bak")) != 2 {
		t.Error("the page shows one list for own.txt and own.txt.bak, and the clean-up did not")
	}
	if at := w.goneAt(film, "proj.blend"); time.Since(at).Abs() > time.Hour {
		t.Errorf("gone since %v", at)
	}
}

// The clock was set back: a note from the future would keep the versions for
// ever.
func TestANoteFromTheFuture(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	w.keep()
	w.mv("/data/film/Cut.prproj", "/data/film/x.prproj")
	w.goneAt(film, "Cut.prproj", time.Now().Add(4000*24*time.Hour))
	w.pass(HistoryRequest{Rules: w.rules(), Thin: true})
	if at := w.goneAt(film, "Cut.prproj"); time.Since(at).Abs() > time.Minute {
		t.Errorf("gone since %v", at)
	}
}

// A person's own a.txt.bak shares the list of a.txt. Each version says which
// file it was, and comes back under that name.
func TestTwoFilesInOneList(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	for i := range 3 {
		w.save("/data/film/a.txt", uint32(10+i))
		w.save("/data/film/a.txt.bak", uint32(20+i))
		w.save("/data/film/a.txt~", uint32(30+i))
		w.save("/data/film/shot.blend", uint32(40+i))
		w.save("/data/film/shot.blend1", uint32(50+i))
	}
	w.keep()
	want := map[int64][2]string{ // size -> the name it had, the name of the copy
		1: {"a.txt", "a (version T).txt"}, 2: {"a.txt.bak", "a (version T).txt.bak"}, 3: {"a.txt~", "a (version T).txt~"},
		4: {"shot.blend", "shot (version T).blend"}, 5: {"shot.blend1", "shot (version T).blend"},
	}
	live := w.state("/data")
	n := 0
	for _, name := range []string{"a.txt", "shot.blend"} {
		for _, x := range w.versions(film, name) {
			n++
			r, err := w.back(x.ID, time.UTC)
			if err != nil {
				t.Fatal(err)
			}
			c := want[x.Size/10]
			if got := strings.NewReplacer(x.Saved.UTC().Format("2006-01-02 15.04"), "T", " 2)", ")", " 3)", ")", " 4)", ")").Replace(path.Base(r.Path)); string(x.ID.Name) != c[0] || got != c[1] {
				t.Errorf("size %d: %s, back as %s", x.Size, x.ID.Name, r.Path)
			}
		}
	}
	if n != 10 {
		t.Errorf("%d versions", n)
	}
	after := w.state("/data")
	maps.DeleteFunc(after, func(p, _ string) bool { return strings.Contains(p, "(version ") })
	delete(live, "/data/film")
	delete(after, "/data/film")
	same(t, live, after)
}

// scanTwice returns each entry of a scan two times, as Redis may do.
type scanTwice struct{}

func (scanTwice) DialHook(next redis.DialHook) redis.DialHook { return next }
func (scanTwice) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (scanTwice) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if c, ok := cmd.(*redis.ScanCmd); ok && err == nil {
			kv, cur := c.Val()
			c.SetVal(slices.Concat(kv, kv), cur)
		}
		return err
	}
}

func TestAScanThatRepeatsItself(t *testing.T) {
	w := newVol(t)
	w.file("/data/film/Gone.prproj", 1)
	w.rm("/data/film/Gone.prproj")
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	w.v.rdb.AddHook(scanTwice{})
	if r := w.keep(); r.Moved != 1 || r.Waiting != 1 {
		t.Errorf("the last content of a deleted file must wait: %+v", r)
	}
}

func TestAFolderThatGoesDuringAPass(t *testing.T) {
	w := newVol(t)
	film := uint64(w.dir("/data/film"))
	h := w.v.historian(bg, &HistoryRequest{Rules: w.rules()}, 7)
	w.rmtree("/data/film") // after the pass read the folders in the trash
	if err := h.locate([]uint64{film}); err != nil || h.places[film].skip != SkipGone {
		t.Errorf("%+v %v", h.places[film], err)
	}
}

// Nothing is switched on: no call makes the folder of the history, whatever id
// it sends.
func TestSwitchedOffNothingIsMade(t *testing.T) {
	w := newVol(t)
	film := w.dir("/data/film")
	w.save("/data/film/Cut.prproj", 1)
	w.save("/data/film/Cut.prproj", 2)
	w.rm("/data/film/Cut.prproj")
	on, off := w.rules(), DefaultHistoryRules()
	before := w.count()
	for _, x := range w.versions(film, "Cut.prproj") {
		var e *Error
		if _, err := w.v.RestoreVersion(bg, x.ID, time.Local, &off); !errors.As(err, &e) || e.Code != CodeGone || !strings.Contains(e.Msg, "is off") {
			t.Errorf("%v", err)
		}
	}
	if f, err := w.v.HistoryVersions(bg, uint64(film), "Cut.prproj", &off); err != nil || len(f.Versions) != 0 {
		t.Errorf("%+v %v", f, err)
	}
	for n := range 3 {
		if r, _ := w.v.RemoveVersions(bg, uint64(film), "Cut.prproj", n, &HistoryRequest{Rules: off}); r.Count != 0 {
			t.Errorf("%+v", r)
		}
	}
	w.pass(HistoryRequest{Rules: off, Thin: true, TakeWaiting: true})
	if _, _, ok := w.at("/.juicemount"); ok || w.count() != before {
		t.Error("something was made or moved")
	}
	// What the history has can come back, also when it is off now.
	w.keep()
	vs := w.versions(film, "Cut.prproj") // one waits, one is in the history
	if _, err := w.v.RestoreVersion(bg, vs[1].ID, time.Local, &off); err != nil {
		t.Error(err)
	}
	if _, err := w.v.RestoreVersion(bg, vs[0].ID, time.Local, &on); err != nil {
		t.Error(err)
	}
	// Folders where the mover takes nothing: one that a program uses for its own
	// copies, and one that is not known any more.
	auto, lost := w.dir("/data/Auto-Save"), w.dir("/data/lost")
	for _, p := range []string{"/data/Auto-Save/a.prproj", "/data/lost/a.prproj"} {
		w.file(p, 1)
		w.rm(p)
	}
	w.v.rdb.Del(bg, attrKey(uint64(lost)))
	for _, dir := range []meta.Ino{auto, lost} {
		if l := w.listing(dir); len(l.Files) != 0 || len(w.versions(dir, "a.prproj")) != 0 {
			t.Errorf("%+v", l)
		}
	}
}
