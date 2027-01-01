package manager

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/redisurl"
	"github.com/lelanddutcher/juicemount/internal/voltrash"
	"github.com/redis/go-redis/v9"
)

type countingLeaser struct {
	checkouts, releases atomic.Int32
	entered, gate       chan struct{}
	fail, held          atomic.Bool
}

func (l *countingLeaser) Checkout(context.Context, []string) (func(), <-chan struct{}, error) {
	l.checkouts.Add(1)
	if l.fail.Load() {
		return nil, nil, errors.New("no proxy")
	}
	if l.held.CompareAndSwap(false, true) { // only the first one waits
		l.entered <- struct{}{}
		<-l.gate
	}
	return func() { l.releases.Add(1) }, nil, nil
}

// TestSecondBranchLeavesTheLease: every checkout of the Manager has one lease,
// so a branch that is refused because another runs must not touch it.
func TestSecondBranchLeavesTheLease(t *testing.T) {
	f := newTrashFixture(t)
	var data, film meta.Ino
	f.dir(meta.RootInode, "data", &data)
	f.dir(data, "film", &film)
	l := &countingLeaser{entered: make(chan struct{}, 1), gate: make(chan struct{})}
	f.mgr.SetProjectLeaser(l)
	body := map[string]string{"from": "/data/film", "to": "/data/film-cut"}
	l.fail.Store(true)
	if out := f.do("POST", "/api/branches", body, 503); !strings.Contains(out["text"].(string), "The branch was not started") {
		t.Fatalf("a checkout that failed: %v", out)
	}
	l.fail.Store(false)
	first := make(chan struct{})
	go func() {
		defer close(first)
		f.do("POST", "/api/branches", body, 201)
	}()
	<-l.entered // the first one has the slot, and is in its checkout
	f.do("POST", "/api/branches", body, 409)
	if c, r := l.checkouts.Load(), l.releases.Load(); c != 2 || r != 0 {
		t.Errorf("the refused branch touched the lease: %d checkouts, %d releases", c, r)
	}
	close(l.gate)
	<-first
	if r := l.releases.Load(); r != 1 {
		t.Errorf("%d releases after the branch", r)
	}
}

// TestWhatChangedEnds: a damaged loop, a tree without end and very many
// waiting folders end the comparison, and it says so.
func TestWhatChangedEnds(t *testing.T) {
	f := newTrashFixture(t)
	var empty, loop, sub, deep, wide, ino meta.Ino
	f.dir(meta.RootInode, "empty", &empty)
	f.dir(meta.RootInode, "loop", &loop)
	f.dir(loop, "sub", &sub)
	f.dir(meta.RootInode, "deep", &deep)
	for at, i := deep, 0; i < 260; i, at = i+1, ino {
		f.dir(at, "d", &ino)
	}
	f.dir(meta.RootInode, "wide", &wide)
	for _, name := range []string{"one", "two", "three"} {
		f.dir(wide, name, &ino)
	}
	opts, err := redisurl.Parse(f.url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	defer rdb.Close()
	entry := binary.BigEndian.AppendUint64([]byte{meta.TypeDirectory}, uint64(loop))
	if err := rdb.HSet(context.Background(), fmt.Sprintf("d%d", sub), "back", entry).Err(); err != nil {
		t.Fatal(err)
	}
	v, err := voltrash.OpenView(f.url)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	for _, c := range []struct {
		from           string
		pending, added int
		say            string
	}{
		{"/loop", 0, 2, "inside itself"},
		{"/deep", 0, 256, "were not read"},
		{"/wide", 8, 3, "wait to be read"},
		{"/wide", 0, 3, ""},
	} {
		d, err := v.Diff(context.Background(), "/empty", c.from, voltrash.DiffLimits{Entries: 10000, Changes: 1, Pending: c.pending})
		if err != nil || d.Added != c.added || (d.Partial == "") != (c.say == "") || !strings.Contains(d.Partial, c.say) {
			t.Errorf("%s, %d bytes: %+v %v", c.from, c.pending, d, err)
		}
	}
	if d, err := v.Diff(context.Background(), "/loop", "/loop", voltrash.DiffLimits{}); err != nil || d.Scanned != 0 || d.Partial != "" {
		t.Errorf("a folder and itself: %+v %v", d, err)
	}
}

// TestBranchAndWhatChanged: a branch is made through the real helper, shares
// the blocks of the original, keeps its owners and dates, and the comparison
// names exactly what was changed afterwards.
func TestBranchAndWhatChanged(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	f := newTrashFixture(t, state)
	var data, film, shots, clip, notes, gone, link meta.Ino
	f.dir(meta.RootInode, "data", &data)
	f.dir(data, "film", &film)
	f.dir(film, "shots", &shots)
	create := func(dir meta.Ino, name string, ino *meta.Ino) {
		t.Helper()
		if st := f.m.Create(f.ctx, dir, name, 0o640, 0, 0, ino, nil); st != 0 {
			t.Fatal(st)
		}
	}
	create(shots, "clip.mov", &clip)
	create(film, "notes.txt", &notes)
	create(film, "gone.txt", &gone)
	var slice uint64
	if st := f.m.NewSlice(f.ctx, &slice); st != 0 {
		t.Fatal(st)
	}
	if st := f.m.Write(f.ctx, clip, 0, 0, meta.Slice{Id: slice, Size: 4096, Len: 4096}, time.Now()); st != 0 {
		t.Fatal(st)
	}
	if st := f.m.Symlink(f.ctx, film, "latest", "shots/clip.mov", &link, nil); st != 0 {
		t.Fatal(st)
	}
	setAttr := func(ino meta.Ino, set uint16, attr meta.Attr) {
		t.Helper()
		if st := f.m.SetAttr(f.ctx, ino, set, 0, &attr); st != 0 {
			t.Fatal(st)
		}
	}
	setAttr(clip, meta.SetAttrUID|meta.SetAttrGID|meta.SetAttrMtime, meta.Attr{Uid: 501, Gid: 20, Mtime: 1700000000})
	find := func(parts ...string) (ino meta.Ino, attr meta.Attr) {
		t.Helper()
		ino = meta.RootInode
		for _, p := range parts {
			if st := f.m.Lookup(f.ctx, ino, p, &ino, &attr, false); st != 0 {
				t.Fatalf("lookup %v: %s", parts, st)
			}
		}
		return ino, attr
	}

	made := f.do("POST", "/api/branches", map[string]string{"from": "/data/film", "to": "/data/film-cut/"}, 201)
	if made["status"] != "done" || made["entries"].(float64) != 6 || made["to"] != "/data/film-cut" {
		t.Fatalf("branch: %v", made)
	}
	copied, attr := find("data", "film-cut", "shots", "clip.mov")
	if copied == clip || attr.Uid != 501 || attr.Gid != 20 || attr.Mtime != 1700000000 || attr.Mode != 0o640 || attr.Length != 4096 {
		t.Fatalf("branched file %d: %+v", copied, attr)
	}
	var a, b []meta.Slice
	if f.m.Read(f.ctx, clip, 0, &a) != 0 || f.m.Read(f.ctx, copied, 0, &b) != 0 || len(a) != 1 || !reflect.DeepEqual(a, b) {
		t.Fatalf("the branch does not share the blocks: %v %v", a, b)
	}
	diff := func(query string) (counts [3]float64, rows []string, out map[string]any) {
		t.Helper()
		out = f.do("GET", "/api/branches/diff?from=/data/film&to=/data/film-cut"+query, nil, 200)
		for i, k := range []string{"added", "removed", "changed"} {
			counts[i] = out[k].(float64)
		}
		for _, c := range out["changes"].([]any) {
			m := c.(map[string]any)
			rows = append(rows, m["change"].(string)+" "+m["path"].(string)+" "+m["kind"].(string))
		}
		slices.Sort(rows)
		return counts, rows, out
	}
	if n, rows, _ := diff(""); n != [3]float64{} || rows != nil {
		t.Fatalf("a new branch differs: %v %v", n, rows)
	}

	cut, _ := find("data", "film-cut")
	cutShots, _ := find("data", "film-cut", "shots")
	cutNotes, _ := find("data", "film-cut", "notes.txt")
	var renders, frame, other meta.Ino
	setAttr(copied, meta.SetAttrMtime, meta.Attr{Mtime: 1700000001}) // the same size
	setAttr(cutNotes, meta.SetAttrMtime, meta.Attr{Mtime: 1700000002})
	f.dir(cutShots, "renders", &renders)
	create(renders, "f1.exr", &frame)
	if f.m.Unlink(f.ctx, cut, "gone.txt") != 0 || f.m.Unlink(f.ctx, cut, "latest") != 0 ||
		f.m.Symlink(f.ctx, cut, "latest", "shots/renders", &other, nil) != 0 {
		t.Fatal("could not change the branch")
	}
	n, rows, out := diff("")
	want := []string{"added shots/renders folder", "added shots/renders/f1.exr file", "changed latest link",
		"changed notes.txt file", "changed shots/clip.mov file", "removed gone.txt file"}
	if n != [3]float64{2, 1, 3} || !slices.Equal(rows, want) || out["partial"] != nil || out["more"] != nil {
		t.Fatalf("diff: %v %v %v", n, rows, out)
	}
	if _, attr := find("data", "film", "shots", "clip.mov"); attr.Mtime != 1700000000 {
		t.Fatalf("the original changed: %+v", attr)
	}
	if n, rows, out := diff("&limit=1"); n != [3]float64{2, 1, 3} || len(rows) != 1 || out["more"] != true {
		t.Fatalf("limit: %v %v %v", n, rows, out)
	}
	v, err := voltrash.OpenView(f.url)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	d, err := v.Diff(context.Background(), "/data/film", "/data/film-cut", voltrash.DiffLimits{Entries: 10, Changes: 100})
	if err != nil || d.Partial == "" || d.Scanned > 10 {
		t.Fatalf("a bounded walk: %+v %v", d, err)
	}

	for _, c := range []struct {
		from, to string
		code     int
		say      string
	}{
		{"/data/film", "/data/film-cut", 409, "already something"},
		{"/data/film", "/data/film/shots", 400, "inside the folder"},
		{"/data/film", "/data/film/x/y", 400, "inside the folder"},
		{"/data/nothing", "/data/x", 404, "There is no folder"},
		{"/data/film", "/data/nowhere/x", 404, "There is no folder"},
		{"/data/film/notes.txt", "/data/x", 409, "not a folder"},
		{"/data/film/latest", "/data/x", 409, "not a folder"},
		{"/data/film", "/.juicemount/x", 400, "hidden or system"},
		{"/data/film", "/data/.hidden", 400, "hidden or system"},
		{"/.trash", "/data/x", 400, "hidden or system"},
		{"/data/film", "/data/x/../../etc", 400, "not written plainly"},
		{"/", "/data/x", 400, "whole volume"},
		{"/data/film", "data/x", 400, "starts with /"},
	} {
		out := f.do("POST", "/api/branches", map[string]string{"from": c.from, "to": c.to}, c.code)
		if !strings.Contains(out["text"].(string), c.say) {
			t.Errorf("%s -> %s: %v", c.from, c.to, out)
		}
	}
	if _, attr := find("data", "film-cut", "notes.txt"); attr.Mtime != 1700000002 {
		t.Fatal("a refused branch wrote over the branch")
	}
	f.do("GET", "/api/branches/diff?from=/data/film&to=/.juicemount", nil, 400)
	f.do("POST", "/api/branches", map[string]string{}, 403, "Authorization", "Bearer x")

	// A helper that ends without an answer: the words are not those of the trash.
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "helper-dies"))
	if out := f.do("POST", "/api/branches", map[string]string{"from": "/data/film", "to": "/data/film-2"}, 503); !strings.Contains(out["text"].(string), branchCutShort) {
		t.Errorf("a dead helper: %v", out)
	}

	// What was asked is kept; a branch that a stop cut short says so.
	list := f.do("GET", "/api/branches", nil, 200)["branches"].([]any)
	if last := list[len(list)-1].(map[string]any); len(list) != 7 || last["status"] != "done" || list[0].(map[string]any)["status"] != "failed" {
		t.Fatalf("records: %v", list)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(state), "branches.json"), []byte(`[{"id":"x","status":"running"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if k := newBranchKeeper(context.Background(), state); k.get("x").Status != "failed" || k.get("x").Error != branchCutShort {
		t.Fatalf("after a restart: %+v", k.get("x"))
	}
}
