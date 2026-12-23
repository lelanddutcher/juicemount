package manager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/auditlog"
	"github.com/lelanddutcher/juicemount/internal/historypath"
	"github.com/lelanddutcher/juicemount/internal/redisurl"
	"github.com/lelanddutcher/juicemount/internal/voltrash"
	"github.com/redis/go-redis/v9"
)

type historyFixture struct {
	*trashFixture
	data, film meta.Ino
	state      string // the Manager's state file
}

func newHistoryFixture(t *testing.T) *historyFixture {
	t.Helper()
	state := filepath.Join(t.TempDir(), "state.json")
	f := &historyFixture{trashFixture: newTrashFixture(t, state), state: state}
	f.dir(meta.RootInode, "data", &f.data)
	f.dir(f.data, "film", &f.film)
	return f
}

// save puts a new file in the place of film/name.
func (f *historyFixture) save(name string) meta.Ino {
	f.t.Helper()
	var ino meta.Ino
	if st := f.m.Create(f.ctx, f.film, "saving.tmp", 0o644, 0, 0, &ino, nil); st != 0 {
		f.t.Fatal(st)
	}
	if st := f.m.Rename(f.ctx, f.film, "saving.tmp", f.film, name, 0, nil, nil); st != 0 {
		f.t.Fatal(st)
	}
	return ino
}

func (f *historyFixture) on() {
	f.t.Helper()
	s := f.do("GET", "/api/history", nil, 200)["settings"].(map[string]any)
	s["folders"] = []string{inoText(uint64(f.data))}
	f.do("PUT", "/api/history", s, 200)
}

func (f *historyFixture) versions(name string) []any {
	f.t.Helper()
	return f.do("GET", fmt.Sprintf("/api/history/versions?folder=%d&name=%s", f.film, url.QueryEscape(name)), nil, 200)["versions"].([]any)
}

func (f *historyFixture) keeper(now func() time.Time) *historyKeeper {
	return newHistoryKeeper(newVolumeTrash(f.url, nil), f.state, now)
}

func (f *historyFixture) redis() *redis.Client {
	opts, err := redisurl.Parse(f.url)
	if err != nil {
		f.t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	f.t.Cleanup(func() { rdb.Close() })
	return rdb
}

func codes(s historyStatus) string {
	var out []string
	for _, w := range s.Warnings {
		out = append(out, w.Code+":"+w.Level)
	}
	return strings.Join(out, " ")
}

func TestHistoryOverHTTP(t *testing.T) {
	f := newHistoryFixture(t)
	got := f.do("GET", "/api/history", nil, 200)
	if got["status"] != "off" || got["available"] != true || len(got["settings"].(map[string]any)["folders"].([]any)) != 0 {
		t.Fatalf("it must be off: %v", got)
	}
	for range 4 {
		f.save("Cut.prproj")
	}
	f.save("clip.mov")
	f.save("clip.mov")
	if r := f.do("POST", "/api/history/run", nil, 200); r["usage"].(map[string]any)["versions"].(float64) != 0 {
		t.Fatalf("switched off, it kept something: %v", r)
	}
	f.on()
	r := f.do("POST", "/api/history/run", nil, 200)
	if u := r["usage"].(map[string]any); u["versions"].(float64) != 3 || u["files"].(float64) != 1 || r["status"] != "on" {
		t.Fatalf("%v", r)
	}
	if k := r["report"].(map[string]any)["kinds"].(map[string]any); k["mov"].(float64) != 1 {
		t.Errorf("the kinds that are not kept: %v", k)
	}
	top := f.do("GET", "/api/history/list", nil, 200)
	if d := top["folders"].([]any)[0].(map[string]any); d["name"] != "data" || d["on"] != true {
		t.Errorf("%v", top)
	}
	l := f.do("GET", fmt.Sprintf("/api/history/list?folder=%d", f.film), nil, 200)
	if fs := l["files"].([]any); l["path"] != "/data/film" || len(fs) != 1 || fs[0].(map[string]any)["versions"].(float64) != 3 || l["kinds"].(map[string]any)["mov"].(float64) != 1 {
		t.Errorf("%v", l)
	}
	vs := f.versions("Cut.prproj")
	if len(vs) != 3 {
		t.Fatalf("%v", vs)
	}
	id := vs[1].(map[string]any)["id"]
	back := f.do("POST", "/api/history/restore", map[string]any{"id": id}, 200)
	if p := back["restored_at"].(string); !strings.HasPrefix(p, "/jfs/data/film/Cut (version ") || !strings.HasSuffix(p, ").prproj") {
		t.Errorf("%v", back)
	}
	f.do("POST", "/api/history/restore", map[string]any{"id": "x"}, 400)
	f.do("GET", "/api/history/restore", nil, 405)
	f.do("GET", "/api/history/list?folder=x", nil, 400)
	f.do("GET", fmt.Sprintf("/api/history/versions?folder=%d", f.film), nil, 400)
	// The Overview has it too.
	if h := f.do("GET", "/api/overview", nil, 200)["safety"].(map[string]any)["history"].(map[string]any); h["status"] != "on" {
		t.Errorf("%v", h)
	}
}

func TestHistorySettings(t *testing.T) {
	f := newHistoryFixture(t)
	var other meta.Ino
	f.dir(meta.RootInode, "other", &other)
	good := func() map[string]any {
		return map[string]any{"folders": []string{inoText(uint64(f.data))}, "kinds": []string{" *.PRPROJ", "psd", ".psd"}, "max_size": 5, "all_days": 1, "hourly_days": 0, "space_limit": 0}
	}
	s := f.do("PUT", "/api/history", good(), 200)["settings"].(map[string]any)
	if fmt.Sprint(s["kinds"]) != "[prproj psd]" {
		t.Errorf("%v", s)
	}
	for k, v := range map[string]any{"folders": []string{inoText(uint64(f.film))}, "kinds": []string{"a/b"}, "max_size": 0, "all_days": 0, "hourly_days": -1, "space_limit": -1} {
		b := good()
		b[k] = v
		f.do("PUT", "/api/history", b, 400)
	}
	b := good()
	b["kinds"] = []string{}
	f.do("PUT", "/api/history", b, 400)
	// A restart keeps them.
	k := f.keeper(time.Now)
	if r, _ := k.rules(); len(r.Folders) != 1 || r.Folders[0] != uint64(f.data) || r.MaxSize != 5 || k.status().Status != "on" {
		t.Errorf("after a restart: %+v", r)
	}
	// The folder goes away: the page says so and does not switch itself off.
	f.m.Rename(f.ctx, meta.RootInode, "data", other, "inside", 0, nil, nil)
	got := f.do("GET", "/api/history", nil, 200)
	if !strings.Contains(fmt.Sprint(got["warnings"]), "history_folder_missing") || !strings.Contains(fmt.Sprint(got["folders"]), "missing:true") {
		t.Errorf("%v", got)
	}
	f.do("PUT", "/api/history", good(), 200)
	// Settings that cannot be read are never taken for "off".
	if err := os.WriteFile(filepath.Join(filepath.Dir(f.state), "history.json"), []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	k = f.keeper(time.Now)
	if st := k.status(); st.Status != "problem" || codes(st) != "history_unread:critical" {
		t.Errorf("%+v", st)
	}
	if k.pass(context.Background(), voltrash.HistoryRequest{}) == nil || k.change(voltrash.DefaultHistoryRules(), nil) == nil || k.beforeTrashChange(context.Background(), voltrash.HistoryRequest{}) == nil {
		t.Error("it works with settings it could not read")
	}
	if b, _ := os.ReadFile(k.stateFile); string(b) != "{broken" {
		t.Error("the file was written over")
	}
	// Without a folder for settings it would be off after a restart.
	none := newHistoryKeeper(newVolumeTrash(f.url, nil), "", time.Now)
	if none.change(voltrash.DefaultHistoryRules(), nil) == nil {
		t.Error("switched on without a place to remember it")
	}
}

func TestHistoryComesBeforeTheTrash(t *testing.T) {
	f := newHistoryFixture(t)
	f.on()
	f.save("Cut.prproj")
	f.save("Cut.prproj")
	f.save("Gone.prproj")
	f.save("clip.mov")
	for _, name := range []string{"Gone.prproj", "clip.mov"} {
		if st := f.m.Unlink(f.ctx, f.film, name); st != 0 {
			t.Fatal(st)
		}
	}
	empty := func(want int) map[string]any {
		t.Helper()
		p := f.do("POST", "/api/trash/prepare", map[string]any{"all": true}, 200)
		return f.do("POST", "/api/trash/empty", map[string]any{"token": p["token"]}, want, "X-Confirm-Empty", "yes")
	}
	// Another Manager has the lock: nothing is deleted.
	rdb := f.redis()
	rdb.Set(context.Background(), historyLockKey, "another", time.Minute)
	if r := empty(http.StatusConflict); !strings.Contains(fmt.Sprint(r), "Nothing was changed") {
		t.Errorf("%v", r)
	}
	f.do("PUT", "/api/trash/config", map[string]any{"days": 1}, http.StatusConflict)
	if n := len(f.list("")); n != 3 {
		t.Fatalf("%d entries in the trash", n)
	}
	rdb.Del(context.Background(), historyLockKey)
	if r := empty(200); r["count"].(float64) != 1 {
		t.Errorf("%v", r)
	}
	if n := len(f.list("")); n != 0 {
		t.Errorf("%d entries in the trash", n)
	}
	if a, b := len(f.versions("Cut.prproj")), len(f.versions("Gone.prproj")); a != 1 || b != 1 {
		t.Errorf("%d and %d versions after the trash was emptied", a, b)
	}
	if rdb.Exists(context.Background(), historyLockKey).Val() != 0 {
		t.Error("the lock is still there")
	}
	// A version that cannot be moved: something else is at its place.
	dir := meta.RootInode
	for _, name := range append(strings.Split(historypath.Dir[1:], "/"), inoText(uint64(f.film))) {
		var attr meta.Attr
		if st := f.m.Lookup(f.ctx, dir, name, &dir, &attr, false); st != 0 {
			t.Fatal(st)
		}
	}
	f.save("Two.prproj")
	f.save("Two.prproj")
	if st := f.m.Create(f.ctx, dir, "Two.prproj", 0o644, 0, 0, new(meta.Ino), nil); st != 0 {
		t.Fatal(st)
	}
	if r := empty(http.StatusConflict); !strings.Contains(fmt.Sprint(r), "1 versions could not be moved") {
		t.Errorf("%v", r)
	}
	if n := len(f.list("")); n != 1 {
		t.Errorf("%d entries in the trash", n)
	}
}

func TestHistoryRunsByItself(t *testing.T) {
	f := newHistoryFixture(t)
	f.on()
	f.save("Cut.prproj")
	k := f.keeper(time.Now)
	k.every = 50 * time.Millisecond
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	ended := make(chan struct{})
	go func() { k.run(ctx); close(ended) }()
	for want := 1; want < 4; want++ {
		f.save("Cut.prproj")
		for i := 0; ; i++ {
			k.mu.Lock()
			got := k.st.Usage.Versions
			k.mu.Unlock()
			if got == int64(want) {
				break
			}
			if i == 200 {
				t.Fatalf("%d versions, want %d", got, want)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	stop()
	<-ended
	k.mu.Lock()
	k.st.Started, k.st.Ended = 1, 0 // as in the middle of a pass
	if !k.dueLocked() {
		t.Error("a pass that was cut off must be made again")
	}
	k.running = 1
	if k.dueLocked() {
		t.Error("a second pass is due while one runs")
	}
	k.running = 0
	k.mu.Unlock()
	// The Manager's state folder is lost: "off" is then not what the user chose.
	if err := os.Remove(k.stateFile); err != nil {
		t.Fatal(err)
	}
	k = f.keeper(time.Now)
	if !k.lookForgotten(context.Background()) || codes(k.status()) != "history_forgotten:warn" {
		t.Errorf("%+v", k.status())
	}
	if err := k.change(voltrash.DefaultHistoryRules(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestOneHistoryMoverAtATime(t *testing.T) {
	f := newHistoryFixture(t)
	ctx := context.Background()
	release, err := holdHistoryLock(ctx, f.url, func() { t.Error("lost") })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holdHistoryLock(ctx, f.url, nil); !errors.Is(err, errHistoryBusy) {
		t.Errorf("a second one: %v", err)
	}
	rdb := f.redis()
	if ttl := rdb.PTTL(ctx, historyLockKey).Val(); ttl <= 0 || ttl > historyLockTTL {
		t.Errorf("a Manager that was killed keeps the lock for %v", ttl)
	}
	release()
	defer func(d time.Duration) { historyLockTTL = d }(historyLockTTL)
	historyLockTTL = time.Second
	lost := make(chan struct{})
	release, err = holdHistoryLock(ctx, f.url, func() { close(lost) })
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	if rdb.Exists(ctx, historyLockKey).Val() != 1 {
		t.Error("the lock of a pass that runs ended")
	}
	rdb.Set(ctx, historyLockKey, "another", time.Minute)
	select {
	case <-lost:
	case <-time.After(5 * time.Second):
		t.Error("the pass goes on without its lock")
	}
	release()
	rdb.Del(ctx, historyLockKey)
	historyLockTTL = time.Minute
	release, err = holdHistoryLock(ctx, f.url, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Another one has it now: it must stay.
	rdb.Set(ctx, historyLockKey, "another", time.Minute)
	release()
	if rdb.Get(ctx, historyLockKey).Val() != "another" {
		t.Error("the lock of another Manager was removed")
	}
}

func TestHistoryWarnings(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.Local)
	k := newHistoryKeeper(&volumeTrash{}, filepath.Join(t.TempDir(), "state.json"), func() time.Time { return now })
	hour := time.Hour
	report := func() *voltrash.HistoryReport { return &voltrash.HistoryReport{TrashDays: 7} }
	try := func(what, want, status string, set func(*historyState)) {
		t.Helper()
		k.st = historyState{Rules: voltrash.DefaultHistoryRules(), Good: now.Add(-5 * time.Minute).UnixMilli(), Report: report()}
		k.st.Rules.Folders = []uint64{2}
		set(&k.st)
		if s := k.status(); codes(s) != want || s.Status != status {
			t.Errorf("%s: %q %s, want %q %s", what, codes(s), s.Status, want, status)
		}
	}
	try("all is well", "", "on", func(st *historyState) {})
	try("off", "", "off", func(st *historyState) { st.Rules.Folders = nil; st.Good = 0; st.Error = "x" })
	try("no trash", "history_trash_off:critical", "problem", func(st *historyState) { st.Code, st.Error = voltrash.CodeTrashOff, "x" })
	try("moved away", "history_moved_away:critical", "problem", func(st *historyState) { st.Code, st.Error = voltrash.CodeMovedAway, "x" })
	try("one pass failed", "", "on", func(st *historyState) { st.Error = "x" })
	try("late", "history_late:warn", "problem", func(st *historyState) { st.Good = now.Add(-2 * hour).UnixMilli(); st.Error = "x" })
	try("soon too late", "history_late:critical", "problem", func(st *historyState) { st.Good = now.Add(-6 * 24 * hour).UnixMilli() })
	try("missed", "history_missed:warn", "on", func(st *historyState) { st.Missed = &historyGap{1, 2} })
	try("over", "history_over:warn", "on", func(st *historyState) { st.Over, st.EarlyAt = true, now.UnixMilli() })
	try("early", "history_early:info", "on", func(st *historyState) { st.EarlyAt = now.Add(-hour).UnixMilli() })
	try("early, long ago", "", "on", func(st *historyState) { st.EarlyAt = now.Add(-200 * hour).UnixMilli() })
	try("some failed", "history_failed:info", "on", func(st *historyState) { st.Report.Failed = 3 })

	// What a pass says about the time before it.
	gap := func(good time.Duration, how func()) *historyGap {
		k.st = historyState{Rules: voltrash.DefaultHistoryRules(), Good: now.Add(-good).UnixMilli()}
		k.st.Rules.Folders = []uint64{2}
		if how != nil {
			how()
		}
		k.takeInLocked(report(), false, nil, now, now)
		if k.st.Good != now.UnixMilli() {
			t.Error("the pass does not count as good")
		}
		return k.st.Missed
	}
	if gap(6*24*hour, nil) != nil {
		t.Error("6 of 7 days: nothing is missed")
	}
	if g := gap(9*24*hour, nil); g == nil || g.From != now.Add(-9*24*hour).UnixMilli() || g.To != now.Add(-7*24*hour).UnixMilli() {
		t.Errorf("9 days away: %+v", g)
	}
	off := func() {
		k.takeInLocked(&voltrash.HistoryReport{}, false, &voltrash.Error{Code: voltrash.CodeTrashOff}, now, now)
	}
	if g := gap(2*hour, off); g == nil || g.From != now.Add(-2*hour).UnixMilli() || g.To != now.UnixMilli() {
		t.Errorf("the trash was off: %+v", g)
	}
}

func TestHistoryRestoreChecksTheProjectOut(t *testing.T) {
	f := newHistoryFixture(t)
	f.on()
	f.save("Cut.prproj")
	f.save("Cut.prproj")
	id := f.versions("Cut.prproj")[0].(map[string]any)["id"]
	l := &fakeTrashLeaser{err: &ProjectLeasedError{Project: "path:/data/film", Holder: "mac-1@studio"}}
	f.mgr.SetProjectLeaser(l)
	f.do("POST", "/api/history/restore", map[string]any{"id": id}, http.StatusConflict)
	var es []*meta.Entry
	if f.m.Readdir(f.ctx, f.film, 0, &es); len(es) != 3 { // ".", ".." and the file
		t.Errorf("%d names in the folder", len(es))
	}
	l.err = nil
	f.do("POST", "/api/history/restore", map[string]any{"id": id}, 200)
	if len(l.asked) != 2 || fmt.Sprint(l.asked[1]) != "[path:/data/film]" || l.released != 1 {
		t.Errorf("%+v", l)
	}
}

func TestHistoryKnowsWhoSavedIt(t *testing.T) {
	dir := t.TempDir()
	add := func(ino uint64, name, host, person string) auditlog.Record {
		return auditlog.Record{Seq: ino, TS: time.Now().UnixMilli(), Type: "intent", Action: "rename", Host: host, PersonName: person,
			Projects: []auditlog.Project{{Ino: 3, Path: "/data/film"}}, Ops: []auditlog.Op{{Op: "add", Parent: 3, Name: name, Ino: ino}}}
	}
	var lines []byte
	for _, r := range []auditlog.Record{add(10, "Cut.prproj", "edit-1", "Ada"), add(11, "Cut.prproj", "edit-2", ""), add(12, "other.prproj", "edit-3", "Bob")} {
		b, _ := json.Marshal(r)
		lines = append(append(lines, b...), '\n')
	}
	name := filepath.Join(dir, "audit-00000000000000000001.jsonl")
	if err := os.WriteFile(name, lines, 0o600); err != nil {
		t.Fatal(err)
	}
	k := &historyKeeper{auditDir: dir}
	vs := []voltrash.Version{{Ino: 10, Saved: time.Now()}, {Ino: 11, Saved: time.Now()}, {Ino: 12, Saved: time.Now()}}
	who := k.savedBy(context.Background(), projectOfVolumePath("/data/film/x"), 3, "Cut.prproj", vs)
	if who[10] != "Ada" || who[11] != "edit-2" || who[12] != "" {
		t.Errorf("%v", who)
	}
}
