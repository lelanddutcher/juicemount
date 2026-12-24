package manager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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
		return map[string]any{"folders": []string{inoText(uint64(f.data))}, "kinds": []string{" *.PRPROJ", "psd", ".psd"}, "max_size": 5, "all_days": 1, "hourly_days": 0, "space_limit": 0, "gone_days": -1}
	}
	s := f.do("PUT", "/api/history", good(), 200)["settings"].(map[string]any)
	if fmt.Sprint(s["kinds"]) != "[prproj psd]" {
		t.Errorf("%v", s)
	}
	for k, v := range map[string]any{"folders": []string{inoText(uint64(f.film))}, "kinds": []string{"a/b"}, "max_size": 0, "all_days": 0, "hourly_days": -1, "space_limit": -1, "gone_days": 0} {
		b := good()
		b[k] = v
		f.do("PUT", "/api/history", b, 400)
	}
	b := good()
	b["kinds"] = []string{}
	f.do("PUT", "/api/history", b, 400)
	// A restart keeps them.
	k := f.keeper(time.Now)
	if r, _ := k.rules(); len(r.Folders) != 1 || r.Folders[0] != uint64(f.data) || r.MaxSize != 5 || r.GoneDays != -1 || k.status().Status != "on" {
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
	if k.pass(context.Background(), voltrash.HistoryRequest{}) == nil || k.change(voltrash.DefaultHistoryRules(), nil) == nil || k.beforeTrashChange(context.Background(), voltrash.HistoryRequest{}, func(*voltrash.Entry) bool { return true }) == nil {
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
	if r := empty(http.StatusConflict); !strings.Contains(fmt.Sprint(r), "1 versions could not be moved") || r["versions"].(float64) != 1 {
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
		k.st = historyState{Rules: voltrash.DefaultHistoryRules(), Good: now.Add(-5 * time.Minute).UnixMilli(), Report: report(), TrashDays: 7}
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
	try("missed", "history_missed:warn", "on", func(st *historyState) { st.Notes = []historyNote{{Kind: noteMissed, At: now.UnixMilli()}} })
	try("missed, long ago", "", "on", func(st *historyState) {
		st.Notes = []historyNote{{Kind: noteMissed, At: now.Add(-31 * 24 * hour).UnixMilli()}}
	})
	try("waiting ones lost", "history_missed:warn history_emptied:info history_was_off:info", "on", func(st *historyState) {
		st.Notes = []historyNote{{Kind: noteWaiting, At: now.UnixMilli(), N: 2}, {Kind: noteEmptied, At: now.UnixMilli(), N: -1}, {Kind: noteOff, At: now.UnixMilli()}}
	})
	try("too many", "history_many:warn", "on", func(st *historyState) { st.Usage.Versions = historyMany })
	try("over", "history_over:warn", "on", func(st *historyState) { st.Over, st.EarlyAt = true, now.UnixMilli() })
	try("early", "history_early:info", "on", func(st *historyState) { st.EarlyAt = now.Add(-hour).UnixMilli() })
	try("early, long ago", "", "on", func(st *historyState) { st.EarlyAt = now.Add(-200 * hour).UnixMilli() })
	try("some failed", "history_failed:info", "on", func(st *historyState) { st.Report.Failed = 3 })

	// What a pass says about the time before it.
	gap := func(good time.Duration, how func()) *historyNote {
		k.st = historyState{Rules: voltrash.DefaultHistoryRules(), Good: now.Add(-good).UnixMilli()}
		k.st.Rules.Folders = []uint64{2}
		if how != nil {
			how()
		}
		k.takeInLocked(report(), false, nil, now, now)
		if k.st.Good != now.UnixMilli() {
			t.Error("the pass does not count as good")
		}
		if len(k.st.Notes) == 0 {
			return nil
		}
		if n := k.st.Notes[0]; len(k.st.Notes) != 1 || n.Kind != noteMissed || n.At != now.UnixMilli() {
			t.Errorf("%+v", k.st.Notes)
		}
		return &k.st.Notes[0]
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

// F2 of the review: the card named a time that was too late for what waits in
// the trash, and nothing told the user when that was lost.
func TestWhatWaitsIsNotForgotten(t *testing.T) {
	now := time.Date(2026, 12, 23, 18, 10, 0, 0, time.Local)
	k := newHistoryKeeper(&volumeTrash{}, filepath.Join(t.TempDir(), "state.json"), func() time.Time { return now })
	hour := func(ago time.Duration) string { return voltrash.TrashHour(now.Add(-ago)) }
	good := func(r voltrash.HistoryReport) {
		t.Helper()
		r.TrashDays = 1
		k.takeInLocked(&r, false, nil, now, now)
	}
	k.st.Rules.Folders = []uint64{2}
	k.st.Good = now.UnixMilli()
	zone := now.Format("MST")
	good(voltrash.HistoryReport{Waiting: 5, WaitHours: map[string]int{hour(17 * time.Hour): 3, hour(2 * time.Hour): 2}})
	msg := func() string {
		var out []string
		for _, w := range k.status().Warnings {
			out = append(out, w.Code+":"+w.Level+": "+w.Message)
		}
		return strings.Join(out, "\n")
	}
	now = now.Add(2 * time.Hour)
	// Deleted 17 h and 10 min before 18:10 the day before, so at 01:00 the trash lets go.
	if m := msg(); !strings.Contains(m, "history_late:critical") || !strings.Contains(m, "Until 2026-12-24 01:00 "+zone+" nothing is lost") {
		t.Error(m)
	}
	now = now.Add(5 * time.Hour)
	if m := msg(); !strings.Contains(m, "Since 2026-12-24 01:00 "+zone+" versions can be lost") {
		t.Error(m)
	}
	// The pass comes 7 hours late. It still finds one of the three.
	good(voltrash.HistoryReport{Late: 1, WaitHours: map[string]int{hour(9 * time.Hour): 2}})
	if m := msg(); !strings.Contains(m, "history_missed:warn: The last content of up to 2 files that were deleted between 2026-12-23 01:00 "+zone+" and ") {
		t.Error(m)
	}
	if n := len(k.st.Notes); n != 1 {
		t.Errorf("%d notes", n)
	}
	// One that could not be taken, or did not fit in a pass, counts too.
	k.st.Waits = nil
	k.takeInLocked(&voltrash.HistoryReport{TrashDays: 1, Failed: 1, Error: "x", LeftHour: hour(20 * time.Hour)}, false, nil, now, now)
	if at := k.st.safeUntil(); !at.Equal(time.Date(2026, 12, 24, 5, 0, 0, 0, time.Local)) {
		t.Errorf("safe until %v", at)
	}
	now = now.Add(5 * time.Hour)
	good(voltrash.HistoryReport{})
	if n := len(k.st.Notes); n != 2 || k.st.Notes[1].Kind != noteMissed || k.st.LeftHour != "" {
		t.Errorf("%+v", k.st.Notes)
	}
}

func TestSwitchedOffAndOn(t *testing.T) {
	now := time.Date(2026, 12, 23, 18, 0, 0, 0, time.Local)
	k := newHistoryKeeper(&volumeTrash{}, filepath.Join(t.TempDir(), "state.json"), func() time.Time { return now })
	names := map[uint64]string{2: "data", 3: "shared"}
	set := func(folders ...uint64) {
		t.Helper()
		r := voltrash.DefaultHistoryRules()
		r.Folders = folders
		if err := k.change(r, names); err != nil {
			t.Fatal(err)
		}
	}
	set(2)
	set(2, 3)
	k.st.TrashDays = 7
	set(3)
	now = now.Add(6 * 24 * time.Hour)
	set(2, 3)
	if len(k.st.Notes) != 0 {
		t.Errorf("6 of 7 days: all of it is still in the trash: %+v", k.st.Notes)
	}
	set(3)
	off := now
	now = now.Add(30 * 24 * time.Hour)
	set(2, 3)
	if n := k.st.Notes; len(n) != 1 || n[0].Kind != noteOff || n[0].Name != "data" || n[0].From != off.UnixMilli() || n[0].To != now.Add(-7*24*time.Hour).UnixMilli() {
		t.Errorf("%+v", n)
	}
	if len(k.st.Off) != 0 {
		t.Errorf("%v", k.st.Off)
	}
}

func (f *historyFixture) lookup(parts ...string) (dir meta.Ino) {
	f.t.Helper()
	dir = meta.RootInode
	for _, name := range parts {
		var attr meta.Attr
		if st := f.m.Lookup(f.ctx, dir, name, &dir, &attr, false); st != 0 {
			f.t.Fatal(name, st)
		}
	}
	return dir
}

// F3 of the review: a refusal without a way out.
func TestTheTrashCanAlwaysBeEmptied(t *testing.T) {
	f := newHistoryFixture(t)
	f.on()
	f.save("Cut.prproj")
	f.save("Cut.prproj")
	f.do("POST", "/api/history/run", nil, 200)
	f.do("POST", "/api/history/back", nil, http.StatusConflict)
	at := f.lookup(".juicemount")
	if st := f.m.Rename(f.ctx, at, "history", f.film, "moved", 0, nil, nil); st != 0 {
		t.Fatal(st)
	}
	f.save("Cut.prproj")
	f.save("clip.mov")
	f.save("clip.mov")
	empty := func(want int, more map[string]any) map[string]any {
		t.Helper()
		token := more["token"]
		if token == nil {
			token = f.do("POST", "/api/trash/prepare", map[string]any{"all": true}, 200)["token"]
		}
		return f.do("POST", "/api/trash/empty", map[string]any{"token": token, "anyway": more["anyway"] == true}, want, "X-Confirm-Empty", "yes")
	}
	r := empty(http.StatusConflict, nil)
	if m := fmt.Sprint(r["error"]); r["versions"].(float64) != 1 || r["can_go_on"] != true || !strings.Contains(m, "It is at /data/film/moved now") || !strings.Contains(m, "Then 1 version is lost.") {
		t.Errorf("%v", r)
	}
	r = f.do("PUT", "/api/trash/config", map[string]any{"days": 0}, http.StatusConflict)
	if r["versions"].(float64) != 1 {
		t.Errorf("%v", r)
	}
	if r = f.do("PUT", "/api/trash/config", map[string]any{"days": 1}, http.StatusConflict); r["versions"].(float64) != 0 {
		t.Errorf("with one day more nothing leaves at once: %v", r)
	}
	// The folder goes back with a click, and the version is saved.
	s := f.do("GET", "/api/history", nil, 200)
	if s["away"] != "/data/film/moved" || s["status"] != "problem" {
		t.Errorf("%v", s)
	}
	if r := f.do("POST", "/api/history/back", nil, 200); r["status"] != "on" || r["away"] != nil {
		t.Errorf("%v", r)
	}
	if n := len(f.versions("Cut.prproj")); n != 2 {
		t.Errorf("%d versions", n)
	}
	// Something is in the way of one version, and the user goes on without it.
	f.save("Two.prproj")
	f.save("Two.prproj")
	home := f.lookup(".juicemount", "history", inoText(uint64(f.film)))
	if st := f.m.Create(f.ctx, home, "Two.prproj", 0o644, 0, 0, new(meta.Ino), nil); st != 0 {
		t.Fatal(st)
	}
	token := f.do("POST", "/api/trash/prepare", map[string]any{"all": true}, 200)["token"]
	if r := empty(http.StatusConflict, map[string]any{"token": token}); r["versions"].(float64) != 1 {
		t.Errorf("%v", r)
	}
	if r := empty(200, map[string]any{"token": token, "anyway": true}); r["count"].(float64) != 2 {
		t.Errorf("%v", r)
	}
	if n := len(f.list("")); n != 0 {
		t.Errorf("%d entries in the trash", n)
	}
	if s := fmt.Sprint(f.do("GET", "/api/history", nil, 200)["warnings"]); !strings.Contains(s, "1 versions left with the trash on") {
		t.Error(s)
	}
	// Settings that cannot be read do not block it for ever either.
	f.save("Cut.prproj")
	k := f.keeper(time.Now)
	k.unread, k.st.Rules = "history.json cannot be read", voltrash.DefaultHistoryRules()
	all := func(*voltrash.Entry) bool { return true }
	var ref *historyRefusal
	if err := k.beforeTrashChange(context.Background(), voltrash.HistoryRequest{TakeWaiting: true}, all); !errors.As(err, &ref) || ref.versions != 1 {
		t.Errorf("%v", err)
	}
}

// Rules 9, 10 and 11 of the review: nothing failed without them.
func TestATimeInTheTrashIsShortened(t *testing.T) {
	dir := t.TempDir()
	asked, bin := filepath.Join(dir, "asked"), filepath.Join(dir, "juicefs")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\necho \"$@\" > "+asked+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ days, waits int }{{1, 1}, {0, 0}} {
		f := newHistoryFixture(t)
		f.mgr.juicefsBin = bin
		f.on()
		f.save("Gone.prproj")
		if st := f.m.Unlink(f.ctx, f.film, "Gone.prproj"); st != 0 {
			t.Fatal(st)
		}
		if c.days == 1 { // deleted 20 hours ago: with 7 days it waits, with 1 day it does not
			f.ageTrash(20 * time.Hour)
			f.do("POST", "/api/history/run", nil, 200)
			if vs := f.versions("Gone.prproj"); len(vs) != 1 || vs[0].(map[string]any)["waiting"] != true {
				t.Fatalf("%v", vs)
			}
		}
		f.do("PUT", "/api/trash/config", map[string]any{"days": c.days}, 200)
		if vs := f.versions("Gone.prproj"); len(vs) != 1 || vs[0].(map[string]any)["waiting"] == true {
			t.Errorf("%d days: %v", c.days, vs)
		}
		if b, _ := os.ReadFile(asked); !strings.Contains(string(b), fmt.Sprintf("--trash-days %d", c.days)) {
			t.Errorf("the setting: %s", b)
		}
	}
}

// ageTrash gives the one hour of the trash an older name.
func (f *historyFixture) ageTrash(by time.Duration) {
	f.t.Helper()
	rdb, ctx := f.redis(), context.Background()
	trash := fmt.Sprintf("d%d", uint64(meta.TrashInode))
	for hour, val := range rdb.HGetAll(ctx, trash).Val() {
		at, err := time.Parse("2006-01-02-15", hour)
		if err != nil {
			f.t.Fatal(err)
		}
		rdb.HDel(ctx, trash, hour)
		rdb.HSet(ctx, trash, voltrash.TrashHour(at.Add(-by)), val)
	}
}

func TestOldVersionsLeaveByThemselves(t *testing.T) {
	f := newHistoryFixture(t)
	f.on()
	for range 4 {
		f.save("Cut.prproj")
	}
	now := time.Now()
	k := f.keeper(func() time.Time { return now })
	pass := func() *voltrash.HistoryReport {
		t.Helper()
		if err := k.pass(context.Background(), voltrash.HistoryRequest{}); err != nil {
			t.Fatal(err)
		}
		return k.st.Report
	}
	k.st.Rules.SpaceLimit = 1 // each clean-up removes what is above it
	k.st.Thinned = now.UnixMilli()
	f.save("Cut.prproj")
	if pass(); k.st.Usage.Versions != 4 {
		t.Fatalf("%+v", k.st.Usage)
	}
	usage := func() (n int) { return len(f.versions("Cut.prproj")) }
	f.bytes()
	now = now.Add(historyThinEvery + time.Minute)
	if r := pass(); r.OverSpace != 3 || usage() != 1 {
		t.Errorf("an hour later nothing left: %+v", r)
	}
	f.save("Cut.prproj")
	f.bytes()
	now = now.Add(time.Minute)
	if r := pass(); r.OverSpace != 0 || usage() != 2 {
		t.Errorf("a minute later: %+v", r)
	}
	// A changed rule counts at the next pass.
	f.bytes()
	rules, names := k.rules()
	if err := k.change(rules, names); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	if r := pass(); r.OverSpace != 1 || usage() != 1 {
		t.Errorf("after a change of the rules: %+v", r)
	}
}

// bytes gives every file of the history a size.
func (f *historyFixture) bytes() {
	f.t.Helper()
	dir := f.lookup(".juicemount", "history", inoText(uint64(f.film)), "Cut.prproj")
	var es []*meta.Entry
	if st := f.m.Readdir(f.ctx, dir, 1, &es); st != 0 {
		f.t.Fatal(st)
	}
	for _, e := range es {
		if e.Attr.Typ == meta.TypeFile && e.Attr.Length == 0 {
			if st := f.m.Truncate(f.ctx, e.Inode, 0, 100, new(meta.Attr), true); st != 0 {
				f.t.Fatal(st)
			}
		}
	}
}

// F4 of the review: a name that is not text.
func TestNamesThatAreNoText(t *testing.T) {
	f := newHistoryFixture(t)
	f.on()
	names := []string{"plain.prproj", "new\nline.prproj", `quo"te'.prproj`, "<img src=x onerror=alert(1)>.prproj", "bad\xff\xfeutf.prproj", "a&b=c#d%20e+f.prproj", "caf\xe9.prproj"}
	for _, n := range names {
		f.save(n)
		f.save(n)
	}
	f.do("POST", "/api/history/run", nil, 200)
	files := f.do("GET", fmt.Sprintf("/api/history/list?folder=%d", f.film), nil, 200)["files"].([]any)
	if len(files) != len(names) {
		t.Fatalf("%d files", len(files))
	}
	for _, x := range files {
		row := x.(map[string]any)
		p := fmt.Sprintf("/api/history/versions?folder=%d&key=%s", f.film, row["key"])
		h := f.do("GET", p, nil, 200)
		vs := h["versions"].([]any)
		if len(vs) != 1 || h["key"] != row["key"] {
			t.Errorf("%q: %d versions", row["name"], len(vs))
			continue
		}
		f.do("POST", "/api/history/restore", map[string]any{"id": vs[0].(map[string]any)["id"]}, 200)
		f.do("POST", "/api/history/remove", map[string]any{"folder": inoText(uint64(f.film)), "key": row["key"], "count": 1}, 200)
		if n := len(f.do("GET", p, nil, 200)["versions"].([]any)); n != 0 {
			t.Errorf("%q: %d versions after they were removed", row["name"], n)
		}
	}
	for _, bad := range []string{"", "!", "YS9i"} { // "a/b"
		f.do("GET", fmt.Sprintf("/api/history/versions?folder=%d&key=%s", f.film, bad), nil, 400)
	}
}

func TestRemoveOverHTTP(t *testing.T) {
	f := newHistoryFixture(t)
	f.on()
	for range 3 {
		f.save("Cut.prproj")
	}
	f.do("POST", "/api/history/run", nil, 200)
	body := map[string]any{"folder": inoText(uint64(f.film)), "key": nameKey("Cut.prproj"), "count": 3}
	f.do("GET", "/api/history/remove", nil, 405)
	f.do("POST", "/api/history/remove", body, http.StatusConflict)
	for k, v := range map[string]any{"folder": "1", "key": "YS9i", "count": 0} {
		b := maps.Clone(body)
		b["count"], b[k] = 2, v
		if k == "count" {
			b["count"] = v
		}
		f.do("POST", "/api/history/remove", b, 400)
	}
	body["count"] = 2
	if r := f.do("POST", "/api/history/remove", body, 200); r["count"].(float64) != 2 {
		t.Errorf("%v", r)
	}
	r := f.do("POST", "/api/history/run", nil, 200)
	if u := r["usage"].(map[string]any); u["versions"].(float64) != 0 || len(f.versions("Cut.prproj")) != 0 {
		t.Errorf("%v", u)
	}
	// The page of a file that is gone names the day on which its versions leave.
	f.save("Cut.prproj")
	f.do("POST", "/api/history/run", nil, 200)
	if st := f.m.Rename(f.ctx, f.film, "Cut.prproj", f.film, "x.prproj", 0, nil, nil); st != 0 {
		t.Fatal(st)
	}
	f.do("POST", "/api/history/run", nil, 200)
	h := f.do("GET", fmt.Sprintf("/api/history/versions?folder=%d&name=Cut.prproj", f.film), nil, 200)
	if h["live"] != false || h["leaves_at"].(float64)-h["gone_at"].(float64) != 90*24*3600*1000 {
		t.Errorf("%v", h)
	}
}

func TestATrashConfirmationNamesVersions(t *testing.T) {
	f := newHistoryFixture(t)
	f.on()
	f.save("Gone.prproj")
	f.save("clip.mov")
	for _, name := range []string{"Gone.prproj", "clip.mov"} {
		if st := f.m.Unlink(f.ctx, f.film, name); st != 0 {
			t.Fatal(st)
		}
	}
	var items []map[string]any
	for _, e := range f.list("") {
		items = append(items, map[string]any{"id": e["id"], "stamp": e["stamp"]})
	}
	if r := f.do("POST", "/api/trash/prepare", map[string]any{"items": items}, 200); r["count"].(float64) != 2 || r["versions"].(float64) != 1 {
		t.Errorf("%v", r)
	}
	if r := f.do("POST", "/api/trash/prepare", map[string]any{"all": true}, 200); r["versions"] != nil {
		t.Errorf("all of the trash: the history takes them first: %v", r)
	}
}

// F7 of the review: the time in a copy's name is that of the person.
func TestTheCopyHasTheTimeOfThePerson(t *testing.T) {
	f := newHistoryFixture(t)
	f.on()
	f.save("Cut.prproj")
	f.save("Cut.prproj")
	v := f.versions("Cut.prproj")[0].(map[string]any)
	saved := time.UnixMilli(int64(v["saved_at"].(float64)))
	for _, zone := range []int{-480, 0, 330} {
		r := f.do("POST", "/api/history/restore", map[string]any{"id": v["id"], "zone": zone}, 200)
		want := saved.In(time.FixedZone("", zone*60)).Format("2006-01-02 15.04")
		if !strings.Contains(r["restored_at"].(string), "(version "+want) {
			t.Errorf("zone %d: %v, want %s", zone, r["restored_at"], want)
		}
	}
	f.do("POST", "/api/history/restore", map[string]any{"id": v["id"], "zone": 100000}, 400)
	if z := f.do("GET", "/api/history", nil, 200)["zone"]; z == "" || z == nil {
		t.Error("the page does not know the server's zone")
	}
}

// Before the trash is emptied the passes go on until one says that nothing is
// left. A pass moves a limited number of versions, and the rest would be lost.
func TestTheTrashWaitsForTheLastPass(t *testing.T) {
	url := os.Getenv("JM_TEST_TRASH_MANAGER_REDIS")
	if url == "" {
		t.Skip("set JM_TEST_TRASH_MANAGER_REDIS to a disposable Redis database of its own")
	}
	dir := t.TempDir()
	passes, bin := filepath.Join(dir, "passes"), filepath.Join(dir, "helper")
	// A helper whose first two passes say "more". It ends with its stdin.
	if err := os.WriteFile(bin, []byte("#!/bin/sh\necho x >> "+passes+"\nmore=true\n[ $(wc -l < "+passes+") -lt 3 ] || more=false\n"+
		`echo "{\"reply\":{\"history\":{\"root\":5,\"trash_days\":7,\"moved\":100000,\"more\":$more}}}"`+"\ncat > /dev/null\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	trash := newVolumeTrash(url, nil)
	trash.run.Command = func() (string, []string, error) { return bin, nil, nil }
	k := newHistoryKeeper(trash, filepath.Join(dir, "state.json"), time.Now)
	k.st.Rules.Folders = []uint64{2}
	if err := k.beforeTrashChange(context.Background(), voltrash.HistoryRequest{TakeWaiting: true}, func(*voltrash.Entry) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(passes); strings.Count(string(b), "x") != 3 || k.st.Usage.Versions != 300000 {
		t.Errorf("the trash may go after %d passes of 3, %d versions", strings.Count(string(b), "x"), k.st.Usage.Versions)
	}
}

// The user went on without the history. That is one note, and no second one
// when the time of those hours in the trash is over.
func TestWhatWasEmptiedIsNotedOnce(t *testing.T) {
	now := time.Date(2026, 12, 23, 18, 10, 0, 0, time.Local)
	k := newHistoryKeeper(&volumeTrash{}, filepath.Join(t.TempDir(), "state.json"), func() time.Time { return now })
	k.st.Rules.Folders = []uint64{2}
	k.st.Good = now.UnixMilli()
	left, stays := voltrash.TrashHour(now.Add(-20*time.Hour)), voltrash.TrashHour(now.Add(-2*time.Hour))
	k.takeInLocked(&voltrash.HistoryReport{TrashDays: 1, WaitHours: map[string]int{left: 3, stays: 2}}, false, nil, now, now)
	k.emptied(3, func(hour string) bool { return hour == left })
	now = now.Add(6 * time.Hour)
	k.takeInLocked(&voltrash.HistoryReport{TrashDays: 1, WaitHours: map[string]int{stays: 2}}, false, nil, now, now)
	if n := k.st.Notes; len(n) != 1 || n[0].Kind != noteEmptied || n[0].N != 3 {
		t.Errorf("%+v", n)
	}
	now = now.Add(24 * time.Hour)
	k.takeInLocked(&voltrash.HistoryReport{TrashDays: 1}, false, nil, now, now)
	if n := k.st.Notes; len(n) < 2 || n[1].Kind != noteWaiting || n[1].N != 2 {
		t.Errorf("the others are lost: %+v", n)
	}
}

// Nothing is switched on: calls made by hand neither make the folder of the
// history nor take anything out of the trash.
func TestCallsByHandWithTheSwitchOff(t *testing.T) {
	f := newHistoryFixture(t)
	f.save("Cut.prproj")
	f.save("Cut.prproj")
	f.save("Gone.prproj")
	if st := f.m.Unlink(f.ctx, f.film, "Gone.prproj"); st != 0 {
		t.Fatal(st)
	}
	f.on() // only to learn the ids
	ids := map[string]any{}
	for _, name := range []string{"Cut.prproj", "Gone.prproj"} {
		ids[name] = f.versions(name)[0].(map[string]any)["id"]
	}
	s := f.do("GET", "/api/history", nil, 200)["settings"].(map[string]any)
	s["folders"] = []string{}
	f.do("PUT", "/api/history", s, 200)
	trash := len(f.list(""))
	for name, id := range ids {
		if vs := f.versions(name); len(vs) != 0 {
			t.Errorf("%s: %v", name, vs)
		}
		f.do("POST", "/api/history/restore", map[string]any{"id": id}, http.StatusNotFound)
		f.do("POST", "/api/history/remove", map[string]any{"folder": inoText(uint64(f.film)), "key": nameKey(name), "count": 1}, http.StatusConflict)
	}
	f.do("POST", "/api/history/run", nil, 200)
	f.do("POST", "/api/history/back", nil, http.StatusConflict)
	f.do("GET", fmt.Sprintf("/api/history/list?folder=%d", f.film), nil, 200)
	if f.redis().HExists(f.ctx, "d1", ".juicemount").Val() || len(f.list("")) != trash {
		t.Error("something was made or moved")
	}
}

// Two files share a list: each version has its name when it is not the page's.
func TestAVersionSaysWhichFileItWas(t *testing.T) {
	f := newHistoryFixture(t)
	f.on()
	for _, name := range []string{"a.txt", "a.txt.bak"} {
		f.save(name)
		f.save(name)
	}
	f.do("POST", "/api/history/run", nil, 200)
	names := map[any]string{}
	for _, x := range f.versions("a.txt") {
		v := x.(map[string]any)
		names[v["name"]] = f.do("POST", "/api/history/restore", map[string]any{"id": v["id"]}, 200)["restored_at"].(string)
	}
	if len(names) != 2 || !strings.HasSuffix(names[nil], ").txt") || !strings.HasSuffix(names["a.txt.bak"], ").txt.bak") {
		t.Errorf("%v", names)
	}
}
