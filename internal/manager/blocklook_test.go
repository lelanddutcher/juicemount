package manager

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// lookAt is a looker for b with a clock the test moves. 2026-11-13 is a day
// after the last change in manyBlocks.
func lookAt(t *testing.T, h http.Handler, dir string, clock *time.Time) *blockLooker {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	if clock.IsZero() {
		*clock = time.Date(2026, 11, 13, 14, 0, 0, 0, time.UTC)
	}
	l := newBlockLooker(srv.URL+"/zpool", "zpool", "ak", "sk", "", filepath.Join(dir, "state.json"), func() time.Time { return *clock })
	return l
}

func note(s BlockLookSection, code string) *SafetyWarning {
	for i := range s.notes {
		if s.notes[i].Code == code {
			return &s.notes[i]
		}
	}
	return nil
}

func TestBlockLookFindsAndRemembers(t *testing.T) {
	dir := t.TempDir()
	var clock time.Time
	l := lookAt(t, &versionedBucket{days: 8, entries: manyBlocks()}, dir, &clock)
	if s := l.section(); s.Status != blockLookNone || len(s.notes) != 0 {
		t.Fatalf("before the first look: %+v", s)
	}
	l.look(context.Background())
	check := func(l *blockLooker) {
		t.Helper()
		s := l.section()
		w := note(s, "blocks_overwritten")
		if s.Status != blockLookDone || s.Blocks != 6 || s.Overwritten != 2 || w == nil || w.Level != safetyCritical || w.Link != restoreGuideURL {
			t.Fatalf("%+v", s)
		}
		for _, want := range []string{"2 stored blocks were written over between 2026-11-11 10:00 and 2026-11-12 10:00 UTC",
			"until 2026-11-19 (for the last ones until 2026-11-20)", "changes nothing by itself", "The files could not be looked up"} {
			if !strings.Contains(w.Message, want) {
				t.Errorf("the warning lacks %q: %s", want, w.Message)
			}
		}
	}
	check(l)
	// Another Manager on the same state folder: a restart.
	clock = clock.Add(time.Minute)
	again := lookAt(t, http.NotFoundHandler(), dir, &clock)
	check(again)
	if want := time.Date(2026, 11, 15, 1, 0, 0, 0, time.UTC); !again.next().Equal(want) {
		t.Errorf("next look %v", again.next())
	}
	// A look that fails keeps the result and says so.
	again.look(context.Background())
	check2 := again.section()
	if check2.Status != blockLookFailed || check2.Overwritten != 2 || note(check2, "blocks_overwritten") == nil || note(check2, "block_look_failed") == nil {
		t.Errorf("after a failed look: %+v", check2)
	}
	if fi, err := os.Stat(filepath.Join(dir, "block-look.json")); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("the state file: %v %v", fi, err)
	}
}

// A block that is sent twice after a lost connection is right.
func TestBlockLookIgnoresBlocksSentTwice(t *testing.T) {
	b := &versionedBucket{days: 8}
	for i := range 1000 {
		key := fmt.Sprintf("c/%04d_0_4", i)
		b.entries = append(b.entries, version(key, fmt.Sprintf("n%d", i), good, "11T10"), version(key, fmt.Sprintf("o%d", i), good, "10T10"))
	}
	var clock time.Time
	l := lookAt(t, b, t.TempDir(), &clock)
	l.look(context.Background())
	if s := l.section(); s.Status != blockLookDone || s.Blocks != 1000 || s.Overwritten != 0 || len(s.notes) != 0 || l.st.Result.Resent != 1000 {
		t.Fatalf("%+v %+v", s, l.st.Result)
	}
}

// 8 days after a block was written over, its first content leaves. The version
// that a restore made then looks like a new overwriting.
func TestBlockLookAfterRestore(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("JM_STATE_FILE", filepath.Join(dir, "state.json"))
	b := &versionedBucket{days: 8, entries: []string{version("c/6_0_4", "f2", bad1, "11T10"), version("c/6_0_4", "f1", good, "10T10")}}
	clock := time.Now().Add(-time.Hour)
	l := lookAt(t, b, dir, &clock)
	l.look(context.Background())
	if l.section().Overwritten != 1 {
		t.Fatalf("%+v", l.section())
	}
	if code, out, errs := runBlocks(t, b, "restore", "--apply", "--before", "2026-11-10T12:00:00Z"); code != 0 || errs != "" {
		t.Fatalf("restore: %d %s%s", code, out, errs)
	}
	// The card does not wait for the next night.
	clock = time.Now()
	if wait := l.next().Sub(clock); wait > blockLookAfterRestore {
		t.Errorf("the next look comes %v after the restore", wait)
	}
	for _, step := range []string{"restored", "the first content has left"} {
		l.look(context.Background())
		if s := l.section(); s.Overwritten != 0 || len(s.notes) != 0 || l.st.Result.Back != 1 {
			t.Errorf("%s: %+v %+v", step, s, l.st.Result)
		}
		if code, out, _ := runBlocks(t, b, "check"); code != 0 || !strings.Contains(out, "0 overwritten, 1 brought back") {
			t.Errorf("%s: check: %d %s", step, code, out)
		}
		b.entries = slices.DeleteFunc(b.entries, func(e string) bool { return strings.Contains(e, " f1 ") })
	}
	// Written over once more after the restore: that is news.
	b.entries = slices.Insert(b.entries, 0, version("c/6_0_4", "f9", bad2, "21T10"))
	l.look(context.Background())
	if s := l.section(); s.Overwritten != 1 || !strings.Contains(note(s, "blocks_overwritten").Message, "was written over on 2026-11-21 10:00 UTC") {
		t.Errorf("written over again: %+v", s)
	}
	// A restore can still undo the last one.
	if code, out, _ := runBlocks(t, b, "restore", "--before", "2026-11-12T10:00:00Z"); !strings.Contains(out, "would put back the content of 2026-11-11") {
		t.Errorf("undo: %d %s", code, out)
	}
}

func TestBlockLookTimes(t *testing.T) {
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Skip(err)
	}
	at := func(s string) time.Time {
		v, err := time.ParseInLocation("2006-01-02 15:04", s, berlin)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	ms := func(s string) int64 {
		if s == "" {
			return 0
		}
		return at(s).UnixMilli()
	}
	for _, c := range []struct {
		name, start, began, ended, failed string
		want                              string
	}{
		{"never looked", "2026-12-01 14:00", "", "", "", "2026-12-01 14:10"},
		{"looked in the afternoon", "2026-12-01 13:00", "2026-12-01 14:10", "2026-12-01 14:12", "", "2026-12-03 01:00"},
		{"looked in the morning", "2026-12-01 09:00", "2026-12-01 09:10", "2026-12-01 09:12", "", "2026-12-02 01:00"},
		{"looked in the night", "2026-12-01 13:00", "2026-12-02 01:00", "2026-12-02 01:20", "", "2026-12-03 01:00"},
		{"restarted soon after a look", "2026-12-02 01:30", "2026-12-02 01:00", "2026-12-02 01:20", "", "2026-12-03 01:00"},
		{"was off for days", "2026-12-09 14:00", "2026-12-02 01:00", "2026-12-02 01:20", "", "2026-12-09 14:10"},
		{"restarted in the middle of a look", "2026-12-02 01:05", "2026-12-02 01:00", "", "", "2026-12-02 02:00"},
		{"failed", "2026-12-01 13:00", "2026-12-02 01:00", "2026-12-02 01:20", "no answer", "2026-12-02 02:20"},
		{"the clock was ahead", "2026-12-01 14:00", "2027-12-02 01:00", "2027-12-02 01:20", "", "2026-12-01 14:10"},
	} {
		clock := at(c.start)
		l := newBlockLooker("http://x/zpool", "zpool", "ak", "sk", "", "", func() time.Time { return clock })
		l.st = blockLookState{Started: ms(c.began), Ended: ms(c.ended), Error: c.failed}
		if last := time.UnixMilli(max(ms(c.began), ms(c.ended))).In(berlin); last.After(clock) && c.name != "the clock was ahead" {
			clock = last
		}
		if got := l.next(); !got.Equal(at(c.want)) {
			t.Errorf("%s: %v, want %s", c.name, got, c.want)
		}
	}
}

// What the card gets in each state.
func TestBlockLookCardStates(t *testing.T) {
	now := time.Date(2026, 12, 23, 14, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) int64 { return now.Add(-d).UnixMilli() }
	result := func(age time.Duration, n int) *blockLookResult {
		r := &blockLookResult{At: ago(age), blockCounts: blockCounts{Blocks: 1000}, Overwritten: n, KeepDays: 8}
		if n > 0 {
			r.First, r.Last, r.Files, r.FileCount = ago(50*time.Hour), ago(50*time.Hour), []string{"/data/Film A/day 2/A001_C004.mov", "/data/Film A/day 2/A001_C005.mov", "/shared/Music/theme final.wav (in the trash)"}, 3
		}
		return r
	}
	many := result(time.Hour, 3)
	many.FileCount = 30
	for _, c := range []struct {
		name      string
		unset     bool
		st        blockLookState
		running   bool
		encrypted bool
		status    string
		codes     string // code:level
		says      string
	}{
		{name: "no key", unset: true, status: blockLookNoSetup},
		{name: "never", status: blockLookNone},
		{name: "first look runs", running: true, st: blockLookState{Started: ago(time.Minute)}, status: blockLookNone},
		{name: "nothing found", st: blockLookState{Started: ago(3 * time.Hour), Ended: ago(3 * time.Hour), Result: result(3*time.Hour, 0)}, status: blockLookDone},
		{name: "found", st: blockLookState{Started: ago(time.Hour), Ended: ago(time.Hour), Result: result(time.Hour, 3)}, status: blockLookDone,
			codes: "blocks_overwritten:critical", says: "on 2026-12-21 12:00 UTC. A file that uses them can read wrong. The content from before can be brought back until 2026-12-29. After that it is gone for good."},
		{name: "found, many files", st: blockLookState{Started: ago(time.Hour), Ended: ago(time.Hour), Result: many}, status: blockLookDone,
			codes: "blocks_overwritten:critical", says: "30 files use them. The first 3:"},
		{name: "found on an encrypted volume", encrypted: true, st: blockLookState{Started: ago(time.Hour), Ended: ago(time.Hour), Result: result(time.Hour, 3)}, status: blockLookDone,
			codes: "blocks_overwritten:warn", says: "This volume is encrypted"},
		{name: "found, and since then no look worked", st: blockLookState{Started: ago(time.Hour), Ended: ago(time.Hour), Error: "no answer", Result: &blockLookResult{At: ago(20 * 24 * time.Hour), Overwritten: 1, First: ago(21 * 24 * time.Hour), Last: ago(21 * 24 * time.Hour), KeepDays: 8, FilesNote: "No file uses these blocks now."}},
			status: blockLookFailed, codes: "blocks_overwritten:critical block_look_failed:warn", says: "could be brought back until 2026-12-10"},
		{name: "failed once", st: blockLookState{Started: ago(time.Minute), Ended: ago(time.Minute), Error: "no answer", Result: result(25*time.Hour, 0)}, status: blockLookFailed,
			codes: "block_look_failed:info", says: "failed: no answer. The Manager tries again every hour. The last one that finished was 25 h 0 min ago."},
		{name: "failed, never worked", st: blockLookState{Started: ago(time.Minute), Ended: ago(time.Minute), Error: "no answer"}, status: blockLookFailed, codes: "block_look_failed:warn"},
		{name: "old", st: blockLookState{Started: ago(100 * time.Hour), Ended: ago(100 * time.Hour), Result: result(100*time.Hour, 0)}, status: blockLookDone, codes: "block_look_old:warn", says: "4 d 4 h ago"},
		{name: "versions off", st: blockLookState{Started: ago(time.Minute), Ended: ago(time.Minute), Off: true}, status: blockLookOff},
	} {
		key := "sk"
		if c.unset {
			key = ""
		}
		l := newBlockLooker("http://x/zpool", "zpool", "ak", key, "", "", func() time.Time { return now })
		l.st, l.running = c.st, c.running
		s := SafetySection{}
		s.addBlockLook(l.section(), c.encrypted)
		var codes, text []string
		for _, w := range s.Warnings {
			codes, text = append(codes, w.Code+":"+w.Level), append(text, w.Message)
		}
		if s.BlockLook.Status != c.status || s.BlockLook.Running != c.running || strings.Join(codes, " ") != c.codes || !strings.Contains(strings.Join(text, "\n"), c.says) {
			t.Errorf("%s: %+v\n%s", c.name, s.BlockLook, text)
		}
		if out := os.Getenv("JM_CARD_STATES"); out != "" { // for pictures of the card
			b, _ := json.Marshal(s)
			os.WriteFile(filepath.Join(out, strings.ReplaceAll(strings.ReplaceAll(c.name, ",", ""), " ", "-")+".json"), b, 0o644)
		}
	}
}

// One lost page does not end a look; no right to list does, at once.
func TestBlockLookPageThatIsLost(t *testing.T) {
	defer func(d time.Duration) { blockListRetry = d }(blockListRetry)
	blockListRetry = time.Millisecond
	b := &versionedBucket{days: 8, entries: manyBlocks()}
	lists, code := 0, 503
	var clock time.Time
	l := lookAt(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("versions") {
			if lists++; lists%2 == 0 || code == 403 {
				w.WriteHeader(code)
				return
			}
		}
		b.ServeHTTP(w, r)
	}), t.TempDir(), &clock)
	l.look(context.Background())
	if s := l.section(); s.Status != blockLookDone || s.Blocks != 6 || s.Overwritten != 2 {
		t.Errorf("every second page lost once: %+v", s)
	}
	lists, code = 0, 403
	l.look(context.Background())
	if s := l.section(); s.Status != blockLookFailed || lists != 1 {
		t.Errorf("refused: %+v after %d requests", s, lists)
	}
}

func TestBlockLookOneAtATimeAndOff(t *testing.T) {
	b := &versionedBucket{off: true}
	var clock time.Time
	l := lookAt(t, b, t.TempDir(), &clock)
	l.look(context.Background())
	if s := l.section(); s.Status != blockLookOff || s.NextAt != clock.Add(blockLookRetry).UnixMilli() {
		t.Errorf("versions off: %+v", s)
	}
	l.running = true
	before := l.st
	l.look(context.Background())
	if l.st != before || !l.running {
		t.Error("a second look started beside the first")
	}
	// A look that a stop cut off is no failure.
	l.running = false
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	l.look(ctx)
	if l.st.Error != "" || l.st.Ended != 0 {
		t.Errorf("cut off: %+v", l.st)
	}
}

// The Overview carries the look, and `juicefs status` says if the volume is
// encrypted.
func TestOverviewHasBlockLook(t *testing.T) {
	for key, level := range map[string]string{``: safetyCritical, `,"EncryptKey":"removed"`: safetyWarn} {
		src := &overviewSource{
			probeVolume: func(context.Context) VolumeStatusSection {
				return parseJuicefsStatusJSON([]byte(`{"Setting":{"Name":"zpool","TrashDays":7` + key + `}}`))
			},
			probeRedis: func(context.Context) RedisStatusSection { return RedisStatusSection{} },
			probeMinIO: func(context.Context) MinIOStatusSection { return MinIOStatusSection{} },
			probeJobs:  func(context.Context) RecentJobsSection { return RecentJobsSection{} },
			blockLook: func() BlockLookSection {
				return BlockLookSection{Status: blockLookDone, Overwritten: 1, notes: []SafetyWarning{{Code: "blocks_overwritten", Level: safetyCritical}}}
			},
		}
		s := src.collectOverview(context.Background()).Safety
		i := slices.IndexFunc(s.Warnings, func(w SafetyWarning) bool { return w.Code == "blocks_overwritten" })
		if s.BlockLook == nil || s.BlockLook.Overwritten != 1 || i < 0 || s.Warnings[i].Level != level {
			t.Errorf("%q: %+v", key, s)
		}
	}
}
