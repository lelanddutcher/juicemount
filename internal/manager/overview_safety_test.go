package manager

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func intp(n int) *int { return &n }

func warnCodes(s SafetySection) []string {
	var out []string
	for _, w := range s.Warnings {
		out = append(out, w.Code)
	}
	return out
}

func hasCode(s SafetySection, code string) bool {
	for _, w := range s.Warnings {
		if w.Code == code {
			return true
		}
	}
	return false
}

func dumps(sized ...any) []bucketObject {
	var out []bucketObject
	for i := 0; i < len(sized); i += 2 {
		out = append(out, bucketObject{Key: "zpool/meta/" + sized[i].(string), Size: int64(sized[i+1].(int)), ETag: "e"})
	}
	return out
}

func TestJudgeMetaDumps(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	const at06, at09 = "dump-2026-12-16-060000.json.gz", "dump-2026-12-16-090000.json.gz"
	const mb = 1 << 20
	good := map[string]dumpFacts{}
	bad := func(names ...string) map[string]dumpFacts {
		m := map[string]dumpFacts{}
		for _, n := range names {
			m[n] = dumpFacts{Problem: dumpCut}
		}
		return m
	}
	cases := []struct {
		name   string
		objs   []bucketObject
		known  map[string]dumpFacts // a name not in it is usable
		status string
		age    time.Duration
		count  int
		codes  string
		says   string
	}{
		{"none", nil, good, metaBackupNone, 0, 0, "", ""},
		{"ignores other keys", dumps("readme", 1, "dump-bad.json.gz", 1, "dump-2026-12-16-110000.json.tmp", 1), good, metaBackupNone, 0, 0, "", ""},
		{"fresh newest wins", dumps(at06, 9, at09, 9, "dump-2026-12-01-000000.json.gz", 9), good, metaBackupOK, 3 * time.Hour, 3, "", ""},
		{"stale over 24 h", dumps("dump-2026-12-14-120000.json.gz", 9), good, metaBackupStale, 48 * time.Hour, 1, "", ""},
		{"exactly 24 h is ok", dumps("dump-2026-12-15-120000.json.gz", 9), good, metaBackupOK, 24 * time.Hour, 1, "", ""},
		{"only one, from the future", dumps("dump-2099-01-01-000000.json.gz", 9), good, metaBackupNone, 0, 0, "meta_backup_future", "Do not restore from it"},
		{"future beside a good one", dumps(at09, 9, "dump-2099-01-01-000000.json.gz", 9), good, metaBackupSuspect, 3 * time.Hour, 1, "meta_backup_future", "dump-2099-01-01-000000.json.gz"},
		{"a clock 30 min behind is no future", dumps("dump-2026-12-16-123000.json.gz", 9), good, metaBackupOK, 0, 1, "", ""},
		{"newest cut, older good", dumps(at06, 9, at09, 9), bad(at09), metaBackupBad, 3 * time.Hour, 2, "meta_backup_bad", "The newest one that can be used is " + at06},
		{"both cut", dumps(at06, 9, at09, 9), bad(at06, at09), metaBackupBad, 3 * time.Hour, 2, "meta_backup_bad", "The 1 before it cannot be used either"},
		{"the only one is cut", dumps(at09, 9), bad(at09), metaBackupBad, 3 * time.Hour, 1, "meta_backup_bad", "There is no older one"},
		{"much smaller", dumps(at06, 80*mb, at09, 3*mb), good, metaBackupSuspect, 3 * time.Hour, 2, "meta_backup_small", "3.0 MB, before: 80.0 MB"},
		{"still smaller than two days ago", dumps("dump-2026-12-14-100000.json.gz", 80*mb, at06, 3*mb, at09, 3*mb), good, metaBackupSuspect, 3 * time.Hour, 3, "meta_backup_small", ""},
		{"smaller since a week", dumps("dump-2026-12-09-100000.json.gz", 80*mb, at06, 3*mb, at09, 3*mb), good, metaBackupOK, 3 * time.Hour, 3, "", ""},
		{"a bit smaller", dumps(at06, 80*mb, at09, 41*mb), good, metaBackupOK, 3 * time.Hour, 2, "", ""},
		{"small volumes jump", dumps(at06, 9000, at09, 900), good, metaBackupOK, 3 * time.Hour, 2, "", ""},
	}
	for _, c := range cases {
		got, need := judgeMetaDumps(c.objs, now, func(o bucketObject) (dumpFacts, bool) {
			return c.known[strings.TrimPrefix(o.Key, "zpool/meta/")], true
		})
		var codes, text []string
		for _, n := range got.notes {
			codes, text = append(codes, n.Code), append(text, n.Message)
		}
		if got.Status != c.status || got.Count != c.count || time.Duration(got.AgeSeconds)*time.Second != c.age ||
			strings.Join(codes, ",") != c.codes || !strings.Contains(strings.Join(text, "\n"), c.says) || need != nil {
			t.Errorf("%s: got %+v need %v; want status %s age %v count %d codes %q saying %q", c.name, got, need, c.status, c.age, c.count, c.codes, c.says)
		}
	}
	// Nothing read yet: the newest is asked for and never shown as ok.
	got, need := judgeMetaDumps(dumps(at06, 9, at09, 9), now, func(bucketObject) (dumpFacts, bool) { return dumpFacts{}, false })
	if got.Status != metaBackupChecking || need == nil || !strings.HasSuffix(need.Key, at09) {
		t.Errorf("unread dump: %+v, need %v", got, need)
	}
}

func TestBuildSafetyWarnings(t *testing.T) {
	ok := MetaBackupSection{Status: metaBackupOK, AgeSeconds: 3600, Count: 2}
	// Healthy: no warnings, and the slice is non-nil so JSON is [] not null.
	s := buildSafety(VolumeStatusSection{TrashDays: intp(7)}, ok, blockVersionsOn, "enforce", "cfg", "")
	if len(s.Warnings) != 0 || s.Warnings == nil {
		t.Fatalf("healthy volume produced warnings: %+v", s.Warnings)
	}

	s = buildSafety(VolumeStatusSection{TrashDays: intp(0)}, MetaBackupSection{Status: metaBackupNone}, blockVersionsOff, "passthrough", "cfg", "state.json is damaged")
	for _, want := range []string{"state_corrupt", "meta_backup_none", "block_versions_off", "trash_off", "proxy_passthrough"} {
		if !hasCode(s, want) {
			t.Errorf("missing warning %s in %v", want, warnCodes(s))
		}
	}
	if s.Warnings[0].Level != safetyCritical {
		t.Errorf("state_corrupt should be critical first, got %+v", s.Warnings[0])
	}

	s = buildSafety(VolumeStatusSection{}, MetaBackupSection{Status: metaBackupStale, AgeSeconds: 30 * 3600}, blockVersionsUnknown, "", "proxy-start", "")
	if !hasCode(s, "meta_backup_stale") || !hasCode(s, "proxy_mode_unset") || hasCode(s, "trash_off") {
		t.Errorf("stale / unset mode / unknown trash: %v", warnCodes(s))
	}
	if !strings.Contains(s.Warnings[0].Message, "30 h") {
		t.Errorf("stale message should say the age: %q", s.Warnings[0].Message)
	}
	// An old dump that is also bad or suspect: both are said.
	for _, status := range []string{metaBackupBad, metaBackupSuspect} {
		if s := buildSafety(VolumeStatusSection{}, MetaBackupSection{Status: status, AgeSeconds: 30 * 3600}, blockVersionsOn, "enforce", "cfg", ""); !hasCode(s, "meta_backup_stale") {
			t.Errorf("an old dump that is %s: %v", status, warnCodes(s))
		}
	}

	// A whole dump of another volume with the same name.
	mine := ok
	mine.volumeUUID = "aaaa"
	if s := buildSafety(VolumeStatusSection{uuid: "aaaa"}, mine, blockVersionsOn, "enforce", "cfg", ""); s.MetaBackup.Status != metaBackupOK || len(s.Warnings) != 0 {
		t.Errorf("own dump: %+v", s)
	}
	if s := buildSafety(VolumeStatusSection{uuid: "bbbb"}, mine, blockVersionsOn, "enforce", "cfg", ""); s.MetaBackup.Status != metaBackupBad || !hasCode(s, "meta_backup_bad") {
		t.Errorf("dump of another volume: %+v", s)
	}

	// Unknown trash days is not "trash off".
	s = buildSafety(VolumeStatusSection{}, ok, blockVersionsOn, "observe", "cfg", "")
	if len(s.Warnings) != 0 {
		t.Errorf("unknown trash / observe mode warned: %v", warnCodes(s))
	}
}

func TestParseJuicefsStatusTrashDays(t *testing.T) {
	off := parseJuicefsStatusJSON([]byte(`{"Setting":{"Name":"zpool","TrashDays":0},"Sessions":[]}`))
	if off.TrashDays == nil || *off.TrashDays != 0 {
		t.Fatalf("TrashDays 0 not read as 0: %+v", off.TrashDays)
	}
	on := parseJuicefsStatusJSON([]byte(`{"Setting":{"Name":"zpool","TrashDays":7}}`))
	if on.TrashDays == nil || *on.TrashDays != 7 {
		t.Fatalf("TrashDays 7: %+v", on.TrashDays)
	}
	absent := parseJuicefsStatusJSON([]byte(`{"Setting":{"Name":"zpool"}}`))
	if absent.TrashDays != nil {
		t.Fatalf("absent TrashDays must stay nil (unknown), got %d", *absent.TrashDays)
	}
}

// listBucketKeys is listBucketObjects without the sizes.
func listBucketKeys(ctx context.Context, client *http.Client, bucketURL, prefix, ak, sk string) ([]string, error) {
	objs, err := listBucketObjects(ctx, client, bucketURL, prefix, ak, sk)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(objs))
	for _, o := range objs {
		keys = append(keys, o.Key)
	}
	return keys, nil
}

func TestListBucketKeysSignedAndPaged(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			http.Error(w, "unsigned", 403)
			return
		}
		if r.URL.Path != "/zpool" || r.URL.Query().Get("prefix") != "zpool/meta/" || r.URL.Query().Get("list-type") != "2" {
			http.Error(w, "bad request "+r.URL.String(), 400)
			return
		}
		if r.URL.Query().Get("continuation-token") == "" {
			fmt.Fprint(w, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t2</NextContinuationToken><Contents><Key>zpool/meta/dump-2026-12-16-060000.json.gz</Key></Contents></ListBucketResult>`)
			return
		}
		fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>zpool/meta/dump-2026-12-16-090000.json.gz</Key></Contents></ListBucketResult>`)
	}))
	defer srv.Close()
	keys, err := listBucketKeys(context.Background(), srv.Client(), srv.URL+"/zpool", "zpool/meta/", "ak", "sk")
	if err != nil || len(keys) != 2 || calls != 2 {
		t.Fatalf("keys=%v err=%v calls=%d", keys, err, calls)
	}
}

func TestListBucketKeysRefused(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(403)
		fmt.Fprint(w, `<Error><Code>AccessDenied</Code></Error>`)
	}))
	defer srv.Close()
	_, err := listBucketKeys(context.Background(), srv.Client(), srv.URL+"/zpool", "zpool/meta/", "ak", "sk")
	if err == nil || !strings.Contains(err.Error(), "AccessDenied") {
		t.Fatalf("err = %v", err)
	}
}

func TestMetaBackupProbeUnconfiguredAndCached(t *testing.T) {
	got := metaBackupProbe("", "zpool", "", "", time.Now)(context.Background())
	if got.Status != metaBackupUnknown {
		t.Fatalf("unconfigured: %+v", got)
	}

	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clock := now
	var calls int
	srv := dumpServer(func(w http.ResponseWriter) {
		calls++
		fmt.Fprint(w, oneDumpListing)
	})
	defer srv.Close()
	probe := metaBackupProbe(srv.URL+"/zpool", "zpool", "ak", "sk", func() time.Time { return clock })
	first := probe(context.Background())
	if first.Status != metaBackupOK || first.AgeSeconds != 2*3600 {
		t.Fatalf("first: %+v", first)
	}
	clock = now.Add(30 * time.Second)
	probe(context.Background())
	if calls != 1 {
		t.Fatalf("listing repeated within the cache window: %d calls", calls)
	}
	// Past the cache window it lists again; 25 h on the same dump reads stale.
	clock = now.Add(23 * time.Hour)
	if got := probe(context.Background()); got.Status != metaBackupStale || calls != 2 {
		t.Fatalf("after window: %+v calls=%d", got, calls)
	}
}

// The aggregator joins the probes with the Manager's own state warning.
func TestCollectOverviewSafety(t *testing.T) {
	mgr := NewJobManager("/dev/null", RunSyncSpec{Mode: ModeEmbedded, FUSEMount: "/mnt/juicefs"})
	mgr.stateWarning = "state file x is not valid JSON"
	src := &overviewSource{
		mgr: mgr,
		probeVolume: func(context.Context) VolumeStatusSection {
			return VolumeStatusSection{Name: "zpool", TrashDays: intp(0)}
		},
		probeRedis: func(context.Context) RedisStatusSection { return RedisStatusSection{Reachable: true} },
		probeMinIO: func(context.Context) MinIOStatusSection { return MinIOStatusSection{Reachable: true} },
		probeJobs:  func(context.Context) RecentJobsSection { return RecentJobsSection{} },
		probeMetaBackup: func(context.Context) MetaBackupSection {
			return MetaBackupSection{Status: metaBackupNone}
		},
		probeMode: func(context.Context) (string, error) { return "passthrough", nil },
	}
	snap := src.collectOverview(context.Background())
	for _, want := range []string{"state_corrupt", "meta_backup_none", "trash_off", "proxy_passthrough"} {
		if !hasCode(snap.Safety, want) {
			t.Errorf("missing %s in %v", want, warnCodes(snap.Safety))
		}
	}
	if snap.Safety.ProxyMode != "passthrough" || snap.Safety.ProxyModeSource != "cfg" {
		t.Errorf("proxy mode: %+v", snap.Safety)
	}

	// No probes configured: unknown, never a crash and never a false "none".
	bare := (&overviewSource{
		probeVolume: src.probeVolume, probeRedis: src.probeRedis, probeMinIO: src.probeMinIO, probeJobs: src.probeJobs,
	}).collectOverview(context.Background())
	if bare.Safety.MetaBackup.Status != metaBackupUnknown || hasCode(bare.Safety, "meta_backup_none") {
		t.Errorf("bare: %+v", bare.Safety)
	}
}

// dumpServer answers a listing with listing() and any object with testDump.
func dumpServer(listing func(w http.ResponseWriter)) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/meta/dump-") {
			w.Write(testDump)
			return
		}
		listing(w)
	}))
}

// The newest dump is on the LAST page (keys come oldest first). A listing the
// Manager cannot finish must read "unknown", never "stale" from an old key.
func TestListBucketKeysTruncatedPastCapIsAnError(t *testing.T) {
	var pages int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pages++
		if got := r.URL.Query().Get("prefix"); got != "zpool/meta/dump-" {
			http.Error(w, "prefix "+got, 400)
			return
		}
		// Always another page; every page holds an OLD dump.
		fmt.Fprintf(w, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t%d</NextContinuationToken><Contents><Key>zpool/meta/dump-2020-01-01-%06d.json.gz</Key></Contents></ListBucketResult>`, pages, pages)
	}))
	defer srv.Close()
	keys, err := listBucketKeys(context.Background(), srv.Client(), srv.URL+"/zpool", "zpool/meta/dump-", "ak", "sk")
	if err == nil || keys != nil || err != errTooManyBackups {
		t.Fatalf("keys=%v err=%v, want errTooManyBackups", keys, err)
	}
	if pages != metaBackupMaxPages {
		t.Errorf("pages = %d, want the cap %d", pages, metaBackupMaxPages)
	}

	got := metaBackupProbe(srv.URL+"/zpool", "zpool", "ak", "sk", time.Now)(context.Background())
	if got.Status != metaBackupUnknown || !strings.Contains(got.Detail, "too many metadata backup files") {
		t.Fatalf("probe = %+v, want unknown with the too-many message", got)
	}
}

func TestListBucketKeysTruncatedWithoutTokenIsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>a</Key></Contents></ListBucketResult>`)
	}))
	defer srv.Close()
	if _, err := listBucketKeys(context.Background(), srv.Client(), srv.URL+"/zpool", "p", "ak", "sk"); err == nil {
		t.Fatal("a truncated listing with no token must be an error")
	}
}

func TestListBucketKeysOversizedPage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `<ListBucketResult>`)
		chunk := strings.Repeat(" ", 1<<20)
		for i := 0; i < 5; i++ {
			fmt.Fprint(w, chunk)
		}
		fmt.Fprint(w, `</ListBucketResult>`)
	}))
	defer srv.Close()
	_, err := listBucketKeys(context.Background(), srv.Client(), srv.URL+"/zpool", "p", "ak", "sk")
	if err == nil || !strings.Contains(err.Error(), "larger than") {
		t.Fatalf("err = %v", err)
	}
}

var oneDumpListing = fmt.Sprintf(`<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>zpool/meta/dump-2026-12-16-100000.json.gz</Key><Size>%d</Size></Contents></ListBucketResult>`, len(testDump))

// Concurrent Overview polls share one request.
func TestMetaBackupProbeSharesOneRequest(t *testing.T) {
	var calls int32
	release := make(chan struct{})
	srv := dumpServer(func(w http.ResponseWriter) {
		atomic.AddInt32(&calls, 1)
		<-release
		fmt.Fprint(w, oneDumpListing)
	})
	defer srv.Close()
	clock := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	probe := metaBackupProbe(srv.URL+"/zpool", "zpool", "ak", "sk", func() time.Time { return clock })

	var wg sync.WaitGroup
	results := make([]MetaBackupSection, 5)
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = probe(context.Background())
		}(i)
	}
	time.Sleep(150 * time.Millisecond) // all five are waiting on the one listing
	close(release)
	wg.Wait()
	if n := atomic.LoadInt32(&calls); n != 1 {
		t.Fatalf("object store requests = %d, want 1", n)
	}
	for i, r := range results {
		if r.Status != metaBackupOK || r.AgeSeconds != 2*3600 {
			t.Errorf("caller %d: %+v", i, r)
		}
	}
}

// A caller whose context ends while the listing is slow returns at once; the
// listing carries on for the others and fills the cache.
func TestMetaBackupProbeCallerCancelReturnsPromptly(t *testing.T) {
	release := make(chan struct{})
	srv := dumpServer(func(w http.ResponseWriter) {
		<-release
		fmt.Fprint(w, oneDumpListing)
	})
	defer srv.Close()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	clock := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	probe := metaBackupProbe(srv.URL+"/zpool", "zpool", "ak", "sk", func() time.Time { return clock })

	// The leader and a waiter both give up early.
	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
		start := time.Now()
		got := probe(ctx)
		cancel()
		if d := time.Since(start); d > time.Second {
			t.Fatalf("caller %d waited %v for a slow listing", i, d)
		}
		if got.Status != metaBackupUnknown {
			t.Fatalf("caller %d: %+v", i, got)
		}
	}
	// The slow listing then finishes and the next caller gets its answer.
	close(release)
	deadline := time.Now().Add(3 * time.Second)
	for {
		got := probe(context.Background())
		if got.Status == metaBackupOK {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("never became ok: %+v", got)
		}
	}
}

// A failing object store is asked once per negative-cache window, not once per
// poll.
func TestMetaBackupProbeNegativeCache(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		http.Error(w, "boom", 500)
	}))
	defer srv.Close()
	var mu sync.Mutex
	clock := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	now := func() time.Time { mu.Lock(); defer mu.Unlock(); return clock }
	probe := metaBackupProbe(srv.URL+"/zpool", "zpool", "ak", "sk", now)
	for i := 0; i < 5; i++ {
		if got := probe(context.Background()); got.Status != metaBackupUnknown {
			t.Fatalf("call %d: %+v", i, got)
		}
	}
	if n := atomic.LoadInt32(&calls); n != 1 {
		t.Fatalf("requests after 5 back-to-back polls = %d, want 1", n)
	}
	mu.Lock()
	clock = clock.Add(metaBackupNegativeTTL + time.Second)
	mu.Unlock()
	probe(context.Background())
	if n := atomic.LoadInt32(&calls); n != 2 {
		t.Fatalf("requests after the window = %d, want 2", n)
	}
}

// A dump dated after this clock (a clock that stepped back) never shows a
// negative age, on the first answer or from the cache.
func TestMetaBackupProbeCacheHitClampsNegativeAge(t *testing.T) {
	srv := dumpServer(func(w http.ResponseWriter) {
		fmt.Fprint(w, strings.Replace(oneDumpListing, "100000", "130000", 1))
	})
	defer srv.Close()
	clock := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	probe := metaBackupProbe(srv.URL+"/zpool", "zpool", "ak", "sk", func() time.Time { return clock })
	for i := 0; i < 2; i++ { // miss, then hit
		got := probe(context.Background())
		if got.Status != metaBackupOK || got.AgeSeconds != 0 {
			t.Fatalf("call %d: %+v, want ok with age 0", i, got)
		}
	}
}

// The page must show each state of the backup in words, never as a plain age.
func TestSafetyCardShowsEveryState(t *testing.T) {
	js, err := os.ReadFile("static/app.js")
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []string{metaBackupStale, metaBackupChecking, metaBackupSuspect, metaBackupBad} {
		words := regexp.MustCompile(status + `: '([^']+)'`).FindSubmatch(js)
		if words == nil || (status == metaBackupBad && string(words[1]) != "CANNOT BE USED") {
			t.Errorf("app.js has no words for the state %q", status)
		}
	}
	html, err := os.ReadFile("static/index.html")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(js), "setField(card, 'block_versions'") || !strings.Contains(string(html), `data-field="block_versions"`) {
		t.Error("the page does not show whether old versions of blocks are kept")
	}
}
