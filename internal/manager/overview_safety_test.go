package manager

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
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

func TestMetaBackupFromKeys(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name   string
		keys   []string
		status string
		age    time.Duration
		count  int
	}{
		{"none", nil, metaBackupNone, 0, 0},
		{"ignores other keys", []string{"zpool/meta/readme", "zpool/meta/dump-bad.json.gz", "zpool/meta/dump-2026-12-16-110000.json.tmp"}, metaBackupNone, 0, 0},
		{"fresh newest wins", []string{"zpool/meta/dump-2026-12-16-060000.json.gz", "zpool/meta/dump-2026-12-16-090000.json.gz", "zpool/meta/dump-2026-12-01-000000.json.gz"}, metaBackupOK, 3 * time.Hour, 3},
		{"stale over 24 h", []string{"zpool/meta/dump-2026-12-14-120000.json.gz"}, metaBackupStale, 48 * time.Hour, 1},
		{"exactly 24 h is ok", []string{"zpool/meta/dump-2026-12-15-120000.json.gz"}, metaBackupOK, 24 * time.Hour, 1},
	}
	for _, c := range cases {
		got := metaBackupFromKeys(c.keys, now)
		if got.Status != c.status || got.Count != c.count || time.Duration(got.AgeSeconds)*time.Second != c.age {
			t.Errorf("%s: got %+v; want status %s age %v count %d", c.name, got, c.status, c.age, c.count)
		}
	}
}

func TestBuildSafetyWarnings(t *testing.T) {
	ok := MetaBackupSection{Status: metaBackupOK, AgeSeconds: 3600, Count: 2}
	// Healthy: no warnings, and the slice is non-nil so JSON is [] not null.
	s := buildSafety(VolumeStatusSection{TrashDays: intp(7)}, ok, "enforce", "cfg", "")
	if len(s.Warnings) != 0 || s.Warnings == nil {
		t.Fatalf("healthy volume produced warnings: %+v", s.Warnings)
	}

	s = buildSafety(VolumeStatusSection{TrashDays: intp(0)}, MetaBackupSection{Status: metaBackupNone}, "passthrough", "cfg", "state.json is damaged")
	for _, want := range []string{"state_corrupt", "meta_backup_none", "trash_off", "proxy_passthrough"} {
		if !hasCode(s, want) {
			t.Errorf("missing warning %s in %v", want, warnCodes(s))
		}
	}
	if s.Warnings[0].Level != safetyCritical {
		t.Errorf("state_corrupt should be critical first, got %+v", s.Warnings[0])
	}

	s = buildSafety(VolumeStatusSection{}, MetaBackupSection{Status: metaBackupStale, AgeSeconds: 30 * 3600}, "", "proxy-start", "")
	if !hasCode(s, "meta_backup_stale") || !hasCode(s, "proxy_mode_unset") || hasCode(s, "trash_off") {
		t.Errorf("stale / unset mode / unknown trash: %v", warnCodes(s))
	}
	if !strings.Contains(s.Warnings[0].Message, "30 h") {
		t.Errorf("stale message should say the age: %q", s.Warnings[0].Message)
	}

	// Unknown trash days is not "trash off".
	s = buildSafety(VolumeStatusSection{}, ok, "observe", "cfg", "")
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
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>zpool/meta/dump-2026-12-16-100000.json.gz</Key></Contents></ListBucketResult>`)
	}))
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
		mgr:         mgr,
		probeVolume: func(context.Context) VolumeStatusSection { return VolumeStatusSection{Name: "zpool", TrashDays: intp(0)} },
		probeRedis:  func(context.Context) RedisStatusSection { return RedisStatusSection{Reachable: true} },
		probeMinIO:  func(context.Context) MinIOStatusSection { return MinIOStatusSection{Reachable: true} },
		probeJobs:   func(context.Context) RecentJobsSection { return RecentJobsSection{} },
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
