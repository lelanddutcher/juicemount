package manager

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

// The Overview "data safety" section: facts an operator needs before a bad
// day, in plain words. It reads three things the rest of the Overview does
// not show: how old the newest metadata backup is, whether the trash can is
// off, and whether the Redis proxy enforces anything.

// metaBackupStaleAfter: a newer backup than this is "ok". The compose file
// backs up every 6 h (--backup-meta 6h), so 24 h means four missed runs.
const metaBackupStaleAfter = 24 * time.Hour

// metaBackupCacheTTL: Overview polls every 10 s; the bucket listing is not
// worth repeating that often.
const metaBackupCacheTTL = time.Minute

// Safety warning levels.
const (
	safetyCritical = "critical"
	safetyWarn     = "warn"
	safetyInfo     = "info"
)

// MetaBackup statuses.
const (
	metaBackupOK      = "ok"
	metaBackupStale   = "stale"
	metaBackupNone    = "none"
	metaBackupUnknown = "unknown"
)

// MetaBackupSection is the newest `juicefs mount --backup-meta` dump
// (<volume>/meta/dump-YYYY-MM-DD-HHMMSS.json.gz in the volume's bucket).
type MetaBackupSection struct {
	// Status: ok | stale (older than 24 h) | none (listing worked, no dump)
	// | unknown (the listing did not work; Detail says why).
	Status       string `json:"status"`
	LastBackupAt int64  `json:"last_backup_at,omitempty"` // unix ms
	AgeSeconds   int64  `json:"age_seconds,omitempty"`
	Count        int    `json:"count,omitempty"`
	Detail       string `json:"detail,omitempty"`
}

// SafetyWarning is one line for the Overview. Code is stable for tests and
// scripts; Message is for people.
type SafetyWarning struct {
	Code    string `json:"code"`
	Level   string `json:"level"`
	Message string `json:"message"`
}

// SafetySection is OverviewSnapshot.Safety.
type SafetySection struct {
	MetaBackup MetaBackupSection `json:"meta_backup"`
	// TrashDays: the volume's trash retention; nil when unknown.
	TrashDays *int `json:"trash_days,omitempty"`
	// ProxyMode: passthrough | observe | enforce, "" when the Manager cannot
	// read it. ProxyModeSource: "cfg" (set in the Manager) or "proxy-start"
	// (the proxy runs the mode its compose file started it with).
	ProxyMode       string `json:"proxy_mode,omitempty"`
	ProxyModeSource string `json:"proxy_mode_source,omitempty"`
	// StateWarning: the Manager's state.json was unreadable at startup.
	StateWarning string          `json:"state_warning,omitempty"`
	Warnings     []SafetyWarning `json:"warnings"`
}

// buildSafety joins the probe results into the section and its warnings.
func buildSafety(vol VolumeStatusSection, mb MetaBackupSection, mode, modeSource, stateWarning string) SafetySection {
	out := SafetySection{
		MetaBackup:      mb,
		TrashDays:       vol.TrashDays,
		ProxyMode:       mode,
		ProxyModeSource: modeSource,
		StateWarning:    stateWarning,
		Warnings:        []SafetyWarning{},
	}
	add := func(code, level, msg string) {
		out.Warnings = append(out.Warnings, SafetyWarning{Code: code, Level: level, Message: msg})
	}
	if stateWarning != "" {
		add("state_corrupt", safetyCritical, "Manager settings file was damaged: "+stateWarning)
	}
	switch mb.Status {
	case metaBackupNone:
		add("meta_backup_none", safetyCritical, "No metadata backup found. If the Redis data is lost, the files cannot be found again even though the data chunks survive. "+mb.Detail)
	case metaBackupStale:
		add("meta_backup_stale", safetyWarn, fmt.Sprintf("The newest metadata backup is %s old (older than 24 hours). Check the juicefs mount logs for \"backup metadata\".", humanAge(time.Duration(mb.AgeSeconds)*time.Second)))
	case metaBackupUnknown:
		add("meta_backup_unknown", safetyInfo, "Metadata backup age could not be checked: "+mb.Detail)
	}
	if vol.TrashDays != nil && *vol.TrashDays == 0 {
		add("trash_off", safetyWarn, "Trash is off (trash-days is 0): a deleted file is removed at once and cannot be recovered. Set trash-days on the Trash tab.")
	}
	switch {
	case mode == "passthrough":
		add("proxy_passthrough", safetyWarn, "The Redis proxy is in passthrough mode: it signs people in but does not enforce write leases or per-person grants.")
	case mode == "" && modeSource == "proxy-start":
		add("proxy_mode_unset", safetyInfo, "The Redis proxy runs the mode its compose file started it with (JM_RESPPROXY_MODE, default passthrough). Set the mode in the Manager to make it explicit.")
	}
	return out
}

// humanAge renders a duration as "3 h 12 min" or "2 d 4 h".
func humanAge(d time.Duration) string {
	switch {
	case d >= 48*time.Hour:
		return fmt.Sprintf("%d d %d h", int(d.Hours())/24, int(d.Hours())%24)
	case d >= time.Hour:
		return fmt.Sprintf("%d h %d min", int(d.Hours()), int(d.Minutes())%60)
	}
	return fmt.Sprintf("%d min", int(d.Minutes()))
}

// metaDumpTime reads the UTC start time out of a dump's file name.
func metaDumpTime(name string) (time.Time, bool) {
	if !strings.HasPrefix(name, "dump-") || !strings.HasSuffix(name, ".json.gz") {
		return time.Time{}, false
	}
	ts, err := time.Parse("2006-01-02-150405", strings.TrimSuffix(strings.TrimPrefix(name, "dump-"), ".json.gz"))
	return ts, err == nil
}

// metaBackupFromKeys judges a listing of the volume's meta/ prefix. Keys not
// named dump-YYYY-MM-DD-HHMMSS.json.gz are ignored; the name carries the UTC
// start time of the dump (vfs/backup.go).
func metaBackupFromKeys(keys []string, now time.Time) MetaBackupSection {
	var newest time.Time
	n := 0
	for _, k := range keys {
		ts, ok := metaDumpTime(k[strings.LastIndex(k, "/")+1:])
		if !ok {
			continue
		}
		n++
		if ts.After(newest) {
			newest = ts
		}
	}
	if n == 0 {
		return MetaBackupSection{Status: metaBackupNone, Detail: "Dumps are written every 6 hours by the juicefs mount (--backup-meta 6h) to <volume>/meta/ in the bucket."}
	}
	age := now.Sub(newest)
	if age < 0 {
		age = 0
	}
	st := metaBackupOK
	if age > metaBackupStaleAfter {
		st = metaBackupStale
	}
	return MetaBackupSection{Status: st, LastBackupAt: newest.UnixMilli(), AgeSeconds: int64(age.Seconds()), Count: n}
}

// metaBackupMaxPages bounds the listing: 20 pages of up to 1,000 dumps. The
// bucket returns keys oldest first, so the newest dump is on the LAST page; a
// listing cut short would name an old dump as the newest, so reaching the
// bound is an error, never a result.
const metaBackupMaxPages = 20

// maxListBody caps one page of listing XML.
const maxListBody = 4 << 20

var errTooManyBackups = errors.New("too many metadata backup files to inspect; check the bucket cleanup of <volume>/meta/")

// listBucketKeys lists every key under prefix in the bucket at bucketURL (path
// style, http://minio:9000/zpool) with an AWS SigV4 request. It returns an
// error rather than a partial list when it cannot see the whole listing.
func listBucketKeys(ctx context.Context, client *http.Client, bucketURL, prefix, ak, sk string) ([]string, error) {
	base := strings.TrimRight(bucketURL, "/")
	var keys []string
	token := ""
	for page := 0; page < metaBackupMaxPages; page++ {
		q := url.Values{}
		q.Set("list-type", "2")
		q.Set("prefix", prefix)
		if token != "" {
			q.Set("continuation-token", token)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"?"+q.Encode(), nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("X-Amz-Content-Sha256", emptyPayloadSHA256)
		if err := v4.NewSigner().SignHTTP(ctx, aws.Credentials{AccessKeyID: ak, SecretAccessKey: sk}, req,
			emptyPayloadSHA256, "s3", "us-east-1", time.Now()); err != nil {
			return nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		body, rerr := io.ReadAll(io.LimitReader(resp.Body, maxListBody+1))
		resp.Body.Close()
		if rerr != nil {
			return nil, fmt.Errorf("reading the bucket listing: %w", rerr)
		}
		if len(body) > maxListBody {
			return nil, fmt.Errorf("the bucket listing page is larger than %d MiB", maxListBody>>20)
		}
		if resp.StatusCode != http.StatusOK {
			var e struct {
				Code string `xml:"Code"`
			}
			if xml.Unmarshal(body, &e) == nil && e.Code != "" {
				return nil, fmt.Errorf("the object store refused the listing (%s)", e.Code)
			}
			return nil, fmt.Errorf("the object store answered HTTP %d", resp.StatusCode)
		}
		var lr struct {
			XMLName   xml.Name `xml:"ListBucketResult"`
			Truncated bool     `xml:"IsTruncated"`
			Next      string   `xml:"NextContinuationToken"`
			Contents  []struct {
				Key string `xml:"Key"`
			} `xml:"Contents"`
		}
		if err := xml.Unmarshal(body, &lr); err != nil {
			return nil, fmt.Errorf("the answer is not a bucket listing")
		}
		for _, c := range lr.Contents {
			keys = append(keys, c.Key)
		}
		if !lr.Truncated {
			sort.Strings(keys)
			return keys, nil
		}
		if lr.Next == "" {
			return nil, errors.New("the object store says the listing continues but gave no continuation token")
		}
		token = lr.Next
	}
	return nil, errTooManyBackups
}

// metaBackupNegativeTTL: how long a failed check is remembered, so several
// open Overview tabs do not each hammer a dead or slow object store.
const metaBackupNegativeTTL = 15 * time.Second

// metaBackupProbe returns a cached probe of the newest metadata dump, read
// from the bucket with the Manager's object key (the same jm-gc key its other
// juicefs subprocesses use). The Manager's view of the bucket and volume name
// is objectStoreBucketURL / JM_VOL_NAME.
//
// One listing runs at a time. Callers that arrive meanwhile wait for it, but
// each returns "unknown" when its own context ends first; no lock is held
// during the request. A good answer is kept for metaBackupCacheTTL and a
// failure for metaBackupNegativeTTL.
func metaBackupProbe(bucketURL, volName, ak, sk string, now func() time.Time) func(ctx context.Context) MetaBackupSection {
	var (
		mu       sync.Mutex
		cached   MetaBackupSection
		at       time.Time
		inflight chan struct{}
	)
	client := &http.Client{Timeout: overviewBackendTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	prefix := strings.Trim(volName, "/") + "/meta/dump-"
	return func(ctx context.Context) MetaBackupSection {
		if bucketURL == "" || volName == "" || ak == "" || sk == "" {
			return MetaBackupSection{Status: metaBackupUnknown, Detail: "the Manager has no object-store address or key to list the bucket (JM_MINIO_URL, JM_VOL_NAME, JM_OBJ_GC_ACCESS_KEY / JM_OBJ_GC_SECRET_KEY)."}
		}
		for {
			mu.Lock()
			if cached.Status != "" {
				ttl := metaBackupCacheTTL
				if cached.Status == metaBackupUnknown {
					ttl = metaBackupNegativeTTL
				}
				if age := now().Sub(at); age >= 0 && age < ttl {
					out := cached
					mu.Unlock()
					if out.LastBackupAt > 0 {
						// The dump ages while the listing is cached.
						sec := int64(now().Sub(time.UnixMilli(out.LastBackupAt)).Seconds())
						if sec < 0 {
							sec = 0
						}
						out.AgeSeconds = sec
						if sec > int64(metaBackupStaleAfter.Seconds()) {
							out.Status = metaBackupStale
						}
					}
					return out
				}
			}
			ch := inflight
			if ch == nil {
				ch = make(chan struct{})
				inflight = ch
				go func() {
					lctx, cancel := context.WithTimeout(context.Background(), overviewBackendTimeout)
					defer cancel()
					keys, err := listBucketKeys(lctx, client, bucketURL, prefix, ak, sk)
					var res MetaBackupSection
					if err != nil {
						res = MetaBackupSection{Status: metaBackupUnknown, Detail: err.Error()}
					} else {
						res = metaBackupFromKeys(keys, now())
					}
					mu.Lock()
					cached, at, inflight = res, now(), nil
					mu.Unlock()
					close(ch)
				}()
			}
			mu.Unlock()
			select {
			case <-ch:
			case <-ctx.Done():
				return MetaBackupSection{Status: metaBackupUnknown, Detail: "the check did not finish in time: " + ctx.Err().Error()}
			}
		}
	}
}
