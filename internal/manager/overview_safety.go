package manager

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

// The Overview "data safety" section: facts an operator needs before a bad
// day, in plain words. It reads four things the rest of the Overview does
// not show: whether the newest metadata backup is recent and usable, whether
// the object store keeps old versions of blocks, whether the trash can is off,
// and whether the Redis proxy enforces anything.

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
	metaBackupOK       = "ok"
	metaBackupStale    = "stale"
	metaBackupNone     = "none"
	metaBackupUnknown  = "unknown"
	metaBackupChecking = "checking"
	metaBackupSuspect  = "suspect"
	metaBackupBad      = "bad"
)

// MetaBackupSection is the newest `juicefs mount --backup-meta` dump
// (<volume>/meta/dump-YYYY-MM-DD-HHMMSS.json.gz in the volume's bucket).
type MetaBackupSection struct {
	// Status, the worst that applies: bad (the newest dump cannot be used)
	// | none (listing worked, no dump) | suspect (usable, but much smaller
	// than the ones before it, or a file in the folder has a date in the
	// future) | stale (older than 24 h) | unknown (the listing or the read did
	// not work; Detail says why) | checking (the newest dump is being read) |
	// ok (read to its end and usable).
	Status       string `json:"status"`
	LastBackupAt int64  `json:"last_backup_at,omitempty"` // unix ms
	AgeSeconds   int64  `json:"age_seconds,omitempty"`
	Count        int    `json:"count,omitempty"`
	SizeBytes    int64  `json:"size_bytes,omitempty"`
	Detail       string `json:"detail,omitempty"`

	// notes are the lines for the warnings list.
	notes []SafetyWarning
	// name and volumeUUID describe the newest dump, once it is read.
	name, volumeUUID string
}

// SafetyWarning is one line for the Overview. Code is stable for tests and
// scripts; Message is for people.
type SafetyWarning struct {
	Code    string `json:"code"`
	Level   string `json:"level"`
	Message string `json:"message"`
	// Items are listed below the message; Link is a page that says what to do.
	Items    []string `json:"items,omitempty"`
	Link     string   `json:"link,omitempty"`
	LinkText string   `json:"link_text,omitempty"`
}

// SafetySection is OverviewSnapshot.Safety.
type SafetySection struct {
	MetaBackup MetaBackupSection `json:"meta_backup"`
	// BlockVersions: does the object store keep the old version of a block
	// that is overwritten or deleted? on | off | unknown (blockversions.go).
	BlockVersions string `json:"block_versions,omitempty"`
	// BlockLook: the daily look for overwritten blocks (blocklook.go).
	BlockLook *BlockLookSection `json:"block_look,omitempty"`
	// History: the version history (history.go).
	History *historyStatus `json:"history,omitempty"`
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
func buildSafety(vol VolumeStatusSection, mb MetaBackupSection, versions, mode, modeSource, stateWarning string) SafetySection {
	out := SafetySection{
		MetaBackup:      mb,
		BlockVersions:   versions,
		TrashDays:       vol.TrashDays,
		ProxyMode:       mode,
		ProxyModeSource: modeSource,
		StateWarning:    stateWarning,
		Warnings:        []SafetyWarning{},
	}
	if mb.volumeUUID != "" && vol.uuid != "" && mb.volumeUUID != vol.uuid {
		mb.Status = metaBackupBad
		mb.notes = append(mb.notes, badDumpWarning(mb.name, "it belongs to another volume with the same name", ""))
		out.MetaBackup = mb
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
	case metaBackupStale, metaBackupBad, metaBackupSuspect:
		if mb.AgeSeconds <= int64(metaBackupStaleAfter.Seconds()) {
			break
		}
		add("meta_backup_stale", safetyWarn, fmt.Sprintf("The newest metadata backup is %s old (older than 24 hours). Check the juicefs mount logs for \"backup metadata\".", humanAge(time.Duration(mb.AgeSeconds)*time.Second)))
	case metaBackupUnknown:
		add("meta_backup_unknown", safetyInfo, "The metadata backup could not be checked: "+mb.Detail)
	}
	out.Warnings = append(out.Warnings, mb.notes...)
	if versions == blockVersionsOff {
		add("block_versions_off", safetyWarn, "Old versions of stored blocks are not kept. If a computer writes wrong data over a block, the right data is gone. To keep them for 8 days, set JM_OBJ_VERSIONING=on in the server's .env and run jm-compose up -d. The space of deleted data then comes back 8 days later (server/README.md, \"Versions of stored blocks\").")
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

// futureDumpSlack: a dump is named after the server's clock. A name dated
// further ahead of the Manager's clock is not a dump the server made now.
const futureDumpSlack = time.Hour

// A dump under half the size of the largest one of the two days before it is
// worth a question. Dumps under dumpSizeFloor say nothing: a few files more or
// less change them by half.
const (
	dumpSizeWindow = 48 * time.Hour
	dumpSizeFloor  = 64 << 10
)

// dumpFallbacks: how many older dumps to read when the newest is not usable,
// to tell which one is.
const dumpFallbacks = 5

// dumpLookup returns what is known about the content of a dump.
type dumpLookup func(bucketObject) (dumpFacts, bool)

type datedDump struct {
	bucketObject
	at time.Time
}

func (d datedDump) name() string { return d.Key[strings.LastIndex(d.Key, "/")+1:] }

func badDumpWarning(name, problem, rest string) SafetyWarning {
	return SafetyWarning{Code: "meta_backup_bad", Level: safetyCritical, Message: fmt.Sprintf(
		"The newest metadata backup (%s) cannot be used: %s. %sSee \"Check the backups\" in server/RESTORE.md.", name, problem, rest)}
}

// judgeMetaDumps judges a listing of the volume's meta/ folder. Keys not named
// dump-YYYY-MM-DD-HHMMSS.json.gz are ignored; the name carries the UTC start
// time of the dump (vfs/backup.go). It also returns the dump whose content
// must be read before the judgment is complete, or nil.
func judgeMetaDumps(objs []bucketObject, now time.Time, known dumpLookup) (MetaBackupSection, *bucketObject) {
	var dumps, future []datedDump
	for _, o := range objs {
		d := datedDump{bucketObject: o}
		var ok bool
		if d.at, ok = metaDumpTime(d.name()); !ok {
			continue
		}
		if d.at.After(now.Add(futureDumpSlack)) {
			future = append(future, d)
		} else {
			dumps = append(dumps, d)
		}
	}
	newestFirst := func(l []datedDump) {
		sort.Slice(l, func(i, j int) bool { return l[i].at.After(l[j].at) })
	}
	newestFirst(dumps)
	newestFirst(future)

	sec := MetaBackupSection{Status: metaBackupNone, Count: len(dumps),
		Detail: "Dumps are written every 6 hours by the juicefs mount (--backup-meta 6h) to <volume>/meta/ in the bucket."}
	var need *bucketObject
	if len(dumps) > 0 {
		sec, need = judgeNewestDump(dumps, now, known)
	}
	if len(future) > 0 {
		if sec.Status != metaBackupBad && sec.Status != metaBackupNone {
			sec.Status = metaBackupSuspect
		}
		what := "A file in the backup folder has"
		if len(future) > 1 {
			what = fmt.Sprintf("%d files in the backup folder have", len(future))
		}
		sec.notes = append(sec.notes, SafetyWarning{Code: "meta_backup_future", Level: safetyWarn, Message: fmt.Sprintf(
			"%s a date in the future (%s). It is not counted as a backup. Either the server's clock was wrong, or something else wrote it. Do not restore from it. See \"Check the backups\" in server/RESTORE.md.", what, future[0].name())})
	}
	return sec, need
}

// judgeNewestDump judges dumps, newest first, none dated in the future.
func judgeNewestDump(dumps []datedDump, now time.Time, known dumpLookup) (MetaBackupSection, *bucketObject) {
	newest := dumps[0]
	age := max(now.Sub(newest.at), 0)
	sec := MetaBackupSection{Status: metaBackupOK, LastBackupAt: newest.at.UnixMilli(), AgeSeconds: int64(age.Seconds()),
		Count: len(dumps), SizeBytes: newest.Size, name: newest.name()}
	if sec.AgeSeconds > int64(metaBackupStaleAfter.Seconds()) {
		sec.Status = metaBackupStale
	}
	facts, ok := known(newest.bucketObject)
	if !ok {
		if sec.Status == metaBackupOK {
			sec.Status = metaBackupChecking
		}
		return sec, &newest.bucketObject
	}
	if facts.Problem != "" {
		sec.Status = metaBackupBad
		var need *bucketObject
		older := dumps[1:min(len(dumps), 1+dumpFallbacks)]
		rest := fmt.Sprintf("The %d before it cannot be used either. ", len(older))
		if len(older) == 0 {
			rest = "There is no older one. "
		}
		for _, d := range older {
			f, ok := known(d.bucketObject)
			if !ok {
				rest, need = "The older ones are being read now. ", &d.bucketObject
				break
			}
			if f.Problem == "" {
				rest = fmt.Sprintf("The newest one that can be used is %s. ", d.name())
				break
			}
		}
		sec.notes = append(sec.notes, badDumpWarning(sec.name, facts.Problem, rest))
		return sec, need
	}
	sec.volumeUUID = facts.UUID
	var before int64
	for _, d := range dumps[1:] {
		if before > 0 && newest.at.Sub(d.at) > dumpSizeWindow {
			break
		}
		before = max(before, d.Size)
	}
	if before >= dumpSizeFloor && newest.Size < before/2 {
		sec.Status = metaBackupSuspect
		sec.notes = append(sec.notes, SafetyWarning{Code: "meta_backup_small", Level: safetyWarn, Message: fmt.Sprintf(
			"The newest metadata backup is much smaller than the ones before it (%s, before: %s). That is right if you deleted many files. If you did not, files are missing from the volume: keep a copy of the older backups before you change anything (server/RESTORE.md).",
			humanSize(newest.Size), humanSize(before))})
	}
	return sec, nil
}

func humanSize(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1f GB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(n)/(1<<20))
	}
	return fmt.Sprintf("%.1f KB", float64(n)/(1<<10))
}

// metaBackupMaxPages bounds the listing: 20 pages of up to 1,000 dumps. The
// bucket returns keys oldest first, so the newest dump is on the LAST page; a
// listing cut short would name an old dump as the newest, so reaching the
// bound is an error, never a result.
const metaBackupMaxPages = 20

// maxListBody caps one page of listing XML.
const maxListBody = 4 << 20

var errTooManyBackups = errors.New("too many metadata backup files to inspect; check the bucket cleanup of <volume>/meta/")

// bucketObject is one entry of a listing.
type bucketObject struct {
	Key  string
	Size int64
	ETag string
}

// listBucketObjects lists every object under prefix, sorted by key. It returns
// an error rather than a partial list when it cannot see the whole listing.
func listBucketObjects(ctx context.Context, client *http.Client, bucketURL, prefix, ak, sk string) ([]bucketObject, error) {
	var objs []bucketObject
	token := ""
	for page := 0; page < metaBackupMaxPages; page++ {
		q := url.Values{"list-type": {"2"}, "prefix": {prefix}}
		if token != "" {
			q.Set("continuation-token", token)
		}
		var lr struct {
			XMLName   xml.Name       `xml:"ListBucketResult"`
			Truncated bool           `xml:"IsTruncated"`
			Next      string         `xml:"NextContinuationToken"`
			Contents  []bucketObject `xml:"Contents"`
		}
		if err := getBucketXML(ctx, client, bucketURL, q, ak, sk, &lr); err != nil {
			return nil, err
		}
		objs = append(objs, lr.Contents...)
		if !lr.Truncated {
			sort.Slice(objs, func(i, j int) bool { return objs[i].Key < objs[j].Key })
			return objs, nil
		}
		if lr.Next == "" {
			return nil, errors.New("the object store says the listing continues but gave no continuation token")
		}
		token = lr.Next
	}
	return nil, errTooManyBackups
}

// getBucketXML reads one XML answer about the bucket into out.
func getBucketXML(ctx context.Context, client *http.Client, bucketURL string, q url.Values, ak, sk string, out any) error {
	resp, err := bucketRequest(ctx, client, http.MethodGet, bucketURL, "", q, nil, ak, sk)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxListBody+1))
	if err != nil {
		return fmt.Errorf("reading the bucket listing: %w", err)
	}
	if len(body) > maxListBody {
		return fmt.Errorf("the bucket listing page is larger than %d MiB", maxListBody>>20)
	}
	if err := xml.Unmarshal(body, out); err != nil {
		return fmt.Errorf("the answer is not a bucket listing")
	}
	return nil
}

// metaBackupNegativeTTL: how long a failed listing is remembered, so several
// open Overview tabs do not each hammer a dead or slow object store.
const metaBackupNegativeTTL = 15 * time.Second

// dumpRetryAfter: how long to wait after a read of a dump that the network or
// the object store broke off.
const dumpRetryAfter = 5 * time.Minute

// dumpFirstWait: how long the Overview waits for the read of a new dump. Small
// ones are judged in the first answer; a big one shows as "checking".
const dumpFirstWait = time.Second

// metaBackupChecker judges the metadata dumps in the bucket with the Manager's
// object key (the same jm-gc key its other juicefs subprocesses use).
//
// The listing runs at most once per metaBackupCacheTTL. The content of a dump
// is read once, in the background, and the result is kept for its name, size
// and ETag. One listing and one read run at a time; no lock is held during a
// request.
type metaBackupChecker struct {
	bucketURL, volName, ak, sk string
	now                        func() time.Time
	list, read                 *http.Client

	mu       sync.Mutex
	objs     []bucketObject
	listErr  error
	listedAt time.Time // zero = never
	inflight chan struct{}

	facts   map[bucketObject]dumpFacts
	reading chan struct{} // closed at the end of the running read
	started time.Time     // of that read (real clock)
	readErr error
	retryAt time.Time
}

// metaBackupProbe returns the Overview's probe. The Manager's view of the
// bucket and volume name is objectStoreBucketURL / JM_VOL_NAME.
func metaBackupProbe(bucketURL, volName, ak, sk string, now func() time.Time) func(ctx context.Context) MetaBackupSection {
	noRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c := &metaBackupChecker{bucketURL: bucketURL, volName: strings.Trim(volName, "/"), ak: ak, sk: sk, now: now,
		list:  &http.Client{Timeout: overviewBackendTimeout, CheckRedirect: noRedirect},
		read:  &http.Client{CheckRedirect: noRedirect}, // checkDumpObject bounds it
		facts: map[bucketObject]dumpFacts{}}
	return c.probe
}

func (c *metaBackupChecker) probe(ctx context.Context) MetaBackupSection {
	if c.bucketURL == "" || c.volName == "" || c.ak == "" || c.sk == "" {
		return MetaBackupSection{Status: metaBackupUnknown, Detail: "the Manager has no object-store address or key to list the bucket (JM_MINIO_URL, JM_VOL_NAME, JM_OBJ_GC_ACCESS_KEY / JM_OBJ_GC_SECRET_KEY)."}
	}
	for !c.listed() {
		c.mu.Lock()
		if c.inflight == nil {
			c.inflight = make(chan struct{})
			go c.relist(c.inflight)
		}
		ch := c.inflight
		c.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return MetaBackupSection{Status: metaBackupUnknown, Detail: "the check did not finish in time: " + ctx.Err().Error()}
		}
	}
	sec, reading, rest := c.judge()
	if reading == nil || rest <= 0 {
		return sec
	}
	wait := time.NewTimer(rest)
	defer wait.Stop()
	select {
	case <-reading:
		sec, _, _ = c.judge()
	case <-wait.C:
	case <-ctx.Done():
	}
	return sec
}

// listed: the last listing is recent enough.
func (c *metaBackupChecker) listed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.listedAt.IsZero() {
		return false
	}
	ttl := metaBackupCacheTTL
	if c.listErr != nil {
		ttl = metaBackupNegativeTTL
	}
	age := c.now().Sub(c.listedAt)
	return age >= 0 && age < ttl
}

func (c *metaBackupChecker) relist(done chan struct{}) {
	ctx, cancel := context.WithTimeout(context.Background(), overviewBackendTimeout)
	defer cancel()
	objs, err := listBucketObjects(ctx, c.list, c.bucketURL, c.volName+"/meta/dump-", c.ak, c.sk)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.objs, c.listErr, c.listedAt, c.inflight = objs, err, c.now(), nil
	if err == nil {
		there := make(map[bucketObject]bool, len(objs))
		for _, o := range objs {
			there[o] = true
		}
		for o := range c.facts {
			if !there[o] {
				delete(c.facts, o)
			}
		}
	}
	close(done)
}

// judge judges the last listing. When a dump must be read, it starts the read
// (unless one runs) and returns the channel that closes at its end, and how
// much of dumpFirstWait is left.
func (c *metaBackupChecker) judge() (MetaBackupSection, chan struct{}, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.listErr != nil {
		return MetaBackupSection{Status: metaBackupUnknown, Detail: c.listErr.Error()}, nil, 0
	}
	now := c.now()
	sec, need := judgeMetaDumps(c.objs, now, func(o bucketObject) (dumpFacts, bool) {
		f, ok := c.facts[o]
		return f, ok
	})
	if need == nil {
		return sec, nil, 0
	}
	if c.reading != nil {
		return sec, c.reading, dumpFirstWait - time.Since(c.started)
	}
	if c.readErr != nil && now.Before(c.retryAt) {
		if sec.Status == metaBackupChecking {
			sec.Status = metaBackupUnknown
			sec.Detail = "the newest one could not be read: " + c.readErr.Error()
		}
		return sec, nil, 0
	}
	done := make(chan struct{})
	c.reading, c.started = done, time.Now()
	go func(o bucketObject) {
		f, err := checkDumpObject(context.Background(), c.read, c.bucketURL, o, c.volName, c.ak, c.sk)
		c.mu.Lock()
		defer c.mu.Unlock()
		c.reading, c.readErr, c.retryAt = nil, err, c.now().Add(dumpRetryAfter)
		if err == nil {
			c.facts[o] = f
			if f.Problem != "" {
				log.Printf("manager: metadata backup %s cannot be used: %s", o.Key, f.Problem)
			}
		}
		close(done)
	}(*need)
	return sec, done, dumpFirstWait
}
