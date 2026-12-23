package manager

import (
	"context"
	"crypto/sha256"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Old versions of stored blocks.
//
// A volume's files are blocks in the bucket, <volume>/chunks/.../<slice>_<n>_<size>.
// A block is written once and never changed: a changed file gets new blocks.
// Clients may write blocks, so a broken client can also write over one, and
// the object store has no rule that refuses it: a policy cannot ask for a
// conditional write, and object lock keeps old versions but takes new ones
// (measured, test/client-keys-lab). With bucket versions on, the old content
// stays for the expiry time (8 days), and `juicemount-manager blocks` finds
// and brings back what was written over.

const (
	blockVersionsOn      = "on"
	blockVersionsOff     = "off"
	blockVersionsUnknown = "unknown"
)

// blockVersionsTTL: how long an answer about the bucket's versioning is kept.
const blockVersionsTTL = 5 * time.Minute

// blockVersionsProbe asks the object store whether the bucket keeps versions.
// "unknown" covers no address, no answer, and a key that may not ask (its
// policy is from an older release).
func blockVersionsProbe(bucketURL, ak, sk string, now func() time.Time) func(ctx context.Context) string {
	client := &http.Client{Timeout: overviewBackendTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var mu sync.Mutex
	var last string
	var at time.Time
	return func(ctx context.Context) string {
		if bucketURL == "" || ak == "" || sk == "" {
			return blockVersionsUnknown
		}
		mu.Lock()
		defer mu.Unlock()
		if age := now().Sub(at); last != "" && age >= 0 && age < blockVersionsTTL {
			return last
		}
		on, err := bucketVersioned(ctx, client, bucketURL, ak, sk)
		if err != nil {
			return blockVersionsUnknown // asked again at the next poll
		}
		last, at = blockVersionsOff, now()
		if on {
			last = blockVersionsOn
		}
		return last
	}
}

func bucketVersioned(ctx context.Context, client *http.Client, bucketURL, ak, sk string) (bool, error) {
	var doc struct {
		XMLName xml.Name `xml:"VersioningConfiguration"`
		Status  string   `xml:"Status"`
	}
	err := getBucketXML(ctx, client, bucketURL, url.Values{"versioning": {""}}, ak, sk, &doc)
	return doc.Status == "Enabled", err
}

// blockVersion is one stored version of a block, or a delete marker.
type blockVersion struct {
	XMLName   xml.Name
	Key       string    `xml:"Key"`
	VersionID string    `xml:"VersionId"`
	ETag      string    `xml:"ETag"`
	Size      int64     `xml:"Size"`
	Modified  time.Time `xml:"LastModified"`
}

func (v blockVersion) deleted() bool { return v.XMLName.Local == "DeleteMarker" }

// listVersions calls each for every key under prefix with its versions, newest
// first.
func listVersions(ctx context.Context, client *http.Client, bucketURL, prefix, ak, sk string, each func([]blockVersion) error) error {
	var group []blockVersion // the versions of one key; they may span pages
	q := url.Values{"versions": {""}, "prefix": {prefix}}
	for {
		var page struct {
			XMLName   xml.Name       `xml:"ListVersionsResult"`
			Truncated bool           `xml:"IsTruncated"`
			NextKey   string         `xml:"NextKeyMarker"`
			NextID    string         `xml:"NextVersionIdMarker"`
			Entries   []blockVersion `xml:",any"` // Version and DeleteMarker, in the order of the listing
		}
		if err := getBucketXML(ctx, client, bucketURL, q, ak, sk, &page); err != nil {
			return err
		}
		for _, v := range page.Entries {
			if v.XMLName.Local != "Version" && !v.deleted() {
				continue
			}
			if len(group) > 0 && group[0].Key != v.Key {
				if err := each(group); err != nil {
					return err
				}
				group = nil
			}
			group = append(group, v)
		}
		if !page.Truncated {
			break
		}
		if page.NextKey == "" || (page.NextKey == q.Get("key-marker") && page.NextID == q.Get("version-id-marker")) {
			return errors.New("the object store says the listing continues but does not say where")
		}
		q.Set("key-marker", page.NextKey)
		q.Set("version-id-marker", page.NextID)
	}
	if len(group) > 0 {
		return each(group)
	}
	return nil
}

// blockHistory is what the object store still has of one block: its versions
// since the last delete, newest first. Versions before a delete belong to a
// block that is gone.
//
// Old versions leave in the order in which they were replaced, so the oldest
// one left need not be the first content the block ever had. Nothing here may
// take it for that.
type blockHistory struct {
	Key      string
	Versions []blockVersion
	changes  []blockVersion // versions with other content than the one before, oldest first
	back     bool           // changed, and now the content of the oldest version again
}

// newBlockHistory reads the versions of one key, newest first. same compares
// the content of two versions.
func newBlockHistory(versions []blockVersion, same func(a, b blockVersion) (bool, error)) (blockHistory, error) {
	h := blockHistory{Key: versions[0].Key, Versions: versions}
	if i := slices.IndexFunc(versions, blockVersion.deleted); i >= 0 {
		h.Versions = versions[:i]
	}
	for i := len(h.Versions) - 2; i >= 0; i-- {
		eq, err := same(h.Versions[i], h.Versions[i+1])
		if err != nil {
			return h, fmt.Errorf("%s: %w", h.Key, err)
		}
		if !eq {
			h.changes = append(h.changes, h.Versions[i])
		}
	}
	if len(h.changes) > 1 {
		var err error
		if h.back, err = same(h.Versions[0], h.Versions[len(h.Versions)-1]); err != nil {
			return h, fmt.Errorf("%s: %w", h.Key, err)
		}
	}
	return h, nil
}

// at returns the version that was current just before t, if it is still kept.
func (h blockHistory) at(t time.Time) (blockVersion, bool) {
	i := slices.IndexFunc(h.Versions, func(v blockVersion) bool { return v.Modified.Before(t) })
	if i < 0 {
		return blockVersion{}, false
	}
	return h.Versions[i], true
}

// blockStore reads and copies versions of blocks.
type blockStore struct {
	client            *http.Client
	bucketURL, ak, sk string
}

var plainETag = regexp.MustCompile(`^"?[0-9a-f]{32}"?$`)

// same tells whether two versions of a block hold the same bytes. An ETag is
// the MD5 of the content for a block written with one PUT, as juicefs does.
// Any other one (written in parts) says nothing: then the bytes are read.
func (s blockStore) same(ctx context.Context, a, b blockVersion) (bool, error) {
	if a.Size != b.Size || a.ETag == b.ETag {
		return a.Size == b.Size, nil
	}
	if plainETag.MatchString(a.ETag) && plainETag.MatchString(b.ETag) {
		return false, nil
	}
	return s.sameBytes(ctx, a, b)
}

func (s blockStore) sameBytes(ctx context.Context, a, b blockVersion) (bool, error) {
	var sums [2][sha256.Size]byte
	for i, v := range []blockVersion{a, b} {
		resp, err := bucketRequest(ctx, s.client, http.MethodGet, s.bucketURL, v.Key, url.Values{"versionId": {v.VersionID}}, nil, s.ak, s.sk)
		if err != nil {
			return false, err
		}
		h := sha256.New()
		n, err := io.Copy(h, resp.Body)
		resp.Body.Close()
		if err != nil {
			return false, err
		}
		if n != v.Size {
			return false, fmt.Errorf("read %d of %d bytes", n, v.Size)
		}
		h.Sum(sums[i][:0])
	}
	return sums[0] == sums[1], nil
}

// keepDays is how many days the bucket's own rule keeps a replaced block, 0
// if it has no such rule.
func (s blockStore) keepDays(ctx context.Context, prefix string) (int, error) {
	var doc struct {
		XMLName xml.Name `xml:"LifecycleConfiguration"`
		Rules   []struct {
			Status    string `xml:"Status"`
			OldPrefix string `xml:"Prefix"`
			Prefix    string `xml:"Filter>Prefix"`
			AndPrefix string `xml:"Filter>And>Prefix"`
			Days      int    `xml:"NoncurrentVersionExpiration>NoncurrentDays"`
		} `xml:"Rule"`
	}
	if err := getBucketXML(ctx, s.client, s.bucketURL, url.Values{"lifecycle": {""}}, s.ak, s.sk, &doc); err != nil {
		var be *bucketError
		if errors.As(err, &be) && be.Code == "NoSuchLifecycleConfiguration" {
			return 0, nil
		}
		return 0, err
	}
	days := 0
	for _, r := range doc.Rules {
		if r.Status == "Enabled" && r.Days > 0 && strings.HasPrefix(prefix, r.OldPrefix+r.Prefix+r.AndPrefix) && (days == 0 || r.Days < days) {
			days = r.Days
		}
	}
	return days, nil
}

// keptUntil is the last day (UTC) on which a version that was replaced at t is
// certain to be there: the store removes it at the first midnight that is at
// least that many days later (measured, test/client-keys-lab).
func keptUntil(replaced time.Time, days int) string {
	return replaced.UTC().AddDate(0, 0, days).Format("2006-01-02")
}

// restore makes version v the current one again: the object store copies it
// onto the same key. Nothing is lost, the version it replaces stays.
func (s blockStore) restore(ctx context.Context, v blockVersion) error {
	u, err := url.Parse(s.bucketURL)
	if err != nil {
		return err
	}
	h := http.Header{"X-Amz-Copy-Source": {strings.TrimRight(u.EscapedPath(), "/") + "/" + escapeURIPath(v.Key) + "?versionId=" + url.QueryEscape(v.VersionID)}}
	resp, err := bucketRequest(ctx, s.client, http.MethodPut, s.bucketURL, v.Key, nil, h, s.ak, s.sk)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var done struct {
		XMLName xml.Name
		ETag    string `xml:"ETag"`
	}
	// A copy can fail after the 200: then the body is an <Error>.
	if err := xml.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&done); err != nil {
		return fmt.Errorf("the answer of the object store is not readable: %w", err)
	}
	if done.XMLName.Local != "CopyObjectResult" {
		return fmt.Errorf("the object store did not confirm the copy (%s)", done.XMLName.Local)
	}
	if done.ETag == v.ETag {
		return nil
	}
	// A copy of a block that was written in parts gets another ETag.
	made := blockVersion{Key: v.Key, VersionID: resp.Header.Get("X-Amz-Version-Id"), Size: v.Size}
	if made.VersionID == "" {
		return errors.New("the object store made a copy with another ETag and does not name it")
	}
	if eq, err := s.sameBytes(ctx, v, made); err != nil {
		return fmt.Errorf("the copy was made but could not be read back: %w", err)
	} else if !eq {
		return errors.New("the copy does not have the content of the old version")
	}
	return nil
}

const blocksUsage = `usage: juicemount-manager blocks check
       juicemount-manager blocks restore --before TIME [--apply] [BLOCK...]

check    lists the stored blocks whose content was changed after it was first
         written: when that was, and until which day the content from before can
         be brought back.
restore  puts back the content that each block had just before TIME, for
         example --before 2026-12-23T14:00:00Z. Without BLOCK it looks at every
         block that has more than one content. It only shows what it would do
         until you add --apply. If the content of that time is not kept any
         more, it says so and leaves the block as it is.

Read "Bring back overwritten blocks" in server/RESTORE.md first.
Exit status of check: 0 = nothing is overwritten, 1 = the listed blocks are.
Exit status of restore: 0 = every block has the content of TIME, 1 = some do
not (see the lines). 2 = the command did not finish.
`

// BlocksCommand is `juicemount-manager blocks ...`. It works on the volume of
// the Manager's environment (JM_MINIO_URL, JM_VOL_NAME, JM_OBJ_GC_*).
func BlocksCommand(args []string, stdout, stderr io.Writer) int {
	fail := func(format string, a ...any) int {
		fmt.Fprintf(stderr, "blocks: "+format+"\n", a...)
		return 2
	}
	if len(args) == 0 || (args[0] != "check" && args[0] != "restore") {
		fmt.Fprint(stderr, blocksUsage)
		return 2
	}
	fs := flag.NewFlagSet("blocks "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, blocksUsage) }
	apply, beforeText := false, ""
	if args[0] == "restore" {
		fs.BoolVar(&apply, "apply", false, "")
		fs.StringVar(&beforeText, "before", "", "")
	}
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	if args[0] == "check" && fs.NArg() > 0 {
		fmt.Fprint(stderr, blocksUsage)
		return 2
	}
	var before time.Time
	if args[0] == "restore" {
		if beforeText == "" {
			return fail("restore needs --before TIME: the time just before the blocks were written over. `blocks check` shows when that was")
		}
		var err error
		if before, err = time.Parse(time.RFC3339, beforeText); err != nil {
			return fail("--before %q is not a time like 2026-12-23T14:00:00Z", beforeText)
		}
		if before.After(time.Now()) {
			return fail("--before %s is in the future; nothing was changed", beforeText)
		}
	}
	bucketURL, vol := objectStoreBucketURL(), strings.Trim(strings.TrimSpace(os.Getenv("JM_VOL_NAME")), "/")
	ak, sk := strings.TrimSpace(os.Getenv("JM_OBJ_GC_ACCESS_KEY")), os.Getenv("JM_OBJ_GC_SECRET_KEY")
	if bucketURL == "" || vol == "" || ak == "" || sk == "" {
		return fail("no address or key of the object store (JM_MINIO_URL, JM_VOL_NAME, JM_OBJ_GC_ACCESS_KEY, JM_OBJ_GC_SECRET_KEY). Run it in the Manager's container")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client := &http.Client{Timeout: 2 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	switch on, err := bucketVersioned(ctx, client, bucketURL, ak, sk); {
	case err != nil:
		return fail("%v", err)
	case !on:
		return fail("the bucket keeps no old versions, so an overwritten block cannot be found or brought back (JM_OBJ_VERSIONING, server/README.md)")
	}

	store := blockStore{client: client, bucketURL: bucketURL, ak: ak, sk: sk}
	same := func(a, b blockVersion) (bool, error) { return store.same(ctx, a, b) }
	all, wanted := fs.NArg() == 0, map[string]bool{} // key -> found
	for _, k := range fs.Args() {
		wanted[k] = false
	}
	var found []blockHistory
	blocks, resent, back := 0, 0, 0
	err := listVersions(ctx, client, bucketURL, vol+"/chunks/", ak, sk, func(v []blockVersion) error {
		blocks++
		if blocks%1000000 == 0 {
			fmt.Fprintf(stderr, "%d blocks looked at\n", blocks)
		}
		h, err := newBlockHistory(v, same)
		if err != nil {
			return err
		}
		if len(h.changes) == 0 && len(h.Versions) > 1 {
			resent++
		}
		if h.back {
			back++
			if args[0] == "check" {
				return nil
			}
		}
		_, asked := wanted[h.Key]
		if asked = asked && len(h.Versions) > 0; asked {
			wanted[h.Key] = true
		}
		if asked || (all && len(h.changes) > 0) {
			found = append(found, h)
		}
		return nil
	})
	if err != nil {
		return fail("%v", err)
	}
	for _, k := range fs.Args() {
		if !wanted[k] {
			return fail("%s is not a block of this volume; nothing was changed", k)
		}
	}
	if args[0] == "check" {
		return listOverwritten(ctx, store, vol, found, blocks, resent, back, stdout, stderr)
	}

	put, right, failed, started := 0, 0, 0, time.Now()
	for _, h := range found {
		now := h.Versions[0]
		line := func(format string, a ...any) { fmt.Fprintf(stdout, h.Key+"  "+format+"\n", a...) }
		pick, kept := h.at(before)
		if !kept {
			failed++
			line("NOT RESTORED: no content from before that time is kept (the oldest one is from %s)", stamp(h.Versions[len(h.Versions)-1].Modified))
			continue
		}
		eq, err := same(pick, now)
		what := fmt.Sprintf("the content of %s (%d bytes) in place of that of %s (%d bytes)", stamp(pick.Modified), pick.Size, stamp(now.Modified), now.Size)
		switch {
		case err != nil:
			failed++
			line("NOT RESTORED: %v", err)
		case eq:
			right++
			line("unchanged: it has the content of that time")
		case !apply:
			put++
			line("would put back %s", what)
		default:
			if err := store.restore(ctx, pick); err != nil {
				failed++
				line("NOT RESTORED: %v", err)
				continue
			}
			put++
			line("put back %s", what)
		}
	}
	did := "put back"
	if !apply {
		did = "to put back"
	}
	fmt.Fprintf(stdout, "%d blocks looked at. Of %d with other content or named: %d %s, %d already right, %d NOT RESTORED\n", blocks, len(found), put, did, right, failed)
	switch {
	case !apply && put > 0:
		fmt.Fprintln(stdout, "Nothing was changed. Add --apply to do it.")
	case put > 0:
		fmt.Fprintf(stdout, "Now empty the caches (server/RESTORE.md). To undo this, run it again with --before %s.\n", stamp(started))
	}
	if failed > 0 || (!apply && put > 0) {
		return 1
	}
	return 0
}

func stamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05Z") }

// listOverwritten is the output of `blocks check`.
func listOverwritten(ctx context.Context, store blockStore, vol string, found []blockHistory, blocks, resent, back int, stdout, stderr io.Writer) int {
	days := 0
	if len(found) > 0 {
		var err error
		if days, err = store.keepDays(ctx, vol+"/chunks/"); err != nil {
			fmt.Fprintf(stderr, "blocks: cannot read how long the bucket keeps old versions: %v\n", err)
			days = -1
		}
	}
	for _, h := range found {
		first, last := h.changes[0], h.changes[len(h.changes)-1]
		when := "written over " + stamp(first.Modified)
		if n := len(h.changes); n > 1 {
			when = fmt.Sprintf("written over %d times, first %s, last %s", n, when[len("written over "):], stamp(last.Modified))
		}
		until := "until " + keptUntil(first.Modified, days)
		switch days {
		case 0:
			until = "at any time (the bucket has no rule that removes it)"
		case -1:
			until = "until a day that could not be read"
		}
		fmt.Fprintf(stdout, "%s  %s  the content from before that can be brought back %s\n", h.Key, when, until)
	}
	fmt.Fprintf(stdout, "%d blocks, %d overwritten, %d brought back, %d sent twice with the same content (normal after a lost connection)\n", blocks, len(found), back, resent)
	if len(found) > 0 {
		return 1
	}
	return 0
}
