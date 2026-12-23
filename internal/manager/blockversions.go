package manager

import (
	"context"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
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

// overwrittenBlock is a block whose current content is not its first one.
type overwrittenBlock struct {
	Key            string
	First, Current blockVersion
	Versions       []blockVersion // since the last delete, newest first
}

// judgeBlock sorts out the versions of one key (newest first). A block counts
// as overwritten when it is there now and its content differs from the first
// one kept. The same content twice is a client that sent a block again after a
// lost answer. Versions before a delete belong to a block that is gone.
func judgeBlock(versions []blockVersion) (b overwrittenBlock, overwritten, resent bool) {
	for i, v := range versions {
		if v.deleted() {
			versions = versions[:i]
			break
		}
	}
	if len(versions) < 2 {
		return b, false, false
	}
	b = overwrittenBlock{Key: versions[0].Key, First: versions[len(versions)-1], Current: versions[0], Versions: versions}
	if b.First.ETag != b.Current.ETag {
		return b, true, false
	}
	for _, v := range versions {
		if v.ETag != b.First.ETag {
			return b, false, false // repaired: the first content is back
		}
	}
	return b, false, true
}

// before returns the version that was current at t.
func (b overwrittenBlock) before(t time.Time) (blockVersion, bool) {
	for _, v := range b.Versions {
		if v.Modified.Before(t) {
			return v, true
		}
	}
	return blockVersion{}, false
}

// restoreBlock makes version v the current one again: the object store copies
// it onto the same key. Nothing is lost, the version it replaces stays.
func restoreBlock(ctx context.Context, client *http.Client, bucketURL string, v blockVersion, ak, sk string) error {
	u, err := url.Parse(bucketURL)
	if err != nil {
		return err
	}
	h := http.Header{"X-Amz-Copy-Source": {strings.TrimRight(u.EscapedPath(), "/") + "/" + escapeURIPath(v.Key) + "?versionId=" + url.QueryEscape(v.VersionID)}}
	resp, err := bucketRequest(ctx, client, http.MethodPut, bucketURL, v.Key, nil, h, ak, sk)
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
	if done.XMLName.Local != "CopyObjectResult" || done.ETag != v.ETag {
		return fmt.Errorf("the object store did not confirm the copy (%s)", done.XMLName.Local)
	}
	return nil
}

const blocksUsage = `usage: juicemount-manager blocks check
       juicemount-manager blocks restore [--before TIME] [--apply] [BLOCK...]

check    lists the stored blocks that were written over with other content.
restore  brings their first content back. It only shows what it would do
         until you add --apply. Without BLOCK it takes every block that check
         lists.
         --before TIME takes the content that was there at TIME instead, for
         example 2026-12-23T14:00:00Z.

Read "Bring back overwritten blocks" in server/RESTORE.md first.
Exit status: 0 = nothing is overwritten, or all of it was brought back;
1 = overwritten blocks remain; 2 = the command did not finish.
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
	if beforeText != "" {
		var err error
		if before, err = time.Parse(time.RFC3339, beforeText); err != nil {
			return fail("--before %q is not a time like 2026-12-23T14:00:00Z", beforeText)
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

	all, wanted := fs.NArg() == 0, map[string]bool{} // key -> found
	for _, k := range fs.Args() {
		wanted[k] = false
	}
	var found []overwrittenBlock
	blocks, resent := 0, 0
	err := listVersions(ctx, client, bucketURL, vol+"/chunks/", ak, sk, func(v []blockVersion) error {
		b, over, again := judgeBlock(v)
		blocks++
		if blocks%1000000 == 0 {
			fmt.Fprintf(stderr, "%d blocks looked at\n", blocks)
		}
		if again {
			resent++
		}
		if _, asked := wanted[v[0].Key]; over && (asked || all) {
			wanted[v[0].Key] = true
			found = append(found, b)
		}
		return nil
	})
	if err != nil {
		return fail("%v", err)
	}
	for _, k := range fs.Args() {
		if !wanted[k] {
			return fail("%s is not an overwritten block; nothing was changed", k)
		}
	}

	stamp := func(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05Z") }
	left := 0
	for _, b := range found {
		pick, ok := b.First, true
		if !before.IsZero() {
			pick, ok = b.before(before)
		}
		line := fmt.Sprintf("%s  first %s (%d bytes)  now %s (%d bytes)", b.Key, stamp(b.First.Modified), b.First.Size, stamp(b.Current.Modified), b.Current.Size)
		switch {
		case args[0] == "check":
			left++
		case !ok:
			line, left = line+"  NOT RESTORED: no version from before that time", left+1
		case pick.VersionID == b.Current.VersionID:
			line += "  unchanged: the content of that time is the current one"
		case !apply:
			line, left = line+"  would restore the content of "+stamp(pick.Modified), left+1
		default:
			if err := restoreBlock(ctx, client, bucketURL, pick, ak, sk); err != nil {
				line, left = line+"  NOT RESTORED: "+err.Error(), left+1
			} else {
				line += "  restored the content of " + stamp(pick.Modified)
			}
		}
		fmt.Fprintln(stdout, line)
	}
	fmt.Fprintf(stdout, "%d blocks, %d overwritten, %d sent twice with the same content (normal after a lost connection)\n", blocks, len(found), resent)
	switch {
	case args[0] == "restore" && !apply && len(found) > 0:
		fmt.Fprintln(stdout, "Nothing was changed. Add --apply to do it.")
	case args[0] == "restore" && apply && len(found) > 0:
		fmt.Fprintf(stdout, "%d brought back, %d not. Now empty the caches (server/RESTORE.md).\n", len(found)-left, left)
	}
	if left > 0 {
		return 1
	}
	return 0
}
