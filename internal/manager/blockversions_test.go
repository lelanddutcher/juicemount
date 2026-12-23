package manager

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

// versionedBucket is a small object store with versions, for the listing (two
// entries a page), the versioning state and a copy from an old version.
type versionedBucket struct {
	off     bool
	denied  bool
	entries []string // "<kind> <key> <id> <etag> <minute>", listing order
	copies  []string
	copyErr bool
}

func (b *versionedBucket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	switch {
	case b.denied:
		w.WriteHeader(403)
		fmt.Fprint(w, `<Error><Code>AccessDenied</Code></Error>`)
	case r.Method == http.MethodPut:
		b.copies = append(b.copies, r.Header.Get("X-Amz-Copy-Source")+" > "+r.URL.Path)
		if b.copyErr {
			fmt.Fprint(w, `<Error><Code>InternalError</Code></Error>`)
			return
		}
		_, id, _ := strings.Cut(r.Header.Get("X-Amz-Copy-Source"), "versionId=")
		for _, e := range b.entries {
			if f := strings.Fields(e); f[2] == id {
				fmt.Fprintf(w, `<CopyObjectResult><ETag>%s</ETag></CopyObjectResult>`, f[3])
			}
		}
	case q.Has("versioning") && b.off:
		fmt.Fprint(w, `<VersioningConfiguration/>`)
	case q.Has("versioning"):
		fmt.Fprint(w, `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)
	default:
		i := 0
		if m := q.Get("version-id-marker"); m != "" {
			for ; strings.Fields(b.entries[i])[2] != m; i++ {
			}
			i++
		}
		end := min(i+2, len(b.entries))
		fmt.Fprint(w, `<ListVersionsResult><Name>zpool</Name>`)
		for _, e := range b.entries[i:end] {
			f := strings.Fields(e)
			fmt.Fprintf(w, `<%s><Key>%s</Key><VersionId>%s</VersionId><ETag>%s</ETag><Size>4</Size><LastModified>2026-12-23T10:%s:00.000Z</LastModified></%s>`, f[0], f[1], f[2], f[3], f[4], f[0])
		}
		if end < len(b.entries) {
			f := strings.Fields(b.entries[end-1])
			fmt.Fprintf(w, `<IsTruncated>true</IsTruncated><NextKeyMarker>%s</NextKeyMarker><NextVersionIdMarker>%s</NextVersionIdMarker>`, f[1], f[2])
		}
		fmt.Fprint(w, `</ListVersionsResult>`)
	}
}

func runBlocks(t *testing.T, b *versionedBucket, args ...string) (int, string, string) {
	t.Helper()
	srv := httptest.NewServer(b)
	defer srv.Close()
	t.Setenv("JM_OBJ_BUCKET_URL", srv.URL+"/zpool")
	t.Setenv("JM_VOL_NAME", "zpool")
	t.Setenv("JM_OBJ_GC_ACCESS_KEY", "ak")
	t.Setenv("JM_OBJ_GC_SECRET_KEY", "sk")
	var out, errs bytes.Buffer
	code := BlocksCommand(args, &out, &errs)
	return code, out.String(), errs.String()
}

func blockHistory() []string {
	return []string{
		"Version c/1_0_4 a1 good 10", // written once
		"Version c/2_0_4 b3 bad2 30", // written over twice, across a page end
		"Version c/2_0_4 b2 bad1 20",
		"Version c/2_0_4 b1 good 10",
		"Version c/3_0_4 c2 good 11", // sent again after a lost answer
		"Version c/3_0_4 c1 good 10",
		"DeleteMarker c/4_0_4 d3 - 30", // written over, then deleted: no file uses it
		"Version c/4_0_4 d2 bad 20",
		"Version c/4_0_4 d1 good 10",
		"Version c/5_0_4 e3 good 30", // already brought back
		"Version c/5_0_4 e2 bad 20",
		"Version c/5_0_4 e1 good 10",
		"Version c/6_0_4 f2 bad 20",
		"Version c/6_0_4 f1 good 10",
	}
}

func TestBlocksCheck(t *testing.T) {
	code, out, errs := runBlocks(t, &versionedBucket{entries: blockHistory()}, "check")
	if code != 1 || !strings.HasPrefix(out, "c/2_0_4  first 2026-12-23T10:10:00Z (4 bytes)  now 2026-12-23T10:30:00Z (4 bytes)\nc/6_0_4  ") ||
		!strings.HasSuffix(out, "6 blocks, 2 overwritten, 1 sent twice with the same content (normal after a lost connection)\n") || strings.Count(out, "\n") != 3 {
		t.Fatalf("exit %d\n%s%s", code, out, errs)
	}
	if code, out, _ := runBlocks(t, &versionedBucket{entries: blockHistory()[:1]}, "check"); code != 0 || !strings.HasPrefix(out, "1 blocks, 0 overwritten") {
		t.Fatalf("nothing overwritten: exit %d\n%s", code, out)
	}
	if code, _, errs := runBlocks(t, &versionedBucket{off: true}, "check"); code != 2 || !strings.Contains(errs, "keeps no old versions") {
		t.Fatalf("versions off: exit %d\n%s", code, errs)
	}
	if code, _, errs := runBlocks(t, &versionedBucket{denied: true}, "check"); code != 2 || !strings.Contains(errs, "AccessDenied") {
		t.Fatalf("no right: exit %d\n%s", code, errs)
	}
}

func TestBlocksRestore(t *testing.T) {
	from := func(id, key string) string { return "/zpool/" + key + "?versionId=" + id + " > /zpool/" + key }
	for _, c := range []struct {
		name   string
		args   []string
		copies []string
		code   int
		says   string
	}{
		{"shows only", nil, nil, 1, "Nothing was changed. Add --apply"},
		{"first content of all", []string{"--apply"}, []string{from("b1", "c/2_0_4"), from("f1", "c/6_0_4")}, 0, "2 brought back, 0 not"},
		{"one block", []string{"--apply", "c/6_0_4"}, []string{from("f1", "c/6_0_4")}, 0, "1 brought back, 0 not"},
		{"content at a time", []string{"--apply", "--before", "2026-12-23T10:25:00Z", "c/2_0_4"}, []string{from("b2", "c/2_0_4")}, 0, "1 brought back"},
		{"nothing from before that time", []string{"--apply", "--before", "2026-12-23T10:05:00Z", "c/2_0_4"}, nil, 1, "NOT RESTORED: no version from before that time"},
		{"a block that is fine", []string{"--apply", "c/1_0_4", "c/2_0_4"}, nil, 2, "c/1_0_4 is not an overwritten block; nothing was changed"},
		{"bad time", []string{"--before", "yesterday"}, nil, 2, "is not a time"},
	} {
		b := &versionedBucket{entries: blockHistory()}
		code, out, errs := runBlocks(t, b, append([]string{"restore"}, c.args...)...)
		if code != c.code || strings.Join(b.copies, "\n") != strings.Join(c.copies, "\n") || !strings.Contains(out+errs, c.says) {
			t.Errorf("%s: exit %d, want %d; copies %q, want %q\n%s%s", c.name, code, c.code, b.copies, c.copies, out, errs)
		}
	}
	// An error after the 200 is no success.
	b := &versionedBucket{entries: blockHistory(), copyErr: true}
	if code, out, _ := runBlocks(t, b, "restore", "--apply"); code != 1 || !strings.Contains(out, "0 brought back, 2 not") {
		t.Errorf("failed copy: exit %d\n%s", code, out)
	}
}

func TestBlockVersionsProbe(t *testing.T) {
	b := &versionedBucket{}
	srv := httptest.NewServer(b)
	defer srv.Close()
	clock := time.Now()
	probe := blockVersionsProbe(srv.URL+"/zpool", "ak", "sk", func() time.Time { return clock })
	b.denied = true
	if got := probe(context.Background()); got != blockVersionsUnknown {
		t.Errorf("denied: %s", got)
	}
	b.denied = false
	if got := probe(context.Background()); got != blockVersionsOn {
		t.Errorf("on: %s", got)
	}
	b.off = true
	if got := probe(context.Background()); got != blockVersionsOn {
		t.Errorf("within the cache time: %s", got)
	}
	clock = clock.Add(blockVersionsTTL)
	if got := probe(context.Background()); got != blockVersionsOff {
		t.Errorf("off: %s", got)
	}
	if got := blockVersionsProbe("", "", "", time.Now)(context.Background()); got != blockVersionsUnknown {
		t.Errorf("not configured: %s", got)
	}
}

// TestDumpReadSpeed measures the check on a real or made-up dump:
// JM_DUMP_FILE=/path go test -run TestDumpReadSpeed -v ./internal/manager
func TestDumpReadSpeed(t *testing.T) {
	name := os.Getenv("JM_DUMP_FILE")
	if name == "" {
		t.Skip("set JM_DUMP_FILE")
	}
	f, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	st, _ := f.Stat()
	start := time.Now()
	got, err := readDump(f, st.Size(), "zpool")
	t.Logf("%d bytes in %v: %+v err %v", st.Size(), time.Since(start), got, err)
}
