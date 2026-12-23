package manager

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// versionedBucket is a small object store with versions: the listing (two
// entries a page), the versioning state, the expiry rule, a read of an old
// version, and a copy of one, which becomes the newest version. Its "ETag" is
// the content, or <content>-2 for a block that was written in parts.
type versionedBucket struct {
	off     bool
	denied  bool
	days    int      // of the expiry rule, 0 = no rule
	entries []string // "<kind> <key> <id> <etag> <day>T<hour>", listing order
	copies  []string
	copyErr bool
}

func (b *versionedBucket) entry(id string) []string {
	for _, e := range b.entries {
		if f := strings.Fields(e); f[2] == id {
			return f
		}
	}
	return nil
}

func content(etag string) string { return strings.TrimSuffix(etag, "-2") }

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
		f := b.entry(id)
		made := fmt.Sprintf("copy%d", len(b.copies))
		for i, e := range b.entries {
			if strings.Fields(e)[1] == f[1] { // before the block's other versions
				b.entries = slices.Insert(b.entries, i, fmt.Sprintf("Version %s %s %s 20T%02d", f[1], made, content(f[3]), len(b.copies)))
				break
			}
		}
		w.Header().Set("X-Amz-Version-Id", made)
		fmt.Fprintf(w, `<CopyObjectResult><ETag>%s</ETag></CopyObjectResult>`, content(f[3]))
	case q.Has("versionId"):
		fmt.Fprint(w, content(b.entry(q.Get("versionId"))[3])[:4])
	case q.Has("versioning") && b.off:
		fmt.Fprint(w, `<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>`)
	case q.Has("versioning"):
		fmt.Fprint(w, `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)
	case q.Has("lifecycle") && b.days == 0:
		w.WriteHeader(404)
		fmt.Fprint(w, `<Error><Code>NoSuchLifecycleConfiguration</Code></Error>`)
	case q.Has("lifecycle"):
		fmt.Fprintf(w, `<LifecycleConfiguration><Rule><Status>Disabled</Status><NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration></Rule>
			<Rule><Status>Enabled</Status><Filter><Prefix>other/</Prefix></Filter><NoncurrentVersionExpiration><NoncurrentDays>2</NoncurrentDays></NoncurrentVersionExpiration></Rule>
			<Rule><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><NoncurrentVersionExpiration><NoncurrentDays>%d</NoncurrentDays></NoncurrentVersionExpiration></Rule></LifecycleConfiguration>`, b.days)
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
			fmt.Fprintf(w, `<%s><Key>%s</Key><VersionId>%s</VersionId><ETag>%s</ETag><Size>4</Size><LastModified>2026-11-%s:00:00.500Z</LastModified></%s>`, f[0], f[1], f[2], f[3], f[4], f[0])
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

// Contents, as the MD5 that is a block's ETag.
var good, bad1, bad2 = strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("c", 32)

func version(key, id, etag, at string) string {
	return "Version " + key + " " + id + " " + etag + " " + at
}

func manyBlocks() []string {
	return []string{
		version("c/1_0_4", "a1", good, "10T10"), // written once
		version("c/2_0_4", "b3", bad2, "12T10"), // written over twice, across a page end
		version("c/2_0_4", "b2", bad1, "11T10"),
		version("c/2_0_4", "b1", good, "10T10"),
		version("c/3_0_4", "c2", good, "10T11"), // sent again after a lost answer
		version("c/3_0_4", "c1", good, "10T10"),
		"DeleteMarker c/4_0_4 d3 - 12T10", // written over, then deleted: no file uses it
		version("c/4_0_4", "d2", bad1, "11T10"),
		version("c/4_0_4", "d1", good, "10T10"),
		version("c/5_0_4", "e3", good, "12T10"), // already brought back
		version("c/5_0_4", "e2", bad1, "11T10"),
		version("c/5_0_4", "e1", good, "10T10"),
		version("c/6_0_4", "f2", bad1, "11T10"),
		version("c/6_0_4", "f1", good, "10T10"),
	}
}

func TestBlocksCheck(t *testing.T) {
	code, out, errs := runBlocks(t, &versionedBucket{days: 8, entries: manyBlocks()}, "check")
	if want := `c/2_0_4  written over 2 times, first 2026-11-11T10:00:00Z, last 2026-11-12T10:00:00Z  the content from before that can be brought back until 2026-11-19
c/6_0_4  written over 2026-11-11T10:00:00Z  the content from before that can be brought back until 2026-11-19
6 blocks, 2 overwritten, 1 brought back, 1 sent twice with the same content (normal after a lost connection)
`; code != 1 || out != want {
		t.Fatalf("exit %d\n%s%s", code, out, errs)
	}
	if code, out, _ := runBlocks(t, &versionedBucket{entries: manyBlocks()}, "check"); code != 1 || !strings.Contains(out, "brought back at any time") {
		t.Fatalf("no expiry rule: exit %d\n%s", code, out)
	}
	if code, out, _ := runBlocks(t, &versionedBucket{entries: manyBlocks()[:1]}, "check"); code != 0 || !strings.HasPrefix(out, "1 blocks, 0 overwritten") {
		t.Fatalf("nothing overwritten: exit %d\n%s", code, out)
	}
	// Suspended versions keep nothing.
	if code, _, errs := runBlocks(t, &versionedBucket{off: true}, "check"); code != 2 || !strings.Contains(errs, "keeps no old versions") {
		t.Fatalf("versions suspended: exit %d\n%s", code, errs)
	}
	if code, _, errs := runBlocks(t, &versionedBucket{denied: true}, "check"); code != 2 || !strings.Contains(errs, "AccessDenied") {
		t.Fatalf("no right: exit %d\n%s", code, errs)
	}
}

func TestBlocksRestore(t *testing.T) {
	from := func(id, key string) string { return "/zpool/" + key + "?versionId=" + id + " > /zpool/" + key }
	twice := []string{version("c/2_0_4", "b3", bad2, "12T10"), version("c/2_0_4", "b2", bad1, "11T10"), version("c/2_0_4", "b1", good, "10T10")}
	const day10, day11 = "2026-11-10T12:00:00Z", "2026-11-11T12:00:00Z"
	for _, c := range []struct {
		name    string
		entries []string
		args    []string
		copies  []string
		code    int
		says    string
	}{
		{"no time", manyBlocks(), []string{"--apply"}, nil, 2, "restore needs --before TIME"},
		{"bad time", manyBlocks(), []string{"--before", "yesterday"}, nil, 2, "is not a time"},
		{"a time in the future", manyBlocks(), []string{"--apply", "--before", time.Now().Add(time.Hour).UTC().Format(time.RFC3339)}, nil, 2, "is in the future; nothing was changed"},
		{"shows only", manyBlocks(), []string{"--before", day10}, nil, 1, "2 to put back, 1 already right, 0 NOT RESTORED\nNothing was changed. Add --apply"},
		{"all blocks", manyBlocks(), []string{"--apply", "--before", day10}, []string{from("b1", "c/2_0_4"), from("f1", "c/6_0_4")}, 0, "2 put back, 1 already right, 0 NOT RESTORED"},
		{"one block", manyBlocks(), []string{"--apply", "--before", day10, "c/6_0_4"}, []string{from("f1", "c/6_0_4")}, 0, "1 put back"},
		{"no such block", manyBlocks(), []string{"--apply", "--before", day10, "c/9_0_4", "c/2_0_4"}, nil, 2, "c/9_0_4 is not a block of this volume; nothing was changed"},
		{"a deleted block", manyBlocks(), []string{"--apply", "--before", day10, "c/4_0_4"}, nil, 2, "c/4_0_4 is not a block of this volume; nothing was changed"},
		// The time that check prints is the time to ask for.
		{"the second of the overwriting", manyBlocks()[12:], []string{"--apply", "--before", "2026-11-11T10:00:00Z"}, []string{from("f1", "c/6_0_4")}, 0, "1 put back"},
		{"written over twice, before the first", twice, []string{"--apply", "--before", day10}, []string{from("b1", "c/2_0_4")}, 0, "1 put back"},
		{"written over twice, between", twice, []string{"--apply", "--before", day11}, []string{from("b2", "c/2_0_4")}, 0, "1 put back"},
		{"written over twice, the first content has left", twice[:2], []string{"--apply", "--before", day10}, nil, 1, "NOT RESTORED: no content from before that time is kept (the oldest one is from 2026-11-11T10:00:00Z)"},
		{"brought back before, the first content has left", manyBlocks()[9:11], []string{"--apply", "--before", day10}, nil, 1, "0 put back, 0 already right, 1 NOT RESTORED"},
		{"written over before that time", twice[1:], []string{"--apply", "--before", day11}, nil, 0, "0 put back, 1 already right"},
		{"only the wrong content is left", twice[1:2], []string{"--apply", "--before", day10, "c/2_0_4"}, nil, 1, "NOT RESTORED"},
		{"sent again with equal content", manyBlocks()[4:6], []string{"--apply", "--before", "2026-11-10T10:30:00Z", "c/3_0_4"}, nil, 0, "0 put back, 1 already right"},
		{"sent again, no block named", manyBlocks()[4:6], []string{"--apply", "--before", "2026-11-10T10:30:00Z"}, nil, 0, "Of 0 with other content"},
		{"undo of a restore", manyBlocks()[9:12], []string{"--apply", "--before", "2026-11-12T10:00:00Z", "c/5_0_4"}, []string{from("e2", "c/5_0_4")}, 0, "1 put back"},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := &versionedBucket{days: 8, entries: c.entries}
			args := append([]string{"restore"}, c.args...)
			dry := slices.DeleteFunc(slices.Clone(args), func(a string) bool { return a == "--apply" })
			_, shown, _ := runBlocks(t, b, dry...)
			if len(b.copies) > 0 {
				t.Fatalf("without --apply: copies %q", b.copies)
			}
			code, out, errs := runBlocks(t, b, args...)
			if code != c.code || !slices.Equal(b.copies, c.copies) || !strings.Contains(out+errs, c.says) {
				t.Fatalf("exit %d, want %d; copies %q, want %q\n%s%s", code, c.code, b.copies, c.copies, out, errs)
			}
			if !slices.Contains(args, "--apply") {
				return
			}
			// What was shown is what was done.
			lines := func(s string) string {
				var l []string
				for _, x := range strings.Split(s, "\n") {
					if strings.HasPrefix(x, "c/") {
						l = append(l, strings.Replace(x, "would put back", "put back", 1))
					}
				}
				return strings.Join(l, "\n")
			}
			if lines(shown) != lines(out) {
				t.Errorf("shown:\n%s\ndone:\n%s", shown, out)
			}
			// A second run changes nothing.
			b.copies = nil
			if again, out, _ := runBlocks(t, b, args...); again != c.code || len(b.copies) > 0 {
				t.Errorf("second run: exit %d, copies %q\n%s", again, b.copies, out)
			}
		})
	}
	// An error after the 200 is no success.
	b := &versionedBucket{entries: manyBlocks(), copyErr: true}
	if code, out, _ := runBlocks(t, b, "restore", "--apply", "--before", day10); code != 1 || !strings.Contains(out, "0 put back, 1 already right, 2 NOT RESTORED") {
		t.Errorf("failed copy: exit %d\n%s", code, out)
	}
}

// The ETag of a block that was written in parts is no hash of its content, and
// its copy gets another one.
func TestBlocksWrittenInParts(t *testing.T) {
	b := &versionedBucket{days: 8, entries: []string{version("c/7_0_4", "g2", bad1, "11T10"), version("c/7_0_4", "g1", good+"-2", "10T10")}}
	if code, out, _ := runBlocks(t, b, "check"); code != 1 || !strings.Contains(out, "1 overwritten") {
		t.Fatalf("check: exit %d\n%s", code, out)
	}
	args := []string{"restore", "--apply", "--before", "2026-11-10T12:00:00Z"}
	for _, want := range []string{"1 put back, 0 already right", "0 put back, 1 already right"} {
		if code, out, errs := runBlocks(t, b, args...); code != 0 || !strings.Contains(out, want) {
			t.Fatalf("want %s; exit %d\n%s%s", want, code, out, errs)
		}
	}
	if code, out, _ := runBlocks(t, b, "check"); code != 0 || !strings.Contains(out, "0 overwritten, 1 brought back") {
		t.Fatalf("check afterwards: exit %d\n%s", code, out)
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
