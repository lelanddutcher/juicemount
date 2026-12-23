package manager

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"
)

// dumpText is a metadata dump as juicefs writes it (pkg/meta/dump.go).
const dumpText = `{
  "Setting": {
    "Name": "zpool",
    "UUID": "11111111-2222-3333-4444-555555555555",
    "Storage": "minio",
    "Tags": {"a": ["{", "\"}"]}
  },
  "Counters": {
    "usedSpace": 1, "usedInodes": 2, "nextInodes": 3
  },
  "Sustained": [],
  "DelFiles": [],
  "FSTree": {
    "attr": {"inode":1,"type":"directory"},
    "entries": {
      "odd } \\ \" name": {
        "attr": {"inode":2,"type":"regular"},
        "chunks": [{"index":0,"slices":[{"id":1,"size":4,"len":4}]}]
      }
    }
  }
}
`

func gz(s string) []byte {
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	io.WriteString(w, s)
	w.Close()
	return b.Bytes()
}

var testDump = gz(dumpText)

func TestReadDump(t *testing.T) {
	flip := func(b []byte, i int) []byte {
		b = bytes.Clone(b)
		b[i] ^= 0xff
		return b
	}
	cases := []struct {
		name, problem string
		data          []byte
	}{
		{"whole", "", testDump},
		{"empty", dumpEmpty, nil},
		{"zeros", dumpNoGzip, make([]byte, 4096)},
		{"false content without gzip", dumpNoGzip, []byte("this is no dump, only text of some length")},
		{"cut in the middle", dumpCut, testDump[:len(testDump)/2]},
		{"cut before the checksum", dumpCut, testDump[:len(testDump)-8]},
		{"cut by one byte", dumpCut, testDump[:len(testDump)-1]},
		{"cut in the header", dumpCut, testDump[:4]},
		{"wrong checksum", dumpDamaged, flip(testDump, len(testDump)-6)},
		{"zero-filled end", dumpCut, append(bytes.Clone(testDump[:len(testDump)-40]), make([]byte, 40)...)},
		{"zeros after the end", dumpTrailing, append(bytes.Clone(testDump), make([]byte, 40)...)},
		{"a second stream", dumpTrailing, append(bytes.Clone(testDump), testDump...)},
		{"gzip of nothing", dumpNotADump, gz("")},
		{"gzip of zeros", dumpNotADump, gz(strings.Repeat("\x00", 1000))},
		{"gzip of other JSON", dumpNotADump, gz(`{"hello": {"x": 1}}`)},
		{"JSON not closed", dumpNotADump, gz(strings.TrimRight(dumpText, "\n}"))},
		{"JSON closed wrongly", dumpNotADump, gz(strings.Replace(dumpText, `"Sustained": []`, `"Sustained": [}`, 1))},
		{"text after the JSON", dumpNotADump, gz(dumpText + "x")},
		{"no file tree", dumpNotADump, gz(strings.Replace(dumpText, "FSTree", "Other", 1))},
		{"parts named only in a file name", dumpNotADump, gz(`{"Setting": {"Name":"zpool"}, "x": {"Counters": {}, "FSTree": {}}}`)},
		{"another volume", `it belongs to another volume ("other")`, gz(strings.Replace(dumpText, `"zpool"`, `"other"`, 1))},
	}
	for _, c := range cases {
		// Whole, and in pieces of one byte: the result must not depend on
		// where a read ends.
		for how, r := range map[string]io.Reader{"whole": bytes.NewReader(c.data), "bytewise": iotest.OneByteReader(bytes.NewReader(c.data))} {
			got, err := readDump(r, int64(len(c.data)), "zpool")
			if err != nil || got.Problem != c.problem {
				t.Errorf("%s, %s: problem %q err %v, want %q", c.name, how, got.Problem, err, c.problem)
			}
			if c.problem == "" && got.UUID != "11111111-2222-3333-4444-555555555555" {
				t.Errorf("%s, %s: UUID %q", c.name, how, got.UUID)
			}
		}
	}
	var s dumpScanner
	for i := range dumpText { // text pieces of one byte
		if !s.scan([]byte{dumpText[i]}) {
			t.Fatalf("scan refused the dump at byte %d", i)
		}
	}
	if !s.complete() || !bytes.HasPrefix(s.setting, []byte("{")) || !bytes.HasSuffix(s.setting, []byte("}\n  }")) {
		t.Errorf("bytewise scan: complete %v, setting %q", s.complete(), s.setting)
	}
}

// A connection that breaks off says nothing about the file.
func TestReadDumpNetworkFaultIsNoVerdict(t *testing.T) {
	broken := io.MultiReader(bytes.NewReader(testDump[:len(testDump)/2]), iotest.ErrReader(errors.New("connection reset")))
	if got, err := readDump(broken, int64(len(testDump)), "zpool"); err == nil || got.Problem != "" {
		t.Fatalf("got %+v err %v, want an error and no verdict", got, err)
	}
}

// fakeBucket serves meta/ with a listing and the objects, and counts reads.
type fakeBucket struct {
	mu    sync.Mutex
	objs  map[string][]byte
	reads atomic.Int32
	hold  chan struct{} // when set, an object's answer waits for it
	fail  atomic.Bool
}

func (f *fakeBucket) put(name string, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.objs == nil {
		f.objs = map[string][]byte{}
	}
	f.objs["zpool/meta/"+name] = data
}

func (f *fakeBucket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	etag := func(b []byte) string { return fmt.Sprintf(`"%x"`, md5.Sum(b)) }
	if r.URL.Query().Has("list-type") {
		fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated>`)
		for k, v := range f.objs {
			fmt.Fprintf(w, `<Contents><Key>%s</Key><Size>%d</Size><ETag>%s</ETag></Contents>`, k, len(v), etag(v))
		}
		fmt.Fprint(w, `</ListBucketResult>`)
		return
	}
	f.reads.Add(1)
	data, ok := f.objs[strings.TrimPrefix(r.URL.Path, "/zpool/")]
	if !ok || r.Header.Get("If-Match") != etag(data) || f.fail.Load() {
		w.WriteHeader(http.StatusPreconditionFailed)
		return
	}
	if f.hold != nil {
		f.mu.Unlock()
		<-f.hold
		f.mu.Lock()
	}
	w.Write(data)
}

// The newest dump is read once, however often the Overview asks, and again
// only when the object changes.
func TestMetaBackupProbeReadsEachDumpOnce(t *testing.T) {
	f := &fakeBucket{}
	f.put("dump-2026-12-16-060000.json.gz", testDump)
	srv := httptest.NewServer(f)
	defer srv.Close()
	clock := time.Date(2026, 12, 16, 7, 0, 0, 0, time.UTC)
	probe := metaBackupProbe(srv.URL+"/zpool", "zpool", "ak", "sk", func() time.Time { return clock })
	ask := func(want string, reads int32) MetaBackupSection {
		t.Helper()
		got := probe(context.Background())
		if got.Status != want || f.reads.Load() != reads {
			t.Fatalf("status %s after %d reads, want %s after %d: %+v", got.Status, f.reads.Load(), want, reads, got)
		}
		return got
	}
	for i := 0; i < 50; i++ {
		ask(metaBackupOK, 1)
		clock = clock.Add(2 * time.Minute) // past the listing's cache time
	}
	// The same name, other content.
	f.put("dump-2026-12-16-060000.json.gz", testDump[:len(testDump)/2])
	clock = clock.Add(2 * time.Minute)
	got := ask(metaBackupBad, 2)
	if len(got.notes) != 1 || !strings.Contains(got.notes[0].Message, dumpCut) {
		t.Fatalf("notes: %+v", got.notes)
	}
	// A new, whole dump.
	f.put("dump-2026-12-16-080000.json.gz", testDump)
	clock = clock.Add(2 * time.Minute)
	ask(metaBackupOK, 3)
	// A newer broken one: the older one, already read, is named as usable.
	f.put("dump-2026-12-16-083000.json.gz", make([]byte, 100))
	clock = clock.Add(2 * time.Minute)
	got = ask(metaBackupBad, 4)
	if !strings.Contains(got.notes[0].Message, "can be used is dump-2026-12-16-080000.json.gz") {
		t.Fatalf("notes: %+v", got.notes)
	}
}

// A big dump does not hold up the Overview: the first answer comes after
// dumpFirstWait, the next ones at once, and none of them says ok.
func TestMetaBackupProbeDoesNotWaitForABigDump(t *testing.T) {
	f := &fakeBucket{hold: make(chan struct{})}
	f.put("dump-2026-12-16-060000.json.gz", testDump)
	srv := httptest.NewServer(f)
	defer srv.Close()
	clock := time.Date(2026, 12, 16, 7, 0, 0, 0, time.UTC)
	probe := metaBackupProbe(srv.URL+"/zpool", "zpool", "ak", "sk", func() time.Time { return clock })
	for i, limit := range []time.Duration{dumpFirstWait + time.Second, dumpFirstWait / 2, dumpFirstWait / 2} {
		start := time.Now()
		got := probe(context.Background())
		if took := time.Since(start); got.Status != metaBackupChecking || took > limit {
			t.Fatalf("answer %d: %s after %v, want checking within %v", i, got.Status, took, limit)
		}
	}
	close(f.hold)
	deadline := time.Now().Add(10 * time.Second)
	for probe(context.Background()).Status != metaBackupOK {
		if time.Now().After(deadline) {
			t.Fatal("the result never arrived")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if n := f.reads.Load(); n != 1 {
		t.Fatalf("%d reads, want 1", n)
	}
}

// A read that fails is "unknown", not a verdict, and is not repeated at once.
func TestMetaBackupProbeReadFailure(t *testing.T) {
	f := &fakeBucket{}
	f.fail.Store(true)
	f.put("dump-2026-12-16-060000.json.gz", testDump)
	srv := httptest.NewServer(f)
	defer srv.Close()
	clock := time.Date(2026, 12, 16, 7, 0, 0, 0, time.UTC)
	probe := metaBackupProbe(srv.URL+"/zpool", "zpool", "ak", "sk", func() time.Time { return clock })
	for i := 0; i < 3; i++ {
		if got := probe(context.Background()); got.Status != metaBackupUnknown || f.reads.Load() != 1 {
			t.Fatalf("poll %d: %+v after %d reads", i, got, f.reads.Load())
		}
	}
	f.fail.Store(false)
	clock = clock.Add(dumpRetryAfter + time.Second)
	if got := probe(context.Background()); got.Status != metaBackupOK {
		t.Fatalf("after the retry time: %+v", got)
	}
}
