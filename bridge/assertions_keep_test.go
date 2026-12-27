package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

func postAssertion(t *testing.T, body string) map[string]any {
	t.Helper()
	rr := httptest.NewRecorder()
	handleAssertionsHTTP(rr, httptest.NewRequest("POST", "/assertions", strings.NewReader(body)))
	if rr.Code != 200 {
		t.Fatalf("status %d: %s", rr.Code, rr.Body)
	}
	var m map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

// fullSidecar is a file as a consumer keeps it: data of a person and of a machine,
// keys from a later version, numbers that a float64 cannot hold.
const fullSidecar = `{
  "schema_version" : 7,
  "media": {"filename": "clip_205.mov", "bytes": 9007199254740993, "fps": 23.976},
  "user": {
    "title": "Morning <light> & fog", "notes": "line 1\nline 2 \u00e9", "rating": 3, "keywords": [],
    "markers": [{"at": 12.500, "text": "here"}, {"at": 1e3, "text": null}],
    "field_clocks": {"title": 12345678901234567890}
  },
  "ai": {"transcript": [{"t0": 0.10, "t1": 1.0, "text": "hello"}], "summary": ""},
  "extensions": {"a later key": [true, null, {"deep": [[1]]}]}
}
`

// This is the promise behind the word "assertions-keep-unknown" in /whoami
// (contract ASSERTIONS_SIDECAR.md, section 8): each kind of assertion and a
// retraction leave every other byte of a consumer's file as it was. Do not take the
// word out of the test to make it pass; a server that breaks this must not say it.
func TestContractAssertionsKeepUnknown(t *testing.T) {
	mount, restore := seedAdditive(t)
	defer restore()
	rr := httptest.NewRecorder()
	handleWhoamiHTTP(rr, httptest.NewRequest("GET", "/whoami", nil))
	if !strings.Contains(rr.Body.String(), `"assertions-keep-unknown"`) {
		t.Errorf("/whoami does not say the word: %s", rr.Body)
	}

	p := filepath.Join(mount, "Project_Foo", "clip_205.mov.logger.json")
	if err := os.WriteFile(p, []byte(fullSidecar), 0o644); err != nil {
		t.Fatal(err)
	}
	head := strings.TrimSuffix(fullSidecar, "\n}\n")
	kinds := []struct{ namespace, key, value string }{
		{"rating", "value", "5"},
		{"pick", "value", "true"},
		{"color", "value", `"red"`},
		{"log_profile", "value", "9007199254740993"},
		{"person", "c_3f", `"Bob <b> & co"`},
		{"rating", "value", "null"}, // a retraction stays in the list
	}
	want := map[string]string{}
	for i, k := range kinds {
		at := fmt.Sprintf("2026-06-27T18:4%d:00Z", i)
		out := postAssertion(t, fmt.Sprintf(`{"inode":1180621,"namespace":%q,"key":%q,"value":%s,"asserted_by":"a","asserted_at":%q}`,
			k.namespace, k.key, k.value, at))
		if out["accepted"] != true {
			t.Errorf("%s: answer %v", k.namespace, out)
		}
		want[k.namespace] = k.value
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		tail, same := strings.CutPrefix(string(raw), head+`,
  "assertions": `)
		if !same {
			t.Fatalf("%s %s changed another byte of the file:\n%s", k.namespace, k.value, raw)
		}
		var list []struct {
			Namespace string          `json:"namespace"`
			Value     json.RawMessage `json:"value"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSuffix(tail, "\n}\n")), &list); err != nil {
			t.Fatalf("%s: %v\n%s", k.namespace, err, raw)
		}
		got := map[string]string{}
		for _, a := range list {
			var v bytes.Buffer // the text of the file can write < as \u003c
			if err := json.Compact(&v, a.Value); err != nil {
				t.Fatal(err)
			}
			got[a.Namespace] = strings.NewReplacer(`\u003c`, "<", `\u003e`, ">", `\u0026`, "&").Replace(v.String())
		}
		if len(list) != len(want) || !maps.Equal(got, want) {
			t.Errorf("after %s the file has %v, want %v", k.namespace, got, want)
		}
	}

	// A file that does not parse stays as it is, and the client hears it: neither the
	// file nor the index has the value.
	broken := fullSidecar[:200]
	if err := os.WriteFile(p, []byte(broken), 0o644); err != nil {
		t.Fatal(err)
	}
	rr = httptest.NewRecorder()
	handleAssertionsHTTP(rr, httptest.NewRequest("POST", "/assertions", strings.NewReader(
		`{"inode":1180621,"namespace":"later","key":"value","value":false,"asserted_by":"a","asserted_at":"2026-06-27T19:00:00Z"}`)))
	if rr.Code != http.StatusConflict {
		t.Errorf("status %d: %s", rr.Code, rr.Body)
	}
	if raw, err := os.ReadFile(p); err != nil || string(raw) != broken {
		t.Errorf("a file that does not parse is now %s (%v)", raw, err)
	}
	rr = httptest.NewRecorder()
	handleAssertionsHTTP(rr, httptest.NewRequest("GET", "/assertions?inode=1180621", nil))
	if !strings.Contains(rr.Body.String(), `"person"`) || strings.Contains(rr.Body.String(), `"later"`) {
		t.Errorf("the index has %s", rr.Body)
	}
}

// The other program saved the sidecar a moment ago and this Mac has not uploaded it: the
// volume has no file yet. The rating goes into that save, and the save stays whole.
// An edit on the FUSE path made a second file here, without the title.
func TestAssertionPostGoesIntoASaveThatWaits(t *testing.T) {
	mount, restore := seedAdditive(t)
	defer restore()
	globalMu.Lock()
	store, srv := globalStore, globalServer
	globalMu.Unlock()
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	spool, err := jmnfs.NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	srv.Handler().SetSpool(spool, nil)

	rel := "Project_Foo/clip_205.mov.logger.json"
	if err := srv.Handler().EditFile([]string{rel}, 1<<20, func([]byte) ([]byte, error) { return []byte(fullSidecar), nil }); err != nil {
		t.Fatal(err)
	}
	postAssertion(t, `{"inode":1180621,"namespace":"rating","key":"value","value":4,"asserted_by":"a","asserted_at":"2026-06-27T18:40:00Z"}`)
	if !spool.HasPending(rel) {
		t.Error("nothing waits for its upload")
	}
	if _, err := os.Stat(filepath.Join(mount, rel)); !os.IsNotExist(err) {
		t.Errorf("a sidecar is on the volume beside the save that waits: %v", err)
	}
	var now string
	if err := srv.Handler().EditFile([]string{rel}, 1<<20, func(old []byte) ([]byte, error) { now = string(old); return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(now, strings.TrimSuffix(fullSidecar, "\n}\n")+",\n  \"assertions\": ") || !strings.Contains(now, `"value": 4`) {
		t.Errorf("the save is now\n%s", now)
	}
}
