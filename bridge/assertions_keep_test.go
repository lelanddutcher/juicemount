package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
	key, want := "", map[string]string{}
	for i, k := range kinds {
		at := fmt.Sprintf("2026-06-27T18:4%d:00Z", i)
		out := postAssertion(t, fmt.Sprintf(`{"inode":1180621,"namespace":%q,"key":%q,"value":%s,"asserted_by":"a","asserted_at":%q}`,
			k.namespace, k.key, k.value, at))
		if out["accepted"] != true {
			t.Errorf("%s: answer %v", k.namespace, out)
		}
		key, _ = out["asset_key"].(string)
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
			got[a.Namespace] = string(a.Value)
		}
		if len(list) != len(want) || !maps.Equal(got, want) {
			t.Errorf("after %s the file has %v, want %v", k.namespace, got, want)
		}
	}

	// The answer to the last one got lost, and the client sends it again.
	last := kinds[len(kinds)-1]
	if out := postAssertion(t, fmt.Sprintf(`{"inode":1180621,"namespace":%q,"key":%q,"value":%s,"asserted_by":"a","asserted_at":"2026-06-27T18:4%d:00Z"}`,
		last.namespace, last.key, last.value, len(kinds)-1)); out["accepted"] != true {
		t.Errorf("the same again: %v", out)
	}

	// A file that cannot take the value stays as it is, and the client hears it: neither
	// the file nor the index has the value. It can try again when a program is only at
	// work on the file (503), else the file must change first (409).
	globalMu.Lock()
	store := globalStore
	globalMu.Unlock()
	now, before := time.Now(), time.Now().Add(-2*sidecarCutOffWait)
	for text, status := range map[string]int{
		fullSidecar[:200]:        http.StatusServiceUnavailable,
		fullSidecar[:201]:        http.StatusConflict, // of long ago: nobody writes the rest
		"":                       http.StatusServiceUnavailable,
		`["not an object"]`:      http.StatusConflict,
		`{"assertions": "text"}`: http.StatusConflict,
		`{"pad":"` + strings.Repeat("x", maxSidecarBytes) + `"}`: http.StatusConflict,
	} {
		date := now
		if text == fullSidecar[:201] {
			date = before
		}
		row := *store.LookupByPath("Project_Foo/clip_205.mov.logger.json")
		row.Size, row.Mtime = int64(len(text)), date
		if err := errors.Join(os.WriteFile(p, []byte(text), 0o644), os.Chtimes(p, date, date), store.Insert(&row)); err != nil {
			t.Fatal(err)
		}
		rr := httptest.NewRecorder()
		handleAssertionsHTTP(rr, httptest.NewRequest("POST", "/assertions", strings.NewReader(
			`{"inode":1180621,"namespace":"later","key":"value","value":false,"asserted_by":"a","asserted_at":"2026-06-27T19:00:00Z"}`)))
		if rr.Code != status {
			t.Errorf("%.30q: status %d, want %d: %s", text, rr.Code, status, rr.Body)
		}
		if raw, err := os.ReadFile(p); err != nil || string(raw) != text {
			t.Errorf("%.30q is now %.30q (%v)", text, raw, err)
		}
	}
	rr = httptest.NewRecorder()
	handleAssertionsHTTP(rr, httptest.NewRequest("GET", "/assertions?asset_key="+url.QueryEscape(key), nil))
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

func postStatus(body string) int {
	rr := httptest.NewRecorder()
	handleAssertionsHTTP(rr, httptest.NewRequest("POST", "/assertions", strings.NewReader(body)))
	return rr.Code
}

// Two cards have a clip with one name. Each keeps its own rating, also when nothing
// can read the clips and the key comes from their place.
func TestAssertionsOfEqualNames(t *testing.T) {
	mount, restore := seedAdditive(t)
	defer restore()
	globalMu.Lock()
	store := globalStore
	globalFUSEPath = "" // as with JM_ENGINE=direct: the handler must not need it
	globalMu.Unlock()
	for i, dir := range []string{"Card_A", "Card_B"} {
		if err := os.MkdirAll(filepath.Join(mount, dir), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(mount, dir, "C0001.MP4"), []byte("bytes of "+dir), 0o644); err != nil {
			t.Fatal(err)
		}
		listFolder(t, store, mount, dir)
		size := int64(len("bytes of " + dir))
		if dir == "Card_B" {
			size = 5 // the list is behind: the clip cannot be hashed as it is listed
		}
		store.InsertToCache(&metadata.Entry{Path: dir + "/C0001.MP4", Name: "C0001.MP4", ParentPath: dir, Size: size, Inode: uint64(700 + i), Mtime: time.Unix(1, 0)})
	}
	keys := map[any]bool{}
	for i, value := range []string{"5", "1"} {
		out := postAssertion(t, fmt.Sprintf(`{"inode":%d,"namespace":"rating","key":"value","value":%s,"asserted_by":"a","asserted_at":"2026-06-27T18:40:00Z"}`, 700+i, value))
		if out["accepted"] != true {
			t.Errorf("clip %d: %v", i, out)
		}
		keys[out["asset_key"]] = true
	}
	if len(keys) != 2 {
		t.Errorf("the two clips have the keys %v", keys)
	}
	for i, want := range []string{`"value":5`, `"value":1`} {
		rr := httptest.NewRecorder()
		handleAssertionsHTTP(rr, httptest.NewRequest("GET", fmt.Sprintf("/assertions?inode=%d", 700+i), nil))
		if !strings.Contains(rr.Body.String(), want) {
			t.Errorf("clip %d has %s", i, rr.Body)
		}
	}
	for _, dir := range []string{"Card_A", "Card_B"} {
		if _, err := os.Stat(filepath.Join(mount, dir, "C0001.MP4.logger.json")); err != nil {
			t.Error(err)
		}
		if left, _ := filepath.Glob(filepath.Join(mount, dir, ".jm-*")); len(left) != 0 {
			t.Errorf("temporary files stay: %q", left)
		}
	}
}

// Only a file on the volume gets a sidecar.
func TestAssertionPathsOutsideTheVolume(t *testing.T) {
	mount, restore := seedAdditive(t)
	defer restore()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "clip.mov"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	up, err := filepath.Rel(mount, outside)
	if err != nil {
		t.Fatal(err)
	}
	for asked, want := range map[string]int{
		filepath.Join(outside, "clip.mov"):                 http.StatusBadRequest,
		mount + "/" + up + "/clip.mov":                     http.StatusBadRequest,
		up + "/clip.mov":                                   http.StatusBadRequest,
		mount:                                              http.StatusBadRequest,
		mount + "/Project_Foo/not-here.mov":                http.StatusNotFound,
		"no-such-folder/clip.mov":                          http.StatusNotFound,
		mount + "/Project_Foo/../Project_Foo/clip_205.mov": http.StatusOK,
		"Project_Foo/clip_205.mov":                         http.StatusOK,
	} {
		if got := postStatus(fmt.Sprintf(`{"path":%q,"namespace":"rating","key":"value","value":4,"asserted_by":"a","asserted_at":"2026-06-27T18:40:00Z"}`, asked)); got != want {
			t.Errorf("%s: status %d, want %d", asked, got, want)
		}
	}
	for _, dir := range []string{outside, filepath.Join(mount, "Project_Foo")} {
		list, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range list {
			if f.Name() != "clip.mov" && !strings.HasPrefix(f.Name(), "clip_205.mov") {
				t.Errorf("%s was made in %s", f.Name(), dir)
			}
		}
	}
}

// A program has written a part of the sidecar and works on the rest for minutes. The date of
// the file is that of its start. The client can try again (503).
func TestAssertionPostWhileAProgramWritesForMinutes(t *testing.T) {
	_, restore := seedAdditive(t)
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
	e, err := spool.OpenWrite(rel)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.WriteAt([]byte(fullSidecar[:200]), 0); err != nil {
		t.Fatal(err)
	}
	row := metadata.MakeEntry(rel, false, 200, time.Now().Add(-2*sidecarCutOffWait), 77)
	if err := store.Insert(row); err != nil {
		t.Fatal(err)
	}
	rr := httptest.NewRecorder()
	handleAssertionsHTTP(rr, httptest.NewRequest("POST", "/assertions", strings.NewReader(
		`{"inode":1180621,"namespace":"rating","key":"value","value":4,"asserted_by":"a","asserted_at":"2026-06-27T18:40:00Z"}`)))
	if rr.Code != http.StatusServiceUnavailable {
		t.Errorf("status %d, want 503: %s", rr.Code, rr.Body)
	}
}
