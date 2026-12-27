package main

import (
	"encoding/json"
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

// POST /assertions adds to a sidecar that another program wrote and keeps all of
// it. The value goes into the file as it was sent.
func TestAssertionPostKeepsTheOtherProgramsSidecar(t *testing.T) {
	mount, restore := seedAdditive(t)
	defer restore()
	p := filepath.Join(mount, "Project_Foo", "clip_205.mov.logger.json")
	old := `{"schema_version":7,"user":{"title":"Morning","notes":"n","big":12345678901234567890},"ai":{"transcript":["hello"]}}`
	if err := os.WriteFile(p, []byte(old), 0o644); err != nil {
		t.Fatal(err)
	}
	out := postAssertion(t, `{"inode":1180621,"namespace":"rating","key":"value","value":9007199254740993,"asserted_by":"a","asserted_at":"2026-06-27T18:40:00Z"}`)
	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	want := strings.TrimSuffix(old, "}") + `,"assertions":[{"namespace":"rating","key":"value","value":9007199254740993,"asserted_by":"a","asserted_at":"2026-06-27T18:40:00Z"}]}`
	if string(got) != want || out["accepted"] != true {
		t.Errorf("answer %v, file\n%s\nwant\n%s", out, got, want)
	}
}

// The other program saved the sidecar a moment ago and this Mac has not uploaded
// it. The server's file stays as it is; the index has the rating.
func TestAssertionPostLeavesASidecarThatWaitsForItsUpload(t *testing.T) {
	mount, restore := seedAdditive(t)
	defer restore()
	globalMu.Lock()
	store, oldSpool := globalStore, globalSpool
	globalMu.Unlock()
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	spool, err := jmnfs.NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	globalMu.Lock()
	globalSpool = spool
	globalMu.Unlock()
	defer func() {
		globalMu.Lock()
		globalSpool = oldSpool
		globalMu.Unlock()
		spool.Stop()
	}()

	rel := "Project_Foo/clip_205.mov.logger.json"
	if _, err := spool.OpenWrite(rel); err != nil {
		t.Fatal(err)
	}
	body := `{"inode":1180621,"namespace":"rating","key":"value","value":4,"asserted_by":"a","asserted_at":"2026-06-27T18:40:00Z"}`
	out := postAssertion(t, body)
	if _, err := os.Stat(filepath.Join(mount, rel)); !os.IsNotExist(err) {
		t.Errorf("a sidecar is on the server while the save of it waits: %v", err)
	}
	if out["accepted"] != true {
		t.Errorf("answer %v", out)
	}
	rr := httptest.NewRecorder()
	handleAssertionsHTTP(rr, httptest.NewRequest("GET", "/assertions?inode=1180621", nil))
	if !strings.Contains(rr.Body.String(), `"value":4`) {
		t.Errorf("the index does not have the rating: %s", rr.Body)
	}

	// Nothing waits any more: the next rating goes into the file.
	spool.CancelForDelete(rel)
	postAssertion(t, strings.Replace(body, "18:40", "18:41", 1))
	if got, err := os.ReadFile(filepath.Join(mount, rel)); err != nil || !strings.Contains(string(got), "18:41") {
		t.Errorf("the file: %s %v", got, err)
	}
}
