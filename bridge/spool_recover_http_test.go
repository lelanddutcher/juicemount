//go:build !serviceclient

package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// What the three buttons of the menu call: the list, the way out, the discard.
func TestSpoolRecoverSavesAndDiscards(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	store, err := metadata.Open(filepath.Join(t.TempDir(), "metadata.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	meta := metadata.NewSpoolStore(store.DB())
	spool, err := jmnfs.NewSpoolStore(t.TempDir(), 0, meta)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(spool.Stop)
	globalMu.Lock()
	oldSpool, oldMount := globalSpool, globalWantMountPoint
	globalSpool, globalWantMountPoint = spool, "/Volumes/Studio"
	globalMu.Unlock()
	t.Cleanup(func() {
		globalMu.Lock()
		globalSpool, globalWantMountPoint = oldSpool, oldMount
		globalMu.Unlock()
	})
	setAside := func(name, body string) string {
		t.Helper()
		file := filepath.Join(spool.Root(), jmnfs.SpoolFilesSubdir, name)
		if err := os.WriteFile(file, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		id, err := meta.Insert("proj/"+name, file)
		if err != nil {
			t.Fatal(err)
		}
		if err := meta.SetAside(id, "not finished"); err != nil {
			t.Fatal(err)
		}
		return file
	}
	call := func(method, query string, want int) map[string]any {
		t.Helper()
		r := httptest.NewRequest(method, "/spool-recover?"+query, nil)
		r.Header.Set("X-JM-Control", "1")
		w := httptest.NewRecorder()
		handleSpoolRecoverHTTP(w, r)
		var got map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != want {
			t.Fatalf("%s %s = %d, want %d: %s", method, query, w.Code, want, w.Body)
		}
		return got
	}

	setAside("a.mov", "the only copy")
	if got := call("POST", "action=retry-failed", 200); got["recovered"] != 0.0 || got["cannot_upload"] != 1.0 {
		t.Fatalf("retry: %v", got)
	}
	got := call("POST", "action=save-kept", 200)
	folder, _ := got["folder"].(string)
	if filepath.Dir(folder) != filepath.Join(home, "JuiceMount files kept from Studio") {
		t.Fatalf("save: %v", got)
	}
	if body, err := os.ReadFile(filepath.Join(folder, "proj/a.mov")); err != nil || string(body) != "the only copy" {
		t.Fatalf("%q %v", body, err)
	}

	file := setAside("b.mov", "0123456789")
	list := call("GET", "action=clear-failed", 200)
	items := list["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("list: %v", list)
	}
	item := items[0].(map[string]any)
	if item["path"] != "proj/b.mov" || item["size"] != 10.0 || item["kind"] != "kept" {
		t.Fatalf("item: %v", item)
	}
	for _, id := range []string{"", "&list_id=old"} {
		call("POST", "action=clear-failed&confirm=true"+id, http.StatusConflict)
		if _, err := os.Stat(file); err != nil {
			t.Fatalf("deleted without the list that was shown: %v", err)
		}
	}
	if got := call("POST", "action=clear-failed&confirm=true&list_id="+list["list_id"].(string), 200); got["cleared"] != 1.0 || got["freed_bytes"] != 10.0 {
		t.Fatalf("discard: %v", got)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatalf("still there: %v", err)
	}
}
