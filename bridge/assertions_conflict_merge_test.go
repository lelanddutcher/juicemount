package main

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// SAVE-77 failing-first reproduction: a POST /assertions rating whose upload meets
// a teammate's unseen version of <media>.logger.json must merge the assertion into
// the teammate's sidecar (preserving all unknown keys and teammate assertions) and
// upload cleanly with NO "(conflict ...)" file left behind.
func TestAssertionPostConflictMergesIntoTeammateSidecar(t *testing.T) {
	runCase := func(t *testing.T, hadOld bool) {
		mount, restore := seedAdditive(t)
		defer restore()
		globalMu.Lock()
		store, srv := globalStore, globalServer
		globalMu.Unlock()
		if err := metadata.InitSpoolSchema(store.DB()); err != nil {
			t.Fatal(err)
		}
		spoolMeta := metadata.NewSpoolStore(store.DB())
		store.SetSpoolStore(spoolMeta)
		spool, err := jmnfs.NewSpoolStore(t.TempDir(), 0, spoolMeta)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(spool.Stop)
		stopSweeper := spool.StartSweeper(10*time.Millisecond, 10*time.Millisecond)
		t.Cleanup(stopSweeper)
		drainer, err := jmnfs.NewDrainer(spool, jmnfs.DrainerConfig{FuseRoot: mount})
		if err != nil {
			t.Fatal(err)
		}
		drainer.SetOnAssertionMerged(syncMergedAssertionSidecar)
		srv.Handler().SetSpool(spool, drainer)
		// Start drainer only after the teammate's unseen write lands so we deterministically
		// hit the upload conflict window (same as offline rating or keyspace-feed lag).
		t.Cleanup(func() { drainer.Stop(5 * time.Second) })

		dir := filepath.Join(mount, "Project_Foo")
		sidecar := filepath.Join(dir, "clip_205.mov.logger.json")
		rel := "Project_Foo/clip_205.mov.logger.json"

		if hadOld {
			oldDoc := `{"schema":"logger.assertions/1","asset_key":"xxh3:a52f8dfc715a1b33","media_filename":"clip_205.mov","assertions":[]}` + "\n"
			if err := os.WriteFile(sidecar, []byte(oldDoc), 0o644); err != nil {
				t.Fatal(err)
			}
			fi, err := os.Stat(sidecar)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Insert(metadata.MakeEntry(rel, false, fi.Size(), fi.ModTime(), 99001)); err != nil {
				t.Fatal(err)
			}
		}

		// Rate the clip on this Mac before the teammate's unseen version has arrived.
		out := postAssertion(t, `{"inode":1180621,"namespace":"rating","key":"value","value":5,"asserted_by":"this-mac","asserted_at":"2026-06-27T18:40:00Z"}`)
		if out["accepted"] != true {
			t.Fatalf("expected accepted=true, got %v", out)
		}

		// Teammate writes a newer sidecar directly on the server (with unknown keys,
		// 64-bit integers, notes, and another assertion) that this Mac hadn't heard of.
		teammateDoc := strings.TrimSuffix(fullSidecar, "\n}\n") + `,
  "assertions": [
    {"namespace": "color", "key": "value", "value": "red", "asserted_by": "teammate", "asserted_at": "2026-06-27T18:39:00Z"}
  ]
}
`
		tmp := sidecar + ".teammate"
		if err := os.WriteFile(tmp, []byte(teammateDoc), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, sidecar); err != nil {
			t.Fatal(err)
		}

		// Now the drainer runs and uploads this Mac's spooled rating against teammate's file.
		wasOffline := pin.IsUserOffline()
		pin.SetOffline(false)
		defer pin.SetOffline(wasOffline)
		drainer.Start()
		spool.SignalReady()

		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			rows, err := spoolMeta.ListAll()
			if err != nil {
				t.Fatal(err)
			}
			active := 0
			for _, r := range rows {
				if r.RetiredBy == 0 && r.DrainState != metadata.DrainDone {
					active++
				}
			}
			if active == 0 {
				break
			}
			spool.SignalReady()
			time.Sleep(25 * time.Millisecond)
		}

		// Must have NO conflict copy beside the sidecar.
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.Contains(e.Name(), "(conflict") {
				t.Fatalf("conflict file created for assertion upload: %s", e.Name())
			}
		}

		// The sidecar on the server must contain BOTH teammate's unknown keys +
		// color assertion AND this Mac's rating=5 assertion.
		raw, err := os.ReadFile(sidecar)
		if err != nil {
			t.Fatal(err)
		}
		body := string(raw)
		for _, want := range []string{
			`"schema_version" : 7`,
			`9007199254740993`,
			`12345678901234567890`,
			`"Morning <light> & fog"`,
			`"a later key"`,
			`"color"`,
			`"red"`,
			`"rating"`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("merged sidecar missing %s:\n%s", want, body)
			}
		}
		var parsed struct {
			Assertions []struct {
				Namespace string          `json:"namespace"`
				Key       string          `json:"key"`
				Value     json.RawMessage `json:"value"`
			} `json:"assertions"`
		}
		if err := json.Unmarshal(raw, &parsed); err != nil {
			t.Fatalf("merged sidecar is invalid JSON: %v\n%s", err, body)
		}
		got := map[string]string{}
		for _, a := range parsed.Assertions {
			got[a.Namespace+":"+a.Key] = string(a.Value)
		}
		if got["color:value"] != `"red"` || got["rating:value"] != "5" {
			t.Fatalf("merged assertions = %v, want color:value=\"red\" and rating:value=5", got)
		}

		rr := httptest.NewRecorder()
		handleAssertionsHTTP(rr, httptest.NewRequest("GET", "/assertions?inode=1180621", nil))
		if rr.Code != 200 || !strings.Contains(rr.Body.String(), `"rating"`) || !strings.Contains(rr.Body.String(), `"color"`) {
			t.Errorf("GET /assertions should include both rating and teammate color: %d %s", rr.Code, rr.Body)
		}
	}

	t.Run("teammate created unseen sidecar", func(t *testing.T) { runCase(t, false) })
	t.Run("teammate replaced existing sidecar", func(t *testing.T) { runCase(t, true) })
}
