//go:build linux || darwin

package nfs

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/farm"
	"github.com/lelanddutcher/juicemount/metadata"
)

const testFullSidecar = `{
  "schema_version" : 7,
  "media": {"filename": "clip.mov", "bytes": 9007199254740993, "fps": 23.976},
  "user": {
    "title": "Morning <light> & fog",
    "notes": "teammate notes \u00e9",
    "field_clocks": {"title": 12345678901234567890}
  },
  "extensions": {"future": [true, null, {"deep": [[1]]}]}
}
`

func editAssertionOnApp(t *testing.T, a *offlineApp, mediaRel string, op metadata.AssertionMergeOp) {
	t.Helper()
	incoming := farm.SidecarAssertion{
		Namespace:  op.Namespace,
		Key:        op.Key,
		Value:      json.RawMessage(op.ValueJSON),
		AssertedBy: op.AssertedBy,
		AssertedAt: op.AssertedAt,
	}
	err := a.srv.Handler().EditAssertionFile(farm.AssertionSidecarNames(mediaRel), maxAssertionSidecarBytes, op, func(old []byte) ([]byte, error) {
		text, _, err := farm.EditAssertionSidecar(old, op.AssetKey, op.MediaFilename, incoming)
		return text, err
	})
	if err != nil {
		t.Fatalf("EditAssertionFile(%q): %v", mediaRel, err)
	}
}

func serverSidecarBytes(t *testing.T, a *offlineApp, rel string) []byte {
	t.Helper()
	_, read := a.server()
	return read(rel)
}

func serverNamesMatching(a *offlineApp, substr string) []string {
	list, _ := a.server()
	var out []string
	for _, n := range list {
		if strings.Contains(n, substr) {
			out = append(out, n)
		}
	}
	return out
}

func writeTeammateSidecar(t *testing.T, a *offlineApp, rel, content string) {
	t.Helper()
	if a.cl != nil {
		a.cl.mu.Lock()
		defer a.cl.mu.Unlock()
		now := time.Now().UnixNano()
		if ino, ok := a.cl.resolveInoLocked(rel); ok {
			// Simulate atomic replace (new inode) by teammate.
			newIno := uint64(80000) + uint64(now%100000)
			for _, exists := a.cl.attrs[newIno]; exists; newIno++ {
				_, exists = a.cl.attrs[newIno]
			}
			a.cl.children[1][rel] = newIno
			a.cl.attrs[newIno] = a.cl.attrs[ino]
			attr := a.cl.attrs[newIno]
			attr.Inode, attr.Size, attr.Mtime, attr.Ctime = newIno, uint64(len(content)), now, now
			a.cl.attrs[newIno] = attr
			a.cl.data[newIno] = []byte(content)
			delete(a.cl.attrs, ino)
			delete(a.cl.data, ino)
			return
		}
		newIno := uint64(81000) + uint64(now%100000)
		for _, exists := a.cl.attrs[newIno]; exists; newIno++ {
			_, exists = a.cl.attrs[newIno]
		}
		a.cl.children[1][rel] = newIno
		attr := a.cl.attrs[1]
		attr.Inode, attr.Type, attr.Mode, attr.Size, attr.Mtime, attr.Ctime, attr.Nlink = newIno, 1, 0o644, uint64(len(content)), now, now, 1
		a.cl.attrs[newIno] = attr
		a.cl.data[newIno] = []byte(content)
		return
	}
	write := func() error {
		dst := filepath.Join(a.nas, rel)
		tmp := dst + ".teammate"
		if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
			return err
		}
		return os.Rename(tmp, dst)
	}
	if a.cut.Load() {
		a.behindTheLink(write)
	} else if err := write(); err != nil {
		t.Fatal(err)
	}
}

// SAVE-77: offline ratings (single and multiple, surviving restart) merge into
// teammate's unseen sidecar on both FUSE mount and direct engine with zero
// conflict copies and byte-for-byte preservation of unknown keys.
func TestAssertionConflictMergeOfflineAndRestart(t *testing.T) {
	teammateDoc := strings.TrimSuffix(testFullSidecar, "\n}\n") + `,
  "assertions": [
    {"namespace": "color", "key": "value", "value": "red", "asserted_by": "teammate", "asserted_at": "2026-06-27T18:39:00Z"}
  ]
}
`
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.onServer("/clip.mov", moveOld)
		a.known("clip.mov")

		a.offline()
		// Queue multiple offline assertions (including updating rating from 3 -> 5).
		editAssertionOnApp(t, a, "clip.mov", metadata.AssertionMergeOp{
			AssetKey: "xxh3:1111", MediaFilename: "clip.mov",
			Namespace: "rating", Key: "value", ValueJSON: "3",
			AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:40:00Z",
		})
		editAssertionOnApp(t, a, "clip.mov", metadata.AssertionMergeOp{
			AssetKey: "xxh3:1111", MediaFilename: "clip.mov",
			Namespace: "pick", Key: "value", ValueJSON: "true",
			AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:41:00Z",
		})
		editAssertionOnApp(t, a, "clip.mov", metadata.AssertionMergeOp{
			AssetKey: "xxh3:1111", MediaFilename: "clip.mov",
			Namespace: "rating", Key: "value", ValueJSON: "5",
			AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:42:00Z",
		})
		// Restart while offline to verify durability of spool_assertion_merges.
		a.restart()

		// Teammate writes their unseen sidecar with unknown keys and color="red".
		writeTeammateSidecar(t, a, "clip.mov.logger.json", teammateDoc)

		a.online()
		a.arrives()

		if conflicts := serverNamesMatching(a, "(conflict"); len(conflicts) > 0 {
			t.Fatalf("conflict copies left behind: %v", conflicts)
		}
		raw := serverSidecarBytes(t, a, "clip.mov.logger.json")
		body := string(raw)
		for _, want := range []string{
			`"schema_version" : 7`,
			`9007199254740993`,
			`12345678901234567890`,
			`"Morning <light> & fog"`,
			`"teammate notes \u00e9"`,
			`"future"`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("unknown key or verbatim text lost (%s):\n%s", want, body)
			}
		}
		var sc farm.AssertionSidecar
		if err := json.Unmarshal(raw, &sc); err != nil {
			t.Fatalf("invalid merged JSON: %v\n%s", err, body)
		}
		got := map[string]string{}
		for _, as := range sc.Assertions {
			b, _ := json.Marshal(as.Value)
			got[as.Namespace+":"+as.Key] = string(b)
		}
		if got["color:value"] != `"red"` || got["rating:value"] != "5" || got["pick:value"] != "true" {
			t.Fatalf("merged assertions = %v, want color=red, rating=5, pick=true", got)
		}
	})
}

// SAVE-77: when teammate's version already has a newer LWW assertion for the same
// slot, the queued assertion is cleanly superseded with NO conflict copy.
func TestAssertionConflictSupersededByNewerTeammateWinsLWW(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.onServer("/clip.mov", moveOld)
		a.known("clip.mov")

		a.offline()
		editAssertionOnApp(t, a, "clip.mov", metadata.AssertionMergeOp{
			AssetKey: "xxh3:1111", MediaFilename: "clip.mov",
			Namespace: "rating", Key: "value", ValueJSON: "2",
			AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:40:00Z",
		})

		newerTeammate := strings.TrimSuffix(testFullSidecar, "\n}\n") + `,
  "assertions": [
    {"namespace": "rating", "key": "value", "value": 5, "asserted_by": "teammate", "asserted_at": "2026-06-27T18:50:00Z"}
  ]
}
`
		writeTeammateSidecar(t, a, "clip.mov.logger.json", newerTeammate)

		var notified atomic.Bool
		a.drainer.SetOnAssertionMerged(func(nfsPath, assetKey string, body []byte) {
			if nfsPath == "clip.mov.logger.json" && assetKey == "xxh3:1111" && strings.Contains(string(body), `"asserted_by": "teammate"`) {
				notified.Store(true)
			}
		})

		a.online()
		a.arrives()

		if conflicts := serverNamesMatching(a, "(conflict"); len(conflicts) > 0 {
			t.Fatalf("conflict copies left behind on superseded assertion: %v", conflicts)
		}
		if got := string(serverSidecarBytes(t, a, "clip.mov.logger.json")); got != newerTeammate {
			t.Fatalf("teammate's newer sidecar changed:\ngot:\n%s\nwant:\n%s", got, newerTeammate)
		}
		if !notified.Load() {
			t.Error("onAssertionMerged callback was not invoked for superseded assertion")
		}
	})
}

// SAVE-77 safety: when a local non-assertion edit (e.g. notes saved by ClipLogger)
// precedes POST /assertions on the same un-uploaded sidecar, we MUST NOT discard
// the local notes on conflict — normal saveBeside preserves both versions.
func TestAssertionConflictDoesNotDropLocalNonAssertionEdits(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/clip.mov", moveOld)
	a.known("clip.mov")

	a.offline()
	localNotesDoc := `{"schema_version":7,"user":{"notes":"my offline local notes"},"assertions":[]}` + "\n"
	if !a.c.save("/clip.mov.logger.json.tmp", []byte(localNotesDoc)) || !a.c.rename("/clip.mov.logger.json.tmp", "/clip.mov.logger.json") {
		t.Fatalf("local non-assertion save failed: %v", a.c.log)
	}
	// Now rate on top of the un-uploaded local notes save.
	editAssertionOnApp(t, a, "clip.mov", metadata.AssertionMergeOp{
		AssetKey: "xxh3:1111", MediaFilename: "clip.mov",
		Namespace: "rating", Key: "value", ValueJSON: "4",
		AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:40:00Z",
	})

	teammateDoc := `{"schema_version":7,"user":{"notes":"teammate remote notes"},"assertions":[]}` + "\n"
	writeTeammateSidecar(t, a, "clip.mov.logger.json", teammateDoc)

	a.online()
	a.arrives()

	conflicts := serverNamesMatching(a, "(conflict")
	if len(conflicts) != 1 {
		t.Fatalf("expected 1 conflict copy preserving local non-assertion notes, got %v", conflicts)
	}
	if got := string(serverSidecarBytes(t, a, "clip.mov.logger.json")); !strings.Contains(got, "teammate remote notes") {
		t.Fatalf("teammate notes lost: %s", got)
	}
	if got := string(serverSidecarBytes(t, a, conflicts[0])); !strings.Contains(got, "my offline local notes") || !strings.Contains(got, `"value":4`) {
		t.Fatalf("local notes + rating not preserved in conflict copy: %s", got)
	}
}

// SAVE-77 safety: a hostile loop that keeps mutating the server sidecar on every
// upload attempt hits maxAssertionMergeRetries and falls back cleanly to a conflict
// copy without spinning forever or losing data.
func TestAssertionConflictMergeBoundedRetriesOnHostileLoop(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/clip.mov", moveOld)
	a.known("clip.mov")

	a.offline()
	editAssertionOnApp(t, a, "clip.mov", metadata.AssertionMergeOp{
		AssetKey: "xxh3:1111", MediaFilename: "clip.mov",
		Namespace: "rating", Key: "value", ValueJSON: "5",
		AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:40:00Z",
	})

	writeTeammateSidecar(t, a, "clip.mov.logger.json", `{"user":{"rev":0},"assertions":[]}`+"\n")

	var merges atomic.Int32
	prevHook := beforeAssertionMergeHook
	beforeAssertionMergeHook = func(nfsPath string, attempt int) {
		if nfsPath == "clip.mov.logger.json" {
			merges.Add(1)
		}
	}
	t.Cleanup(func() { beforeAssertionMergeHook = prevHook })

	// Every time the drainer tries to replace the sidecar, a hostile teammate swaps
	// in a brand-new version just before the install check.
	var swaps atomic.Int32
	prevPreReplace := drainPreReplaceHook
	drainPreReplaceHook = func(dest string) {
		if strings.HasSuffix(dest, "clip.mov.logger.json") {
			n := swaps.Add(1)
			doc := fmt.Sprintf("{\"user\":{\"rev\":%d},\"assertions\":[]}\n", n)
			tmp := dest + ".hostile"
			_ = os.WriteFile(tmp, []byte(doc), 0o644)
			_ = os.Rename(tmp, dest)
		}
	}
	t.Cleanup(func() { drainPreReplaceHook = prevPreReplace })

	a.online()
	a.arrives()

	if got := int(merges.Load()); got != maxAssertionMergeRetries {
		t.Fatalf("merge attempts = %d, want exact bound %d", got, maxAssertionMergeRetries)
	}
	conflicts := serverNamesMatching(a, "(conflict")
	if len(conflicts) != 1 {
		t.Fatalf("expected 1 fail-safe conflict copy after exhausting retries, got %v", conflicts)
	}
	if got := string(serverSidecarBytes(t, a, conflicts[0])); !strings.Contains(got, `"value":5`) {
		t.Fatalf("rating lost in fail-safe conflict copy: %s", got)
	}
}

// SAVE-77 safety: a non-JSON / corrupt teammate sidecar on the server is never
// overwritten; upload falls back safely to a conflict copy.
func TestAssertionConflictCorruptTeammateSidecarFailsSafe(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/clip.mov", moveOld)
	a.known("clip.mov")

	a.offline()
	editAssertionOnApp(t, a, "clip.mov", metadata.AssertionMergeOp{
		AssetKey: "xxh3:1111", MediaFilename: "clip.mov",
		Namespace: "rating", Key: "value", ValueJSON: "5",
		AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:40:00Z",
	})
	writeTeammateSidecar(t, a, "clip.mov.logger.json", `["not a sidecar object"]`)

	a.online()
	a.arrives()

	if got := string(serverSidecarBytes(t, a, "clip.mov.logger.json")); got != `["not a sidecar object"]` {
		t.Fatalf("corrupt teammate file was overwritten: %q", got)
	}
	if conflicts := serverNamesMatching(a, "(conflict"); len(conflicts) != 1 {
		t.Fatalf("expected 1 fail-safe conflict copy, got %v", conflicts)
	}
}

// SAVE-77 safety: an in-place non-assertion write into a spooled sidecar AFTER
// POST /assertions must clear assertion-only merge eligibility so the non-assertion
// edit is never dropped during conflict merge.
func TestAssertionConflictClearsMergeAfterInPlaceEdit(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/clip.mov", moveOld)
	a.known("clip.mov")

	a.offline()
	editAssertionOnApp(t, a, "clip.mov", metadata.AssertionMergeOp{
		AssetKey: "xxh3:1111", MediaFilename: "clip.mov",
		Namespace: "rating", Key: "value", ValueJSON: "5",
		AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:40:00Z",
	})
	// Now a local editor modifies the spooled sidecar directly in place.
	localEdited := `{"schema_version":7,"user":{"notes":"in-place local edit"},"assertions":[{"namespace":"rating","key":"value","value":5,"asserted_by":"mac-a","asserted_at":"2026-06-27T18:40:00Z"}]}` + "\n"
	a.saveOver("clip.mov.logger.json", []byte(localEdited))

	teammateDoc := `{"schema_version":7,"user":{"notes":"teammate remote notes"},"assertions":[]}` + "\n"
	writeTeammateSidecar(t, a, "clip.mov.logger.json", teammateDoc)

	a.online()
	a.arrives()

	conflicts := serverNamesMatching(a, "(conflict")
	if len(conflicts) != 1 {
		t.Fatalf("expected 1 conflict copy preserving local in-place edit, got %v", conflicts)
	}
	if got := string(serverSidecarBytes(t, a, "clip.mov.logger.json")); !strings.Contains(got, "teammate remote notes") {
		t.Fatalf("teammate notes lost: %s", got)
	}
	if got := string(serverSidecarBytes(t, a, conflicts[0])); !strings.Contains(got, "in-place local edit") {
		t.Fatalf("local in-place edit lost: %s", got)
	}
}

// SAVE-77: legacy .loupe.json sidecars merge cleanly too while preserving their
// schema tag and unknown keys.
func TestAssertionConflictMergeLegacyLoupeSidecar(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/clip.mov", moveOld)
	a.known("clip.mov")

	oldLoupe := `{"schema":"loupe.assertions/1","asset_key":"xxh3:1111","media_filename":"clip.mov","custom":{"k":42},"assertions":[]}` + "\n"
	a.onServer("/clip.mov.loupe.json", []byte(oldLoupe))
	a.known("clip.mov.loupe.json")
	// Pause uploads (simulating feed lag / delayed upload) so the legacy sidecar is
	// readable before rating and meets teammate's newer version at upload time.
	a.uploads(false)
	editAssertionOnApp(t, a, "clip.mov", metadata.AssertionMergeOp{
		AssetKey: "xxh3:1111", MediaFilename: "clip.mov",
		Namespace: "rating", Key: "value", ValueJSON: "5",
		AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:40:00Z",
	})

	teammateLoupe := `{"schema":"loupe.assertions/1","asset_key":"xxh3:1111","media_filename":"clip.mov","custom":{"k":99},"assertions":[{"namespace":"color","key":"value","value":"blue","asserted_by":"teammate","asserted_at":"2026-06-27T18:39:00Z"}]}` + "\n"
	writeTeammateSidecar(t, a, "clip.mov.loupe.json", teammateLoupe)

	a.uploads(true)
	a.arrives()

	if conflicts := serverNamesMatching(a, "(conflict"); len(conflicts) > 0 {
		t.Fatalf("conflict copies left behind on legacy .loupe.json: %v", conflicts)
	}
	body := string(serverSidecarBytes(t, a, "clip.mov.loupe.json"))
	for _, want := range []string{`"loupe.assertions/1"`, `"k":99`, `"blue"`, `"rating"`, `"value":5`} {
		if !strings.Contains(body, want) {
			t.Errorf("merged legacy sidecar missing %s:\n%s", want, body)
		}
	}
}

// SAVE-77 (77-1): reopening a bound ready assertion sidecar for a non-assertion
// in-place write via OpenWrite -> ReopenBoundReady MUST atomically clear
// spool_assertion_merges so the user's edit can never be dropped on conflict.
func TestAssertionBoundReadyReopenClearsAssertionMerge(t *testing.T) {
	f := newBoundContinuationFixture(t, true)
	op := metadata.AssertionMergeOp{
		AssetKey: "xxh3:1111", MediaFilename: "bound.mov",
		Namespace: "rating", Key: "value", ValueJSON: "5",
		AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:40:00Z",
	}
	if err := f.meta.PutAssertionMerge(f.entry.id, []metadata.AssertionMergeOp{op}, 0, nil); err != nil {
		t.Fatalf("PutAssertionMerge: %v", err)
	}
	if got, err := f.meta.AssertionMerge(f.entry.id); err != nil || got == nil {
		t.Fatalf("precondition AssertionMerge = %+v, %v", got, err)
	}

	reopened, err := f.spool.OpenWrite(f.entry.nfsPath)
	if err != nil {
		t.Fatalf("OpenWrite bound ready: %v", err)
	}
	if _, err := reopened.WriteAt([]byte("user edit"), 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if got, err := f.meta.AssertionMerge(f.entry.id); err != nil || got != nil {
		t.Fatalf("ReopenBoundReady failed to clear spool_assertion_merges: got=%+v err=%v", got, err)
	}

	// Also verify active-writing bound OpenWrite clears spool_assertion_merges fail-closed.
	fActive := newBoundContinuationFixture(t, false)
	if err := fActive.meta.PutAssertionMerge(fActive.entry.id, []metadata.AssertionMergeOp{op}, 0, nil); err != nil {
		t.Fatalf("PutAssertionMerge active: %v", err)
	}
	gotActive, err := fActive.spool.OpenWrite(fActive.entry.nfsPath)
	if err != nil {
		t.Fatalf("OpenWrite bound active: %v", err)
	}
	if err := gotActive.Close(); err != nil {
		t.Fatalf("Close active ref: %v", err)
	}
	if got, err := fActive.meta.AssertionMerge(fActive.entry.id); err != nil || got != nil {
		t.Fatalf("AdmitBoundActive failed to clear spool_assertion_merges: got=%+v err=%v", got, err)
	}
}

// SAVE-77 defense-in-depth: if spool_assertion_merges carries an expected_sha256
// that does not match the actual spooled sidecar bytes, mergeAssertionConflict
// must refuse to replay and fall back safely to a conflict copy.
func TestAssertionConflictExpectedSHA256MismatchFailsSafe(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/clip.mov", moveOld)
	a.known("clip.mov")

	a.offline()
	editAssertionOnApp(t, a, "clip.mov", metadata.AssertionMergeOp{
		AssetKey: "xxh3:1111", MediaFilename: "clip.mov",
		Namespace: "rating", Key: "value", ValueJSON: "5",
		AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:40:00Z",
	})
	row, err := a.spool.Meta().LookupByPath("clip.mov.logger.json")
	if err != nil || row == nil {
		t.Fatalf("LookupByPath: %+v, %v", row, err)
	}
	merge, err := a.spool.Meta().AssertionMerge(row.ID)
	if err != nil || merge == nil {
		t.Fatalf("AssertionMerge: %+v, %v", merge, err)
	}
	// Corrupt expected_sha256 to simulate an out-of-band / downgrade in-place edit.
	if err := a.spool.Meta().PutAssertionMerge(row.ID, merge.Ops, merge.Attempts, []byte("mismatched-hash-0000000000000000")); err != nil {
		t.Fatalf("PutAssertionMerge mismatch: %v", err)
	}

	teammateDoc := `{"schema_version":7,"user":{"notes":"teammate remote notes"},"assertions":[]}` + "\n"
	writeTeammateSidecar(t, a, "clip.mov.logger.json", teammateDoc)

	a.online()
	a.arrives()

	conflicts := serverNamesMatching(a, "(conflict")
	if len(conflicts) != 1 {
		t.Fatalf("expected 1 conflict copy on expected_sha256 mismatch, got %v", conflicts)
	}
	if got := string(serverSidecarBytes(t, a, "clip.mov.logger.json")); !strings.Contains(got, "teammate remote notes") {
		t.Fatalf("teammate file damaged: %s", got)
	}
}

// SAVE-77 (77-R2-1): with production rc.SetSpoolGuard(spool.KeepsName) wired,
// adopting a newer teammate sidecar on a superseded offline assertion MUST NOT
// leave LocalOnly=true stuck on the mirror row.
func TestAssertionConflictSupersededClearsLocalOnlyWithSpoolGuard(t *testing.T) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		rc, err := metadata.NewRedisClientDeferred("redis://127.0.0.1:1/1", a.store)
		if err != nil {
			t.Fatal(err)
		}
		rc.SetSpoolGuard(a.spool.KeepsName)
		rc.SetUploadProbe(a.spool.HasPending)

		a.onServer("/clip.mov", moveOld)
		a.known("clip.mov")

		a.offline()
		editAssertionOnApp(t, a, "clip.mov", metadata.AssertionMergeOp{
			AssetKey: "xxh3:1111", MediaFilename: "clip.mov",
			Namespace: "rating", Key: "value", ValueJSON: "2",
			AssertedBy: "mac-a", AssertedAt: "2026-06-27T18:40:00Z",
		})
		// Precondition: offline-created sidecar starts LocalOnly=true in the mirror.
		if pre := a.store.LookupByPath("clip.mov.logger.json"); pre == nil || !pre.LocalOnly {
			t.Fatalf("precondition: expected offline-created sidecar to have LocalOnly=true, got %+v", pre)
		}

		newerTeammate := strings.TrimSuffix(testFullSidecar, "\n}\n") + `,
  "assertions": [
    {"namespace": "rating", "key": "value", "value": 5, "asserted_by": "teammate", "asserted_at": "2026-06-27T18:50:00Z"}
  ]
}
`
		writeTeammateSidecar(t, a, "clip.mov.logger.json", newerTeammate)

		var notified atomic.Bool
		a.drainer.SetOnAssertionMerged(func(nfsPath, assetKey string, body []byte) {
			if nfsPath == "clip.mov.logger.json" && assetKey == "xxh3:1111" && strings.Contains(string(body), `"asserted_by": "teammate"`) {
				notified.Store(true)
			}
		})

		a.online()
		a.arrives()

		if conflicts := serverNamesMatching(a, "(conflict"); len(conflicts) > 0 {
			t.Fatalf("conflict copies left behind on superseded assertion: %v", conflicts)
		}
		if got := string(serverSidecarBytes(t, a, "clip.mov.logger.json")); got != newerTeammate {
			t.Fatalf("teammate's newer sidecar changed:\ngot:\n%s\nwant:\n%s", got, newerTeammate)
		}
		if !notified.Load() {
			t.Fatal("onAssertionMerged callback was not invoked for superseded assertion")
		}
		row := a.store.LookupByPath("clip.mov.logger.json")
		if row == nil {
			t.Fatal("mirror row missing for adopted teammate sidecar")
		}
		if row.LocalOnly {
			t.Fatalf("adopted teammate sidecar row stuck with LocalOnly=true: %+v", row)
		}
		if row.Inode == 0 || row.Inode&(1<<63) != 0 {
			t.Fatalf("adopted teammate sidecar row has synthetic/zero inode: %+v", row)
		}
		if row.Size != int64(len(newerTeammate)) {
			t.Fatalf("adopted teammate sidecar size=%d, want %d", row.Size, len(newerTeammate))
		}
	})
}
