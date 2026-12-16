package health

// Mac Studio, macOS 27.2.1, 2026-12-16: after a reboot APFS gave the
// generation root the same path and inode but a new st_dev (16777232 ->
// 16777229). The anchor compared the device too, so every Start after the
// reboot failed with "generation root moved or replaced". These tests fake
// that renumbering by rewriting the device numbers the anchor and the ledger
// recorded in the earlier boot.

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func readTestAnchor(t *testing.T, logical string) (generationAnchor, map[string]any) {
	t.Helper()
	raw, err := os.ReadFile(logical + ".generations.anchor")
	if err != nil {
		t.Fatal(err)
	}
	var a generationAnchor
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	return a, fields
}

// writeTestAnchor writes v as the anchor, keeping the file private (0600,
// one link): only the recorded identity changes.
func writeTestAnchor(t *testing.T, logical string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(logical+".generations.anchor", append(raw, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
}

// renumberTestLedger rewrites every ledger ancestry entry on device from to
// device to, as an APFS volume renumbered by a reboot would appear.
func renumberTestLedger(t *testing.T, logical string, from, to uint64) {
	t.Helper()
	path := filepath.Join(logical+".generations", "ledger.jsonl")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []byte
	scan := bufio.NewScanner(strings.NewReader(string(raw)))
	for scan.Scan() {
		var e generationEvent
		if err := json.Unmarshal(scan.Bytes(), &e); err != nil {
			t.Fatal(err)
		}
		for i := range e.Parents {
			if e.Parents[i].Device == from {
				e.Parents[i].Device = to
			}
		}
		line, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		out = append(append(out, line...), '\n')
	}
	if err := os.WriteFile(path, out, 0600); err != nil {
		t.Fatal(err)
	}
}

// reserveAndRelease makes one generation in boot and releases it unlaunched.
func reserveAndRelease(t *testing.T, logical, boot string) {
	t.Helper()
	r, err := reserveFUSEGeneration(logical, "digest", generationBootSnapshot(boot))
	if err != nil {
		t.Fatal(err)
	}
	r.close()
}

func TestGenerationAnchorRecordsBootID(t *testing.T) {
	logical := generationTestPath(t)
	reserveAndRelease(t, logical, "boot-a")
	a, _ := readTestAnchor(t, logical)
	if a.BootID != "boot-a" || a.LogicalPath != logical || a.Root.Path != logical+".generations" {
		t.Fatalf("anchor = %+v", a)
	}
	// Exact match in a later boot: the anchor is confirmed for that boot.
	reserveAndRelease(t, logical, "boot-b")
	if b, _ := readTestAnchor(t, logical); b.BootID != "boot-b" || b.Root != a.Root {
		t.Fatalf("anchor after a later boot = %+v (was %+v)", b, a)
	}
}

// In the boot that wrote the anchor a device change is a mount-over or a
// swap: refused.
func TestGenerationAnchorSameBootDeviceMismatchFails(t *testing.T) {
	logical := generationTestPath(t)
	reserveAndRelease(t, logical, "boot-a")
	a, _ := readTestAnchor(t, logical)
	real := a.Root.Device
	a.Root.Device = real + 3
	writeTestAnchor(t, logical, a)
	renumberTestLedger(t, logical, real, real+3)
	_, err := reserveFUSEGeneration(logical, "digest", generationBootSnapshot("boot-a"))
	if err == nil || !strings.Contains(err.Error(), "moved or replaced") {
		t.Fatalf("same-boot device change accepted: %v", err)
	}
	if after, _ := readTestAnchor(t, logical); after != a {
		t.Fatalf("a refused anchor was rewritten: %+v", after)
	}
}

// The live failure: a reboot renumbers the volume. Same path, same inode:
// accepted, and the anchor is rewritten with the new device and boot.
func TestGenerationAnchorCrossBootAPFSDeviceChangeRefreshes(t *testing.T) {
	logical := generationTestPath(t)
	reserveAndRelease(t, logical, "boot-a")
	a, _ := readTestAnchor(t, logical)
	real := a.Root.Device
	old := a
	old.Root.Device = real + 3 // the number the earlier boot saw
	writeTestAnchor(t, logical, old)
	renumberTestLedger(t, logical, real, real+3)

	r, err := reserveFUSEGeneration(logical, "digest", generationBootSnapshot("boot-b"))
	if err != nil {
		t.Fatalf("APFS device renumbering across a reboot refused: %v", err)
	}
	r.close()
	refreshed, _ := readTestAnchor(t, logical)
	if refreshed.Root != a.Root || refreshed.BootID != "boot-b" || refreshed.LogicalPath != logical {
		t.Fatalf("anchor not refreshed: %+v (want root %+v, boot-b)", refreshed, a.Root)
	}
	info, err := os.Lstat(logical + ".generations.anchor")
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		t.Fatalf("refreshed anchor not private: %v %v", info, err)
	}
	if _, err := os.Lstat(logical + ".generations.anchor.tmp"); !os.IsNotExist(err) {
		t.Fatalf("refresh left its temporary file: %v", err)
	}
	// The refresh is bound to boot-b: a device change later in boot-b is
	// refused again.
	refreshed.Root.Device = real + 7
	writeTestAnchor(t, logical, refreshed)
	if _, err := reserveFUSEGeneration(logical, "digest", generationBootSnapshot("boot-b")); err == nil {
		t.Fatal("device change within the refreshed boot accepted")
	}
}

// A different inode is a different directory, in any boot.
func TestGenerationAnchorCrossBootInodeMismatchFails(t *testing.T) {
	logical := generationTestPath(t)
	reserveAndRelease(t, logical, "boot-a")
	a, _ := readTestAnchor(t, logical)
	for _, tc := range []struct {
		name string
		edit func(*generationAnchor)
	}{
		{"inode", func(x *generationAnchor) { x.Root.Inode++; x.Root.Device += 3 }},
		{"inode only", func(x *generationAnchor) { x.Root.Inode++ }},
		{"path", func(x *generationAnchor) { x.Root.Path += "-elsewhere"; x.Root.Device += 3 }},
		{"logical path", func(x *generationAnchor) { x.LogicalPath += "-elsewhere"; x.Root.Device += 3 }},
	} {
		bad := a
		tc.edit(&bad)
		writeTestAnchor(t, logical, bad)
		_, err := reserveFUSEGeneration(logical, "digest", generationBootSnapshot("boot-b"))
		if err == nil || !strings.Contains(err.Error(), "moved or replaced") {
			t.Fatalf("%s: cross-boot mismatch accepted: %v", tc.name, err)
		}
		if after, _ := readTestAnchor(t, logical); after != bad {
			t.Fatalf("%s: a refused anchor was rewritten: %+v", tc.name, after)
		}
	}
}

// An anchor written before the boot ID existed is treated as an earlier
// boot: a matching inode passes and the anchor gains the boot; a different
// inode is refused.
func TestGenerationAnchorLegacyWithoutBootID(t *testing.T) {
	logical := generationTestPath(t)
	reserveAndRelease(t, logical, "boot-a")
	a, fields := readTestAnchor(t, logical)
	real := a.Root.Device
	delete(fields, "boot_id")

	bad := a
	bad.BootID = ""
	bad.Root.Inode++
	bad.Root.Device = real + 3
	writeTestAnchor(t, logical, map[string]any{"logical_path": bad.LogicalPath, "root": bad.Root})
	if _, err := reserveFUSEGeneration(logical, "digest", generationBootSnapshot("boot-b")); err == nil ||
		!strings.Contains(err.Error(), "moved or replaced") {
		t.Fatalf("legacy anchor with another inode accepted: %v", err)
	}

	root := fields["root"].(map[string]any)
	root["device"] = real + 3
	writeTestAnchor(t, logical, fields)
	renumberTestLedger(t, logical, real, real+3)
	if raw, _ := os.ReadFile(logical + ".generations.anchor"); strings.Contains(string(raw), "boot_id") {
		t.Fatalf("fixture is not a legacy anchor: %s", raw)
	}
	r, err := reserveFUSEGeneration(logical, "digest", generationBootSnapshot("boot-b"))
	if err != nil {
		t.Fatalf("legacy anchor with the same inode refused: %v", err)
	}
	r.close()
	if up, _ := readTestAnchor(t, logical); up.Root != a.Root || up.BootID != "boot-b" {
		t.Fatalf("legacy anchor not upgraded: %+v", up)
	}
}

// Explicit recovery passes no boot: it never refreshes the anchor.
func TestGenerationAnchorRecoveryNeverRefreshes(t *testing.T) {
	logical := generationTestPath(t)
	reserveAndRelease(t, logical, "boot-a")
	a, _ := readTestAnchor(t, logical)
	old := a
	old.Root.Device += 3
	old.BootID = ""
	writeTestAnchor(t, logical, old)
	parent, err := os.Open(filepath.Dir(logical))
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	root, err := os.Open(logical + ".generations")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	err = checkGenerationAnchor(parent, root, filepath.Base(logical)+".generations", logical, logical+".generations", "", false)
	if err == nil || !strings.Contains(err.Error(), "moved or replaced") {
		t.Fatalf("recovery accepted a device change: %v", err)
	}
	if after, _ := readTestAnchor(t, logical); after != old {
		t.Fatalf("recovery rewrote the anchor: %+v", after)
	}
}

func TestGenerationAncestryMatchesAcrossBoots(t *testing.T) {
	saved := []generationIdentity{{"/", 1, 2}, {"/Users", 5, 10}, {"/Users/x", 5, 11}}
	renumbered := []generationIdentity{{"/", 2, 2}, {"/Users", 9, 10}, {"/Users/x", 9, 11}}
	if generationAncestryMatches(saved, renumbered, true) {
		t.Fatal("same boot accepted renumbered devices")
	}
	if !generationAncestryMatches(saved, renumbered, false) {
		t.Fatal("earlier boot refused a consistent renumbering")
	}
	split := []generationIdentity{{"/", 2, 2}, {"/Users", 9, 10}, {"/Users/x", 8, 11}}
	if generationAncestryMatches(saved, split, false) {
		t.Fatal("one old device mapped to two new devices (a mount over a child) accepted")
	}
	merged := []generationIdentity{{"/", 9, 2}, {"/Users", 9, 10}, {"/Users/x", 9, 11}}
	if generationAncestryMatches(saved, merged, false) {
		t.Fatal("two old devices mapped to one new device accepted")
	}
	inode := []generationIdentity{{"/", 2, 2}, {"/Users", 9, 10}, {"/Users/x", 9, 12}}
	if generationAncestryMatches(saved, inode, false) {
		t.Fatal("changed inode accepted")
	}
	if generationAncestryMatches(saved, renumbered[:2], false) {
		t.Fatal("shorter ancestry accepted")
	}
}
