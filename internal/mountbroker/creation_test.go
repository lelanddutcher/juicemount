package mountbroker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

func testSpec() Spec {
	return Spec{MountPath: "/Volumes/owned", Source: "127.0.0.1:/jm-0123456789abcdef0123456789abcdef", Endpoint: "127.0.0.1:11049", ExportPath: "/jm-0123456789abcdef0123456789abcdef", MetadataPath: "/private/owned/meta.db"}
}
func testSnapshot(entries ...mounttable.MountEntry) mounttable.Snapshot {
	return mounttable.Snapshot{Version: 1, BootID: "boot-a", Entries: append([]mounttable.MountEntry{}, entries...)}
}
func testEntry() mounttable.MountEntry {
	s := testSpec()
	return mounttable.MountEntry{Path: s.MountPath, Source: s.Source, Type: "nfs", FSID: [2]int32{12, 34}}
}
func testCreator(t *testing.T) Creator {
	t.Helper()
	directory := t.TempDir()
	if err := os.Chmod(directory, 0700); err != nil {
		t.Fatal(err)
	}
	return Creator{Directory: directory}
}
func readRecord(t *testing.T, c Creator) *Record {
	t.Helper()
	j, err := openJournal(c.Directory, testSpec().MountPath)
	if err != nil {
		t.Fatal(err)
	}
	defer j.close()
	r, err := j.read()
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestCreationPersistsIntentBeforeCommandAndObservedReceiptAfter(t *testing.T) {
	c := testCreator(t)
	observations, commands := 0, 0
	c.Observe = func(context.Context) (mounttable.Snapshot, error) {
		observations++
		if observations == 1 {
			return testSnapshot(), nil
		}
		return testSnapshot(testEntry()), nil
	}
	result := c.Create(context.Background(), testSpec(), func() error {
		commands++
		// Another creator must not start or even inspect while this callback owns the lock.
		other := c
		other.Observe = func(context.Context) (mounttable.Snapshot, error) {
			t.Fatal("concurrent observation")
			return mounttable.Snapshot{}, nil
		}
		if r := other.Create(context.Background(), testSpec(), func() error { t.Fatal("concurrent mount"); return nil }); r.Err == nil {
			t.Fatal("parallel creator entered")
		}
		paths, _ := filepath.Glob(filepath.Join(c.Directory, "*.json"))
		if len(paths) != 1 {
			t.Fatal("intent missing before command")
		}
		data, err := os.ReadFile(paths[0])
		if err != nil {
			t.Fatal(err)
		}
		var record Record
		if err := json.Unmarshal(data, &record); err != nil || record.State != InFlight || record.Mount != nil || record.Spec != testSpec() {
			t.Fatalf("bad durable intent: %s %v", data, err)
		}
		return nil
	})
	if result.Failure() != nil || !result.Attempted || commands != 1 || observations != 2 {
		t.Fatalf("result=%+v commands=%d observations=%d", result, commands, observations)
	}
	rec := readRecord(t, c)
	if rec.State != Observed || rec.Mount == nil || *rec.Mount != testEntry() || rec.OperationID != result.OperationID {
		t.Fatalf("receipt=%+v", rec)
	}
	// Even a successful old observation is not permission for a fresh generation/replay.
	// Same boot, already absent from the mount table: still not permission.
	c.Observe = func(context.Context) (mounttable.Snapshot, error) { return testSnapshot(), nil }
	if r := c.Create(context.Background(), testSpec(), func() error { t.Fatal("replayed mount"); return nil }); r.State != InFlight || r.Attempted || r.Err == nil {
		t.Fatalf("replay=%+v", r)
	}
}

func TestCreationRefusesUnknownForeignAndDescendantBeforeCommand(t *testing.T) {
	descendant := testEntry()
	descendant.Path += "/foreign"
	caseAlias := testEntry()
	caseAlias.Path = strings.ToUpper(caseAlias.Path)
	for name, snapshot := range map[string]mounttable.Snapshot{"unknown": {}, "foreign": testSnapshot(testEntry()), "descendant": testSnapshot(descendant), "case-alias": testSnapshot(caseAlias)} {
		t.Run(name, func(t *testing.T) {
			c := testCreator(t)
			c.Observe = func(context.Context) (mounttable.Snapshot, error) { return snapshot, nil }
			r := c.Create(context.Background(), testSpec(), func() error { t.Fatal("mount ran"); return nil })
			if r.Err == nil || r.Attempted {
				t.Fatalf("result=%+v", r)
			}
			if readRecord(t, c) != nil {
				t.Fatal("refusal published intent")
			}
		})
	}
}

func TestCreationAmbiguousCommandOutcomeRetainsIntentAcrossReopen(t *testing.T) {
	foreign := testEntry()
	foreign.Source = "foreign:/export"
	changedBoot := testSnapshot(testEntry())
	changedBoot.BootID = "boot-b"
	zeroFSID := testEntry()
	zeroFSID.FSID = [2]int32{}
	for name, snapshot := range map[string]mounttable.Snapshot{"absent": testSnapshot(), "foreign": testSnapshot(foreign), "duplicate": testSnapshot(testEntry(), testEntry()), "boot-change": changedBoot, "zero-fsid": testSnapshot(zeroFSID), "query-failed": {}} {
		t.Run(name, func(t *testing.T) {
			c := testCreator(t)
			n := 0
			c.Observe = func(context.Context) (mounttable.Snapshot, error) {
				n++
				if n == 1 {
					return testSnapshot(), nil
				}
				return snapshot, nil
			}
			r := c.Create(context.Background(), testSpec(), func() error { return errors.New("command outcome uncertain") })
			if r.State != Unknown || !r.Attempted || r.Err == nil {
				t.Fatalf("result=%+v", r)
			}
			if rec := readRecord(t, c); rec.State != InFlight || rec.Mount != nil {
				t.Fatalf("lost intent %+v", rec)
			}
			if next := c.Create(context.Background(), testSpec(), func() error { t.Fatal("replayed command"); return nil }); next.Attempted || next.Err == nil {
				t.Fatal("unsettled attempt replayed")
			}
		})
	}
}

func TestCreationDurabilityFailuresNeverBecomeSuccess(t *testing.T) {
	for _, point := range []string{"intent-file", "intent-dir", "receipt-file", "receipt-dir"} {
		t.Run(point, func(t *testing.T) {
			c := testCreator(t)
			n := 0
			c.Observe = func(context.Context) (mounttable.Snapshot, error) {
				n++
				if n == 1 {
					return testSnapshot(), nil
				}
				return testSnapshot(testEntry()), nil
			}
			fileSyncs, dirSyncs, commands := 0, 0, 0
			c.syncFile = func(f *os.File) error {
				fileSyncs++
				if point == "intent-file" && fileSyncs == 1 || point == "receipt-file" && fileSyncs == 2 {
					return errors.New("injected file fsync")
				}
				return f.Sync()
			}
			c.syncDir = func(f *os.File) error {
				dirSyncs++
				if point == "intent-dir" && dirSyncs == 1 || point == "receipt-dir" && dirSyncs == 2 {
					return errors.New("injected directory fsync")
				}
				return f.Sync()
			}
			r := c.Create(context.Background(), testSpec(), func() error { commands++; return nil })
			if r.Err == nil || r.State != Unknown {
				t.Fatalf("false durable success %+v", r)
			}
			if strings.HasPrefix(point, "intent") && commands != 0 {
				t.Fatal("command before durable intent")
			}
			if strings.HasPrefix(point, "receipt") && (!r.Attempted || commands != 1) {
				t.Fatal("lost custody of attempted mount")
			}
		})
	}
}

func TestCreationRejectsInRootSymlinkLockBeforeEffects(t *testing.T) {
	c := testCreator(t)
	j, err := openJournal(c.Directory, testSpec().MountPath)
	if err != nil {
		t.Fatal(err)
	}
	lock := filepath.Join(c.Directory, j.name+".lock")
	j.close()
	if err := os.Remove(lock); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("unexpected-target", lock); err != nil {
		t.Fatal(err)
	}
	c.Observe = func(context.Context) (mounttable.Snapshot, error) {
		t.Fatal("symlink reached observation")
		return mounttable.Snapshot{}, nil
	}
	result := c.Create(context.Background(), testSpec(), func() error { t.Fatal("symlink admitted mount"); return nil })
	if result.Err == nil || result.Attempted {
		t.Fatalf("symlink admitted: %+v", result)
	}
	if _, err := os.Lstat(filepath.Join(c.Directory, "unexpected-target")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("symlink target created: %v", err)
	}
}

func TestCreationRejectsCorruptSymlinkHardlinkAndInsecureJournal(t *testing.T) {
	for _, kind := range []string{"corrupt", "trailing", "oversized", "symlink", "hardlink", "insecure"} {
		t.Run(kind, func(t *testing.T) {
			c := testCreator(t)
			j, err := openJournal(c.Directory, testSpec().MountPath)
			if err != nil {
				t.Fatal(err)
			}
			name := filepath.Join(c.Directory, j.name)
			j.close()
			switch kind {
			case "symlink":
				if err := os.Symlink(filepath.Join(t.TempDir(), "missing"), name); err != nil {
					t.Fatal(err)
				}
			case "hardlink":
				other := filepath.Join(t.TempDir(), "outside")
				os.WriteFile(other, []byte("{}"), 0600)
				if err := os.Link(other, name); err != nil {
					t.Fatal(err)
				}
			case "insecure":
				os.Chmod(c.Directory, 0755)
			default:
				data := "{"
				if kind == "trailing" {
					data = "{} {}"
				}
				if kind == "oversized" {
					data = strings.Repeat(" ", 70<<10)
				}
				if err := os.WriteFile(name, []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			c.Observe = func(context.Context) (mounttable.Snapshot, error) {
				t.Fatal("invalid journal reached observation")
				return mounttable.Snapshot{}, nil
			}
			r := c.Create(context.Background(), testSpec(), func() error { t.Fatal("invalid journal mount"); return nil })
			if r.Err == nil || r.Attempted {
				t.Fatalf("result=%+v", r)
			}
		})
	}
}

// Parent kills only its own test child after the callback proves the intent is
// on disk. Reopening must refuse replay; the mount callback is a stand-in.
func TestCreationCrashRetainsIntent(t *testing.T) {
	if directory := os.Getenv("JM_CREATION_CRASH_CHILD"); directory != "" {
		c := Creator{Directory: directory, Observe: func(context.Context) (mounttable.Snapshot, error) { return testSnapshot(), nil }}
		c.Create(context.Background(), testSpec(), func() error {
			if err := os.WriteFile(filepath.Join(directory, "entered"), []byte("ready"), 0600); err != nil {
				panic(err)
			}
			select {}
		})
		os.Exit(9)
	}
	c := testCreator(t)
	cmd := exec.Command(os.Args[0], "-test.run=^TestCreationCrashRetainsIntent$", "-test.count=1")
	cmd.Env = append(os.Environ(), "JM_CREATION_CRASH_CHILD="+c.Directory)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(c.Directory, "entered")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("owned child did not reach mount barrier")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	// Same boot: the dead process may have left a mount command behind.
	c.Observe = func(context.Context) (mounttable.Snapshot, error) { return testSnapshot(), nil }
	r := c.Create(context.Background(), testSpec(), func() error { t.Fatal("crashed intent ran command"); return nil })
	if r.State != InFlight || r.Attempted || r.Record == nil || r.Record.Mount != nil {
		t.Fatalf("reopened %+v", r)
	}
}

func TestIncompleteSnapshotNeverProvesAbsenceOrAdmitsCreation(t *testing.T) {
	for _, snapshot := range []mounttable.Snapshot{
		{Version: 1, BootID: "boot"},
		testSnapshot(mounttable.MountEntry{Path: "relative", Source: "s", Type: "nfs"}),
		testSnapshot(mounttable.MountEntry{Path: "/other", Source: "s"}),
		testSnapshot(mounttable.MountEntry{Path: "/other", Type: "nfs"}),
	} {
		if ObservedAbsent(snapshot, testSpec().MountPath) {
			t.Fatal("incomplete snapshot reported absence")
		}
		c := testCreator(t)
		c.Observe = func(context.Context) (mounttable.Snapshot, error) { return snapshot, nil }
		if r := c.Create(context.Background(), testSpec(), func() error { t.Fatal("incomplete snapshot admitted command"); return nil }); r.Err == nil {
			t.Fatal("incomplete snapshot accepted")
		}
	}
}

func TestExportTokenAndSpecValidate(t *testing.T) {
	const tok = "0123456789abcdef0123456789abcdef"

	validExports := []struct {
		name       string
		exportPath string
		endpoint   string
		hostPrefix string
	}{
		{"legacy-bare", "/jm-" + tok, "127.0.0.1:11049", "127.0.0.1"},
		{"named-hyphen", "/jm-" + tok + "/zpool-dev", "127.0.0.1:11049", "127.0.0.1"},
		{"named-space", "/jm-" + tok + "/Studio Media", "127.0.0.1:11049", "127.0.0.1"},
		{"named-cafe-nfc", "/jm-" + tok + "/Caf\u00e9", "127.0.0.1:11049", "127.0.0.1"},
		{"named-cafe-nfd", "/jm-" + tok + "/Cafe\u0301", "127.0.0.1:11049", "127.0.0.1"},
		{"named-ipv6", "/jm-" + tok + "/Studio Media", "[::1]:11049", "[::1]"},
		{"named-max-64", "/jm-" + tok + "/" + strings.Repeat("a", 64), "127.0.0.1:11049", "127.0.0.1"},
	}
	for _, tc := range validExports {
		t.Run("valid-"+tc.name, func(t *testing.T) {
			got, ok := ExportToken(tc.exportPath)
			if !ok || got != tok || len(got) != 32 {
				t.Fatalf("ExportToken(%q) = (%q, %v), want (%q, true)", tc.exportPath, got, ok, tok)
			}
			spec := Spec{
				MountPath:    "/Volumes/owned",
				Source:       tc.hostPrefix + ":" + tc.exportPath,
				Endpoint:     tc.endpoint,
				ExportPath:   tc.exportPath,
				MetadataPath: "/private/owned/meta.db",
			}
			if err := spec.Validate(); err != nil {
				t.Fatalf("Spec.Validate() unexpected error for %q: %v", tc.exportPath, err)
			}
		})
	}

	invalidExports := []struct {
		name       string
		exportPath string
	}{
		{"empty", ""},
		{"root", "/"},
		{"prefix-only", "/jm-"},
		{"all-zero", "/jm-00000000000000000000000000000000"},
		{"all-zero-named", "/jm-00000000000000000000000000000000/zpool"},
		{"short-token", "/jm-0123456789abcdef0123456789abcde"},
		{"uppercase-hex", "/jm-0123456789abcdef0123456789abcdeF"},
		{"non-hex", "/jm-0123456789abcdef0123456789abcdeg"},
		{"extra-no-slash", "/jm-" + tok + "extra"},
		{"trailing-slash", "/jm-" + tok + "/"},
		{"double-slash", "/jm-" + tok + "//zpool"},
		{"extra-slash", "/jm-" + tok + "/a/b"},
		{"named-trailing-slash", "/jm-" + tok + "/zpool/"},
		{"dot", "/jm-" + tok + "/."},
		{"dotdot", "/jm-" + tok + "/.."},
		{"traversal", "/jm-" + tok + "/../etc"},
		{"backslash", "/jm-" + tok + `/a\b`},
		{"colon", "/jm-" + tok + "/Edit:2026"},
		{"comma", "/jm-" + tok + "/a,b"},
		{"semicolon", "/jm-" + tok + "/a;b"},
		{"at", "/jm-" + tok + "/a@b"},
		{"percent", "/jm-" + tok + "/a%20b"},
		{"bidi-rlo", "/jm-" + tok + "/\u202Eevil"},
		{"zwsp", "/jm-" + tok + "/\u200B"},
		{"line-separator", "/jm-" + tok + "/a\u2028b"},
		{"paragraph-separator", "/jm-" + tok + "/a\u2029b"},
		{"nbsp", "/jm-" + tok + "/a\u00a0b"},
		{"standalone-combining-mark", "/jm-" + tok + "/\u0301abc"},
		{"nul", "/jm-" + tok + "/a\x00b"},
		{"newline", "/jm-" + tok + "/a\nb"},
		{"tab", "/jm-" + tok + "/a\tb"},
		{"del", "/jm-" + tok + "/a\x7fb"},
		{"whitespace-only", "/jm-" + tok + "/   "},
		{"leading-space", "/jm-" + tok + "/ lead"},
		{"trailing-space", "/jm-" + tok + "/trail "},
		{"overlong-65", "/jm-" + tok + "/" + strings.Repeat("a", 65)},
		{"invalid-utf8", "/jm-" + tok + "/bad\xffname"},
	}
	for _, tc := range invalidExports {
		t.Run("invalid-"+tc.name, func(t *testing.T) {
			if got, ok := ExportToken(tc.exportPath); ok || got != "" {
				t.Fatalf("ExportToken(%q) = (%q, %v), want (\"\", false)", tc.exportPath, got, ok)
			}
			spec := Spec{
				MountPath:    "/Volumes/owned",
				Source:       "127.0.0.1:" + tc.exportPath,
				Endpoint:     "127.0.0.1:11049",
				ExportPath:   tc.exportPath,
				MetadataPath: "/private/owned/meta.db",
			}
			if err := spec.Validate(); err == nil {
				t.Fatalf("Spec.Validate() accepted invalid export %q", tc.exportPath)
			}
		})
	}

	t.Run("source-mismatch-rejected", func(t *testing.T) {
		spec := Spec{
			MountPath:    "/Volumes/owned",
			Source:       "127.0.0.1:/jm-" + tok,
			Endpoint:     "127.0.0.1:11049",
			ExportPath:   "/jm-" + tok + "/zpool-dev",
			MetadataPath: "/private/owned/meta.db",
		}
		if err := spec.Validate(); err == nil {
			t.Fatal("Spec.Validate() accepted mismatched Source and ExportPath")
		}
	})

	t.Run("named-export-create-roundtrip", func(t *testing.T) {
		c := testCreator(t)
		spec := Spec{
			MountPath:    "/Volumes/owned",
			Source:       "127.0.0.1:/jm-" + tok + "/Studio Media",
			Endpoint:     "127.0.0.1:11049",
			ExportPath:   "/jm-" + tok + "/Studio Media",
			MetadataPath: "/private/owned/meta.db",
		}
		entry := mounttable.MountEntry{Path: spec.MountPath, Source: spec.Source, Type: "nfs", FSID: [2]int32{12, 34}}
		n := 0
		c.Observe = func(context.Context) (mounttable.Snapshot, error) {
			n++
			if n == 1 {
				return testSnapshot(), nil
			}
			return testSnapshot(entry), nil
		}
		res := c.Create(context.Background(), spec, func() error { return nil })
		if res.Failure() != nil || res.Record == nil || res.Record.Spec != spec {
			t.Fatalf("named export Create failed: %+v", res)
		}
		rec := readRecord(t, c)
		if rec == nil || rec.State != Observed || rec.Spec != spec || rec.Mount == nil || *rec.Mount != entry {
			t.Fatalf("named export persisted record mismatch: %+v", rec)
		}
	})
}

// A power loss leaves the record of a mount that nothing can retire any more.
// Only a different boot with a complete, clean mount table may supersede it.
func TestCreationSupersedesUnretiredRecordOnlyAfterReboot(t *testing.T) {
	elsewhere := testEntry()
	elsewhere.Path = "/Volumes/elsewhere"
	reused := elsewhere
	reused.Source = "other:/export" // a reboot reuses FSIDs
	boot := func(id string, entries ...mounttable.MountEntry) mounttable.Snapshot {
		s := testSnapshot(entries...)
		s.BootID = id
		return s
	}
	for _, state := range []State{InFlight, Observed} {
		for _, tc := range []struct {
			name   string
			before mounttable.Snapshot
			err    error
			admit  bool
		}{
			{"next boot", boot("boot-b"), nil, true},
			{"next boot, reused fsid", boot("boot-b", reused), nil, true},
			{"same boot", boot("boot-a"), nil, false},
			{"next boot, path occupied", boot("boot-b", testEntry()), nil, false},
			{"next boot, source mounted elsewhere", boot("boot-b", elsewhere), nil, false},
			{"unknown boot", boot(""), nil, false},
			{"incomplete table", mounttable.Snapshot{Version: 1, BootID: "boot-b"}, nil, false},
			{"table unavailable", mounttable.Snapshot{}, errors.New("probe failed"), false},
		} {
			t.Run(string(state)+"/"+tc.name, func(t *testing.T) {
				c := testCreator(t)
				if state == Observed {
					observedOperation(t, &c)
				} else {
					c.Observe = func(context.Context) (mounttable.Snapshot, error) { return testSnapshot(), nil }
					c.Create(context.Background(), testSpec(), func() error { return errors.New("power lost") })
				}
				before, n := readRecord(t, c), 0
				c.Observe = func(context.Context) (mounttable.Snapshot, error) {
					if n++; n == 1 {
						return tc.before, tc.err
					}
					return boot("boot-b", append(append([]mounttable.MountEntry{}, tc.before.Entries...), testEntry())...), nil
				}
				ran := false
				r := c.Create(context.Background(), testSpec(), func() error { ran = true; return nil })
				if ran != tc.admit {
					t.Fatalf("mount command ran=%v want %v: %+v", ran, tc.admit, r)
				}
				if tc.admit && (!r.Attempted || readRecord(t, c).BootID != "boot-b") {
					t.Fatalf("successor not recorded in the new boot: %+v", r)
				}
				if !tc.admit && readRecord(t, c).OperationID != before.OperationID {
					t.Fatal("refusal changed the old record")
				}
			})
		}
	}
}
