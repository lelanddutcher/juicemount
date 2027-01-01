//go:build !serviceclient

package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
	"github.com/lelanddutcher/juicemount/metadata"
)

func seedMetadataDBForArchive(t *testing.T, dir string, seed func(*metadata.Store)) string {
	t.Helper()
	dbPath := filepath.Join(dir, "metadata.db")
	store, err := metadata.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if seed != nil {
		seed(store)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	return dbPath
}

func TestArchiveMetadataArchivesDBAndSidecarsAndClearsVolumeBinding(t *testing.T) {
	dir := t.TempDir()
	pinPath := filepath.Join(dir, "pin.db")
	if err := os.WriteFile(pinPath, []byte("keep-pins"), 0o600); err != nil {
		t.Fatal(err)
	}
	const oldUUID = "11111111-1111-4111-8111-111111111111"
	const newUUID = "22222222-2222-4222-8222-222222222222"
	const logicalURL = "redis://nas.example:30179/1"
	backend, err := cache.BackendIdentity(logicalURL)
	if err != nil {
		t.Fatal(err)
	}
	dbPath := seedMetadataDBForArchive(t, dir, func(s *metadata.Store) {
		if err := cache.SaveVolumeBinding(s, cache.VolumeBinding{Version: 1, Backend: backend, UUID: oldUUID, BlockSize: 4 << 20}); err != nil {
			t.Fatal(err)
		}
		// A completed ('done') spool row must not block archiving.
		if _, err := s.DB().Exec(`INSERT INTO spool_entries (nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES ('/done.mov','done.bin',10,'done',1,1)`); err != nil {
			t.Fatal(err)
		}
	})
	// Simulate present WAL/SHM sidecars left beside metadata.db.
	if err := os.WriteFile(dbPath+"-wal", []byte{}, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dbPath+"-shm", []byte{}, 0o600); err != nil {
		t.Fatal(err)
	}

	oldNow := archiveMetadataNow
	archiveMetadataNow = func() time.Time { return time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC) }
	t.Cleanup(func() { archiveMetadataNow = oldNow })

	resp := dispatchServingRequest(servicecontrol.Request{
		Version: 1, Build: version.Commit, Method: "archive-metadata", Strings: []string{dbPath},
	})
	if resp.Error != "" {
		t.Fatalf("dispatch error: %s", resp.Error)
	}
	var got ArchiveMetadataResult
	if err := json.Unmarshal([]byte(resp.Text), &got); err != nil {
		t.Fatalf("unmarshal reply %q: %v", resp.Text, err)
	}
	if !got.OK || got.BackupDir != filepath.Join(dir, "metadata-backup-20270102-030405") {
		t.Fatalf("unexpected archive result: %+v", got)
	}
	for _, leaf := range []string{"metadata.db", "metadata.db-wal", "metadata.db-shm"} {
		if _, err := os.Stat(filepath.Join(dir, leaf)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("active %s still present after archive: %v", leaf, err)
		}
		if _, err := os.Stat(filepath.Join(got.BackupDir, leaf)); err != nil {
			t.Fatalf("archived %s missing in %s: %v", leaf, got.BackupDir, err)
		}
	}
	if data, err := os.ReadFile(pinPath); err != nil || string(data) != "keep-pins" {
		t.Fatalf("pin.db modified: %q %v", data, err)
	}

	// Next Start opens a fresh DB with no stale binding and binds the new NAS UUID.
	fresh, err := metadata.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists, err := cache.LoadVolumeBinding(fresh, logicalURL); err != nil || exists {
		_ = fresh.Close()
		t.Fatalf("stale binding survived archive: exists=%v err=%v", exists, err)
	}
	if err := cache.SaveVolumeBinding(fresh, cache.VolumeBinding{Version: 1, Backend: backend, UUID: newUUID, BlockSize: 4 << 20}); err != nil {
		_ = fresh.Close()
		t.Fatalf("save new NAS binding after archive: %v", err)
	}
	if err := fresh.Close(); err != nil {
		t.Fatal(err)
	}

	// Second archive in the same second gets a collision-free suffix without clobbering.
	second := archiveMetadataDB(dbPath)
	if !second.OK || second.BackupDir != filepath.Join(dir, "metadata-backup-20270102-030405-1") {
		t.Fatalf("second archive result = %+v", second)
	}
}

func TestArchiveMetadataRefusesPendingInProgressFailedAndOfflineWrites(t *testing.T) {
	cases := []struct {
		name        string
		sql         string
		wantPending int
		wantFailed  int
		wantOther   int
	}{
		{"writing", `INSERT INTO spool_entries (nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES ('/a.mov','a.bin',10,'writing',1,1)`, 1, 0, 0},
		{"ready", `INSERT INTO spool_entries (nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES ('/b.mov','b.bin',10,'ready',1,1)`, 1, 0, 0},
		{"draining", `INSERT INTO spool_entries (nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES ('/c.mov','c.bin',10,'draining',1,1)`, 1, 0, 0},
		{"failed", `INSERT INTO spool_entries (nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES ('/d.mov','d.bin',10,'failed',1,1)`, 0, 1, 0},
		{"pending_symlink", `INSERT INTO pending_symlinks (link_path, target, created_at) VALUES ('/link','/dst',1)`, 0, 0, 1},
		{"pending_dir", `INSERT INTO pending_dirs (dir_path, inode, created_at) VALUES ('/dir',42,1)`, 0, 0, 1},
		{"set_aside", `INSERT INTO set_aside_files (file, path, size, reason, created_at) VALUES ('s.bin','/s.mov',10,'err',1)`, 0, 0, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			dbPath := seedMetadataDBForArchive(t, dir, func(s *metadata.Store) {
				if _, err := s.DB().Exec(tc.sql); err != nil {
					t.Fatal(err)
				}
			})
			got := archiveMetadataDB(dbPath)
			if got.OK || got.Code != "spool_not_empty" || got.PendingSpool != tc.wantPending || got.FailedSpool != tc.wantFailed || got.PendingOther != tc.wantOther {
				t.Fatalf("got %+v, want spool_not_empty (%d,%d,%d)", got, tc.wantPending, tc.wantFailed, tc.wantOther)
			}
			if _, err := os.Stat(dbPath); err != nil {
				t.Fatalf("refused archive removed metadata.db: %v", err)
			}
			matches, _ := filepath.Glob(filepath.Join(dir, "metadata-backup-*"))
			if len(matches) != 0 {
				t.Fatalf("refused archive created backup dirs: %v", matches)
			}
		})
	}
}

func TestArchiveMetadataRefusesActiveStoreDesiredStateAndUnsafePaths(t *testing.T) {
	// Active metadata.Open flock held by another caller -> refused.
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "metadata.db")
	openStore, err := metadata.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer openStore.Close()
	if got := archiveMetadataDB(dbPath); got.OK || got.Code != "active" {
		t.Fatalf("open store flock not refused: %+v", got)
	}
	_ = openStore.Close()

	// Active serving-desired state ("pending") -> refused.
	root := controlIsolationFixture(t)
	isoDB := filepath.Join(root, "data", "metadata.db")
	if err := os.MkdirAll(filepath.Dir(isoDB), 0o700); err != nil {
		t.Fatal(err)
	}
	seedMetadataDBForArchive(t, filepath.Dir(isoDB), nil)
	if _, err := beginServingDesired(ServerConfig{DBPath: isoDB}); err != nil {
		t.Fatal(err)
	}
	if got := archiveMetadataDB(isoDB); got.OK || got.Code != "active" {
		t.Fatalf("pending desired state not refused: %+v", got)
	}
	if _, err := stopServingDesired(); err != nil {
		t.Fatal(err)
	}
	// Outside isolated root -> refused.
	if got := archiveMetadataDB(dbPath); got.OK || got.Code != "invalid_path" {
		t.Fatalf("outside isolation root not refused: %+v", got)
	}
	// Non-metadata.db or relative path -> refused.
	for _, bad := range []string{"", "metadata.db", filepath.Join(root, "data", "pin.db")} {
		if got := archiveMetadataDB(bad); got.OK || got.Code != "invalid_path" {
			t.Fatalf("bad path %q not refused: %+v", bad, got)
		}
	}
	// Symlinked metadata.db -> refused.
	linkDir := filepath.Join(root, "link")
	if err := os.MkdirAll(linkDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(isoDB, filepath.Join(linkDir, "metadata.db")); err != nil {
		t.Fatal(err)
	}
	if got := archiveMetadataDB(filepath.Join(linkDir, "metadata.db")); got.OK || got.Code != "invalid_path" {
		t.Fatalf("symlink not refused: %+v", got)
	}
}

func TestArchiveMetadataRefusesUncheckpointedWALPendingSpool(t *testing.T) {
	liveDir := t.TempDir()
	liveDB := filepath.Join(liveDir, "metadata.db")
	store, err := metadata.Open(liveDB)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DB().Exec(`PRAGMA wal_autocheckpoint = 0`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DB().Exec(`INSERT INTO spool_entries (nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES ('/wal.mov','wal.bin',10,'ready',1,1)`); err != nil {
		t.Fatal(err)
	}
	// Snapshot DB + WAL before Close() checkpoints, simulating a hard crash.
	for _, includeSHM := range []bool{true, false} {
		name := "wal-without-shm"
		if includeSHM {
			name = "wal-with-shm"
		}
		t.Run(name, func(t *testing.T) {
			crashDir := t.TempDir()
			files := []string{"metadata.db", "metadata.db-wal"}
			if includeSHM {
				files = append(files, "metadata.db-shm")
			}
			for _, leaf := range files {
				data, err := os.ReadFile(filepath.Join(liveDir, leaf))
				if err != nil {
					t.Fatalf("read %s: %v", leaf, err)
				}
				if err := os.WriteFile(filepath.Join(crashDir, leaf), data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			got := archiveMetadataDB(filepath.Join(crashDir, "metadata.db"))
			if got.OK {
				t.Fatalf("uncheckpointed WAL pending spool was archived! %+v", got)
			}
			if _, err := os.Stat(filepath.Join(crashDir, "metadata.db-wal")); err != nil {
				t.Fatalf("refusal altered or removed -wal: %v", err)
			}
		})
	}
}

func TestBridgeCacheOwnerVolumeIdentityHealth(t *testing.T) {
	o := &bridgeCacheOwner{}
	if got := o.volumeIdentityHealth(); got != "" {
		t.Fatalf("initial health = %q", got)
	}
	o.status.Store(&bridgeCacheStatus{qualified: false, err: &cache.VolumeUUIDMismatchError{ExpectedUUID: "old-u", ObservedUUID: "new-u"}})
	if got := o.volumeIdentityHealth(); !strings.HasPrefix(got, "uuid_mismatch:") || !strings.Contains(got, "old-u") || !strings.Contains(got, "new-u") {
		t.Fatalf("uuid mismatch health = %q", got)
	}
	o.status.Store(&bridgeCacheStatus{qualified: false, err: cache.ErrVolumeBinding})
	if got := o.volumeIdentityHealth(); got != "binding_refused" {
		t.Fatalf("binding refused health = %q", got)
	}
	o.status.Store(&bridgeCacheStatus{qualified: false, err: context.DeadlineExceeded})
	if got := o.volumeIdentityHealth(); got != "" {
		t.Fatalf("transport error health = %q; want empty", got)
	}
	o.status.Store(&bridgeCacheStatus{qualified: true})
	if got := o.volumeIdentityHealth(); got != "" {
		t.Fatalf("qualified health = %q; want empty", got)
	}
}
