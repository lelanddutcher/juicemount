//go:build !serviceclient

package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
	"github.com/lelanddutcher/juicemount/metadata"
	"golang.org/x/sys/unix"
)

func mustOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func seedArchiveDB(t *testing.T, dir string, sqls ...string) string {
	t.Helper()
	dbPath := filepath.Join(dir, "metadata.db")
	s, err := metadata.Open(dbPath)
	mustOK(t, err)
	mustOK(t, metadata.InitSpoolSchema(s.DB()))
	for _, q := range sqls {
		_, err = s.DB().Exec(q)
		mustOK(t, err)
	}
	mustOK(t, s.Close())
	return dbPath
}

func snapshotUncheckpointedWAL(t *testing.T, dstDir string, includeSHM bool, extraSQL ...string) string {
	t.Helper()
	liveDir := t.TempDir()
	s, err := metadata.Open(filepath.Join(liveDir, "metadata.db"))
	mustOK(t, err)
	defer s.Close()
	mustOK(t, metadata.InitSpoolSchema(s.DB()))
	for _, q := range append([]string{`PRAGMA wal_autocheckpoint = 0`}, extraSQL...) {
		_, err = s.DB().Exec(q)
		mustOK(t, err)
	}
	files := []string{"metadata.db", "metadata.db-wal"}
	if includeSHM {
		files = append(files, "metadata.db-shm")
	}
	for _, leaf := range files {
		data, err := os.ReadFile(filepath.Join(liveDir, leaf))
		mustOK(t, err)
		mustOK(t, os.WriteFile(filepath.Join(dstDir, leaf), data, 0o600))
	}
	return filepath.Join(dstDir, "metadata.db")
}

func writeIntent(t *testing.T, dir, backupDir string, files ...string) {
	t.Helper()
	raw, _ := json.Marshal(metadata.ArchiveIntentRecord{Version: 1, BackupDir: filepath.Base(backupDir), Files: files})
	mustOK(t, os.WriteFile(filepath.Join(dir, metadata.ArchiveIntentLeaf), raw, 0o600))
}

func setupCrashIntent(t *testing.T, walVal string) (dir, dbPath, backupDir string) {
	t.Helper()
	dir = t.TempDir()
	dbPath = snapshotUncheckpointedWAL(t, dir, true, `INSERT INTO store_meta(key,value) VALUES ('wal_only','`+walVal+`')`)
	backupDir = filepath.Join(dir, "metadata-backup-20270102-030405")
	mustOK(t, os.Mkdir(backupDir, 0o700))
	writeIntent(t, dir, backupDir, "metadata.db", "metadata.db-wal", "metadata.db-shm")
	return dir, dbPath, backupDir
}

func assertMetaValue(t *testing.T, dbPath, key, want string) {
	t.Helper()
	s, err := metadata.Open(dbPath)
	mustOK(t, err)
	v, ok, err := s.GetMeta(key)
	_ = s.Close()
	if err != nil || !ok || v != want {
		t.Fatalf("%s %s=%q(%v,%v)", dbPath, key, v, ok, err)
	}
}

func assertActiveClear(t *testing.T, dir string) {
	t.Helper()
	for _, leaf := range []string{"metadata.db", "metadata.db-wal", "metadata.db-shm"} {
		if _, err := os.Stat(filepath.Join(dir, leaf)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("active %s remained in %s", leaf, dir)
		}
	}
}

func TestArchiveMetadataArchivesDBAndSidecarsAndClearsVolumeBinding(t *testing.T) {
	dir := t.TempDir()
	pinPath := filepath.Join(dir, "pin.db")
	mustOK(t, os.WriteFile(pinPath, []byte("keep-pins"), 0o600))
	const oldUUID, newUUID, logicalURL = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222", "redis://nas.example:30179/1"
	backend, err := cache.BackendIdentity(logicalURL)
	mustOK(t, err)
	dbPath := seedArchiveDB(t, dir,
		`INSERT INTO spool_entries (id, nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES (1,'/done.mov','done.bin',10,'done',1,1)`,
		`INSERT INTO spool_bindings (spool_id, incarnation, phase) VALUES (1,'inc','completed')`)
	s, err := metadata.Open(dbPath)
	mustOK(t, err)
	mustOK(t, cache.SaveVolumeBinding(s, cache.VolumeBinding{Version: 1, Backend: backend, UUID: oldUUID, BlockSize: 4 << 20}))
	mustOK(t, s.Close())
	mustOK(t, os.WriteFile(dbPath+"-wal", nil, 0o600))
	mustOK(t, os.WriteFile(dbPath+"-shm", nil, 0o600))
	oldNow := archiveMetadataNow
	archiveMetadataNow = func() time.Time { return time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC) }
	t.Cleanup(func() { archiveMetadataNow = oldNow })
	resp := dispatchServingRequest(servicecontrol.Request{Version: 1, Build: version.Commit, Method: "archive-metadata", Strings: []string{dbPath}})
	var got ArchiveMetadataResult
	if resp.Error != "" || json.Unmarshal([]byte(resp.Text), &got) != nil || !got.OK || got.BackupDir != filepath.Join(dir, "metadata-backup-20270102-030405") {
		t.Fatalf("dispatch=%+v parsed=%+v", resp, got)
	}
	assertActiveClear(t, dir)
	for _, leaf := range []string{"metadata.db", "metadata.db-wal", "metadata.db-shm"} {
		_, err := os.Stat(filepath.Join(got.BackupDir, leaf))
		mustOK(t, err)
	}
	if data, err := os.ReadFile(pinPath); err != nil || string(data) != "keep-pins" {
		t.Fatalf("pin.db changed: %q %v", data, err)
	}
	fresh, err := metadata.Open(dbPath)
	mustOK(t, err)
	if _, exists, err := cache.LoadVolumeBinding(fresh, logicalURL); err != nil || exists {
		t.Fatalf("stale binding survived: exists=%v err=%v", exists, err)
	}
	mustOK(t, cache.SaveVolumeBinding(fresh, cache.VolumeBinding{Version: 1, Backend: backend, UUID: newUUID, BlockSize: 4 << 20}))
	mustOK(t, fresh.Close())
	if second := archiveMetadataDB(dbPath); !second.OK || second.BackupDir != filepath.Join(dir, "metadata-backup-20270102-030405-1") {
		t.Fatalf("second archive = %+v", second)
	}
	walDir := t.TempDir()
	if r := archiveMetadataDB(snapshotUncheckpointedWAL(t, walDir, false, `INSERT INTO store_meta(key,value) VALUES ('wal_only','clean')`)); !r.OK {
		t.Fatalf("clean WAL-without-SHM archive failed: %+v", r)
	}
	assertActiveClear(t, walDir)
}

func TestArchiveMetadataRefusesPendingFailedOfflineAndRecoveryRows(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		p, f, o   int
	}{
		{"writing", `INSERT INTO spool_entries (nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES ('/a','a.bin',1,'writing',1,1)`, 1, 0, 0},
		{"ready", `INSERT INTO spool_entries (nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES ('/b','b.bin',1,'ready',1,1)`, 1, 0, 0},
		{"draining", `INSERT INTO spool_entries (nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES ('/c','c.bin',1,'draining',1,1)`, 1, 0, 0},
		{"failed", `INSERT INTO spool_entries (nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES ('/d','d.bin',1,'failed',1,1)`, 0, 1, 0},
		{"pending_symlink", `INSERT INTO pending_symlinks (link_path, target, created_at) VALUES ('/l','/t',1)`, 0, 0, 1},
		{"pending_dir", `INSERT INTO pending_dirs (dir_path, inode, created_at) VALUES ('/d',42,1)`, 0, 0, 1},
		{"set_aside", `INSERT INTO set_aside_files (file, path, size, reason, created_at) VALUES ('s.bin','/s',1,'e',1)`, 0, 0, 1},
		{"online_mutation", `INSERT INTO online_mutations (op_id,kind,path,store_id,incarnation,revision,backing_identity,mount_generation,old_eof,target_eof,write_offset,write_length) VALUES ('0123456789abcdef0123456789abcdef','write','a','s','i',1,'b','g',0,4,0,4)`, 0, 0, 1},
		{"prepared_create", `INSERT INTO prepared_creates (op_id,path,store_id,mirror_epoch,parent_path,parent_incarnation,mount_generation) VALUES ('0123456789abcdef0123456789abcdef','a','s',1,'.','p','g')`, 0, 0, 1},
		{"hidden_hold", `INSERT INTO hidden_holds (hidden,name,inode,mtime_ns,ctime_ns,size,folder,linked,taken,at_mtime_ns,at_size,epoch,created_at) VALUES ('.nfs1','a',9,1,1,1,1,1,0,1,1,1,1)`, 0, 0, 1},
		{"publishing_binding", `INSERT INTO spool_bindings (spool_id, incarnation, phase) VALUES (9,'inc','publishing')`, 0, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if got := archiveMetadataDB(seedArchiveDB(t, dir, tc.sql)); got.OK || got.Code != "spool_not_empty" || got.PendingSpool != tc.p || got.FailedSpool != tc.f || got.PendingOther != tc.o {
				t.Fatalf("got %+v", got)
			}
			if m, _ := filepath.Glob(filepath.Join(dir, "metadata-backup-*")); len(m) != 0 {
				t.Fatalf("backup dirs created: %v", m)
			}
		})
	}
	base := t.TempDir()
	spaceDir, pctDir := filepath.Join(base, "Media Cache"), filepath.Join(base, "Media%20Cache")
	mustOK(t, os.MkdirAll(spaceDir, 0o700))
	mustOK(t, os.MkdirAll(pctDir, 0o700))
	seedArchiveDB(t, spaceDir)
	pctDB := seedArchiveDB(t, pctDir, `INSERT INTO spool_entries (nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES ('/p','p.bin',1,'ready',1,1)`)
	if got := archiveMetadataDB(pctDB); got.OK || got.Code != "spool_not_empty" || got.PendingSpool != 1 {
		t.Fatalf("Media%%20Cache: %+v", got)
	}
	for _, includeSHM := range []bool{true, false} {
		dbPath := snapshotUncheckpointedWAL(t, t.TempDir(), includeSHM, `INSERT INTO spool_entries (nfs_path, spool_file, size, drain_state, created_at, updated_at) VALUES ('/w','w.bin',1,'ready',1,1)`)
		if got := archiveMetadataDB(dbPath); got.OK {
			t.Fatalf("WAL shm=%v: %+v", includeSHM, got)
		}
		_, err := os.Stat(dbPath + "-wal")
		mustOK(t, err)
	}
}

func TestArchiveMetadataCrashAndRollbackRecovery(t *testing.T) {
	all := []string{"metadata.db", "metadata.db-wal", "metadata.db-shm"}
	for _, leaf := range all {
		t.Run("rollback_on_"+leaf, func(t *testing.T) {
			dbPath := snapshotUncheckpointedWAL(t, t.TempDir(), true, `INSERT INTO store_meta(key,value) VALUES ('wal_only','kept')`)
			orig, failed := archiveRenameat, false
			t.Cleanup(func() { archiveRenameat = orig })
			archiveRenameat = func(oldfd int, oldpath string, newfd int, newpath string) error {
				if !failed && oldpath == leaf {
					failed = true
					return unix.EIO
				}
				return orig(oldfd, oldpath, newfd, newpath)
			}
			if got := archiveMetadataDB(dbPath); got.OK || got.Code != "error" {
				t.Fatalf("%s: %+v", leaf, got)
			}
			assertMetaValue(t, dbPath, "wal_only", "kept")
		})
	}
	t.Run("rollback_stops_on_wal_failure", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := snapshotUncheckpointedWAL(t, dir, true, `INSERT INTO store_meta(key,value) VALUES ('wal_only','safe')`)
		orig, walCalls := archiveRenameat, 0
		t.Cleanup(func() { archiveRenameat = orig })
		archiveRenameat = func(oldfd int, oldpath string, newfd int, newpath string) error {
			if oldpath == "metadata.db-shm" || (oldpath == "metadata.db-wal" && func() bool { walCalls++; return walCalls == 2 }()) {
				return unix.EIO
			}
			return orig(oldfd, oldpath, newfd, newpath)
		}
		if got := archiveMetadataDB(dbPath); got.OK || got.Code != "error" {
			t.Fatalf("failed rollback: %+v", got)
		}
		if _, err := os.Stat(dbPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("metadata.db restored despite failed WAL rollback")
		}
		archiveRenameat = orig
		fresh, err := metadata.Open(dbPath)
		mustOK(t, err)
		mustOK(t, fresh.Close())
		backups, _ := filepath.Glob(filepath.Join(dir, "metadata-backup-*"))
		if len(backups) != 1 {
			t.Fatalf("backups = %v", backups)
		}
		assertMetaValue(t, filepath.Join(backups[0], "metadata.db"), "wal_only", "safe")
	})
	for _, n := range []int{1, 2, 3} {
		t.Run("crash_after_"+string(rune('0'+n)), func(t *testing.T) {
			dir, dbPath, backupDir := setupCrashIntent(t, "archived")
			for i := 0; i < n; i++ {
				mustOK(t, os.Rename(filepath.Join(dir, all[i]), filepath.Join(backupDir, all[i])))
			}
			fresh, err := metadata.Open(dbPath)
			mustOK(t, err)
			mustOK(t, fresh.Close())
			assertMetaValue(t, filepath.Join(backupDir, "metadata.db"), "wal_only", "archived")
		})
	}
	for _, mode := range []string{"missing_wal", "duplicate_wal", "unexpected_active_wal", "missing_backup_unexpected_wal"} {
		t.Run(mode, func(t *testing.T) {
			dir, dbPath, backupDir := setupCrashIntent(t, "x")
			if mode == "missing_backup_unexpected_wal" {
				writeIntent(t, dir, backupDir, "metadata.db")
				mustOK(t, os.Remove(backupDir))
			} else {
				mustOK(t, os.Rename(dbPath, filepath.Join(backupDir, "metadata.db")))
				if mode == "missing_wal" {
					mustOK(t, os.Remove(dbPath+"-wal"))
				} else if mode == "duplicate_wal" {
					mustOK(t, os.WriteFile(filepath.Join(backupDir, "metadata.db-wal"), []byte("backup-wal"), 0o600))
				} else {
					writeIntent(t, dir, backupDir, "metadata.db")
				}
			}
			if _, err := metadata.Open(dbPath); err == nil {
				t.Fatalf("%s passed metadata.Open", mode)
			}
			_, err := os.Stat(filepath.Join(dir, metadata.ArchiveIntentLeaf))
			mustOK(t, err)
			if mode == "duplicate_wal" {
				if b, err := os.ReadFile(filepath.Join(backupDir, "metadata.db-wal")); err != nil || string(b) != "backup-wal" {
					t.Fatalf("duplicate WAL overwritten: %q %v", b, err)
				}
			}
		})
	}
}

func TestArchiveMetadataRefusesActiveStoreDesiredStateAndUnsafePaths(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "metadata.db")
	openStore, err := metadata.Open(dbPath)
	mustOK(t, err)
	if got := archiveMetadataDB(dbPath); got.OK || got.Code != "active" {
		_ = openStore.Close()
		t.Fatalf("open store flock: %+v", got)
	}
	mustOK(t, openStore.Close())
	root := controlIsolationFixture(t)
	isoDB := filepath.Join(root, "data", "metadata.db")
	mustOK(t, os.MkdirAll(filepath.Dir(isoDB), 0o700))
	seedArchiveDB(t, filepath.Dir(isoDB))
	_, err = beginServingDesired(ServerConfig{DBPath: isoDB})
	mustOK(t, err)
	if got := archiveMetadataDB(isoDB); got.OK || got.Code != "active" {
		t.Fatalf("pending desired state: %+v", got)
	}
	_, _ = stopServingDesired()
	linkDir := filepath.Join(root, "link")
	mustOK(t, os.MkdirAll(linkDir, 0o700))
	mustOK(t, os.Symlink(isoDB, filepath.Join(linkDir, "metadata.db")))
	for _, bad := range []string{dbPath, "", "metadata.db", filepath.Join(root, "data", "pin.db"), filepath.Join(linkDir, "metadata.db")} {
		if got := archiveMetadataDB(bad); got.OK || got.Code != "invalid_path" {
			t.Fatalf("bad path %q: %+v", bad, got)
		}
	}
	o := &bridgeCacheOwner{}
	o.status.Store(&bridgeCacheStatus{err: &cache.VolumeUUIDMismatchError{ExpectedUUID: "old-u", ObservedUUID: "new-u"}})
	if o.volumeIdentityHealth() != "uuid_mismatch: saved=old-u server=new-u" {
		t.Fatal("uuid health")
	}
	o.status.Store(&bridgeCacheStatus{err: cache.ErrVolumeBinding})
	if o.volumeIdentityHealth() != "binding_refused" {
		t.Fatal("binding health")
	}
	o.status.Store(&bridgeCacheStatus{err: context.DeadlineExceeded})
	if o.volumeIdentityHealth() != "" {
		t.Fatal("transport health")
	}
}
