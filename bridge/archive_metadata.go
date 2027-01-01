package main

import "C"

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lelanddutcher/juicemount/internal/appisolation"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"golang.org/x/sys/unix"
)

// ArchiveMetadataResult is the JSON reply from NFSServerArchiveMetadata
// ("archive-metadata"). It is produced by the serving process; desktop clients
// forward over the service control socket and never touch metadata.db directly.
type ArchiveMetadataResult struct {
	OK            bool     `json:"ok"`
	ArchivedFiles []string `json:"archived_files,omitempty"`
	BackupDir     string   `json:"backup_dir,omitempty"`
	Code          string   `json:"code,omitempty"`
	Error         string   `json:"error,omitempty"`
	PendingSpool  int      `json:"pending_spool,omitempty"`
	FailedSpool   int      `json:"failed_spool,omitempty"`
	PendingOther  int      `json:"pending_other,omitempty"`
}

var archiveMetadataNow = time.Now

// NFSServerArchiveMetadata safely archives metadata.db (and -wal/-shm if
// present) to a timestamped backup folder so the next Start resyncs cleanly
// against a re-created/reformatted NAS (Bug 8). It refuses while the volume or
// its backend is active, while serving desired state is not stopped, if another
// process holds the store lock, or if any spool/offline write rows are pending,
// in-progress, or failed. Never deletes data.
//
//export NFSServerArchiveMetadata
func NFSServerArchiveMetadata(dbPath *C.char) *C.char {
	if serviceClientBuild {
		return forwardServiceText("archive-metadata", []string{C.GoString(dbPath)}, nil)
	}
	return jsonStr(archiveMetadataDB(C.GoString(dbPath)))
}

func archiveMetadataDB(rawPath string) ArchiveMetadataResult {
	globalLifecycleMu.Lock()
	defer globalLifecycleMu.Unlock()

	// 1. Refuse while any live engine, store, FUSE daemon, direct helper, or
	// retained volume owner is still active: an old FUSE/owner could still be
	// bound to the previous volume UUID, and live writers could race new spool
	// rows after inspection.
	globalMu.Lock()
	active := globalStopPending ||
		globalServer != nil || globalStore != nil || globalRC != nil ||
		globalSpool != nil || globalDrainer != nil || globalCacheOwner != nil ||
		globalFUSE != nil || globalDirectEngine != nil || globalOwner != nil ||
		globalNFSController != nil || globalMountFlights != nil
	globalMu.Unlock()
	if active || globalNFSWriteProbeProcesses.activeCount() != 0 {
		return ArchiveMetadataResult{
			Code:  "active",
			Error: "cannot archive local metadata while the volume or its backend is still active; choose Stop everything first",
		}
	}

	// 2. In serving-process mode, confirm durable desired state is absent or
	// stopped so we never pull metadata.db out from under pending crash recovery.
	if servingProcessMode.Load() {
		servingDesiredMu.Lock()
		desired, err := readServingDesired()
		servingDesiredMu.Unlock()
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return ArchiveMetadataResult{
				Code:  "active",
				Error: "cannot verify that the serving service is stopped: " + err.Error(),
			}
		}
		if err == nil && desired.Desired != "stopped" {
			return ArchiveMetadataResult{
				Code:  "active",
				Error: fmt.Sprintf("cannot archive local metadata while serving state is %q; choose Stop everything first", desired.Desired),
			}
		}
	}

	// 3. Validate target path strictly: only an explicit, clean, absolute
	// metadata.db path (never pin.db, derivatives.db, relative paths, or URI
	// strings). Enforce isolation boundaries when active.
	if rawPath == "" || !filepath.IsAbs(rawPath) || filepath.Clean(rawPath) != rawPath ||
		strings.HasPrefix(rawPath, "file:") || strings.ContainsAny(rawPath, "?#") ||
		filepath.Base(rawPath) != "metadata.db" {
		return ArchiveMetadataResult{
			Code:  "invalid_path",
			Error: "metadata archive path must be a clean absolute path ending in metadata.db",
		}
	}
	scope, isolated, err := appisolation.Current()
	if err != nil {
		return ArchiveMetadataResult{Code: "error", Error: err.Error()}
	}
	if isolated {
		for _, p := range []string{rawPath, rawPath + "-wal", rawPath + "-shm"} {
			if err := scope.RequireChild(p); err != nil {
				return ArchiveMetadataResult{Code: "invalid_path", Error: err.Error()}
			}
			if err := scope.RequirePrivateChild(p, false); err != nil {
				return ArchiveMetadataResult{Code: "invalid_path", Error: err.Error()}
			}
		}
	}

	// Never follow symlinks on metadata.db or its SQLite sidecars.
	for _, p := range []string{rawPath, rawPath + "-wal", rawPath + "-shm"} {
		if info, lerr := os.Lstat(p); lerr == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return ArchiveMetadataResult{Code: "invalid_path", Error: "refusing to archive symlinked metadata file"}
			}
		} else if !errors.Is(lerr, os.ErrNotExist) {
			return ArchiveMetadataResult{Code: "error", Error: "inspect metadata path: " + lerr.Error()}
		}
	}

	canonicalDir, err := filepath.EvalSymlinks(filepath.Dir(rawPath))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ArchiveMetadataResult{OK: true}
		}
		return ArchiveMetadataResult{Code: "error", Error: "resolve metadata directory: " + err.Error()}
	}
	canonicalDir = filepath.Clean(canonicalDir)
	canonicalDB := filepath.Join(canonicalDir, "metadata.db")

	dirFD, err := unix.Open(canonicalDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return ArchiveMetadataResult{Code: "error", Error: "open metadata directory: " + err.Error()}
	}
	defer unix.Close(dirFD)

	// 4. Acquire the same exclusive flock as metadata.Open so no concurrent
	// process (CLI or stray service) can own metadata.db while we inspect and
	// archive it.
	lockFD, err := unix.Openat(dirFD, "metadata.db.juicemount-store.lock", unix.O_CREAT|unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return ArchiveMetadataResult{Code: "error", Error: "open metadata store lock: " + err.Error()}
	}
	if err := unix.Flock(lockFD, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = unix.Close(lockFD)
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return ArchiveMetadataResult{Code: "active", Error: "metadata store is currently open by another process"}
		}
		return ArchiveMetadataResult{Code: "error", Error: "lock metadata store: " + err.Error()}
	}
	defer func() {
		_ = unix.Flock(lockFD, unix.LOCK_UN)
		_ = unix.Close(lockFD)
	}()

	// 5. Verify presence and file-type/ownership safety of metadata.db and
	// SQLite sidecars via descriptor-relative fstatat.
	euid := os.Geteuid()
	present := map[string]bool{}
	for _, leaf := range []string{"metadata.db", "metadata.db-wal", "metadata.db-shm"} {
		var st unix.Stat_t
		err := unix.Fstatat(dirFD, leaf, &st, unix.AT_SYMLINK_NOFOLLOW)
		if errors.Is(err, unix.ENOENT) {
			continue
		}
		if err != nil {
			return ArchiveMetadataResult{Code: "error", Error: fmt.Sprintf("stat %s: %v", leaf, err)}
		}
		if st.Mode&unix.S_IFMT != unix.S_IFREG {
			return ArchiveMetadataResult{Code: "invalid_path", Error: fmt.Sprintf("%s is not a regular file", leaf)}
		}
		if int(st.Uid) != euid {
			return ArchiveMetadataResult{Code: "invalid_path", Error: fmt.Sprintf("%s is not owned by the current user", leaf)}
		}
		if st.Nlink != 1 {
			return ArchiveMetadataResult{Code: "invalid_path", Error: fmt.Sprintf("%s has %d hard links", leaf, st.Nlink)}
		}
		present[leaf] = true
	}

	if !present["metadata.db"] {
		if present["metadata.db-wal"] || present["metadata.db-shm"] {
			return ArchiveMetadataResult{
				Code:  "error",
				Error: "metadata.db is missing while WAL/SHM sidecars exist; refusing to archive incomplete database state",
			}
		}
		return ArchiveMetadataResult{OK: true}
	}

	// 6. Inspect SQLite read-only without checkpointing or mutating the DB.
	// Refuse if ANY spool row is pending, in-progress, or failed, or if any
	// offline mutation/set-aside/custody row still awaits upload or rescue.
	pending, failed, other, err := inspectUnfinishedSpoolReadOnly(canonicalDB)
	if err != nil {
		return ArchiveMetadataResult{
			Code:  "error",
			Error: "cannot verify local write spool is empty: " + err.Error(),
		}
	}
	if pending > 0 || failed > 0 || other > 0 {
		return ArchiveMetadataResult{
			Code:         "spool_not_empty",
			PendingSpool: pending,
			FailedSpool:  failed,
			PendingOther: other,
			Error:        formatSpoolRefusal(pending, failed, other),
		}
	}

	// 7. Create a unique timestamped 0700 backup directory alongside metadata.db
	// and atomically move -shm, -wal, then metadata.db into it. Never delete.
	backupName, backupFD, err := createTimestampedBackupDir(dirFD, archiveMetadataNow().UTC())
	if err != nil {
		return ArchiveMetadataResult{Code: "error", Error: "create metadata backup directory: " + err.Error()}
	}
	defer unix.Close(backupFD)

	moveOrder := []string{"metadata.db-shm", "metadata.db-wal", "metadata.db"}
	var moved []string
	for _, leaf := range moveOrder {
		if !present[leaf] {
			continue
		}
		if err := unix.Renameat(dirFD, leaf, backupFD, leaf); err != nil {
			// Roll back any already-moved files so we never leave a split DB+WAL.
			for i := len(moved) - 1; i >= 0; i-- {
				_ = unix.Renameat(backupFD, moved[i], dirFD, moved[i])
			}
			_ = unix.Unlinkat(dirFD, backupName, unix.AT_REMOVEDIR)
			return ArchiveMetadataResult{Code: "error", Error: fmt.Sprintf("archive %s: %v", leaf, err)}
		}
		moved = append(moved, leaf)
	}
	_ = unix.Fsync(backupFD)
	_ = unix.Fsync(dirFD)

	backupDir := filepath.Join(canonicalDir, backupName)
	jmlog.Info("archived local metadata database for clean resync",
		"backup_dir", backupDir, "files", strings.Join(moved, ","))
	return ArchiveMetadataResult{
		OK:            true,
		ArchivedFiles: moved,
		BackupDir:     backupDir,
	}
}

// inspectUnfinishedSpoolReadOnly opens canonicalDB read-only (never running a
// WAL checkpoint or mutating files) and counts all unfinished spool and local
// offline-mutation records. Any open or query error fails closed.
func inspectUnfinishedSpoolReadOnly(canonicalDB string) (pending, failed, other int, err error) {
	// mode=ro keeps SQLite from writing or checkpointing on close. Note that
	// if a -wal exists without -shm on a writable directory, SQLite can still
	// open read-only after mapping -shm; if mode=ro cannot recover a stray
	// unindexed -wal, we fail closed rather than mutating the database.
	dsn := "file:" + canonicalDB + "?mode=ro&_pragma=busy_timeout(5000)&_pragma=query_only(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return 0, 0, 0, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	tables := map[string]bool{}
	rows, err := db.Query(`SELECT name FROM sqlite_master WHERE type='table'`)
	if err != nil {
		return 0, 0, 0, err
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			_ = rows.Close()
			return 0, 0, 0, err
		}
		tables[name] = true
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, 0, 0, err
	}
	_ = rows.Close()

	if tables["spool_entries"] {
		var unknownState int
		if err := db.QueryRow(`SELECT COUNT(*) FROM spool_entries WHERE drain_state IN ('writing','ready','draining')`).Scan(&pending); err != nil {
			return 0, 0, 0, err
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM spool_entries WHERE drain_state = 'failed'`).Scan(&failed); err != nil {
			return 0, 0, 0, err
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM spool_entries WHERE drain_state NOT IN ('writing','ready','draining','failed','done')`).Scan(&unknownState); err != nil {
			return 0, 0, 0, err
		}
		pending += unknownState
	}

	otherQueries := []struct {
		table string
		query string
	}{
		{"pending_symlinks", `SELECT COUNT(*) FROM pending_symlinks`},
		{"pending_dirs", `SELECT COUNT(*) FROM pending_dirs`},
		{"set_aside_files", `SELECT COUNT(*) FROM set_aside_files`},
		{"waiting_moves", `SELECT COUNT(*) FROM waiting_moves`},
		{"waiting_attrs", `SELECT COUNT(*) FROM waiting_attrs`},
		{"spool_completion_holds", `SELECT COUNT(*) FROM spool_completion_holds`},
		{"spool_takeouts", `SELECT COUNT(*) FROM spool_takeouts`},
		{"spool_custody", `SELECT COUNT(*) FROM spool_custody WHERE phase NOT IN ('published','canceled')`},
		{"spool_replacement_publications", `SELECT COUNT(*) FROM spool_replacement_publications WHERE phase NOT IN ('cleaned','superseded')`},
	}
	for _, q := range otherQueries {
		if !tables[q.table] {
			continue
		}
		var n int
		if err := db.QueryRow(q.query).Scan(&n); err != nil {
			return 0, 0, 0, err
		}
		other += n
	}
	return pending, failed, other, nil
}

func formatSpoolRefusal(pending, failed, other int) string {
	var parts []string
	if pending > 0 {
		parts = append(parts, fmt.Sprintf("%d pending/in-progress upload(s)", pending))
	}
	if failed > 0 {
		parts = append(parts, fmt.Sprintf("%d failed upload(s)", failed))
	}
	if other > 0 {
		parts = append(parts, fmt.Sprintf("%d unsent local change(s)", other))
	}
	return "refused to archive local metadata: " + strings.Join(parts, ", ") + " still exist; finish uploading or rescue local saves first"
}

func createTimestampedBackupDir(dirFD int, now time.Time) (string, int, error) {
	base := "metadata-backup-" + now.Format("20060102-150405")
	for attempt := 0; attempt < 100; attempt++ {
		name := base
		if attempt > 0 {
			name = fmt.Sprintf("%s-%d", base, attempt)
		}
		if err := unix.Mkdirat(dirFD, name, 0o700); err != nil {
			if errors.Is(err, unix.EEXIST) {
				continue
			}
			return "", -1, err
		}
		fd, err := unix.Openat(dirFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			_ = unix.Unlinkat(dirFD, name, unix.AT_REMOVEDIR)
			return "", -1, err
		}
		return name, fd, nil
	}
	return "", -1, errors.New("could not allocate unique backup directory name")
}
