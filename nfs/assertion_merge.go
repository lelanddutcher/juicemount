package nfs

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/farm"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// MERGING ASSERTION SIDECAR CONFLICTS ON UPLOAD (SAVE-77).
//
// POST /assertions answers accepted:true as soon as the sidecar edit is saved
// locally in the spool. If a teammate wrote a newer version of <media>.logger.json
// that this Mac had not heard of yet, uploading that save would normally move it
// beside the teammate's file as a "(conflict ...)" copy, stranding the rating.
//
// When the spooled row contains ONLY edits from POST /assertions (recorded in
// spool_assertion_merges), the drainer reads the teammate's current sidecar from
// the server, replays every queued assertion onto it via farm.EditAssertionSidecar
// (preserving all unknown keys, teammate notes, numbers, and teammate assertions),
// and re-saves against the teammate's exact server identity.
//
// Retries are strictly bounded by maxAssertionMergeRetries so a hostile or busy
// writer loop can never spin forever; when retries are exhausted or the server
// file cannot be parsed as a JSON sidecar, this returns false and normal
// saveBeside preserves both files with zero data loss.

const (
	// maxAssertionMergeRetries bounds conflict-merge cycles for one sidecar row.
	maxAssertionMergeRetries = 5
	// maxAssertionSidecarBytes matches bridge's sidecar edit limit (16 MiB).
	maxAssertionSidecarBytes = 16 << 20
)

// beforeAssertionMergeHook runs in tests right before reading the server sidecar
// during a conflict merge (allows simulating concurrent teammate churn).
var beforeAssertionMergeHook func(nfsPath string, attempt int)

// mergeAssertionConflict attempts to merge a pure-assertion spooled row into the
// teammate's current sidecar at dest. Returning true means this function disposed
// of row (and stage); returning false falls back to normal saveBeside.
func (d *Drainer) mergeAssertionConflict(rt drainRoute, row *metadata.SpoolRow, stage *drainStage, dest, why string) bool {
	if d.spool == nil || d.spool.Meta() == nil {
		return false
	}
	merge, err := d.spool.Meta().AssertionMerge(row.ID)
	if err != nil {
		jmlog.Warn("drain: cannot read pending assertion merge ops; falling back to conflict copy",
			"path", row.NFSPath, "error", err.Error())
		return false
	}
	if merge == nil || len(merge.Ops) == 0 {
		return false
	}
	if len(merge.ExpectedSHA256) > 0 && !bytes.Equal(row.SHA256, merge.ExpectedSHA256) {
		jmlog.Warn("drain: spooled sidecar bytes differ from recorded assertion merge hash; falling back to conflict copy",
			"path", row.NFSPath)
		return false
	}
	if merge.Attempts >= maxAssertionMergeRetries {
		jmlog.Warn("drain: assertion sidecar kept changing on server; falling back to conflict copy after max retries",
			"path", row.NFSPath, "attempts", merge.Attempts, "reason", why)
		return false
	}

	requeue := func(reason string, bump bool) bool {
		stage.discard()
		if bump {
			if _, berr := d.spool.Meta().BumpAssertionMergeAttempts(row.ID); berr != nil {
				log.Printf("drainer: row %d bump assertion merge attempts: %v", row.ID, berr)
			}
		}
		if rerr := d.spool.Meta().ResetToReady(row.ID); rerr != nil {
			log.Printf("drainer: row %d requeue after assertion merge (%s): %v", row.ID, reason, rerr)
		}
		d.scheduleDelayedWake(d.backoffDuration(merge.Attempts + 1))
		return true
	}

	if beforeAssertionMergeHook != nil {
		beforeAssertionMergeHook(row.NFSPath, merge.Attempts)
	}

	raw, serverSt, vanished, transient, fallback, readErr := d.readServerSidecarForMerge(rt, dest)
	switch {
	case vanished:
		return requeue("server sidecar vanished before merge", true)
	case transient:
		stage.discard()
		d.failTransient(row, fmt.Errorf("read teammate sidecar for assertion merge: %w", readErr))
		return true
	case fallback:
		if readErr != nil {
			jmlog.Warn("drain: teammate sidecar cannot be merged; falling back to conflict copy",
				"path", row.NFSPath, "error", readErr.Error())
		}
		return false
	case raw == nil:
		// File changed on the server while we were reading it; retry within budget.
		return requeue("server sidecar changed during read", true)
	}

	cur := raw
	changed := false
	for _, op := range merge.Ops {
		incoming := farm.SidecarAssertion{
			Namespace:  op.Namespace,
			Key:        op.Key,
			Value:      json.RawMessage(op.ValueJSON),
			AssertedBy: op.AssertedBy,
			AssertedAt: op.AssertedAt,
		}
		next, _, err := farm.EditAssertionSidecar(cur, op.AssetKey, op.MediaFilename, incoming)
		if errors.Is(err, farm.ErrSidecarCutOff) {
			if merge.Attempts+1 >= maxAssertionMergeRetries {
				jmlog.Warn("drain: teammate sidecar remained cut off; falling back to conflict copy",
					"path", row.NFSPath, "attempts", merge.Attempts+1)
				return false
			}
			return requeue("teammate sidecar cut off", true)
		}
		if err != nil {
			jmlog.Warn("drain: teammate sidecar is not a mergeable JSON document; falling back to conflict copy",
				"path", row.NFSPath, "error", err.Error())
			return false
		}
		if next != nil {
			cur = next
			changed = true
		}
	}

	op, ok := d.beginInstallLease(row)
	if !ok {
		stage.discard()
		return true
	}
	finish := func() {
		if op != nil {
			op.finish(nil)
		}
	}
	claimed, err := d.drainStillClaimed(row)
	if err != nil {
		finish()
		stage.discard()
		d.failTransient(row, fmt.Errorf("recheck drain claim before assertion merge: %w", err))
		return true
	}
	if !claimed {
		finish()
		stage.discard()
		return true
	}

	fallbackAssetKey := ""
	for _, op := range merge.Ops {
		if op.AssetKey != "" {
			fallbackAssetKey = op.AssetKey
			break
		}
	}

	if !changed {
		// Every queued assertion already lost LWW to (or matched) the teammate's sidecar.
		// Refresh the mirror row and Tier-B assertions index BEFORE deleting the spool
		// row so readers observing the drained spool never see stale state.
		stage.discard()
		if d.ns != nil {
			if serr := d.ns.showServersFileIgnoring(d, rt, row.NFSPath, dest, row.ID); serr != nil {
				log.Printf("drainer: show teammate sidecar after superseded assertion %q: %v", row.NFSPath, serr)
			}
		}
		d.notifyAssertionMerged(row.NFSPath, fallbackAssetKey, cur)
		deleted, err := d.spool.finishSupersededAssertion(row)
		if err != nil {
			finish()
			d.failTransient(row, fmt.Errorf("finish superseded assertion: %w", err))
			return true
		}
		finish()
		if deleted {
			if d.ns != nil {
				if rc := d.ns.redisClient.Load(); rc != nil {
					rc.RereadFolder(path.Dir(row.NFSPath))
				}
			}
			jmlog.Info("drain: teammate sidecar already supersedes queued assertion(s); adopted without conflict copy",
				"path", row.NFSPath, "ops", len(merge.Ops))
		}
		return true
	}

	// Write the merged sidecar image to a fresh spool file and replace the draining row
	// with a ready row expecting the teammate's exact server identity.
	stage.discard()
	mtime := time.Now()
	if mtime.UnixNano() == serverSt.Mtim.Nano() {
		mtime = mtime.Add(time.Millisecond)
	}
	newBase := metadata.SpoolBase{
		Kind:    metadata.SpoolBaseReplace,
		Ino:     uint64(serverSt.Ino), //nolint:unconvert // int types differ on Darwin
		MtimeNs: serverSt.Mtim.Nano(),
		CtimeNs: serverSt.Ctim.Nano(),
		Len:     serverSt.Size,
	}
	epoch := d.ProjectLeases().EpochFor(row.NFSPath)
	newID, replaced, err := d.spool.replaceForAssertionMerge(row, cur, mtime, newBase, epoch)
	if err != nil {
		finish()
		d.failTransient(row, fmt.Errorf("stage merged assertion sidecar: %w", err))
		return true
	}
	if !replaced {
		finish()
		return true
	}
	if d.ns != nil {
		if serr := d.ns.settleName(row.NFSPath); serr != nil {
			log.Printf("drainer: settle mirror after assertion merge %q: %v", row.NFSPath, serr)
		}
	}
	finish()

	jmlog.Info("drain: merged assertion(s) into teammate sidecar; re-uploading cleanly",
		"path", row.NFSPath, "ops", len(merge.Ops), "attempt", merge.Attempts+1, "reason", why)
	d.notifyAssertionMerged(row.NFSPath, fallbackAssetKey, cur)
	defer d.spool.SignalReady()
	if !pin.IsOffline() {
		if next := d.claimRow(newID); next != nil {
			d.besideNext.Store(row.ID, next)
		}
	}
	return true
}

func (d *Drainer) notifyAssertionMerged(nfsPath, assetKey string, body []byte) {
	if fn := d.onAssertionMerged.Load(); fn != nil && *fn != nil {
		(*fn)(nfsPath, assetKey, body)
	}
}

// SetOnAssertionMerged registers a callback invoked after a queued assertion
// sidecar merges with (or adopts) a teammate's server version.
func (d *Drainer) SetOnAssertionMerged(fn func(nfsPath, assetKey string, body []byte)) {
	if d == nil {
		return
	}
	if fn == nil {
		d.onAssertionMerged.Store(nil)
		return
	}
	d.onAssertionMerged.Store(&fn)
}

// readServerSidecarForMerge reads dest and verifies its Stat_t before and after
// the read match so the returned bytes correspond to one consistent server version.
func (d *Drainer) readServerSidecarForMerge(rt drainRoute, dest string) (raw []byte, st unix.Stat_t, vanished, transient, fallback bool, err error) {
	beforeSt, err := d.lookNow(rt, dest)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil, unix.Stat_t{}, true, false, false, nil
	case err != nil:
		return nil, unix.Stat_t{}, false, true, false, err
	case beforeSt.Mode&unix.S_IFMT != unix.S_IFREG:
		return nil, unix.Stat_t{}, false, false, true, fmt.Errorf("destination is not a regular file")
	case beforeSt.Size > maxAssertionSidecarBytes:
		return nil, unix.Stat_t{}, false, false, true, fmt.Errorf("sidecar exceeds %d bytes (%d)", maxAssertionSidecarBytes, beforeSt.Size)
	}

	f, err := d.nsOpenRead(rt, dest)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil, unix.Stat_t{}, true, false, false, nil
	case err != nil:
		return nil, unix.Stat_t{}, false, true, false, err
	}
	data, rerr := io.ReadAll(io.NewSectionReader(f, 0, maxAssertionSidecarBytes+1))
	_ = f.Close()
	if rerr != nil {
		return nil, unix.Stat_t{}, false, true, false, rerr
	}
	if int64(len(data)) > maxAssertionSidecarBytes {
		return nil, unix.Stat_t{}, false, false, true, fmt.Errorf("sidecar exceeds %d bytes", maxAssertionSidecarBytes)
	}

	afterSt, err := d.lookNow(rt, dest)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil, unix.Stat_t{}, true, false, false, nil
	case err != nil:
		return nil, unix.Stat_t{}, false, true, false, err
	}
	if !sameFile(&beforeSt, &afterSt) || int64(len(data)) != afterSt.Size {
		return nil, unix.Stat_t{}, false, false, false, nil // changed mid-read; caller retries within budget
	}
	return data, afterSt, false, false, false, nil
}

// replaceForAssertionMerge writes body to a new local spool file, atomically swaps
// the draining SQLite row to a ready row with newBase, and updates SpoolIndex with
// a fresh finalized entry so local reads immediately observe the merged sidecar.
func (s *SpoolStore) replaceForAssertionMerge(row *metadata.SpoolRow, body []byte, mtime time.Time,
	newBase metadata.SpoolBase, epoch uint64) (newID int64, replaced bool, err error) {
	basename := fmt.Sprintf("%s%d-m%d", spoolFilePrefix(row.NFSPath), time.Now().UnixNano(), row.ID)
	newFile := filepath.Join(s.root, SpoolFilesSubdir, basename)
	f, err := os.OpenFile(newFile, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 0, false, fmt.Errorf("create merged spool file: %w", err)
	}
	if _, err := f.Write(body); err != nil {
		_ = f.Close()
		_ = os.Remove(newFile)
		return 0, false, fmt.Errorf("write merged spool file: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(newFile)
		return 0, false, fmt.Errorf("sync merged spool file: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(newFile)
		return 0, false, fmt.Errorf("close merged spool file: %w", err)
	}
	_ = os.Chtimes(newFile, mtime, mtime)

	sumArr := sha256.Sum256(body)
	sum := sumArr[:]
	size := int64(len(body))

	shard := s.pathShard(row.NFSPath)
	shard.Lock()
	defer shard.Unlock()

	newID, replaced, err = s.meta.ReplaceForAssertionMerge(row.ID, row.NFSPath, row.SpoolFile, newFile, size, sum, newBase, epoch)
	if err != nil || !replaced {
		_ = os.Remove(newFile)
		return 0, false, err
	}

	fresh := &SpoolEntry{
		id:            newID,
		nfsPath:       row.NFSPath,
		spoolFile:     newFile,
		writtenEnd:    size,
		contiguousEnd: size,
		sha256:        sum,
		hashValid:     true,
		closed:        true,
		store:         s,
		rec:           recordState{size: -1},
		base:          newBase,
		epoch:         epoch,
	}
	fresh.shownEnd.Store(size)
	fresh.cohortID.Store(newID)
	fresh.lastWrite.Store(mtime)
	d := mtime
	fresh.date.Store(&d)

	if old, ok := s.index.Lookup(row.NFSPath); ok && old.ID() == row.ID {
		if ino := old.Inode(); ino != 0 {
			fresh.inode.Store(ino)
		}
		old.retired.Store(true)
	} else if owner := s.meta.Owner(); owner != nil {
		if e := owner.LookupByPath(row.NFSPath); e != nil && !e.IsDir && e.Inode != 0 {
			fresh.inode.Store(e.Inode)
		}
	}
	s.index.Insert(row.NFSPath, fresh)

	s.releaseLocal(row.SpoolFile, row.Size)
	s.used.Add(size)
	if row.SpoolFile != "" && row.SpoolFile != newFile {
		_ = os.Remove(row.SpoolFile)
	}
	return newID, true, nil
}

// finishSupersededAssertion removes a draining assertion spool row and its local
// file when the server's sidecar already supersedes every queued assertion.
func (s *SpoolStore) finishSupersededAssertion(row *metadata.SpoolRow) (bool, error) {
	shard := s.pathShard(row.NFSPath)
	shard.Lock()
	defer shard.Unlock()

	deleted, err := s.meta.DeleteSupersededAssertion(row.ID, row.NFSPath, row.SpoolFile)
	if err != nil || !deleted {
		return false, err
	}
	if old, ok := s.index.Lookup(row.NFSPath); ok && old.ID() == row.ID {
		old.retired.Store(true)
		s.index.DeleteIfMatches(row.NFSPath, old)
	}
	s.releaseLocal(row.SpoolFile, row.Size)
	if row.SpoolFile != "" {
		_ = os.Remove(row.SpoolFile)
	}
	return true, nil
}
