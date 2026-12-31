package metadata

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// The dates of this client's own saves, to the nanosecond (nfs/save_date.go).

// nsecSQL is the value of entries.mtime_nsec: NULL unless the server has t to
// the nanosecond.
func nsecSQL(t time.Time, exact bool) any {
	if !exact {
		return nil
	}
	return t.Nanosecond()
}

// noteOwnDate records that this client's own change of old's name left file
// inode with this size and date. The feed then does not take the echo for
// another client's late commit (own_marks.go), and a teammate's change never
// shows the date that the row had before (mtime_span.go).
func (s *Store) noteOwnDate(old *Entry, inode uint64, size int64, date time.Time) {
	s.own.noteDone(inode, size, date)
	if old.Inode == inode {
		s.attrObs.noteAsIs(inode, old.NFSMtime().UnixNano())
	}
}

// noteOwnMtimeDone is noteOwnDate for a metadata-only mtime change (SetOwnMtime):
// bytes did not change, so seed the mark with the pre-syscall slice signature
// (falling back to attrObs if no pre-syscall mark was passed) and record the
// verified post-Chtimes ctime when known.
func (s *Store) noteOwnMtimeDone(old *Entry, inode uint64, size int64, date, ctime time.Time, pre OwnMtimeMark) {
	sig := pre.sig
	if !pre.set {
		obs, _ := s.attrObs.get(inode)
		sig = obs.sig
	}
	s.own.noteMtimeDone(inode, size, date, ctime, sig)
	if old.Inode == inode {
		s.attrObs.noteAsIs(inode, old.NFSMtime().UnixNano())
	}
}

// SetOwnMtime records the date that an application of this client set on the
// server's file. It does nothing when the name has another file by now.
func (s *Store) SetOwnMtime(entryPath string, inode uint64, mtime time.Time) error {
	return s.SetOwnMtimeObserved(entryPath, inode, mtime, time.Time{}, OwnMtimeMark{})
}

// SetOwnMtimeObserved is SetOwnMtime with the verified post-Chtimes ctime (zero
// when the server file was not verified unchanged before Chtimes) and the
// pre-syscall slice snapshot from NoteOwnMtime.
func (s *Store) SetOwnMtimeObserved(entryPath string, inode uint64, mtime, ctime time.Time, pre OwnMtimeMark) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	rowCtime := ctime
	if rowCtime.IsZero() {
		rowCtime = time.Now()
	}
	update := func(inode uint64) (int64, error) {
		res, err := s.db.Exec(`UPDATE entries SET mtime=?, mtime_nsec=?, ctime_ns=? WHERE path=? AND inode=? AND is_dir=0`,
			mtime.Unix(), mtime.Nanosecond(), rowCtime.UnixNano(), entryPath, int64(inode))
		if err != nil {
			return 0, fmt.Errorf("set the date of %q: %w", entryPath, err)
		}
		return res.RowsAffected()
	}
	n, err := update(inode)
	if err == nil && n == 0 {
		// The end of the upload can give the row the volume's inode of the
		// file after the caller read its local number: the date is still for it.
		if now := s.numberAtNameOf(entryPath, inode); now != 0 {
			inode = now
			n, err = update(inode)
		}
	}
	if err != nil || n == 0 {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.pathCache[entryPath]; e != nil && e.Inode == inode {
		s.uploaded.forget(inode)
		if mapped, ok := s.fileInodes.onVolume(inode); ok {
			s.uploaded.forget(mapped)
		}
		s.noteOwnMtimeDone(e, inode, e.Size, mtime, ctime, pre)
		e.Mtime, e.MtimeNsecKnown = mtime, true
		e.Ctime = rowCtime
		e.ResetGetAttrCache()
		if !e.Version.IsZero() {
			e.Version.Revision++
		}
	}
	s.noteDirMutatedLocked(parentKeyOf(entryPath))
	return nil
}

// numberAtNameOf returns the inode of the file row at entryPath when inode is
// the file's local number and the row has the volume's inode that the file has
// now, or 0. A former inode of the file is not enough: a restored version of the
// file can hold it. A volume inode is never followed to a later one: it can be
// that restored version's own. The caller holds writeMu.
func (s *Store) numberAtNameOf(entryPath string, inode uint64) uint64 {
	if inode&localInode == 0 {
		return 0
	}
	var raw int64
	if err := s.db.QueryRow(`SELECT inode FROM entries WHERE path=? AND is_dir=0`, entryPath).Scan(&raw); err != nil {
		return 0
	}
	at := uint64(raw) //nolint:gosec // the bits of the column
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, apart := s.fileInodes.apart[inode]; apart {
		return 0 // the row with its volume's inode is another file's
	}
	if file, known := s.fileInodes.of(inode); !known || at == inode || at != s.fileInodes.now(file) {
		return 0
	}
	return at
}

// SetOwnDirMtime records the date that an application of this client set on
// the server's directory. It resolves the live directory row by inode
// (is_dir=1) so a concurrent peer rename still persists the date onto the moved
// entry, updates SQLite and RAM, invalidates any cached GETATTR payload, and
// clears stale visibility overrides. It does nothing when inode is absent or is
// no longer a directory.
func (s *Store) SetOwnDirMtime(inode uint64, entryPath string, mtime time.Time) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	var livePath string
	err := s.db.QueryRow(`SELECT path FROM entries WHERE inode=? AND is_dir=1`, int64(inode)).Scan(&livePath)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("lookup folder %q (inode %d): %w", entryPath, inode, err)
	}
	res, err := s.db.Exec(`UPDATE entries SET mtime=?, mtime_nsec=? WHERE path=? AND inode=? AND is_dir=1`,
		mtime.Unix(), mtime.Nanosecond(), livePath, int64(inode))
	if err != nil {
		return fmt.Errorf("set the date of folder %q: %w", livePath, err)
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return err
	}
	s.cachePublicationMu.Lock()
	defer s.cachePublicationMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.dirVisibilityMtime, dirVisibilityKey(livePath))
	if livePath != entryPath {
		if cur := s.pathCache[entryPath]; cur == nil || cur.Inode == inode {
			delete(s.dirVisibilityMtime, dirVisibilityKey(entryPath))
		}
	}
	e := s.pathCache[livePath]
	if e == nil || !e.IsDir || e.Inode != inode {
		if byIno := s.inodeCache[inode]; byIno != nil && byIno.IsDir && byIno.Inode == inode {
			e = byIno
		} else {
			e = nil
		}
	}
	if e != nil {
		e.Mtime, e.MtimeNsecKnown = mtime, true
		e.ResetGetAttrCache()
		if !e.Version.IsZero() {
			e.Version.Revision++
		}
	}
	return nil
}

// date is the date of the event's file. An older client sends whole seconds;
// a row of the same file then knows the rest. The caller does not call it known:
// only the server's own attributes prove it, and the feed brings them.
func (evt *MetadataEvent) date(rows ...*Entry) time.Time {
	if evt.MtimeNsec > 0 && evt.MtimeNsec < 1e9 {
		return time.Unix(evt.Mtime, int64(evt.MtimeNsec))
	}
	for _, e := range rows {
		if e != nil && !e.IsDir && e.Inode == evt.Inode && e.Size == evt.Size && e.Mtime.Unix() == evt.Mtime {
			return e.Mtime
		}
	}
	return time.Unix(evt.Mtime, 0)
}

// eventDate is the date for the row of a created or changed file. A teammate who
// writes in place sends an event for each WRITE, and macOS drops its pages when
// the date moves. So a date within a second of the row's is left to the attr
// push, which brings the last one at its own pace (peer_refresh_gate.go).
func (rc *RedisClient) eventDate(evt *MetadataEvent, existing *Entry) time.Time {
	at := evt.date(existing)
	if existing == nil || existing.IsDir || existing.Inode != evt.Inode || evt.MtimeNsec == 0 {
		return at
	}
	ask := rc.attrRequeue.Load()
	if off := at.Sub(existing.Mtime).Abs(); ask == nil || off == 0 || off >= time.Second {
		return at
	}
	(*ask)(evt.Inode)
	return existing.Mtime
}
