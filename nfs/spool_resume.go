package nfs

// A SAVE THAT WAS OPEN WHEN THE SERVICE STOPPED.
//
// Start-up used to set every "writing" row aside. Now it reads the record of
// the local copy (spool_record.go) and decides:
//
//	no record, no bytes             the program had only created the file: open it
//	                                again, empty
//	no record, but bytes            nothing proves them: set aside, as before (a
//	                                save gets its first record before its first
//	                                byte, so this is a copy of an older build or
//	                                a disk without attributes)
//	some bytes found no room        a part is missing, whatever a record says: set
//	                                aside (signLostLocked)
//	record, bytes after it          the program had not ended. If its mount is
//	                                still there (ClientsKept), open the save and
//	                                wait: the client sends those bytes again, and
//	                                only its COMMIT closes the save. Otherwise
//	                                nobody can send them: set aside as not finished
//	record, nothing after it        the save is what its last COMMIT left. If its
//	                                mount is still there, or something besides that
//	                                COMMIT says that the program had ended
//	                                (endedBefore), open it again; after the usual
//	                                idle time it is closed and uploaded like any
//	                                other. Otherwise it can be the first half of a
//	                                copy: set aside
//
// A file without any byte is judged the same way: a program that had only
// created its file can have been about to write it.
//
// After a stop of the whole machine the new ranges of the record must also
// still have their checksums.
//
// The local copy is cut to the size of the record. What lies beyond it was
// never covered by a COMMIT, and the client sends it again.

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

const savedNotFinished = "This save was not finished when the app stopped: the program had sent bytes that it had not yet asked to keep, and it can no longer send them again."

// savedMaybeHalf: no byte is known to be missing, and nothing says that all came.
const savedMaybeHalf = "The app stopped while this save was under way, and nothing shows that the program had written all of the file. Open the file and check it, or save it again."

// savedNoRoom: the program got "no space left", and never sent the bytes again.
const savedNoRoom = "This Mac had no room for all of this save, so a part of the file is missing. Nothing of it was uploaded."

// endedBefore reports that something besides a COMMIT says that the save had
// ended with record rec: see spool_ended.go. inPlace: it writes into a file of the
// server, where half a file would replace a whole one. A new name says nothing then: a
// program moves its new file into place at the end, but one that writes an old file
// again does not rename it, so that was somebody else.
//
// What was sent (recordAsked, or a note without a date) says nothing about a large save: a
// program that flushes its file in the middle sends its last block half full too, and then
// it pauses. Such a save waits for its name while the app runs (front_early.go), and after
// a stop it needs one of the other signs.
func endedBefore(rec *spoolRecord, name string, noted bool, note endedNote, inPlace bool) bool {
	asked := rec.Size <= largeSaveBytes
	return rec.Flags&recordClosed != 0 || noted && note.seq == rec.Seq && (asked || note.date != 0) ||
		!inPlace && (asked && rec.Flags&recordAsked != 0 ||
			path.Base(rec.Path) != path.Base(name)) // a rename, which the database had on disk
}

// VolumeLeft tells that the volume went away. clean: an unmount without force did it, so
// no program had a file open. Otherwise a save into a whole file of the server can be cut
// in its middle, and nobody can send the rest. It is set aside at once, unless it has a
// sign of its end: the app can live on, and after the idle time the part would be uploaded.
func (h *JuiceMountHandler) VolumeLeft(clean bool) {
	s := h.spool.Load()
	if s == nil {
		return
	}
	s.leftCleanly.Store(clean)
	if clean {
		now := time.Now()
		s.fronts.left.Store(&now) // a sign of the end of each save that is open (endSignLocked)
		return
	}
	for _, e := range s.index.Snapshot() {
		s.setAsideCut(e)
	}
}

// setAsideCut sets save e aside while the service runs, if it can be a part of a file.
func (s *SpoolStore) setAsideCut(e *SpoolEntry) {
	name := e.NFSPath()
	shard := s.pathShard(name)
	shard.Lock()
	defer shard.Unlock()
	if now, ok := s.index.Lookup(name); !ok || now != e || s.hasPendingBoundContinuation(e.id) {
		return
	}
	e.mu.Lock()
	if e.closed || e.file == nil || e.endedForQuit() {
		e.mu.Unlock()
		return
	}
	reason := savedMaybeHalf
	switch {
	case e.lost.some.Load():
		reason = e.noRoomReasonLocked()
	case e.parked > 0 || e.rec.open || len(e.rec.fresh) != 0:
		reason = savedNotFinished
	}
	e.mu.Unlock()
	s.setAsideOwned(e, reason, "the volume was ejected by force in the middle of a save")
}

// setAsideNow sets the open save e aside while the service runs. It returns false when
// something else has the name at this moment.
func (s *SpoolStore) setAsideNow(e *SpoolEntry, reason, why string) bool {
	name := e.NFSPath()
	op := (*namespaceOperation)(nil)
	if h := s.handler.Load(); h != nil {
		if op = h.namespace.begin([]string{name}); op == nil {
			return false
		}
		op.what = "set a save aside"
		defer op.finish(nil)
	}
	shard := s.pathShard(name)
	shard.Lock()
	defer shard.Unlock()
	if now, ok := s.index.Lookup(name); !ok || now != e || s.hasPendingBoundContinuation(e.id) {
		return true
	}
	return s.setAsideOwned(e, reason, why)
}

// setAsideOwned: the caller has the shard of the name, and the index has e there.
func (s *SpoolStore) setAsideOwned(e *SpoolEntry, reason, why string) bool {
	name := e.NFSPath()
	e.mu.Lock()
	if e.closed || e.file == nil {
		e.mu.Unlock()
		return true
	}
	size := e.writtenEnd
	err := e.commitLocked(false) // what is in its front, for the way out (takeOut)
	e.mu.Unlock()
	if err == nil {
		err = s.meta.SetAside(e.id, reason)
	}
	if err != nil {
		jmlog.Error("a save is not set aside yet; the next start does it", "path", name, "why", why, "error", err.Error())
		return false
	}
	s.blockHeld(name, e.id)
	e.retired.Store(true)
	s.index.DeleteIfMatches(name, e)
	e.cancelClose()
	s.releaseLocal(e.spoolFile, size)
	s.namesToShow.add(name, e.id)
	s.signalReady()
	jmlog.Warn("spool: a save is set aside", "path", name, "bytes", size, "why", why)
	return true
}

// endedForQuit reports that a save that is still open while the app quits may be uploaded
// as it is. The volume is gone by then, so a new file is what its program left. That is
// not enough for a save into a whole file of the server: an eject can be forced, and half
// a file would replace that one. Unless the volume left cleanly, it needs a sign of its
// end, as after a crash (endedBefore). The caller holds e.mu.
func (e *SpoolEntry) endedForQuit() bool {
	base, _, err := e.store.meta.DrainBase(e.id)
	if err != nil {
		return false
	}
	if !e.over && !intoServerFile(base) || e.rec.adopt {
		return true // adopt: it was closed, and no byte came since
	}
	if e.lost.some.Load() || e.parked > 0 {
		return false
	}
	if e.store.leftCleanly.Load() {
		return true
	}
	if e.rec.open || len(e.rec.fresh) != 0 {
		return false
	}
	rec, _, _, err := readSpoolRecord(e.file)
	if err != nil {
		return false
	}
	note, noted := e.endedLog().noteOf(e.spoolFile)
	return endedBefore(rec, e.nfsPath, noted, note, true)
}

// intoServerFile: the save writes into a file that the server has, or it emptied that
// file and writes it again (Keep), also when the file got another name since (moved). An
// empty file is no whole one: often it is the CREATE of this very save, which was
// uploaded while the client waited to send its request again. A save in place beside a
// version that nobody read can take the place of the whole copy that this Mac made
// before (besideName).
func intoServerFile(base metadata.SpoolBase) bool {
	switch base.Kind {
	case metadata.SpoolBasePresent, metadata.SpoolBaseWeak, metadata.SpoolBaseMoved:
		return base.Len > 0
	case metadata.SpoolBaseReplace:
		return base.Len > 0 && base.Keep
	case metadata.SpoolBaseAtomicConflict:
		return base.Keep
	}
	return false
}

// createWasCut reports that the CREATE of row r had not come to its end: the
// local copy is not there, or it is empty and the folder list does not have the
// file yet.
func (s *SpoolStore) createWasCut(r *metadata.SpoolRow) bool {
	fi, err := os.Lstat(r.SpoolFile)
	if os.IsNotExist(err) {
		return true
	}
	return err == nil && fi.Size() == 0 && s.meta.Owner().LookupByPath(r.NFSPath) == nil
}

// reopenSave returns the entry of a writing row that can go on, or the reason
// to set the row aside. The entry is not in the index yet.
func (s *SpoolStore) reopenSave(r *metadata.SpoolRow) (_ *SpoolEntry, reason string, cause error) {
	owner := s.meta.Owner()
	if _, err := s.meta.InspectSpoolContinuation(r.ID, r.NFSPath, r.SpoolFile); err != nil {
		return nil, savedButUnproved, err
	}
	if witness, err := s.meta.ReplacementWitness(r); err != nil || witness != nil {
		return nil, savedButUnproved, errors.Join(err, errors.New("a replacement in progress"))
	}
	mirror := owner.LookupByPath(r.NFSPath)
	fi, err := os.Lstat(r.SpoolFile)
	if err != nil || !fi.Mode().IsRegular() {
		return nil, "The saved copy of this file on this Mac cannot be read.", errors.Join(err, errors.New("not a regular file"))
	}
	f, err := os.OpenFile(r.SpoolFile, os.O_RDWR, 0)
	if err != nil {
		return nil, "The saved copy of this file on this Mac cannot be read.", err
	}
	keep := false
	defer func() {
		if !keep {
			_ = f.Close()
		}
	}()
	if reason := lostReason(f); reason != "" {
		return nil, reason, errors.New("some of its bytes found no room")
	}
	kept := owner.ClientsKept() // the mount of before the stop is still there
	base, _, err := s.meta.DrainBase(r.ID)
	if err != nil {
		return nil, savedButUnproved, err
	}
	inPlace := intoServerFile(base)
	note, noted := s.ended.of(r.SpoolFile)
	date := fi.ModTime()
	rec, openSeq, open, recErr := readSpoolRecord(f)
	e := &SpoolEntry{id: r.ID, nfsPath: r.NFSPath, spoolFile: r.SpoolFile, file: f, store: s, rec: recordState{size: -1}, base: base,
		over: base.Keep || intoServerFile(base)}
	var covered []spoolExtent
	changed := false // the copy was written here; its date must not move
	switch {
	case recErr != nil && fi.Size() == 0:
		// The program had created the file and written nothing: it is empty. Only
		// its own close says that it stays so, and that makes a record.
		if !kept {
			return nil, savedMaybeHalf, errors.New("created, and no byte came")
		}
		// It can have been long before, and then cut to nothing.
		if err := e.loadFront(f, &spoolRecord{}); err != nil {
			return nil, savedFrontGone, err
		}
	case recErr != nil:
		// A build before the record, or a disk without attributes.
		return nil, savedButUnproved, fmt.Errorf("still writing at exit, no record: %w", recErr)
	default:
		sameBoot := rec.Boot == bootID()
		kept = kept && sameBoot
		after := open && openSeq == rec.Seq
		if after && !kept {
			return nil, savedNotFinished, errors.New("bytes after the last record")
		}
		covered = rec.covered()
		if len(rec.Moved) != 0 {
			defer func() {
				switch reason { // more useful, and as true
				case savedNotFinished:
					reason = savedHalfUp
				case savedMaybeHalf:
					reason = savedNoName
				}
			}()
		}
		if n := len(covered); n > 0 && covered[n-1].end > fi.Size() {
			return nil, savedButUnproved, fmt.Errorf("the record names %d bytes, the copy has %d", covered[n-1].end, fi.Size())
		}
		// Gaps between the ranges: the client had not sent all of the file when
		// it asked for the COMMIT (clients send in several streams), or the
		// program left a hole, or the record could not name its pieces. The save
		// is not whole on the word of that COMMIT.
		gaps := rec.Size > 0 && !rec.whole()
		if !kept && !endedBefore(rec, r.NFSPath, noted, note, inPlace) {
			if gaps {
				return nil, savedMaybeHalf, errors.New("gaps between the ranges of the last record")
			}
			return nil, savedMaybeHalf, errors.New("only a COMMIT says that it had ended")
		}
		e.rec.has, e.rec.seq, e.rec.size = true, rec.Seq, rec.PrevSize
		e.rec.open, e.rec.openEnded, e.rec.gapWait = after, after, kept && gaps && !after
		e.rec.ends, e.rec.ownEnd = rec.Flags&(recordAsked|recordClosed) != 0, rec.Flags&recordClosed != 0
		e.rec.asked, e.rec.goesOn = rec.Flags&recordAsked != 0, rec.Flags&recordGoesOn != 0
		e.rec.grown, e.rec.unnamed = rec.Flags&recordReserved != 0, rec.Flags&recordWhole != 0
		e.rec.durable, e.rec.fresh = rec.Durable, rec.Fresh
		if !sameBoot {
			// The machine stopped. Only bytes that reached the disk are there.
			if err := verifyFresh(f, rec); err != nil {
				return nil, savedNotFinished, err
			}
			if noted && note.seq == rec.Seq && note.date != 0 {
				date, changed = time.Unix(0, note.date), true // the disk can have an older one
			}
			// Each range is on disk now, whatever the next record says.
			e.rec.durable, e.rec.fresh, e.rec.size = covered, nil, rec.Size
		}
		if err := e.loadFront(f, rec); err != nil {
			return nil, savedFrontGone, err
		}
		if e.front == nil && rec.Flags&recordReserved != 0 && rec.Size > largeSaveBytes {
			e.freed = holesOf(f, rec.Size) // its size was set before its bytes came (stretchLocked)
			s.openLocal(r.SpoolFile, extentBytes(e.freed))
		}
		e.setEndLocked(rec.Size)
		if len(covered) == 1 && covered[0].start == 0 && covered[0].end == rec.Size {
			if h := restoreHasher(rec.Hash); h != nil {
				e.hasher, e.hashValid = h, true
			}
		}
	}
	// The name of the save. A crash can fall between the two halves of a
	// rename: the save's row has the new name already, and the folder list
	// still shows the old one (and, under the new name, the file that the
	// rename replaces). The record knows the save's own number and its name at
	// the last COMMIT, so such a save keeps its number, and the handler ends
	// the rename in the folder list (settleRenamedSaves).
	inode, settle := uint64(0), false
	if recErr == nil && rec.Path != r.NFSPath && rec.Inode != 0 {
		was := owner.LookupByPath(rec.Path)
		// A save that moved alone off a teammate's file (such as an in-place
		// beside save whose pre-rename record still names the teammate's real
		// inode) must never re-adopt that real inode on crash recovery. Keep an
		// already-settled synthetic mirror inode at r.NFSPath, or mint a fresh
		// synthetic inode if the crash fell before mirror settlement.
		movedAlone := !syntheticInode(rec.Inode) && (base.Kind == metadata.SpoolBaseAbsent ||
			base.Kind == metadata.SpoolBaseAtomicConflict || mirrorIsAnother(owner, base, was))
		if movedAlone {
			if mirror != nil && !mirror.IsDir && syntheticInode(mirror.Inode) {
				inode = mirror.Inode
			} else {
				inode, settle = metadata.NewSyntheticInode(), true
			}
			owner.RecordSyntheticHandle(inode, r.NFSPath)
		} else {
			half := was != nil && !was.IsDir && was.Inode == rec.Inode
			if half || mirror == nil || mirror.Inode == 0 || mirror.IsDir {
				inode, settle = rec.Inode, true
			}
		}
	}
	if inode == 0 && mirror == nil && recErr == nil && rec.Inode != 0 {
		// The power went before the disk had the save's line in the folder list.
		if err := s.listSave(rec, date); err != nil {
			return nil, savedButNameless, err
		}
		mirror = owner.LookupByPath(r.NFSPath)
	}
	if inode == 0 {
		if mirror == nil || mirror.Inode == 0 || mirror.IsDir {
			return nil, savedButNameless, errors.New("no mirror entry")
		}
		if mirrorIsAnother(owner, base, mirror) {
			if recErr == nil && syntheticInode(rec.Inode) {
				inode = rec.Inode
			} else {
				inode = metadata.NewSyntheticInode()
			}
			owner.RecordSyntheticHandle(inode, r.NFSPath)
		} else {
			inode = mirror.Inode
		}
	}
	// Cut what no record covers. The date of the save is the copy's: keep it.
	if fi.Size() != e.writtenEnd {
		changed = true
		if err := f.Truncate(e.writtenEnd); err != nil {
			return nil, "The saved copy of this file on this Mac cannot be read.", err
		}
	}
	if changed {
		if err := replacementFDSetMtime(int(f.Fd()), date.UnixNano()); err != nil {
			jmlog.Warn("spool: the local copy did not keep its date", "path", r.NFSPath, "error", err.Error())
		}
	}
	for _, x := range covered {
		e.contiguousEnd, e.writtenExtents = advanceContig(e.contiguousEnd, e.writtenExtents, x.start, x.end)
	}
	e.cohortID.Store(r.ID)
	e.SetInode(inode)
	if settle {
		s.renamedMu.Lock()
		s.renamed = append(s.renamed, renamedSave{from: rec.Path, to: r.NFSPath})
		s.renamedMu.Unlock()
	}
	e.writing.Store(true)
	e.committed = e.rec.has && !e.rec.openEnded && !e.rec.gapWait
	e.rec.reopened, e.rec.reopenedAt = kept, time.Now()
	e.lastWrite.Store(time.Now())
	e.noteDate(date)
	e.noteChange(fileInfoCtime(fi))
	keep = true
	jmlog.Info("spool: a save that was open when the app stopped is open again",
		"path", r.NFSPath, "entry_id", r.ID, "size", e.writtenEnd, "has_record", e.rec.has,
		"waits_for_its_program", e.rec.openEnded || e.rec.gapWait, "ranges", len(covered))
	return e, "", nil
}

// listSave puts the save of rec in the folder list under its name.
func (s *SpoolStore) listSave(rec *spoolRecord, date time.Time) error {
	row := metadata.MakeEntry(rec.Path, false, rec.Size, date, rec.Inode)
	row.LocalOnly = true
	return s.meta.Owner().Insert(row)
}

// databaseID names the database of this store, 0 if it has no name.
func (s *SpoolStore) databaseID() uint64 {
	if s == nil {
		return 0
	}
	s.dbIDOnce.Do(func() {
		name, err := s.meta.DatabaseID()
		if err != nil || name == "" {
			return
		}
		h := fnv.New64a()
		_, _ = h.Write([]byte(name))
		s.dbID = h.Sum64()
	})
	return s.dbID
}

// lostCopy is a local copy whose row a power cut took.
type lostCopy struct {
	rec  *spoolRecord
	file string
	date time.Time
}

// adoptLostRows makes the rows again that a power cut took. The row of a new
// save, and its line in the folder list, are in the database before the answer
// to CREATE, but one connection of the database answers before its log is on
// disk, and a flush for each new file would cost a copy of small files a fifth of
// its speed. The local copy is on disk since its COMMIT, and its record has all
// that the row said.
//
// A lost row is told by its number: the database keeps the highest one that its
// disk had, so a row above it was lost, and one below it was removed for a reason.
// The rename or the removal of a save flushes the log, so such a save still has its
// first name. But the numbers of lost rows are given again, also to the row that
// is made here. So a local copy that a row names, or that is listed as set aside, is
// never looked at again, and its record gets the new number. A record of another
// database (the folder can be used with one after the other) is not ours.
//
// One local copy that cannot be taken over never fails the start: it is listed as
// set aside with its name. named has the name of every copy that stays without a
// row. An error is one of the database itself.
func (s *SpoolStore) adoptLostRows(ctx context.Context) (named map[string]string, err error) {
	owner := s.meta.Owner()
	if owner == nil {
		return nil, nil
	}
	dir := filepath.Join(s.root, SpoolFilesSubdir)
	names, err := os.ReadDir(dir)
	if err != nil || len(names) == 0 {
		return nil, nil // the caller looks at the folder itself
	}
	known, err := s.meta.KnownFiles()
	if err != nil {
		return nil, err
	}
	last, err := s.meta.HighestRowID()
	if err != nil {
		return nil, err
	}
	ours := s.databaseID()
	named = make(map[string]string)
	lost := make(map[string]lostCopy) // by name: the last save of it
	for _, n := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		file := filepath.Join(dir, n.Name())
		if known[file] || !n.Type().IsRegular() {
			continue
		}
		f, err := os.Open(file)
		if err != nil {
			continue
		}
		rec, _, _, err := readSpoolRecord(f)
		fi, statErr := f.Stat()
		_ = f.Close()
		if err != nil || statErr != nil || rec.Store == 0 || rec.Store != ours || rec.RowID <= last || rec.Inode == 0 || rec.Path == "" ||
			!strings.HasPrefix(n.Name(), spoolFilePrefix(rec.Path)) {
			continue
		}
		named[file] = rec.Path
		if was, ok := lost[rec.Path]; !ok || was.rec.RowID < rec.RowID {
			lost[rec.Path] = lostCopy{rec, file, fi.ModTime()}
		}
	}
	saves := make([]lostCopy, 0, len(lost))
	for _, l := range lost {
		saves = append(saves, l)
	}
	sort.Slice(saves, func(i, j int) bool { return saves[i].rec.RowID < saves[j].rec.RowID })
	for _, l := range saves {
		if err := s.adoptLostRow(l); err != nil {
			jmlog.Warn("spool: a save whose row was lost with the power stays set aside", "path", l.rec.Path, "file", l.file, "error", err.Error())
			continue
		}
		delete(named, l.file)
		jmlog.Info("spool: the row of a save was lost with the power, and its local copy brings it back", "path", l.rec.Path, "size", l.rec.Size)
	}
	return named, nil
}

// adoptLostRow makes one row again. After an error the copy has no row.
func (s *SpoolStore) adoptLostRow(l lostCopy) error {
	listed := s.meta.Owner().LookupByPath(l.rec.Path)
	if listed != nil && (listed.IsDir || listed.Inode != l.rec.Inode) {
		return errors.New("another file has its name")
	}
	id, err := s.meta.InsertWithBase(l.rec.Path, l.file, l.rec.Base, l.rec.Epoch)
	if err != nil {
		return err
	}
	s.meta.NoteSending(id) // an upload before the power cut can have ended
	// The row names the copy from here on. What fails now only makes it less
	// complete: reopenSave puts a missing line in the folder list itself.
	if err := renumberRecord(l.file, l.rec, id); err != nil {
		jmlog.Warn("spool: the record of a save keeps the number of its lost row", "path", l.rec.Path, "error", err.Error())
	}
	if listed == nil {
		if err := s.listSave(l.rec, l.date); err != nil {
			jmlog.Warn("spool: a save whose row was lost is not in the folder list yet", "path", l.rec.Path, "error", err.Error())
		}
	}
	return nil
}

// renumberRecord writes rec again with the number of its new row. Nothing else in
// it changes, so a mark or a note of it stays right. It needs no flush: with the
// old number on disk, the row still names the copy, or both are lost again.
func renumberRecord(file string, rec *spoolRecord, id int64) error {
	f, err := os.OpenFile(file, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	rec.RowID = id
	return setFileAttr(f, spoolRecordAttr, rec.encode())
}

// renamedSave is a save whose rename the crash may have cut in two.
type renamedSave struct{ from, to string }

// takeRenamedSaves returns the saves that the start found renamed in their
// row and not, or maybe not, in the folder list. Each call returns them once.
func (s *SpoolStore) takeRenamedSaves() []renamedSave {
	s.renamedMu.Lock()
	defer s.renamedMu.Unlock()
	out := s.renamed
	s.renamed = nil
	return out
}

// settleRenamedSaves ends such renames in the folder list: the new name gets
// the row of the save, and the old name the row that the volume says (none,
// for a save that is not uploaded). It owns both names meanwhile, so a request
// of the client for one of them waits. Looking at the volume needs the link:
// it tries for five minutes.
func (h *JuiceMountHandler) settleRenamedSaves(spool *SpoolStore, saves []renamedSave) {
	for _, save := range saves {
		for try := 0; try < 150 && h.spool.Load() == spool; try++ {
			_, err := runNamespaceOperation(h, []string{save.to, save.from}, func(op *namespaceOperation) (struct{}, error) {
				op.what = "end a rename from before the crash"
				return struct{}{}, h.settleNames([]string{save.to, save.from})
			}, nil)
			if err == nil {
				jmlog.Info("spool: the rename of a save from before the crash is in the folder list", "old", save.from, "new", save.to)
				break
			}
			time.Sleep(2 * time.Second)
		}
	}
}

// reopenedClientWait is how long a save that was opened again waits for the
// client of its mount to speak before it counts as quiet. A client of a hard
// mount connects again within seconds; one that says nothing for this long is
// not in the middle of a call.
const reopenedClientWait = 60 * time.Second

// reopenedQuiet is how long the client must have sent no WRITE and no COMMIT
// for any reopened save before one of them counts as quiet, and
// reopenedBusyLimit is how long that rule holds after the client came back.
//
// After a crash the client sends again every WRITE that no COMMIT covered, for
// all its open files, one after the other. A file at the end of that queue
// gets its next WRITE long after the usual idle time. Measured without this
// rule (kill every 30 s, 200 files up to 1 GiB): a render was closed 8 s after
// a start, with gaps, while its bytes waited behind a large file's.
//
// The limit keeps a program that never stops writing (a long render) from
// holding back the upload of files that were whole before the crash. What a
// client can have sent and not yet got an answer for is bounded by its own
// memory limits for dirty network data, some hundred megabytes, which a
// server on the same machine takes in seconds.
const (
	reopenedQuiet     = 15 * time.Second
	reopenedBusyLimit = 2 * time.Minute
)

// noteReopenedBusy records a WRITE or COMMIT for a reopened save. The caller
// holds e.mu.
func (e *SpoolEntry) noteReopenedBusy() {
	if e.rec.reopened && e.store != nil {
		e.store.reopenedBusy.Store(time.Now())
	}
}

// waitsForClientLocked: a save that was opened again after a crash, with its
// mount still there, is not quiet before its client had the time to send its
// requests again. Quiet is counted from the client's first request to the new
// start, not from the start, and while the client still sends to any reopened
// save, none of them is quiet (reopenedQuiet).
func (e *SpoolEntry) waitsForClientLocked(idle time.Duration) bool {
	if !e.rec.reopened || e.store == nil || e.store.meta == nil {
		return false
	}
	owner := e.store.meta.Owner()
	if owner == nil {
		return false
	}
	back := owner.ClientBack()
	if back.IsZero() {
		return time.Since(e.rec.reopenedAt) < reopenedClientWait
	}
	if time.Since(back) < idle {
		return true
	}
	if time.Since(back) > testReopenedBusyLimit() {
		return false
	}
	return time.Since(e.store.reopenedBusy.Load()) < testReopenedQuiet()
}

// gapsOverLocked: a reopened save with gaps may close. Either its program had
// not sent all of it, and the client sends the rest, or the program left a hole
// (a disk image, a file made longer before its bytes) and nothing more comes. A
// client that is back and has sent nothing for this save for reopenedBusyLimit
// had nothing to send.
func (e *SpoolEntry) gapsOverLocked() bool {
	if !e.rec.gapWait || e.store == nil || e.store.meta == nil || e.store.meta.Owner() == nil {
		return true
	}
	back := e.store.meta.Owner().ClientBack()
	return !back.IsZero() && min(time.Since(back), time.Since(e.lastWrite.Load())) > testReopenedBusyLimit()
}

// testReopenedBusyLimit is reopenedBusyLimit, or what a test set.
var reopenedBusyLimitForTest atomic.Int64

func testReopenedBusyLimit() time.Duration {
	if d := reopenedBusyLimitForTest.Load(); d != 0 {
		return time.Duration(d)
	}
	return reopenedBusyLimit
}

// testReopenedQuiet is reopenedQuiet, or what a test set.
var reopenedQuietForTest atomic.Int64

func testReopenedQuiet() time.Duration {
	if d := reopenedQuietForTest.Load(); d != 0 {
		return time.Duration(d)
	}
	return reopenedQuiet
}
