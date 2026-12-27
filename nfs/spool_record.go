package nfs

// THE RECORD OF A SAVE THAT IS STILL OPEN.
//
// A save stays "writing" until no WRITE has come for some seconds. If the
// service dies in that time, the next start finds a local copy of the right
// length and nothing that says which of its bytes were written: a WRITE that
// never arrived leaves zeros that look like data. So such a save used to be set
// aside, also when the program had ended long before and had been told by a
// COMMIT that its file was safe.
//
// The record is that proof. It is an extended attribute of the local copy and
// lists the size of the save and its written ranges. It is written just before
// the flush of a COMMIT, so the one flush makes the bytes and the record
// durable together; a second flush would halve the speed of small copies.
//
// A file system may put the attribute on disk before all the bytes. After a
// power cut the record could then name bytes that never reached the disk. So
// the ranges written since the flush before carry a CRC-32C, and after a start
// in another boot of the machine a range counts only if its bytes still have
// that sum. Ranges that an earlier flush covered need none: the record that
// lists them was made after that flush had returned. A start in the same boot
// trusts the record as it is: the operating system still has every byte that
// was written.
//
// A second attribute, "open", is set before the first WRITE after a record. It
// says that bytes came which no record lists: the program had not ended. Such a
// save is opened again and waits for the program to send them again, which an
// NFS client does when the write verifier of the server has changed
// (RFC 1813, 3.3.7 and 3.3.21). Only a COMMIT closes it.
//
// The mark waits for the next flush of the disk. A record that says by itself
// that its save had ended (or a note that says so, spool_ended.go) must not
// outlive the first WRITE after it, so that one mark is flushed at once.
//
// A third attribute, "lost", says that a WRITE of the save found no room on this
// Mac's disk and that its bytes are still missing. No COMMIT takes it away: a record
// lists what came, and a program that got "no space left" can still close its file.
// Such a save is never taken up again after a stop (signLostLocked).
//
// Nothing here changes a table. A build that does not know the attributes
// ignores them.

import (
	"bytes"
	"crypto/sha256"
	"encoding"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

const (
	spoolRecordAttr = "user.jm.record"
	spoolOpenAttr   = "user.jm.open"
	spoolLostAttr   = "user.jm.lost"
	recordMagic     = "JMR1"
	// recordMaxBytes keeps a record inside what the smallest of the usual file
	// systems takes for one attribute (ext4: one block). A larger one goes the
	// way of two flushes.
	recordMaxBytes = 3500
	recordFlushing = 1   // written just before the flush that makes its new ranges durable
	recordWhole    = 2   // one range for the whole file: its pieces did not fit (commitTwoFlushesLocked)
	recordAsked    = 4   // no client sends this COMMIT by itself: see askedLocked
	recordClosed   = 8   // the save's own close: no WRITE came for the whole idle time
	recordReserved = 16  // its size was set before its bytes came: a part can be only reserved
	recordGoesOn   = 32  // the save went on after a COMMIT that recordAsked was for
	recordKeep     = 64  // SpoolBase.Keep: the save emptied the server's file and writes it again
	recordFront    = 128 // Moved and Front follow (front.go): an older version cannot read it, and sets the save aside
	recordAllHere  = 256 // of Moved: no block of it was ever freed. Without it all of Moved comes from the front (partsOf)

	// A client sends a COMMIT without being asked when it holds many bytes that
	// no COMMIT covers. macOS counts blocks: 256 of them (NFS_A_LOT_OF_NEEDCOMMITS
	// in Apple's nfsnode.h), and a block has at least the size of a page.
	unaskedCommitBlock = 4096
	unaskedCommitMin   = 256 * unaskedCommitBlock
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// freshRange is a range written since the last flush, with the checksum of its
// bytes. stale: a later WRITE changed part of it, so the sum is read back from
// the local copy when a record is made.
type freshRange struct {
	start, end int64
	crc        uint32
	stale      bool
}

// recordState is what an entry keeps for its record. Guarded by SpoolEntry.mu.
type recordState struct {
	off       bool          // the local copy takes no attribute: no record
	noSoft    bool          // too many ranges for a record without a flush; the next COMMIT writes one
	adopt     bool          // opened again after it was closed: the whole copy counts, see beforeChangeLocked
	has       bool          // the local copy has a record
	seq       uint64        // the counter of that record
	open      bool          // the "open" attribute names seq
	soft      bool          // that record has had no flush of its own yet
	ends      bool          // that record says by itself that the save had ended
	ownEnd    bool          // and it is the one of the save's own close
	asked     bool          // a COMMIT of the save counted as its program's end: in that record, or in a note
	goesOn    bool          // a WRITE came after such a COMMIT: its COMMITs do not mean the end
	grown     bool          // a change of the size made it longer
	reserved  bool          // and a WRITE came after that
	unnamed   bool          // its pieces did not fit in a record once: gaps in it can be hidden (recordWhole)
	openEnded bool          // opened again with bytes after its record: only a COMMIT closes it
	gapWait   bool          // opened again with gaps in its record: see gapsOverLocked
	resent    bool          // openEnded or gapWait, and a WRITE has come since the start
	byWrite   bool          // the flush that runs is the one of a stable WRITE, not of a COMMIT
	noCommit  bool          // such a flush made the record, and a COMMIT could say more
	durable   []spoolExtent // ranges that a flush which returned covers
	size      int64         // the size at that flush; -1: there was none
	fresh     []freshRange  // ranges written since
	// reopened: opened again after a crash with its mount still there, at
	// reopenedAt. See waitsForClientLocked.
	reopened   bool
	reopenedAt time.Time
	idleSaid   bool // endIfIdle ran since the last change
	renamed    bool // the save got another name since its last byte (endSignLocked)
}

// spoolRecord is the attribute's content.
type spoolRecord struct {
	RowID    int64
	Seq      uint64
	Flags    uint64
	Size     int64
	PrevSize int64 // the size at the flush before; -1: there was none
	Inode    uint64
	Boot     [16]byte
	Path     string
	Durable  []spoolExtent
	Fresh    []freshRange
	Hash     []byte // SHA-256 state of [0,Size), when the save was written in order
	// What the row says about the server's file of that name. The row itself can
	// be lost with the power: see adoptLostRows.
	Base  metadata.SpoolBase
	Epoch uint64
	Store uint64 // the database that had the row
	// Moved are the ranges whose bytes are only in the hidden file with the number
	// Front. They are in Durable too: they were written.
	Moved []spoolExtent
	Front uint64
}

func (r *spoolRecord) encode() []byte {
	b := make([]byte, 0, 256)
	r.Flags &^= recordFront
	if len(r.Moved) != 0 {
		r.Flags |= recordFront
	}
	b = append(b, recordMagic...)
	b = binary.AppendUvarint(b, uint64(r.RowID))
	b = binary.AppendUvarint(b, r.Seq)
	b = binary.AppendUvarint(b, r.Flags)
	b = binary.AppendUvarint(b, uint64(r.Size))
	b = binary.AppendVarint(b, r.PrevSize)
	b = binary.AppendUvarint(b, r.Inode)
	b = append(b, r.Boot[:]...)
	b = binary.AppendUvarint(b, uint64(len(r.Path)))
	b = append(b, r.Path...)
	b = appendExtents(b, r.Durable)
	b = binary.AppendUvarint(b, uint64(len(r.Fresh)))
	for _, x := range r.Fresh {
		b = binary.AppendUvarint(b, uint64(x.start))
		b = binary.AppendUvarint(b, uint64(x.end-x.start))
		b = binary.LittleEndian.AppendUint32(b, x.crc)
	}
	b = binary.AppendUvarint(b, uint64(len(r.Hash)))
	b = append(b, r.Hash...)
	b = binary.AppendUvarint(b, uint64(r.Base.Kind))
	b = binary.AppendUvarint(b, r.Base.Ino)
	b = binary.AppendVarint(b, r.Base.MtimeNs)
	b = binary.AppendVarint(b, r.Base.CtimeNs)
	b = binary.AppendVarint(b, r.Base.Len)
	b = binary.AppendUvarint(b, r.Epoch)
	b = binary.AppendUvarint(b, r.Store)
	if len(r.Moved) != 0 {
		b = binary.AppendUvarint(b, r.Front)
		b = appendExtents(b, r.Moved)
	}
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
}

func appendExtents(b []byte, exts []spoolExtent) []byte {
	b = binary.AppendUvarint(b, uint64(len(exts)))
	for _, x := range exts {
		b = binary.AppendUvarint(b, uint64(x.start))
		b = binary.AppendUvarint(b, uint64(x.end-x.start))
	}
	return b
}

var errBadRecord = errors.New("spool: the record of the local copy is damaged")

func decodeSpoolRecord(b []byte) (*spoolRecord, error) {
	if len(b) < len(recordMagic)+4 || string(b[:len(recordMagic)]) != recordMagic ||
		crc32.Checksum(b[:len(b)-4], castagnoli) != binary.LittleEndian.Uint32(b[len(b)-4:]) {
		return nil, errBadRecord
	}
	in := bytes.NewReader(b[len(recordMagic) : len(b)-4])
	var failed bool
	u := func() uint64 {
		v, err := binary.ReadUvarint(in)
		failed = failed || err != nil
		return v
	}
	take := func(n uint64) []byte {
		if n > uint64(in.Len()) {
			failed = true
			return nil
		}
		out := make([]byte, n)
		_, _ = io.ReadFull(in, out)
		return out
	}
	i := func() int64 {
		v, err := binary.ReadVarint(in)
		failed = failed || err != nil
		return v
	}
	r := &spoolRecord{}
	r.RowID, r.Seq, r.Flags, r.Size = int64(u()), u(), u(), int64(u())
	r.PrevSize, r.Inode = i(), u()
	copy(r.Boot[:], take(16))
	r.Path = string(take(u()))
	extents := func() (out []spoolExtent) {
		for n := u(); n > 0 && !failed; n-- {
			start, length := int64(u()), int64(u())
			out = append(out, spoolExtent{start, start + length})
		}
		return out
	}
	r.Durable = extents()
	for n := u(); n > 0 && !failed; n-- {
		start, length := int64(u()), int64(u())
		sum := take(4)
		if failed {
			break
		}
		r.Fresh = append(r.Fresh, freshRange{start: start, end: start + length, crc: binary.LittleEndian.Uint32(sum)})
	}
	r.Hash = take(u())
	r.Base = metadata.SpoolBase{Kind: metadata.SpoolBaseKind(u()), Ino: u(), MtimeNs: i(), CtimeNs: i(), Len: i()}
	r.Epoch, r.Store = u(), u()
	r.Base.Keep = r.Flags&recordKeep != 0
	if r.Flags&recordFront != 0 {
		r.Front, r.Moved = u(), extents()
		if r.Front == 0 || len(r.Moved) == 0 {
			return nil, errBadRecord
		}
	}
	if failed || in.Len() != 0 || r.Size < 0 || r.PrevSize < -1 {
		return nil, errBadRecord
	}
	for _, x := range append(slices.Clone(r.Durable), r.Moved...) {
		if x.start < 0 || x.end <= x.start || x.end > r.Size {
			return nil, errBadRecord
		}
	}
	for _, x := range r.Fresh {
		if x.start < 0 || x.end <= x.start || x.end > r.Size {
			return nil, errBadRecord
		}
	}
	return r, nil
}

// covered is every range that the record says was written, joined.
func (r *spoolRecord) covered() []spoolExtent {
	out := append([]spoolExtent(nil), r.Durable...)
	for _, x := range r.Fresh {
		out = insertExtent(out, x.start, x.end)
	}
	return joinExtents(out)
}

// whole: the record lists every byte of its size as written.
func (r *spoolRecord) whole() bool {
	c := r.covered()
	return r.Flags&(recordWhole|recordReserved) == 0 && len(c) == 1 && c[0].start == 0 && c[0].end == r.Size
}

// joinExtents sorts and joins ranges that touch.
func joinExtents(exts []spoolExtent) []spoolExtent {
	if len(exts) < 2 {
		return exts
	}
	sort.Slice(exts, func(i, j int) bool { return exts[i].start < exts[j].start })
	out := exts[:1]
	for _, x := range exts[1:] {
		if last := &out[len(out)-1]; x.start <= last.end {
			last.end = max(last.end, x.end)
			continue
		}
		out = append(out, x)
	}
	return out
}

// clipFresh cuts the ranges at size. The sum of a range that lost bytes is
// read back later.
func clipFresh(fresh []freshRange, size int64) []freshRange {
	out := fresh[:0]
	for _, x := range fresh {
		if x.start >= size {
			continue
		}
		if x.end > size {
			x.end, x.stale = size, true
		}
		out = append(out, x)
	}
	return out
}

// noteFreshLocked records that p was written at off. The caller holds e.mu.
func (e *SpoolEntry) noteFreshLocked(off int64, p []byte) {
	if e.rec.off || len(p) == 0 {
		return
	}
	end := off + int64(len(p))
	fresh := e.rec.fresh
	// The usual case: the bytes follow the last range.
	if n := len(fresh); n > 0 && fresh[n-1].end == off {
		last := &fresh[n-1]
		if !last.stale {
			last.crc = crc32.Update(last.crc, castagnoli, p)
		}
		last.end = end
		return
	}
	merged := freshRange{start: off, end: end, crc: crc32.Checksum(p, castagnoli)}
	out := make([]freshRange, 0, len(fresh)+1)
	placed := false
	for _, x := range fresh {
		switch {
		case x.end < merged.start:
			out = append(out, x)
		case x.start > merged.end:
			if !placed {
				out, placed = append(out, merged), true
			}
			out = append(out, x)
		case x.end == merged.start && !x.stale && !merged.stale:
			merged.crc = crc32Combine(x.crc, merged.crc, merged.end-merged.start)
			merged.start = x.start
		case x.start == merged.end && !x.stale && !merged.stale:
			merged.crc = crc32Combine(merged.crc, x.crc, x.end-x.start)
			merged.end = x.end
		default: // they share bytes, or one of them has no sum
			merged.start, merged.end, merged.stale = min(merged.start, x.start), max(merged.end, x.end), true
		}
	}
	if !placed {
		out = append(out, merged)
	}
	e.rec.fresh = out
}

// beforeChangeLocked runs before a WRITE or a change of the size reaches the
// local copy. After an error the copy must not change: its record would be a
// false proof. The caller holds e.mu.
func (e *SpoolEntry) beforeChangeLocked() error {
	e.rec.idleSaid, e.rec.renamed = false, false
	if e.rec.adopt {
		// A closed save that is written again. All of it was flushed when it
		// closed, and its record of that time, if it has one, is still exact.
		e.rec = recordState{size: e.writtenEnd, goesOn: true}
		if e.writtenEnd > 0 {
			e.rec.durable = []spoolExtent{{0, e.writtenEnd}}
		}
		if e.file != nil {
			if rec, _, _, err := readSpoolRecord(e.file); err == nil {
				e.rec.has, e.rec.seq = true, rec.Seq
				e.rec.ends = rec.Flags&(recordAsked|recordClosed) != 0
			}
		}
	}
	if !e.rec.has && !e.rec.off && !e.rec.noSoft {
		// The first bytes of a save: a record of what it is before them, so that
		// a copy without a record always means "nothing is proven".
		if err := e.softRecordLocked(); err != nil {
			return err
		}
	}
	return e.markOpenLocked()
}

// markOpenLocked says on the local copy that bytes follow which its record does
// not list. It runs before the bytes are written. If the disk can say that the
// save had ended, the mark is flushed: otherwise a power cut would leave that
// word without the mark, and half a file would count as finished. The caller
// holds e.mu.
func (e *SpoolEntry) markOpenLocked() error {
	if e.rec.open || e.file == nil {
		return nil
	}
	appleDouble := isAppleDoubleNFSPath(e.nfsPath)
	ended := (e.endedLog().take(endedKey(e.spoolFile)) || e.rec.ends) && !appleDouble
	if e.rec.asked && !appleDouble {
		e.rec.goesOn = true // that COMMIT was not the end, and the next one can be the same
	}
	if e.rec.off || !e.rec.has {
		return nil // without a record the copy proves nothing anyway
	}
	if err := setFileAttr(e.file, spoolOpenAttr, []byte(strconv.FormatUint(e.rec.seq, 10))); err != nil {
		e.rec.off = true
		return e.dropRecordLocked(err)
	}
	if ended {
		e.rec.goesOn = true
		if err := testMarkSync(e.file); err != nil {
			e.rec.ends = true // the next WRITE tries again
			return fmt.Errorf("spool: the mark of a save that goes on is not on disk: %w", err)
		}
	}
	e.rec.open, e.rec.ends, e.rec.ownEnd = true, false, false
	return nil
}

// testMarkSync is the flush of a mark (tests count it).
var testMarkSync = (*os.File).Sync

func (e *SpoolEntry) endedLog() *endedLog {
	if e.store == nil {
		return nil
	}
	return e.store.ended
}

var recordUnavailableOnce sync.Once

// dropRecordLocked takes the record off the local copy: it would be older than
// the bytes, and an old record is a false proof. An error means that it is
// still there; then the caller must not answer that its bytes are safe.
func (e *SpoolEntry) dropRecordLocked(cause error) error {
	if e.file != nil && e.rec.has {
		if err := removeFileAttr(e.file, spoolRecordAttr); err != nil && !attrMissing(err) {
			return fmt.Errorf("spool: the record of the local copy cannot be renewed (%v) or removed: %w", cause, err)
		}
	}
	e.rec.has, e.rec.open, e.rec.ends, e.rec.ownEnd = false, false, false, false
	if e.rec.off {
		recordUnavailableOnce.Do(func() {
			jmlog.Warn("spool: the folder for waiting uploads takes no extended attribute; a save that is open when the app stops is set aside",
				"path", e.nfsPath, "error", cause.Error())
		})
	}
	return nil
}

// recordLocked builds the record of the entry as it is now.
func (e *SpoolEntry) recordLocked(flags uint64) (*spoolRecord, error) {
	if e.rec.reserved {
		flags |= recordReserved
	}
	if e.rec.unnamed {
		flags |= recordWhole
	}
	if e.rec.goesOn {
		flags |= recordGoesOn
	}
	if e.base.Keep {
		flags |= recordKeep
	}
	r := &spoolRecord{RowID: e.id, Seq: e.rec.seq + 1, Flags: flags, Size: e.writtenEnd, PrevSize: e.rec.size,
		Inode: e.inode.Load(), Boot: bootID(), Path: e.nfsPath, Base: e.base, Epoch: e.epoch, Store: e.store.databaseID(), Durable: joinExtents(clipExtents(append([]spoolExtent(nil), e.rec.durable...), e.writtenEnd))}
	if e.front != nil {
		e.movedIntoLocked(r)
	}
	for i := range e.rec.fresh {
		x := &e.rec.fresh[i]
		if x.stale {
			sum, err := crcOfRange(e.file, x.start, x.end)
			if err != nil {
				return nil, err
			}
			x.crc, x.stale = sum, false
		}
		r.Fresh = append(r.Fresh, *x)
	}
	if e.hashValid && e.hasher != nil {
		if m, ok := e.hasher.(encoding.BinaryMarshaler); ok {
			if state, err := m.MarshalBinary(); err == nil {
				r.Hash = state
			}
		}
	}
	return r, nil
}

func crcOfRange(f io.ReaderAt, start, end int64) (uint32, error) {
	buf := make([]byte, min(end-start, 1<<20))
	var sum uint32
	for off := start; off < end; {
		n, err := f.ReadAt(buf[:min(int64(len(buf)), end-off)], off)
		sum = crc32.Update(sum, castagnoli, buf[:n])
		off += int64(n)
		if off < end && err != nil {
			return 0, err
		}
	}
	return sum, nil
}

// askedLocked reports that a program must have asked for the COMMIT that r is
// for, by a close or an fsync: the save is smaller than what a client commits by
// itself, or its last block was sent half full, which a client does for a block
// that a program still fills only when it must send everything.
//
// It is a guess. macOS sends everything also when the system flushes its disks, and
// every 30 s for a file that a program writes slowly (nfs_vfs_sync and
// nfs_buf_delwri_thread in Apple's NFS client). So one WRITE after such a COMMIT
// ends the guess for the whole save: a slow program is wrong at most once, until
// its next WRITE. It says nothing either about a save that has gaps or whose size
// was set apart from its bytes. The caller holds e.mu.
//
// A WRITE that asks to be safe itself (DATA_SYNC, FILE_SYNC) is no COMMIT. A
// client sends one in the middle of a file too, when it cleans its cache. Only a
// last block that is half full says something then. And while a WRITE of the save
// was told to come later, a client can ask for a COMMIT of the ones before it.
//
// Nor does a COMMIT that comes while somebody ejects the volume say anything: macOS
// sends one for each open file before it refuses (EjectAsked).
//
// A "._" file is the exception. The system writes the tags of a file into it one
// after the other, each with its own COMMIT, and it is whole after each.
func (e *SpoolEntry) askedLocked(r *spoolRecord) bool {
	if isAppleDoubleNFSPath(e.nfsPath) {
		return r.Size > 0 && r.whole()
	}
	return !e.rec.goesOn && !e.rec.grown && !e.maybeOpen() && r.Size > 0 && r.whole() && !e.awaitsWrite() &&
		(r.Size < unaskedCommitMin && !e.rec.byWrite || r.Size%unaskedCommitBlock != 0)
}

// commitLocked is the COMMIT of a save that is open: the record, then the one
// flush. closing: the save's own close. The caller holds e.mu and has checked
// that the entry is open.
func (e *SpoolEntry) commitLocked(closing bool) error {
	if e.rec.off {
		if err := e.dropRecordLocked(errors.New("the local disk takes no record")); err != nil {
			return err
		}
		return testPlainSync(e.file)
	}
	if e.rec.adopt {
		return testPlainSync(e.file) // nothing changed since its close, whose record is exact
	}
	if (e.rec.openEnded || e.rec.gapWait) && !e.rec.resent && !closing {
		// The COMMIT of before the crash, sent again: it brings no byte, and its
		// answer is what tells the client to send the bytes again. The record of
		// before stays true, and so does its mark.
		return testPlainSync(e.file)
	}
	if e.rec.has && !e.rec.open && !e.rec.soft && len(e.rec.fresh) == 0 && e.rec.size == e.writtenEnd && (e.endedAlone() || !closing) {
		e.lateWordLocked()
		return testPlainSync(e.file) // the record says it all already, and a note of it stays right
	}
	flags := uint64(recordFlushing)
	if closing {
		flags |= recordClosed
	}
	rec, err := e.recordLocked(flags)
	var encoded []byte
	if err == nil {
		if e.askedLocked(rec) {
			rec.Flags |= recordAsked
		}
		encoded = rec.encode()
	}
	if err != nil || len(encoded) > recordMaxBytes {
		return e.commitTwoFlushesLocked(flags)
	}
	if err := setFileAttr(e.file, spoolRecordAttr, encoded); err != nil {
		if attrTooLarge(err) {
			return e.commitTwoFlushesLocked(flags)
		}
		e.rec.off = true
		if err := e.dropRecordLocked(err); err != nil {
			return err
		}
		return testPlainSync(e.file)
	}
	e.rec.has = true
	if hook := testRecordBeforeFlush; hook != nil {
		hook(e)
	}
	if err := testCommitSync(e.file); err != nil {
		return e.failedCommitLocked(rec, err)
	}
	return e.flushedLocked(rec)
}

// signLostLocked makes the local copy say whether bytes of the save found no room and
// are still missing. The sign is on disk when it returns, and does not name a record,
// so no COMMIT ends it. The caller holds e.mu.
func (e *SpoolEntry) signLostLocked() error {
	missing := e.lost.some.Load()
	if e.file == nil || missing == e.lostSigned.Load() {
		return nil
	}
	if !missing {
		// Not flushed: the next COMMIT does it. A power cut before that sets aside a save
		// that had no COMMIT for these bytes.
		if err := removeFileAttr(e.file, spoolLostAttr); err != nil && !attrMissing(err) {
			return fmt.Errorf("spool: the sign of missing bytes cannot be removed: %w", err)
		}
		e.lostSigned.Store(false)
		return nil
	}
	if err := setFileAttr(e.file, spoolLostAttr, []byte(e.noRoomReasonLocked())); err != nil {
		// Without a record the copy proves nothing, which says enough.
		e.rec.off = true
		if err := e.dropRecordLocked(err); err != nil {
			return err
		}
	}
	if err := testMarkSync(e.file); err != nil {
		return fmt.Errorf("spool: the sign of missing bytes is not on disk: %w", err)
	}
	e.lostSigned.Store(true)
	return nil
}

// hasLostSign reports that the local copy misses bytes that found no room.
func hasLostSign(f *os.File) bool { return lostReason(f) != "" }

// lostReason is what the sign says to the user, "" without a sign.
func lostReason(f *os.File) string {
	sign, err := getFileAttr(f, spoolLostAttr)
	if err != nil {
		return ""
	}
	if len(sign) < 2 { // an older version
		return savedNoRoom
	}
	return string(sign)
}

// endedAlone: the record says that the save had ended, and needs no other sign
// after any stop (endedBefore). Its close then costs no flush.
func (e *SpoolEntry) endedAlone() bool {
	return e.rec.ownEnd || e.rec.ends && !intoServerFile(e.base)
}

// lateWordLocked: a COMMIT brings no byte, but the record is from a WRITE that
// asked to be safe itself, and the COMMIT says more (askedLocked). A second record
// would cost a second flush for each small file of a client that sends both. A
// note says it too. Not for a save into a file of the server: there a note counts
// for more than a COMMIT does.
func (e *SpoolEntry) lateWordLocked() {
	if !e.rec.noCommit || e.rec.byWrite || intoServerFile(e.base) {
		return
	}
	if rec, err := e.recordLocked(0); err == nil && e.askedLocked(rec) {
		e.rec.noCommit, e.rec.asked = false, true
		e.endedLog().note(endedKey(e.spoolFile), endedNote{seq: e.rec.seq})
	}
}

// testCommitSync is the flush of a COMMIT with its record, testPlainSync the one of
// a COMMIT that needs no new record (tests count and break them).
var testCommitSync, testPlainSync = (*os.File).Sync, (*os.File).Sync

// failedCommitLocked: the flush of record r failed, and the client is told so.
// r is on the local copy, and its sums decide what it is worth. It must not say
// that the save had ended, so the mark comes at once.
func (e *SpoolEntry) failedCommitLocked(r *spoolRecord, cause error) error {
	e.rec.has, e.rec.seq, e.rec.open, e.rec.ends = true, r.Seq, false, true
	return errors.Join(cause, e.markOpenLocked())
}

// testRecordBeforeFlush runs between the record and its flush.
var testRecordBeforeFlush func(*SpoolEntry)

// commitTwoFlushesLocked: the record does not fit with its sums. Flush first,
// then write the record of what that flush covers, and flush again.
//
// A save in very many separate pieces does not fit even without sums (ext4
// keeps an attribute inside one block of 4 KiB). Its record then names the
// whole file up to its size as one range: after the first flush every byte
// below the size is on disk as it is, the gaps as zeros, and no WRITE can come
// between that flush and the record, because the caller holds the entry. The
// record no longer says which pieces the program wrote; a gap counts as
// written zeros, as it does when the save is closed without a crash.
func (e *SpoolEntry) commitTwoFlushesLocked(flags uint64) error {
	if err := e.file.Sync(); err != nil {
		return err
	}
	flags &^= recordFlushing
	for _, x := range e.rec.fresh {
		e.rec.durable = insertExtent(e.rec.durable, x.start, x.end)
	}
	e.rec.durable, e.rec.fresh, e.rec.size = joinExtents(e.rec.durable), nil, e.writtenEnd
	rec, err := e.recordLocked(flags)
	if err == nil {
		if e.askedLocked(rec) {
			rec.Flags |= recordAsked
		}
		encoded := rec.encode()
		if len(encoded) > recordMaxBytes {
			e.rec.durable = nil
			if e.writtenEnd > 0 {
				e.rec.durable = []spoolExtent{{0, e.writtenEnd}}
			}
			e.rec.unnamed = true
			if rec, err = e.recordLocked(flags); err == nil {
				encoded = rec.encode()
			}
		}
		if err == nil {
			err = setFileAttr(e.file, spoolRecordAttr, encoded)
		}
	}
	if err != nil {
		// The bytes are safe; only the proof for a crash is missing.
		e.rec.noSoft = true
		return e.dropRecordLocked(err)
	}
	e.rec.has = true
	if err := testCommitSync(e.file); err != nil {
		return e.failedCommitLocked(rec, err)
	}
	return e.flushedLocked(rec)
}

// flushedLocked: the flush of record r returned.
func (e *SpoolEntry) flushedLocked(r *spoolRecord) error {
	for _, x := range e.rec.fresh {
		e.rec.durable = insertExtent(e.rec.durable, x.start, x.end)
	}
	e.rec.durable, e.rec.fresh = joinExtents(e.rec.durable), nil
	if e.rec.openEnded || e.rec.gapWait {
		e.rec.goesOn = true // it was written on both sides of a crash
	}
	e.rec.seq, e.rec.size, e.rec.open, e.rec.openEnded, e.rec.noSoft = r.Seq, e.writtenEnd, false, false, false
	e.rec.soft, e.rec.gapWait, e.rec.resent = false, false, false
	e.rec.ends, e.rec.ownEnd = r.Flags&(recordAsked|recordClosed) != 0, r.Flags&recordClosed != 0
	e.rec.asked = r.Flags&recordAsked != 0
	e.rec.noCommit = e.rec.byWrite && !e.rec.ends
	if e.parked > 0 {
		return e.markOpenLocked() // a WRITE that waits for room comes after this record too
	}
	return nil
}

// softRecordLocked writes a record without a flush: before the first bytes of
// a save, and for a change of the size, which the client does not send again.
// After a start in the same boot it is exact. After a power cut its sums decide.
func (e *SpoolEntry) softRecordLocked() error {
	if e.rec.off || e.file == nil {
		return nil
	}
	rec, err := e.recordLocked(0)
	if err == nil {
		encoded := rec.encode()
		if len(encoded) > recordMaxBytes {
			err = errors.New("too many separate ranges")
		} else {
			err = setFileAttr(e.file, spoolRecordAttr, encoded)
		}
	}
	if err != nil {
		if !attrTooLarge(err) && len(e.rec.fresh)+len(e.rec.durable) < 8 {
			e.rec.off = true
		}
		e.rec.noSoft = true
		return e.dropRecordLocked(err)
	}
	e.rec.has, e.rec.soft, e.rec.seq = true, true, rec.Seq
	// Bytes that no flush covers keep the save open, and so do bytes that the
	// client must still send again.
	e.rec.open, e.rec.ends, e.rec.ownEnd = false, false, false
	if len(e.rec.fresh) > 0 || e.rec.openEnded {
		return e.markOpenLocked()
	}
	return nil
}

// readSpoolRecord returns the record of a local copy and the counter that its
// "open" attribute names (found: it has one).
func readSpoolRecord(f *os.File) (rec *spoolRecord, openSeq uint64, open bool, err error) {
	raw, err := getFileAttr(f, spoolRecordAttr)
	if err != nil {
		return nil, 0, false, err
	}
	if rec, err = decodeSpoolRecord(raw); err != nil {
		return nil, 0, false, err
	}
	if mark, merr := getFileAttr(f, spoolOpenAttr); merr == nil {
		if n, perr := strconv.ParseUint(string(mark), 10, 64); perr == nil {
			openSeq, open = n, true
		}
	}
	return rec, openSeq, open, nil
}

// verifyFresh reads the new ranges of rec from f and compares their sums.
func verifyFresh(f *os.File, rec *spoolRecord) error {
	for _, x := range rec.Fresh {
		sum, err := crcOfRange(f, x.start, x.end)
		if err != nil {
			return err
		}
		if sum != x.crc {
			return fmt.Errorf("bytes %d to %d of the local copy are not the ones that were written", x.start, x.end)
		}
	}
	return nil
}

// restoreHasher returns the SHA-256 state of a record, or nil.
func restoreHasher(state []byte) hash.Hash {
	if len(state) == 0 {
		return nil
	}
	fresh := sha256.New()
	u, ok := fresh.(encoding.BinaryUnmarshaler)
	if !ok || u.UnmarshalBinary(state) != nil {
		return nil
	}
	return fresh
}

// ---- boot id ---------------------------------------------------------------

var (
	bootOnce  sync.Once
	bootValue [16]byte
	// testBootID replaces the id of this boot.
	testBootID atomic.Pointer[[16]byte]
)

// bootID names this boot of the machine. Two starts of the service have the
// same one unless the machine stopped in between; then what the operating
// system had not yet written is gone.
func bootID() [16]byte {
	if id := testBootID.Load(); id != nil {
		return *id
	}
	bootOnce.Do(func() {
		sum := sha256.Sum256([]byte(readBootID()))
		copy(bootValue[:], sum[:])
	})
	return bootValue
}

// ---- CRC-32C of two joined ranges -----------------------------------------

// crc32Combine returns the CRC-32C of A followed by B from the sums of A and
// of B and the length of B (zlib's crc32_combine, for the Castagnoli
// polynomial).
func crc32Combine(crcA, crcB uint32, lenB int64) uint32 {
	if lenB <= 0 {
		return crcA
	}
	var even, odd [32]uint32
	odd[0] = 0x82f63b78 // the polynomial, reflected
	row := uint32(1)
	for n := 1; n < 32; n++ {
		odd[n] = row
		row <<= 1
	}
	gf2Square(&even, &odd)
	gf2Square(&odd, &even)
	for {
		gf2Square(&even, &odd)
		if lenB&1 != 0 {
			crcA = gf2Times(&even, crcA)
		}
		lenB >>= 1
		if lenB == 0 {
			break
		}
		gf2Square(&odd, &even)
		if lenB&1 != 0 {
			crcA = gf2Times(&odd, crcA)
		}
		lenB >>= 1
		if lenB == 0 {
			break
		}
	}
	return crcA ^ crcB
}

func gf2Times(mat *[32]uint32, vec uint32) (sum uint32) {
	for i := 0; vec != 0; i, vec = i+1, vec>>1 {
		if vec&1 != 0 {
			sum ^= mat[i]
		}
	}
	return sum
}

func gf2Square(square, mat *[32]uint32) {
	for n := range square {
		square[n] = gf2Times(mat, mat[n])
	}
}
