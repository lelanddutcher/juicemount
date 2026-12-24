package nfs

// THE NOTE THAT A SAVE HAS ENDED.
//
// A record (spool_record.go) says which bytes a COMMIT made safe. It does not
// say that the program had written all of its file: a client also sends a
// COMMIT in the middle of a large copy, when it holds many bytes that no COMMIT
// covers. The next WRITE then sets the mark "bytes came after the record", and
// the mark is not on disk before the next flush. So after a power cut "a record
// and nothing after it" can be the first half of a copy.
//
// After a stop that took the client away, a save counts as finished only when
// something besides a COMMIT says so (endedBefore):
//
//	its own close    the idle rule closed it (recordClosed)
//	a new name       the program moved it into place after the last COMMIT
//	what was sent    the last block was sent half full, or the save is smaller
//	                 than what a client commits without being asked
//	                 (recordAsked, and only for a save that went on after no
//	                 COMMIT and does not write into a file of the server)
//	a note here      the program set its date after the last COMMIT, or the
//	                 client sent nothing at all for a moment after it
//
// Otherwise it is set aside, with its bytes, and the person is told.
//
// The notes are a file in the spool folder, one line of fixed size for each.
// They are written together, at most once a second, with one flush for all. So a
// date costs no flush of its own. A power cut in that second leaves the file
// with the date of its last COMMIT, never with wrong bytes.
//
// A WRITE takes the note of its save back. If the note can be on disk already,
// the WRITE's mark is flushed first (markOpenLocked). That happens once in a
// save at most: what a program sends after a COMMIT shows that its COMMITs do
// not mean the end (recordState.goesOn).

import (
	"encoding/binary"
	"hash/crc32"
	"hash/fnv"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

const (
	endedLogName   = "ended.log"
	endedNoteSize  = 28 // key, record number, date, checksum
	endedLogMax    = 1 << 20
	endedNoteEvery = time.Second // between two flushes
	// endedQuiet is how long the client must send no WRITE and no COMMIT, for
	// any save, before the silence after a COMMIT counts. While it is busy with
	// another file, a copy can stand still for seconds in the middle.
	endedQuiet = time.Second
)

// endedNote: the save's record `seq` was its last (0: it had none), and its date
// (UnixNano, 0: not set). atOnce: it counts without a silence of the client.
type endedNote struct {
	seq    uint64
	date   int64
	atOnce bool
}

type endedLog struct {
	path     string
	lastCall atomic.Int64 // the last WRITE or COMMIT for any save (UnixNano)
	resends  atomic.Int64 // until then a WRITE that was told to come later can come (UnixNano)

	mu      sync.Mutex
	f       *os.File
	size    int64
	waiting map[uint64]endedNote // not written yet
	written map[uint64]endedNote // on disk, or on its way
	running bool
	stopped bool
	warned  bool
	flushMu sync.Mutex // one flush at a time
	live    func() map[uint64]bool
}

func newEndedLog(root string, live func() map[uint64]bool) *endedLog {
	return &endedLog{path: filepath.Join(root, endedLogName), live: live,
		waiting: make(map[uint64]endedNote), written: make(map[uint64]endedNote)}
}

// endedKey names a save by its local copy, whose name no other save gets. A
// row's number can be given again, and a rename makes a new row.
func endedKey(spoolFile string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(filepath.Base(spoolFile)))
	return h.Sum64()
}

// busy: a WRITE or COMMIT came.
func (l *endedLog) busy() {
	if l != nil {
		l.lastCall.Store(time.Now().UnixNano())
	}
}

// awaits: a WRITE was told to come later. Until then the client's silence says
// nothing: it waits because it was asked to.
func (l *endedLog) awaits(until time.Time) {
	if l != nil && until.UnixNano() > l.resends.Load() {
		l.resends.Store(until.UnixNano())
	}
}

// note: record n.seq of the save was its last one, unless take comes first.
func (l *endedLog) note(key uint64, n endedNote) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return
	}
	for _, known := range []map[uint64]endedNote{l.waiting, l.written} {
		if was, ok := known[key]; ok && was.seq == n.seq && (n.date == 0 || was.date == n.date) && (was.atOnce || !n.atOnce) {
			return
		}
	}
	l.waiting[key] = n
	if !l.running {
		l.running = true
		go l.run()
	}
}

// take: the save goes on. True: its note can be on disk.
func (l *endedLog) take(key uint64) bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.waiting, key)
	_, was := l.written[key]
	delete(l.written, key)
	return was
}

func (l *endedLog) run() {
	pause := endedQuiet / 4 // the first notes do not wait a whole second
	for {
		time.Sleep(pause)
		wrote := l.flush(false)
		l.mu.Lock()
		if len(l.waiting) == 0 || l.stopped {
			l.running = false
			l.mu.Unlock()
			return
		}
		l.mu.Unlock()
		if pause = endedQuiet / 4; wrote {
			pause = endedNoteEvery
		}
	}
}

// flush writes the notes that count now, or all of them, and flushes them once.
func (l *endedLog) flush(all bool) bool {
	if l == nil {
		return false
	}
	l.flushMu.Lock()
	defer l.flushMu.Unlock()
	quiet := all || time.Since(time.Unix(0, l.lastCall.Load())) >= endedQuiet && time.Now().UnixNano() > l.resends.Load()
	l.mu.Lock()
	batch := make(map[uint64]endedNote)
	var b []byte
	for key, n := range l.waiting {
		if !n.atOnce && !quiet {
			continue
		}
		batch[key] = n
		b = appendEndedNote(b, key, n)
		delete(l.waiting, key)
		l.written[key] = n // from here on a WRITE must not trust that it is not on disk
	}
	l.mu.Unlock()
	if len(batch) == 0 {
		return false
	}
	err := l.append(b)
	if err == nil {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for key, n := range batch { // again in a second
		if now, ok := l.written[key]; ok && now == n {
			if _, newer := l.waiting[key]; !newer {
				l.waiting[key] = n
			}
		}
	}
	if !l.warned {
		l.warned = true
		jmlog.Warn("spool: the notes of ended saves cannot be written; after a power cut such a save can be set aside or have an older date",
			"error", err.Error())
	}
	return true
}

func appendEndedNote(b []byte, key uint64, n endedNote) []byte {
	from := len(b)
	b = binary.LittleEndian.AppendUint64(b, key)
	b = binary.LittleEndian.AppendUint64(b, n.seq)
	b = binary.LittleEndian.AppendUint64(b, uint64(n.date))
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b[from:], castagnoli))
}

// append adds b to the file and flushes it. The caller holds flushMu.
func (l *endedLog) append(b []byte) error {
	if l.f == nil || l.size > endedLogMax {
		return l.rewrite()
	}
	n, err := l.f.Write(b)
	l.size += int64(n)
	if err == nil {
		err = testEndedSync(l.f)
	}
	if err != nil {
		_ = l.f.Close()
		l.f = nil
	}
	return err
}

// testEndedSync is the flush of the notes (tests count and break it).
var testEndedSync = (*os.File).Sync

// rewrite starts the file again with the notes of the saves that still wait
// for their upload. The caller holds flushMu.
func (l *endedLog) rewrite() error {
	keep := l.live()
	l.mu.Lock()
	var b []byte
	for key, n := range l.written {
		if !keep[key] {
			delete(l.written, key)
			continue
		}
		b = appendEndedNote(b, key, n)
	}
	l.mu.Unlock()
	if l.f != nil {
		_ = l.f.Close()
		l.f = nil
	}
	tmp := l.path + ".new"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(b); err == nil {
		err = testEndedSync(f)
	}
	if err == nil {
		err = os.Rename(tmp, l.path)
	}
	if err == nil {
		err = syncSpoolDir(filepath.Dir(l.path))
	}
	if err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	l.f, l.size = f, int64(len(b))
	return nil
}

// stop writes what waits. The service stops in order: its mount is gone, so no
// program goes on.
func (l *endedLog) stop() {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.stopped = true
	l.mu.Unlock()
	l.flush(true)
	l.flushMu.Lock()
	defer l.flushMu.Unlock()
	if l.f != nil {
		_ = l.f.Close()
		l.f = nil
	}
}

// load reads the notes of the run before. A line with a wrong checksum ends the
// reading: it was not whole when the machine stopped.
func (l *endedLog) load() {
	raw, err := os.ReadFile(l.path)
	if err != nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for ; len(raw) >= endedNoteSize; raw = raw[endedNoteSize:] {
		line := raw[:endedNoteSize]
		if crc32.Checksum(line[:endedNoteSize-4], castagnoli) != binary.LittleEndian.Uint32(line[endedNoteSize-4:]) {
			return
		}
		l.written[binary.LittleEndian.Uint64(line)] = endedNote{
			seq: binary.LittleEndian.Uint64(line[8:]), date: int64(binary.LittleEndian.Uint64(line[16:])), atOnce: true}
	}
}

// of returns the note of a save.
func (l *endedLog) of(spoolFile string) (endedNote, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n, ok := l.written[endedKey(spoolFile)]
	return n, ok
}

// liveSaves names the saves that wait for their upload.
func (s *SpoolStore) liveSaves() map[uint64]bool {
	out := make(map[uint64]bool)
	for _, e := range s.index.Snapshot() {
		out[endedKey(e.spoolFile)] = true
	}
	return out
}

// recordSeqOf returns the number of the record on a local copy, 0 without one.
func recordSeqOf(spoolFile string) uint64 {
	f, err := os.Open(spoolFile)
	if err != nil {
		return 0
	}
	defer f.Close()
	rec, _, _, err := readSpoolRecord(f)
	if err != nil {
		return 0
	}
	return rec.Seq
}

// applyNotedDate gives a closed local copy the date of its note, after a stop
// of the machine that came before the disk had that date.
func (s *SpoolStore) applyNotedDate(spoolFile string) {
	note, ok := s.ended.of(spoolFile)
	if !ok || note.date == 0 {
		return
	}
	f, err := os.OpenFile(spoolFile, os.O_RDWR, 0)
	if err != nil {
		return
	}
	defer f.Close()
	rec, markSeq, marked, err := readSpoolRecord(f)
	if err != nil || rec.Boot == bootID() || rec.Seq != note.seq || marked && markSeq == rec.Seq {
		return // the copy has its date, or it changed after the note
	}
	if err := replacementFDSetMtime(int(f.Fd()), note.date); err != nil {
		jmlog.Warn("spool: the local copy did not take the date of its note", "file", filepath.Base(spoolFile), "error", err.Error())
	}
}
