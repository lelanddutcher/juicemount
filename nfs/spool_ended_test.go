package nfs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// otherBoot makes the next start one of the machine.
func (r *crashRig) otherBoot() { testBootID.Store(&[16]byte{0x42}) }

// wantAside: the row is set aside with a reason, and its bytes are kept.
func (r *crashRig) wantAside(what, name string, bytes int64) {
	r.t.Helper()
	row := r.row(name)
	if row.DrainState != metadata.DrainFailed || row.QualificationHold == "" {
		r.t.Fatalf("%s: %s is %s %q, not set aside", what, name, row.DrainState, row.QualificationHold)
	}
	if fi, err := os.Stat(row.SpoolFile); err != nil || fi.Size() != bytes {
		r.t.Fatalf("%s: the local copy: %v, %v, want %d bytes", what, fi, err, bytes)
	}
}

// powerCut leaves the local copies as the disk has them after `flushed` ran: a
// mark that no flush took along is gone.
func (r *crashRig) cutMark(e *SpoolEntry) {
	r.t.Helper()
	f, err := os.OpenFile(e.SpoolFilePath(), os.O_RDWR, 0)
	if err != nil {
		r.t.Fatal(err)
	}
	defer f.Close()
	if err := removeFileAttr(f, spoolOpenAttr); err != nil && !attrMissing(err) {
		r.t.Fatal(err)
	}
}

func countSyncs(t *testing.T, hook *func(*os.File) error) *int {
	n, was := 0, *hook
	*hook = func(f *os.File) error { n++; return was(f) }
	t.Cleanup(func() { *hook = was })
	return &n
}

// The worst fault of the review: a power cut in the middle of a large copy. The
// client had sent a COMMIT by itself, the copy went on, and the mark of the
// WRITEs after it was not on disk. Half a file must not count as finished.
func TestPowerCutInTheMiddleOfACopy(t *testing.T) {
	body := randomBytes(80, 8<<20)
	for _, goesOn := range []bool{false, true} {
		r := newCrashRig(t)
		e := r.create("copy.mov")
		r.write(e, 0, body[:4<<20])
		marks := countSyncs(t, &testMarkSync)
		r.commit(e) // the client's own: whole blocks, many of them
		if goesOn {
			r.write(e, 4<<20, body[4<<20:6<<20])
			r.cutMark(e)
		}
		if *marks != 0 {
			t.Fatalf("a copy paid %d flushes for its marks", *marks)
		}
		r.otherBoot()
		if report := r.start(false); report.SetAside != 1 || report.WritingResumed != 0 {
			t.Fatalf("goes on %v: %+v", goesOn, report)
		}
		size := int64(4 << 20)
		if goesOn {
			size = 6 << 20
		}
		r.wantAside("half a copy", "copy.mov", size)
		testBootID.Store(nil)
	}
}

// What a copy leaves whose program had its answer, at once after that answer.
// Each of these is finished after a power cut and after a crash without a mount.
func TestFinishedSavesAreKeptWithoutTheirClient(t *testing.T) {
	aligned, odd, small := randomBytes(81, 4<<20), randomBytes(82, 4<<20+17), randomBytes(83, 8192)
	date := time.Date(2021, 3, 4, 5, 6, 7, 89, time.UTC)
	cases := map[string]struct {
		body []byte
		end  func(r *crashRig, e *SpoolEntry) string // what the program did after its COMMIT
	}{
		"the last block is half full":  {odd, func(*crashRig, *SpoolEntry) string { return "a.mov" }},
		"smaller than an own COMMIT":   {small, func(*crashRig, *SpoolEntry) string { return "a.mov" }},
		"its own close, offline":       {aligned, func(r *crashRig, e *SpoolEntry) string { r.idle(e); return "a.mov" }},
		"a rename after the last byte": {aligned, func(r *crashRig, e *SpoolEntry) string { r.rename(e, "a.mov", "b.mov"); return "b.mov" }},
		"a date after the last byte": {aligned, func(r *crashRig, e *SpoolEntry) string {
			if done, err := e.setDate(date, true); !done || err != nil {
				t.Fatal(done, err)
			}
			r.spool.ended.flush()
			return "a.mov"
		}},
	}
	for what, c := range cases {
		for _, machine := range []bool{false, true} {
			r := newCrashRig(t)
			e := r.create("a.mov")
			r.write(e, 0, c.body)
			r.commit(e)
			name := c.end(r, e)
			if machine {
				r.otherBoot()
			}
			if report := r.start(false); report.WritingResumed != 1 || report.SetAside != 0 {
				t.Fatalf("%s, machine stopped %v: %+v", what, machine, report)
			}
			wantRow(t, r.closed(name), metadata.DrainReady, c.body)
			testBootID.Store(nil)
		}
	}
	// Without any of them it stays in doubt.
	r := newCrashRig(t)
	e := r.create("a.mov")
	r.write(e, 0, aligned)
	r.commit(e)
	r.spool.ended.flush()
	r.start(false)
	r.wantAside("nothing says that it had ended", "a.mov", int64(len(aligned)))
}

// rename is both halves of RENAME: the save's row and the folder list.
func (r *crashRig) rename(e *SpoolEntry, from, to string) {
	r.t.Helper()
	if n, _, err := r.spool.MigrateForRename(from, to); err != nil || n != 1 {
		r.t.Fatalf("migrate: %d, %v", n, err)
	}
	row := metadata.MakeEntry(to, false, e.WrittenEnd(), time.Now(), e.Inode())
	row.LocalOnly = true
	if err := r.store.Delete(from); err != nil {
		r.t.Fatal(err)
	}
	if err := r.store.Insert(row); err != nil {
		r.t.Fatal(err)
	}
}

// The save's own close counts, also when the row of that close did not reach
// the disk.
func TestTheOwnCloseIsInTheRecord(t *testing.T) {
	onServer := metadata.SpoolBase{Kind: metadata.SpoolBasePresent, Ino: 4242, MtimeNs: 1, CtimeNs: 2, Len: 3 << 20}
	for what, c := range map[string]struct {
		size    int
		base    metadata.SpoolBase
		flushes int // of a record at the close
	}{
		"whole blocks":               {4 << 20, metadata.SpoolBase{Kind: metadata.SpoolBaseAbsent}, 1},
		"into a file of the server":  {4<<20 + 5, onServer, 1},
		"its COMMIT said it already": {4<<20 + 5, metadata.SpoolBase{Kind: metadata.SpoolBaseAbsent}, 0},
	} {
		r := newCrashRig(t)
		probe := spoolBaseProbe(func(string) (metadata.SpoolBase, uint64) { return c.base, 0 })
		r.spool.baseProbe.Store(&probe)
		body := randomBytes(84, c.size)
		e := r.create("a.mov")
		r.write(e, 0, body)
		r.commit(e)
		commits := countSyncs(t, &testCommitSync)
		r.closed("a.mov")
		if *commits != c.flushes {
			t.Errorf("%s: %d records at the close, want %d", what, *commits, c.flushes)
		}
		if _, err := r.store.DB().Exec(`UPDATE spool_entries SET drain_state='writing', size=0, sha256=NULL`); err != nil {
			t.Fatal(err)
		}
		r.otherBoot()
		if report := r.start(false); report.WritingResumed != 1 {
			t.Fatalf("%s: report %+v", what, report)
		}
		wantRow(t, r.closed("a.mov"), metadata.DrainReady, body)
		testBootID.Store(nil)
	}
}

// A program that asks for a COMMIT in the middle and goes on. The word "it had
// ended" is on the disk by then, so the mark of the next WRITE is flushed before
// its bytes are taken: once, because the save's later COMMITs say no such word.
func TestASaveThatGoesOnTakesItsEndBack(t *testing.T) {
	body := randomBytes(85, 900_000)
	for what, end := range map[string]func(r *crashRig, e *SpoolEntry){
		"the record says it": func(*crashRig, *SpoolEntry) {},
		"a note says it":     func(r *crashRig, e *SpoolEntry) { r.dated(e) },
	} {
		r := newCrashRig(t)
		first := int64(100_001)
		if what == "a note says it" {
			body, first = randomBytes(86, 8<<20), 4<<20
		}
		e := r.create("render.mov")
		r.write(e, 0, body[:first])
		marks := countSyncs(t, &testMarkSync)
		r.commit(e)
		end(r, e)
		r.write(e, first, body[first:first+1000])
		if *marks != 1 {
			t.Fatalf("%s: %d flushes for the mark of the first WRITE after the end", what, *marks)
		}
		r.write(e, first+1000, body[first+1000:first+2000])
		r.commit(e)
		r.write(e, first+2000, body[first+2000:first+3000])
		if *marks != 1 {
			t.Fatalf("%s: %d flushes for marks, want one in a save", what, *marks)
		}
		r.commit(e)
		r.spool.ended.flush()
		r.otherBoot()
		if report := r.start(false); report.SetAside != 1 {
			t.Fatalf("%s: %+v", what, report)
		}
		testBootID.Store(nil)
	}
}

// If neither the mark nor the removal of the old record works, or the flush of a
// mark fails, the WRITE fails: its bytes would stand behind a false proof.
func TestWriteFailsWhenItsMarkCannotBeKept(t *testing.T) {
	r := newCrashRig(t)
	e := r.create("a.txt")
	r.write(e, 0, []byte("the first half"))
	r.commit(e)
	was := testMarkSync
	defer func() { testMarkSync = was }()
	testMarkSync = func(*os.File) error { return errors.New("the disk is full") }
	if n, err := e.WriteAt([]byte("the second half"), 14); err == nil || n != 0 {
		t.Fatalf("WRITE: %d, %v", n, err)
	}
	if e.WrittenEnd() != 14 {
		t.Fatalf("the save is %d bytes long after a WRITE that failed", e.WrittenEnd())
	}
	testMarkSync = was
	r.write(e, 14, []byte("the second half"))
	if raw, err := getFileAttr(e.file, spoolOpenAttr); err != nil || len(raw) == 0 {
		t.Fatalf("no mark after the WRITE that worked: %v", err)
	}
}

// A COMMIT that failed leaves its record on the local copy. The program got the
// error and goes on; the save has not ended.
func TestFailedCommitDoesNotEndTheSave(t *testing.T) {
	body := randomBytes(87, 3<<20+5)
	for _, more := range []bool{false, true} {
		r := newCrashRig(t)
		e := r.create("a.mov")
		r.write(e, 0, body[:1<<20])
		r.commit(e)
		r.write(e, 1<<20, body[1<<20:2<<20+5])
		was := testCommitSync
		testCommitSync = func(*os.File) error { return errors.New("the disk is full") }
		err := e.Sync()
		testCommitSync = was
		if err == nil {
			t.Fatal("the COMMIT must fail")
		}
		if more {
			r.write(e, 2<<20+5, body[2<<20+5:])
		}
		size := e.WrittenEnd()
		if report := r.start(false); report.SetAside != 1 {
			t.Fatalf("more=%v: %+v", more, report)
		}
		r.wantAside("after a failed COMMIT", "a.mov", size)
	}
}

// After a crash with its mount there the client first repeats the COMMIT that
// had no answer. It brings no byte: the save is as unfinished as before.
func TestCommitSentAgainDoesNotEndTheSave(t *testing.T) {
	body := randomBytes(88, 2<<20)
	begin := func() (*crashRig, *SpoolEntry) {
		r := newCrashRig(t)
		e := r.create("render.mov")
		r.write(e, 0, body[:1<<20])
		r.commit(e)
		r.write(e, 1<<20, body[1<<20:])
		r.start(true)
		again, ok := r.spool.LookupActive("render.mov")
		if !ok {
			t.Fatal("not open")
		}
		r.commit(again)
		return r, again
	}
	r, again := begin()
	r.store.NoteClientRequest()
	again.lastWrite.Store(time.Now().Add(-time.Hour))
	if again.finalizeIfIdle(time.Nanosecond) {
		t.Fatal("half a save closed after the COMMIT that was sent again")
	}
	r.write(again, 1<<20, body[1<<20:])
	r.commit(again)
	wantRow(t, r.closed("render.mov"), metadata.DrainReady, body)

	for _, machine := range []bool{false, true} { // a second stop before the WRITEs
		r, _ = begin()
		if machine {
			r.otherBoot()
		}
		if report := r.start(false); report.SetAside != 1 {
			t.Fatalf("machine=%v: %+v", machine, report)
		}
		testBootID.Store(nil)
	}

	// A change of the size does not end it either, also when it leaves only
	// bytes that an earlier COMMIT covered.
	r = newCrashRig(t)
	e := r.create("render.mov")
	r.write(e, 0, body[:1<<20-4096])
	r.commit(e)
	r.write(e, 1<<20-4096, body[1<<20-4096:1<<20])
	r.commit(e)
	r.write(e, 1<<20, body[1<<20:])
	r.start(true)
	again, _ = r.spool.LookupActive("render.mov")
	if err := again.Truncate(1<<20 - 4096); err != nil {
		t.Fatal(err)
	}
	if report := r.start(false); report.SetAside != 1 {
		t.Fatalf("after a change of the size: %+v", report)
	}
	r.wantAside("after a change of the size", "render.mov", 1<<20-4096)
	if hold := r.row("render.mov").QualificationHold; hold != savedNotFinished {
		t.Fatalf("the person is told %q", hold)
	}
}

// A file with a hole, or one that was made longer without bytes, is finished
// when its program ended.
func TestFileWithAHoleIsNotForgotten(t *testing.T) {
	piece := randomBytes(89, 4096)
	whole := make([]byte, 1<<20+4096)
	copy(whole, piece)
	copy(whole[1<<20:], piece)
	sparse := func(r *crashRig) {
		e := r.create("disk.img")
		r.write(e, 0, piece)
		r.write(e, 1<<20, piece)
		r.commit(e)
	}
	// Its mount is there: it closes when the client is back and had nothing to send.
	r := newCrashRig(t)
	sparse(r)
	r.start(true)
	again, _ := r.spool.LookupActive("disk.img")
	reopenedBusyLimitForTest.Store(int64(100 * time.Millisecond))
	defer reopenedBusyLimitForTest.Store(0)
	time.Sleep(150 * time.Millisecond)
	if again.finalizeIfIdle(time.Nanosecond) {
		t.Fatal("it closed before its client was back")
	}
	r.store.NoteClientRequest()
	if again.finalizeIfIdle(time.Nanosecond) {
		t.Fatal("it closed at the first word of its client")
	}
	time.Sleep(150 * time.Millisecond)
	if !again.finalizeIfIdle(time.Nanosecond) {
		t.Fatal("it never closes")
	}
	wantRow(t, r.row("disk.img"), metadata.DrainReady, whole)

	// Its mount is gone: its date says that it had ended; without one it is in doubt.
	for _, dated := range []bool{true, false} {
		r := newCrashRig(t)
		sparse(r)
		if e, _ := r.spool.LookupActive("disk.img"); dated {
			_, _ = e.setDate(time.Now(), true)
		}
		r.spool.ended.flush()
		report := r.start(false)
		if resumed := report.WritingResumed == 1; resumed != dated {
			t.Fatalf("dated=%v: %+v", dated, report)
		}
		if dated {
			wantRow(t, r.closed("disk.img"), metadata.DrainReady, whole)
		}
	}

	// ftruncate after the bytes: every byte is known.
	r = newCrashRig(t)
	e := r.create("grown.img")
	r.write(e, 0, piece)
	if err := e.Truncate(1 << 20); err != nil {
		t.Fatal(err)
	}
	r.commit(e)
	r.dated(e)
	if report := r.start(false); report.WritingResumed != 1 {
		t.Fatalf("report %+v", report)
	}
	wantRow(t, r.closed("grown.img"), metadata.DrainReady, append(append([]byte{}, piece...), make([]byte, 1<<20-4096)...))

	// ftruncate first, then bytes: what is reserved is not written. The odd size
	// says nothing about the last byte.
	r = newCrashRig(t)
	e = r.create("reserved.mov")
	if err := e.Truncate(3<<20 + 7); err != nil {
		t.Fatal(err)
	}
	r.write(e, 0, randomBytes(90, 1<<20))
	r.commit(e)
	if report := r.start(false); report.SetAside != 1 {
		t.Fatalf("a third of a file counts as all of it: %+v", report)
	}
}

// Saves into a file of the server need more than a COMMIT that was asked for,
// after every stop that takes the client away.
func TestSaveIntoAServerFileNeedsItsEnd(t *testing.T) {
	onServer := metadata.SpoolBase{Kind: metadata.SpoolBasePresent, Ino: 4242, MtimeNs: 1, CtimeNs: 2, Len: 3 << 20}
	body := randomBytes(91, 1<<20+3)
	for _, dated := range []bool{false, true} {
		r := newCrashRig(t)
		probe := spoolBaseProbe(func(string) (metadata.SpoolBase, uint64) { return onServer, 0 })
		r.spool.baseProbe.Store(&probe)
		e := r.create("edit.prproj")
		r.write(e, 0, body)
		r.commit(e)
		if dated {
			_, _ = e.setDate(time.Now(), true)
			r.spool.ended.flush()
		}
		if report := r.start(false); report.SetAside == 1 == dated {
			t.Fatalf("dated=%v: %+v", dated, report)
		}
	}
	// The same when a WRITE that asks to be safe itself came before the COMMIT.
	s := newCrashRig(t)
	there := spoolBaseProbe(func(string) (metadata.SpoolBase, uint64) { return onServer, 0 })
	s.spool.baseProbe.Store(&there)
	w := s.create("edit.prproj")
	s.write(w, 0, body[:8192])
	if err := w.SyncWrite(); err != nil {
		t.Fatal(err)
	}
	s.commit(w)
	s.spool.ended.flush()
	if report := s.start(false); report.SetAside != 1 {
		t.Fatalf("a stable WRITE and a COMMIT: %+v", report)
	}
	// Over an empty file there is nothing to lose. A CREATE that was told to come
	// later leaves one, when the client sends it again after the upload.
	r := newCrashRig(t)
	empty := onServer
	empty.Len = 0
	probe := spoolBaseProbe(func(string) (metadata.SpoolBase, uint64) { return empty, 0 })
	r.spool.baseProbe.Store(&probe)
	e := r.create("new.txt")
	r.write(e, 0, body)
	r.commit(e)
	if report := r.start(false); report.WritingResumed != 1 {
		t.Fatalf("over an empty file: %+v", report)
	}
}

// A file that was only created can be a copy that was about to begin, also when
// its program dated it first and then waits for what it copies.
func TestCreatedFileWithoutItsClient(t *testing.T) {
	for what, c := range map[string]struct {
		then     func(r *crashRig, e *SpoolEntry)
		finished bool
	}{
		"created only":         {func(*crashRig, *SpoolEntry) {}, false},
		"dated":                {func(r *crashRig, e *SpoolEntry) { r.dated(e) }, false},
		"a COMMIT, then dated": {func(r *crashRig, e *SpoolEntry) { r.commit(e); r.dated(e) }, false},
		"dated, its own close": {func(r *crashRig, e *SpoolEntry) { r.dated(e); r.idle(e) }, true},
	} {
		r := newCrashRig(t)
		e := r.create("touched.txt")
		c.then(r, e)
		date := e.ModTime()
		if report := r.start(false); report.WritingResumed == 1 != c.finished {
			t.Fatalf("%s: %+v", what, report)
		}
		if !c.finished {
			r.wantAside(what, "touched.txt", 0)
			continue
		}
		if again, _ := r.spool.LookupActive("touched.txt"); !again.ModTime().Equal(date) {
			t.Fatalf("%s: the date is %v, want %v", what, again.ModTime(), date)
		}
		wantRow(t, r.closed("touched.txt"), metadata.DrainReady, nil)
	}
}

// The source of a large copy stands still after a COMMIT that the client sent by
// itself. However long that is, silence is no end.
func TestPauseOfALargeCopy(t *testing.T) {
	r := newCrashRig(t)
	e := r.create("copy.mov")
	r.write(e, 0, randomBytes(102, 4<<20))
	r.commit(e)
	time.Sleep(1500 * time.Millisecond)
	if report := r.start(false); report.SetAside != 1 {
		t.Fatalf("half a copy counts as finished: %+v", report)
	}
	r.wantAside("a pause", "copy.mov", 4<<20)
}

// A program that writes slowly: the system flushes its file between two writes, and
// that COMMIT looks like the program's. The next WRITE shows that it was not, and
// from then on no COMMIT of this save counts as its end. That holds after a crash
// with a mount that is still there, too.
func TestASlowProgramIsWrongAtMostOnce(t *testing.T) {
	body := randomBytes(114, 700_003)
	at := func(i int) int64 { return int64(i) * 100_001 }
	for what, c := range map[string]struct {
		first func(e *SpoolEntry) error
		crash bool // between the second and the third part
	}{
		"a COMMIT":                 {(*SpoolEntry).Sync, false},
		"a WRITE and its COMMIT":   {func(e *SpoolEntry) error { return errors.Join(e.SyncWrite(), e.Sync()) }, false},
		"a crash, the mount stays": {(*SpoolEntry).Sync, true},
	} {
		r := newCrashRig(t)
		e := r.create("render.mov")
		r.write(e, 0, body[:at(1)])
		if what == "a WRITE and its COMMIT" { // whole blocks: only the COMMIT looks like an end
			at = func(i int) int64 { return int64(i) * 131_072 }
			if err := e.Truncate(0); err != nil {
				t.Fatal(err)
			}
			e.rec = recordState{size: -1}
			r.write(e, 0, body[:at(1)])
		}
		if err := c.first(e); err != nil {
			t.Fatal(err)
		}
		r.write(e, at(1), body[at(1):at(2)])
		r.commit(e)
		if c.crash {
			r.start(true)
			e, _ = r.spool.LookupActive("render.mov")
			r.write(e, at(2), body[at(2):at(3)])
			r.commit(e)
		}
		size := e.WrittenEnd()
		if report := r.start(false); report.SetAside != 1 {
			t.Fatalf("%s: part of a file counts as all of it: %+v", what, report)
		}
		r.wantAside(what, "render.mov", size)
	}
}

// What ordinary programs send, each with a stop at once after its last answer.
// Only a program that goes on after a COMMIT is in doubt.
func TestOrdinaryProgramsAreFinished(t *testing.T) {
	odd := randomBytes(115, 2<<20+77)
	small := randomBytes(116, 16<<10)
	write := func(r *crashRig, e *SpoolEntry, p []byte) {
		for off := 0; off < len(p); off += 1 << 20 { // the client commits large files in steps
			r.write(e, int64(off), p[off:min(len(p), off+1<<20)])
			if off > 0 {
				r.commit(e)
			}
		}
		if len(p) <= 1<<20 {
			r.commit(e)
		}
	}
	for what, c := range map[string]struct {
		run      func(r *crashRig, p []byte) string // the name at the end
		finished bool
	}{
		"cp":             {func(r *crashRig, p []byte) string { write(r, r.create("a"), p); return "a" }, true},
		"Finder, cp -p":  {func(r *crashRig, p []byte) string { e := r.create("a"); write(r, e, p); r.dated(e); return "a" }, true},
		"tar, date last": {func(r *crashRig, p []byte) string { e := r.create("a"); write(r, e, p); r.dated(e); return "a" }, true},
		"rsync": {func(r *crashRig, p []byte) string {
			e := r.create(".a.x1")
			write(r, e, p)
			r.dated(e)
			r.rename(e, ".a.x1", "a")
			return "a"
		}, true},
		"TextEdit, a save by rename": {func(r *crashRig, p []byte) string {
			e := r.create("a.sb-1")
			write(r, e, p)
			r.rename(e, "a.sb-1", "a")
			return "a"
		}, true},
		"fsync at the end, then close": {func(r *crashRig, p []byte) string {
			e := r.create("a")
			write(r, e, p)
			r.commit(e)
			return "a"
		}, true},
		"a log with an fsync for each line": {func(r *crashRig, p []byte) string {
			e := r.create("a")
			for off := 0; off < 5*101; off += 101 {
				r.write(e, int64(off), p[off:off+101])
				r.commit(e)
			}
			return "a"
		}, false},
	} {
		for _, body := range [][]byte{odd, small} {
			r := newCrashRig(t)
			name := c.run(r, body)
			r.start(false)
			if _, open := r.spool.LookupActive(name); open != c.finished {
				t.Errorf("%s, %d bytes: counts as finished %v, want %v", what, len(body), open, c.finished)
			}
		}
	}
}

// A date that comes while bytes wait for their COMMIT is no end: those bytes are
// on no disk yet.
func TestADateBeforeTheLastCommitIsNoEnd(t *testing.T) {
	r := newCrashRig(t)
	e := r.create("a.mov")
	r.write(e, 0, randomBytes(117, 1<<20))
	r.commit(e)
	r.write(e, 1<<20, randomBytes(118, 1<<20))
	r.dated(e)
	if _, noted := r.spool.ended.of(e.SpoolFilePath()); noted {
		t.Fatal("the date counts as the end of a save with bytes that no COMMIT covers")
	}
	r.cutMark(e) // the power went, and the disk did not have the mark
	r.otherBoot()
	if report := r.start(false); report.SetAside != 1 {
		t.Fatalf("%+v", report)
	}
}

// Offline a save stays open, and the word that it had ended is written once: not at
// each pass, and not at all when its COMMIT said it.
func TestTheWordOfItsCloseIsWrittenOnce(t *testing.T) {
	for what, c := range map[string]struct {
		body   []byte
		reopen bool // it was closed, and opened again without a new byte
		want   int
	}{
		"its COMMIT said it": {randomBytes(119, 5001), false, 0},
		"whole blocks":       {randomBytes(120, 2<<20), false, 1},
		"opened again":       {randomBytes(121, 2<<20), true, 1},
	} {
		r := newCrashRig(t)
		e := r.create("a.mov")
		r.write(e, 0, c.body)
		r.commit(e)
		if c.reopen {
			r.closed("a.mov")
			again, err := r.spool.OpenWrite("a.mov")
			if err != nil {
				t.Fatal(err)
			}
			again.ReleaseHandle()
			e = again
		}
		n, plain := countSyncs(t, &testCommitSync), countSyncs(t, &testPlainSync)
		for pass := 0; pass < 4; pass++ {
			r.idle(e)
		}
		if got := *n + *plain; got != c.want {
			t.Errorf("%s: %d flushes in four passes, want %d", what, got, c.want)
		}
	}
}

// A COMMIT before a WRITE that was told to come later is for the WRITEs that had
// their answer. The one after
// the last WRITE still means the end, and the save pays no flush for a mark.
func TestCommitBeforeALateWriteDoesNotEndTheSave(t *testing.T) {
	body := randomBytes(103, 180_244)
	for _, all := range []bool{false, true} {
		r := newCrashRig(t)
		marks := countSyncs(t, &testMarkSync)
		e := r.create("copy.mov")
		r.write(e, 0, body[:128<<10])
		e.awaitWrite(1, &byteRange{128 << 10, 180_244}, time.Now().Add(refusedWriteGap))
		r.commit(e)
		if all {
			r.write(e, 128<<10, body[128<<10:])
			e.writeArrived(1, &byteRange{128 << 10, 180_244})
			r.commit(e)
		}
		if *marks != 0 {
			t.Errorf("%d flushes for marks", *marks)
		}
		if report := r.start(false); report.WritingResumed == 1 != all {
			t.Fatalf("all=%v: %+v", all, report)
		}
		if all {
			wantRow(t, r.closed("copy.mov"), metadata.DrainReady, body)
		}
	}
}

// Dates cost one flush together, and a power cut after it keeps each of them, of
// a save that is open and of one that waits for its upload.
func TestDatesShareOneFlush(t *testing.T) {
	r := newCrashRig(t)
	date := func(i int) time.Time { return time.Unix(1600000000+int64(i), int64(i)*1001) }
	names := []string{"a.jpg", "b.jpg", "c.jpg", "d.jpg"}
	bodies := map[string][]byte{}
	commits, notes := countSyncs(t, &testCommitSync), countSyncs(t, &testEndedSync)
	for i, name := range names {
		bodies[name] = randomBytes(int64(100+i), 20_001)
		e := r.create(name)
		r.write(e, 0, bodies[name])
		r.commit(e)
		if i == 0 {
			r.closed(name)
		}
		if done, err := e.setDate(date(i), false); !done || err != nil {
			t.Fatal(done, err)
		}
	}
	r.spool.ended.flush()
	if *notes != 1 || *commits != len(names) {
		t.Fatalf("%d flushes for the dates, %d for the bytes", *notes, *commits)
	}
	// The disk has the date of the last COMMIT: cut.
	for _, name := range names {
		old := time.Unix(1, 0)
		if err := os.Chtimes(r.row(name).SpoolFile, old, old); err != nil {
			t.Fatal(err)
		}
	}
	r.otherBoot()
	r.start(false)
	for i, name := range names {
		e, ok := r.spool.LookupActive(name)
		if !ok || !e.ModTime().Equal(date(i)) {
			t.Fatalf("%s: %v, want %v", name, e, date(i))
		}
		if fi, err := os.Stat(e.spoolFile); err != nil || !fi.ModTime().Equal(date(i)) {
			t.Fatalf("%s: the local copy is dated %v, %v", name, fi.ModTime(), err)
		}
		if i > 0 {
			wantRow(t, r.closed(name), metadata.DrainReady, bodies[name])
		}
	}
}

// The goroutine of the log writes by itself, not oftener than once a second, and
// an orderly stop writes the rest.
func TestNotesAreWrittenInTheBackground(t *testing.T) {
	r := newCrashRig(t)
	notes := countSyncs(t, &testEndedSync)
	set := func(name string) {
		e := r.create(name)
		r.write(e, 0, []byte(name))
		r.commit(e)
		_, _ = e.setDate(time.Unix(1600000000, 0), true)
	}
	set("a")
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		r.spool.ended.flushMu.Lock()
		n := *notes
		r.spool.ended.flushMu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(end) {
			t.Fatal("no note was written")
		}
	}
	set("b")
	r.spool.ended.stop()
	fresh := newEndedLog(r.spool.root, r.spool.liveSaves)
	fresh.load()
	for _, name := range []string{"a", "b"} {
		if _, ok := fresh.of(r.row(name).SpoolFile); !ok {
			t.Errorf("no note of %s", name)
		}
	}
	// A line that was cut ends the reading and spoils nothing.
	raw, _ := os.ReadFile(filepath.Join(r.spool.root, endedLogName))
	if err := os.WriteFile(filepath.Join(r.spool.root, endedLogName), raw[:len(raw)-3], 0o600); err != nil {
		t.Fatal(err)
	}
	torn := newEndedLog(r.spool.root, r.spool.liveSaves)
	torn.load()
	if len(torn.written) != len(fresh.written)-1 {
		t.Fatalf("%d notes of a torn file, want %d", len(torn.written), len(fresh.written)-1)
	}
}

// The notes are flushed at most once a second, also when nothing waits in between
// and the next note starts anew.
func TestNotesAreFlushedOnceASecond(t *testing.T) {
	r := newCrashRig(t)
	var mu sync.Mutex
	var ends []time.Time
	was := testEndedSync
	testEndedSync = func(f *os.File) error {
		err := was(f)
		mu.Lock()
		ends = append(ends, time.Now())
		mu.Unlock()
		return err
	}
	t.Cleanup(func() { r.spool.ended.stop(); testEndedSync = was })
	for i, start := 0, time.Now(); time.Since(start) < 2500*time.Millisecond; i++ {
		name := fmt.Sprintf("a%03d.jpg", i)
		e := r.create(name)
		r.write(e, 0, []byte(name))
		r.commit(e)
		if done, err := e.setDate(time.Unix(1600000000, 0), true); !done || err != nil {
			t.Fatal(done, err)
		}
		time.Sleep(300 * time.Millisecond) // longer than the first notes wait
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ends) < 2 {
		t.Fatalf("%d flushes: this test needs two", len(ends))
	}
	for i := 1; i < len(ends); i++ {
		if gap := ends[i].Sub(ends[i-1]); gap < endedNoteEvery-20*time.Millisecond {
			t.Errorf("two flushes %v apart", gap)
		}
	}
}

// A row without a local copy: the bytes of a save were removed by something else,
// and the person hears of it. Only a CREATE that the crash cut in two leaves
// nothing behind.
func TestRowWithoutItsLocalCopy(t *testing.T) {
	for _, inside := range []bool{false, true} {
		r := newCrashRig(t)
		e := r.create("a.mov")
		if !inside {
			r.write(e, 0, randomBytes(92, 1<<20))
			r.commit(e)
		}
		if err := os.Remove(e.SpoolFilePath()); err != nil {
			t.Fatal(err)
		}
		r.inside = map[bool]string{true: "a.mov"}[inside]
		report := r.start(false)
		rows, err := r.spool.Meta().ListAll()
		if err != nil {
			t.Fatal(err)
		}
		if inside && len(rows) != 0 || !inside && (report.SetAside != 1 || len(rows) != 1) {
			t.Fatalf("inside CREATE %v: %+v, %d rows", inside, report, len(rows))
		}
	}
}

// The client stays busy with one file for longer than reopenedBusyLimit: the
// saves that were whole do not wait for it any longer.
func TestReopenedSavesDoNotWaitForEver(t *testing.T) {
	r := newCrashRig(t)
	body := randomBytes(93, 5000)
	e := r.create("a.mov")
	r.write(e, 0, body)
	r.commit(e)
	r.start(true)
	reopenedQuietForTest.Store(int64(time.Hour))
	reopenedBusyLimitForTest.Store(int64(200 * time.Millisecond))
	defer reopenedBusyLimitForTest.Store(0)
	r.store.NoteClientRequest()
	again, _ := r.spool.LookupActive("a.mov")
	again.mu.Lock()
	again.noteReopenedBusy()
	again.mu.Unlock()
	again.lastWrite.Store(time.Now().Add(-time.Hour))
	if again.finalizeIfIdle(time.Nanosecond) {
		t.Fatal("it closed while the client was busy")
	}
	time.Sleep(250 * time.Millisecond)
	if !again.finalizeIfIdle(time.Nanosecond) {
		t.Fatal("it waits for ever")
	}
}

// A record names more bytes than the local copy has: something cut the copy.
func TestRecordOfMoreThanTheCopyHas(t *testing.T) {
	r := newCrashRig(t)
	e := r.create("a.txt")
	r.write(e, 0, randomBytes(94, 5000))
	r.commit(e)
	if err := os.Truncate(e.SpoolFilePath(), 4000); err != nil {
		t.Fatal(err)
	}
	r.start(true)
	r.wantAside("a copy that was cut", "a.txt", 4000)
}

// A power cut can take the row of a new save, and its line in the folder list:
// the database answers before its log is on disk. The local copy brings both
// back. A row that was removed for a reason stays away.
func TestRowThatThePowerTook(t *testing.T) {
	body := randomBytes(95, 50_001)
	for what, c := range map[string]struct {
		lose string
		back bool
	}{
		"row and line":        {`DELETE FROM spool_entries WHERE nfs_path='new.mov'; DELETE FROM entries WHERE path='new.mov'; UPDATE sqlite_sequence SET seq=1 WHERE name='spool_entries'`, true},
		"only the line":       {`DELETE FROM entries WHERE path='new.mov'`, true},
		"the row was removed": {`DELETE FROM spool_entries WHERE nfs_path='new.mov'; DELETE FROM entries WHERE path='new.mov'`, false},
	} {
		r := newCrashRig(t)
		first := r.create("old.mov")
		r.write(first, 0, body[:100])
		r.commit(first)
		r.closed("old.mov")
		e := r.create("new.mov")
		inode := e.Inode()
		r.write(e, 0, body)
		r.commit(e)
		if _, err := r.store.DB().Exec(c.lose); err != nil {
			t.Fatal(err)
		}
		r.otherBoot()
		report := r.start(false)
		again, ok := r.spool.LookupActive("new.mov")
		if ok != c.back {
			t.Fatalf("%s: open again %v, %+v", what, ok, report)
		}
		if !c.back {
			if report.SetAside != 1 {
				t.Fatalf("%s: the local copy is not listed: %+v", what, report)
			}
			continue
		}
		line := r.store.LookupByPath("new.mov")
		if line == nil || line.Inode != inode || again.Inode() != inode || !line.LocalOnly {
			t.Fatalf("%s: the line is %+v", what, line)
		}
		wantRow(t, r.closed("new.mov"), metadata.DrainReady, body)
		testBootID.Store(nil)
	}
}

// A line of the log that the power cut in two, or that has other bytes, is no
// proof, and neither is what follows it.
func TestNoteWithWrongBytesIsNoNote(t *testing.T) {
	r := newCrashRig(t)
	for _, name := range []string{"a.mov", "b.mov", "c.mov"} {
		e := r.create(name)
		r.write(e, 0, randomBytes(97, 1<<20))
		r.commit(e)
		r.dated(e)
	}
	raw, err := os.ReadFile(r.spool.ended.path)
	if err != nil || len(raw) != 3*endedNoteSize {
		t.Fatalf("the log has %d bytes, %v", len(raw), err)
	}
	raw[endedNoteSize+17] ^= 1 // a byte of the date of the second line
	if err := os.WriteFile(r.spool.ended.path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if report := r.start(false); report.WritingResumed != 1 || report.SetAside != 2 {
		t.Fatalf("report %+v", report)
	}
}

// If the local copy does not take a new record, the old one goes: after a crash
// it would say that the save is what it was before.
func TestARecordThatCannotBeRenewedIsRemoved(t *testing.T) {
	r := newCrashRig(t)
	e := r.create("render.mov")
	r.write(e, 0, randomBytes(98, 100_001))
	r.commit(e)
	r.write(e, 100_001, randomBytes(99, 100_000))
	was := setFileAttr
	setFileAttr = func(*os.File, string, []byte) error { return errNoAttrsForTest }
	err := e.Sync()
	setFileAttr = was
	if err != nil {
		t.Fatalf("the bytes are on disk, so the COMMIT must work: %v", err)
	}
	if _, err := getFileAttr(e.file, spoolRecordAttr); !attrMissing(err) {
		t.Fatalf("the old record is still there (%v)", err)
	}
	if report := r.start(false); report.SetAside != 1 {
		t.Fatalf("report %+v", report)
	}
	r.wantAside("without a record", "render.mov", 200_001)
}

var errNoAttrsForTest = errors.New("no attributes here")

// A file whose size was set before its bytes, with its mount still there after
// a crash: the bytes that did not come are only reserved. It waits for them like
// a save with gaps, and it does not close at the first quiet moment.
func TestReservedSizeWaitsForItsBytes(t *testing.T) {
	r := newCrashRig(t)
	body := randomBytes(100, 3<<20)
	e := r.create("reserved.mov")
	if err := e.Truncate(int64(len(body))); err != nil {
		t.Fatal(err)
	}
	r.write(e, 0, body[:1<<20])
	r.commit(e)
	if report := r.start(true); report.WritingResumed != 1 {
		t.Fatalf("report %+v", report)
	}
	again, _ := r.spool.LookupActive("reserved.mov")
	r.store.NoteClientRequest()
	again.lastWrite.Store(time.Now().Add(-time.Hour))
	time.Sleep(2 * time.Millisecond)
	if again.finalizeIfIdle(time.Nanosecond) {
		t.Fatal("a third of a file closed as all of it")
	}
	r.write(again, 1<<20, body[1<<20:])
	r.commit(again)
	wantRow(t, r.closed("reserved.mov"), metadata.DrainReady, body)
}

// A client also sends a WRITE that asks to be safe itself, in the middle of a
// file (seen in a power-cut run: the first 128 KiB of a file of 236 KB). It says
// less than a COMMIT: a half file must not count as finished, and the COMMIT
// after the rest still means what it says.
func TestAStableWriteIsNoCommit(t *testing.T) {
	body := randomBytes(101, 236_494)
	stable := func(e *SpoolEntry) {
		if err := e.SyncWrite(); err != nil {
			t.Fatal(err)
		}
		e.MarkCommitted()
	}
	for what, c := range map[string]struct {
		size     int
		rest     func(r *crashRig, e *SpoolEntry)
		finished bool
	}{
		"the middle of a file":        {128 << 10, func(*crashRig, *SpoolEntry) {}, false},
		"the rest and a COMMIT":       {len(body), func(r *crashRig, e *SpoolEntry) { r.write(e, 128<<10, body[128<<10:]); r.commit(e) }, true},
		"a COMMIT and no other bytes": {128 << 10, func(r *crashRig, e *SpoolEntry) { r.commit(e) }, true},
		"all of a small file":         {50_001, func(*crashRig, *SpoolEntry) {}, true},
	} {
		r := newCrashRig(t)
		marks := countSyncs(t, &testMarkSync)
		e := r.create("a.mov")
		r.write(e, 0, body[:min(c.size, 128<<10)])
		stable(e)
		commits := countSyncs(t, &testCommitSync)
		c.rest(r, e)
		r.spool.ended.flush()
		if c.size == 128<<10 && *commits != 0 {
			t.Errorf("%s: the COMMIT without new bytes paid %d flushes for a record", what, *commits)
		}
		if *marks != 0 {
			t.Errorf("%s: %d flushes for marks", what, *marks)
		}
		r.otherBoot()
		if report := r.start(false); report.WritingResumed == 1 != c.finished {
			t.Fatalf("%s: %+v", what, report)
		}
		if c.finished {
			wantRow(t, r.closed("a.mov"), metadata.DrainReady, body[:c.size])
		}
		testBootID.Store(nil)
	}
}

// softStart is start, but a start that fails is returned: then the app does not
// mount the volume.
func (r *crashRig) softStart() (report RecoveryReport, err error) {
	r.t.Helper()
	r.failed = &err
	defer func() { r.failed = nil }()
	report = r.start(false)
	return report, err
}

// loseRows is what a power cut leaves: the database has no row above number last,
// and no line of these names in the folder list. It gives the numbers again.
func (r *crashRig) loseRows(last int64, names ...string) {
	r.t.Helper()
	db := r.store.DB()
	if _, err := db.Exec(`DELETE FROM spool_entries WHERE id>?`, last); err != nil {
		r.t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE sqlite_sequence SET seq=? WHERE name='spool_entries'`, last); err != nil {
		r.t.Fatal(err)
	}
	for _, name := range names {
		if _, err := db.Exec(`DELETE FROM entries WHERE path=?`, name); err != nil {
			r.t.Fatal(err)
		}
	}
}

// aside returns the list of files that the person sees without a row, by local copy.
func (r *crashRig) aside() map[string]metadata.SetAsideFile {
	r.t.Helper()
	files, err := r.spool.Meta().ListSetAsideFiles(100)
	if err != nil {
		r.t.Fatal(err)
	}
	out := map[string]metadata.SetAsideFile{}
	for _, f := range files {
		out[f.File] = f
	}
	return out
}

func recordOf(t *testing.T, file string) *spoolRecord {
	t.Helper()
	f, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rec, _, _, err := readSpoolRecord(f)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

// The row that is made again can get a lower number than the lost one: another
// save was lost with it, which has no record. The local copy must not count as
// lost again at the next start, whatever became of its row.
func TestLostRowIsMadeAgainOnce(t *testing.T) {
	for what, body := range map[string][]byte{"in doubt": randomBytes(110, 2<<20), "finished": randomBytes(111, 50_001)} {
		r := newCrashRig(t)
		first := r.create("old.mov")
		r.write(first, 0, body[:100])
		r.commit(first)
		last := r.closed("old.mov").ID
		r.create("flight.mov") // no COMMIT yet, so no record
		e := r.create("new.mov")
		r.write(e, 0, body)
		r.commit(e)
		lost := r.row("new.mov").ID
		r.loseRows(last, "new.mov", "flight.mov")
		r.otherBoot()
		for start := 1; start <= 4; start++ {
			report, err := r.softStart()
			if err != nil {
				t.Fatalf("%s, start %d fails: %v", what, start, err)
			}
			rows, _ := r.spool.Meta().ListAll()
			n := 0
			for _, row := range rows {
				if row.NFSPath == "new.mov" {
					n++
					if row.ID >= lost {
						t.Fatalf("%s: row %d, the lost one was %d: this test needs a lower one", what, row.ID, lost)
					}
				}
			}
			if n != 1 {
				t.Fatalf("%s, start %d: %d rows of the save, %+v", what, start, n, report)
			}
			row := r.row("new.mov")
			switch {
			case what == "in doubt":
				r.wantAside(what, "new.mov", int64(len(body)))
			case start == 1:
				if rec := recordOf(t, row.SpoolFile); rec.RowID != row.ID {
					t.Fatalf("the record names row %d, the row is %d", rec.RowID, row.ID)
				}
				wantRow(t, r.closed("new.mov"), metadata.DrainReady, body)
			case start == 2: // uploaded, and the service dies before it removes the local copy
				if _, err := r.store.DB().Exec(`UPDATE spool_entries SET drain_state='done' WHERE id=?`, row.ID); err != nil {
					t.Fatal(err)
				}
			}
		}
		testBootID.Store(nil)
	}
}

// Which lost copies get a row again, and what the person sees of the others.
func TestWhichLostCopyComesBack(t *testing.T) {
	body, newer := randomBytes(112, 30_001), randomBytes(113, 40_001)
	save := func(r *crashRig, name string, p []byte) *SpoolEntry {
		e := r.create(name)
		r.write(e, 0, p)
		r.commit(e)
		return e
	}

	// Two copies of one name: the later save wins, the other one is listed.
	r := newCrashRig(t)
	old := save(r, "a.mov", body)
	if ok, err := r.spool.Meta().MarkFailed(old.ID(), "test"); !ok || err != nil {
		t.Fatal(ok, err)
	}
	r.spool.index.Delete("a.mov")
	time.Sleep(time.Millisecond) // the local copies are named by the clock
	e, err := r.spool.OpenWrite("a.mov")
	if err != nil {
		t.Fatal(err)
	}
	e.SetInode(old.Inode())
	e.ReleaseHandle()
	r.write(e, 0, newer)
	r.commit(e)
	r.loseRows(0, "a.mov")
	if _, err := r.softStart(); err != nil {
		t.Fatal(err)
	}
	wantRow(t, r.closed("a.mov"), metadata.DrainReady, newer)
	if f := r.aside()[old.SpoolFilePath()]; f.Path != "a.mov" || f.Size != int64(len(body)) {
		t.Fatalf("the older copy is listed as %+v", f)
	}

	// Another file has the name now. The copy never takes its place, also not when
	// the name is free later.
	r = newCrashRig(t)
	e = save(r, "b.mov", body)
	r.loseRows(0, "b.mov")
	if err := r.store.Insert(metadata.MakeEntry("b.mov", false, 7, time.Now(), 4711)); err != nil {
		t.Fatal(err)
	}
	for start := 1; start <= 2; start++ {
		if report, err := r.softStart(); err != nil || report.WritingResumed != 0 || report.SetAside != 1 {
			t.Fatalf("start %d: %+v, %v", start, report, err)
		}
		if f := r.aside()[e.SpoolFilePath()]; f.Path != "b.mov" || !strings.Contains(f.Reason, "power") {
			t.Fatalf("the copy is listed as %+v", f)
		}
		if line := r.store.LookupByPath("b.mov"); start == 1 && (line == nil || line.Inode != 4711) {
			t.Fatalf("the other file's line is %+v", line)
		}
		if err := r.store.Delete("b.mov"); err != nil {
			t.Fatal(err)
		}
	}

	// A file with a copied record, whose name does not come from the save's name.
	r = newCrashRig(t)
	e = save(r, "c.mov", body)
	r.loseRows(0, "c.mov")
	other := filepath.Join(filepath.Dir(e.SpoolFilePath()), "0123456789abcdef-1")
	if err := os.Rename(e.SpoolFilePath(), other); err != nil {
		t.Fatal(err)
	}
	if report, err := r.softStart(); err != nil || report.WritingResumed != 0 || report.SetAside != 1 {
		t.Fatalf("%+v, %v", report, err)
	}

	// The database refuses the row: the start goes on with the next copy.
	r = newCrashRig(t)
	bad := save(r, "d.mov", body)
	save(r, "e.mov", newer)
	r.loseRows(0, "d.mov", "e.mov")
	if _, err := r.store.DB().Exec(`CREATE TRIGGER refuse BEFORE INSERT ON spool_entries WHEN NEW.nfs_path='d.mov' BEGIN SELECT RAISE(ABORT,'refused'); END`); err != nil {
		t.Fatal(err)
	}
	if report, err := r.softStart(); err != nil || report.WritingResumed != 1 || report.SetAside != 1 {
		t.Fatalf("%+v, %v", report, err)
	}
	if f := r.aside()[bad.SpoolFilePath()]; f.Path != "d.mov" {
		t.Fatalf("the refused copy is listed as %+v", f)
	}
	wantRow(t, r.closed("e.mov"), metadata.DrainReady, newer)
}

// Offline, only silence says that this copy ended: 4 of 40 MiB, with the COMMIT that
// a client sends by itself. A card reader or a disk that wakes up is silent for some
// seconds. The half file must not go up, so the whole idle time counts, not the
// short one for small and committed files.
func TestOfflinePauseIsNoEnd(t *testing.T) {
	for _, c := range []struct {
		pause time.Duration
		ended bool
	}{{6 * time.Second, false}, {29 * time.Second, false}, {31 * time.Second, true}} {
		r := newCrashRig(t)
		e := r.create("copy.mov")
		r.write(e, 0, randomBytes(302, 4<<20))
		r.commit(e)
		e.lastWrite.Store(time.Now().Add(-c.pause))
		e.endIfIdle(30 * time.Second)
		if e.rec.idleSaid != c.ended {
			t.Errorf("a pause of %v: ended=%v, want %v", c.pause, e.rec.idleSaid, c.ended)
		}
		r.otherBoot()
		if _, err := r.softStart(); err != nil {
			t.Fatal(err)
		}
		if up := r.row("copy.mov").DrainState == metadata.DrainReady || r.row("copy.mov").DrainState == metadata.DrainWriting; up != c.ended {
			t.Errorf("a pause of %v, then a power cut: the copy goes up=%v (%s)", c.pause, up, r.row("copy.mov").DrainState)
		}
		testBootID.Store(nil)
		r.spool.ended.die()
	}
}
