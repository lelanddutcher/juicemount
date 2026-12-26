package nfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"hash/crc32"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// crashRig is one Mac's state folder. start opens it as a start of the service
// does; a crash is a start without a stop of the run before.
type crashRig struct {
	t     *testing.T
	dir   string
	store *metadata.Store
	spool *SpoolStore
	// inside: the run before died inside a CREATE of this name.
	inside string
	// failed gets the error of a start that fails; nil: the test ends.
	failed *error
}

func newCrashRig(t *testing.T) *crashRig {
	t.Helper()
	probe, err := os.CreateTemp(t.TempDir(), "attr")
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	if err := setFileAttr(probe, spoolOpenAttr, []byte("0")); err != nil {
		t.Skipf("this file system takes no extended attributes: %v", err)
	}
	r := &crashRig{t: t, dir: t.TempDir()}
	reopenedQuietForTest.Store(1) // tests that need the rule set it themselves
	t.Cleanup(func() { testBootID.Store(nil); reopenedQuietForTest.Store(0) })
	r.start(false)
	return r
}

// start opens the state. kept: the mount of the run before is still there.
func (r *crashRig) start(kept bool) RecoveryReport {
	r.t.Helper()
	if r.store != nil {
		r.spool.ended.die()
		_ = r.store.Close() // the process is gone; nothing was finalized
	}
	store, err := metadata.Open(filepath.Join(r.dir, "meta.db"))
	if err != nil {
		r.t.Fatalf("metadata.Open: %v", err)
	}
	r.t.Cleanup(func() { _ = store.Close() })
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		r.t.Fatalf("schema: %v", err)
	}
	meta := metadata.NewSpoolStore(store.DB())
	store.SetSpoolStore(meta)
	store.SetClientsKept(kept)
	store.SetOpenCreates(func(name string) bool { return r.inside != "" && name == r.inside })
	spool, err := NewSpoolStore(filepath.Join(r.dir, "spool"), 0, meta)
	if err != nil {
		r.t.Fatalf("new spool: %v", err)
	}
	report, err := spool.RecoverOnBoot(context.Background())
	if r.failed != nil {
		*r.failed = err
	} else if err != nil {
		r.t.Fatalf("recover: %v", err)
	}
	r.store, r.spool = store, spool
	return report
}

// create is CREATE: the row of the folder list and the save.
func (r *crashRig) create(name string) *SpoolEntry {
	r.t.Helper()
	e, err := r.spool.OpenWrite(name)
	if err != nil {
		r.t.Fatalf("open: %v", err)
	}
	inode := metadata.NewSyntheticInode()
	e.SetInode(inode)
	row := metadata.MakeEntry(name, false, 0, time.Now(), inode)
	row.LocalOnly = true
	if err := r.store.Insert(row); err != nil {
		r.t.Fatalf("mirror row: %v", err)
	}
	e.ReleaseHandle()
	return e
}

func (r *crashRig) write(e *SpoolEntry, off int64, p []byte) {
	r.t.Helper()
	if n, err := e.WriteAt(p, off); err != nil || n != len(p) {
		r.t.Fatalf("write at %d: %d, %v", off, n, err)
	}
}

func (r *crashRig) commit(e *SpoolEntry) {
	r.t.Helper()
	if err := e.Sync(); err != nil {
		r.t.Fatalf("commit: %v", err)
	}
	e.MarkCommitted()
}

// dated is a program that dates its file after the last byte, as Finder does, and
// the second in which that is written down.
func (r *crashRig) dated(e *SpoolEntry) {
	r.t.Helper()
	if done, err := e.setDate(time.Unix(1700000000, 77), true); !done || err != nil {
		r.t.Fatal(done, err)
	}
	r.spool.ended.flush()
}

// idle is the usual time without a WRITE while the Mac is offline.
func (r *crashRig) idle(e *SpoolEntry) {
	e.lastWrite.Store(time.Now().Add(-time.Hour))
	e.endIfIdle(time.Nanosecond)
}

// die ends the log as a crash does: what waits is lost.
func (l *endedLog) die() {
	l.mu.Lock()
	l.stopped, l.waiting = true, map[uint64]endedNote{}
	l.mu.Unlock()
	l.flushMu.Lock() // a flush that runs ends
	l.flushMu.Unlock()
}

func (r *crashRig) row(name string) *metadata.SpoolRow {
	r.t.Helper()
	rows, err := r.spool.Meta().ListAll()
	if err != nil {
		r.t.Fatal(err)
	}
	var found *metadata.SpoolRow
	for _, row := range rows {
		if row.NFSPath == name && (found == nil || row.ID > found.ID) {
			found = row
		}
	}
	if found == nil {
		r.t.Fatalf("no row for %s", name)
	}
	return found
}

// closed ends the save as the idle rule does and returns its row.
func (r *crashRig) closed(name string) *metadata.SpoolRow {
	r.t.Helper()
	e, ok := r.spool.LookupActive(name)
	if !ok {
		r.t.Fatalf("%s is not open after the start", name)
	}
	e.lastWrite.Store(time.Now().Add(-time.Hour))
	if e.rec.reopened && r.store.ClientBack().IsZero() {
		// Its client has not spoken yet: the save is not quiet.
		if e.finalizeIfIdle(time.Nanosecond) {
			r.t.Fatalf("%s closed before its client was back", name)
		}
		r.store.NoteClientRequest()
	}
	// A clock that counts in microseconds (macOS) can give the same time twice.
	time.Sleep(2 * time.Millisecond)
	if !e.finalizeIfIdle(time.Nanosecond) {
		r.t.Fatalf("%s did not close", name)
	}
	return r.row(name)
}

func randomBytes(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func wantRow(t *testing.T, row *metadata.SpoolRow, state metadata.DrainState, body []byte) {
	t.Helper()
	if row.DrainState != state {
		t.Fatalf("row is %s (%q), want %s", row.DrainState, row.QualificationHold, state)
	}
	if body == nil {
		return
	}
	sum := sha256.Sum256(body)
	if row.Size != int64(len(body)) || !bytes.Equal(row.SHA256, sum[:]) {
		t.Fatalf("row has %d bytes and another checksum, want %d bytes", row.Size, len(body))
	}
	got, err := os.ReadFile(row.SpoolFile)
	if err != nil || !bytes.Equal(got, body) {
		t.Fatalf("the local copy has other bytes (%d, %v)", len(got), err)
	}
}

// The fault of 2026-12-23: a copy had ended, its COMMIT was answered, and the
// service died before the idle rule closed the save. The file was set aside.
func TestCommittedSaveSurvivesACrash(t *testing.T) {
	for _, kept := range []bool{true, false} {
		r := newCrashRig(t)
		body := randomBytes(1, 3<<20+17)
		e := r.create("clips/a.mov")
		r.write(e, 0, body[:1<<20])
		r.write(e, 1<<20, body[1<<20:])
		r.commit(e)

		report := r.start(kept)
		if report.WritingResumed != 1 || report.SetAside != 0 {
			t.Fatalf("kept=%v: report %+v", kept, report)
		}
		again, ok := r.spool.LookupActive("clips/a.mov")
		if !ok || again.WrittenEnd() != int64(len(body)) || again.ContiguousEnd() != int64(len(body)) || !again.StreamingHashValid() {
			t.Fatalf("kept=%v: the save is not open again as it was", kept)
		}
		wantRow(t, r.closed("clips/a.mov"), metadata.DrainReady, body)
	}
}

// Bytes after the last COMMIT are in no record. With the mount still there the
// client sends them again; until its COMMIT the save does not close.
func TestBytesAfterTheRecordWaitForTheirProgram(t *testing.T) {
	r := newCrashRig(t)
	body := randomBytes(2, 2<<20)
	e := r.create("render.mov")
	r.write(e, 0, body[:1<<20])
	r.commit(e)
	r.write(e, 1<<20, body[1<<20:]) // never committed

	r.start(true)
	again, ok := r.spool.LookupActive("render.mov")
	if !ok || again.WrittenEnd() != 1<<20 {
		t.Fatalf("the save must be open again with what the record covers")
	}
	if fi, err := os.Stat(again.SpoolFilePath()); err != nil || fi.Size() != 1<<20 {
		t.Fatalf("the local copy keeps bytes that no record covers: %v", fi)
	}
	again.lastWrite.Store(time.Now().Add(-time.Hour))
	if again.finalizeIfIdle(time.Second) {
		t.Fatal("a save whose program had not ended closed by the idle rule")
	}
	// The client: the write verifier changed, so the WRITE again, then COMMIT.
	r.write(again, 1<<20, body[1<<20:])
	r.commit(again)
	wantRow(t, r.closed("render.mov"), metadata.DrainReady, body)
}

func TestBytesAfterTheRecordAreSetAsideWithoutAMount(t *testing.T) {
	r := newCrashRig(t)
	e := r.create("render.mov")
	r.write(e, 0, randomBytes(3, 1<<20))
	r.commit(e)
	r.write(e, 1<<20, randomBytes(4, 1<<20))

	report := r.start(false)
	row := r.row("render.mov")
	if report.SetAside != 1 || row.DrainState != metadata.DrainFailed || row.QualificationHold != savedNotFinished {
		t.Fatalf("report %+v, row %s %q", report, row.DrainState, row.QualificationHold)
	}
	if fi, err := os.Stat(row.SpoolFile); err != nil || fi.Size() != 2<<20 {
		t.Fatalf("a save that is set aside keeps every byte: %v", fi)
	}
}

// No COMMIT at all: with the mount the client still has every byte.
func TestSaveWithoutCommit(t *testing.T) {
	r := newCrashRig(t)
	body := randomBytes(5, 300_000)
	e := r.create("new.txt")
	r.write(e, 0, body)

	r.start(true)
	again, ok := r.spool.LookupActive("new.txt")
	if !ok || again.WrittenEnd() != 0 {
		t.Fatal("the save must be open again, empty")
	}
	r.write(again, 0, body)
	r.commit(again)
	wantRow(t, r.closed("new.txt"), metadata.DrainReady, body)

	// Without the mount nothing proves the bytes.
	r2 := newCrashRig(t)
	e = r2.create("new.txt")
	r2.write(e, 0, body)
	if report := r2.start(false); report.SetAside != 1 {
		t.Fatalf("report %+v", report)
	}
	wantRow(t, r2.row("new.txt"), metadata.DrainFailed, nil)
}

// A file that was only created is an empty file.
func TestCreatedFileSurvivesACrash(t *testing.T) {
	r := newCrashRig(t)
	r.create("empty.txt")
	r.start(true)
	again, ok := r.spool.LookupActive("empty.txt")
	if !ok {
		t.Fatal("the created file is gone")
	}
	body := randomBytes(6, 4096)
	r.write(again, 0, body)
	r.commit(again)
	wantRow(t, r.closed("empty.txt"), metadata.DrainReady, body)
}

// A local copy from a build without records proves nothing, as before.
func TestSaveWithoutARecordIsSetAside(t *testing.T) {
	r := newCrashRig(t)
	e := r.create("old.mov")
	r.write(e, 0, randomBytes(7, 1<<20))
	r.commit(e)
	e.mu.Lock()
	_ = removeFileAttr(e.file, spoolRecordAttr)
	_ = removeFileAttr(e.file, spoolOpenAttr)
	e.mu.Unlock()
	if report := r.start(true); report.SetAside != 1 {
		t.Fatalf("report %+v", report)
	}
	if row := r.row("old.mov"); row.DrainState != metadata.DrainFailed || row.QualificationHold != savedButUnproved {
		t.Fatalf("row %s %q", row.DrainState, row.QualificationHold)
	}
}

// After a stop of the machine a record counts only if its bytes are on disk.
func TestOtherBootChecksTheBytes(t *testing.T) {
	other := [16]byte{1, 2, 3}
	body := randomBytes(8, 2<<20)

	r := newCrashRig(t)
	e := r.create("a.mov")
	r.write(e, 0, body)
	r.commit(e)
	r.dated(e)
	testBootID.Store(&other)
	if report := r.start(false); report.WritingResumed != 1 {
		t.Fatalf("good bytes: report %+v", report)
	}
	wantRow(t, r.closed("a.mov"), metadata.DrainReady, body)
	testBootID.Store(nil)

	// The attribute reached the disk and one block of the bytes did not.
	r = newCrashRig(t)
	e = r.create("b.mov")
	r.write(e, 0, body)
	r.commit(e)
	r.dated(e)
	f, err := os.OpenFile(e.SpoolFilePath(), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(make([]byte, 4096), 1<<20); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	testBootID.Store(&other)
	report := r.start(false)
	row := r.row("b.mov")
	if report.WritingResumed != 0 || row.DrainState != metadata.DrainFailed || row.QualificationHold != savedNotFinished {
		t.Fatalf("zeros where a WRITE was: report %+v, row %s %q", report, row.DrainState, row.QualificationHold)
	}
}

// Ranges of an earlier flush need no checksum; a later COMMIT adds its own.
func TestSecondCommitKeepsTheFirstRanges(t *testing.T) {
	other := [16]byte{9}
	r := newCrashRig(t)
	body := randomBytes(9, 3<<20)
	e := r.create("a.mov")
	r.write(e, 0, body[:1<<20])
	r.commit(e)
	r.write(e, 2<<20, body[2<<20:]) // out of order
	r.write(e, 1<<20, body[1<<20:2<<20])
	r.write(e, 100, body[100:200]) // a rewrite of bytes that the first flush covered
	r.commit(e)
	r.dated(e)
	testBootID.Store(&other)
	if report := r.start(false); report.WritingResumed != 1 {
		t.Fatalf("report %+v", report)
	}
	wantRow(t, r.closed("a.mov"), metadata.DrainReady, body)
}

// The client does not send a change of the size again.
func TestTruncateIsInTheRecord(t *testing.T) {
	r := newCrashRig(t)
	body := randomBytes(10, 2<<20)
	e := r.create("a.bin")
	r.write(e, 0, body)
	r.commit(e)
	if err := e.Truncate(1 << 20); err != nil {
		t.Fatal(err)
	}
	r.start(true)
	again, ok := r.spool.LookupActive("a.bin")
	if !ok || again.WrittenEnd() != 1<<20 {
		t.Fatalf("the cut is forgotten")
	}
	wantRow(t, r.closed("a.bin"), metadata.DrainReady, body[:1<<20])
}

// A save that closed and was written again has a record of what it holds.
func TestReopenedSaveKeepsItsFirstBytes(t *testing.T) {
	r := newCrashRig(t)
	body := randomBytes(11, 200_000)
	e := r.create("._a.mov")
	r.write(e, 0, body[:100_000])
	r.commit(e)
	wantRow(t, r.closed("._a.mov"), metadata.DrainReady, body[:100_000])
	e2, err := r.spool.OpenWrite("._a.mov") // Finder comes back to it
	if err != nil {
		t.Fatal(err)
	}
	r.write(e2, 100_000, body[100_000:])
	r.commit(e2)
	e2.ReleaseHandle()
	r.start(false)
	wantRow(t, r.closed("._a.mov"), metadata.DrainReady, body)
}

func TestSpoolRecordRoundTrip(t *testing.T) {
	rec := &spoolRecord{RowID: 77, Seq: 3, Flags: recordFlushing, Size: 5 << 20, PrevSize: -1, Inode: 1<<63 | 5, Boot: [16]byte{4},
		Path: "folder/ä b.mov", Durable: []spoolExtent{{0, 1 << 20}}, Fresh: []freshRange{{start: 1 << 20, end: 5 << 20, crc: 0xdeadbeef}}, Hash: []byte("state")}
	raw := rec.encode()
	got, err := decodeSpoolRecord(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.RowID != 77 || got.Seq != 3 || got.Size != 5<<20 || got.PrevSize != -1 || got.Path != rec.Path || got.Boot != rec.Boot ||
		len(got.Durable) != 1 || got.Durable[0] != rec.Durable[0] || len(got.Fresh) != 1 || got.Fresh[0] != rec.Fresh[0] || string(got.Hash) != "state" {
		t.Fatalf("got %+v", got)
	}
	for cut := 0; cut < len(raw); cut++ {
		if _, err := decodeSpoolRecord(raw[:cut]); err == nil {
			t.Fatalf("a record cut at %d of %d bytes was read", cut, len(raw))
		}
	}
	raw[len(raw)/2] ^= 1
	if _, err := decodeSpoolRecord(raw); err == nil {
		t.Fatal("a record with a changed bit was read")
	}
}

func TestCRC32CombineIsTheSumOfTheJoinedBytes(t *testing.T) {
	rng := rand.New(rand.NewSource(12))
	for i := 0; i < 200; i++ {
		a, b := make([]byte, rng.Intn(70_000)), make([]byte, rng.Intn(70_000))
		rng.Read(a)
		rng.Read(b)
		want := crc32.Checksum(append(append([]byte(nil), a...), b...), castagnoli)
		if got := crc32Combine(crc32.Checksum(a, castagnoli), crc32.Checksum(b, castagnoli), int64(len(b))); got != want {
			t.Fatalf("%d + %d bytes: %08x, want %08x", len(a), len(b), got, want)
		}
	}
}

// Many separate ranges do not fit an attribute: two flushes, and still a record.
func TestManyRangesTakeTwoFlushes(t *testing.T) {
	r := newCrashRig(t)
	e := r.create("sparse.bin")
	body := make([]byte, 2000*8192)
	for i := 0; i < 2000; i += 2 {
		piece := randomBytes(int64(i), 4096)
		copy(body[i*8192:], piece)
		r.write(e, int64(i)*8192, piece)
	}
	r.commit(e)
	if err := e.Truncate(int64(len(body))); err != nil {
		t.Fatal(err)
	}
	r.commit(e)
	if report := r.start(true); report.WritingResumed != 1 {
		t.Fatalf("report %+v", report)
	}
	// The record could not name the pieces, so nothing says that the file is
	// whole: only a COMMIT of its program closes it.
	again, ok := r.spool.LookupActive("sparse.bin")
	if !ok {
		t.Fatal("the save is not open after the start")
	}
	again.lastWrite.Store(time.Now().Add(-time.Hour))
	r.store.NoteClientRequest()
	if again.finalizeIfIdle(time.Nanosecond) {
		t.Fatal("a save in pieces closed by the idle rule")
	}
	r.write(again, 0, body[:4096]) // the client sends a piece again
	r.commit(again)
	wantRow(t, r.closed("sparse.bin"), metadata.DrainReady, body)

	// Without its mount nobody can say that it is whole.
	if report := r.start(false); report.SetAside != 0 {
		t.Fatalf("a closed save was set aside: %+v", report)
	}
}

// A COMMIT can come while the client still holds parts of the file: it sends
// in several streams. The record then has a gap. Such a save is not whole on
// the word of that COMMIT.
func TestGapInTheRecordNeedsItsProgram(t *testing.T) {
	body := randomBytes(41, 3<<20)
	begin := func(t *testing.T) *crashRig {
		r := newCrashRig(t)
		e := r.create("render.mov")
		r.write(e, 0, body[:1<<20])
		r.write(e, 2<<20, body[2<<20:]) // the middle is still on its way
		r.commit(e)
		return r
	}
	t.Run("mount kept", func(t *testing.T) {
		r := begin(t)
		if report := r.start(true); report.WritingResumed != 1 {
			t.Fatalf("report %+v", report)
		}
		again, _ := r.spool.LookupActive("render.mov")
		again.lastWrite.Store(time.Now().Add(-time.Hour))
		r.store.NoteClientRequest()
		if again.finalizeIfIdle(time.Nanosecond) {
			t.Fatal("a save with a gap closed by the idle rule: zeros would go to the server as its bytes")
		}
		r.write(again, 1<<20, body[1<<20:2<<20])
		r.commit(again)
		wantRow(t, r.closed("render.mov"), metadata.DrainReady, body)
	})
	t.Run("mount gone", func(t *testing.T) {
		r := begin(t)
		report := r.start(false)
		row := r.row("render.mov")
		if report.SetAside != 1 || row.DrainState != metadata.DrainFailed || row.QualificationHold != savedMaybeHalf {
			t.Fatalf("report %+v, row %s %q", report, row.DrainState, row.QualificationHold)
		}
	})
	t.Run("machine stopped", func(t *testing.T) {
		r := begin(t)
		testBootID.Store(&[16]byte{9})
		if report := r.start(false); report.SetAside != 1 {
			t.Fatalf("report %+v", report)
		}
	})
}

// After a crash the client sends its open WRITEs again for all its files, one
// after the other. While it still sends to one reopened save, no other one
// counts as quiet, although nothing came for it for longer than the idle time.
func TestReopenedSavesWaitWhileTheClientSendsAgain(t *testing.T) {
	r := newCrashRig(t)
	first, last := randomBytes(51, 100_000), randomBytes(52, 200_000)
	a := r.create("a.mov")
	r.write(a, 0, first)
	r.commit(a)
	b := r.create("b.mov")
	r.write(b, 0, last[:100_000])
	r.commit(b)
	r.write(b, 100_000, last[100_000:]) // not committed

	r.start(true)
	reopenedQuietForTest.Store(int64(time.Hour))
	againA, _ := r.spool.LookupActive("a.mov")
	againB, _ := r.spool.LookupActive("b.mov")
	if againA == nil || againB == nil {
		t.Fatal("both saves must be open again")
	}
	r.store.NoteClientRequest()
	r.write(againB, 100_000, last[100_000:]) // the client is at b.mov
	againA.lastWrite.Store(time.Now().Add(-time.Hour))
	if againA.finalizeIfIdle(time.Nanosecond) {
		t.Fatal("a.mov closed while the client was still sending again")
	}
	reopenedQuietForTest.Store(1) // the client has been quiet
	r.commit(againB)
	wantRow(t, r.closed("a.mov"), metadata.DrainReady, first)
	wantRow(t, r.closed("b.mov"), metadata.DrainReady, last)
}

// A crash between the two halves of a rename: the save's row has the new name,
// the folder list still has the old one, and under the new name it shows the
// file that the rename replaces. The save keeps its own number, and the start
// names the pair for the handler to settle.
func TestSaveRenamedHalfWayKeepsItsIdentity(t *testing.T) {
	r := newCrashRig(t)
	body := randomBytes(61, 64_000)
	old := metadata.MakeEntry("project.prproj", false, 10, time.Now(), 4711)
	if err := r.store.Insert(old); err != nil {
		t.Fatal(err)
	}
	e := r.create("project.prproj.saving")
	own := e.Inode()
	r.write(e, 0, body)
	r.commit(e)
	if n, _, err := r.spool.MigrateForRename("project.prproj.saving", "project.prproj"); err != nil || n != 1 {
		t.Fatalf("migrate: %d, %v", n, err)
	}
	// The service dies here: the folder list was not told.

	if report := r.start(true); report.WritingResumed != 1 {
		t.Fatalf("report %+v", report)
	}
	again, ok := r.spool.LookupActive("project.prproj")
	if !ok || again.Inode() != own {
		t.Fatalf("the save must be open under its new name with its own number %d: %v", own, again)
	}
	saves := r.spool.takeRenamedSaves()
	if len(saves) != 1 || saves[0].from != "project.prproj.saving" || saves[0].to != "project.prproj" {
		t.Fatalf("the start names %v to settle", saves)
	}
	wantRow(t, r.closed("project.prproj"), metadata.DrainReady, body)
}

// An ordinary quit right after a save (seen on a Mac, 2026-12-23): a save by
// rename, doc9.txt.tmp with its "._" file, both with their COMMIT, then the
// rename, and the app is quit 0.8 s later. The volume was unmounted in order,
// so macOS had sent everything. The rows were still "writing" at the next
// start, and that start set both aside and lost the date's part of a second.
// The record says what such a save is: complete as its COMMIT left it.
func TestSaveByRenameThenAnOrdinaryQuit(t *testing.T) {
	r := newCrashRig(t)
	body, tags := []byte("hello\n"), randomBytes(71, 4096)
	date := time.Date(2026, 12, 23, 20, 31, 12, 484784123, time.UTC)
	names := map[string][]byte{"apps/doc9.txt": body, "apps/._doc9.txt": tags}
	for final, content := range names {
		tmp := final + ".tmp"
		e := r.create(tmp)
		r.write(e, 0, content)
		if done, err := e.setDate(date, true); !done || err != nil {
			t.Fatalf("date: %v, %v", done, err)
		}
		r.commit(e)
		// The rename, both halves: the save's row and the folder list.
		if n, _, err := r.spool.MigrateForRename(tmp, final); err != nil || n != 1 {
			t.Fatalf("migrate: %d, %v", n, err)
		}
		row := metadata.MakeEntry(final, false, int64(len(content)), date, e.Inode())
		row.LocalOnly = true
		if err := r.store.Delete(tmp); err != nil {
			t.Fatal(err)
		}
		if err := r.store.Insert(row); err != nil {
			t.Fatal(err)
		}
	}
	// The quit: the mount is gone in order, the rows are still "writing".
	report := r.start(false)
	if report.WritingResumed != 2 || report.SetAside != 0 {
		t.Fatalf("report %+v", report)
	}
	for final, content := range names {
		row := r.closed(final)
		wantRow(t, row, metadata.DrainReady, content)
		fi, err := os.Stat(row.SpoolFile)
		if err != nil || !fi.ModTime().Equal(date) {
			t.Fatalf("%s: the date is %v, want %v to the nanosecond (%v)", final, fi.ModTime().UTC(), date, err)
		}
	}
	if left := r.spool.takeRenamedSaves(); len(left) != 0 {
		t.Fatalf("a rename that was whole is named for settling: %v", left)
	}
}

// After a stop of the machine nobody can continue a save. One that wrote into
// a file of the server is set aside, with a good record too: the record says
// which bytes are safe, not that the program had written all of its file. A
// half file must not replace a whole one. The same save is uploaded after a
// crash of the service alone, where its program is still there.
func TestSaveIntoAServerFileIsSetAsideAfterAMachineStop(t *testing.T) {
	other := [16]byte{7, 7}
	body := randomBytes(21, 1<<20)
	onServer := metadata.SpoolBase{Kind: metadata.SpoolBasePresent, Ino: 4242, MtimeNs: 1, CtimeNs: 2, Len: 3 << 20}
	save := func(r *crashRig) {
		probe := spoolBaseProbe(func(string) (metadata.SpoolBase, uint64) { return onServer, 0 })
		r.spool.baseProbe.Store(&probe)
		e := r.create("edit.prproj")
		r.write(e, 0, body)
		r.commit(e)
	}

	r := newCrashRig(t)
	save(r)
	testBootID.Store(&other)
	defer testBootID.Store(nil)
	report := r.start(false)
	row := r.row("edit.prproj")
	if report.WritingResumed != 0 || report.SetAside != 1 || row.DrainState != metadata.DrainFailed || row.QualificationHold != savedMaybeHalf {
		t.Fatalf("after a machine stop: report %+v, row %s %q", report, row.DrainState, row.QualificationHold)
	}
	if got, err := os.ReadFile(row.SpoolFile); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("the bytes of the save that was set aside are not kept (%d, %v)", len(got), err)
	}

	testBootID.Store(nil)
	r = newCrashRig(t)
	save(r)
	if report := r.start(true); report.WritingResumed != 1 || report.SetAside != 0 {
		t.Fatalf("after a crash of the service: report %+v", report)
	}
}
