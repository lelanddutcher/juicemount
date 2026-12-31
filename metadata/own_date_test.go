package metadata

import (
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestEventDate(t *testing.T) {
	row := &Entry{Inode: 7, Size: 3, Mtime: time.Unix(100, 42), MtimeNsecKnown: true}
	for _, c := range []struct {
		name string
		evt  MetadataEvent
		want time.Time
	}{
		{"with nanoseconds", MetadataEvent{Inode: 7, Size: 3, Mtime: 100, MtimeNsec: 9}, time.Unix(100, 9)},
		{"older client, our row", MetadataEvent{Inode: 7, Size: 3, Mtime: 100}, time.Unix(100, 42)},
		{"older client, another file", MetadataEvent{Inode: 8, Size: 3, Mtime: 100}, time.Unix(100, 0)},
		{"older client, another size", MetadataEvent{Inode: 7, Size: 4, Mtime: 100}, time.Unix(100, 0)},
		{"older client, another date", MetadataEvent{Inode: 7, Size: 3, Mtime: 101}, time.Unix(101, 0)},
	} {
		if got := c.evt.date(nil, row); !got.Equal(c.want) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

func TestSetOwnMtime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	e := MakeEntry("f", false, 5, time.Unix(100, 1), 7)
	if err := s.Insert(e); err != nil {
		t.Fatal(err)
	}
	want := time.Unix(50, 123456789)
	if err := s.SetOwnMtime("f", 8, time.Unix(1, 1)); err != nil { // another file has the name
		t.Fatal(err)
	}
	if err := s.SetOwnMtime("f", 7, want); err != nil {
		t.Fatal(err)
	}
	if !s.OwnBytesMarked("f", 5, want) {
		t.Error("the feed takes the echo for another client's change")
	}
	for range 2 {
		if got := s.LookupByPath("f"); got == nil || !got.Mtime.Equal(want) || !got.MtimeNsecKnown {
			t.Errorf("the row is %+v, want the date %v", got, want)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if s, err = Open(path); err != nil {
			t.Fatal(err)
		}
	}
	_ = s.Close()
}

// The end of an upload gives the row the volume's inode after SETATTR read its
// local number. The date still goes to that file, and never to another one.
func TestSetOwnMtimeAfterTheRowTookTheVolumeInode(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	local, was := uint64(localInode|7), time.Unix(100, 1)
	if err := s.Insert(MakeEntry("f", false, 5, was, local)); err != nil {
		t.Fatal(err)
	}
	s.NoteFileInode("f", local, 9)
	if err := s.Insert(MakeEntry("f", false, 5, was, 9)); err != nil { // the upload ends
		t.Fatal(err)
	}
	if err := s.SetOwnMtime("f", localInode|8, time.Unix(1, 1)); err != nil { // another file
		t.Fatal(err)
	}
	if got := s.LookupByPath("f"); got == nil || !got.Mtime.Equal(was) {
		t.Fatalf("another file's date reached the row: %+v", got)
	}
	want := time.Unix(50, 123456789)
	if err := s.SetOwnMtime("f", local, want); err != nil {
		t.Fatal(err)
	}
	if got := s.LookupByPath("f"); got == nil || got.Inode != 9 || !got.Mtime.Equal(want) || !got.MtimeNsecKnown {
		t.Errorf("the row is %+v, want inode 9 with the date %v", got, want)
	}
}

// The file was uploaded twice and moved away, and its former version is restored
// at the name with the first inode. A late date for the file leaves that one alone.
func TestSetOwnMtimeLeavesARestoredFormerVersion(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	local, was := uint64(localInode|7), time.Unix(100, 1)
	if err := s.Insert(MakeEntry("x", false, 5, was, local)); err != nil { // moved from f
		t.Fatal(err)
	}
	s.NoteFileInode("x", local, 9)
	s.NoteFileInode("x", local, 10)
	if err := s.Insert(MakeEntry("f", false, 5, was, 9)); err != nil { // the former version
		t.Fatal(err)
	}
	if err := s.SetOwnMtime("f", local, time.Unix(50, 0)); err != nil {
		t.Fatal(err)
	}
	if got := s.LookupByPath("f"); got == nil || got.Inode != 9 || !got.Mtime.Equal(was) {
		t.Errorf("the restored version is %+v, want inode 9 with the date %v", got, was)
	}
	var mtime int64
	if err := s.db.QueryRow(`SELECT mtime FROM entries WHERE path='f'`).Scan(&mtime); err != nil || mtime != was.Unix() {
		t.Errorf("SQLite has the date %d (%v), want %d", mtime, err, was.Unix())
	}
}

// SETATTR read inode 9 of the restored former version. Then that version moved
// away and the file's present inode 10 came to the name. The late date stays off 10.
func TestSetOwnMtimeOfAVolumeInodeFollowsNoLaterOne(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	local, was := uint64(localInode|7), time.Unix(100, 1)
	if err := s.Insert(MakeEntry("x", false, 5, was, local)); err != nil {
		t.Fatal(err)
	}
	s.NoteFileInode("x", local, 9)
	s.NoteFileInode("x", local, 10)
	for _, e := range []*Entry{MakeEntry("former", false, 5, was, 9), MakeEntry("f", false, 5, was, 10)} {
		if err := s.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SetOwnMtime("f", 9, time.Unix(50, 0)); err != nil {
		t.Fatal(err)
	}
	var mtime int64
	if err := s.db.QueryRow(`SELECT mtime FROM entries WHERE path='f'`).Scan(&mtime); err != nil || mtime != was.Unix() {
		t.Errorf("SQLite has the date %d (%v), want %d", mtime, err, was.Unix())
	}
	if got := s.LookupByPath("f"); got == nil || got.Inode != 10 || !got.Mtime.Equal(was) {
		t.Errorf("the file is %+v, want inode 10 with the date %v", got, was)
	}
}

// A folder reconcile records a file without its slice signature. The attr push
// that follows completes it, so a teammate's rename is not a late commit; a
// commit after the reconcile still is one.
func TestRenameAfterAFolderReconcileKeepsTheDate(t *testing.T) {
	date, c := time.Unix(1700000000, 500), time.Unix(1700000001, 0)
	for _, known := range []bool{true, false} {
		t.Run(fmt.Sprint("row known ", known), func(t *testing.T) {
			l := newSpanLab(t) // ends with a folder reconcile
			if !known {        // the row is from a teammate's event
				e := *l.store.LookupByPath("media.mov")
				e.MtimeNsecKnown = false
				if err := l.store.Insert(&e); err != nil {
					t.Fatal(err)
				}
			}
			l.push()
			l.set(date, c, 4096, 1) // a rename: another ctime, the same slices
			l.push()
			if got := l.reported(); !got.Equal(date) {
				t.Errorf("a rename moved the date by %v", got.Sub(date))
			}
			l.set(date, c.Add(time.Second), 4096, 2)
			l.push()
			if got := l.reported(); !got.After(date) {
				t.Error("a late commit did not move the date")
			}
		})
	}
	t.Run("commit right after the reconcile", func(t *testing.T) {
		l := newSpanLab(t)
		l.set(date, c, 4096, 2)
		l.push()
		if got := l.reported(); !got.After(date) {
			t.Error("the date did not move")
		}
	})
}

// The feed brings our own upload back with slices and change times that it does
// not know. It must not take them for a teammate's late commit, which would move
// the date. Other slices under that date are a teammate's.
func TestOwnUploadComesBackWithItsDate(t *testing.T) {
	l := newSpanLab(t)
	l.push()
	if err := InitSpoolSchema(l.store.DB()); err != nil {
		t.Fatal(err)
	}
	sp := NewSpoolStore(l.store.DB())
	l.store.SetSpoolStore(sp)
	id := seedReadyRow(t, l.store, sp, "media.mov", 9000)
	// The save replaces file 77 with the file it uploaded.
	if err := l.store.Insert(MakeEntry("media.mov", false, 0, time.Now(), 77)); err != nil {
		t.Fatal(err)
	}
	date := time.Unix(1700000300, 123456789)
	item := DrainCommitItem{SpoolID: id, NFSPath: "media.mov", SpoolFile: "/spool/files/media.mov",
		Size: 9000, Mtime: date, MtimeExact: true, BackingIdentity: "1:42"}
	done, err := l.store.BatchDrainCompleteExact([]DrainCommitItem{item})
	if err != nil || !done[0].Done {
		t.Fatalf("commit: %+v, %v", done, err)
	}
	if err := sp.CleanupDrainCompletion(item, done[0], func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	for i := int64(2); i < 4; i++ { // the upload, a chmod after it
		l.set(date, date.Add(time.Duration(i)*time.Second), 9000, 2)
		l.push()
		if e := l.store.LookupByInode(42); e == nil || e.Size != 9000 {
			t.Fatalf("the feed does not see the uploaded file: %+v", e)
		}
		if got := l.reported(); !got.Equal(date) {
			t.Fatalf("our own upload came back %v later", got.Sub(date))
		}
	}
	l.set(date, date.Add(4*time.Second), 9000, 3)
	l.push()
	if got := l.reported(); !got.After(date) {
		t.Error("a teammate's change under our date did not move it")
	}
}

// The mark of a chosen date takes the slices of the first event under it.
func TestOwnMarkOfAChosenDate(t *testing.T) {
	var o ownMarks
	date, ours, theirs := time.Unix(1700000000, 5), sliceSig{1, 1}, sliceSig{2, 2}
	see := func(step string, sig sliceSig, want bool) {
		t.Helper()
		if got := o.exact(7, 100, date, sig); got != want {
			t.Errorf("%s: our own change = %v, want %v", step, got, want)
		}
	}
	o.noteContent(7, 100, date, date)
	see("slices not read", unknownSig, true)
	see("our change", ours, true)
	see("a teammate's", theirs, false)
	o.noteDone(7, 100, date) // the call that set the date returns after its event
	see("a teammate's, after our call returned", theirs, false)
	see("ours again", ours, true)
	o.noteContent(7, 100, date, date) // our next change gives other bytes the same date
	see("our next change", theirs, true)
	o.noteContent(7, 100, date.Add(-time.Second), date.Add(time.Second)) // our WRITE's interval
	see("a part of our WRITE", ours, true)
}

// Nothing else may read a teammate's new file before a rename of it, so the
// folder read asks for its slice signature, once.
func TestFolderReadAsksForTheSlices(t *testing.T) {
	l := newSpanLab(t)
	var asked []uint64
	ask := requeueFunc(func(inode uint64) { asked = append(asked, inode) })
	l.rc.attrRequeue.Store(&ask)
	date := time.Unix(1700000300, 5)
	l.set(date, date, 9000, 1)
	l.reconcile()
	if !slices.Equal(asked, []uint64{42}) {
		t.Fatalf("asked for %v", asked)
	}
	l.push()
	l.set(date.Add(time.Second), date.Add(time.Second), 9000, 2)
	l.push() // knows the slices
	l.reconcile()
	l.set(date.Add(time.Second), date.Add(2*time.Second), 9000, 2)
	l.push()
	if got := l.reported(); len(asked) != 1 || !got.Equal(date.Add(time.Second)) {
		t.Fatalf("asked for %v, date %v", asked, got)
	}

	many := make([]*Entry, sliceAskMax+1)
	for i := range many {
		many[i] = MakeEntry(fmt.Sprint("f", i), false, 1, date, uint64(100+i))
		l.store.attrObs.put(many[i].Inode, attrObs{mtimeNS: 1, ctimeNS: 1, sig: unknownSig}, false)
	}
	asked = nil
	if l.rc.readSlicesOf(many); len(asked) != 0 {
		t.Fatalf("a large folder: asked for %d", len(asked))
	}
	if l.rc.readSlicesOf(many[1:]); len(asked) != sliceAskMax {
		t.Fatalf("asked for %d", len(asked))
	}
}

func TestEventsOfAFileWrittenInPlace(t *testing.T) {
	l := newSpanLab(t)
	start := time.Unix(1700000300, 5)
	event := func(at time.Time) time.Time {
		l.rc.applyEvent(MetadataEvent{Op: "create", Path: "media.mov", Inode: 42, Size: 9000,
			Mtime: at.Unix(), MtimeNsec: uint32(at.Nanosecond())})
		return l.trueMtime()
	}
	l.set(start, start, 9000, 1)
	l.push()
	soon, later := start.Add(300*time.Millisecond), start.Add(time.Second)
	if got := event(soon); !got.Equal(soon) {
		t.Errorf("no push can bring the date, and the event gives %v", got)
	}
	event(start)
	var asked []uint64
	ask := requeueFunc(func(inode uint64) { asked = append(asked, inode) })
	l.rc.attrRequeue.Store(&ask)
	if got := event(soon); !got.Equal(start) || !slices.Equal(asked, []uint64{42}) {
		t.Errorf("a WRITE moves the date by %v, asked for %v", got.Sub(start), asked)
	}
	if got := event(later); !got.Equal(later) {
		t.Errorf("a second later the date is %v", got)
	}
}
