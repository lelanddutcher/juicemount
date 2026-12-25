package metadata

import (
	"testing"
	"time"
)

// This Mac saves over clip.mov, and a teammate renamed the former version to
// clip_v1.mov. The save holds the volume's inode as its handle, so the former
// version is listed with a local number. That number is of clip_v1.mov at every
// step, and never of the save or of what it is uploaded as.

const formerInode, uploadedInode = 42, 77

type formerVersion struct {
	*testing.T
	s  *Store
	id int64
	// number is the local number that lists the former version.
	number uint64
}

func newFormerVersion(t *testing.T) *formerVersion {
	t.Helper()
	s, spool := openStoreWithSpool(t)
	v := &formerVersion{T: t, s: s, id: seedReadyRow(t, s, spool, "clip.mov", 4096)}
	mine := MakeEntry("clip.mov", false, 4096, time.Unix(1700000000, 0), formerInode)
	mine.LocalOnly = true
	if err := s.Insert(mine); err != nil {
		t.Fatal(err)
	}
	return v
}

// row brings the volume's row of a name, as a folder read does.
func (v *formerVersion) row(name string, inode uint64) *Entry {
	v.Helper()
	e := MakeEntry(name, false, 6, time.Unix(1690000000, 0), inode)
	v.s.YieldInode(e, 1)
	if _, err := v.s.InsertFromFeed(e); err != nil {
		v.Fatal(err)
	}
	return e
}

func (v *formerVersion) list() {
	v.Helper()
	if v.number = v.row("clip_v1.mov", formerInode).Inode; !syntheticInode(v.number) {
		v.Fatalf("the former version kept inode %d", v.number)
	}
	v.s.RecordSyntheticHandle(v.number, "clip_v1.mov") // an application opened it
}

func (v *formerVersion) uploaded() {
	v.Helper()
	result, err := v.s.DrainComplete(DrainCommitItem{SpoolID: v.id, NFSPath: "clip.mov", SpoolFile: "/spool/files/clip.mov", Size: 4096,
		Mtime: time.Unix(1700000500, 0), BackingIdentity: "1:77", Inode: formerInode})
	if err != nil || !result.Done {
		v.Fatalf("%+v, %v", result, err)
	}
}

func (v *formerVersion) leads(when string, number uint64, want string) {
	v.Helper()
	got := ""
	if e := v.s.LookupByInode(number); e != nil {
		got = e.Path
	}
	if got != want {
		v.Errorf("%s: the handle %x leads to %q, want %q", when, number, got, want)
	}
}

func (v *formerVersion) apart(when string) {
	v.Helper()
	v.leads(when, v.number, "clip_v1.mov")
	v.leads(when, formerInode, "clip.mov") // the application that saved
	if v.s.SameFile(v.number, uploadedInode) || v.s.SameFile(uploadedInode, v.number) {
		v.Errorf("%s: the former version and our upload are said to be one file", when)
	}
	if !v.s.SameFile(v.number, formerInode) || !v.s.SameFile(formerInode, v.number) {
		v.Errorf("%s: the former version is not known as the volume's file", when)
	}
	if at, known := v.s.FileOnVolume(v.number); at != formerInode || !known {
		v.Errorf("%s: the former version is said to be inode %d, %v", when, at, known)
	}
}

func TestNumberOfAFormerVersion(t *testing.T) {
	v := newFormerVersion(t)
	v.list()
	v.apart("while the save waits")
	v.uploaded()
	v.apart("after the upload")
	if !v.s.SameFile(formerInode, uploadedInode) {
		t.Error("the save's handle is not known as the uploaded file")
	}
	v.row("clip.mov", uploadedInode)
	v.row("clip_v1.mov", formerInode)
	v.apart("after the folder is read again")
}

// The upload ends before this Mac hears of the teammate's rename. The save's
// handle stays the save's all the same.
func TestFormerVersionSeenAfterTheUpload(t *testing.T) {
	for _, readFirst := range []bool{false, true} {
		v := newFormerVersion(t)
		v.uploaded()
		e := v.s.LookupByPath("clip.mov")
		e.LocalOnly = false
		if err := v.s.Insert(e); err != nil {
			t.Fatal(err)
		}
		if readFirst {
			v.row("clip.mov", uploadedInode)
		}
		v.list()
		v.apart("after the news of the rename")
	}
}

// A start forgets the records. The first write through the former version's
// handle brings its inode back, and that is not the save's.
func TestFormerVersionAfterAStart(t *testing.T) {
	v := newFormerVersion(t)
	v.list()
	v.s.mu.Lock()
	v.s.fileInodes = fileIdentities{}
	v.s.mu.Unlock()
	v.s.AdoptFileInode("clip_v1.mov", v.number, formerInode)
	v.apart("after a start")
	v.uploaded()
	v.apart("after a start and the upload")
}

// The row of the former version goes: a teammate deleted it. Its handle never
// becomes the save's.
func TestHandleOfADeletedFormerVersion(t *testing.T) {
	v := newFormerVersion(t)
	v.list()
	gone := func() {
		t.Helper()
		v.s.DeleteFromCache("clip_v1.mov")
		if err := v.s.Delete("clip_v1.mov"); err != nil {
			t.Fatal(err)
		}
	}
	gone()
	v.leads("deleted while the save waits", v.number, "")
	row := MakeEntry("clip.mov", false, 4096, time.Unix(1700000000, 0), formerInode)
	if err := v.s.Insert(row); err != nil { // uploaded, and nobody said as which file
		t.Fatal(err)
	}
	v.leads("deleted, after an upload without a number", v.number, "")
	v.uploaded()
	v.leads("deleted, after the upload", v.number, "")
	v.row("clip.mov", uploadedInode)
	v.leads("deleted, after the folder is read again", v.number, "")
}

// Our own save of the former version gets a new inode too. Its handle goes with it.
func TestSaveOfAFormerVersion(t *testing.T) {
	v := newFormerVersion(t)
	v.list()
	v.uploaded()
	v.s.NoteFileInode("clip_v1.mov", v.number, formerInode) // changed in place
	v.apart("after a change in place")
	v.s.NoteFileInode("clip_v1.mov", v.number, 90)
	if at, _ := v.s.FileOnVolume(v.number); at != 90 || !v.s.SameFile(v.number, 90) || v.s.SameFile(v.number, uploadedInode) {
		t.Errorf("after our save of it the former version is said to be inode %d", at)
	}
}

// Each name that yields keeps its number for as long as it is the same file.
func TestTemporaryInodeIsOfOneFile(t *testing.T) {
	v := newFormerVersion(t)
	v.list()
	if again := v.row("clip_v1.mov", formerInode).Inode; again != v.number {
		t.Errorf("the same file got number %x after %x", again, v.number)
	}
	// Another file of the volume, whose inode a second save holds, has the name.
	other := MakeEntry("two.mov", false, 9, time.Unix(1700000000, 0), 43)
	other.LocalOnly = true
	if err := v.s.Insert(other); err != nil {
		t.Fatal(err)
	}
	now := v.row("clip_v1.mov", 43).Inode
	if now == v.number || !syntheticInode(now) {
		t.Errorf("another file at the name got number %x, the former one had %x", now, v.number)
	}
	if at, _ := v.s.FileOnVolume(now); at != 43 {
		t.Errorf("the other file is said to be inode %d", at)
	}
	if v.s.SameFile(now, v.number) {
		t.Error("two files of the volume are said to be one")
	}
}

// A new save waits under the name that a teammate renamed our uploaded file
// away from. Its number is known as that file's, and it stays with the save.
func TestWaitingSaveKeepsItsNumber(t *testing.T) {
	s := openTestStore(t)
	number := NewSyntheticInode()
	save := MakeEntry("a.mov", false, 10, time.Now(), number)
	save.LocalOnly = true
	if err := s.Insert(save); err != nil {
		t.Fatal(err)
	}
	s.NoteFileInode("a.mov", number, formerInode)
	if err := s.Insert(MakeEntry("b.mov", false, 6, time.Now(), formerInode)); err != nil {
		t.Fatal(err)
	}
	if e := s.LookupByInode(number); e == nil || e.Path != "a.mov" {
		t.Errorf("the save's handle leads to %+v, want a.mov", e)
	}
	save.LocalOnly = false // uploaded, and the folder is not read yet
	if err := s.Insert(save); err != nil {
		t.Fatal(err)
	}
	if e := s.LookupByInode(number); e == nil || e.Path != "b.mov" {
		t.Errorf("without a waiting save the handle leads to %+v, want b.mov", e)
	}
}

// This Mac renames its save after the upload. The application's handle goes
// along, and the former version stays apart.
func TestRenameOfASaveWithAFormerVersion(t *testing.T) {
	v := newFormerVersion(t)
	v.uploaded()
	v.row("clip.mov", uploadedInode)
	from, to, err := v.s.CaptureRename("clip.mov", "final.mov")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.s.RenameExpected(from, to); err != nil {
		t.Fatal(err)
	}
	v.leads("after our rename", formerInode, "final.mov")
	v.list() // only now this Mac hears of the former version
	v.leads("with the former version listed", formerInode, "final.mov")
	v.leads("with the former version listed", v.number, "clip_v1.mov")
}

// A file has two names. This Mac saves over the first, and a teammate deletes
// the second. The handle of the second never becomes the save's, at no step.
func TestHandleOfADeletedSecondName(t *testing.T) {
	s, _ := openStoreWithSpool(t)
	v := &formerVersion{T: t, s: s}
	first := MakeEntry("a.mov", false, 6, time.Unix(1690000000, 0), formerInode)
	if err := s.Insert(first); err != nil {
		t.Fatal(err)
	}
	second := MakeEntry("b.mov", false, 6, time.Unix(1690000000, 0), formerInode)
	s.YieldInode(second, 2)
	if second.Inode == formerInode {
		t.Fatal("precondition: the second name has a number of its own")
	}
	if _, err := s.InsertFromFeed(second); err != nil {
		t.Fatal(err)
	}
	v.leads("both names listed", second.Inode, "b.mov")
	s.DeleteFromCache("b.mov")
	if err := s.Delete("b.mov"); err != nil {
		t.Fatal(err)
	}
	v.leads("the first name has the file", second.Inode, "a.mov")
	save := first.snapshot()
	save.LocalOnly = true
	if err := s.Insert(save); err != nil {
		t.Fatal(err)
	}
	v.leads("our save waits at the first name", second.Inode, "")
	s.NoteFileInode("a.mov", formerInode, uploadedInode)
	save = first.snapshot() // the row still has the former number
	if err := s.Insert(save); err != nil {
		t.Fatal(err)
	}
	v.leads("our save is uploaded", second.Inode, "")
}
