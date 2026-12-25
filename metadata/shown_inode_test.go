package metadata

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func shownStore(t *testing.T) (*Store, func(name string, inode uint64)) {
	s, err := Open(filepath.Join(t.TempDir(), "m.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s, func(name string, inode uint64) {
		t.Helper()
		if err := s.Insert(MakeEntry(name, false, 10, time.Now(), inode)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestShownInode(t *testing.T) {
	s, row := shownStore(t)
	row("x", 100)
	s.NoteFileInode("x", 100, 200) // our save made a new file on the server
	row("x", 200)
	s.NoteFileInode("x", 200, 300)
	row("x", 300)
	local := NewSyntheticInode()
	for inode, want := range map[uint64]uint64{100: 100, 200: 100, 300: 100, 7: 7, 1: 1, 0: 0, local: local} {
		if got := s.ShownInode(inode); got != want {
			t.Errorf("%d is shown as %d, want %d", inode, got, want)
		}
	}
	if e := s.LookupByInode(100); e == nil || e.Inode != 300 {
		t.Errorf("the shown number leads to %+v", e)
	}
	// The server still has the first version, under another name: two files, two numbers.
	row("old", 100)
	if a, b := s.ShownInode(300), s.ShownInode(s.LookupByPath("old").Inode); a == b {
		t.Errorf("two files are shown as %d", a)
	}
}

// The number that programs hold leads to the file also when nothing but the
// durable row is left of it.
func TestShownInodeWithoutTheCache(t *testing.T) {
	s, row := shownStore(t)
	row("x", 100)
	s.NoteFileInode("x", 100, 200)
	row("x", 200)
	s.cacheEvicted.Store(true)
	s.mu.Lock()
	clear(s.inodeCache)
	clear(s.pathCache)
	s.mu.Unlock()
	if e := s.LookupByInode(s.ShownInode(200)); e == nil || e.Path != "x" {
		t.Errorf("the handle leads to %+v", e)
	}
}

// Programs keep the first number of a file over any number of saves, and it leads
// to the row of today: a row of the past has another size, and what looks at the
// number again takes the file for a changed one.
func TestShownInodeAfterManySaves(t *testing.T) {
	s, row := shownStore(t)
	row("x", 100)
	for now := uint64(200); now <= 900; now += 100 {
		s.NoteFileInode("x", now-100, now)
		row("x", now)
		for inode := uint64(100); inode <= now; inode += 100 {
			if e := s.LookupByInode(inode); e == nil || e.Inode != now {
				t.Fatalf("after the save that made %d, the number %d leads to %+v", now, inode, e)
			}
		}
	}
	row("y", 900) // renamed
	if e := s.LookupByInode(100); e == nil || e.Path != "y" || e.Inode != 900 {
		t.Errorf("after a rename the first number leads to %+v", e)
	}
}

// A file that was made here has its local number for programs for good, over uploads,
// renames and a teammate's changes, and it leads to the file.
func TestShownInodeOfANewFile(t *testing.T) {
	s, row := shownStore(t)
	local := NewSyntheticInode()
	shows := func(when, name string, inode uint64) {
		t.Helper()
		if got := s.ShownInode(inode); got != local {
			t.Errorf("%s: %d is shown as %x, want %x", when, inode, got, local)
		}
		if e := s.LookupByInode(local); e == nil || e.Path != name {
			t.Errorf("%s: the number leads to %+v", when, e)
		}
	}
	row("x", local)
	shows("new", "x", local)
	s.NoteFileInode("x", local, 100)
	shows("uploaded", "x", local) // the row's number
	row("x", 100)
	shows("the folder is read", "x", 100)
	s.NoteFileInode("x", 100, 200)
	shows("saved again, and the row is still the former one", "x", 100)
	row("x", 200)
	shows("saved again", "x", 200)
	row("y", 200)
	shows("renamed", "y", 200)

	// A teammate's file at the name is another one.
	row("y", 900)
	if got := s.ShownInode(900); got != 900 {
		t.Errorf("another file is shown as %x", got)
	}
}

// Two names in the list never have one number, also when both are versions of a file
// that was made here.
func TestShownInodeOfTwoVersionsOfANewFile(t *testing.T) {
	numbers := func(s *Store, names ...string) (out []uint64) {
		for _, name := range names {
			out = append(out, s.ShownInode(s.LookupByPath(name).Inode))
		}
		return out
	}
	t.Run("the save has the local row", func(t *testing.T) {
		s, row := shownStore(t)
		local := NewSyntheticInode()
		row("x", local)
		s.NoteFileInode("x", local, 100)
		row("old", 100) // renamed there; x is still listed
		if n := numbers(s, "x", "old"); n[0] != local || n[1] != 100 {
			t.Errorf("x and old are shown as %x, want %x and 100", n, local)
		}
	})
	t.Run("a second link", func(t *testing.T) {
		s, row := shownStore(t)
		local, second := NewSyntheticInode(), NewSyntheticInode()
		row("x", local)
		s.NoteFileInode("x", local, 100)
		row("x", 100)
		s.mu.Lock()
		s.noteApartLocked("link", second, 100)
		s.mu.Unlock()
		row("link", second)
		if n := numbers(s, "x", "link"); n[0] != local || n[1] != second {
			t.Errorf("x and its link are shown as %x, want %x and %x", n, local, second)
		}
	})
	t.Run("the save is uploaded as another file", func(t *testing.T) {
		s, row := shownStore(t)
		local := NewSyntheticInode()
		row("x", local)
		s.NoteFileInode("x", local, 100)
		row("x", 100)
		s.NoteFileInode("x", 100, 200)
		row("x", 200)
		row("old", 100)
		if n := numbers(s, "x", "old"); n[0] != local || n[1] != 100 {
			t.Errorf("x and old are shown as %x, want %x and 100", n, local)
		}
	})
}

// A local number counts only when programs saw the file under it. A handle that names a
// path has one too, and the name can have shown the server's number before.
func TestShownInodeIsTheFirstThatProgramsSaw(t *testing.T) {
	s, row := shownStore(t)
	row("x", 100)
	handle, later := NewSyntheticInode(), NewSyntheticInode()
	s.AdoptFileInode("x", handle, 100)
	if got := s.ShownInode(100); got != 100 || !s.SameFile(handle, 100) {
		t.Errorf("a file of the server is shown as %x", got)
	}
	first := NewSyntheticInode()
	row("y", first)
	s.NoteFileInode("y", first, 300)
	row("y", later) // the same file under another local number
	s.NoteFileInode("y", later, 300)
	row("y", 300)
	if got := s.ShownInode(300); got != first {
		t.Errorf("the file is shown as %x, first as %x", got, first)
	}
}

// Another client's event brought the row before the server's number was known.
func TestShownInodeOfARowFromAnEvent(t *testing.T) {
	s, row := shownStore(t)
	local := NewSyntheticInode()
	row("x", local)
	s.RecordSyntheticHandle(local, "x") // a program looked it up
	e := MakeEntry("x", false, 10, time.Now(), 100)
	epoch, err := s.CaptureStoreEpoch()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.bulkInsertBatchWithEpoch([]*Entry{e}, true, &epoch, nil, false, nil); err != nil {
		t.Fatal(err)
	}
	if got := s.ShownInode(100); got != local {
		t.Errorf("the file is shown as %x, before as %x", got, local)
	}
}

// The number of a new file leads to it also when only the durable row is left.
func TestShownInodeOfANewFileWithoutTheCache(t *testing.T) {
	s, row := shownStore(t)
	local, apart := NewSyntheticInode(), NewSyntheticInode()
	row("x", local)
	s.NoteFileInode("x", local, 100)
	row("x", 100)
	row("save", 500)
	s.mu.Lock()
	s.noteApartLocked("former", apart, 500) // the inode is a save's; the number is not
	s.mu.Unlock()
	s.cacheEvicted.Store(true)
	s.mu.Lock()
	clear(s.inodeCache)
	clear(s.pathCache)
	s.mu.Unlock()
	if e := s.LookupByInode(s.ShownInode(100)); e == nil || e.Path != "x" {
		t.Errorf("the handle leads to %+v", e)
	}
	if e := s.LookupByInode(apart); e != nil {
		t.Errorf("the number of a former version leads to %+v", e)
	}
}

// An upload ends. The row can be of the file that the save replaces: a folder read
// brought it back. Programs saw the save's number all the same. The service can die
// right after the commit: the log has the number then, also after it is written anew.
func TestShownInodeAtTheEndOfAnUpload(t *testing.T) {
	for what, replaced := range map[string]bool{"a new name": false, "over another file": true} {
		t.Run(what, func(t *testing.T) {
			s, spool := openStoreWithSpool(t)
			log := filepath.Join(t.TempDir(), "handles.log")
			if err := s.OpenHandleLog(log, false); err != nil {
				t.Fatal(err)
			}
			local := NewSyntheticInode()
			id := seedReadyRow(t, s, spool, "x", 4096)
			at := uint64(local)
			if replaced {
				at = 42
			}
			if err := s.Insert(MakeEntry("x", false, 10, time.Now(), at)); err != nil {
				t.Fatal(err)
			}
			var atCommit []byte
			s.SetOnScanContentInvalidated(func(string, uint64) { atCommit, _ = os.ReadFile(log) }) // before the maps change
			res, err := s.DrainComplete(DrainCommitItem{SpoolID: id, NFSPath: "x", SpoolFile: "/spool/files/x", Size: 4096,
				Mtime: time.Now(), BackingIdentity: "1:77", Inode: local})
			if err != nil || !res.Done {
				t.Fatal(res, err)
			}
			if atCommit == nil { // the row keeps its number, so nothing was dropped
				atCommit, _ = os.ReadFile(log)
			}
			if err := s.Insert(MakeEntry("x", false, 4096, time.Now(), 77)); err != nil {
				t.Fatal(err)
			}
			if got := s.ShownInode(77); got != local {
				t.Errorf("the upload is shown as %x, want %x", got, local)
			}
			for _, when := range []string{"the log as the commit left it", "a log that was written anew"} {
				if when == "a log that was written anew" {
					s.mu.Lock()
					err := s.rewriteHandleLogLocked(log)
					s.mu.Unlock()
					if atCommit, _ = os.ReadFile(log); err != nil {
						t.Fatal(err)
					}
				}
				after, row := shownStore(t)
				copied := filepath.Join(t.TempDir(), "handles.log")
				if err := os.WriteFile(copied, atCommit, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := after.OpenHandleLog(copied, true); err != nil {
					t.Fatal(err)
				}
				row("x", 77)
				if got := after.ShownInode(77); got != local {
					t.Errorf("%s: after a crash the file is shown as %x, want %x", when, got, local)
				}
			}
		})
	}
}

// The number goes with the last handle that carries it, and the table with it.
func TestShownInodeGoesWithItsHandle(t *testing.T) {
	limit := maxSyntheticHandles
	maxSyntheticHandles = 100
	defer func() { maxSyntheticHandles = limit }()
	s, row := shownStore(t)
	kept := NewSyntheticInode()
	row("kept", kept)
	s.NoteFileInode("kept", kept, 7)
	row("kept", 7)
	for i := uint64(0); i < 1000; i++ {
		s.mu.Lock()
		s.noteNumbersLocked("gone", NewSyntheticInode(), 1000+i, true) // uploaded, and gone
		s.mu.Unlock()
	}
	if n := len(s.fileInodes.shown); n != len(s.syntheticHandles) || n > 100 {
		t.Errorf("%d numbers are kept, with room for 100 handles", n)
	}
	if got := s.ShownInode(7); got != kept {
		t.Errorf("a listed file is shown as %x, want %x", got, kept)
	}
}

// A handle that is known gets the name that it is given out for now.
func TestLocalHandleOfARenamedFile(t *testing.T) {
	s, _ := shownStore(t)
	local := NewSyntheticInode()
	for _, name := range []string{"a", "a", "b"} {
		s.RecordSyntheticHandle(local, name)
		if at, _ := s.SyntheticHandlePath(local); at != name {
			t.Errorf("the handle leads to %q, want %q", at, name)
		}
	}
}

// A model of what programs hold, over a working day: every number that a name showed
// leads to the file that it was shown for, or nowhere.
func TestNoNumberLeadsToAnotherFile(t *testing.T) {
	s, _ := shownStore(t)
	rows, files := map[string]uint64{}, map[string]string{} // name -> inode of the row, name -> file
	held := map[uint64]string{}                             // number that a program got -> its file
	server := uint64(0)
	row := func(name string, inode uint64) {
		if err := s.Insert(MakeEntry(name, false, 10, time.Now(), inode)); err != nil {
			t.Fatal(err)
		}
		rows[name] = inode
	}
	look := func(name string) {
		n := s.ShownInode(rows[name])
		s.RecordSyntheticHandle(n, name)
		if was, ok := held[n]; ok && was != files[name] {
			t.Errorf("the number %x of file %s is shown for file %s too", n, was, files[name])
		}
		held[n] = files[name]
	}
	made := func(name, file string) { files[name] = file; row(name, NewSyntheticInode()); look(name) }
	uploaded := func(name string) {
		server += 100
		s.mu.Lock()
		s.noteNumbersLocked(name, rows[name], server, true)
		s.mu.Unlock()
		row(name, server)
		look(name)
	}
	renamed := func(from, to string) {
		inode, file := rows[from], files[from]
		delete(rows, from)
		delete(files, from)
		files[to] = file
		row(to, inode)
		look(to)
	}
	theirs := func(name, file string) { server += 100; files[name] = file; row(name, server); look(name) }
	for _, step := range []struct {
		what string
		do   func()
	}{
		{"a is made", func() { made("a", "A1") }},
		{"a is uploaded", func() { uploaded("a") }},
		{"a is saved in place", func() { uploaded("a") }},
		{"a is renamed to b", func() { renamed("a", "b") }},
		{"another a is made", func() { made("a", "A2") }},
		{"the other a is uploaded", func() { uploaded("a") }},
		{"a teammate makes c", func() { theirs("c", "C1") }},
		{"c is saved in place", func() { uploaded("c") }},
		{"c.tmp is made", func() { made("c.tmp", "C2") }},
		{"c.tmp is uploaded", func() { uploaded("c.tmp") }},
		{"c.tmp is renamed over c", func() { renamed("c.tmp", "c") }},
		{"a teammate replaces b", func() { theirs("b", "B1") }},
		{"b is saved in place", func() { uploaded("b") }},
		{"a is renamed to d", func() { renamed("a", "d") }},
		{"a third a is made", func() { made("a", "A3") }},
		{"the third a is uploaded", func() { uploaded("a") }},
		{"d is saved in place", func() { uploaded("d") }},
		{"a teammate deletes d", func() {
			delete(rows, "d")
			delete(files, "d")
			s.DeleteFromCache("d")
			if err := s.Delete("d"); err != nil {
				t.Fatal(err)
			}
		}},
		{"a is saved in place again", func() { uploaded("a") }},
	} {
		step.do()
		for number, file := range held {
			if e := s.LookupByInode(number); e != nil && s.SameFile(number, e.Inode) && files[e.Path] != file {
				t.Errorf("%s: the number %x of file %s leads to %s, which is file %q", step.what, number, file, e.Path, files[e.Path])
			}
		}
		for name, inode := range rows {
			if e := s.LookupByInode(s.ShownInode(inode)); e == nil || e.Path != name {
				t.Errorf("%s: the number that %s shows leads to %+v", step.what, name, e)
			}
		}
	}
}
