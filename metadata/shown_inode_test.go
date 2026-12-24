package metadata

import (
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
