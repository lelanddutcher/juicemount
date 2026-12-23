package metadata

import (
	"testing"
	"time"
)

// Another client renames d to e and makes a new d. One folder read brings both,
// in any order. The number of the old d first leads to the new d, and that must
// not make the new d's row go when e's arrives.
func TestNewFolderAtTheOldNameOfARenamedOneIsListed(t *testing.T) {
	now := time.Now()
	for _, order := range [][]*Entry{
		{MakeEntry("d", true, 0, now, 20), MakeEntry("e", true, 0, now, 10)},
		{MakeEntry("e", true, 0, now, 10), MakeEntry("d", true, 0, now, 20)},
	} {
		s := openTestStore(t)
		if err := s.Insert(MakeEntry("d", true, 0, now, 10)); err != nil {
			t.Fatal(err)
		}
		for _, e := range order {
			if err := s.Insert(e); err != nil {
				t.Fatal(err)
			}
		}
		for name, inode := range map[string]uint64{"d": 20, "e": 10} {
			if e := s.LookupByPath(name); e == nil || e.Inode != inode {
				t.Errorf("first %s: %s is %+v, want inode %d", order[0].Path, name, e, inode)
			}
			if e := s.LookupByInode(inode); e == nil || e.Path != name {
				t.Errorf("first %s: inode %d leads to %+v, want %s", order[0].Path, inode, e, name)
			}
		}
	}
}
