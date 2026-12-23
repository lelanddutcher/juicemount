package metadata

import (
	"path/filepath"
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
