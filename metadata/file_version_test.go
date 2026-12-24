package metadata

import (
	"encoding/binary"
	"errors"
	"testing"
)

// attrBlob is a JuiceFS inode attribute as meta.Attr.Marshal writes it.
func attrBlob(atime, mtime, ctime int64, nlink uint32, length uint64) []byte {
	b := make([]byte, 71)
	binary.BigEndian.PutUint64(b[11:], uint64(atime))
	binary.BigEndian.PutUint64(b[23:], uint64(mtime))
	binary.BigEndian.PutUint64(b[35:], uint64(ctime))
	binary.BigEndian.PutUint32(b[47:], nlink)
	binary.BigEndian.PutUint64(b[51:], length)
	return b
}

func folderEntryOf(inode uint32) []byte {
	b := make([]byte, 9)
	b[0] = 1
	binary.BigEndian.PutUint32(b[5:], inode)
	return b
}

// The version of a file moves with its dates of change, its length and its
// link count, and not when somebody only reads it.
func TestFileVersionMovesWithEveryChangeOfContent(t *testing.T) {
	base, err := fileVersion(folderEntryOf(7), attrBlob(100, 200, 200, 1, 9), 7)
	if err != nil {
		t.Fatal(err)
	}
	for name, attr := range map[string][]byte{
		"written in place":                     attrBlob(100, 201, 201, 1, 9),
		"only the date of the content moved":   attrBlob(100, 201, 200, 1, 9),
		"other length":                         attrBlob(100, 200, 200, 1, 10),
		"changed, date set back (ctime moves)": attrBlob(100, 200, 205, 1, 9),
		"a second link":                        attrBlob(100, 200, 200, 2, 9),
	} {
		v, err := fileVersion(folderEntryOf(7), attr, 7)
		if err != nil || v == base {
			t.Errorf("%s: version %q (error %v), want another one than before", name, v, err)
		}
	}
	if v, err := fileVersion(folderEntryOf(7), attrBlob(999, 200, 200, 1, 9), 7); err != nil || v != base {
		t.Errorf("a read (atime) moved the version: %q, error %v", v, err)
	}
}

// A name that leads to another file, or a file without a link, is no version
// at all: the caller must not take it for "unchanged".
func TestFileVersionOfAnotherFile(t *testing.T) {
	attr := attrBlob(100, 200, 200, 1, 9)
	if _, err := fileVersion(folderEntryOf(8), attr, 7); !errors.Is(err, ErrOtherFile) {
		t.Errorf("the name leads to inode 8, asked about 7: error %v, want ErrOtherFile", err)
	}
	if _, err := fileVersion(folderEntryOf(7), attrBlob(100, 200, 200, 0, 9), 7); !errors.Is(err, ErrOtherFile) {
		t.Errorf("a file with no link left: error %v, want ErrOtherFile", err)
	}
	if _, err := fileVersion([]byte("short"), attr, 7); !errors.Is(err, ErrMirrorConflict) {
		t.Errorf("a broken folder entry: error %v", err)
	}
	if _, err := fileVersion(folderEntryOf(7), attr[:40], 7); !errors.Is(err, ErrMirrorConflict) {
		t.Errorf("a short attribute: error %v", err)
	}
}
