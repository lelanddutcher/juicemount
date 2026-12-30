package nfs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
)

// freshLookupFS knows the name only after the folder was read.
type freshLookupFS struct {
	*mockFS
	changed bool // the folder has a change that is not read
	read    int
	asked   []string
}

func (f *freshLookupFS) Lstat(name string) (os.FileInfo, error) {
	if name == "f.bin" {
		return &mockFileInfo{name: name, dir: true, mode: os.ModeDir | 0755}, nil
	}
	return &mockFileInfo{name: name, size: 5, mode: 0644}, nil
}

func (f *freshLookupFS) StatCacheOnly(name string) (os.FileInfo, bool) {
	if name == "f.bin" {
		return &mockFileInfo{name: name, dir: true, mode: os.ModeDir | 0755}, true
	}
	return nil, f.read > 0
}

func (f *freshLookupFS) FolderChanged(dir string) {
	f.asked = append(f.asked, dir)
	if f.changed {
		f.read++
	}
}

// A name that the list does not have, in a folder with a change that is not
// read: the LOOKUP has the folder read and looks again, before it says NOENT.
// It looks again after every wait: another program of this Mac can have made
// the file meanwhile, and then no read of the folder is told of.
func TestLookupMissReadsAChangedFolderFirst(t *testing.T) {
	for _, changed := range []bool{true, false} {
		fs := &freshLookupFS{mockFS: &mockFS{}, changed: changed}
		h := &mockHandler{fs: fs} // its handles mean the folder "f.bin"
		w := &response{responded: true, writer: new(bytes.Buffer), req: &request{Body: xdrBody(t, DirOpArg{Handle: []byte{1}, Filename: []byte("new.mov")})}}
		err := onLookup(context.Background(), w, h)
		if len(fs.asked) != 1 || fs.asked[0] != "f.bin" {
			t.Fatalf("changed=%v: the folder was asked about %q, want once about f.bin", changed, fs.asked)
		}
		if changed && err != nil {
			t.Fatalf("the folder was read and has the name, and the LOOKUP says %v", err)
		}
		if !changed && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("no change, no such name, and the LOOKUP says %v", err)
		}
	}
}
