package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"testing"

	billy "github.com/go-git/go-billy/v5"
)

// readOnlyFS is one folder with rights of its own, known to the cache, and in it
// the file "there.mov".
type readOnlyFS struct {
	*modeFS
	folder os.FileMode
}

func (f *readOnlyFS) StatCacheOnly(name string) (os.FileInfo, bool) {
	switch name {
	case "f.bin":
		return &mockFileInfo{name: name, mode: os.ModeDir | f.folder, dir: true}, true
	case "f.bin/there.mov":
		return &mockFileInfo{name: "there.mov", mode: 0o644}, true
	}
	return nil, false
}

func (f *readOnlyFS) MkdirAll(string, os.FileMode) error {
	f.calls = append(f.calls, "MkdirAll")
	return nil
}

type namedHandler struct {
	mockHandler
	name string
}

func (h *namedHandler) FromHandle([]byte) (billy.Filesystem, []string, error) {
	return h.fs, []string{h.name}, nil
}

type askedFS struct {
	*mockFS
	asked []string
}

func (f *askedFS) AccessAsked(name string) { f.asked = append(f.asked, name) }

// A program that opens a read-only file for writing gets the error at once: the
// client asks with ACCESS and needs EXTEND for that. MODIFY stays: macOS wants it
// for the chmod that makes the file writable again.
func TestAccessOfReadOnlyThings(t *testing.T) {
	const all, extend = uint32(0x3f), uint32(0x8)
	for _, c := range []struct {
		name string
		mode os.FileMode
		want uint32
	}{
		{"clip.mov", 0o644, all},
		{"clip.mov", 0o600, all},
		{"clip.mov", 0o200, all},
		{"clip.mov", 0o444, all &^ extend},
		{"clip.mov", 0o400, all &^ extend},
		{"clip.mov", 0o466, all &^ extend}, // the owner's part counts
		{"clip.mov", 0, all},               // not known
		{"._clip.mov", 0o444, all},         // a Finder tag of a read-only file
		{"folder", os.ModeDir | 0o755, all},
		{"folder", os.ModeDir | 0o555, all &^ extend},
		{"link", os.ModeSymlink | 0o555, all},
	} {
		fs := &askedFS{mockFS: &mockFS{lstatInfo: &mockFileInfo{name: c.name, mode: c.mode, dir: c.mode.IsDir()}}}
		out := &bytes.Buffer{}
		w := &response{conn: &conn{Server: &Server{}}, writer: out, req: &request{Body: xdrBody(t, struct {
			Handle []byte
			Mask   uint32
		}{[]byte{1, 2, 3, 4}, all})}}
		if err := onAccess(context.Background(), w, &namedHandler{mockHandler{fs: fs}, c.name}); err != nil {
			t.Fatal(err)
		}
		if len(fs.asked) != 1 || fs.asked[0] != c.name {
			t.Errorf("the filesystem heard of %q, want %s", fs.asked, c.name) // it learns the rights then
		}
		reply := out.Bytes()
		if got := binary.BigEndian.Uint32(reply[len(reply)-4:]); got != c.want {
			t.Errorf("%s %v: ACCESS = %#x, want %#x", c.name, c.mode, got, c.want)
		}
	}
}

// A client keeps the answer of ACCESS for a while. A new entry in a folder that
// became read-only meanwhile is refused too, not taken and never uploaded.
func TestNewEntryInAReadOnlyFolder(t *testing.T) {
	for _, c := range []struct {
		folder os.FileMode
		file   string
		want   NFSStatus
	}{
		{0o755, "new.mov", NFSStatusOk},
		{0, "new.mov", NFSStatusOk}, // not known
		{0o555, "new.mov", NFSStatusAccess},
		{0o555, "there.mov", NFSStatusOk}, // no new entry
	} {
		fs := &readOnlyFS{newModeFS(), c.folder}
		body := xdrBody(t, DirOpArg{Handle: []byte{1}, Filename: []byte(c.file)}, uint32(CreateUnchecked), emptySattr)
		w := &response{conn: &conn{Server: &Server{}}, writer: &bytes.Buffer{}, req: &request{Body: body}}
		if got := wireStatus(t, w, onCreate(context.Background(), w, &mockHandler{fs: fs})); got != c.want {
			t.Errorf("CREATE %s in a folder with %o: %v, want %v", c.file, c.folder, got, c.want)
		}
		if made := len(fs.hows) == 1; made != (c.want == NFSStatusOk) {
			t.Errorf("CREATE %s in a folder with %o reached the filesystem: %v", c.file, c.folder, made)
		}
		if c.file != "new.mov" {
			continue
		}
		fs.calls = nil
		w.req = &request{Body: xdrBody(t, DirOpArg{Handle: []byte{1}, Filename: []byte("sub")}, emptySattr)}
		if got := wireStatus(t, w, onMkdir(context.Background(), w, &mockHandler{fs: fs})); got != c.want {
			t.Errorf("MKDIR in a folder with %o: %v, want %v", c.folder, got, c.want)
		}
		if made := len(fs.calls) == 1; made != (c.want == NFSStatusOk) {
			t.Errorf("MKDIR in a folder with %o reached the filesystem: %v", c.folder, made)
		}
	}
}
