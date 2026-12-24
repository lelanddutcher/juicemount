package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/memfs"
	"github.com/go-git/go-billy/v5/util"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// movingHandler resolves the handle to the former name first: another client
// renames the folder between that and the request's own look at the file.
type movingHandler struct {
	mockHandler
	names [][]string
}

func (h *movingHandler) FromHandle([]byte) (billy.Filesystem, []string, error) {
	at := h.names[0]
	if len(h.names) > 1 {
		h.names = h.names[1:]
	}
	return h.fs, at, nil
}

type commitFS struct {
	billy.Filesystem
	committed string
	turns     []string // that WRITEs have now
}

func (c *commitFS) WriteTurn(_ context.Context, name string, _ func()) (func(), error) {
	if len(c.turns) != 0 {
		return nil, errors.New("the WRITE has a turn already")
	}
	c.turns = append(c.turns, name)
	return func() { c.turns = slices.DeleteFunc(c.turns, func(had string) bool { return had == name }) }, nil
}

func (c *commitFS) CommitFile(name string) error {
	c.committed = name
	return nil
}

func TestARequestFollowsARenameThatOvertookIt(t *testing.T) {
	fs := memfs.New()
	if err := util.WriteFile(fs, "Day1_selects/a.mov", []byte("bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	args := func(v any) []byte {
		var b bytes.Buffer
		if err := xdr.Write(&b, v); err != nil {
			t.Fatal(err)
		}
		return b.Bytes()
	}
	for name, c := range map[string]struct {
		run   func(context.Context, *response, Handler) error
		args  []byte
		names [][]string
	}{
		"GETATTR": {onGetAttr, args([]byte{1}), [][]string{{"Day1", "a.mov"}, {"Day1_selects", "a.mov"}}},
		"READ":    {onRead, args(nfsReadArgs{Handle: []byte{1}, Count: 64}), [][]string{{"Day1", "a.mov"}, {"Day1_selects", "a.mov"}}},
		"LOOKUP":  {onLookup, args(DirOpArg{Handle: []byte{1}, Filename: []byte("a.mov")}), [][]string{{"Day1"}, {"Day1_selects"}}},
	} {
		w := newTestResponse(c.args)
		if err := c.run(context.Background(), w, &movingHandler{mockHandler{fs: fs}, c.names}); err != nil {
			t.Errorf("%s: %v, want the file at its new path", name, err)
			continue
		}
		if status := binary.BigEndian.Uint32(replyBodyAfterRPCHeader(t, w.writer.Bytes())); status != 0 {
			t.Errorf("%s: status %d", name, status)
		}
	}
	for name, c := range map[string]struct {
		run  func(context.Context, *response, Handler) error
		args []byte
	}{
		"WRITE":   {onWrite, args(writeArgs{Handle: []byte{1}, Count: 5, Data: []byte("BYTES")})},
		"SETATTR": {onSetAttr, slices.Concat(args([]byte{1}), args([6]uint32{0, 0, 0, 0, 0, 0}), args(uint32(0)))},
		"COMMIT":  {onCommit, args([]byte{1})},
	} {
		w := newTestResponse(c.args)
		h := &movingHandler{mockHandler{fs: &commitFS{Filesystem: fs}}, [][]string{{"Day1", "a.mov"}, {"Day1_selects", "a.mov"}}}
		if err := c.run(context.Background(), w, h); err != nil {
			t.Errorf("%s: %v, want the file at its new path", name, err)
		} else if at := h.fs.(*commitFS).committed; name == "COMMIT" && at != "Day1_selects/a.mov" {
			t.Errorf("COMMIT ended at %q, want the file's new path", at)
		} else if left := h.fs.(*commitFS).turns; len(left) != 0 {
			t.Errorf("%s still has the turn at %q", name, left)
		}
	}
	if got, err := util.ReadFile(fs, "Day1_selects/a.mov"); err != nil || string(got) != "BYTES" {
		t.Errorf("the file holds %q, %v after the WRITE", got, err)
	}
	if _, err := fs.Stat("Day1/a.mov"); err == nil {
		t.Error("the WRITE made the former name again")
	}
	gone := &movingHandler{mockHandler{fs: fs}, [][]string{{"Day1", "a.mov"}}}
	if err := onGetAttr(context.Background(), newTestResponse(args([]byte{1})), gone); err == nil {
		t.Error("a file that is gone was found")
	}
}

// A new name that is gone again when the reply is made has no handle. The
// protocol says so with a flag, not with a handle of no bytes.
func TestAnEmptyHandleIsNoHandle(t *testing.T) {
	for _, c := range []struct{ handle, want []byte }{
		{nil, []byte{0, 0, 0, 0}},
		{[]byte{7, 8, 9, 10}, []byte{0, 0, 0, 1, 0, 0, 0, 4, 7, 8, 9, 10}},
	} {
		var b bytes.Buffer
		if err := writeHandleFollows(&b, c.handle); err != nil || !bytes.Equal(b.Bytes(), c.want) {
			t.Errorf("handle %v is written as %v, %v, want %v", c.handle, b.Bytes(), err, c.want)
		}
	}
}

// secondLookFails is a handler that cannot tell where the file is once the
// COMMIT has run.
type secondLookFails struct {
	mockHandler
	looks int
}

func (h *secondLookFails) FromHandle([]byte) (billy.Filesystem, []string, error) {
	if h.looks++; h.looks > 1 {
		return nil, nil, ErrFUSETimeout
	}
	return h.fs, []string{"Day1", "a.mov"}, nil
}

// COMMIT may only say OK when the file is still at the name it committed.
func TestACommitThatCannotTellIsNotOK(t *testing.T) {
	fs := memfs.New()
	if err := util.WriteFile(fs, "Day1/a.mov", []byte("bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err := xdr.Write(&b, []byte{1}); err != nil {
		t.Fatal(err)
	}
	h := &secondLookFails{mockHandler: mockHandler{fs: &commitFS{Filesystem: fs}}}
	if err := onCommit(context.Background(), newTestResponse(b.Bytes()), h); !errors.Is(err, ErrFUSETimeout) {
		t.Errorf("COMMIT = %v after %d looks, want the error of the second look", err, h.looks)
	}
}
