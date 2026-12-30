package nfs

import (
	"bytes"
	"context"
	"os"
	"testing"

	billy "github.com/go-git/go-billy/v5"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

type nilCachedInfoFile struct {
	eofTestFile
}

func (f *nilCachedInfoFile) CachedInfo() os.FileInfo { return nil }

type countingStatFS struct {
	*eofTestFS
	lstatCalls int
	statCalls  int
}

func (f *countingStatFS) Lstat(name string) (os.FileInfo, error) {
	f.lstatCalls++
	return &mockFileInfo{name: name, size: f.size}, nil
}

func (f *countingStatFS) Stat(name string) (os.FileInfo, error) {
	f.statCalls++
	return &mockFileInfo{name: name, size: f.size}, nil
}

// A handle that implements CachedInfoProvider owns its descriptor/snapshot
// attributes. When it cannot supply attributes (CachedInfo returns nil),
// onRead must omit post_op_attr rather than issuing a separate path-based
// Lstat that could describe a different file.
func TestOnReadNeverFallsBackToPathLstatForCachedInfoProvider(t *testing.T) {
	file := &nilCachedInfoFile{eofTestFile: eofTestFile{body: []byte("old-bytes")}}
	fs := &countingStatFS{eofTestFS: &eofTestFS{file: file, size: 999}}

	var args bytes.Buffer
	if err := xdr.Write(&args, nfsReadArgs{Handle: []byte{1}, Count: 64}); err != nil {
		t.Fatal(err)
	}
	w := newTestResponse(args.Bytes())
	if err := onRead(context.Background(), w, &mockHandler{fs: fs}); err != nil {
		t.Fatalf("onRead = %v", err)
	}
	if fs.lstatCalls != 0 {
		t.Fatalf("onRead fell back to path Lstat %d times for CachedInfoProvider", fs.lstatCalls)
	}

	r := bytes.NewReader(replyBodyAfterRPCHeader(t, w.writer.Bytes()))
	status, err := xdr.ReadUint32(r)
	if err != nil || status != uint32(NFSStatusOk) {
		t.Fatalf("status = (%d, %v), want NFSStatusOk", status, err)
	}
	hasAttrs, err := xdr.ReadUint32(r)
	if err != nil {
		t.Fatal(err)
	}
	if hasAttrs != 0 {
		t.Fatalf("post_op_attr present (%d), want absent (0) when CachedInfo returns nil", hasAttrs)
	}
	count, err := xdr.ReadUint32(r)
	if err != nil || count != uint32(len("old-bytes")) {
		t.Fatalf("count = (%d, %v), want %d", count, err, len("old-bytes"))
	}
	eofFlag, err := xdr.ReadUint32(r)
	if err != nil || eofFlag != 1 {
		t.Fatalf("eof = (%d, %v), want 1", eofFlag, err)
	}
	data, err := xdr.ReadOpaque(r)
	if err != nil || string(data) != "old-bytes" {
		t.Fatalf("data = (%q, %v), want %q", data, err, "old-bytes")
	}
}

// Handles that do not implement CachedInfoProvider keep the legacy tryStat
// fallback for post_op_attr.
func TestOnReadKeepsTryStatForPlainBillyFile(t *testing.T) {
	file := &plainReadFile{body: []byte("plain")}
	fs := &countingStatFS{eofTestFS: &eofTestFS{file: file, size: int64(len(file.body))}}

	var args bytes.Buffer
	if err := xdr.Write(&args, nfsReadArgs{Handle: []byte{1}, Count: 64}); err != nil {
		t.Fatal(err)
	}
	w := newTestResponse(args.Bytes())
	if err := onRead(context.Background(), w, &mockHandler{fs: fs}); err != nil {
		t.Fatalf("onRead = %v", err)
	}
	if fs.lstatCalls != 1 {
		t.Fatalf("lstatCalls = %d, want 1", fs.lstatCalls)
	}
	r := bytes.NewReader(replyBodyAfterRPCHeader(t, w.writer.Bytes()))
	status, _ := xdr.ReadUint32(r)
	hasAttrs, _ := xdr.ReadUint32(r)
	if status != uint32(NFSStatusOk) || hasAttrs != 1 {
		t.Fatalf("status=%d hasAttrs=%d, want (0, 1)", status, hasAttrs)
	}
}

type plainReadFile struct {
	trackFile
	body []byte
}

func (f *plainReadFile) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(f.body)) {
		return 0, os.ErrNotExist
	}
	n := copy(p, f.body[off:])
	return n, nil
}

var _ billy.File = (*plainReadFile)(nil)
