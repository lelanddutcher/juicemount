package wire

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestRoundTrips(t *testing.T) {
	var b bytes.Buffer
	if err := WriteRequest(&b, Request{Op: OpGetAttr, Class: ClassMeta, Flags: 2, DeadlineMs: 900, Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if b.Len() != RequestHeaderLen+1 {
		t.Fatalf("request length %d", b.Len())
	}
	r, err := ReadRequest(&b)
	if err != nil || r.Op != OpGetAttr || r.Class != ClassMeta || r.Flags != 2 || r.DeadlineMs != 900 || string(r.Body) != "x" {
		t.Fatalf("request %+v %v", r, err)
	}
	if err := WriteReply(&b, Reply{Status: 2, Flags: 1, Body: []byte("yz")}); err != nil {
		t.Fatal(err)
	}
	p, err := ReadReply(&b)
	if err != nil || p.Status != 2 || p.Flags != 1 || string(p.Body) != "yz" {
		t.Fatalf("reply %+v %v", p, err)
	}
	if err := WriteStartMessage(&b, StartMessage{Token: "ab", MetaPassword: "p"}); err != nil {
		t.Fatal(err)
	}
	m, err := ReadStartMessage(&b)
	if err != nil || m.Token != "ab" || m.MetaPassword != "p" {
		t.Fatalf("start %+v %v", m, err)
	}
}

func TestBounds(t *testing.T) {
	if err := WriteRequest(&bytes.Buffer{}, Request{Body: make([]byte, MaxRequestBody+1)}); err != ErrTooLarge {
		t.Fatalf("large request written: %v", err)
	}
	h := make([]byte, RequestHeaderLen)
	binary.BigEndian.PutUint32(h[8:], MaxRequestBody+1)
	if _, err := ReadRequest(bytes.NewReader(h)); err != ErrTooLarge {
		t.Fatalf("large request read: %v", err)
	}
	h = make([]byte, ReplyHeaderLen)
	binary.BigEndian.PutUint32(h[8:], MaxReplyBody+1)
	if _, err := ReadReply(bytes.NewReader(h)); err != ErrTooLarge {
		t.Fatalf("large reply read: %v", err)
	}
	if _, err := ReadStartMessage(bytes.NewReader([]byte{0xff, 0xff, 0xff, 0xff})); err != ErrTooLarge {
		t.Fatalf("large start message read: %v", err)
	}
}

func TestStep2BinaryArgs(t *testing.T) {
	ra := ReadArgs{Inode: 1<<40 + 3, Handle: 77, Offset: 1<<33 + 5, Length: MaxReadLength}
	b := ra.Encode()
	if len(b) != ReadArgsLen || ReadArgsLen != 28 {
		t.Fatalf("read args %d bytes", len(b))
	}
	if got, err := DecodeReadArgs(b); err != nil || got != ra {
		t.Fatalf("read args %+v %v", got, err)
	}
	pa := PrefetchArgs{Inode: 9, Offset: 64 << 20, Length: MaxPrefetchLength}
	b = pa.Encode()
	if len(b) != PrefetchArgsLen || PrefetchArgsLen != 24 {
		t.Fatalf("prefetch args %d bytes", len(b))
	}
	if got, err := DecodePrefetchArgs(b); err != nil || got != pa {
		t.Fatalf("prefetch args %+v %v", got, err)
	}
	for _, n := range []int{0, 1, 23, 25, 27, 29} {
		if _, err := DecodeReadArgs(make([]byte, n)); n != ReadArgsLen && err != ErrBadLength {
			t.Fatalf("read args of %d bytes: %v", n, err)
		}
		if _, err := DecodePrefetchArgs(make([]byte, n)); n != PrefetchArgsLen && err != ErrBadLength {
			t.Fatalf("prefetch args of %d bytes: %v", n, err)
		}
	}
	for op, name := range map[Op]string{
		OpOpen: "open", OpRead: "read", OpRelease: "release", OpPrefetch: "prefetch",
		OpControl: "control", OpLookup: "lookup", OpReadDir: "readdir", OpReadlink: "readlink", OpStatFS: "statfs",
		OpMkdir: "mkdir", OpUnlink: "unlink", OpRmdir: "rmdir", OpRename: "rename", OpSetAttr: "setattr",
		OpSymlink: "symlink", OpLink: "link", OpCreate: "create", OpWrite: "write", OpFsync: "fsync",
	} {
		if op.String() != name {
			t.Fatalf("op %d is %q", op, op.String())
		}
	}
	if ProtoMinor != 4 || OpOpen != 6 || OpRead != 7 || OpRelease != 8 || OpPrefetch != 9 || OpControl != 10 ||
		OpLookup != 11 || OpReadDir != 12 || OpReadlink != 13 || OpStatFS != 14 ||
		OpMkdir != 15 || OpUnlink != 16 || OpRmdir != 17 || OpRename != 18 || OpSetAttr != 19 ||
		OpSymlink != 20 || OpLink != 21 || OpCreate != 22 || OpWrite != 23 || OpFsync != 24 {
		t.Fatal("protocol numbers moved")
	}
	for _, payload := range [][]byte{nil, {1, 2, 3, 4}} {
		enc := EncodeControl(1107, payload)
		cmd, got, err := DecodeControl(enc)
		if err != nil || cmd != 1107 || !bytes.Equal(got, payload) {
			t.Fatalf("DecodeControl(%x) = %d, %x, %v", enc, cmd, got, err)
		}
	}
	for _, n := range []int{0, 1, 2, 3} {
		if _, _, err := DecodeControl(make([]byte, n)); err != ErrBadLength {
			t.Fatalf("DecodeControl(%d bytes) = %v, want ErrBadLength", n, err)
		}
	}
}

func TestLargeReplyVectoredAndReadInto(t *testing.T) {
	var b bytes.Buffer
	body := bytes.Repeat([]byte{0xA5}, 1<<20)
	if err := WriteReply(&b, Reply{Status: 0, Body: body}); err != nil {
		t.Fatal(err)
	}
	dst := make([]byte, 2<<20)
	st, n, err := ReadReplyInto(&b, dst)
	if err != nil || st != 0 || n != len(body) || !bytes.Equal(dst[:n], body) {
		t.Fatalf("read into: status %d n %d err %v", st, n, err)
	}
	if err := WriteReply(&b, Reply{Body: body}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadReplyInto(&b, make([]byte, 10)); err != ErrTooLarge {
		t.Fatalf("over-long body: %v", err)
	}
}

func TestStep5WriteWireAndFlags(t *testing.T) {
	if OpenFlagWrite != 1 || OpenFlagTrunc != 2 || CreateFlagExcl != 1 || CreateFlagTrunc != 2 ||
		RenameFlagNoReplace != 1 || RenameFlagExchange != 2 ||
		SetAttrMode != 1<<0 || SetAttrUid != 1<<1 || SetAttrGid != 1<<2 || SetAttrSize != 1<<3 ||
		SetAttrAtime != 1<<4 || SetAttrMtime != 1<<5 || SetAttrAtimeNow != 1<<7 || SetAttrMtimeNow != 1<<8 {
		t.Fatal("portable bitflag constants changed")
	}

	payload := bytes.Repeat([]byte{0x5C}, MaxWriteChunk)
	enc := EncodeWrite(0x1122334455667788, 1<<35+9, payload)
	if len(enc) != WriteHeaderLen+MaxWriteChunk {
		t.Fatalf("EncodeWrite len = %d", len(enc))
	}
	var b bytes.Buffer
	if err := WriteRequest(&b, Request{Op: OpWrite, Class: ClassWrite, Body: enc}); err != nil {
		t.Fatalf("WriteRequest(1MiB OpWrite): %v", err)
	}
	req, err := ReadRequest(&b)
	if err != nil {
		t.Fatalf("ReadRequest(1MiB OpWrite): %v", err)
	}
	fh, off, data, err := DecodeWrite(req.Body)
	if err != nil || fh != 0x1122334455667788 || off != 1<<35+9 || !bytes.Equal(data, payload) {
		t.Fatalf("DecodeWrite = %#x, %#x, len=%d, err=%v", fh, off, len(data), err)
	}
	for _, n := range []int{0, 1, 15} {
		if _, _, _, err := DecodeWrite(make([]byte, n)); err != ErrBadLength {
			t.Fatalf("DecodeWrite(%d) = %v, want ErrBadLength", n, err)
		}
	}
	oversize := EncodeWrite(1, 0, make([]byte, MaxWriteChunk+1))
	if err := WriteRequest(&bytes.Buffer{}, Request{Op: OpWrite, Body: oversize}); err != ErrTooLarge {
		t.Fatalf("WriteRequest(MaxWriteChunk+1) = %v, want ErrTooLarge", err)
	}

	rep := EncodeWriteReply(1048576)
	got, err := DecodeWriteReply(rep)
	if err != nil || got != 1048576 {
		t.Fatalf("DecodeWriteReply = %d, %v", got, err)
	}
	for _, n := range []int{0, 3, 5} {
		if _, err := DecodeWriteReply(make([]byte, n)); err != ErrBadLength {
			t.Fatalf("DecodeWriteReply(%d) = %v, want ErrBadLength", n, err)
		}
	}

	// H-1: bulk OpControl (ClassBulk) permits up to MaxBulkControlBody; ClassCtl stays capped at MaxRequestBody.
	bulkCtl := EncodeControl(1104, make([]byte, 100<<10))
	var cb bytes.Buffer
	if err := WriteRequest(&cb, Request{Op: OpControl, Class: ClassBulk, Body: bulkCtl}); err != nil {
		t.Fatalf("WriteRequest(100KiB ClassBulk OpControl): %v", err)
	}
	if req, err := ReadRequest(&cb); err != nil || len(req.Body) != len(bulkCtl) {
		t.Fatalf("ReadRequest(100KiB ClassBulk OpControl) = len=%d err=%v", len(req.Body), err)
	}
	if err := WriteRequest(&bytes.Buffer{}, Request{Op: OpControl, Class: ClassCtl, Body: bulkCtl}); err != ErrTooLarge {
		t.Fatalf("WriteRequest(100KiB ClassCtl OpControl) = %v, want ErrTooLarge", err)
	}
	if err := WriteRequest(&bytes.Buffer{}, Request{Op: OpControl, Class: ClassBulk, Body: make([]byte, MaxBulkControlBody+1)}); err != ErrTooLarge {
		t.Fatalf("WriteRequest(MaxBulkControlBody+1) = %v, want ErrTooLarge", err)
	}
}
