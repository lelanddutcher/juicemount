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
	} {
		if op.String() != name {
			t.Fatalf("op %d is %q", op, op.String())
		}
	}
	if ProtoMinor != 3 || OpOpen != 6 || OpRead != 7 || OpRelease != 8 || OpPrefetch != 9 || OpControl != 10 ||
		OpLookup != 11 || OpReadDir != 12 || OpReadlink != 13 || OpStatFS != 14 {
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
