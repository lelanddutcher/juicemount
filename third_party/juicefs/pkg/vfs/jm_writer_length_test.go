package vfs

import (
	"bytes"
	"encoding/binary"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/prometheus/client_golang/prometheus"
)

// jmHeldFile is a file of size bytes whose writer stays open after the save, as
// on macOS while the app reads the file. peer is another client.
func jmHeldFile(t *testing.T, size int) (v, peer *VFS, ctx Context, ino Ino, fh uint64) {
	t.Helper()
	v = pinVFS(t)
	reg := prometheus.NewRegistry()
	peer = NewVFS(v.Conf, v.Meta, v.Store, prometheus.WrapRegistererWithPrefix("juicefs_", reg), reg)
	ctx = NewLogContext(meta.NewContext(10, 1, []uint32{2, 3}))
	fe, fh, e := v.Create(ctx, 1, "held", 0644, 0, syscall.O_RDWR)
	if e != 0 {
		t.Fatal(e)
	}
	ino = fe.Inode
	t.Cleanup(func() { v.Release(ctx, ino, fh) })
	jmMustWrite(t, v, ctx, ino, fh, bytes.Repeat([]byte{'a'}, size), 0)
	jmMustFlush(t, v, ctx, ino, fh)
	return v, peer, ctx, ino, fh
}

func jmMustWrite(t *testing.T, v *VFS, ctx Context, ino Ino, fh uint64, data []byte, off uint64) {
	t.Helper()
	if e := v.Write(ctx, ino, data, off, fh); e != 0 {
		t.Fatal(e)
	}
}

func jmMustFlush(t *testing.T, v *VFS, ctx Context, ino Ino, fh uint64) {
	t.Helper()
	if e := v.Flush(ctx, ino, fh, 0); e != 0 {
		t.Fatal(e)
	}
}

// jmShorten is a teammate's program that opens the file with O_TRUNC and writes
// data.
func jmShorten(t *testing.T, peer *VFS, ctx Context, ino Ino, data []byte) {
	t.Helper()
	var attr meta.Attr
	if e := peer.Meta.Truncate(ctx, ino, 0, 0, &attr, false); e != 0 {
		t.Fatal(e)
	}
	_, pfh, e := peer.Open(ctx, ino, syscall.O_RDWR)
	if e != 0 {
		t.Fatal(e)
	}
	jmMustWrite(t, peer, ctx, ino, pfh, data, 0)
	jmMustFlush(t, peer, ctx, ino, pfh)
	peer.Release(ctx, ino, pfh)
}

// jmLengthNow is what the kernel gets for a GETATTR (pkg/fuse replyAttr).
func jmLengthNow(t *testing.T, v *VFS, ctx Context, ino Ino) uint64 {
	t.Helper()
	fe, e := v.GetAttr(ctx, ino, 0)
	if e != 0 {
		t.Fatal(e)
	}
	v.UpdateLength(ino, fe.Attr)
	return fe.Attr.Length
}

// A teammate replaces the content by a shorter one while the writer of this
// Mac's last save is still open. After a refresh the file has the teammate's
// length, and an append goes behind the teammate's bytes.
func TestJMRefreshIdleWriterTakesTheShorterLength(t *testing.T) {
	v, peer, ctx, ino, fh := jmHeldFile(t, 1500004)
	mate := bytes.Repeat([]byte{'b'}, 700)
	jmShorten(t, peer, ctx, ino, mate)
	r := refreshMsg(v, refreshBody(ino))
	if len(r) != jmRefreshReplyOK || r[0] != 0 {
		t.Fatalf("reply % x", r)
	}
	if n := binary.BigEndian.Uint64(r[2:10]); n != 700 {
		t.Errorf("the refresh says %d bytes, want 700", n)
	}
	if n := jmLengthNow(t, v, ctx, ino); n != 700 {
		t.Errorf("the file has %d bytes, want 700", n)
	}
	jmMustWrite(t, v, ctx, ino, fh, []byte("two\n"), 700)
	jmMustFlush(t, v, ctx, ino, fh)
	var attr meta.Attr
	if e := peer.Meta.GetAttr(ctx, ino, &attr); e != 0 || attr.Length != 704 {
		t.Fatalf("on the server: %d bytes, %s", attr.Length, e)
	}
	_, pfh, _ := peer.Open(ctx, ino, syscall.O_RDONLY)
	defer peer.Release(ctx, ino, pfh)
	buf := make([]byte, 1000)
	n, e := peer.Read(ctx, ino, buf, 0, pfh)
	if e != 0 || !bytes.Equal(buf[:n], append(mate, "two\n"...)) {
		t.Fatalf("the teammate reads %d bytes, %s", n, e)
	}
}

// What this Mac wrote and did not send yet counts, whatever the server says.
func TestJMRefreshKeepsTheLengthOfAWriteOnItsWay(t *testing.T) {
	v, peer, ctx, ino, fh := jmHeldFile(t, 5000)
	jmMustWrite(t, v, ctx, ino, fh, []byte("tail"), 5000)
	jmShorten(t, peer, ctx, ino, []byte("short"))
	if r := refreshMsg(v, refreshBody(ino)); r[0] != 0 || binary.BigEndian.Uint64(r[2:10]) != 5004 {
		t.Errorf("reply % x, want 5004 bytes", r)
	}
	if n := jmLengthNow(t, v, ctx, ino); n != 5004 {
		t.Errorf("the file has %d bytes, want 5004", n)
	}
}

// The server's answer can be older than what this Mac did meanwhile: a write
// that was sent, or a truncate. Then it does not count, and a longer one never
// does.
func TestJMWriterMarkIsOfOneMoment(t *testing.T) {
	length := func(v *VFS, ino Ino) uint64 { return v.writer.GetLength(ino) }
	mark := func(v *VFS, ino Ino) jmWriterMark {
		m := v.writer.(*dataWriter).jmIdleWriter(ino)
		if m.f == nil {
			t.Fatal("the writer is not idle")
		}
		return m
	}
	t.Run("nothing since", func(t *testing.T) {
		v, _, _, ino, _ := jmHeldFile(t, 5000)
		m := mark(v, ino)
		m.takeLength(6000)
		if n := length(v, ino); n != 5000 {
			t.Errorf("took a longer one: %d", n)
		}
		if m.takeLength(700); length(v, ino) != 700 {
			t.Errorf("%d bytes, want 700", length(v, ino))
		}
	})
	t.Run("a write since", func(t *testing.T) {
		v, _, ctx, ino, fh := jmHeldFile(t, 5000)
		m := mark(v, ino)
		jmMustWrite(t, v, ctx, ino, fh, []byte("tail"), 5000)
		if m.takeLength(700); length(v, ino) != 5004 {
			t.Errorf("before it was sent: %d bytes", length(v, ino))
		}
		jmMustFlush(t, v, ctx, ino, fh)
		if m.takeLength(700); length(v, ino) != 5004 {
			t.Errorf("after it was sent: %d bytes", length(v, ino))
		}
	})
	t.Run("a write on its way", func(t *testing.T) {
		v, _, ctx, ino, fh := jmHeldFile(t, 5000)
		jmMustWrite(t, v, ctx, ino, fh, []byte("tail"), 5000)
		m := v.writer.(*dataWriter).jmIdleWriter(ino) // the server is asked now
		jmMustFlush(t, v, ctx, ino, fh)
		if m.takeLength(700); length(v, ino) != 5004 {
			t.Errorf("%d bytes: the server's answer is older than the write", length(v, ino))
		}
	})
	t.Run("a truncate since", func(t *testing.T) {
		v, _, ctx, ino, fh := jmHeldFile(t, 5000)
		m := mark(v, ino)
		if e := v.Truncate(ctx, ino, 4000, fh, &meta.Attr{}); e != 0 {
			t.Fatal(e)
		}
		if m.takeLength(700); length(v, ino) != 4000 {
			t.Errorf("%d bytes, want 4000", length(v, ino))
		}
	})
	t.Run("no writer", func(t *testing.T) {
		v := pinVFS(t)
		v.writer.(*dataWriter).jmIdleWriter(987654).takeLength(1)
	})
}
