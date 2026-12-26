package vfs

import (
	"bytes"
	"encoding/binary"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

type expectMeta struct {
	meta.Meta
	src    meta.Ino
	want   meta.JMRenameExpectation
	forgot meta.Ino
}

func (m *expectMeta) JMRenameExpect(src meta.Ino, want meta.JMRenameExpectation) {
	m.src, m.want = src, want
}
func (m *expectMeta) JMRenameForget(src meta.Ino) { m.forgot = src }

func TestJMControlRenameExpect(t *testing.T) {
	msg := func(what byte, vals ...uint64) []byte {
		b := []byte{what}
		for _, v := range vals {
			b = binary.BigEndian.AppendUint64(b, v)
		}
		return b
	}
	send := func(m meta.Meta, body []byte) syscall.Errno {
		var out bytes.Buffer
		rb := utils.NewBuffer(uint32(len(body)))
		copy(rb.Bytes(), body)
		(&VFS{Meta: m}).handleInternalMsg(meta.Background(), meta.JMRenameExpect, rb, &out)
		if out.Len() != 1 {
			t.Fatalf("reply % x", out.Bytes())
		}
		return syscall.Errno(out.Bytes()[0])
	}
	m := &expectMeta{}
	if st := send(m, msg(1, 20, 30, 1_700_000_000_000_000_001, 1_700_000_000_000_000_002, 65536)); st != 0 {
		t.Fatal(st)
	}
	if want := (meta.JMRenameExpectation{Inode: 30, MtimeNs: 1_700_000_000_000_000_001, CtimeNs: 1_700_000_000_000_000_002, Length: 65536}); m.src != 20 || m.want != want {
		t.Errorf("%d %+v", m.src, m.want)
	}
	if st := send(m, msg(2, 21)); st != 0 || m.forgot != 21 {
		t.Errorf("%v %d", st, m.forgot)
	}
	for name, body := range map[string][]byte{
		"empty": {}, "short": msg(1, 20, 30), "long": msg(2, 20, 30), "unknown": msg(3, 20),
		"no source": msg(1, 0, 30, 1, 1, 1), "no file": msg(1, 20, 0, 1, 1, 1), "a made-up source": msg(2, 1<<63+5),
	} {
		if st := send(m, body); st != syscall.EINVAL {
			t.Errorf("%s: %v, want EINVAL", name, st)
		}
		if st := ValidateJMControlPayload(meta.JMRenameExpect, body); st != syscall.EINVAL {
			t.Errorf("%s through the engine socket: %v, want EINVAL", name, st)
		}
	}
	if st := send(struct{ meta.Meta }{}, msg(2, 21)); st != syscall.ENOTSUP {
		t.Errorf("an engine without it: %v", st)
	}
	if !IsAllowedJMControlCmd(meta.JMRenameExpect) || IsWriteJMControlCmd(meta.JMRenameExpect) {
		t.Error("the engine socket must take it")
	}
}
