package vfs

import (
	"bytes"
	"encoding/binary"
	"strings"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

type unlinkExpectMeta struct {
	meta.Meta
	parent     meta.Ino
	name       string
	want       meta.JMRenameExpectation
	forgot     meta.Ino
	forgotName string
}

func (m *unlinkExpectMeta) JMUnlinkExpect(parent meta.Ino, name string, want meta.JMRenameExpectation) {
	m.parent, m.name, m.want = parent, name, want
}
func (m *unlinkExpectMeta) JMUnlinkForget(parent meta.Ino, name string) {
	m.forgot, m.forgotName = parent, name
}

func TestJMControlUnlinkExpect(t *testing.T) {
	msg := func(what byte, name string, vals ...uint64) []byte {
		b := []byte{what}
		for _, v := range vals {
			b = binary.BigEndian.AppendUint64(b, v)
		}
		return append(b, name...)
	}
	send := func(m meta.Meta, body []byte) syscall.Errno {
		var out bytes.Buffer
		rb := utils.NewBuffer(uint32(len(body)))
		copy(rb.Bytes(), body)
		(&VFS{Meta: m}).handleInternalMsg(meta.Background(), meta.JMUnlinkExpect, rb, &out)
		if out.Len() != 1 {
			t.Fatalf("reply % x", out.Bytes())
		}
		return syscall.Errno(out.Bytes()[0])
	}
	m := &unlinkExpectMeta{}
	if st := send(m, msg(1, "take 1.mov", 20, 30, 1_700_000_000_000_000_001, 1_700_000_000_000_000_002, 65536)); st != 0 {
		t.Fatal(st)
	}
	if want := (meta.JMRenameExpectation{Inode: 30, MtimeNs: 1_700_000_000_000_000_001, CtimeNs: 1_700_000_000_000_000_002, Length: 65536}); m.parent != 20 || m.name != "take 1.mov" || m.want != want {
		t.Errorf("%d %q %+v", m.parent, m.name, m.want)
	}
	if st := send(m, msg(2, "x", 21)); st != 0 || m.forgot != 21 || m.forgotName != "x" {
		t.Errorf("%v %d %q", st, m.forgot, m.forgotName)
	}
	for name, body := range map[string][]byte{
		"empty": {}, "no name": msg(1, "", 20, 30, 1, 1, 1), "forget without a name": msg(2, "", 20),
		"short": msg(1, "", 20, 30), "unknown": msg(3, "x", 20), "a slash": msg(2, "a/b", 20), "a NUL": msg(2, "a\x00", 20),
		"dot": msg(2, ".", 20), "dot dot": msg(2, "..", 20), "too long": msg(2, strings.Repeat("n", 256), 20),
		"no folder": msg(1, "x", 0, 30, 1, 1, 1), "no file": msg(1, "x", 20, 0, 1, 1, 1), "a made-up folder": msg(2, "x", 1<<63+5),
	} {
		if st := send(m, body); st != syscall.EINVAL {
			t.Errorf("%s: %v, want EINVAL", name, st)
		}
		if st := ValidateJMControlPayload(meta.JMUnlinkExpect, body); st != syscall.EINVAL {
			t.Errorf("%s through the engine socket: %v, want EINVAL", name, st)
		}
	}
	if st := send(m, msg(2, strings.Repeat("n", 255), 20)); st != 0 {
		t.Errorf("a name of 255 bytes: %v", st)
	}
	if st := send(struct{ meta.Meta }{}, msg(2, "x", 21)); st != syscall.ENOTSUP {
		t.Errorf("an engine without it: %v", st)
	}
	if !IsAllowedJMControlCmd(meta.JMUnlinkExpect) || IsWriteJMControlCmd(meta.JMUnlinkExpect) {
		t.Error("the engine socket must take it")
	}
}
