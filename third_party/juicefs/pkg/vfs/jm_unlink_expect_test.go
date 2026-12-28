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
	ifParent   meta.Ino
	ifName     string
	ifWant     meta.JMRenameExpectation
	ifErr      syscall.Errno
}

func (m *unlinkExpectMeta) JMUnlinkExpect(parent meta.Ino, name string, want meta.JMRenameExpectation) {
	m.parent, m.name, m.want = parent, name, want
}
func (m *unlinkExpectMeta) JMUnlinkForget(parent meta.Ino, name string) {
	m.forgot, m.forgotName = parent, name
}
func (m *unlinkExpectMeta) JMUnlinkIf(_ meta.Context, parent meta.Ino, name string, want meta.JMRenameExpectation) syscall.Errno {
	m.ifParent, m.ifName, m.ifWant = parent, name, want
	return m.ifErr
}

func TestJMControlUnlinkExpect(t *testing.T) {
	msg := func(what byte, name string, vals ...uint64) []byte {
		b := []byte{what}
		for _, v := range vals {
			b = binary.BigEndian.AppendUint64(b, v)
		}
		return append(b, name...)
	}
	sendRaw := func(v *VFS, body []byte) []byte {
		var out bytes.Buffer
		rb := utils.NewBuffer(uint32(len(body)))
		copy(rb.Bytes(), body)
		v.handleInternalMsg(meta.Background(), meta.JMUnlinkExpect, rb, &out)
		return out.Bytes()
	}
	send := func(m meta.Meta, body []byte) syscall.Errno {
		out := sendRaw(&VFS{Meta: m}, body)
		if len(out) != 1 {
			t.Fatalf("reply % x", out)
		}
		return syscall.Errno(out[0])
	}
	sendNow := func(v *VFS, body []byte) syscall.Errno {
		out := sendRaw(v, body)
		if len(out) != 2 || out[0] != jmUnlinkNowReplyMark {
			t.Fatalf("what=3 reply % x, want marker 0x%x + errno", out, jmUnlinkNowReplyMark)
		}
		return syscall.Errno(out[1])
	}
	m := &unlinkExpectMeta{}
	if st := send(m, msg(1, "take 1.mov", 20, 30, 1_700_000_000_000_000_001, 1_700_000_000_000_000_002, 65536)); st != 0 {
		t.Fatal(st)
	}
	want := meta.JMRenameExpectation{Inode: 30, MtimeNs: 1_700_000_000_000_000_001, CtimeNs: 1_700_000_000_000_000_002, Length: 65536}
	if m.parent != 20 || m.name != "take 1.mov" || m.want != want {
		t.Errorf("%d %q %+v", m.parent, m.name, m.want)
	}
	if st := send(m, msg(2, "x", 21)); st != 0 || m.forgot != 21 || m.forgotName != "x" {
		t.Errorf("%v %d %q", st, m.forgot, m.forgotName)
	}
	// what=3: atomic conditional unlink executes JMUnlinkIf and invalidates kernel entry.
	var invParent meta.Ino
	var invName string
	v := &VFS{Meta: m, InvalidateEntry: func(p meta.Ino, n string) syscall.Errno {
		invParent, invName = p, n
		return 0
	}}
	if st := sendNow(v, msg(3, "take 1.mov", 20, 30, 1_700_000_000_000_000_001, 1_700_000_000_000_000_002, 65536)); st != 0 {
		t.Fatalf("what=3 ok: %v", st)
	}
	if m.ifParent != 20 || m.ifName != "take 1.mov" || m.ifWant != want {
		t.Errorf("what=3 forwarded %d %q %+v", m.ifParent, m.ifName, m.ifWant)
	}
	if invParent != 20 || invName != "take 1.mov" {
		t.Errorf("what=3 invalidate: %d %q", invParent, invName)
	}
	// what=3 failure does not invalidate kernel entry.
	invParent, invName = 0, ""
	m.ifErr = syscall.EBUSY
	if st := sendNow(v, msg(3, "take 1.mov", 20, 30, 1, 2, 3)); st != syscall.EBUSY {
		t.Errorf("what=3 EBUSY: %v", st)
	}
	if invParent != 0 {
		t.Errorf("failed what=3 invalidated %d %q", invParent, invName)
	}
	m.ifErr = 0
	// what=3 on read-only mount returns EROFS.
	ro := &VFS{Meta: m, Conf: &Config{Meta: &meta.Config{ReadOnly: true}}}
	if st := sendNow(ro, msg(3, "x", 20, 30, 1, 2, 3)); st != syscall.EROFS {
		t.Errorf("what=3 read-only: %v, want EROFS", st)
	}
	// what=3 on forbidden control name returns EPERM.
	if st := sendNow(v, msg(3, ".control", 20, 30, 1, 2, 3)); st != syscall.EPERM {
		t.Errorf("what=3 .control: %v, want EPERM", st)
	}
	if st := ValidateJMControlPayload(meta.JMUnlinkExpect, msg(3, ".control", 20, 30, 1, 2, 3)); st != syscall.EPERM {
		t.Errorf("what=3 .control validate: %v, want EPERM", st)
	}
	// what=3 on engine without jmUnlinkIfer returns ENOTSUP with marker.
	if st := sendNow(&VFS{Meta: struct{ meta.Meta }{}}, msg(3, "x", 20, 30, 1, 2, 3)); st != syscall.ENOTSUP {
		t.Errorf("what=3 unsupported engine: %v, want ENOTSUP", st)
	}
	for name, body := range map[string][]byte{
		"empty": {}, "no name": msg(1, "", 20, 30, 1, 1, 1), "forget without a name": msg(2, "", 20),
		"short": msg(1, "", 20, 30), "unknown": msg(4, "x", 20), "a slash": msg(2, "a/b", 20), "a NUL": msg(2, "a\x00", 20),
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
	for name, body := range map[string][]byte{
		"what3 short":     msg(3, "x", 20),
		"what3 no name":   msg(3, "", 20, 30, 1, 1, 1),
		"what3 no folder": msg(3, "x", 0, 30, 1, 1, 1),
		"what3 no file":   msg(3, "x", 20, 0, 1, 1, 1),
		"what3 slash":     msg(3, "a/b", 20, 30, 1, 1, 1),
	} {
		if st := sendNow(v, body); st != syscall.EINVAL {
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
