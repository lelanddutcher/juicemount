package vfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
)

type ownRunMeta struct {
	meta.Meta
	runs map[meta.Ino]meta.JMOwnRun
}

func (m *ownRunMeta) JMOwnRun(ino meta.Ino) (meta.JMOwnRun, bool) {
	r, ok := m.runs[ino]
	return r, ok
}

func TestJMControlOwnChanges(t *testing.T) {
	m := &ownRunMeta{runs: map[meta.Ino]meta.JMOwnRun{
		20: {ID: 3, Start: meta.JMFileState{Mtime: 11, Ctime: 12}, End: meta.JMFileState{Mtime: 13, Ctime: 14}},
		21: {ID: 4, Born: true, End: meta.JMFileState{Mtime: 15, Ctime: 16}},
		23: {ID: 5, Seen: true, Start: meta.JMFileState{Mtime: 17, Ctime: 18}, End: meta.JMFileState{Mtime: 19, Ctime: 20}},
		24: {ID: 6, Born: true, Seen: true, Start: meta.JMFileState{Mtime: 21, Ctime: 22}, End: meta.JMFileState{Mtime: 23, Ctime: 24}}}}
	ask := func(m meta.Meta, body []byte) []byte {
		reply, st := (&VFS{Meta: m}).HandleJMControl(context.Background(), meta.JMOwnChanges, body)
		if st != 0 {
			return []byte{uint8(st)}
		}
		return reply
	}
	of := func(ino uint64) []byte { return binary.BigEndian.AppendUint64(nil, ino) }
	want := func(flags byte, n ...uint64) []byte {
		b := binary.BigEndian.AppendUint64([]byte{0, flags}, jmProcess)
		for _, v := range n {
			b = binary.BigEndian.AppendUint64(b, v)
		}
		return b
	}
	for name, tc := range map[string]struct {
		m    meta.Meta
		body []byte
		want []byte
	}{
		"a run":                 {m, of(20), want(0, 3, 11, 12, 13, 14)},
		"from the birth on":     {m, of(21), want(1, 4, 0, 0, 15, 16)},
		"seen before write":     {m, of(23), want(2, 5, 17, 18, 19, 20)},
		"born and seen":         {m, of(24), want(3, 6, 21, 22, 23, 24)},
		"another file":          {m, of(22), []byte{uint8(syscall.ENODATA)}},
		"an engine without":     {struct{ meta.Meta }{}, of(20), []byte{uint8(syscall.ENOTSUP)}},
		"no file":               {m, of(0), []byte{uint8(syscall.EINVAL)}},
		"a short body":          {m, []byte{1}, []byte{uint8(syscall.EINVAL)}},
		"a body that is long":   {m, append(of(20), 0), []byte{uint8(syscall.EINVAL)}},
	} {
		if got := ask(tc.m, tc.body); !bytes.Equal(got, tc.want) {
			t.Errorf("%s: % x, want % x", name, got, tc.want)
		}
	}
	if IsWriteJMControlCmd(meta.JMOwnChanges) {
		t.Error("it changes nothing")
	}
}
