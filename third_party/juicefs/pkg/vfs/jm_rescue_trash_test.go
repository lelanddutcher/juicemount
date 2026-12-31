/*
 * JuiceMount-owned test (patch 0060). Not part of upstream JuiceFS.
 */

package vfs

import (
	"bytes"
	"encoding/binary"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

type rescueTrashMeta struct {
	meta.Meta
	trashDir    meta.Ino
	trashName   string
	expectedIno meta.Ino
	destParent  meta.Ino
	destName    string
	st          syscall.Errno
	calls       int
}

func (m *rescueTrashMeta) JMRescueTrash(_ meta.Context, trashDir meta.Ino, trashName string, expectedIno meta.Ino, destParent meta.Ino, destName string, attr *meta.Attr) syscall.Errno {
	m.calls++
	m.trashDir, m.trashName, m.expectedIno, m.destParent, m.destName = trashDir, trashName, expectedIno, destParent, destName
	if m.st == 0 && attr != nil {
		*attr = meta.Attr{Typ: meta.TypeFile, Parent: destParent, Length: 42}
	}
	return m.st
}

func encodeJMRescueTrashBody(ver byte, trashDir, expectedIno, destParent uint64, trashName, destName string) []byte {
	b := make([]byte, 0, jmRescueTrashHeaderLen+len(trashName)+1+len(destName))
	b = append(b, ver)
	b = binary.BigEndian.AppendUint64(b, trashDir)
	b = binary.BigEndian.AppendUint64(b, expectedIno)
	b = binary.BigEndian.AppendUint64(b, destParent)
	b = append(b, byte(len(trashName)))
	b = append(b, trashName...)
	b = append(b, byte(len(destName)))
	b = append(b, destName...)
	return b
}

func TestJMControlRescueTrash(t *testing.T) {
	if !IsAllowedJMControlCmd(meta.JMRescueTrash) {
		t.Fatal("JMRescueTrash not allowlisted")
	}
	if !IsWriteJMControlCmd(meta.JMRescueTrash) {
		t.Fatal("JMRescueTrash not marked as write command")
	}
	m := &rescueTrashMeta{}
	var invParent meta.Ino
	var invName string
	v := &VFS{
		Meta: m,
		InvalidateEntry: func(parent meta.Ino, name string) syscall.Errno {
			invParent, invName = parent, name
			return 0
		},
	}
	trashDir := uint64(meta.TrashInode + 5)
	send := func(body []byte) []byte {
		rb := utils.NewBuffer(uint32(len(body)))
		copy(rb.Bytes(), body)
		var out bytes.Buffer
		v.handleInternalMsg(meta.Background(), meta.JMRescueTrash, rb, &out)
		return out.Bytes()
	}

	// Valid request succeeds, dispatches fields accurately, and invalidates dest entry.
	body := encodeJMRescueTrashBody(1, trashDir, 30, 20, "20-30-clip.mov", "clip (conflict teammate 2026-12-29 210000).mov")
	if st := ValidateJMControlPayload(meta.JMRescueTrash, body); st != 0 {
		t.Fatalf("validate valid body: %v", st)
	}
	if rep := send(body); !bytes.Equal(rep, []byte{jmRescueTrashReplyMark, 0}) {
		t.Fatalf("valid reply: %x", rep)
	}
	if m.calls != 1 || m.trashDir != meta.Ino(trashDir) || m.expectedIno != 30 || m.destParent != 20 ||
		m.trashName != "20-30-clip.mov" || m.destName != "clip (conflict teammate 2026-12-29 210000).mov" {
		t.Fatalf("decoded mismatch: %+v", m)
	}
	if invParent != 20 || invName != "clip (conflict teammate 2026-12-29 210000).mov" {
		t.Fatalf("InvalidateEntry got (%d, %q)", invParent, invName)
	}

	// Error propagation (EEXIST) does not invalidate entry.
	invParent, invName = 0, ""
	m.st = syscall.EEXIST
	if rep := send(body); !bytes.Equal(rep, []byte{jmRescueTrashReplyMark, byte(syscall.EEXIST)}) {
		t.Fatalf("eexist reply: %x", rep)
	}
	if invParent != 0 || invName != "" {
		t.Fatalf("InvalidateEntry called on error: (%d, %q)", invParent, invName)
	}
	m.st = 0

	// Read-only VFS refuses with EROFS before calling Meta.
	v.Conf = &Config{Meta: &meta.Config{ReadOnly: true}}
	callsBefore := m.calls
	if rep := send(body); !bytes.Equal(rep, []byte{jmRescueTrashReplyMark, byte(syscall.EROFS)}) {
		t.Fatalf("read-only reply: %x", rep)
	}
	if m.calls != callsBefore {
		t.Fatal("read-only VFS called Meta")
	}
	v.Conf = nil

	// Malformed or forbidden payloads are refused before calling Meta.
	badCases := []struct {
		name string
		body []byte
		want syscall.Errno
	}{
		{"empty", nil, syscall.EINVAL},
		{"bad version", encodeJMRescueTrashBody(2, trashDir, 30, 20, "20-30-a", "b"), syscall.EINVAL},
		{"trash root not hour", encodeJMRescueTrashBody(1, uint64(meta.TrashInode), 30, 20, "20-30-a", "b"), syscall.EINVAL},
		{"non-trash src", encodeJMRescueTrashBody(1, 20, 30, 20, "20-30-a", "b"), syscall.EINVAL},
		{"root expectedIno", encodeJMRescueTrashBody(1, trashDir, 1, 20, "20-1-a", "b"), syscall.EINVAL},
		{"mismatched prefix", encodeJMRescueTrashBody(1, trashDir, 30, 20, "21-30-a", "b"), syscall.EINVAL},
		{"empty orig name", encodeJMRescueTrashBody(1, trashDir, 30, 20, "20-30-", "b"), syscall.EINVAL},
		{"slash in trashName", encodeJMRescueTrashBody(1, trashDir, 30, 20, "20-30-a/b", "b"), syscall.EINVAL},
		{"forbidden destName", encodeJMRescueTrashBody(1, trashDir, 30, 1, "1-30-a", ".control"), syscall.EPERM},
		{"trash destName", encodeJMRescueTrashBody(1, trashDir, 30, 1, "1-30-a", ".trash"), syscall.EPERM},
		{"dotdot destName", encodeJMRescueTrashBody(1, trashDir, 30, 20, "20-30-a", ".."), syscall.EINVAL},
		{"trailing bytes", append(encodeJMRescueTrashBody(1, trashDir, 30, 20, "20-30-a", "b"), 0), syscall.EINVAL},
		{"root bad orig parent 0", encodeJMRescueTrashBody(1, trashDir, 30, 1, "0-30-a", "b"), syscall.EINVAL},
		{"root mismatched ino", encodeJMRescueTrashBody(1, trashDir, 30, 1, "42-99-a", "b"), syscall.EINVAL},
		{"root empty orig name", encodeJMRescueTrashBody(1, trashDir, 30, 1, "42-30-", "b"), syscall.EINVAL},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if st := ValidateJMControlPayload(meta.JMRescueTrash, tc.body); st != tc.want {
				t.Fatalf("validate: got %v want %v", st, tc.want)
			}
			before := m.calls
			if rep := send(tc.body); !bytes.Equal(rep, []byte{jmRescueTrashReplyMark, byte(tc.want)}) {
				t.Fatalf("reply: %x want [%x %x]", rep, jmRescueTrashReplyMark, byte(tc.want))
			}
			if m.calls != before {
				t.Fatal("invalid body reached Meta")
			}
		})
	}

	// Subdir mount root: destParent=1 with trashName="<subdirIno>-<expectedIno>-<name>"
	// passes VFS wire validation and reaches Meta.JMRescueTrash (which checks m.checkRoot).
	subdirBody := encodeJMRescueTrashBody(1, trashDir, 30, 1, "42-30-legit.txt", "legit-conflict.txt")
	if st := ValidateJMControlPayload(meta.JMRescueTrash, subdirBody); st != 0 {
		t.Fatalf("subdir root payload rejected by VFS validation: %v", st)
	}
	if rep := send(subdirBody); !bytes.Equal(rep, []byte{jmRescueTrashReplyMark, 0}) {
		t.Fatalf("subdir root reply: %x want a700", rep)
	}

	// Non-supporting Meta returns ENOTSUP.
	vNo := &VFS{}
	rb := utils.NewBuffer(uint32(len(body)))
	copy(rb.Bytes(), body)
	var out bytes.Buffer
	vNo.handleInternalMsg(meta.Background(), meta.JMRescueTrash, rb, &out)
	if !bytes.Equal(out.Bytes(), []byte{jmRescueTrashReplyMark, byte(syscall.ENOTSUP)}) {
		t.Fatalf("unsupported reply: %x", out.Bytes())
	}
}
