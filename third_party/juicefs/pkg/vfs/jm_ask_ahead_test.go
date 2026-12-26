package vfs

// JuiceMount: the JMAskAhead control message (patch 0046).

import (
	"bytes"
	"encoding/binary"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

// aheadMeta stands in for the Redis engine: it keeps the links it is asked for.
type aheadMeta struct {
	meta.Meta
	asked [][]meta.JMAheadLink
	st    syscall.Errno
}

func (a *aheadMeta) JMAskAhead(_ meta.Context, links []meta.JMAheadLink) (int, syscall.Errno) {
	a.asked = append(a.asked, slices.Clone(links))
	if a.st != 0 {
		return 0, a.st
	}
	return len(links) - 1, 0
}

func aheadMsg(v *VFS, body []byte) []byte {
	var out bytes.Buffer
	v.handleInternalMsg(meta.NewContext(1, 0, []uint32{0}), meta.JMAskAhead, utils.ReadBuffer(body), &out)
	return out.Bytes()
}

func aheadBody(links ...meta.JMAheadLink) []byte {
	b := []byte{jmAskAheadVersion, 0, 0}
	binary.BigEndian.PutUint16(b[1:], uint16(len(links)))
	for _, l := range links {
		b = binary.BigEndian.AppendUint64(b, uint64(l.Parent))
		b = binary.BigEndian.AppendUint64(b, uint64(l.Expect))
		b = binary.BigEndian.AppendUint16(b, uint16(len(l.Name)))
		b = append(b, l.Name...)
	}
	return b
}

func TestJMAskAheadMessage(t *testing.T) {
	v := pinVFS(t)
	am := &aheadMeta{Meta: v.Meta}
	v.Meta = am
	links := []meta.JMAheadLink{{Parent: 1, Name: "a", Expect: 10}, {Parent: 10, Name: "caf\xe9", Expect: 11}, {Parent: 11, Name: "new"}}
	if got := aheadMsg(v, aheadBody(links...)); !bytes.Equal(got, []byte{0, 0, 2}) {
		t.Fatalf("reply % x, want 00 0002", got)
	}
	if len(am.asked) != 1 || !slices.Equal(am.asked[0], links) {
		t.Fatalf("the engine got %+v, want %+v", am.asked, links)
	}
	// The engine's refusal is the reply.
	am.st = syscall.EIO
	if got := aheadMsg(v, aheadBody(links...)); !bytes.Equal(got, []byte{uint8(syscall.EIO)}) {
		t.Fatalf("reply % x, want EIO", got)
	}
	// No names: nothing to keep, no error.
	am.st = 0
	am.asked = nil
	if got := aheadMsg(v, aheadBody()); len(got) != 3 || got[0] != 0 {
		t.Fatalf("empty message: reply % x", got)
	}
}

func TestJMAskAheadMessageRefusals(t *testing.T) {
	v := pinVFS(t)
	am := &aheadMeta{Meta: v.Meta}
	v.Meta = am
	one := aheadBody(meta.JMAheadLink{Parent: 1, Name: "a", Expect: 10})
	two := aheadBody(meta.JMAheadLink{Parent: 1, Name: "a", Expect: 10})
	binary.BigEndian.PutUint16(two[1:], 2) // says two names, has one
	v2 := slices.Clone(one)
	v2[0] = 2
	for name, body := range map[string][]byte{
		"empty":               {},
		"version 2":           v2,
		"header only":         {jmAskAheadVersion, 0},
		"one name short":      two,
		"cut in the name":     one[:len(one)-1],
		"bytes after the end": append(slices.Clone(one), 0),
		"empty name":          aheadBody(meta.JMAheadLink{Parent: 1, Name: ""}),
		"name of 256 bytes":   aheadBody(meta.JMAheadLink{Parent: 1, Name: strings.Repeat("x", 256)}),
		"internal folder":     aheadBody(meta.JMAheadLink{Parent: controlInode, Name: "a"}),
		"the trash":           aheadBody(meta.JMAheadLink{Parent: Ino(meta.TrashInode), Name: "a"}),
		"internal file":       aheadBody(meta.JMAheadLink{Parent: 1, Name: "a", Expect: Ino(meta.TrashInode)}),
		"control at the top":  aheadBody(meta.JMAheadLink{Parent: 1, Name: ".control"}),
		"lane at the top":     aheadBody(meta.JMAheadLink{Parent: 1, Name: ".jmcontrol"}),
		"trash at the top":    aheadBody(meta.JMAheadLink{Parent: 1, Name: ".trash"}),
	} {
		if got := aheadMsg(v, body); !bytes.Equal(got, []byte{uint8(syscall.EINVAL)}) {
			t.Fatalf("%s: reply % x, want EINVAL", name, got)
		}
	}
	if len(am.asked) != 0 {
		t.Fatalf("a refused message reached the engine: %+v", am.asked)
	}
}

// An engine without answers ahead says so, and the app renames as before.
func TestJMAskAheadEngineWithout(t *testing.T) {
	v := pinVFS(t) // memkv
	if got := aheadMsg(v, aheadBody(meta.JMAheadLink{Parent: 1, Name: "a"})); !bytes.Equal(got, []byte{uint8(syscall.ENOTSUP)}) {
		t.Fatalf("reply % x, want ENOTSUP", got)
	}
}

// Only a mount takes the message: the helper without a mount serves the list
// of IsAllowedJMControlCmd, and the message is not on it.
func TestJMAskAheadOnlyAMount(t *testing.T) {
	if IsAllowedJMControlCmd(meta.JMAskAhead) {
		t.Fatal("the engine socket would take JMAskAhead")
	}
	if !jmIsMountControlCmd(meta.JMAskAhead) || jmIsMountControlCmd(meta.JMLinkPolicy) {
		t.Fatal("jmIsMountControlCmd is wrong")
	}
}
