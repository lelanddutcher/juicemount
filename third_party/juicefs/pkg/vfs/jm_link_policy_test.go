package vfs

// JuiceMount: the JMLinkPolicy control message (patch 0027).

import (
	"bytes"
	"encoding/binary"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

func linkMsg(v *VFS, body []byte) []byte {
	var out bytes.Buffer
	v.handleInternalMsg(meta.NewContext(1, 0, []uint32{0}), meta.JMLinkPolicy, utils.ReadBuffer(body), &out)
	return out.Bytes()
}

func linkSet(flags byte, getMS, putMS uint32, retries byte) []byte {
	b := []byte{jmLinkPolicyVersion, flags}
	b = binary.BigEndian.AppendUint32(b, getMS)
	b = binary.BigEndian.AppendUint32(b, putMS)
	return append(b, retries)
}

func linkSetWithPrefetch(flags byte, getMS, putMS uint32, retries byte, workers uint16) []byte {
	return binary.BigEndian.AppendUint16(linkSet(flags|jmLinkFlagPrefetchWorkers, getMS, putMS, retries), workers)
}

// Query, set slow, set fast: each reply holds the settings in force.
func TestJMLinkPolicyMessageBothWays(t *testing.T) {
	v := pinVFS(t) // GetTimeout and PutTimeout 1 min, MaxRetries 1, no demand-first
	if got, want := linkMsg(v, []byte{jmLinkPolicyVersion}), append([]byte{0}, linkSet(0, 60000, 60000, 1)[1:]...); !bytes.Equal(got, want) {
		t.Fatalf("query: % x, want % x", got, want)
	}
	slow := linkSet(jmLinkFlagDemandFirst, 120000, 180000, 3)
	if got := linkMsg(v, slow); !bytes.Equal(got, append([]byte{0}, slow[1:]...)) {
		t.Fatalf("set slow: % x", got)
	}
	if got := linkMsg(v, []byte{jmLinkPolicyVersion}); !bytes.Equal(got, append([]byte{0}, slow[1:]...)) {
		t.Fatalf("query after slow: % x", got)
	}
	fast := linkSet(0, 60000, 60000, 10)
	if got := linkMsg(v, fast); !bytes.Equal(got, append([]byte{0}, fast[1:]...)) {
		t.Fatalf("set fast: % x", got)
	}
}

func TestJMLinkPolicyMessageRefusals(t *testing.T) {
	v := pinVFS(t)
	before := linkMsg(v, []byte{jmLinkPolicyVersion})
	for name, body := range map[string][]byte{
		"empty":      {},
		"version 2":  {2},
		"short":      linkSet(1, 60000, 60000, 3)[:6],
		"long":       append(linkSet(1, 60000, 60000, 3), 0),
		"get 0":      linkSet(1, 0, 60000, 3),
		"put 31 min": linkSet(1, 60000, 31*60000, 3),
		"retries 51": linkSet(1, 60000, 60000, 51),
	} {
		if got := linkMsg(v, body); !bytes.Equal(got, []byte{uint8(syscall.EINVAL)}) {
			t.Fatalf("%s: reply % x, want EINVAL", name, got)
		}
	}
	if after := linkMsg(v, []byte{jmLinkPolicyVersion}); !bytes.Equal(after, before) {
		t.Fatalf("a refused message changed the policy: % x -> % x", before, after)
	}
}

// The vfs read retry budget and flush interrupt follow a set policy, and
// keep the mount values until one is set.
func TestJMLinkPolicyVFSRetriesFollow(t *testing.T) {
	v := pinVFS(t)
	if got := jmLiveRetries(v.Store, 10); got != 10 {
		t.Fatalf("before any message: retries %d, want the mount's 10", got)
	}
	if got := jmLivePutTimeout(v.Store, 7*time.Second); got != 7*time.Second {
		t.Fatalf("before any message: put timeout %s, want the mount's", got)
	}
	linkMsg(v, linkSet(jmLinkFlagDemandFirst, 120000, 180000, 3))
	if got := jmLiveRetries(v.Store, 10); got != 3 {
		t.Fatalf("after slow: retries %d, want 3", got)
	}
	if got := jmLivePutTimeout(v.Store, 7*time.Second); got != 3*time.Minute {
		t.Fatalf("after slow: put timeout %s, want 3m", got)
	}
	linkMsg(v, linkSet(0, 60000, 60000, 10))
	if got := jmLiveRetries(v.Store, 3); got != 10 {
		t.Fatalf("after fast: retries %d, want 10", got)
	}
	// A refused message sets nothing new.
	linkMsg(v, linkSet(0, 0, 60000, 3))
	if got := jmLiveRetries(v.Store, 3); got != 10 {
		t.Fatalf("after a refused message: retries %d", got)
	}
}

// Flag bit 2 (patch 0036) turns read compaction off in the meta client and
// is reported back; a message without it turns read compaction on again.
func TestJMLinkPolicyReadCompactionBit(t *testing.T) {
	v := pinVFS(t)
	g := v.Meta.(meta.JMReadCompactionGate)
	if !g.JMReadCompaction() {
		t.Fatal("read compaction must start on")
	}
	off := linkSet(jmLinkFlagDemandFirst|jmLinkFlagNoReadComp, 120000, 180000, 3)
	if got := linkMsg(v, off); !bytes.Equal(got, append([]byte{0}, off[1:]...)) {
		t.Fatalf("set off: % x", got)
	}
	if g.JMReadCompaction() {
		t.Fatal("bit 2 did not turn read compaction off")
	}
	if got := linkMsg(v, []byte{jmLinkPolicyVersion}); !bytes.Equal(got, append([]byte{0}, off[1:]...)) {
		t.Fatalf("query after off: % x", got)
	}
	on := linkSet(jmLinkFlagDemandFirst, 60000, 60000, 10)
	if got := linkMsg(v, on); !bytes.Equal(got, append([]byte{0}, on[1:]...)) {
		t.Fatalf("set on: % x", got)
	}
	if !g.JMReadCompaction() {
		t.Fatal("a message without bit 2 did not turn read compaction on")
	}
	// A refused message changes neither.
	g.JMSetReadCompaction(false)
	if got := linkMsg(v, linkSet(0, 0, 60000, 3)); !bytes.Equal(got, []byte{uint8(syscall.EINVAL)}) {
		t.Fatalf("refusal: % x", got)
	}
	if g.JMReadCompaction() {
		t.Fatal("a refused message turned read compaction on")
	}
}

func TestJMLinkPolicyPrefetchWorkers(t *testing.T) {
	v := pinVFS(t)

	// Set PrefetchWorkers=12 with the new flag bit.
	fast12 := linkSetWithPrefetch(0, 60000, 60000, 10, 12)
	if got := linkMsg(v, fast12); !bytes.Equal(got, append([]byte{0}, fast12[1:]...)) {
		t.Fatalf("set 12: % x, want % x", got, append([]byte{0}, fast12[1:]...))
	}
	if got := linkMsg(v, []byte{jmLinkPolicyVersion}); !bytes.Equal(got, append([]byte{0}, fast12[1:]...)) {
		t.Fatalf("query after 12: % x", got)
	}

	// Legacy short message without jmLinkFlagPrefetchWorkers leaves workers at 12.
	legacy := linkSet(jmLinkFlagDemandFirst, 120000, 180000, 3)
	wantAfterLegacy := linkSetWithPrefetch(jmLinkFlagDemandFirst, 120000, 180000, 3, 12)
	if got := linkMsg(v, legacy); !bytes.Equal(got, append([]byte{0}, wantAfterLegacy[1:]...)) {
		t.Fatalf("legacy after 12: % x, want % x", got, append([]byte{0}, wantAfterLegacy[1:]...))
	}

	// Set PrefetchWorkers=0 (metered).
	metered0 := linkSetWithPrefetch(jmLinkFlagDemandFirst, 180000, 300000, 2, 0)
	if got := linkMsg(v, metered0); !bytes.Equal(got, append([]byte{0}, metered0[1:]...)) {
		t.Fatalf("set 0: % x", got)
	}

	// Out-of-range (33) and malformed length combinations return EINVAL without mutating state.
	before := linkMsg(v, []byte{jmLinkPolicyVersion})
	for name, bad := range map[string][]byte{
		"workers 33":          linkSetWithPrefetch(0, 60000, 60000, 10, 33),
		"flag without bytes":  linkSet(jmLinkFlagPrefetchWorkers, 60000, 60000, 10),
		"bytes without flag":  binary.BigEndian.AppendUint16(linkSet(0, 60000, 60000, 10), 4),
		"extra trailing byte": append(linkSetWithPrefetch(0, 60000, 60000, 10, 4), 0),
	} {
		if got := linkMsg(v, bad); !bytes.Equal(got, []byte{uint8(syscall.EINVAL)}) {
			t.Fatalf("%s: got % x, want EINVAL", name, got)
		}
	}
	if after := linkMsg(v, []byte{jmLinkPolicyVersion}); !bytes.Equal(after, before) {
		t.Fatalf("refused message changed policy: % x -> % x", before, after)
	}
}
