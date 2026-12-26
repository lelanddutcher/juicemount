package cmd

// JuiceMount-owned test (patch 0055): the flush of what is written so far, through the
// door of a real volume.

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

// A group of bytes is marked, a second group is written after the mark, and the server
// has the first group when the wait for its mark ends. The second group has its own mark.
func TestJMDoorSyncNow(t *testing.T) {
	v, _, _ := jmDoorTestVFS(t)
	token := bytes.Repeat([]byte{29}, 32)
	path, _, stop := jmDoorStart(t, v, token)
	defer stop()
	c, err := jmDoorDial(t, path, token)
	if err != nil {
		t.Fatal(err)
	}
	cb, _ := json.Marshal(wire.CreateRequest{Parent: 1, Name: []byte("sofar.bin"), Mode: 0o644})
	r := jmDoorCall(t, c, wire.OpCreate, cb)
	var cr wire.CreateReply
	if r.Status != 0 || json.Unmarshal(r.Body, &cr) != nil || cr.FH == 0 {
		t.Fatalf("Create status = %d", r.Status)
	}
	syncNow := func(wait uint8, mark uint64) (uint64, uint32) {
		t.Helper()
		b, _ := json.Marshal(wire.SyncNowRequest{FH: cr.FH, Ino: cr.Attr.Inode, Wait: wait, Mark: mark})
		r := jmDoorCall(t, c, wire.OpSyncNow, b)
		var got wire.SyncNowReply
		if r.Status == 0 && wait == wire.SyncNowMark && json.Unmarshal(r.Body, &got) != nil {
			t.Fatalf("mark reply %q", r.Body)
		}
		return got.Mark, r.Status
	}
	write := func(off uint64, body []byte) {
		t.Helper()
		if r := jmDoorCall(t, c, wire.OpWrite, wire.EncodeWrite(cr.FH, off, body)); r.Status != 0 {
			t.Fatalf("Write status = %d", r.Status)
		}
	}
	first, second := bytes.Repeat([]byte("first-"), 20000), bytes.Repeat([]byte("second"), 20000)
	write(0, first)
	one, st := syncNow(wire.SyncNowMark, 0)
	if st != 0 || one == 0 {
		t.Fatalf("mark: status %d, mark %d", st, one)
	}
	write(uint64(len(first)), second) // after the mark, while the first group is on its way
	if _, st := syncNow(wire.SyncNowSent, one); st != 0 {
		t.Fatalf("sent: status %d", st)
	}
	if _, st := syncNow(wire.SyncNowKept, one); st != 0 {
		t.Fatalf("kept: status %d", st)
	}
	two, st := syncNow(wire.SyncNowMark, 0)
	if st != 0 || two <= one {
		t.Fatalf("second mark: status %d, mark %d after %d", st, two, one)
	}
	if _, st := syncNow(wire.SyncNowKept, two); st != 0 {
		t.Fatalf("kept of the second group: status %d", st)
	}
	relb, _ := json.Marshal(wire.ReleaseRequest{Inode: cr.Attr.Inode, Handle: cr.FH})
	if r := jmDoorCall(t, c, wire.OpRelease, relb); r.Status != 0 {
		t.Fatalf("Release status = %d", r.Status)
	}
	ob, _ := json.Marshal(wire.OpenRequest{Inode: cr.Attr.Inode})
	r = jmDoorCall(t, c, wire.OpOpen, ob)
	var or wire.OpenReply
	if r.Status != 0 || json.Unmarshal(r.Body, &or) != nil {
		t.Fatalf("Open status = %d", r.Status)
	}
	want := append(bytes.Clone(first), second...)
	rr := jmDoorCall(t, c, wire.OpRead, wire.ReadArgs{Inode: cr.Attr.Inode, Handle: or.Handle, Offset: 0, Length: uint32(len(want))}.Encode())
	if rr.Status != 0 || !bytes.Equal(rr.Body, want) {
		t.Fatalf("the file is not what the two groups wrote: status %d, %d bytes", rr.Status, len(rr.Body))
	}
}
