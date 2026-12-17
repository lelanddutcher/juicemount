package jmengine

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/juicedata/juicefs/pkg/meta"
)

type controlCall struct {
	cmd     uint32
	payload []byte
}

type fakeController struct {
	fakeReader
	mu        sync.Mutex
	calls     []controlCall
	reply     []byte
	errno     syscall.Errno
	block     chan struct{}
	started   chan struct{}
	cancelled chan struct{}
}

func (f *fakeController) Control(ctx context.Context, cmd uint32, payload []byte) ([]byte, syscall.Errno) {
	f.mu.Lock()
	f.calls = append(f.calls, controlCall{cmd: cmd, payload: append([]byte(nil), payload...)})
	reply, errno, block := f.reply, f.errno, f.block
	f.mu.Unlock()
	if block != nil {
		if f.started != nil {
			select {
			case f.started <- struct{}{}:
			default:
			}
		}
		select {
		case <-block:
		case <-ctx.Done():
			if f.cancelled != nil {
				select {
				case f.cancelled <- struct{}{}:
				default:
				}
			}
			return nil, syscall.ETIMEDOUT
		}
	}
	return reply, errno
}

func (f *fakeController) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func refreshControlPayload(ver byte, ino uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{ver}, ino)
}

func TestJMControlNoBackendIsENOSYS(t *testing.T) {
	_, path := serve(t, Config{Engine: newFakeReader()})
	c, h := dialHello(t, path, testToken, wire.ProtoMajor)
	var hello wire.HelloReply
	if err := json.Unmarshal(h.Body, &hello); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(hello.Ops, wire.OpControl.String()) || len(hello.Control) != 0 {
		t.Fatalf("hello advertised control without ControlBackend: ops=%v control=%v", hello.Ops, hello.Control)
	}
	r := rawCall(t, c, wire.OpControl, wire.ClassCtl, wire.EncodeControl(meta.JMLinkPolicy, []byte{1}))
	if r.Status != uint32(syscall.ENOSYS) {
		t.Fatalf("OpControl without ControlBackend: status %d, want ENOSYS", r.Status)
	}
}

func TestJMControlAllowlistAndValidation(t *testing.T) {
	fc := &fakeController{fakeReader: *newFakeReader(), reply: []byte{0, 1, 2}}
	_, path := serve(t, Config{Engine: fc})
	c, h := dialHello(t, path, testToken, wire.ProtoMajor)
	var hello wire.HelloReply
	if err := json.Unmarshal(h.Body, &hello); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(hello.Ops, wire.OpControl.String()) {
		t.Fatalf("hello missing control op: %v", hello.Ops)
	}
	if !slices.Equal(hello.Control, []int{meta.JMPinCache, meta.JMLinkPolicy, meta.JMRefreshInode}) {
		t.Fatalf("hello control list = %v", hello.Control)
	}

	// Short body (< 4 bytes) is EINVAL before backend.
	for _, n := range []int{0, 1, 3} {
		r := rawCall(t, c, wire.OpControl, wire.ClassCtl, make([]byte, n))
		if r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("short body (%d bytes): status %d, want EINVAL", n, r.Status)
		}
	}

	// Disallowed control commands must fail with EPERM before reaching backend.
	disallowed := []uint32{
		0, 1101, 1102, 1103, 1104,
		meta.Rmr, meta.CompactPath, meta.FillCache, meta.Clone,
		meta.LegacyInfo, meta.InfoV2, meta.OpSummary, 99999,
	}
	for _, cmd := range disallowed {
		r := rawCall(t, c, wire.OpControl, wire.ClassCtl, wire.EncodeControl(cmd, []byte{1, 2, 3}))
		if r.Status != uint32(syscall.EPERM) {
			t.Fatalf("disallowed cmd %d: status %d, want EPERM", cmd, r.Status)
		}
	}

	// 1107 (JMRefreshInode) rejects bad length, inode 0, special nodes, and high-bit inodes.
	badRefreshPayloads := [][]byte{
		nil,
		{2, 0, 0, 1},
		append(refreshControlPayload(2, 7), 0),
		refreshControlPayload(2, 0),
		refreshControlPayload(2, 0x7FFFFFFF00000000),
		refreshControlPayload(2, 0x7FFFFFFF00000002),
		refreshControlPayload(2, uint64(meta.TrashInode)),
		refreshControlPayload(2, 1<<63),
		refreshControlPayload(2, ^uint64(0)),
	}
	for _, p := range badRefreshPayloads {
		r := rawCall(t, c, wire.OpControl, wire.ClassCtl, wire.EncodeControl(meta.JMRefreshInode, p))
		if r.Status != uint32(syscall.EINVAL) {
			t.Fatalf("bad refresh payload %x: status %d, want EINVAL", p, r.Status)
		}
	}
	if fc.callCount() != 0 {
		t.Fatalf("refused control requests reached backend: %d", fc.callCount())
	}

	// Allowlisted commands reach backend and return exact raw bytes.
	for _, tc := range []struct {
		cmd     uint32
		payload []byte
	}{
		{meta.JMPinCache, []byte{meta.JMPinOpStatus, 0, 0, 0, 0, 0, 0, 0, 7}},
		{meta.JMLinkPolicy, []byte{1}},
		{meta.JMRefreshInode, refreshControlPayload(2, 42)},
	} {
		r := rawCall(t, c, wire.OpControl, wire.ClassCtl, wire.EncodeControl(tc.cmd, tc.payload))
		if r.Status != 0 || !bytes.Equal(r.Body, fc.reply) {
			t.Fatalf("cmd %d: status %d body %x", tc.cmd, r.Status, r.Body)
		}
	}
	if fc.callCount() != 3 {
		t.Fatalf("backend saw %d calls, want 3", fc.callCount())
	}

	// Oversized reply is capped at MaxReplyBody.
	fc.mu.Lock()
	fc.reply = make([]byte, wire.MaxReplyBody+1)
	fc.mu.Unlock()
	if r := rawCall(t, c, wire.OpControl, wire.ClassCtl, wire.EncodeControl(meta.JMLinkPolicy, []byte{1})); r.Status != uint32(syscall.EMSGSIZE) {
		t.Fatalf("oversize control reply: status %d, want EMSGSIZE", r.Status)
	}
}

func TestJMControlLaneAndCancel(t *testing.T) {
	if opClass(wire.Request{Op: wire.OpControl, Class: wire.ClassBulk}) != wire.ClassCtl {
		t.Fatal("OpControl counted outside ClassCtl")
	}
	fc := &fakeController{
		fakeReader: *newFakeReader(),
		block:      make(chan struct{}),
		started:    make(chan struct{}, 1),
		cancelled:  make(chan struct{}, 1),
	}
	defer close(fc.block)
	_, path := serve(t, Config{Engine: fc})
	c, _ := dialHello(t, path, testToken, wire.ProtoMajor)
	if err := wire.WriteRequest(c, wire.Request{
		Op: wire.OpControl, Class: wire.ClassCtl,
		Body: wire.EncodeControl(meta.JMRefreshInode, refreshControlPayload(2, 10)),
	}); err != nil {
		t.Fatal(err)
	}
	<-fc.started
	c.Close()
	select {
	case <-fc.cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("closing connection did not cancel Control")
	}
}
