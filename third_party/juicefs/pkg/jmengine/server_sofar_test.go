package jmengine

// JuiceMount-owned test (patch 0055): OpSyncNow, the flush of what is written so far.

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"syscall"
	"testing"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

// soFarWriter is a write backend that can flush what is written so far.
type soFarWriter struct {
	*fakeWriter
	mu    sync.Mutex
	calls []string
	marks []uint64
	fail  syscall.Errno
}

func (f *soFarWriter) note(call string, mark uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls, f.marks = append(f.calls, call), append(f.marks, mark)
}

func (f *soFarWriter) MarkSoFar(ctx context.Context, ino, fh uint64) (uint64, syscall.Errno) {
	f.note("mark", 0)
	return 7, f.fail
}

func (f *soFarWriter) SentSoFar(ctx context.Context, ino, fh, mark uint64) syscall.Errno {
	f.note("sent", mark)
	return f.fail
}

func (f *soFarWriter) KeptSoFar(ctx context.Context, ino, fh, mark uint64) syscall.Errno {
	f.note("kept", mark)
	return f.fail
}

func helloOps(t *testing.T, h wire.Reply) []string {
	t.Helper()
	var hello wire.HelloReply
	if err := json.Unmarshal(h.Body, &hello); err != nil {
		t.Fatal(err)
	}
	return hello.Ops
}

// An engine that cannot flush what is written so far does not offer the request, and
// refuses it.
func TestJMSyncNowOnlyWithABackend(t *testing.T) {
	_, path := serve(t, Config{Engine: newFakeWriter()})
	c, h := dialHello(t, path, testToken, wire.ProtoMajor)
	if ops := helloOps(t, h); slices.Contains(ops, wire.OpSyncNow.String()) {
		t.Fatalf("hello offers syncnow without a backend: %v", ops)
	}
	o, st := openFile(t, c, 10, wire.OpenFlagWrite)
	if st != 0 {
		t.Fatalf("open: %d", st)
	}
	if r := callClass(t, c, wire.ClassWrite, wire.OpSyncNow, wire.SyncNowRequest{FH: o.Handle, Ino: 10}); r.Status != uint32(syscall.ENOSYS) {
		t.Fatalf("syncnow without a backend: status %d, want ENOSYS", r.Status)
	}
}

// The three steps reach the backend, each with its mark, through a handle that can
// write, and the answer of the backend is the answer.
func TestJMSyncNow(t *testing.T) {
	fw := &soFarWriter{fakeWriter: newFakeWriter()}
	_, path := serve(t, Config{Engine: fw})
	c, h := dialHello(t, path, testToken, wire.ProtoMajor)
	if ops := helloOps(t, h); !slices.Contains(ops, wire.OpSyncNow.String()) {
		t.Fatalf("hello does not offer syncnow: %v", ops)
	}
	o, st := openFile(t, c, 10, wire.OpenFlagWrite)
	if st != 0 {
		t.Fatalf("open: %d", st)
	}
	call := func(r wire.SyncNowRequest) wire.Reply { return callClass(t, c, wire.ClassWrite, wire.OpSyncNow, r) }
	r := call(wire.SyncNowRequest{FH: o.Handle, Ino: 10})
	var got wire.SyncNowReply
	if r.Status != 0 || json.Unmarshal(r.Body, &got) != nil || got.Mark != 7 {
		t.Fatalf("mark: status %d, body %s, want mark 7", r.Status, r.Body)
	}
	if r := call(wire.SyncNowRequest{FH: o.Handle, Ino: 10, Wait: wire.SyncNowSent, Mark: 7}); r.Status != 0 {
		t.Fatalf("sent: status %d", r.Status)
	}
	if r := call(wire.SyncNowRequest{FH: o.Handle, Ino: 10, Wait: wire.SyncNowKept, Mark: 5}); r.Status != 0 {
		t.Fatalf("kept: status %d", r.Status)
	}
	fw.mu.Lock()
	calls, marks := slices.Clone(fw.calls), slices.Clone(fw.marks)
	fw.mu.Unlock()
	if !slices.Equal(calls, []string{"mark", "sent", "kept"}) || !slices.Equal(marks, []uint64{0, 7, 5}) {
		t.Fatalf("the backend got %v with the marks %v", calls, marks)
	}
	// What is refused before the backend.
	for name, bad := range map[string]wire.SyncNowRequest{
		"no inode":          {FH: o.Handle, Ino: 0},
		"another inode":     {FH: o.Handle, Ino: 11},
		"an unknown step":   {FH: o.Handle, Ino: 10, Wait: 3},
		"an unknown handle": {FH: o.Handle + 99, Ino: 10},
	} {
		want := syscall.EBADF
		if name == "no inode" || name == "an unknown step" {
			want = syscall.EINVAL
		}
		if r := call(bad); r.Status != uint32(want) {
			t.Fatalf("%s: status %d, want %d", name, r.Status, want)
		}
	}
	ro, st := openFile(t, c, 10, 0)
	if st != 0 {
		t.Fatalf("open to read: %d", st)
	}
	if r := call(wire.SyncNowRequest{FH: ro.Handle, Ino: 10}); r.Status != uint32(syscall.EBADF) {
		t.Fatalf("a handle that cannot write: status %d, want EBADF", r.Status)
	}
	fw.mu.Lock()
	n := len(fw.calls)
	fw.fail = syscall.ENOSPC
	fw.mu.Unlock()
	if n != 3 {
		t.Fatalf("%d calls reached the backend, want the 3 good ones", n)
	}
	if r := call(wire.SyncNowRequest{FH: o.Handle, Ino: 10, Wait: wire.SyncNowKept, Mark: 7}); r.Status != uint32(syscall.ENOSPC) {
		t.Fatalf("a refusal of the volume: status %d, want ENOSPC", r.Status)
	}
}
