package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// retryClient sends requests as macOS does: the same arguments again after a
// pause that doubles from 1 to 30 s, for as long as the answer is "try later".
type retryClient struct {
	t   *testing.T
	fs  *mockFS
	srv *Server
	now time.Time
}

func newRetryClient(t *testing.T) *retryClient {
	r := &retryClient{t: t, now: time.Unix(1_800_000_000, 0),
		fs: &mockFS{file: &trackFile{}, lstatInfo: &mockFileInfo{name: "f.bin", mode: 0o644}}}
	r.srv = &Server{Handler: &mockHandler{fs: r.fs}}
	setRetryClock(r.srv, func() time.Time { return r.now })
	return r
}

func (r *retryClient) send(proc NFSProcedure, args ...any) NFSStatus {
	r.t.Helper()
	var body bytes.Buffer
	for _, a := range args {
		if err := xdr.Write(&body, a); err != nil {
			r.t.Fatal(err)
		}
	}
	var reply bytes.Buffer
	w := &response{conn: &conn{Server: r.srv}, writer: &reply, errorFmt: basicErrorFormatter,
		req: &request{Header: rpc.Header{Prog: nfsServiceID, Vers: 3, Proc: uint32(proc)}, Body: bytes.NewReader(body.Bytes())}}
	if err := w.handle(context.Background(), w); err != nil {
		r.t.Fatal(err)
	}
	const envelope = 24 // xid, reply, accepted, two verifier words, success
	if reply.Len() < envelope+4 {
		r.t.Fatalf("reply of %d bytes has no status", reply.Len())
	}
	return NFSStatus(binary.BigEndian.Uint32(reply.Bytes()[envelope:]))
}

func (r *retryClient) write(offset uint64) NFSStatus {
	r.t.Helper()
	return r.send(NFSProcedureWrite, []byte{1}, offset, uint32(4), uint32(unstable), []byte("data"))
}

// repeat sends until the answer is not "try later" or most has passed.
func (r *retryClient) repeat(most time.Duration, send func() NFSStatus) (NFSStatus, time.Duration) {
	r.t.Helper()
	start := r.now
	for pause := time.Second; ; pause = min(2*pause, 30*time.Second) {
		status := send()
		if waited := r.now.Sub(start); status != NFSStatusJukebox || waited > most {
			return status, waited
		}
		r.now = r.now.Add(pause)
	}
}

func TestRequestThatChangesSomethingFailsAfterTheRetryLimit(t *testing.T) {
	later := fmt.Errorf("backend: %w", ErrFUSETimeout)
	for name, tc := range map[string]struct {
		break_ func(*retryClient)
		send   func(*retryClient) NFSStatus
	}{
		"write, file waits for its upload": {func(r *retryClient) { r.fs.openErr = fmt.Errorf("busy: %w", pin.ErrSpoolBusy) }, func(r *retryClient) NFSStatus { return r.write(0) }},
		"write, open refused":              {func(r *retryClient) { r.fs.openErr = later }, func(r *retryClient) NFSStatus { return r.write(0) }},
		"write, bytes refused":             {func(r *retryClient) { r.fs.file.writeAtErr = later }, func(r *retryClient) NFSStatus { return r.write(0) }},
		"write, backend away":              {func(r *retryClient) { r.fs.file.writeAtErr = fmt.Errorf("blip: %w", ErrBackendBlip) }, func(r *retryClient) NFSStatus { return r.write(0) }},
		"write, close refused":             {func(r *retryClient) { r.fs.file.closeErr = later }, func(r *retryClient) NFSStatus { return r.write(0) }},
		"commit": {func(r *retryClient) { r.srv.Handler = &mockHandler{fs: &refusingFS{mockFS: r.fs, err: later}} }, func(r *retryClient) NFSStatus {
			return r.send(NFSProcedureCommit, []byte{1}, uint64(0), uint32(0))
		}},
		"rename": {func(r *retryClient) {
			r.fs.lstatInfo = &mockFileInfo{name: "dir", dir: true, mode: os.ModeDir | 0o755}
			r.srv.Handler = &mockHandler{fs: &refusingFS{mockFS: r.fs, err: later}}
		}, func(r *retryClient) NFSStatus {
			return r.send(NFSProcedureRename, []byte{1}, "a", []byte{1}, "b")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRetryClient(t)
			tc.break_(r)
			status, waited := r.repeat(time.Hour, func() NFSStatus { return tc.send(r) })
			if status != NFSStatusIO || waited < 2*time.Minute || waited > 150*time.Second {
				t.Fatalf("status %v after %v, want an I/O error after 2 to 2.5 minutes", status, waited)
			}
			// A new try by the app starts with a new limit.
			if status := tc.send(r); status != NFSStatusJukebox {
				t.Fatalf("first answer to a new try is %v, want try later", status)
			}
		})
	}
}

type refusingFS struct {
	*mockFS
	err error
}

func (f *refusingFS) CommitFile(string) error     { return f.err }
func (f *refusingFS) Rename(string, string) error { return f.err }

func TestRetryLimitCountsOneRequestOnly(t *testing.T) {
	r := newRetryClient(t)
	busy := fmt.Errorf("busy: %w", pin.ErrSpoolBusy)
	for n := range 100 { // each block waits 90 s, then lands
		r.fs.openErr = busy
		if status, waited := r.repeat(90*time.Second, func() NFSStatus { return r.write(uint64(n) << 20) }); status != NFSStatusJukebox {
			t.Fatalf("block %d: %v after %v", n, status, waited)
		}
		r.fs.openErr = nil
		if status := r.write(uint64(n) << 20); status != NFSStatusOk {
			t.Fatalf("block %d: %v", n, status)
		}
	}
	// The same block again, after it landed, is a new request.
	r.fs.openErr = busy
	if status := r.write(0); status != NFSStatusJukebox {
		t.Fatalf("a block written again: %v", status)
	}
	if n := len(r.srv.retries.first); n != 1 {
		t.Fatalf("%d requests remembered, want 1", n)
	}
}

type movingUpload struct{ sent *int64 }

func (movingUpload) Error() string           { return "upload" }
func (movingUpload) Unwrap() error           { return pin.ErrSpoolBusy }
func (m movingUpload) UploadProgress() int64 { return *m.sent }

func TestWriteWaitsLongerWhileUploadsSendBytes(t *testing.T) {
	r := newRetryClient(t)
	var sent int64
	r.fs.openErr = movingUpload{&sent}
	send := func() NFSStatus { sent += 1 << 20; return r.write(0) }
	if status, waited := r.repeat(20*time.Minute, send); status != NFSStatusJukebox {
		t.Fatalf("%v after %v although bytes moved", status, waited)
	}
	// The bytes stop: the short limit counts from the last one.
	if status, waited := r.repeat(time.Hour, func() NFSStatus { return r.write(0) }); status != NFSStatusIO || waited > 3*time.Minute {
		t.Fatalf("%v, %v after the last byte", status, waited)
	}
	if status, waited := r.repeat(2*time.Hour, send); status != NFSStatusIO || waited > 31*time.Minute {
		t.Fatalf("%v after %v, want an error after 30 minutes at most", status, waited)
	}
}

// On a slow link the writes to one file queue. One that keeps losing its turn
// waits while the others land; writes to another file do not count.
func TestWriteWaitsLongerWhileItsFileMoves(t *testing.T) {
	for _, same := range []bool{true, false} {
		r := newRetryClient(t)
		other := []byte{1}
		if !same {
			other = []byte{2}
		}
		status, waited := r.repeat(10*time.Minute, func() NFSStatus {
			r.fs.file.writeAtErr = nil
			if s := r.send(NFSProcedureWrite, other, uint64(1<<20), uint32(4), uint32(unstable), []byte("data")); s != NFSStatusOk {
				t.Fatalf("the other write: %v", s)
			}
			r.fs.file.writeAtErr = ErrFUSETimeout
			return r.write(0)
		})
		if want := map[bool]NFSStatus{true: NFSStatusJukebox, false: NFSStatusIO}[same]; status != want {
			t.Fatalf("same file %v: %v after %v, want %v", same, status, waited, want)
		}
		if !same {
			continue
		}
		if status, waited := r.repeat(time.Hour, func() NFSStatus { return r.write(0) }); status != NFSStatusIO || waited > 3*time.Minute {
			t.Fatalf("%v, %v after the last write that landed", status, waited)
		}
	}
}

func TestReadsKeepTryLater(t *testing.T) {
	r := newRetryClient(t)
	r.fs.openErr = errors.Join(ErrFUSETimeout)
	if status, _ := r.repeat(time.Hour, func() NFSStatus { return r.send(NFSProcedureRead, []byte{1}, uint64(0), uint32(4)) }); status != NFSStatusJukebox {
		t.Fatalf("read: %v", status)
	}
}
