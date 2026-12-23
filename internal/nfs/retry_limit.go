package nfs

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"sync"
	"sync/atomic"
	"time"
)

// macOS repeats a request that got NFS3ERR_JUKEBOX ("try later") for ever, with
// up to 30 s between two tries. The app hangs meanwhile and learns nothing. So a
// request that changes something gets that answer only for a limited time; then
// it fails, and the app sees the error.
const (
	// retryLimit counts from the first "try later". A slow flush takes 5 to 15 s
	// and a write waits at most 30 s for a finished file. The longest expected
	// wait is a short backend outage: writes are held through its first 90 s,
	// and the client may need another 30 s before it asks again.
	retryLimit = 2 * time.Minute
	// uploadRetryLimit is for a write that waits for the upload of its own file
	// while uploads still send bytes.
	uploadRetryLimit = 30 * time.Minute
	// retryForget is longer than a client's longest pause plus the longest run
	// of one request, so a request that comes back later is a new one.
	retryForget = 5 * time.Minute
)

// uploadWait is an error whose cause ends when an upload does. UploadProgress
// counts the bytes that uploads have sent so far.
type uploadWait interface{ UploadProgress() int64 }

// retryLimiter remembers when each waiting request was first told "try later".
type retryLimiter struct {
	waiting atomic.Int64 // len(first), so that a normal reply takes no lock
	mu      sync.Mutex
	seed    maphash.Seed
	first   map[uint64]*retryWait
	clock   func() time.Time // for tests
}

type retryWait struct {
	first, moved, last time.Time
	progress           int64
}

// requestArgs returns the arguments of a request that changes something, and
// nil for any other. Call it before the handler reads them.
func requestArgs(req *request) []byte {
	switch classifyRPCAdmission(req.Header.Prog, req.Header.Proc) {
	case rpcAdmissionWrite, rpcAdmissionMutation:
	default:
		return nil
	}
	body, ok := req.Body.(*bytes.Reader)
	if !ok || body.Len() == 0 {
		return nil
	}
	most := 4 << 10 // two handles and two names fit
	if NFSProcedure(req.Header.Proc) == NFSProcedureWrite {
		most = 128
	}
	args := make([]byte, min(body.Len(), most))
	n, _ := body.ReadAt(args, body.Size()-int64(body.Len()))
	args = args[:n]
	if NFSProcedure(req.Header.Proc) == NFSProcedureWrite && len(args) >= 4 {
		// The handle and the offset name a WRITE; the data may have grown.
		handle := uint64(binary.BigEndian.Uint32(args))
		if end := 4 + (handle+3)&^3 + 8; end <= uint64(len(args)) {
			args = args[:end]
		}
	}
	return args
}

// settle records the answer to a request. It returns the error to send: err
// itself, or a final error when "try later" has lasted too long.
func (l *retryLimiter) settle(req *request, args []byte, err error) error {
	if args == nil {
		return err
	}
	var status *NFSStatusError
	later := errors.As(err, &status) && status.NFSStatus == NFSStatusJukebox
	if !later && l.waiting.Load() == 0 {
		return err
	}
	l.mu.Lock()
	defer func() { l.waiting.Store(int64(len(l.first))); l.mu.Unlock() }()
	if l.first == nil {
		l.seed, l.first = maphash.MakeSeed(), make(map[uint64]*retryWait)
	}
	now := time.Now()
	if l.clock != nil {
		now = l.clock()
	}
	var h maphash.Hash
	h.SetSeed(l.seed)
	_ = h.WriteByte(byte(req.Header.Proc))
	_, _ = h.Write(args)
	key := h.Sum64()
	if !later {
		delete(l.first, key)
		return err
	}
	w := l.first[key]
	if w == nil || now.Sub(w.last) > retryForget {
		for k, old := range l.first {
			if now.Sub(old.last) > retryForget {
				delete(l.first, k)
			}
		}
		w = &retryWait{first: now, moved: now}
		l.first[key] = w
	}
	w.last = now
	var upload uploadWait
	if errors.As(err, &upload) {
		if p := upload.UploadProgress(); p > w.progress {
			w.progress, w.moved = p, now
		}
	}
	if now.Sub(w.moved) < retryLimit && now.Sub(w.first) < uploadRetryLimit {
		return err
	}
	delete(l.first, key)
	Log.Errorf("gave up on %s after %v of \"try later\": %v", inflightOpName(req), now.Sub(w.first).Round(time.Second), err)
	return &NFSStatusError{NFSStatusIO, fmt.Errorf("no success within %v: %v", now.Sub(w.first).Round(time.Second), err)}
}
