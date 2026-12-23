package nfs

// THE SAME REQUEST, SENT AGAIN AFTER A CRASH.
//
// A client of a hard mount sends a request again until it has an answer. For a
// request that changes names that is a trap when the server died between the
// change and the answer: the second REMOVE finds no file, the second RENAME no
// source, the second MKDIR a folder that exists, and the program gets an error
// for a call that worked. An NFS server answers such a resend from the memory
// of its replies; a crash takes that memory.
//
// The resend log keeps the least that is needed. Before a request that changes
// names runs, a checksum of its procedure and arguments is appended to a file;
// when it has its final answer, that is appended too. Neither is flushed: the
// operating system keeps them when the service dies. The start after a crash
// reads the file. A request that was begun and never answered is one that the
// client sends again, with the same arguments. So is one that was answered
// "try again later" (JUKEBOX) while its work went on, in the run before or in
// this one. For such a request, "already done" is the answer of the first
// time:
//
//	REMOVE, RMDIR   the name is gone                    -> done
//	RENAME          no source, and the target is there  -> done
//	MKDIR, SYMLINK  the name is there                   -> done
//	CREATE          the name is there                   -> done
//
// A request that the server had received and not yet run finds the names as
// they were and runs as usual. The first final answer to a request ends its
// entry, so a later request with the same arguments is a new one.

import (
	"bytes"
	"encoding/binary"
	"hash/fnv"
	"os"
	"sync"
	"time"
)

const (
	resendRecord = 9 // kind, checksum
	resendBegun  = 'B'
	resendFinal  = 'F'
	resendRotate = 4 << 20 // rewrite the file when it is this large
	resendWindow = 10 * time.Minute
	// A client waits at most 30 s before it sends a request again that was
	// answered "try again later" (the macOS and the Linux client alike).
	resendLater    = 2 * time.Minute
	resendLaterMax = 4096
)

// ResendLog notes requests that change names and knows the unanswered ones of
// the run before.
type ResendLog struct {
	mu     sync.Mutex
	f      *os.File
	size   int64
	open   map[uint64]int       // begun and not finally answered, in this run
	later  map[uint64]time.Time // answered "try again later" in this run, and when
	before map[uint64]struct{}  // the same of the run before
	until  time.Time
}

// OpenResendLog starts the log at path. replay: the clients of the run before
// are still there, so its requests can come again.
func OpenResendLog(path string, replay bool) (*ResendLog, error) {
	l := &ResendLog{open: make(map[uint64]int), later: make(map[uint64]time.Time)}
	if replay {
		if raw, err := os.ReadFile(path); err == nil {
			l.before = make(map[uint64]struct{})
			for ; len(raw) >= resendRecord; raw = raw[resendRecord:] {
				key := binary.LittleEndian.Uint64(raw[1:])
				if raw[0] == resendBegun {
					l.before[key] = struct{}{}
				} else {
					delete(l.before, key)
				}
			}
			l.until = time.Now().Add(resendWindow)
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	l.f = f
	// A request of the run before stays open until it is answered in this one.
	for key := range l.before {
		l.appendLocked(resendBegun, key)
	}
	return l, nil
}

// Close ends the log and removes its file.
func (l *ResendLog) Close() {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f != nil {
		name := l.f.Name()
		_ = l.f.Close()
		_ = os.Remove(name)
		l.f = nil
	}
}

// changesNames reports the procedures that the log covers.
func changesNames(proc uint32) bool {
	switch NFSProcedure(proc) {
	case NFSProcedureCreate, NFSProcedureMkDir, NFSProcedureSymlink, NFSProcedureRemove, NFSProcedureRmDir, NFSProcedureRename:
		return true
	}
	return false
}

// resendKey is the checksum of a request: its procedure and its arguments.
func resendKey(req *request) (uint64, bool) {
	body, ok := req.Body.(*bytes.Reader)
	if !ok || !changesNames(req.Header.Proc) {
		return 0, false
	}
	args := make([]byte, body.Len())
	if _, err := body.ReadAt(args, body.Size()-int64(body.Len())); err != nil {
		return 0, false
	}
	h := fnv.New64a()
	_ = binary.Write(h, binary.LittleEndian, req.Header.Proc)
	_, _ = h.Write(args)
	return h.Sum64(), true
}

func (l *ResendLog) appendLocked(kind byte, key uint64) {
	if l.f == nil {
		return
	}
	var rec [resendRecord]byte
	rec[0] = kind
	binary.LittleEndian.PutUint64(rec[1:], key)
	if l.size >= resendRotate {
		// Only the open requests matter.
		if err := l.f.Truncate(0); err == nil {
			l.size = 0
			for open := range l.open {
				l.appendLocked(resendBegun, open)
			}
			for open := range l.before {
				l.appendLocked(resendBegun, open)
			}
		}
	}
	if n, err := l.f.Write(rec[:]); err != nil {
		_ = l.f.Close()
		l.f = nil
	} else {
		l.size += int64(n)
	}
}

// begin records the request before it runs and reports whether the run before
// had received it and not finally answered it.
func (l *ResendLog) begin(req *request) (key uint64, noted, resent bool) {
	if l == nil {
		return 0, false, false
	}
	key, ok := resendKey(req)
	if !ok {
		return 0, false, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.before != nil {
		if time.Now().After(l.until) {
			l.before = nil
		} else if _, found := l.before[key]; found {
			resent = true
		}
	}
	if at, found := l.later[key]; found {
		if time.Since(at) < resendLater {
			resent = true
		} else {
			delete(l.later, key)
		}
	}
	l.open[key]++
	l.appendLocked(resendBegun, key)
	return key, true, resent
}

// end records the answer. final: the client does not send the request again.
func (l *ResendLog) end(key uint64, final bool) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !final {
		// Its work can go on, and the client asks again.
		if len(l.later) >= resendLaterMax {
			for k, at := range l.later {
				if time.Since(at) >= resendLater {
					delete(l.later, k)
				}
			}
		}
		if len(l.later) < resendLaterMax {
			l.later[key] = time.Now()
		}
		return
	}
	delete(l.later, key)
	delete(l.open, key)
	delete(l.before, key)
	l.appendLocked(resendFinal, key)
}
