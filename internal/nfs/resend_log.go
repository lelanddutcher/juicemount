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
// reads the file. A request that was begun and has no final answer is one that
// the client sends again, with the same arguments. That it was begun does not
// say that it was done: another program or a teammate can have made or removed
// the name since. "Done" is the answer only with a proof:
//
//	REMOVE, RMDIR   the name is gone
//	RENAME          no source, and the target is the file that the request moved
//	MKDIR           the folder is there
//	SYMLINK         the same link is there
//	CREATE          the name is a save of this client that still waits and has no
//	                byte yet: the client writes only after the answer
//
// Without the proof the request is answered as any other. So is a request that
// comes again in the same run after "try again later": the filesystem knows
// exactly which of those ended late (nfs/mutation_retry.go).
//
// A request that the server had received and not yet run finds the names as
// they were and runs as usual. The first final answer to a request ends its
// entry, so a later request with the same arguments is a new one.

import (
	"bytes"
	"encoding/binary"
	"hash/fnv"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	resendRecord = 17 // kind, checksum, file
	resendBegun  = 'B'
	resendFile   = 'N' // what the request is about, see noteFile
	resendFinal  = 'F'
	resendRotate = 4 << 20 // rewrite the file when it is this large
	resendWindow = 10 * time.Minute
)

// ResendLog notes requests that change names and knows the unanswered ones of
// the run before.
type ResendLog struct {
	mu     sync.Mutex
	f      *os.File
	size   int64
	open   map[uint64]uint64 // begun and not finally answered, in this run -> its file
	before map[uint64]uint64 // the same of the run before
	until  time.Time
}

// readResendLog returns the requests of the log at path that have no final
// answer, with what each one noted about its file.
func readResendLog(path string) map[uint64]uint64 {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	open := make(map[uint64]uint64)
	for ; len(raw) >= resendRecord; raw = raw[resendRecord:] {
		key, file := binary.LittleEndian.Uint64(raw[1:]), binary.LittleEndian.Uint64(raw[9:])
		switch raw[0] {
		case resendBegun:
			if _, again := open[key]; !again {
				open[key] = 0
			}
		case resendFile:
			open[key] = file
		default:
			delete(open, key)
		}
	}
	return open
}

// OpenResendLog starts the log at path. replay: the clients of the run before
// are still there, so its requests can come again.
func OpenResendLog(path string, replay bool) (*ResendLog, error) {
	l := &ResendLog{open: make(map[uint64]uint64)}
	if replay {
		l.before = readResendLog(path)
		l.until = time.Now().Add(resendWindow)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	l.f = f
	// A request of the run before stays open until it is answered in this one.
	for key, file := range l.before {
		l.appendOpenLocked(key, file)
	}
	return l, nil
}

// OpenCreates reads the log of a run that died, and reports for a path whether
// that run was inside a CREATE of it. Call it before OpenResendLog.
func OpenCreates(path string) func(name string) bool {
	files := make(map[uint64]bool)
	for _, file := range readResendLog(path) {
		files[file] = true
	}
	return func(name string) bool { return files[createdName(name)] }
}

// createdName is what a CREATE notes: a checksum of the path. The top bit keeps
// it apart from 0.
func createdName(name string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(strings.Trim(name, "/")))
	return h.Sum64() | 1<<63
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

func (l *ResendLog) appendOpenLocked(key, file uint64) {
	l.appendLocked(resendBegun, key, 0)
	if file != 0 {
		l.appendLocked(resendFile, key, file)
	}
}

func (l *ResendLog) appendLocked(kind byte, key, file uint64) {
	if l.f == nil {
		return
	}
	var rec [resendRecord]byte
	rec[0] = kind
	binary.LittleEndian.PutUint64(rec[1:], key)
	binary.LittleEndian.PutUint64(rec[9:], file)
	if l.size >= resendRotate {
		// Only the open requests matter.
		if err := l.f.Truncate(0); err == nil {
			l.size = 0
			for _, m := range []map[uint64]uint64{l.before, l.open} {
				for key, file := range m {
					l.appendOpenLocked(key, file)
				}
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

// begin records the request before it runs. resent: the run before had received
// it and not finally answered it; file is what that run noted.
func (l *ResendLog) begin(req *request) (key uint64, noted, resent bool, file uint64) {
	if l == nil {
		return 0, false, false, 0
	}
	key, ok := resendKey(req)
	if !ok {
		return 0, false, false, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.before != nil && time.Now().After(l.until) {
		l.before = nil
	}
	file, resent = l.before[key]
	if _, again := l.open[key]; !again {
		l.open[key] = file
		l.appendLocked(resendBegun, key, 0)
	}
	return key, true, resent, file
}

// noteFile records which file an open request is about, before it changes
// anything: RENAME its number, CREATE createdName. 0 says nothing.
func (l *ResendLog) noteFile(key, file uint64) {
	if l == nil || file == 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if was, open := l.open[key]; open && was != file {
		l.open[key] = file
		l.appendLocked(resendFile, key, file)
	}
}

// end records the answer. final: the client does not send the request again.
func (l *ResendLog) end(key uint64, final bool) {
	if l == nil || !final {
		return // "try again later": its work can go on, and the client asks again
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.open, key)
	delete(l.before, key)
	l.appendLocked(resendFinal, key, 0)
}
