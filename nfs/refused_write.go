package nfs

import (
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A REFUSED WRITE IS SENT AGAIN, AND ONLY TO ITS OWN FILE.
//
// The mirror row of a file can change between a WRITE's handle lookup and its
// turn: a feed gives the row the volume's inode, or another call has not saved
// its row yet. The WRITE is then refused before it changed anything. As an I/O
// error that lost the file: Finder's empty new file stayed empty and was
// uploaded as the finished copy. "Try later" makes the Mac send the WRITE again,
// and the next lookup finds the row as it is now.
//
// But a handle leads to a name, and by then the name can hold another file: this
// Mac renamed a new save over it. The old bytes then landed in the new save. So
// "try later" is the answer only while the name still holds the file of the
// handle, and once a handle got that answer, each WRITE through it is checked.
// The same goes for a truncate.

const (
	// refusedWriteLimit ends the refusals of one file, so that no save hangs.
	refusedWriteLimit = 2 * time.Minute
	// refusedRunLimit ends a run of refusals after its first one, whatever lay
	// between: a wait for another reason does not run refusedWriteLimit.
	refusedRunLimit = 10 * time.Minute
	// refusedWriteGap is past the longest wait of macOS before it sends a call
	// again (30 s). A refusal after it is of another WRITE.
	refusedWriteGap = 45 * time.Second
	// maxRefusedFiles bounds the memory; the oldest goes first.
	maxRefusedFiles = 4096
	// maxAwaitedWrites bounds the list of one save. A refused WRITE that is not
	// in it holds the save for refusedWriteGap.
	maxAwaitedWrites = 1024
)

// refusedWrites remembers the handles whose WRITE was refused, by inode. A new
// file at the same name has another handle, so it starts with a clean record.
type refusedWrites struct {
	mu    sync.Mutex
	files map[uint64]*refusals
	order []uint64
	now   func() time.Time // tests only
}

type refusals struct {
	first time.Time     // of a run of refusals; zero: no run
	seen  time.Time     // the last answer of this run, a refusal or another wait
	spent time.Duration // in this run, without waits that had another reason
	wait  bool          // the last answer had another reason
}

func (r *refusedWrites) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

// again records a refusal, and reports whether the WRITE may be sent again.
func (r *refusedWrites) again(file uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now, f := r.clock(), r.files[file]
	if f == nil {
		if r.files == nil {
			r.files = make(map[uint64]*refusals)
		}
		if len(r.order) >= maxRefusedFiles {
			delete(r.files, r.order[0])
			r.order = r.order[1:]
		}
		f = &refusals{}
		r.files[file] = f
		r.order = append(r.order, file)
	}
	if gap := now.Sub(f.seen); f.first.IsZero() || gap > refusedWriteGap {
		*f = refusals{first: now}
	} else if !f.wait { // else the time since is not known to be a refusal's
		f.spent += gap
	}
	f.seen, f.wait = now, false
	return f.spent <= refusedWriteLimit && now.Sub(f.first) <= refusedRunLimit
}

// waited notes that a WRITE of file was sent away for another reason, for
// example because the upload of the file has its name. That time is healthy.
func (r *refusedWrites) waited(file uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if f := r.files[file]; f != nil && !f.first.IsZero() {
		if now := r.clock(); now.Sub(f.seen) > refusedWriteGap {
			*f = refusals{} // the refused WRITE is long gone
		} else {
			f.seen, f.wait = now, true
		}
	}
}

// worked ends the run of refusals. The handle stays known: another WRITE
// through it can still wait to be sent again.
func (r *refusedWrites) worked(file uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if f := r.files[file]; f != nil {
		*f = refusals{}
	}
}

func (r *refusedWrites) known(file uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.files[file] != nil
}

// noteWait looks at the answer of a WRITE or truncate: "try later" for another
// reason than a refusal is a healthy wait.
func (jfs *juiceFS) noteWait(err error) {
	if pin.IsSpoolBusy(err) || (errors.Is(err, errFUSETimeout) && !errors.Is(err, metadata.ErrMirrorConflict)) {
		jfs.handler.refusedWrites.waited(jfs.file)
	}
}

// sendAgain answers a WRITE or truncate of name that failed with err before it
// changed anything. The caller owns the name.
func (jfs *juiceFS) sendAgain(name string, err error) error {
	h := jfs.handler
	if !errors.Is(err, metadata.ErrMirrorConflict) {
		return err
	}
	if same, known := jfs.holdsFile(name, 0); known && !same {
		return err
	}
	if !h.refusedWrites.again(jfs.file) {
		jmlog.Warn("a write was refused for too long; the application gets an error, and the file keeps what it has",
			"path", name, "limit", refusedWriteLimit.String(), "limit_with_waits", refusedRunLimit.String(), "error", err.Error())
		return err
	}
	if spool := h.spool.Load(); spool != nil {
		if save, ok := spool.LookupActive(name); ok {
			save.awaitWrite(jfs.file, jfs.write, time.Now().Add(refusedWriteGap))
		}
	}
	return fmt.Errorf("%w: %w", errFUSETimeout, err)
}

// AnnounceWrite implements internal/nfs.WriteAnnouncer: the request is a WRITE
// of these bytes.
func (jfs *juiceFS) AnnounceWrite(offset uint64, count uint32) {
	if offset <= math.MaxInt64-uint64(count) {
		jfs.write = &byteRange{int64(offset), int64(offset) + int64(count)}
	}
}

type byteRange struct{ off, end int64 }

// awaitedWrite is a refused WRITE of a save that can still come: what is not
// here yet of the bytes that it had. A truncate has no bytes (nil).
type awaitedWrite struct {
	file  uint64 // of its handle: another handle's WRITE is another one
	bytes *byteRange
	until time.Time // then the Mac does not send it again
}

// awaitedWrites keeps a save from its upload while the Mac waits up to 30 s
// before it sends a refused WRITE again: the sweeper would upload a short file.
type awaitedWrites struct {
	mu   sync.Mutex
	list []awaitedWrite
	more time.Time // the end for those that had no room
}

func (e *SpoolEntry) awaitWrite(file uint64, bytes *byteRange, until time.Time) {
	a := &e.awaited
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	a.list = slices.DeleteFunc(a.list, func(w awaitedWrite) bool {
		same := w.file == file && (w.bytes == nil) == (bytes == nil) && (bytes == nil || *w.bytes == *bytes)
		return same || now.After(w.until)
	})
	if len(a.list) >= maxAwaitedWrites {
		a.more = until
		return
	}
	a.list = append(a.list, awaitedWrite{file, bytes, until})
}

// writeArrived takes bytes off the refused WRITEs of the handle, also when the
// Mac sends them in other pieces. bytes is nil for a truncate that worked.
func (e *SpoolEntry) writeArrived(file uint64, bytes *byteRange) {
	a := &e.awaited
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.list) == 0 {
		return // nearly always
	}
	left := make([]awaitedWrite, 0, len(a.list))
	for _, w := range a.list {
		switch {
		case w.file != file || (w.bytes == nil) != (bytes == nil):
			left = append(left, w)
		case bytes == nil:
		case bytes.end <= w.bytes.off || bytes.off >= w.bytes.end:
			left = append(left, w)
		default:
			if bytes.off > w.bytes.off {
				left = append(left, awaitedWrite{file, &byteRange{w.bytes.off, bytes.off}, w.until})
			}
			if bytes.end < w.bytes.end {
				left = append(left, awaitedWrite{file, &byteRange{bytes.end, w.bytes.end}, w.until})
			}
		}
	}
	if len(left) <= maxAwaitedWrites { // else the old list holds the save longer, not shorter
		a.list = left
	}
}

// awaitsWrite reports that a refused WRITE of the save can still come.
func (e *SpoolEntry) awaitsWrite() bool {
	a := &e.awaited
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	return now.Before(a.more) || slices.ContainsFunc(a.list, func(w awaitedWrite) bool { return now.Before(w.until) })
}

// checkResend refuses a WRITE through a handle that got "try later", if the name
// holds another file now. node is the inode of the opened file on the volume, 0
// before the open. The caller owns the name.
func (jfs *juiceFS) checkResend(name string, node uint64) error {
	if !jfs.handler.refusedWrites.known(jfs.file) {
		return nil
	}
	same, known := jfs.holdsFile(name, node)
	if !known {
		return errFUSETimeout
	}
	if same {
		return nil
	}
	jmlog.Warn("refusing a repeated write: another file has the name now", "path", name,
		"handle_inode", fmt.Sprintf("%x", jfs.file))
	return &nfslib.NFSStatusError{NFSStatus: nfslib.NFSStatusStale}
}

// holdsFile reports whether name holds the file of the request's handle: this
// Mac's save that waits there, or else the file on the volume (node, or 0 to ask
// for it). known is false when the volume did not answer.
func (jfs *juiceFS) holdsFile(name string, node uint64) (same, known bool) {
	h := jfs.handler
	spool := h.spool.Load()
	if spool == nil || jfs.file == 0 {
		return false, true // nothing leads from the request to a file
	}
	if save, ok := spool.LookupActive(name); ok {
		return spool.uploads.same(jfs.file, save.Inode()), true
	}
	row := h.store.LookupByPath(name)
	if node == 0 && pin.IsOffline() {
		return row != nil && spool.uploads.same(jfs.file, row.Inode), true
	}
	if node == 0 {
		info, ok := h.lstatRel(metrics.FUSESrcForeground, name, fuseStatTimeout())
		if !ok {
			return false, false
		}
		node = inodeOnVolume(info)
	}
	if node == 0 {
		return false, true
	}
	if row != nil && row.Inode == jfs.file {
		// A row can have a local number whose file on the volume was never seen:
		// another client's event brought it.
		spool.uploads.adopt(jfs.file, node)
	}
	return spool.uploads.same(jfs.file, node), true
}

func inodeOnVolume(info os.FileInfo) uint64 {
	if info == nil {
		return 0
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		return st.Ino
	}
	return 0
}

// uploadedInodes leads from the inode a save had here, which is the one in its
// NFS handle, to the one its upload got on the volume. JuiceFS gives a number to
// one file only.
type uploadedInodes struct {
	mu    sync.Mutex
	next  map[uint64]uint64
	order []uint64
}

const (
	// A handle whose entry was dropped gets the error instead of "try later".
	maxUploadedInodes = 1 << 17
	maxInodeSteps     = 64 // saves in a row through one handle
)

func (u *uploadedInodes) last(inode uint64) uint64 {
	for range maxInodeSteps {
		next, ok := u.next[inode]
		if !ok {
			break
		}
		inode = next
	}
	return inode
}

func (u *uploadedInodes) note(inode, node uint64) {
	if inode == 0 || node == 0 {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	from := u.last(inode)
	if from == node {
		return
	}
	if u.next == nil {
		u.next = make(map[uint64]uint64)
	}
	if len(u.order) >= maxUploadedInodes {
		delete(u.next, u.order[0])
		u.order = u.order[1:]
	}
	u.next[from] = node
	u.order = append(u.order, from)
}

// noteUpload is note for an upload that landed as backing ("device:inode").
func (u *uploadedInodes) noteUpload(inode uint64, backing string) {
	if _, number, ok := strings.Cut(backing, ":"); ok {
		if node, err := strconv.ParseUint(number, 10, 64); err == nil {
			u.note(inode, node)
		}
	}
}

// adopt is note for a local number that no file of the volume is known for.
func (u *uploadedInodes) adopt(inode, node uint64) {
	u.mu.Lock()
	known := !syntheticInode(u.last(inode))
	u.mu.Unlock()
	if !known {
		u.note(inode, node)
	}
}

// same reports that inode's file is the one now known as node.
func (u *uploadedInodes) same(inode, node uint64) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.last(inode) == u.last(node)
}
