package nfs

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// POST-RENAME LATE-WRITER RESCUE (SAVE-27 PART B).
//
// Even when a replacing rename atomically checks the destination inside its
// Redis transaction (rename_expect.go, JuiceFS patch 0048), a teammate that
// already holds an open descriptor to the old inode can flush buffered writes
// (or issue new writes/ftruncate/fallocate) AFTER our rename has moved that
// inode into .trash/<hour>/<parent>-<inode>-<name>.
//
// JuiceFS's doWrite does not reject writes to trashed inodes, so the teammate
// receives success and their version is left stranded in .trash until cleanup
// deletes it.
//
// After every replacing rename succeeds, we schedule lightweight background
// checks (one Redis GET of i<oldIno> per check) over a bounded window. If the
// displaced inode is still in trash and its length, mtime, or observed ctime
// changed after replacement, we rescue it back into its original folder as
// "<name> (conflict teammate <date>)<ext>" via JMRescueTrash (patch 0060,
// cmd 1113, RenameNoReplace). Any further writes on the teammate's open fd
// continue landing directly in the rescued conflict copy.

// jfsMsgRescueTrash is meta.JMRescueTrash (patch 0060).
const jfsMsgRescueTrash = 1113

const (
	rescueTrashVersion     = 1
	rescueTrashReplyMarker = 0xA7
	lateWriterWatchMax     = 4096
	lateWriterMaxAge       = 5 * time.Minute
	lateWriterOfflineRetry = 5 * time.Second
	lateWriterCheckTimeout = 10 * time.Second
)

var (
	defaultLateWriterDelays = []time.Duration{
		1 * time.Second,
		4 * time.Second,
		12 * time.Second,
		30 * time.Second,
	}
	rescueTrashMissing atomic.Bool
)

var errLateWriterNoRedis = errors.New("no metadata server connection for late-writer check")

// replacedTarget records the displaced file of a replacing rename.
type replacedTarget struct {
	nfsPath   string
	dest      string
	parentIno uint64
	destName  string
	old       metadata.FileNow
}

type lateWriterItem struct {
	target      replacedTarget
	nextCheck   time.Time
	deadline    time.Time
	step        int
	prevCtimeNs int64
	delays      []time.Duration
}

type lateWriterWatch struct {
	checkMu  sync.Mutex // serializes check cycles; always acquired before mu
	mu       sync.Mutex
	items    []*lateWriterItem
	inFlight int
	wake     chan struct{}
	running  bool
	stopping bool
	wg       sync.WaitGroup

	// Per-drainer test hooks (nil in production). Guarded by mu.
	delays  []time.Duration
	inspect func(ctx context.Context, inode uint64) (metadata.InodeState, error)
	rescue  func(trashDir, expectedIno, destParent uint64, trashName, destName string) error
}

func (w *lateWriterWatch) stopAccepting() {
	w.mu.Lock()
	w.stopping = true
	w.mu.Unlock()
}

func (w *lateWriterWatch) isEmpty() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.running
}

func (w *lateWriterWatch) waitAll() {
	w.wg.Wait()
}

func (w *lateWriterWatch) pendingCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.items)
}

// trashEntryName matches JuiceFS baseMeta.trashEntry (<parent>-<ino>-<name>,
// truncated to 255 bytes if longer).
func trashEntryName(parent, ino uint64, name string) string {
	s := fmt.Sprintf("%d-%d-%s", parent, ino, name)
	if len(s) > maxNameBytes {
		s = s[:maxNameBytes]
	}
	return s
}

// watchReplacedInode schedules post-rename checks on the displaced inode of a
// replacing rename. It never blocks the caller and exits its background
// goroutine automatically once no items remain.
func (d *Drainer) watchReplacedInode(t replacedTarget) {
	if d == nil || t.old.Inode == 0 || t.parentIno == 0 || t.destName == "" ||
		syntheticInode(t.old.Inode) || isDerivativePath(t.nfsPath) {
		return
	}
	w := &d.lateWriters
	w.mu.Lock()
	if w.stopping {
		w.mu.Unlock()
		return
	}
	// If neither a metadata Redis client nor a test inspector is wired (e.g.
	// plain-folder unit tests), there is no trash metadata to inspect.
	if w.inspect == nil && (d.ns == nil || d.ns.redisClient.Load() == nil) {
		w.mu.Unlock()
		return
	}
	select {
	case <-d.stop:
		w.mu.Unlock()
		return
	default:
	}
	delays := w.delays
	if delays == nil {
		delays = defaultLateWriterDelays
	}
	if len(delays) == 0 {
		w.mu.Unlock()
		return
	}
	delaysCopy := append([]time.Duration(nil), delays...)
	now := time.Now()
	item := &lateWriterItem{
		target:    t,
		nextCheck: now.Add(delaysCopy[0]),
		deadline:  now.Add(lateWriterMaxAge),
		delays:    delaysCopy,
	}
	if w.wake == nil {
		w.wake = make(chan struct{}, 1)
	}
	replacedExisting := false
	for i, existing := range w.items {
		if existing.target.old.Inode == t.old.Inode {
			w.items[i] = item
			replacedExisting = true
			break
		}
	}
	if !replacedExisting {
		if len(w.items) >= lateWriterWatchMax {
			w.items = w.items[1:]
		}
		w.items = append(w.items, item)
	}
	if !w.running {
		w.running = true
		w.wg.Add(1)
		go d.runLateWriterWatch()
	}
	select {
	case w.wake <- struct{}{}:
	default:
	}
	w.mu.Unlock()
}

func (d *Drainer) runLateWriterWatch() {
	w := &d.lateWriters
	defer w.wg.Done()
	for {
		w.mu.Lock()
		if w.stopping || (len(w.items) == 0 && w.inFlight == 0) {
			w.running = false
			w.mu.Unlock()
			return
		}
		wake := w.wake
		if len(w.items) == 0 {
			w.mu.Unlock()
			select {
			case <-d.stop:
				w.mu.Lock()
				w.running = false
				w.mu.Unlock()
				return
			case <-wake:
				continue
			}
		}
		next := w.items[0].nextCheck
		for _, it := range w.items[1:] {
			if it.nextCheck.Before(next) {
				next = it.nextCheck
			}
		}
		w.mu.Unlock()

		wait := time.Until(next)
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-d.stop:
				timer.Stop()
				w.mu.Lock()
				w.running = false
				w.mu.Unlock()
				return
			case <-wake:
				timer.Stop()
				continue
			case <-timer.C:
			}
		} else {
			select {
			case <-d.stop:
				w.mu.Lock()
				w.running = false
				w.mu.Unlock()
				return
			default:
			}
		}

		d.processDueLateWriters(false)
	}
}

// checkLateWritersNow synchronously inspects all currently watched replaced
// inodes, regardless of their timer. Used by deterministic tests.
func (d *Drainer) checkLateWritersNow() {
	d.processDueLateWriters(true)
}

func (d *Drainer) processDueLateWriters(forceAll bool) {
	w := &d.lateWriters
	w.checkMu.Lock()
	defer w.checkMu.Unlock()

	now := time.Now()
	w.mu.Lock()
	if w.stopping {
		w.mu.Unlock()
		return
	}
	var due []*lateWriterItem
	remaining := w.items[:0]
	for _, it := range w.items {
		if forceAll || !it.nextCheck.After(now) {
			due = append(due, it)
		} else {
			remaining = append(remaining, it)
		}
	}
	w.items = remaining
	if len(due) == 0 {
		w.mu.Unlock()
		return
	}
	w.inFlight += len(due)
	w.mu.Unlock()

	var requeue []*lateWriterItem
loop:
	for _, it := range due {
		select {
		case <-d.stop:
			break loop
		default:
		}
		if !d.checkOneLateWriter(it, time.Now()) {
			requeue = append(requeue, it)
		}
	}
	w.mu.Lock()
	w.inFlight -= len(due)
	if !w.stopping {
		for _, it := range requeue {
			dup := false
			for _, cur := range w.items {
				if cur.target.old.Inode == it.target.old.Inode {
					dup = true
					break
				}
			}
			if !dup && len(w.items) < lateWriterWatchMax {
				w.items = append(w.items, it)
			}
		}
		if len(w.items) > 0 && !w.running {
			if w.wake == nil {
				w.wake = make(chan struct{}, 1)
			}
			w.running = true
			w.wg.Add(1)
			go d.runLateWriterWatch()
		}
	}
	if w.wake != nil {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
	w.mu.Unlock()
}

// checkOneLateWriter inspects one watched displaced inode. It returns true when
// watching should end (rescued, no longer in trash, expired, or schedule done).
func (d *Drainer) checkOneLateWriter(it *lateWriterItem, now time.Time) bool {
	if pin.IsOffline() {
		if now.After(it.deadline) {
			return true
		}
		it.nextCheck = now.Add(lateWriterOfflineRetry)
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), lateWriterCheckTimeout)
	defer cancel()
	go func() {
		select {
		case <-d.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	st, err := d.inspectDisplacedInode(ctx, it.target.old.Inode)
	if err != nil {
		if errors.Is(err, errLateWriterNoRedis) || now.After(it.deadline) {
			return true
		}
		it.nextCheck = now.Add(lateWriterOfflineRetry)
		return false
	}
	if !st.Exists || !st.Regular || st.TrashDir == 0 {
		return true
	}
	changed := st.Size != it.target.old.Size ||
		st.MtimeNs != it.target.old.MtimeNs ||
		(it.prevCtimeNs != 0 && st.CtimeNs != it.prevCtimeNs)
	if !changed {
		it.prevCtimeNs = st.CtimeNs
		it.step++
		if it.step >= len(it.delays) {
			return true
		}
		it.nextCheck = now.Add(it.delays[it.step])
		return false
	}
	rescued, retry := d.rescueLateWriter(ctx, it.target, st)
	if rescued || !retry || now.After(it.deadline) {
		return true
	}
	it.nextCheck = now.Add(lateWriterOfflineRetry)
	return false
}

func (d *Drainer) inspectDisplacedInode(ctx context.Context, inode uint64) (metadata.InodeState, error) {
	d.lateWriters.mu.Lock()
	fn := d.lateWriters.inspect
	d.lateWriters.mu.Unlock()
	if fn != nil {
		return fn(ctx, inode)
	}
	if d.ns == nil {
		return metadata.InodeState{}, errLateWriterNoRedis
	}
	rc := d.ns.redisClient.Load()
	if rc == nil {
		return metadata.InodeState{}, errLateWriterNoRedis
	}
	return rc.InodeState(ctx, inode)
}

func (d *Drainer) callRescueTrash(trashDir, expectedIno, destParent uint64, trashName, destName string) error {
	d.lateWriters.mu.Lock()
	fn := d.lateWriters.rescue
	d.lateWriters.mu.Unlock()
	if fn != nil {
		return fn(trashDir, expectedIno, destParent, trashName, destName)
	}
	return d.ns.tellRescueTrash(trashDir, expectedIno, destParent, trashName, destName)
}

func (d *Drainer) rescueLateWriter(ctx context.Context, target replacedTarget, st metadata.InodeState) (rescued, retry bool) {
	rt := d.nsRoute()
	trashLeaf := trashEntryName(target.parentIno, target.old.Inode, target.destName)
	for n := 1; n <= besideNames; n++ {
		copied := conflictName(target.nfsPath, "teammate", n)
		if d.spool != nil {
			free, err := d.nameIsFree(rt, copied)
			if err != nil {
				return false, true
			}
			if !free {
				continue
			}
		}
		var op *namespaceOperation
		if d.ns != nil {
			op = d.ns.namespace.begin([]string{copied})
			if op == nil {
				return false, true
			}
		}
		err := d.callRescueTrash(st.TrashDir, target.old.Inode, target.parentIno, trashLeaf, path.Base(copied))
		if op != nil {
			op.finish(nil)
		}
		switch {
		case err == nil:
			d.metrics.LateWritersRescued.Add(1)
			jmlog.Warn("drain: a teammate wrote into a replaced file after upload; rescued it from trash as a conflict copy",
				"path", target.nfsPath, "conflict_copy", path.Base(copied),
				"inode", target.old.Inode, "old_size", target.old.Size, "new_size", st.Size)
			if d.spool != nil {
				d.spool.noteKeptVersion(target.nfsPath, copied, target.old.Inode)
			}
			if d.ns != nil && d.ns.store != nil {
				d.ns.dropNameCaches(copied)
				if serr := d.ns.showServersFile(d, rt, copied, d.backendPath(copied)); serr != nil {
					d.ns.showAgain(copied)
					if rc := d.ns.redisClient.Load(); rc != nil {
						rc.RereadFile(ctx, target.old.Inode, target.parentIno, copied)
					}
				}
			}
			return true, false
		case errors.Is(err, os.ErrExist):
			continue
		case errors.Is(err, os.ErrNotExist):
			return false, false
		case errors.Is(err, errControlUnsupported):
			return false, false
		case errors.Is(err, syscall.EACCES), errors.Is(err, syscall.EROFS), errors.Is(err, syscall.EINVAL), errors.Is(err, syscall.EPERM):
			jmlog.Warn("drain: could not rescue late-written file from trash",
				"path", target.nfsPath, "inode", target.old.Inode, "error", err.Error())
			return false, false
		case errors.Is(err, enginehost.ErrNoPlace):
			return false, true
		default:
			return false, true
		}
	}
	// All same-second conflict names were taken; retry on the next tick when the timestamp advances.
	return false, true
}

// tellRescueTrash sends JMRescueTrash (cmd 1113, patch 0060) to the juicefs
// process that serves writes for this Mac (FUSE mount or DirectEngine helper).
func (h *JuiceMountHandler) tellRescueTrash(trashDir, expectedIno, destParent uint64, trashName, destName string) error {
	if h == nil {
		return errControlUnsupported
	}
	if len(trashName) == 0 || len(trashName) > maxNameBytes || len(destName) == 0 || len(destName) > maxNameBytes {
		return syscall.EINVAL
	}
	bodyLen := 1 + 8 + 8 + 8 + 1 + len(trashName) + 1 + len(destName)
	msg := make([]byte, 8, 8+bodyLen)
	binary.BigEndian.PutUint32(msg[0:4], jfsMsgRescueTrash)
	binary.BigEndian.PutUint32(msg[4:8], uint32(bodyLen)) //nolint:gosec // <= 540
	msg = append(msg, rescueTrashVersion)
	msg = binary.BigEndian.AppendUint64(msg, trashDir)
	msg = binary.BigEndian.AppendUint64(msg, expectedIno)
	msg = binary.BigEndian.AppendUint64(msg, destParent)
	msg = append(msg, byte(len(trashName)))
	msg = append(msg, trashName...)
	msg = append(msg, byte(len(destName)))
	msg = append(msg, destName...)

	var ch controlChannel = engineControl{h.engine, ControlQuick}
	if h.engine == nil {
		ch = refreshJFSControl(h.fusePath)
	}
	want := func(got []byte) int {
		if len(got) >= 1 && got[0] != rescueTrashReplyMarker {
			return 1 // older juicefs without patch 0060: one errno byte
		}
		return 2
	}
	reply, err := exchangeOver(ch, msg, 2, want, retainedWriteTimeout())
	switch {
	case controlFileMissing(err), errors.Is(err, syscall.ENOSYS), errors.Is(err, errControlUnsupported), errors.Is(err, syscall.EINVAL):
		err = errControlUnsupported
	case err != nil:
		return err
	case len(reply) == 0:
		return errControlLost
	case len(reply) == 1 && (syscall.Errno(reply[0]) == syscall.EINVAL || syscall.Errno(reply[0]) == syscall.ENOTSUP):
		err = errControlUnsupported
	case len(reply) != 2 || reply[0] != rescueTrashReplyMarker:
		return errControlLost
	case syscall.Errno(reply[1]) == syscall.ENOTSUP:
		err = errControlUnsupported
	default:
		return controlErrno(reply[1])
	}
	if errors.Is(err, errControlUnsupported) && !rescueTrashMissing.Swap(true) {
		jmlog.Warn("this juicefs cannot rescue a replaced file from trash (patch 0060); a teammate writing into an open file right after replacement stays in .trash")
	}
	return err
}
