package nfs

import (
	"container/list"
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

	"golang.org/x/sys/unix"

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
	rescueTrashVersion      = 1
	rescueTrashReplyMarker  = 0xA7
	lateWriterWatchMax      = 4096
	lateWriterMaxAge        = 5 * time.Minute
	lateWriterOfflineRetry  = 5 * time.Second
	lateWriterCheckTimeout  = 10 * time.Second
	lateWriterRescueTimeout = 15 * time.Second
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
	order    list.List                // FIFO insertion order of *lateWriterItem
	elems    map[uint64]*list.Element // inode -> element in order (O(1) dedup/evict)
	inFlight int
	wake     chan struct{}
	running  bool
	stopping bool
	wg       sync.WaitGroup

	// Per-drainer test hooks (nil in production). Guarded by mu.
	delays  []time.Duration
	inspect func(ctx context.Context, inode uint64) (metadata.InodeState, error)
	rescue  func(ctx context.Context, trashDir, expectedIno, destParent uint64, trashName, destName string) error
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
	return len(w.elems)
}

// upsertLocked inserts or replaces item in O(1), evicting the oldest element
// when at capacity. Caller holds w.mu.
func (w *lateWriterWatch) upsertLocked(item *lateWriterItem, replaceExisting bool) {
	if w.elems == nil {
		w.elems = make(map[uint64]*list.Element)
	}
	ino := item.target.old.Inode
	if existing, ok := w.elems[ino]; ok {
		if !replaceExisting {
			return
		}
		existing.Value = item
		w.order.MoveToBack(existing)
		return
	}
	if len(w.elems) >= lateWriterWatchMax {
		if front := w.order.Front(); front != nil {
			old := front.Value.(*lateWriterItem)
			delete(w.elems, old.target.old.Inode)
			w.order.Remove(front)
		}
	}
	w.elems[ino] = w.order.PushBack(item)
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
	w.upsertLocked(item, true)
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
		if w.stopping || (len(w.elems) == 0 && w.inFlight == 0) {
			w.running = false
			w.mu.Unlock()
			return
		}
		wake := w.wake
		if len(w.elems) == 0 {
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
		first := w.order.Front()
		next := first.Value.(*lateWriterItem).nextCheck
		for el := first.Next(); el != nil; el = el.Next() {
			if it := el.Value.(*lateWriterItem); it.nextCheck.Before(next) {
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
	for el := w.order.Front(); el != nil; {
		next := el.Next()
		it := el.Value.(*lateWriterItem)
		if forceAll || !it.nextCheck.After(now) {
			due = append(due, it)
			delete(w.elems, it.target.old.Inode)
			w.order.Remove(el)
		}
		el = next
	}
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
			if len(w.elems) >= lateWriterWatchMax {
				break
			}
			w.upsertLocked(it, false)
		}
		if len(w.elems) > 0 && !w.running {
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

// stopBoundContext returns a context bounded by timeout that is canceled
// immediately if d.stop closes.
func (d *Drainer) stopBoundContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	stopDone := make(chan struct{})
	go func() {
		select {
		case <-d.stop:
			cancel()
		case <-stopDone:
		}
	}()
	return ctx, func() {
		close(stopDone)
		cancel()
	}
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
	ctx, cancel := d.stopBoundContext(lateWriterCheckTimeout)
	defer cancel()
	st, err := d.inspectDisplacedInode(ctx, it.target.old.Inode)
	if err != nil {
		if errors.Is(err, errLateWriterNoRedis) || errors.Is(err, context.Canceled) || now.After(it.deadline) {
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
	rctx, rcancel := d.stopBoundContext(lateWriterRescueTimeout)
	defer rcancel()
	rescued, retry := d.rescueLateWriter(rctx, it.target, st)
	if rescued || !retry || rctx.Err() != nil || now.After(it.deadline) {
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

func (d *Drainer) callRescueTrash(ctx context.Context, trashDir, expectedIno, destParent uint64, trashName, destName string) error {
	d.lateWriters.mu.Lock()
	fn := d.lateWriters.rescue
	d.lateWriters.mu.Unlock()
	if fn != nil {
		return fn(ctx, trashDir, expectedIno, destParent, trashName, destName)
	}
	return d.ns.tellRescueTrash(ctx, trashDir, expectedIno, destParent, trashName, destName)
}

// currentParentPath resolves the live path of target.parentIno so a folder
// renamed or replaced by a teammate after replacement never blocks rescue or
// misdirects conflict-copy naming and mirror refresh. verified is true only
// when dirPath is confirmed to currently point at target.parentIno.
func (d *Drainer) currentParentPath(ctx context.Context, rt drainRoute, target replacedTarget) (dirPath string, verified bool) {
	if target.parentIno == directRootInode {
		return "", true
	}
	checkDir := func(p string) bool {
		if p == "" || p == "." {
			return false
		}
		st, err := d.nsLstatUnix(rt, p)
		return err == nil && st.Mode&unix.S_IFMT == unix.S_IFDIR && uint64(st.Ino) == target.parentIno //nolint:unconvert // int types differ on Darwin
	}
	// Try mirror's current path for parentIno first.
	var candidate string
	if d.ns != nil && d.ns.store != nil {
		if e := d.ns.store.LookupByInode(target.parentIno); e != nil && e.IsDir && !syntheticInode(e.Inode) {
			candidate = e.Path
		}
	}
	if candidate == "" {
		dir := path.Dir(target.nfsPath)
		if dir != "." && dir != "" && dir != "/" {
			candidate = dir
		}
	}
	if candidate != "" && checkDir(candidate) {
		return candidate, true
	}
	// The folder may have been renamed or replaced by a file/new dir on the
	// server; ask Redis where target.parentIno lives now.
	if d.ns != nil {
		if rc := d.ns.redisClient.Load(); rc != nil {
			if place, err := rc.WhereIsFolder(ctx, target.parentIno); err == nil && place.Path != "" {
				return place.Path, true
			}
		}
	}
	return candidate, false
}

func joinInFolder(dirPath, leaf string) string {
	if dirPath == "" || dirPath == "." || dirPath == "/" {
		return leaf
	}
	return path.Join(dirPath, leaf)
}

func (d *Drainer) rescueLateWriter(ctx context.Context, target replacedTarget, st metadata.InodeState) (rescued, retry bool) {
	rt := d.nsRoute()
	trashLeaf := trashEntryName(target.parentIno, target.old.Inode, target.destName)
	dirPath, verified := d.currentParentPath(ctx, rt, target)
	origPath := joinInFolder(dirPath, target.destName)
	if !verified && target.nfsPath != "" {
		origPath = target.nfsPath
	}

	trashDirs := st.TrashDirs
	if len(trashDirs) == 0 {
		trashDirs = []uint64{st.TrashDir}
	}

	for n := 1; n <= besideNames; n++ {
		if ctx.Err() != nil {
			return false, false
		}
		copied := conflictName(origPath, "teammate", n)
		if verified && d.spool != nil {
			free, err := d.nameIsFree(rt, copied)
			switch {
			case err == nil && !free:
				continue
			case err == nil:
			case errors.Is(err, syscall.ENOTDIR), errors.Is(err, os.ErrNotExist):
				// Parent moved or was replaced between currentParentPath and
				// nameIsFree: do not block inode-addressed JMRescueTrash, which
				// enforces RenameNoReplace atomically on target.parentIno.
				verified = false
			default:
				return false, true
			}
		}
		var op *namespaceOperation
		if verified && d.ns != nil {
			op = d.ns.namespace.begin([]string{copied})
			if op == nil {
				return false, true
			}
		}
		var err error
		for _, tdir := range trashDirs {
			err = d.callRescueTrash(ctx, tdir, target.old.Inode, target.parentIno, trashLeaf, path.Base(copied))
			if !errors.Is(err, os.ErrNotExist) {
				break
			}
		}
		if op != nil {
			op.finish(nil)
		}
		switch {
		case err == nil:
			if !verified {
				if p, ok := d.currentParentPath(ctx, rt, target); ok {
					dirPath, verified = p, true
					origPath = joinInFolder(dirPath, target.destName)
					copied = joinInFolder(dirPath, path.Base(copied))
				}
			}
			d.metrics.LateWritersRescued.Add(1)
			jmlog.Warn("drain: a teammate wrote into a replaced file after upload; rescued it from trash as a conflict copy",
				"path", origPath, "conflict_copy", path.Base(copied),
				"inode", target.old.Inode, "old_size", target.old.Size, "new_size", st.Size)
			if d.spool != nil {
				d.spool.noteKeptVersion(origPath, copied, target.old.Inode)
			}
			if d.ns != nil && d.ns.store != nil {
				shown := false
				if verified {
					d.ns.dropNameCaches(copied)
					if serr := d.ns.showServersFile(d, rt, copied, d.backendPath(copied)); serr == nil {
						if row := d.ns.store.LookupByPath(copied); row != nil && row.Inode == target.old.Inode {
							shown = true
						}
					}
				}
				if !shown {
					d.ns.showAgain(copied)
					if rc := d.ns.redisClient.Load(); rc != nil {
						rc.RereadFile(ctx, target.old.Inode, target.parentIno, copied)
					}
				}
			}
			return true, false
		case errors.Is(err, os.ErrExist):
			continue
		case errors.Is(err, context.Canceled):
			return false, false
		case errors.Is(err, os.ErrNotExist):
			return false, false
		case errors.Is(err, errControlUnsupported):
			return false, false
		case errors.Is(err, syscall.EACCES), errors.Is(err, syscall.EROFS), errors.Is(err, syscall.EINVAL), errors.Is(err, syscall.EPERM), errors.Is(err, syscall.ENAMETOOLONG):
			jmlog.Warn("drain: could not rescue late-written file from trash",
				"path", origPath, "inode", target.old.Inode, "error", err.Error())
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
// It honors ctx cancellation immediately so Drainer.Stop never blocks behind a
// slow or wedged control channel.
func (h *JuiceMountHandler) tellRescueTrash(ctx context.Context, trashDir, expectedIno, destParent uint64, trashName, destName string) error {
	if h == nil {
		return errControlUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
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

	want := func(got []byte) int {
		if len(got) >= 1 && got[0] != rescueTrashReplyMarker {
			return 1 // older juicefs without patch 0060: one errno byte
		}
		return 2
	}

	rctx, cancel := context.WithTimeout(ctx, lateWriterRescueTimeout)
	defer cancel()

	type exchangeResult struct {
		reply []byte
		err   error
	}
	done := make(chan exchangeResult, 1)
	go func() {
		var rep []byte
		var err error
		if h.engine != nil {
			rep, err = h.engine.Control(rctx, ControlQuick, msg, 2, want)
		} else {
			to := lateWriterRescueTimeout
			if dl, ok := rctx.Deadline(); ok {
				if rem := time.Until(dl); rem < to {
					to = rem
				}
			}
			if to <= 0 {
				err = context.DeadlineExceeded
			} else {
				rep, err = exchangeOver(refreshJFSControl(h.fusePath), msg, 2, want, to)
			}
		}
		done <- exchangeResult{rep, err}
	}()

	var reply []byte
	var err error
	select {
	case res := <-done:
		reply, err = res.reply, res.err
	case <-rctx.Done():
		return rctx.Err()
	}

	switch {
	case controlFileMissing(err), errors.Is(err, syscall.ENOSYS), errors.Is(err, errControlUnsupported):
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
