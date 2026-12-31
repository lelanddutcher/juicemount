package nfs

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

const editFor = 10 * time.Second // the longest that an edit takes

// ErrEditChanged: other programs kept changing the file, and the edit gave up.
var ErrEditChanged = errors.New("other programs keep changing the file")

// ErrEditTooLarge: the file is larger than the limit of the edit.
var ErrEditTooLarge = errors.New("larger than the largest file that is edited")

// errLookAgain: the file, or its folder, is not as the edit saw it.
var errLookAgain = errors.New("the file changed since the edit looked at it")

var errFolderMoved = fmt.Errorf("its folder is not there any more: %w", os.ErrNotExist)

// fileEdits are the edits under way.
type fileEdits struct {
	names  [64]sync.Mutex // one edit of a file ends before the next one of it looks at it
	mu     sync.Mutex
	ended  bool // the file server stops: no edit begins, and those under way end
	stopCh chan struct{}
	busy   sync.WaitGroup
}

func (e *fileEdits) of(name string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(name))
	return &e.names[h.Sum32()%uint32(len(e.names))]
}

func (e *fileEdits) begin() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ended {
		return false
	}
	e.busy.Add(1)
	return true
}

func (e *fileEdits) stopping() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ended
}

func (e *fileEdits) stopped() <-chan struct{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopCh == nil {
		e.stopCh = make(chan struct{})
		if e.ended {
			close(e.stopCh)
		}
	}
	return e.stopCh
}

// stop ends the edits. Each one stops asking again, and takes its temporary file away.
func (e *fileEdits) stop() <-chan struct{} {
	e.mu.Lock()
	e.ended = true
	if e.stopCh == nil {
		e.stopCh = make(chan struct{})
		close(e.stopCh)
	} else {
		select {
		case <-e.stopCh:
		default:
			close(e.stopCh)
		}
	}
	e.mu.Unlock()
	done := make(chan struct{})
	go func() { e.busy.Wait(); close(done) }()
	return done
}

// beforeEditRename is a test hook: the new text is on the disk and the last look at
// the file has not happened yet. afterEditLook runs between that look and the rename.
var beforeEditRename, afterEditLook = func(name, tmp string) {}, func(name string) {}

// EditFile changes a small file on the volume for JuiceMount itself. It takes the way
// of a save by any program on this Mac: a temporary file beside it, then a rename.
// So the edit starts from the newest save here, also one that is not uploaded, it
// works without a link and without a FUSE mount, and the rules for a teammate's
// version hold for it.
//
// Do not write to the FUSE path instead: that goes behind the back of this server.
// The volume then has a version that the mount does not show for some seconds, and
// a save in that time meets it as if a teammate had made it. And do not go through the
// mount: a call of this process on its own mount can hang in the kernel.
//
// names are the names that the file can have; the first one that is there counts, and
// a new file gets the first. edit gets the text (nil: no file) and gives the new one
// (nil: nothing to do). It runs again when the file changed meanwhile. A file that goes
// away meanwhile, alone or with its folder, is not made again: os.ErrNotExist.
func (h *JuiceMountHandler) EditFile(names []string, limit int64, edit func(old []byte) ([]byte, error)) error {
	return h.editFile(names, limit, nil, edit)
}

// EditAssertionFile is EditFile for POST /assertions (SAVE-77). When the resulting
// save lives in the spool and every un-uploaded edit to the sidecar since its base
// came from POST /assertions, op is recorded on the spool row so an upload conflict
// with a teammate's unseen version merges the assertion cleanly instead of creating
// a conflict copy.
func (h *JuiceMountHandler) EditAssertionFile(names []string, limit int64, op metadata.AssertionMergeOp, edit func(old []byte) ([]byte, error)) error {
	return h.editFile(names, limit, &op, edit)
}

func (h *JuiceMountHandler) editFile(names []string, limit int64, mergeOp *metadata.AssertionMergeOp, edit func(old []byte) ([]byte, error)) error {
	names = append([]string(nil), names...)
	for i, n := range names {
		names[i] = strings.TrimPrefix(path.Clean("/"+n), "/")
	}
	if !h.edits.begin() {
		return busyNamespace{msg: "nfs: server is stopping"}
	}
	defer h.edits.busy.Done()
	lock := h.edits.of(names[0])
	lock.Lock()
	defer lock.Unlock()
	if h.edits.stopping() {
		return busyNamespace{msg: "nfs: server is stopping"}
	}
	e := fileEdit{jfs: &juiceFS{handler: h}, until: time.Now().Add(editFor), limit: limit, folder: folderOf(names[0]), mergeOp: mergeOp}

	fi, err := e.stat(e.folder)
	if err != nil {
		return fmt.Errorf("its folder: %w", err)
	} else if !fi.IsDir() {
		return syscall.ENOTDIR
	}
	e.folderID = e.folderNow()
	for there, wait := false, 5*time.Millisecond; ; {
		seen, err := e.read(names)
		if err != nil {
			return err
		}
		if there && seen.old == nil {
			return fmt.Errorf("it is not there any more: %w", os.ErrNotExist)
		}
		there = seen.old != nil
		text, err := edit(seen.old)
		if err != nil || text == nil {
			return err
		}
		if err := e.replace(names, seen, text); !lookAgain(err) {
			return err
		}
		if !e.pause(&wait) {
			return ErrEditChanged
		}
	}
}

// ErrStillWritten: a program on this Mac writes the file now.
var ErrStillWritten = errors.New("the file is still being written")

// ReadFile gives read a whole file on the volume as a program on this Mac sees it, also
// when it is not uploaded yet, but not a part: ErrStillWritten. read can be called again.
func (h *JuiceMountHandler) ReadFile(name string, read func(f io.ReaderAt, size int64) error) error {
	name = strings.TrimPrefix(path.Clean("/"+name), "/")
	e := fileEdit{jfs: &juiceFS{handler: h}, until: time.Now().Add(editFor)}
	return e.again(func() error {
		fi, err := e.jfs.Stat(name)
		if err != nil {
			return err
		}
		if !fi.Mode().IsRegular() {
			return fmt.Errorf("%s is not a file", name)
		}
		if spool := h.spool.Load(); spool != nil {
			if save, ok := spool.LookupActive(name); ok && !save.IsClosed() {
				return ErrStillWritten
			}
		}
		f, err := e.jfs.OpenFile(name, os.O_RDONLY, 0)
		if err != nil {
			return err
		}
		defer f.Close()
		return read(f, fi.Size())
	})
}

type fileEdit struct {
	jfs      *juiceFS
	until    time.Time
	limit    int64
	folder   string
	folderID uint64
	mergeOp  *metadata.AssertionMergeOp
}

// folderOf is the folder of name, "" for the top of the volume. path.Dir gives "." for
// it, and a question for that name puts a file with that name in the list.
func folderOf(name string) string {
	return strings.TrimPrefix(path.Dir("/"+name), "/")
}

// folderNow is the number of the folder at its name now, 0 when the list has none.
func (e fileEdit) folderNow() uint64 {
	if row := e.jfs.handler.store.LookupByPath(e.folder); row != nil {
		return row.Inode
	}
	return 0
}

// folderMoved: the folder has another name now, or is gone. The top of the volume cannot.
func (e fileEdit) folderMoved() bool {
	return e.folderID != 0 && e.folderNow() != e.folderID
}

// comeAgain: the server lets a client ask again after err, or opens the file again itself.
func comeAgain(err error) bool {
	return errors.Is(err, syscall.EAGAIN) || errors.Is(err, errFUSETimeout) || errors.Is(err, context.DeadlineExceeded) ||
		pin.IsSpoolBusy(err) || pin.IsSpoolIncomplete(err) || pin.IsSpoolDrained(err)
}

// lookAgain: what the edit saw is not so any more, or the list of the mount learned about
// the file or its folder in the middle of a step.
func lookAgain(err error) bool {
	return errors.Is(err, errLookAgain) || errors.Is(err, metadata.ErrMirrorConflict)
}

// pause waits before another try, and reports false when there is no time for one.
func (e fileEdit) pause(wait *time.Duration) bool {
	if time.Now().Add(*wait).After(e.until) || e.jfs.handler.edits.stopping() {
		return false
	}
	time.Sleep(*wait)
	*wait = min(2**wait, 250*time.Millisecond)
	return true
}

// again repeats do while its answer is what a client gets as "come again".
func (e fileEdit) again(do func() error) error {
	for wait := 20 * time.Millisecond; ; {
		if err := do(); !comeAgain(err) || !e.pause(&wait) {
			return err
		}
	}
}

func (e fileEdit) stat(name string) (fi os.FileInfo, err error) {
	err = e.again(func() error {
		if pin.IsOffline() {
			if name == "" || name == "." || name == "/" {
				fi = e.jfs.rootFileInfo()
				return nil
			}
			clean := strings.TrimPrefix(name, "/")
			if serr := e.jfs.handler.namespace.servingError(clean); serr != nil {
				fi, err = e.jfs.beforeTheWrite(clean, serr)
				return err
			}
			if spool := e.jfs.handler.spool.Load(); spool != nil {
				if se, ok := spool.index.LookupShown(clean); ok {
					fi = e.jfs.savedInfo(clean, se)
					return nil
				}
			}
			if row := e.jfs.handler.store.LookupByPath(clean); row != nil {
				if size := e.jfs.handler.markedSize(clean, row); size > row.Size {
					clone := *row
					clone.Size = size
					clone.ResetGetAttrCache()
					fi = e.jfs.entryToFileInfo(&clone)
					return nil
				}
				fi = e.jfs.entryToFileInfo(row)
				return nil
			}
			fi, err = nil, os.ErrNotExist
			return err
		}
		fi, err = e.jfs.Stat(name)
		return err
	})
	return fi, err
}

// fileSeen is a file as an edit read it.
type fileSeen struct {
	name string
	old  []byte // nil: none of the names is there
	mode os.FileMode
	is   fileState
}

// fileState changes with each change of a file by a program here or by the feed. It
// costs no read of the file, so it can be compared while the names are owned.
type fileState struct {
	row   metadata.MirrorToken
	size  int64
	mtime time.Time
	save  int64
	wrote time.Time
}

func (h *JuiceMountHandler) fileState(name string) (s fileState, written bool) {
	if row := h.store.LookupByPath(name); row != nil {
		s.row, s.size, s.mtime = row.Version, row.Size, row.Mtime
	}
	if spool := h.spool.Load(); spool != nil {
		if save, ok := spool.LookupActive(name); ok {
			s.save, s.wrote = save.ID(), save.LastWrite()
			save.mu.RLock()
			written = save.refcount > 0
			save.mu.RUnlock()
		}
	}
	return s, written || h.hasActiveWriter(name)
}

// read reads the first of names that is there.
func (e fileEdit) read(names []string) (fileSeen, error) {
	h := e.jfs.handler
	for wait := 20 * time.Millisecond; ; {
		seen := fileSeen{name: names[0], mode: 0o644}
		for _, name := range names {
			at, ok, err := e.find(name)
			if err != nil {
				return seen, err
			}
			if ok {
				seen.name = at
				break
			}
		}
		seen.is, _ = h.fileState(seen.name)
		fi, err := e.stat(seen.name)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return seen, err
		}
		if err == nil {
			seen.old, err = e.text(seen.name, fi)
			if errors.Is(err, os.ErrNotExist) && e.pause(&wait) {
				continue // a program puts another file in its place at this moment
			} else if err != nil {
				return seen, err
			}
			seen.mode = fi.Mode().Perm()
			if row := h.store.LookupByPath(seen.name); row != nil && row.Mode.Perm() != 0 {
				seen.mode = row.Mode.Perm() // a save that waits always says 0644
			}
		}
		if now, _ := h.fileState(seen.name); now == seen.is {
			return seen, nil
		}
		if !e.pause(&wait) {
			return seen, ErrEditChanged
		}
	}
}

// find gives the name that a file has in its folder: name itself, or the same name in
// the other spelling of its letters (NFC, NFD).
func (e fileEdit) find(name string) (at string, ok bool, err error) {
	if _, err = e.stat(name); err == nil {
		return name, true, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", false, err
	}
	err = e.again(func() error {
		alias, err := e.jfs.ResolveLookupAlias(folderOf(name), path.Base(name))
		if err == nil && alias != nil {
			at, ok = path.Join(folderOf(name), alias.Name), true
		}
		return err
	})
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	return at, ok, err
}

func (e fileEdit) text(name string, fi os.FileInfo) (text []byte, err error) {
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a file", name)
	}
	if fi.Size() <= e.limit {
		err = e.again(func() error {
			f, err := e.jfs.OpenFile(name, os.O_RDONLY, 0)
			if err != nil {
				return err
			}
			defer f.Close()
			text, err = io.ReadAll(io.LimitReader(f, e.limit+1))
			return err
		})
	}
	if err == nil && (fi.Size() > e.limit || int64(len(text)) > e.limit) {
		return nil, fmt.Errorf("%s: %w (%d bytes)", name, ErrEditTooLarge, e.limit)
	}
	if text == nil {
		text = []byte{}
	}
	return text, err
}

// replace puts text in the place of the file that the edit saw. errLookAgain: it is not
// that file any more, and nothing has changed.
func (e fileEdit) replace(names []string, seen fileSeen, text []byte) error {
	h, id := e.jfs.handler, [8]byte{}
	if _, err := rand.Read(id[:]); err != nil {
		return err
	}
	name := ".jm-" + hex.EncodeToString(id[:]) + ".tmp"
	if err := h.markEdit(name); err != nil {
		return err
	}
	number := uint64(0)
	err := e.replaceBy(path.Join(e.folder, name), &number, names, seen, text)
	// Also when the create failed: it can have made the file.
	if err == nil || e.drop(path.Join(e.folder, name), name, number) {
		h.unmarkEdit(name)
	}
	return err
}

// replaceBy makes the file tmp with text and gives it the name. number is that of tmp.
func (e fileEdit) replaceBy(tmp string, number *uint64, names []string, seen fileSeen, text []byte) error {
	h := e.jfs.handler
	if err := e.again(func() error {
		f, err := e.jfs.CreateMode(tmp, nfslib.CreateHow{Mode: nfslib.CreateGuarded})
		if err != nil {
			return err
		}
		return f.Close()
	}); err != nil {
		return err
	}
	if row := h.store.LookupByPath(tmp); row != nil {
		*number = row.Inode
	}
	if err := e.again(func() error {
		f, err := e.jfs.OpenFile(tmp, os.O_RDWR, seen.mode)
		if err != nil {
			return err
		}
		_, err = f.Write(text)
		return errors.Join(err, f.Close())
	}); err != nil {
		return err
	}
	if err := e.again(func() error { return h.Change(e.jfs).Chmod(tmp, seen.mode) }); err != nil {
		return err
	}
	if err := e.again(func() error { return e.jfs.CommitFile(tmp) }); err != nil {
		return err
	}

	for wait := 20 * time.Millisecond; ; {
		beforeEditRename(seen.name, tmp)
		now, err := e.read(names)
		if err != nil {
			return err
		}
		same := now.name == seen.name && (now.old == nil) == (seen.old == nil) && bytes.Equal(now.old, seen.old)
		err = errLookAgain
		if same {
			afterEditLook(seen.name)
			// The rename owns the names. No program can change the file any more, so
			// what is compared there holds until the end.
			err = e.jfs.namespaceMutation([]string{tmp, seen.name}, func(op *namespaceOperation) error {
				if e.folderMoved() {
					return errFolderMoved
				}
				if is, written := h.fileState(seen.name); is != now.is || written {
					return errLookAgain
				}
				var spool *SpoolStore
				var eligible bool
				var prevOps []metadata.AssertionMergeOp
				if e.mergeOp != nil {
					if spool = h.spool.Load(); spool != nil && spool.Meta() != nil {
						prevRow, perr := spool.Meta().LookupByPath(seen.name)
						switch {
						case perr != nil && !errors.Is(perr, sql.ErrNoRows):
							eligible = false
						case prevRow != nil:
							oldSum := sha256.Sum256(seen.old)
							if prevMerge, merr := spool.Meta().AssertionMerge(prevRow.ID); merr == nil && prevMerge != nil && len(prevMerge.Ops) > 0 &&
								(len(prevMerge.ExpectedSHA256) == 0 || bytes.Equal(oldSum[:], prevMerge.ExpectedSHA256)) {
								eligible, prevOps = true, prevMerge.Ops
							}
						default:
							u, uerr := spool.Meta().LookupUndrainedByPath(seen.name)
							if errors.Is(uerr, sql.ErrNoRows) || (uerr == nil && (u == nil || u.RetiredBy != 0)) {
								eligible = true
							}
						}
					}
				}
				if rerr := e.jfs.renameOnce(tmp, seen.name, op); rerr != nil {
					return rerr
				}
				if eligible && spool != nil {
					if curRow, cerr := spool.Meta().LookupByPath(seen.name); cerr == nil && curRow != nil {
						ops := append(slices.Clone(prevOps), *e.mergeOp)
						sum := sha256.Sum256(text)
						if merr := spool.Meta().PutAssertionMerge(curRow.ID, ops, 0, sum[:]); merr != nil {
							jmlog.Warn("assertion merge metadata was not recorded; conflict will fall back to copy",
								"path", seen.name, "error", merr.Error())
						}
					}
				}
				return nil
			})
		}
		gone := errors.Is(err, os.ErrNotExist) && !errors.Is(err, errFolderMoved)
		if !comeAgain(err) && !lookAgain(err) && !gone {
			return err
		}
		// After "come again" the rename can go on without us. When the temporary file is
		// gone, the file says if the edit is made: a program can have removed the other one,
		// also in the moment before the rename.
		if _, err := e.stat(tmp); errors.Is(err, os.ErrNotExist) {
			if e.folderMoved() {
				return errFolderMoved
			}
			if now, err = e.read(names); err == nil && (now.name != seen.name || !bytes.Equal(now.old, text)) {
				err = errLookAgain
			}
			return err
		} else if err != nil {
			return err
		}
		if !same && !bytes.Equal(now.old, text) || !e.pause(&wait) {
			return errLookAgain
		}
	}
}

// Bounds for temporary-file cleanup after an abandoned edit. Vars so tests can
// tighten them when exercising background retries.
var (
	editDropSyncLimit   = time.Second
	editDropRetryMin    = 50 * time.Millisecond
	editDropRetryMax    = 5 * time.Second
	editDropRetryBudget = 5 * time.Minute
)

func editDropRetryable(err error) bool {
	return comeAgain(err) || errors.Is(err, nfslib.ErrNameBusy)
}

func (h *JuiceMountHandler) resolveEditTemp(tmp string, number *uint64) string {
	if *number == 0 {
		if row := h.store.LookupByPath(tmp); row != nil {
			*number = row.Inode
		}
	}
	if *number != 0 {
		if row := h.store.LookupByInode(*number); row != nil && path.Base(row.Path) == path.Base(tmp) {
			return row.Path
		}
	}
	return tmp
}

// drop removes the temporary file, also when its folder has another name now.
// If the name stays busy past editDropSyncLimit while the server is running,
// drop hands removal to a background retry so the file and its edit mark are
// cleaned up as soon as the name frees. Permanent errors give up without
// spawning a retry goroutine. false: the edit mark stays until background
// retry or next start removes the file.
func (e fileEdit) drop(tmp, name string, number uint64) bool {
	h := e.jfs.handler
	deadline := time.Now().Add(editDropSyncLimit)
	// Any error can end by itself: a name is held for a moment after a change that failed.
	// About a second in all, also while the server stops.
	for wait := 20 * time.Millisecond; ; wait *= 2 {
		cur := h.resolveEditTemp(tmp, &number)
		err := e.jfs.Remove(cur)
		if err == nil || errors.Is(err, os.ErrNotExist) {
			return true
		}
		if !editDropRetryable(err) {
			jmlog.Warn("the temporary file of an edit stays until the next start", "path", cur, "error", err.Error())
			return false
		}
		if time.Now().After(deadline) {
			if h.startDropRetry(cur, name, number, err) {
				return false
			}
			jmlog.Warn("the temporary file of an edit stays until the next start", "path", cur, "error", err.Error())
			return false
		}
		sleep := wait
		if rem := time.Until(deadline); rem > 0 && sleep > rem {
			sleep = rem
		}
		time.Sleep(sleep)
	}
}

func (h *JuiceMountHandler) startDropRetry(tmp, name string, number uint64, lastErr error) bool {
	if !editDropRetryable(lastErr) || !h.edits.begin() {
		return false
	}
	jmlog.Info("temporary file of an edit is busy; retrying removal when free", "path", tmp, "error", lastErr.Error())
	go func() {
		defer h.edits.busy.Done()
		h.retryDropEdit(tmp, name, number)
	}()
	return true
}

func (h *JuiceMountHandler) retryDropEdit(tmp, name string, number uint64) {
	jfs := &juiceFS{handler: h}
	stopCh := h.edits.stopped()
	pause := editDropRetryMin
	retryDeadline := time.Now().Add(editDropRetryBudget)
	for {
		// Subscribe before Remove so a concurrent release cannot miss a wakeup.
		changed, quit := h.namespace.changes()
		cur := h.resolveEditTemp(tmp, &number)
		err := jfs.Remove(cur)
		if err == nil || errors.Is(err, os.ErrNotExist) {
			h.unmarkEdit(name)
			jmlog.Info("removed temporary file of an edit after retry", "path", cur)
			return
		}
		if !editDropRetryable(err) || h.edits.stopping() || time.Now().After(retryDeadline) || !h.waitEditDropRetry(cur, err, changed, quit, stopCh, &pause) {
			jmlog.Warn("the temporary file of an edit stays until the next start", "path", cur, "error", err.Error())
			return
		}
	}
}

func (h *JuiceMountHandler) waitEditDropRetry(cur string, err error, changed, quit, stopCh <-chan struct{}, pause *time.Duration) bool {
	timer := time.NewTimer(*pause)
	defer timer.Stop()
	// Only fast-wake on global namespace.changes() when cur itself is held;
	// otherwise (active cap, movesFirst, heldUploads, awaitShown, timeout) use
	// exponential timer backoff so unrelated volume traffic cannot busy-spin.
	curHeld := false
	if errors.Is(err, nfslib.ErrNameBusy) {
		curHeld, _ = h.namespace.held(cleanNamespaceName(cur), false)
	}
	if !curHeld {
		select {
		case <-stopCh:
			return false
		case <-quit:
			return false
		case <-timer.C:
			*pause = min(2**pause, editDropRetryMax)
			return true
		}
	}
	for {
		select {
		case <-stopCh:
			return false
		case <-quit:
			return false
		case <-timer.C:
			*pause = min(2**pause, editDropRetryMax)
			return true
		case <-changed:
			// Subscribe before checking held so a release right after held() cannot be missed.
			nextChanged, nextQuit := h.namespace.changes()
			if held, _ := h.namespace.held(cleanNamespaceName(cur), false); !held {
				*pause = editDropRetryMin
				return true
			}
			changed, quit = nextChanged, nextQuit
			pace := time.NewTimer(min(*pause, 100*time.Millisecond))
			select {
			case <-stopCh:
				pace.Stop()
				return false
			case <-quit:
				pace.Stop()
				return false
			case <-timer.C:
				pace.Stop()
				*pause = min(2**pause, editDropRetryMax)
				return true
			case <-pace.C:
			}
		}
	}
}

// ---- after a crash ---------------------------------------------------------

// The temporary file of an edit is no save of a program, and is not uploaded. A mark in
// the database says that it is one: a program can have a file with such a name too. The
// mark is on the disk before the file: else a power cut can leave the file alone, and the
// next start takes it for a save.
const editMark = "edit:"

func (h *JuiceMountHandler) markEdit(tmpName string) error {
	spool := h.spool.Load()
	if spool == nil {
		return nil // the file is made on the volume itself
	}
	spool.editTemps.Store(tmpName, true)
	if err := h.store.SetMeta(editMark+tmpName, "1"); err != nil {
		return err
	}
	if err := testFlushLog(h.store); err != nil {
		h.unmarkEdit(tmpName)
		return err
	}
	return nil
}

func (h *JuiceMountHandler) unmarkEdit(tmpName string) {
	spool := h.spool.Load()
	if spool == nil {
		return
	}
	if err := h.store.DeleteMeta(editMark + tmpName); err != nil {
		jmlog.Warn("the mark of an edit stays until the next start", "file", tmpName, "error", err.Error())
	}
	spool.editTemps.Delete(tmpName)
}

// endCutEdits ends the edits that a crash cut off, before anything is uploaded: their
// temporary files go away. The rename is one step in the database (renameOver), so the
// file has its text from before the edit, or the new one and no temporary file.
func (s *SpoolStore) endCutEdits() {
	store := s.meta.Owner()
	if store == nil {
		return
	}
	marks, err := store.MetaUnder(editMark)
	if err != nil || len(marks) == 0 {
		if err != nil {
			jmlog.Warn("the marks of edits cannot be read", "error", err.Error())
		}
		return
	}
	rows, err := s.meta.ListAll()
	for _, r := range rows {
		key := editMark + path.Base(r.NFSPath)
		if _, ok := marks[key]; !ok || r.DrainState == metadata.DrainDone {
			continue
		}
		if _, err := s.cancelForDelete(r.NFSPath); err != nil {
			jmlog.Warn("the temporary file of an edit that a crash cut off stays; the next start tries again", "path", r.NFSPath, "error", err.Error())
			s.editTemps.Store(path.Base(r.NFSPath), true) // no upload meanwhile
			delete(marks, key)
			continue
		}
		s.editLeft = append(s.editLeft, r.NFSPath)
	}
	if err != nil {
		jmlog.Warn("the edits that the crash cut off are not ended", "error", err.Error())
		return
	}
	for key := range marks {
		if err := store.DeleteMeta(key); err != nil {
			jmlog.Warn("the mark of an edit stays until the next start", "mark", key, "error", err.Error())
		}
	}
}
