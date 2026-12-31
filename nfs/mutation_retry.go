package nfs

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A namespace mutation that outlives the RPC mutation bound is answered
// NFS3ERR_JUKEBOX while its worker keeps the names and finishes the change
// (namespace_operations.go). The client then resends the same request, and by
// then the change it asked for has already happened. Running it a second time
// acts on whatever the names hold now:
//
//   - RENAME: with the source gone, the ordinary path cancelled the
//     destination's spool entry before discovering that, discarding the bytes
//     of the file just renamed there. With the source recreated by someone
//     else, it replaced the file the first attempt moved.
//
//   - REMOVE/RMDIR: a file or folder recreated at the name is deleted.
//
//   - CREATE: unchecked truncates a file someone has already written to;
//     GUARDED fails NFS3ERR_EXIST on the file it created. (EXCLUSIVE is also
//     recognised by its stored verifier, which outlives a restart; see
//     exclusiveResend.)
//
//   - MKDIR: the folder of the first request is there, and the second one failed
//     NFS3ERR_EXIST (2 of 1,742 calls in a copy on a slow disk).
//
// completedMutations remembers each such late success briefly, so the resend
// of exactly that request is answered success without running it again. There
// is no XID duplicate-request cache to lean on: the macOS client gives a
// JUKEBOX retry a new XID (NFS kext nfs_request_finish: "req->r_xid = 0; //
// get a new XID"). The key is therefore the request itself: the procedure
// (REMOVE and RMDIR apart), the names and, for CREATE, the mode and verifier.
// An entry is replayed at most once.
//
// A replay does not depend on what the names hold now. The request is known
// to have completed after the client last saw these names, so anything there
// now was put there by someone else afterwards, and running the request again
// could only act on that. The price is ambiguity the server cannot resolve: a
// genuinely new, identical request inside the TTL, before any resend consumed
// the entry, is answered without running. The client cannot tell the two
// apart either. Masking it costs "it did not happen, try again"; running a
// resend costs silent loss of someone's unuploaded data. One-shot consumption
// keeps the window to a request the client sent instead of its own resend,
// which needs the first request to have been abandoned (an interrupted call
// on an intr mount) and the same request repeated within the TTL. An
// EXCLUSIVE CREATE has no such window: every new one carries a new verifier.
//
// The key also carries the RPC credential. Safety does not depend on it: a
// mount that was made while the export offered AUTH_NULL alone sends AUTH_NONE,
// and every request of it shares one principal. Under AUTH_SYS (export_auth.go)
// macOS sends an empty hostname, so the credential names a uid and its groups,
// not a client: two programs of one user still share a principal, and a call of
// root (Finder's helper) and one of the person no longer do. A call that is
// sent again carries the credential of the first, so it finds its record.
//
// The TTL follows the same client code. It waits NFS_TRYLATERDEL (4 s) before
// the first resend and doubles the wait up to a 30 s cap. A resend that lands
// while the worker still owns the names is answered JUKEBOX again, so the
// resend that finds the finished state arrives within one cap interval of the
// worker finishing (the entry is recorded at that moment). 40 s is that cap
// plus margin for queueing and the client's one-second sleep granularity.
// It is kept short on purpose: on an intr mount a resend can be abandoned,
// leaving the entry live, and an app that saves atomically under a fixed
// temporary name and is killed mid-save could otherwise have its next save's
// identical rename answered without running.
const (
	completedMutationTTL = 40 * time.Second
	completedMutationCap = 256
)

type completedMutationKey struct {
	op        string // the procedure
	principal string
	from, to  string // RENAME's names; REMOVE, RMDIR and CREATE use from
	how       string // CREATE's mode and verifier
}

type completedMutations struct {
	mu      sync.Mutex
	entries map[completedMutationKey]time.Time // completion time
	making  map[completedMutationKey]int       // folders and links that are made now
	now     func() time.Time                   // tests only
}

func (c *completedMutations) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *completedMutations) record(key completedMutationKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.recordLocked(key)
}

func (c *completedMutations) recordLocked(key completedMutationKey) {
	now := c.clock()
	if c.entries == nil {
		c.entries = make(map[completedMutationKey]time.Time)
	}
	if _, ok := c.entries[key]; !ok && len(c.entries) >= completedMutationCap {
		var oldest completedMutationKey
		var oldestAt time.Time
		for k, at := range c.entries {
			if now.Sub(at) >= completedMutationTTL {
				delete(c.entries, k)
				continue
			}
			if oldestAt.IsZero() || at.Before(oldestAt) {
				oldest, oldestAt = k, at
			}
		}
		if len(c.entries) >= completedMutationCap {
			delete(c.entries, oldest)
		}
	}
	c.entries[key] = now
}

// take removes the entry for key and reports whether it was live.
func (c *completedMutations) take(key completedMutationKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	at, ok := c.entries[key]
	if !ok {
		return false
	}
	delete(c.entries, key)
	return c.clock().Sub(at) < completedMutationTTL
}

// SetMutationPrincipal scopes remembered late mutations to the RPC
// credential that sent them (see completedMutations; every request of a mount
// with AUTH_NONE has the same one). It writes the receiver, so
// it relies on FromHandle returning a fresh filesystem value for every RPC. A
// wrapper or cache that shared one value across requests would let concurrent
// RPCs overwrite each other's principal.
func (jfs *juiceFS) SetMutationPrincipal(principal string) {
	jfs.retryPrincipal = principal
}

func (jfs *juiceFS) mutationKey(op, from, to string) completedMutationKey {
	return completedMutationKey{op: op, principal: jfs.retryPrincipal, from: from, to: to}
}

// createKey also carries the mode and verifier: a resend repeats both, and a
// different mode or a new EXCLUSIVE verifier is a different request.
func (jfs *juiceFS) createKey(filename string, how nfslib.CreateHow) completedMutationKey {
	key := jfs.mutationKey("create", filename, "")
	key.how = fmt.Sprintf("%d:%x", how.Mode, how.Verifier)
	return key
}

// replayOrRun runs inside the namespace worker, owning the request's names.
// A remembered late success of the same request is answered without running
// it; otherwise run executes it. Either success is remembered if this reply,
// too, is lost to the bound (op.completed runs only then). replay may decline
// (return false) when there is nothing a second run could damage.
func (jfs *juiceFS) replayOrRun(op *namespaceOperation, key completedMutationKey, replay func() bool, run func() error) error {
	remember := func() { jfs.handler.completedMutations.record(key) }
	if jfs.handler.completedMutations.take(key) && (replay == nil || replay()) {
		op.completed = remember
		op.checkpoint("replay", key.from)
		return nil
	}
	if err := run(); err != nil {
		return err
	}
	op.completed = remember
	return nil
}

// makes runs work, which makes a folder, or a link to target. A client that was told to
// try later finds it at its next try, and must not hear "file exists" about its own folder
// (MadeBefore). A try that ended without an answer can have made it too.
func (jfs *juiceFS) makes(name, target string, work func(*namespaceOperation) error) error {
	c, key := &jfs.handler.completedMutations, jfs.mutationKey("make", name, target)
	err := jfs.namespaceMutation([]string{name}, func(op *namespaceOperation) error {
		c.mu.Lock()
		if c.making == nil {
			c.making = make(map[completedMutationKey]int)
		}
		c.making[key]++
		c.mu.Unlock()
		err := work(op)
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.making[key]--; c.making[key] == 0 {
			delete(c.making, key)
		}
		if err == nil || noAnswer(err) || errors.Is(err, errFUSETimeout) {
			c.recordLocked(key)
		}
		return err
	})
	if err == nil {
		c.take(key) // the client hears of it now
	}
	return err
}

// MadeBefore implements internal/nfs.EarlierTry: what is at name was made by an earlier
// try of this request. An error: that try is not over, or the server does not answer.
func (jfs *juiceFS) MadeBefore(name, target string) (bool, error) {
	name = strings.TrimPrefix(name, "/")
	c, key := &jfs.handler.completedMutations, jfs.mutationKey("make", name, target)
	c.mu.Lock()
	running := c.making[key] > 0
	c.mu.Unlock()
	if running {
		return false, errFUSETimeout
	}
	return jfs.madeByATry(name, target)
}

// madeByATry is MadeBefore when no try runs, or for the try that runs. A folder that a
// teammate made meanwhile counts as well, and so does a link to target.
func (jfs *juiceFS) madeByATry(name, target string) (bool, error) {
	c, key := &jfs.handler.completedMutations, jfs.mutationKey("make", name, target)
	c.mu.Lock()
	at, tried := c.entries[key]
	c.mu.Unlock()
	if !tried || c.clock().Sub(at) >= completedMutationTTL {
		return false, nil
	}
	if target != "" {
		there, err := jfs.Readlink(name)
		switch {
		case err == nil && there == target:
		case err == nil, os.IsNotExist(err), errors.Is(err, syscall.EINVAL): // no link
			c.take(key)
			return false, nil
		default:
			return false, errFUSETimeout // no answer; the memory of that try ends this
		}
	}
	return c.take(key), nil
}

// renameOnce is rename with replay of a late success.
func (jfs *juiceFS) renameOnce(oldpath, newpath string, op *namespaceOperation) error {
	if oldpath == newpath { // nothing changes; a rename would delete a save that waits
		_, err := jfs.Lstat(oldpath)
		return err
	}
	key := jfs.mutationKey("rename", oldpath, newpath)
	var armed sidecarReplayProtect
	err := jfs.replayOrRun(op, key, func() bool {
		armed = jfs.handler.rearmSidecarGuardOnReplay(key, oldpath, newpath, jfs.retryPrincipal)
		return true
	}, func() error {
		source := jfs.handler.store.LookupByPath(strings.TrimPrefix(oldpath, "/"))
		waits := source != nil && source.IsDir && jfs.waitsHere(oldpath) // rename flushes for a single save
		if err := jfs.rename(oldpath, newpath, op); err != nil {
			return err
		}
		armed = jfs.handler.noteRenameForSidecarGuard(oldpath, newpath, jfs.retryPrincipal)
		jfs.flushNames(waits || jfs.handler.spool.Load().waitsForServer(cleanNamespaceName(newpath)), newpath)
		jfs.handler.clearExclusiveCreate(oldpath)
		jfs.handler.clearExclusiveCreate(newpath)
		now := jfs.handler.shownRow(newpath)
		if now != nil && (source == nil || !jfs.handler.store.SameFile(source.Inode, now.Inode)) {
			now = nil // a teammate's: the file went beside it
		}
		jfs.handler.movedHere(oldpath, newpath, now)
		return nil
	})
	if err != nil {
		return err
	}
	if armed.active() && op.completed != nil {
		prev := op.completed
		saved := armed
		op.completed = func() {
			prev()
			jfs.handler.rememberSidecarGuardForReplay(key, saved)
		}
	}
	return nil
}

// removeOnce is remove with replay of a late success. proc is "remove" or
// "rmdir": the two share remove, but a resend repeats its own procedure, so
// a late REMOVE must not answer an RMDIR of the same name (or the reverse).
func (jfs *juiceFS) removeOnce(proc, filename string, op *namespaceOperation) error {
	return jfs.replayOrRun(op, jfs.mutationKey(proc, filename, ""), nil, func() error {
		name, spool := cleanNamespaceName(filename), jfs.handler.spool.Load()
		waits := jfs.waitsHere(filename) || spool.waitsForServer(name)
		if err := jfs.remove(filename, proc == "rmdir", op); err != nil {
			return err
		}
		jfs.flushNames(waits || spool.waitsForServer(name), filename)
		jfs.handler.clearExclusiveCreate(filename)
		return nil
	})
}

// mkdirOnce is mkdirAll with replay of a late success.
func (jfs *juiceFS) mkdirOnce(dirname string, perm os.FileMode, op *namespaceOperation) error {
	there := func() bool {
		e := jfs.handler.store.LookupByPath(dirname)
		return e != nil && e.IsDir
	}
	return jfs.replayOrRun(op, jfs.mutationKey("mkdir", dirname, ""), there, func() error {
		err := jfs.mkdirAll(dirname, perm, op)
		if err == nil {
			jfs.flushNames(jfs.waitsHere(dirname), dirname)
		}
		return err
	})
}

// waitsHere reports that what has this name is only on this Mac yet: a save, or
// a folder that is new or holds one.
func (jfs *juiceFS) waitsHere(name string) bool {
	name = strings.TrimPrefix(name, "/")
	spool := jfs.handler.spool.Load()
	if spool == nil {
		return false
	}
	if _, folder := spool.pendingDir(name); folder || spool.HasPending(name) {
		return true
	}
	if row := jfs.handler.store.LookupByPath(name); row == nil || !row.IsDir {
		return false
	}
	for _, e := range spool.index.Snapshot() {
		if strings.HasPrefix(e.NFSPath(), name+"/") {
			return true
		}
	}
	return false
}

// testFlushLog is the flush of flushNames (tests count it).
var testFlushLog = (*metadata.Store).FlushLog

// flushNames: a change of a name that only this Mac has is answered when it is on
// disk, and so is one that the server still has to make (waiting_moves.go). The change is made, so an error of the flush is no error of the request.
// Returns true if no flush was needed or the flush succeeded.
func (jfs *juiceFS) flushNames(waits bool, name string) bool {
	if !waits {
		return true
	}
	if err := testFlushLog(jfs.handler.store); err != nil {
		jmlog.Warn("the database's log could not be flushed; a power cut now can undo the last change of a name", "path", name, "error", err.Error())
		return false
	}
	return true
}

// FolderMadeLate reports, once, that a MKDIR of name finished after its answer
// was JUKEBOX. It waits for a request that still holds the name.
func (jfs *juiceFS) FolderMadeLate(name string) (bool, error) {
	name = strings.TrimPrefix(name, "/")
	return runNamespaceOperation(jfs.handler, []string{name}, func(op *namespaceOperation) (bool, error) {
		op.what = "look for a folder that was made late"
		key := jfs.mutationKey("mkdir", name, "")
		if !jfs.handler.completedMutations.take(key) {
			return false, nil
		}
		op.completed = func() { jfs.handler.completedMutations.record(key) }
		return true, nil
	}, nil)
}

// FileNumber, IsFile and IsEmptyNewSave are the proofs for a request that comes
// again after a crash (internal/nfs/resend_log.go).
func (jfs *juiceFS) FileNumber(name string) uint64 {
	if e := jfs.handler.store.LookupByPath(strings.TrimPrefix(name, "/")); e != nil {
		return e.Inode
	}
	return 0
}

func (jfs *juiceFS) IsFile(name string, number uint64) bool {
	now := jfs.FileNumber(name)
	return now != 0 && jfs.handler.store.SameFile(now, number)
}

func (jfs *juiceFS) IsEmptyNewSave(name string) bool {
	spool := jfs.handler.spool.Load()
	if spool == nil {
		return false
	}
	save, ok := spool.LookupActive(strings.TrimPrefix(name, "/"))
	return ok && !save.IsClosed() && save.WrittenEnd() == 0
}

// createOnce is create with replay of a late success. The replay answers with
// the existing file untouched instead of truncating it. If the name no longer
// holds a file there is nothing to protect, and the create runs, so the
// client is not handed a handle to a missing name.
func (jfs *juiceFS) createOnce(filename string, how nfslib.CreateHow, op *namespaceOperation) (billy.File, error) {
	var file billy.File
	exists := func() bool {
		e := jfs.handler.store.LookupByPath(filename)
		return e != nil && !e.IsDir
	}
	err := jfs.replayOrRun(op, jfs.createKey(filename, how), exists, func() error {
		if how.Mode == nfslib.CreateExclusive && jfs.exclusiveResend(filename, how.Verifier) {
			return nil // answered with the file it made, untouched
		}
		var err error
		file, err = jfs.create(filename, how, op)
		if err != nil {
			return err
		}
		if how.Mode != nfslib.CreateExclusive {
			jfs.handler.clearExclusiveCreate(filename)
		} else if e := jfs.handler.store.LookupByPath(filename); e != nil {
			rec := metadata.ExclusiveCreate{Verifier: how.Verifier, Inode: e.Inode}
			// The backend path knows the inode reconcile will give the row.
			if wf, ok := file.(*writeFile); ok && wf.identity != nil {
				if st, ok := wf.identity.Sys().(*syscall.Stat_t); ok {
					rec.BackendInode = uint64(st.Ino)
				}
			}
			jfs.handler.store.RecordExclusiveCreate(filename, rec)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if file == nil {
		file = replayedCreate{name: filename}
	} else if f, ok := file.(*spoolWriteFile); ok {
		f.entry.holdForAnswer(true) // CreateMode takes it back, unless it gave up waiting
	}
	return file, nil
}

// replayedCreate answers a replayed CREATE. The CREATE RPC only names and
// closes the file it gets back; any other use is refused.
type replayedCreate struct{ name string }

func (r replayedCreate) Name() string                      { return r.name }
func (r replayedCreate) Close() error                      { return nil }
func (r replayedCreate) Write([]byte) (int, error)         { return 0, os.ErrInvalid }
func (r replayedCreate) Read([]byte) (int, error)          { return 0, os.ErrInvalid }
func (r replayedCreate) ReadAt([]byte, int64) (int, error) { return 0, os.ErrInvalid }
func (r replayedCreate) Seek(int64, int) (int64, error)    { return 0, os.ErrInvalid }
func (r replayedCreate) Lock() error                       { return os.ErrInvalid }
func (r replayedCreate) Unlock() error                     { return os.ErrInvalid }
func (r replayedCreate) Truncate(int64) error              { return os.ErrInvalid }

// exclusiveResend reports whether filename holds the file an EXCLUSIVE
// CREATE with this verifier made, unchanged since. RFC 1813 section 3.3.8:
// such a create is the resend of one that already succeeded, after a lost
// reply or a restart (completedMutations covers only a JUKEBOX resend, and
// only in memory), and succeeds with that file instead of failing EEXIST.
// The record must name the file now at filename (its inode, or the backend
// inode it reconciles to), so another Mac's file put there since never
// matches; a local change of the name clears it (clearExclusiveCreate).
func (jfs *juiceFS) exclusiveResend(filename string, verifier [8]byte) bool {
	e := jfs.handler.store.LookupByPath(filename)
	if e == nil || e.IsDir || e.Mode&os.ModeSymlink != 0 {
		return false
	}
	return jfs.handler.store.ExclusiveCreateMatches(filename, verifier, e.Inode)
}

// clearExclusiveCreate ends the resend window of an EXCLUSIVE CREATE of name:
// any later change of the name means a create with that verifier is no
// longer the resend of the one that made the file. Free while nothing is
// recorded, and never waits for SQLite (it runs on every WRITE).
func (h *JuiceMountHandler) clearExclusiveCreate(name string) {
	h.store.ClearExclusiveCreate(strings.TrimPrefix(name, "/"))
}
