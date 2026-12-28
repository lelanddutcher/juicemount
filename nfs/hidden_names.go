package nfs

import (
	"errors"
	"math"
	"os"
	"path"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// THE OLD FILE KEEPS ITS NAME UNTIL THE NEW ONE IS THERE.
//
// A program has x open to read it, and another one saves x by rename. The NFS client
// sees that x is open, and does two renames (macOS nfs_sillyrename, Linux
// nfs_sillyrename):
//
//	rename x     -> .nfs.2005111e.4617      (Linux: ".nfs" and 24 hex digits)
//	rename x.tmp -> x
//	...                                      the program closes the old x
//	remove .nfs.2005111e.4617
//
// The first rename went to the server at once, and the second one waits for the
// upload of the save. For those seconds the server had no x at all: a teammate got
// "no such file", and when the program closed the old file, the server had neither
// version until the upload.
//
// So the first rename gives the server's file its hidden name as a second name (a
// hard link), and x keeps it. This Mac shows the rename as it was asked. Then:
//
//	the next rename puts a save that exists on this Mac only at x   the save replaces
//	                                                                the server's file,
//	                                                                which keeps x until
//	                                                                the upload (base
//	                                                                "replace")
//	nothing takes x within hiddenHoldFor (a delete of an open file),  x goes on the
//	  or a change of this Mac needs x, the hidden name or a folder   server, if it is
//	  above them, or the app stops                                   still that file
//
// The hidden name is on the server the whole time, so the program reads the old
// bytes through it, also after the upload, and its close removes it as before.
//
// Each change of a name of a file moves its change time on the server: the link, the
// close of the old version before the upload, a teammate's change of the hidden file.
// So the change time of this file says nothing, and the save does not compare it
// (heldCtime). Its number, its length and its date still have to be what this Mac
// showed, and its blocks when this Mac knows them.
//
// Nothing in the first rename tells a save from the delete of an open file: only the
// next call does. That is why the server keeps both names for this short time, and
// not just one of them.

// hiddenHoldFor is how long x stays on the server when no save takes it. The NFS
// client sends the second rename as soon as the first one is answered.
const hiddenHoldFor = 500 * time.Millisecond

// heldCtime is the change time of the base of a save that takes a held name: any.
const heldCtime = -math.MaxInt64

// hiddenTries bounds the tries to remove x when the server does not answer (no link):
// then x stays, a second name of the old file, never a lost one.
const hiddenTries = 600

var sillyNameRe = regexp.MustCompile(`^\.nfs(\.[0-9a-f]{8}\.[0-9a-f]{4}|[0-9a-f]{24})$`)

// sillyName reports a hidden name that an NFS client of macOS or Linux gives an open
// file before it renames another file over it or deletes it.
func sillyName(name string) bool { return sillyNameRe.MatchString(path.Base(name)) }

// hiddenHold is a file of the server that has its name and a hidden name, because the
// NFS client gave it the hidden one.
type hiddenHold struct {
	name, hidden string
	file         uint64             // the server's number of the file
	base         metadata.SpoolBase // what the save that takes the name replaces: that file
	epoch        uint64
	timer        *time.Timer
	tries        int
	// until: a save's rename to the name was answered "try later"; the client comes back
	// with it, and the hold waits for it until then.
	until time.Time
	why   string // why it ended, for the log
}

// hiddenAskedFor is how long a hold waits for a save whose rename to its name was
// answered "try later". A client comes back after 4 to 5 seconds, then after 8 to 10.
const hiddenAskedFor = 30 * time.Second

type hiddenHolds struct {
	mu      sync.Mutex
	by      map[string]*hiddenHold // by name
	n       atomic.Int32
	stopped bool
}

// heldName reports a file that keeps name on the server for the save that takes it.
func (h *JuiceMountHandler) heldName(name string) *hiddenHold {
	if h.hidden.n.Load() == 0 {
		return nil
	}
	h.hidden.mu.Lock()
	defer h.hidden.mu.Unlock()
	return h.hidden.by[name]
}

// hidesAsLink reports that the rename of oldpath to newpath gives a file of the server a
// hidden name, and that the file can keep oldpath meanwhile. file is its number.
func (h *JuiceMountHandler) hidesAsLink(oldpath, newpath string, source, dest *metadata.Entry, save localSave) (file uint64, ok bool) {
	if !h.hides(oldpath, newpath) {
		return 0, false
	}
	if source == nil || !source.Mode.IsRegular() || source.LocalOnly || dest != nil || save.waits {
		return 0, false
	}
	if spool := h.spool.Load(); spool == nil || spool.waitsForUpload(oldpath) || h.drainer.Load() == nil {
		return 0, false
	}
	if file = h.numberOnServer(source); file == 0 || syntheticInode(file) {
		return 0, false
	}
	return file, true
}

// hidesSave reports that the rename of oldpath to newpath gives a save that waits here a
// hidden name, and that the server's file which the save replaces can keep oldpath. A
// program saves again while another one holds the save before; that save then goes to
// the hidden name on this Mac alone, as a new file. over is the base that the next save
// at oldpath takes.
func (h *JuiceMountHandler) hidesSave(oldpath, newpath string, dest *metadata.Entry, save localSave) (over metadata.SpoolBase, ok bool) {
	if !sillyName(newpath) || sillyName(oldpath) || path.Dir(oldpath) != path.Dir(newpath) || pin.IsOffline() || dest != nil || !save.waits {
		return over, false
	}
	switch save.base.Kind {
	case metadata.SpoolBaseReplace, metadata.SpoolBasePresent:
	default:
		return over, false // nothing on the server, or an upload that began: as before
	}
	h.hidden.mu.Lock()
	stopped := h.hidden.stopped
	h.hidden.mu.Unlock()
	if stopped || save.base.Ino == 0 || syntheticInode(save.base.Ino) || h.drainer.Load() == nil {
		return over, false
	}
	over = save.base
	if over.Kind == metadata.SpoolBasePresent {
		over = metadata.SpoolBase{Kind: metadata.SpoolBaseReplace, Ino: over.Ino, MtimeNs: over.MtimeNs, CtimeNs: over.CtimeNs, Len: over.Len}
	}
	over.Keep = false
	return over, true
}

// hides reports that the rename of oldpath to newpath is the hidden name that an NFS
// client gives an open file, and that a hold can begin now.
func (h *JuiceMountHandler) hides(oldpath, newpath string) bool {
	if !sillyName(newpath) || sillyName(oldpath) || path.Dir(oldpath) != path.Dir(newpath) || pin.IsOffline() {
		return false
	}
	h.hidden.mu.Lock()
	defer h.hidden.mu.Unlock()
	return !h.hidden.stopped
}

// errNotThatFile: the server has another file than the one that this Mac shows at the
// name. The hidden name is then given by a rename, as before.
var errNotThatFile = errors.New("the server has another file at the name")

// linkHidden gives the server's file at from, number file, the second name to.
func (h *JuiceMountHandler) linkHidden(from, to string, file uint64) error {
	err := h.linkHiddenOnce(from, to, file)
	if err == nil || errors.Is(err, errNotThatFile) {
		return err
	}
	// The answer can be lost while the link is made.
	if at, lookErr := h.serverFileAt(to); lookErr == nil && at == file {
		return nil
	}
	return err
}

func (h *JuiceMountHandler) linkHiddenOnce(from, to string, file uint64) error {
	me, we := h.writeRoute()
	if we == nil {
		full := path.Join(h.fusePath, from)
		var st unix.Stat_t
		if err := kernelLstat(full, &st); err != nil {
			return &os.PathError{Op: "link", Path: from, Err: err}
		}
		if st.Ino != file || st.Mode&unix.S_IFMT != unix.S_IFREG {
			return errNotThatFile
		}
		return mountLink(full, path.Join(h.fusePath, to))
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	return whenFree(ctx, func() error {
		_, _, np, nb, err := h.writeParents(ctx, me, from, to)
		if err != nil {
			return notSent(err)
		}
		// By the number: the program has this file open, also when a teammate has put
		// another one at the name meanwhile. That one keeps the name.
		_, err = we.Link(ctx, NodeRef{Ino: file, RelPath: from}, np, nb)
		if errors.Is(err, os.ErrNotExist) {
			return errNotThatFile // gone on the server: a rename finds out what to answer
		}
		return foregroundErr(err)
	})
}

// serverFileAt is the server's number of the file at name.
func (h *JuiceMountHandler) serverFileAt(name string) (uint64, error) {
	me, we := h.writeRoute()
	if we == nil {
		var st unix.Stat_t
		if err := kernelLstat(path.Join(h.fusePath, name), &st); err != nil {
			return 0, err
		}
		return st.Ino, nil
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	var file uint64
	err := whenFree(ctx, func() error {
		parent, base, err := h.writeParent(ctx, me, name)
		if err != nil {
			return notSent(err)
		}
		a, err := me.Lookup(ctx, parent, base)
		file = a.Ino
		return notSent(err)
	})
	return file, err
}

// holdHidden records that the server's file keeps name, and gives it hiddenHoldFor.
func (h *JuiceMountHandler) holdHidden(name, hidden string, base metadata.SpoolBase, epoch uint64) {
	if base.Kind == metadata.SpoolBaseReplace {
		base.CtimeNs = heldCtime
	}
	k := &hiddenHold{name: name, hidden: hidden, file: base.Ino, base: base, epoch: epoch}
	h.hidden.mu.Lock()
	defer h.hidden.mu.Unlock()
	if h.hidden.by == nil {
		h.hidden.by = make(map[string]*hiddenHold)
	}
	if was := h.hidden.by[name]; was != nil {
		// Not seen: a new file at the name ends the hold first (hiddenFirst). The
		// former file then keeps the name: a second file, never a lost one.
		was.timer.Stop()
		jmlog.Warn("rename: a name was held twice; the former file keeps it on the server", "path", name)
	} else {
		h.hidden.n.Add(1)
	}
	h.hidden.by[name] = k
	k.timer = time.AfterFunc(hiddenHoldFor, func() { h.holdEnds(k) })
	jmlog.Info("rename: an open file gets a hidden name; the server keeps its name until a save takes it",
		"path", name, "hidden_name", path.Base(hidden))
}

// takeHidden ends the hold of k: the save that comes to its name replaces the file.
func (h *JuiceMountHandler) takeHidden(k *hiddenHold) {
	h.hidden.mu.Lock()
	defer h.hidden.mu.Unlock()
	if h.hidden.by[k.name] == k {
		delete(h.hidden.by, k.name)
		h.hidden.n.Add(-1)
		k.timer.Stop()
	}
}

// takesHeld returns the hold that a rename of oldpath to newpath takes: a save whose
// row says that the server has nothing of it comes to the held name, or a file of the
// server (a save that was uploaded under its temporary name while its rename waited).
// An upload that began without a word is found by the rename (uploadedAt), which ends
// the hold then.
func (h *JuiceMountHandler) takesHeld(oldpath, newpath string) *hiddenHold {
	k := h.heldName(newpath)
	if k == nil || oldpath == newpath || sillyName(oldpath) { // the held file itself, or another open one
		return nil
	}
	if s := h.localSave(oldpath); s.waits {
		if s.base.Kind != metadata.SpoolBaseAbsent {
			return nil
		}
		return k
	}
	// Its row can still say "this Mac only" when the upload has just ended; the rename
	// itself finds out whether the server has it.
	if e := h.store.LookupByPath(oldpath); e == nil || !e.Mode.IsRegular() {
		return nil
	}
	return k
}

// sourceState says for the log what kind of file a rename brings to a held name.
func (h *JuiceMountHandler) sourceState(name string) string {
	if s := h.localSave(name); s.waits {
		return "a save that waits, base " + s.base.Kind.String()
	}
	if e := h.store.LookupByPath(name); e == nil {
		return "no row"
	} else if e.LocalOnly {
		return "a row of this Mac only"
	}
	return "a file of the server"
}

// saveComes is the arrival of a rename of oldpath to newpath, before it waits for
// anything: a save that takes a held name keeps the hold, also when the client is told
// to try later and comes back.
func (h *JuiceMountHandler) saveComes(oldpath, newpath string) {
	if k := h.takesHeld(oldpath, newpath); k != nil {
		h.hidden.mu.Lock()
		k.until = time.Now().Add(hiddenAskedFor)
		h.hidden.mu.Unlock()
	}
}

// endHeldNow ends hold k inside a change that has its name: the save that comes there
// began its upload, and that goes on as before.
func (h *JuiceMountHandler) endHeldNow(k *hiddenHold, why string) error {
	if err := h.removeHeld(k, why); err != nil {
		return err
	}
	h.takeHidden(k)
	return nil
}

// holdEnds is the end of the time of hold k.
func (h *JuiceMountHandler) holdEnds(k *hiddenHold) {
	h.hidden.mu.Lock()
	if wait := time.Until(k.until); wait > 0 && h.hidden.by[k.name] == k && !h.hidden.stopped {
		k.timer = time.AfterFunc(wait, func() { h.holdEnds(k) })
		h.hidden.mu.Unlock()
		return
	}
	k.why = "no save came"
	h.hidden.mu.Unlock()
	h.endHidden(k)
}

// hiddenFirst ends each hold that a change of names needs: one at a name, or under a
// folder, of names. A rename of a save to a held name takes the hold instead (rename).
//
// Without a link nothing is ended: the change is done on this Mac alone, and the hold
// ends when the link is back (endHidden).
func (h *JuiceMountHandler) hiddenFirst(names ...string) {
	if h.hidden.n.Load() == 0 || pin.IsOffline() {
		return
	}
	var ends []*hiddenHold
	h.hidden.mu.Lock()
	for _, k := range h.hidden.by {
		for _, name := range names {
			name = cleanNamespaceName(name)
			at := func(p string) bool { return p == name || name == "" || strings.HasPrefix(p, name+"/") }
			if at(k.name) || at(k.hidden) {
				ends = append(ends, k)
				break
			}
		}
	}
	h.hidden.mu.Unlock()
	for _, k := range ends {
		if len(names) == 2 && h.takesHeld(names[0], names[1]) == k {
			h.saveComes(names[0], names[1])
			continue
		}
		h.hidden.mu.Lock()
		k.why = "a change needs the name: " + strings.Join(names, " ")
		if len(names) == 2 {
			k.why += " (" + h.sourceState(names[0]) + ")"
		}
		h.hidden.mu.Unlock()
		h.endHidden(k)
	}
}

// endHidden ends hold k: the server's file at its name goes, if it still is that file.
// Without an answer it stays held, and is tried again a moment later.
func (h *JuiceMountHandler) endHidden(k *hiddenHold) {
	h.hidden.mu.Lock()
	if h.hidden.by[k.name] != k {
		h.hidden.mu.Unlock()
		return
	}
	k.timer.Stop()
	if pin.IsOffline() { // the server cannot answer; tried again when it can
		if !h.hidden.stopped {
			k.timer = time.AfterFunc(hiddenHoldFor, func() { h.holdEnds(k) })
		}
		h.hidden.mu.Unlock()
		return
	}
	h.hidden.mu.Unlock()
	_, err := runNamespaceOperation(h, []string{k.name, k.hidden}, func(op *namespaceOperation) (struct{}, error) {
		h.hidden.mu.Lock()
		held, why := h.hidden.by[k.name] == k, k.why
		h.hidden.mu.Unlock()
		if !held {
			return struct{}{}, nil // a save took it meanwhile
		}
		op.mutated = true
		return struct{}{}, h.removeHeld(k, why)
	}, nil)
	h.hidden.mu.Lock()
	defer h.hidden.mu.Unlock()
	if h.hidden.by[k.name] != k {
		return
	}
	if k.tries++; err != nil && k.tries < hiddenTries && !h.hidden.stopped {
		k.timer = time.AfterFunc(hiddenHoldFor, func() { h.holdEnds(k) })
		return
	}
	if err != nil {
		jmlog.Warn("rename: the server keeps the former name of an open file", "path", k.name, "error", err.Error())
	}
	delete(h.hidden.by, k.name)
	h.hidden.n.Add(-1)
}

// removeHeld removes the name of hold k on the server, if the file there is the one
// that the hold kept. Another one is a teammate's, and stays.
func (h *JuiceMountHandler) removeHeld(k *hiddenHold, why string) error {
	if h.waitsHere(k.name) {
		return nil // a save of this Mac has the name: its upload replaces what is there
	}
	at, err := h.serverFileAt(k.name)
	switch {
	case errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT):
		return nil
	case err != nil:
		return err
	case at != k.file:
		return nil
	}
	h.store.NoteOwnWrite(k.name)
	if err := h.fsRemove(k.name); err != nil && !os.IsNotExist(err) {
		return err
	}
	if row := h.store.LookupByPath(k.name); row != nil && !row.LocalOnly && h.fileOf(row.Inode) == k.file {
		h.store.DeleteFromCacheForUnlink(k.name)
		_ = h.store.Delete(k.name)
		h.dropNameCaches(k.name)
	}
	h.store.NoteDirectoryChanged(path.Dir(k.name))
	h.publishEvent(metadata.MetadataEvent{Op: "delete", Path: k.name, Inode: k.file})
	jmlog.Info("rename: no save took the name of the open file; it goes on the server", "path", k.name, "why", why)
	return nil
}

// endHiddenAll ends every hold before the app stops.
func (h *JuiceMountHandler) endHiddenAll() {
	h.hidden.mu.Lock()
	h.hidden.stopped = true
	var all []*hiddenHold
	for _, k := range h.hidden.by {
		all = append(all, k)
	}
	h.hidden.mu.Unlock()
	for _, k := range all {
		k.why = "the app stops"
		h.endHidden(k)
	}
}

// mountLink is os.Link through the mount (tests replace it).
var mountLink = os.Link
