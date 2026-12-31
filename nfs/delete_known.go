package nfs

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"sync/atomic"
	"syscall"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A DELETE REMOVES ONLY THE FILE THAT THIS MAC SHOWED.
//
// unlink(2) takes a name. A teammate can save a new version of a file a moment
// before the person here deletes it, while this Mac still shows the old one. The
// delete then removed the new version for good, and nobody had seen it.
//
// So the app asks juicefs to run an atomic conditional unlink (JMUnlinkExpect,
// what=3, third_party/juicefs patch 0058): the folder, the name, and the number,
// length and date of the file that this Mac shows there. juicefs compares and
// unlinks inside one WATCHed Redis transaction, with no process-local state, and
// replies with [0xA6, errno]. Another file, the same one with another length or
// date, or a directory makes the unlink fail with EBUSY, and nothing has changed.
// The app then asks the server once and decides with the rules that a rename uses
// (shownFile):
//
//	this Mac's own version (an upload, a write,   the delete goes on, now for
//	a date of its own that the list lags behind)  exactly that file
//	a teammate's version                          it stays; the program hears
//	                                              "done", and the mirror is
//	                                              refreshed synchronously
//	nothing at the name any more                  done
//
// A teammate who wrote INTO the file (the same number, another length or date)
// made a version that nobody here saw either: it stays too.
//
// The change time is not compared on the first try: a mode, a tag or a rename of
// this Mac's own moves only that, and must not keep a file alive that the person
// deletes.
//
// Where this Mac does not know enough to name the file (a folder, a link, no
// number of the folder on the server, no link to the server, or an older juicefs
// without what=3 that replies 1-byte EINVAL/ENOTSUP), the delete goes by the name
// as before, and deletesUnchecked counts it. Transient control or helper errors
// (such as ErrNoPlace or a lost reply) never fall back to an unchecked delete.

// jfsMsgUnlinkExpect is meta.JMUnlinkExpect (patch 0058). It must go to the juicefs
// process that does the unlink.
const jfsMsgUnlinkExpect = 1112

const (
	unlinkExpectSet      = 1
	unlinkExpectForget   = 2
	unlinkExpectNow      = 3
	unlinkNowReplyMarker = 0xA6
)

var (
	unlinkExpectMissing atomic.Bool // the log line is written
	// deletesUnchecked counts deletes that went by the name only; deletesKept the
	// deletes that left a teammate's version under the name.
	deletesUnchecked, deletesKept atomic.Int64
)

// Tests: tellUnlink stands for the message, and betweenLookAndUnlink runs directly
// before the atomic conditional unlink is sent.
var (
	tellUnlink           = (*JuiceMountHandler).tellUnlink
	betweenLookAndUnlink func(name string, over metadata.FileNow)
)

// removeShown deletes the server's file at name when it is the file that this Mac
// shows there (dest). errTheirs: a teammate's version has the name, and it stays.
func (h *JuiceMountHandler) removeShown(name string, dest shownFile) error {
	// If a previous delete just kept a teammate's version (regular file or symlink)
	// at name and refreshed it into the mirror, an immediate back-to-back REMOVE
	// before the client has looked up or listed that refreshed version must keep it too.
	if !dest.save.waits && h.isKeptUnshown(name, dest.entry) {
		return errTheirs
	}
	d := h.drainer.Load()
	if d == nil || pin.IsOffline() || !dest.namesAFile() {
		if d != nil && !pin.IsOffline() && dest.entry != nil && dest.entry.Mode.IsRegular() {
			uncheckedDelete(name, "the row is of this Mac only, or the save that waits has no known base")
		} else {
			deletesUnchecked.Add(1)
		}
		return h.fsRemove(name)
	}
	// A version that nobody here has read, but that the list shows, is what the person
	// deletes: unlike a rename, a delete takes no bytes of this Mac over it.
	over, known := dest.shown(h)
	if known && over.Inode != 0 && dest.ctimeNs != 0 && over.CtimeNs == 0 {
		over.CtimeNs = dest.ctimeNs
	}
	for looked := false; ; {
		if !known {
			if looked {
				return errTheirs
			}
			var err error
			if over, err = dest.lookedAt(d, name); err != nil {
				if errors.Is(err, errTheirs) {
					return errTheirs
				}
				return notSent(err)
			}
			if over.Inode != 0 && dest.ctimeNs != 0 && over.CtimeNs != dest.ctimeNs {
				return errTheirs
			}
			looked = true
		}
		if over.Inode == 0 {
			if looked { // the server has nothing there by now
				return &os.PathError{Op: "remove", Path: name, Err: syscall.ENOENT}
			}
			// A macOS silly-rename (.nfs.*) that landed offline without an answer has
			// no mirror row; when macOS closes the old file, let the cleanup proceed.
			if dest.entry == nil && !dest.save.waits && hiddenName(name) {
				deletesUnchecked.Add(1)
				return h.fsRemove(name)
			}
			// Do not fall through to an unchecked delete when this Mac shows nothing
			// of the server there (e.g. a retried SpoolBaseAbsent save or an unmirrored
			// name): inspect the server once first.
			known = false
			continue
		}
		err := h.fsRemoveOver(name, &over)
		if !nameTaken(err) {
			return err
		}
		if looked || dest.ctimeNs != 0 {
			return errTheirs
		}
		known = false
	}
}

// namesAFile reports that the row names a regular file (or a waiting save) that
// must be compared before any server delete. Only folders, links, and waiting
// saves with an unknown legacy base go by the name.
func (s shownFile) namesAFile() bool {
	if s.save.waits {
		return s.save.base.Kind != metadata.SpoolBaseUnknown
	}
	return s.entry == nil || s.entry.Mode.IsRegular()
}

// unlinkOver atomically removes the file over from folder parent via JMUnlinkIf
// (what=3). It returns errNameTaken when the name holds something else by then.
// Only an older juicefs that does not support what=3 (errControlUnsupported)
// falls back to fallback; transient control or helper errors propagate instead of
// downgrading to an unchecked delete.
func (h *JuiceMountHandler) unlinkOver(parent uint64, name string, over metadata.FileNow, fallback func() error) error {
	if betweenLookAndUnlink != nil {
		betweenLookAndUnlink(name, over)
	}
	err := tellUnlink(h, unlinkExpectNow, parent, name, over.Inode, uint64(over.MtimeNs), uint64(over.CtimeNs), uint64(over.Size)) //nolint:gosec // two's complement on the wire
	switch {
	case err == nil:
		return nil
	case errors.Is(err, errControlUnsupported):
		deletesUnchecked.Add(1)
		return fallback()
	case errors.Is(err, enginehost.ErrNoPlace):
		return err
	case errors.Is(err, errControlLost):
		jmlog.Warn("remove: juicefs did not confirm the conditional unlink; leaving the file for retry", "path", name, "error", err.Error())
		return fmt.Errorf("%w: %w", errFUSETimeout, err)
	default:
		var ns *errControlNotSent
		if errors.As(err, &ns) {
			return errNotSent
		}
		return foregroundErr(err)
	}
}

// folderNumber is the server's number of the folder dir, from the list. ok is false
// where the list does not know it. A folder that this Mac made has the number that it
// reserved on the server (spooled_mkdir.go), as the uploader takes it too
// (RedisClient.FolderInode).
func (h *JuiceMountHandler) folderNumber(dir string) (uint64, bool) {
	if dir == "." || dir == "" || dir == "/" {
		return directRootInode, true
	}
	e := h.store.LookupByPath(strings.TrimPrefix(dir, "/"))
	if e == nil || !e.IsDir || e.Mode&os.ModeSymlink != 0 {
		return 0, false
	}
	ino := h.fileOf(e.Inode)
	return ino, ino != 0 && !syntheticInode(ino)
}

func (h *JuiceMountHandler) tellUnlink(what byte, parent uint64, name string, fields ...uint64) error {
	if h == nil {
		return errControlUnsupported // a folder that stands for the volume (tests)
	}
	msg := make([]byte, 8, 9+8+8*len(fields)+len(name))
	binary.BigEndian.PutUint32(msg, jfsMsgUnlinkExpect)
	binary.BigEndian.PutUint32(msg[4:], uint32(1+8+8*len(fields)+len(name))) //nolint:gosec // below 300
	msg = append(msg, what)
	msg = binary.BigEndian.AppendUint64(msg, parent)
	for _, v := range fields {
		msg = binary.BigEndian.AppendUint64(msg, v)
	}
	msg = append(msg, name...)
	var err error
	if what == unlinkExpectNow {
		err = h.tellUnlinkNow(msg)
	} else {
		err = h.tellJuicefs(msg)
	}
	if errors.Is(err, errControlUnsupported) && !unlinkExpectMissing.Swap(true) {
		jmlog.Warn("this juicefs cannot compare the file that a delete removes inside the unlink (patch 0058 what=3); a delete in the moment of a teammate's save can remove that version, and held deletes wait for a compatible juicefs")
	}
	return err
}

// tellUnlinkNow sends a JMUnlinkExpect what=3 message and parses the 2-byte
// [0xA6, errno] reply. An older juicefs without what=3 answers 1-byte EINVAL or
// ENOTSUP (or EINVAL from engine payload validation), mapped to errControlUnsupported.
func (h *JuiceMountHandler) tellUnlinkNow(msg []byte) error {
	var ch controlChannel = engineControl{h.engine, ControlQuick}
	if h.engine == nil {
		ch = refreshJFSControl(h.fusePath)
	}
	want := func(got []byte) int {
		if len(got) >= 1 && got[0] != unlinkNowReplyMarker {
			return 1 // older juicefs without what=3: one errno byte
		}
		return 2
	}
	reply, err := exchangeOver(ch, msg, 2, want, retainedWriteTimeout())
	switch {
	case controlFileMissing(err), errors.Is(err, syscall.ENOSYS), errors.Is(err, errControlUnsupported), errors.Is(err, syscall.EINVAL):
		return errControlUnsupported
	case err != nil:
		return err
	case len(reply) == 0:
		return errControlLost
	case len(reply) == 1 && (syscall.Errno(reply[0]) == syscall.EINVAL || syscall.Errno(reply[0]) == syscall.ENOTSUP):
		return errControlUnsupported
	case len(reply) != 2 || reply[0] != unlinkNowReplyMarker:
		return errControlLost
	case syscall.Errno(reply[1]) == syscall.ENOTSUP:
		return errControlUnsupported
	}
	return controlErrno(reply[1])
}

// uncheckedDelete counts a delete of a file that goes by the name, and says why.
func uncheckedDelete(name, why string) {
	deletesUnchecked.Add(1)
	jmlog.Info("remove: the delete goes by the name", "path", name, "why", why)
}

// keptTheirs follows a delete that left a teammate's version at name: it refreshes
// the mirror synchronously from the server so there is no nil hole, and marks the
// refreshed version unshown until the client looks it up or lists it.
func (h *JuiceMountHandler) keptTheirs(name string) {
	deletesKept.Add(1)
	jmlog.Warn("remove: a teammate saved a version that this Mac had not shown; the delete leaves it under its name",
		"path", name)
	h.dropNameCaches(name)
	if d := h.drainer.Load(); d != nil && !pin.IsOffline() {
		rt := d.nsRoute()
		dest := d.backendPath(name)
		if err := h.showServersFile(d, rt, name, dest); err != nil {
			jmlog.Warn("remove: could not refresh kept teammate version into mirror", "path", name, "error", err.Error())
			h.noteKept(name, 0)
			h.showAgain(name)
			return
		}
		if row := h.store.LookupByPath(name); row != nil && (row.Mode.IsRegular() || row.Mode&os.ModeSymlink != 0) {
			if !row.LocalOnly {
				if ino := h.fileOf(row.Inode); ino != 0 && !syntheticInode(ino) {
					h.noteKept(name, ino)
					return
				}
			}
			h.noteKept(name, 0)
			return
		}
		// Server holds a non-regular entry (e.g., directory) or nothing: clear any
		// stale regular-file mirror row and trigger a folder reread.
		h.store.DeleteFromCacheForUnlink(name)
		_ = h.store.Delete(name)
		h.showAgain(name)
		return
	}
	if row := h.store.LookupByPath(name); row != nil && !row.LocalOnly && (row.Mode.IsRegular() || row.Mode&os.ModeSymlink != 0) {
		if ino := h.fileOf(row.Inode); ino != 0 && !syntheticInode(ino) {
			h.noteKept(name, ino)
			h.showAgain(name)
			return
		}
	}
	h.noteKept(name, 0)
	h.showAgain(name)
}

func (h *JuiceMountHandler) noteKept(name string, ino uint64) {
	name = strings.TrimPrefix(path.Clean("/"+name), "/")
	h.keptUnshownMu.Lock()
	if h.keptUnshown == nil {
		h.keptUnshown = make(map[string]uint64)
	}
	h.keptUnshown[name] = ino
	h.keptUnshownN.Store(int64(len(h.keptUnshown)))
	h.keptUnshownMu.Unlock()
}

func (h *JuiceMountHandler) isKeptUnshown(name string, e *metadata.Entry) bool {
	if h.keptUnshownN.Load() == 0 {
		return false
	}
	name = strings.TrimPrefix(path.Clean("/"+name), "/")
	h.keptUnshownMu.Lock()
	ino, ok := h.keptUnshown[name]
	h.keptUnshownMu.Unlock()
	if !ok {
		return false
	}
	return ino == 0 || e == nil || h.fileOf(e.Inode) == ino
}

func (h *JuiceMountHandler) markShown(name string) {
	if h.keptUnshownN.Load() == 0 {
		return
	}
	name = strings.TrimPrefix(path.Clean("/"+name), "/")
	h.keptUnshownMu.Lock()
	if _, ok := h.keptUnshown[name]; ok {
		delete(h.keptUnshown, name)
		h.keptUnshownN.Store(int64(len(h.keptUnshown)))
	}
	h.keptUnshownMu.Unlock()
}
