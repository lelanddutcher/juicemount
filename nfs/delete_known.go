package nfs

import (
	"encoding/binary"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"syscall"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A DELETE REMOVES ONLY THE FILE THAT THIS MAC SHOWED.
//
// unlink(2) takes a name. A teammate can save a new version of a file a moment
// before the person here deletes it, while this Mac still shows the old one. The
// delete then removed the new version for good, and nobody had seen it.
//
// So the app tells juicefs directly before the unlink which file it may remove:
// the folder, the name, and the number, length and date of the file that this Mac
// shows there (third_party/juicefs patch 0058). juicefs compares inside the
// transaction that removes the name, as a rename does since patch 0048
// (rename_expect.go). Another file, or the same one with another length or date,
// makes the unlink fail with EBUSY, and nothing has changed. The app then asks the
// server once and decides with the rules that a rename uses (shownFile):
//
//	this Mac's own version (an upload, a write,   the delete goes on, now for
//	a date of its own that the list lags behind)  exactly that file
//	a teammate's version                          it stays; the program hears
//	                                              "done", and the folder is read
//	                                              again, so the name comes back
//	nothing at the name any more                  done
//
// A teammate who wrote INTO the file (the same number, another length or date)
// made a version that nobody here saw either: it stays too.
//
// The change time is not compared on the first try: a mode, a tag or a rename of
// this Mac's own moves only that, and must not keep a file alive that the person
// deletes.
//
// Where this Mac does not know enough to name the file (no row, a folder, a link, no
// number of the folder on the server, no link to the server, a juicefs without the
// patch or one that does not answer the message), the delete goes by the name as
// before, and deletesUnchecked counts it.

// jfsMsgUnlinkExpect is meta.JMUnlinkExpect (patch 0058). It must go to the juicefs
// process that does the unlink.
const jfsMsgUnlinkExpect = 1112

const (
	unlinkExpectSet    = 1
	unlinkExpectForget = 2
)

var (
	unlinkExpectMissing atomic.Bool // the log line is written
	// deletesUnchecked counts deletes that went by the name only; deletesKept the
	// deletes that left a teammate's version under the name.
	deletesUnchecked, deletesKept atomic.Int64
)

// Tests: tellUnlink stands for the message, and betweenLookAndUnlink runs when the
// message is confirmed and the unlink did not start.
var (
	tellUnlink           = (*JuiceMountHandler).tellUnlink
	betweenLookAndUnlink func(name string, over metadata.FileNow)
)

// removeShown deletes the server's file at name when it is the file that this Mac
// shows there (dest). errTheirs: a teammate's version has the name, and it stays.
func (h *JuiceMountHandler) removeShown(name string, dest shownFile) error {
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
			looked = true
		}
		if over.Inode == 0 {
			if looked { // the server has nothing there by now
				return &os.PathError{Op: "remove", Path: name, Err: syscall.ENOENT}
			}
			uncheckedDelete(name, "this Mac shows nothing of the server there")
			return h.fsRemove(name)
		}
		err := h.fsRemoveOver(name, &over)
		if !nameTaken(err) {
			return err
		}
		if looked {
			return errTheirs
		}
		known = false
	}
}

// namesAFile reports that the row names a regular file of the server. A folder, a
// link and a name that this Mac only knows from a save that waits with an unknown
// base go by the name.
func (s shownFile) namesAFile() bool {
	if s.save.waits {
		return fileOfBaseKnown(s.save.base) || s.save.base.Kind == metadata.SpoolBaseClaimed ||
			s.save.base.Kind == metadata.SpoolBaseWeak
	}
	return s.entry == nil || s.entry.Mode.IsRegular() && !s.entry.LocalOnly
}

// unlinkOver runs unlink, which must remove the file that was looked at from the
// folder parent. It returns errNameTaken when the name holds something else by then.
func (h *JuiceMountHandler) unlinkOver(parent uint64, name string, over metadata.FileNow, unlink func() error) error {
	err := tellUnlink(h, unlinkExpectSet, parent, name, over.Inode, uint64(over.MtimeNs), uint64(over.CtimeNs), uint64(over.Size)) //nolint:gosec // two's complement on the wire
	if err != nil {
		// juicefs answers the message without the server. When it does not, it is stuck
		// or gone, and the unlink will say so: the delete goes by the name, as before,
		// and a call without an answer goes the way of one (askAgain, deleteAlone).
		deletesUnchecked.Add(1)
		if !errors.Is(err, errControlUnsupported) {
			jmlog.Warn("remove: juicefs did not confirm which file the delete removes; it goes by the name", "path", name, "error", err.Error())
		}
	}
	said := err == nil
	if betweenLookAndUnlink != nil {
		betweenLookAndUnlink(name, over)
	}
	err = unlink()
	if err != nil && said && !nameTaken(err) && !mayStillRun(err) {
		// The unlink may not have come as far as the transaction, which ends the
		// message. A later unlink of the same name must not meet it.
		_ = tellUnlink(h, unlinkExpectForget, parent, name)
	}
	return err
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
	err := h.tellJuicefs(msg)
	if errors.Is(err, errControlUnsupported) && !unlinkExpectMissing.Swap(true) {
		jmlog.Warn("this juicefs cannot compare the file that a delete removes inside the unlink (patch 0058); a delete in the moment of a teammate's save can remove that version")
	}
	return err
}

// uncheckedDelete counts a delete of a file that goes by the name, and says why.
func uncheckedDelete(name, why string) {
	deletesUnchecked.Add(1)
	jmlog.Info("remove: the delete goes by the name", "path", name, "why", why)
}

// keptTheirs follows a delete that left a teammate's version at name: the list reads the
// folder again and shows that version.
func (h *JuiceMountHandler) keptTheirs(name string) {
	deletesKept.Add(1)
	jmlog.Warn("remove: a teammate saved a version that this Mac had not shown; the delete leaves it under its name",
		"path", name)
	h.dropNameCaches(name)
	h.showAgain(name)
}
