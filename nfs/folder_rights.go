package nfs

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// THE RIGHTS OF A FOLDER THAT WAIT.
//
// `cp -R`, the Finder and Python's copytree make a folder, fill it, and give it the
// rights of the original at the end. For a read-only folder (0555) that closed the
// folder on the volume before the files were uploaded, and none of them got there.
//
// So a mode that takes "write" or "search" from the owner of a folder waits while an
// upload below the folder waits: the volume gets the mode with these two left open,
// at once, and the mode itself after the last upload. This Mac shows the final mode
// from the start, and refuses new entries by it.
//
// Who wins. A second chmod here replaces the wish or ends it. The volume's mode is
// looked at before the change: another one than the open one is a teammate's later
// change, and it stays. A save that failed is not waited for: it is in the list of
// failed saves, and the folder must not stay open for ever because of it.

const folderOpen fs.FileMode = 0o300 // what an upload into a folder needs

// folderPlan is what a chmod of a folder does. For anything else it is the mode.
type folderPlan struct {
	server os.FileMode       // what the volume gets now
	settle func(failed bool) // after the call: whether the volume did not take it
}

// planFolderRights records the wish that a chmod of row leaves, if any. online says
// that the volume can be asked now.
func (h *JuiceMountHandler) planFolderRights(row *metadata.Entry, mode os.FileMode, online bool) (folderPlan, error) {
	plan := folderPlan{mode, func(bool) {}}
	spool := h.spool.Load()
	if spool == nil || row == nil || !row.IsDir || row.Inode <= 1 {
		return plan, nil
	}
	before, had := h.store.WaitingFolderRights(row.Inode)
	_, pending := spool.pendingDir(row.Path)
	w := metadata.FolderRights{Inode: row.Inode, Path: row.Path, Mode: mode.Perm()}
	closes, wish := mode&folderOpen != folderOpen, false
	switch {
	case closes && (online || pending):
		var err error
		if wish, err = spool.meta.UploadWaitsBelow(row.Path); err != nil {
			return plan, err
		}
		if wish {
			plan.server = mode | folderOpen
			w.Open = plan.server.Perm()
		}
	case closes && had: // offline: the volume keeps what it has until then
		wish, w.Open = true, before.Open
	}
	record := func(err error) {
		if err != nil {
			jmlog.Warn("the list of folder rights that wait was not changed", "path", w.Path, "error", err.Error())
		}
	}
	if !wish {
		if had {
			plan.settle = func(failed bool) {
				if !failed {
					record(h.store.DropFolderRights(w.Inode))
				}
			}
		}
		return plan, nil
	}
	plan.settle = func(failed bool) {
		switch {
		case !failed:
		case had:
			record(h.store.PutFolderRights(before))
		default:
			record(h.store.DropFolderRights(w.Inode))
		}
	}
	return plan, h.store.PutFolderRights(w) // before the volume is asked: a crash must not lose it
}

// giveUpFolderRights is the number of definite refusals (dirRetryBackoff: about two
// minutes) after which a folder keeps the rights that it has.
const giveUpFolderRights = 8

// closeFolders gives folders the rights that waited for their uploads, in the
// background. It returns true while some wait.
func (d *Drainer) closeFolders(rt drainRoute) bool {
	if d.ns == nil {
		return false
	}
	waiting := d.ns.store.ListFolderRights()
	if len(waiting) == 0 {
		return false
	}
	if !d.closingFolders.CompareAndSwap(false, true) {
		return true
	}
	d.inFlight.Add(1)
	go func() {
		defer d.inFlight.Done()
		defer d.closingFolders.Store(false)
		// A folder that waits keeps those above it open: a closed one could lock
		// the way to it.
		above := make(map[string]bool)
		at := make([]string, len(waiting))
		for i, w := range waiting {
			at[i] = w.Path
			if e := d.ns.store.LookupByInode(w.Inode); e != nil && e.IsDir {
				at[i] = e.Path
			}
			for p := path.Dir(at[i]); p != "." && p != "/" && !above[p]; p = path.Dir(p) {
				above[p] = true
			}
		}
		var wg sync.WaitGroup
		slots := make(chan struct{}, 8)
		for i, w := range waiting {
			if above[at[i]] || !d.rightsRetry.due(int64(w.Inode)) {
				continue
			}
			select {
			case <-d.stop:
				wg.Wait()
				return
			case slots <- struct{}{}:
			}
			wg.Go(func() {
				defer func() { <-slots }()
				d.closeFolder(rt, at[i], w)
			})
		}
		wg.Wait()
	}()
	return true
}

// closeFolder gives the folder at name the rights of w if no upload waits below it.
func (d *Drainer) closeFolder(rt drainRoute, name string, w metadata.FolderRights) {
	if pin.IsOffline() || (!rt.active() && !pin.FUSEIdentityOK()) {
		return
	}
	if d.onDirAdmission != nil {
		op := d.onDirAdmission(name) // no chmod, rename or delete of the folder meanwhile
		if op == nil {
			return
		}
		defer op.finish(nil)
	}
	store := d.ns.store
	if now, ok := store.WaitingFolderRights(w.Inode); !ok || now != w {
		return
	}
	if _, pending := d.spool.pendingDir(name); pending {
		return // the folder itself is not on the volume yet
	}
	if waits, err := d.spool.meta.UploadWaitsBelow(name); err != nil || waits {
		return
	}
	row := store.LookupByPath(name)
	inode, now, change, err := d.folderOnVolume(rt, name)
	switch {
	case errors.Is(err, os.ErrNotExist) && row == nil, err == nil && (!now.IsDir() || inode != w.Inode && !syntheticInode(w.Inode)):
		d.endFolderRights(w) // it was deleted, or the name has another folder now
		return
	case err == nil && now.Perm() != w.Open:
		jmlog.Info("a teammate changed the rights of a folder while its uploads ran; they stay", "path", name,
			"rights", now.Perm().String(), "ours", w.Mode.String())
		d.showFolderRights(name, w, now.Perm())
		return
	case err == nil:
		store.NoteOwnAttrChange(name)
		err = change(w.Mode)
	}
	if err == nil {
		d.showFolderRights(name, w, w.Mode)
		return
	}
	failures := d.rightsRetry.failed(int64(w.Inode))
	definite := errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.ENOTSUP)
	if !definite || failures < giveUpFolderRights {
		jmlog.Info("a folder did not get its rights after the uploads yet; will retry", "path", name, "error", err.Error())
		return
	}
	jmlog.Warn("a folder did not get its rights after the uploads; it stays writable on the server", "path", name,
		"wanted", w.Mode.String(), "error", err.Error())
	d.showFolderRights(name, w, w.Open)
}

// showFolderRights ends the wish w: the volume has perm now. The row gets a new
// version, so that an answer from before the change is not taken for a later one.
func (d *Drainer) showFolderRights(name string, w metadata.FolderRights, perm os.FileMode) {
	if err := d.ns.store.UpdateMode(name, perm); err != nil {
		jmlog.Info("the rights of a folder are on the server, not in the list yet", "path", name, "error", err.Error())
		return // the next round finds them there
	}
	d.endFolderRights(w)
}

func (d *Drainer) endFolderRights(w metadata.FolderRights) {
	d.rightsRetry.clear(int64(w.Inode))
	if err := d.ns.store.DropFolderRights(w.Inode); err != nil {
		jmlog.Info("the rights that waited for a folder are done, but still in the list", "path", w.Path, "error", err.Error())
	}
	d.wakeNonBlocking() // the folder above may be next
}

// folderOnVolume looks at what has the name on the volume. change gives it new
// rights: over the engine by its number, so that each part of the path is asked for
// once. Nobody waits for this, so it has the long limit: far away, each part of the
// path is a round trip, and the limit for a client's call was over before the end.
func (d *Drainer) folderOnVolume(rt drainRoute, name string) (inode uint64, mode os.FileMode, change func(os.FileMode) error, err error) {
	if !rt.active() {
		full := filepath.Join(d.fuseRoot, name)
		fi, err := os.Lstat(full)
		if err != nil {
			return 0, 0, nil, err
		}
		return testOpenedInode(full, fi), fi.Mode(), func(mode os.FileMode) error { return chmodNoFollow(full, uint32(mode), nil) }, nil
	}
	ctx, cancel := foregroundCtx()
	defer cancel()
	a, ref, err := d.ns.metaResolve(ctx, rt.me, name, false)
	return a.Ino, a.Mode, func(mode os.FileMode) error {
		ctx, cancel := foregroundCtx()
		defer cancel()
		_, err := rt.we.SetAttr(ctx, ref, EngineSetAttr{Set: wire.SetAttrMode, Mode: uint16(mode.Perm())})
		return err
	}, err
}
