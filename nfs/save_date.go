package nfs

import (
	"context"
	"errors"
	"os"
	"path"
	"strings"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/metrics"
)

// ONE DATE PER SAVE.
//
// An application keeps the date of a file it saved, to the nanosecond, and says
// "changed by another application" when it finds another one. So a save has one
// date from the answer to its WRITE on: while it waits, through the upload,
// after the next look at the server, after a restart and on other clients. Only
// a write or an application that sets a date moves it.
//
// The date of a waiting save is the one of its local copy, read back after each
// write. The copy keeps it across a restart, and the upload gives exactly it to
// the server's file. An in-place write has the date JuiceFS gave it
// (writeFile.operationDate). The mirror keeps both with their nanoseconds, and
// calls them known only when the server has them.

// ModTime is the date of the save.
func (e *SpoolEntry) ModTime() time.Time {
	if ns := e.date.Load(); ns != 0 {
		return time.Unix(0, ns)
	}
	return e.LastWrite()
}

// readDateLocked takes the date from the local copy, which was just written or
// cut. The caller holds e.mu, or e is not published yet.
func (e *SpoolEntry) readDateLocked() {
	if e.file != nil {
		if fi, err := e.file.Stat(); err == nil {
			e.date.Store(fi.ModTime().UnixNano())
			return
		}
	}
	e.date.Store(time.Now().UnixNano())
	e.keepDateLocked()
}

// keepDateLocked gives the local copy the date that the client saw, if
// something other than a write moved it (punching a hole does).
func (e *SpoolEntry) keepDateLocked() {
	ns := e.date.Load()
	if ns == 0 || e.file == nil {
		return
	}
	fi, err := e.file.Stat()
	if err == nil && fi.ModTime().UnixNano() == ns {
		return
	}
	if err == nil {
		err = replacementFDSetMtime(int(e.file.Fd()), ns)
	}
	if err != nil {
		jmlog.Warn("spool: the local copy did not take its date", "path", e.nfsPath, "error", err.Error())
	}
}

// restoreDate takes the date of a save from before the start.
func (e *SpoolEntry) restoreDate() {
	if fi, err := os.Lstat(e.spoolFile); err == nil {
		e.date.Store(fi.ModTime().UnixNano())
	}
}

// setDate gives the save the date an application chose. writingOnly: only while
// the save is open for writing, when no upload can run; done=false otherwise.
func (e *SpoolEntry) setDate(t time.Time, writingOnly bool) (done bool, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if writingOnly && (e.closed || e.shutdownSealed || e.file == nil) {
		return false, nil
	}
	if e.replacement != nil {
		// The accepted image is proven by its date too.
		jmlog.Info("the date of a save that replaces a file is not changed before its upload", "path", e.nfsPath)
		return true, nil
	}
	if e.file != nil {
		err = replacementFDSetMtime(int(e.file.Fd()), t.UnixNano())
	} else {
		err = os.Chtimes(e.spoolFile, t, t)
	}
	if err == nil {
		e.date.Store(t.UnixNano())
	}
	return true, err
}

// Chtimes applies the date of an NFS SETATTR (cp -p, ditto, Finder, touch). The
// access time is not kept. mtime is zero when only the access time is set.
func (jc *juiceChange) Chtimes(name string, _, mtime time.Time) error {
	h := jc.handler
	h.clearExclusiveCreate(name)
	if mtime.IsZero() {
		return nil
	}
	rel, err := writeRel(strings.TrimPrefix(name, "/"), false)
	if err != nil {
		return err
	}
	jfs := &juiceFS{handler: h, file: jc.file}
	if spool := h.spool.Load(); spool != nil {
		if save, ok := spool.LookupActive(rel); ok {
			if jc.file != 0 && save.Inode() != 0 {
				if err := jfs.checkHandle(rel, save.Inode()); err != nil {
					return err
				}
			}
			if done, err := save.setDate(mtime, true); done {
				return err
			}
		}
	}
	_, err = runNamespaceOperation(h, []string{rel}, func(op *namespaceOperation) (struct{}, error) {
		op.what = "set the date"
		if err := jfs.checkHandleName(rel); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, h.setDate(op, rel, mtime)
	}, nil)
	return err
}

// setDate runs while op owns rel, so no upload of rel ends meanwhile: one that
// already read the old date sees the new one at its end (Drainer.settleDate).
func (h *JuiceMountHandler) setDate(op *namespaceOperation, rel string, mtime time.Time) error {
	if spool := h.spool.Load(); spool != nil {
		if save, ok := spool.LookupActive(rel); ok {
			_, err := save.setDate(mtime, false)
			return err
		}
		if spool.HasPending(rel) || spool.ReadFault(rel) {
			return nil // a save that this Mac cannot read now
		}
	}
	row := h.store.LookupByPath(rel)
	if row == nil || row.IsDir || !row.Mode.IsRegular() || row.MtimeNsecKnown && row.NFSMtime().Equal(mtime) {
		return nil
	}
	me, we := h.writeRoute()
	if pin.IsOffline() || h.fusePath == "" && we == nil {
		jmlog.Info("offline: the date of an uploaded file stays as it is", "path", rel)
		return nil
	}
	// Marked first: the feed can bring the change before this returns.
	h.store.NoteOwnContent(rel, row.Size, mtime)
	var err error
	if we != nil {
		err = h.engineChtimes(me, we, rel, mtime)
	} else {
		start := time.Now()
		timer := time.NewTimer(mutationOpTimeout())
		wait, depth, ok := acquireFUSEGate(nfsLstatGate, timer)
		timer.Stop()
		if !ok {
			metrics.Default().ObserveFUSECall(metrics.FUSESrcForeground, metrics.FUSEOpChmod, metrics.FUSEGateNFSLstat,
				0, wait, time.Since(start), metrics.FUSEOutcomeGateTimeout)
			return errFUSETimeout
		}
		err = os.Chtimes(path.Join(h.fusePath, rel), mtime, mtime)
		<-nfsLstatGate
		metrics.Default().ObserveFUSECall(metrics.FUSESrcForeground, metrics.FUSEOpChmod, metrics.FUSEGateNFSLstat,
			depth, wait, time.Since(start), metrics.FUSEOutcomeOK)
	}
	if err = h.classifyBlipError(err); err != nil {
		if errors.Is(err, errFUSETimeout) || errors.Is(err, errBackendBlip) || errors.Is(err, context.DeadlineExceeded) {
			return err // the client sends it again
		}
		if errors.Is(err, syscall.ENOENT) && h.movedAway(row, 0) {
			return os.ErrNotExist // it has another name now (SettleHandle)
		}
		if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, os.ErrPermission) && !errors.Is(err, syscall.EROFS) && !errors.Is(err, syscall.ENOTSUP) {
			if isInfraUnavailable(err) {
				return errFUSETimeout
			}
			return err // not done
		}
		// As a mode that the server refuses (Chmod): the copy itself is right.
		jmlog.Warn("the server did not take the date of a file", "path", rel, "error", err.Error())
		return nil
	}
	op.mutated = true
	if err := h.store.SetOwnMtime(rel, row.Inode, mtime); err != nil {
		return err
	}
	h.sidecar.retag(rel, mtime.Unix(), row.Size)
	return nil
}

func (h *JuiceMountHandler) engineChtimes(me MetaEngine, we WriteEngine, rel string, mtime time.Time) error {
	ctx, cancel := foregroundCtx()
	defer cancel()
	_, ref, err := h.metaResolve(ctx, me, rel, true)
	if err != nil {
		return foregroundErr(err)
	}
	_, err = we.SetAttr(ctx, ref, EngineSetAttr{Set: wire.SetAttrAtime | wire.SetAttrMtime, Atime: mtime, Mtime: mtime})
	return foregroundErr(err)
}

func (f *engineEffectFile) SetMtime(ns int64) error {
	t := time.Unix(0, ns)
	return f.rt.setAttr(mutationOpTimeout(), f.ref, EngineSetAttr{Set: wire.SetAttrAtime | wire.SetAttrMtime, Atime: t, Mtime: t})
}

// waitingFileInfo is a save that waits for its upload, in a listing. row is the
// date of its mirror row: the listing's cookie verifier hashes dates, and one
// that moves with each WRITE would break a listing of several pages.
type waitingFileInfo struct {
	os.FileInfo
	row time.Time
}

// settleDate runs at the end of an upload, while the drainer owns the name: an
// application can have set the date after the upload read it.
func (d *Drainer) settleDate(p *pendingDrain) {
	e, ok := d.spool.index.Lookup(p.row.NFSPath)
	if !ok || e.ID() != p.row.ID {
		return
	}
	want := e.ModTime()
	if p.exact && want.Equal(p.mtime) || p.mtime.IsZero() {
		return
	}
	if owner := d.spool.Meta().Owner(); owner != nil {
		owner.NoteOwnContent(p.row.NFSPath, p.row.Size, want)
	}
	var err error
	switch {
	case p.fd != nil:
		err = replacementFDSetMtime(int(p.fd.Fd()), want.UnixNano())
	case p.engFD != nil:
		err = p.engFD.SetMtime(want.UnixNano())
	default:
		return
	}
	if err != nil {
		jmlog.Warn("drain: the server's file did not take the date of the save", "path", p.row.NFSPath, "error", err.Error())
		return
	}
	p.mtime, p.exact = want, true
}
