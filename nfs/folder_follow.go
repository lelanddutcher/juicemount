package nfs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A SAVE GOES WHERE ITS FOLDER IS.
//
// Ana copies files into "in", and Ben renames "in" to "out" on another Mac. The files that
// wait on Ana's Mac know their folder by its path and by its number on the server
// (metadata/save_folder.go). An upload looks at the folder of its file in any case, before
// it makes one that is missing. When that look finds no folder at the path, or one with
// another number, the server says where the folder is now:
//
//	it has another path     the save gets that path here, as if its program had renamed it,
//	                        and is then uploaded like any other one
//	it was deleted          the folder is made again, or the one with the old name is used:
//	                        the save must not be lost
//	no answer               the upload waits
//
// So a folder that did not move costs no question. The feed can bring the rename before
// the upload or after it, or during an hour without a link: the number is the same.
//
// A teammate's file that has the name in the renamed folder already stays: the upload
// finds it there, and the save goes beside it (save_beside.go).

const (
	// folderAnswerFor is how long an answer holds for the other files of a copy. The
	// upload looks at the folder that it was sent to, so an old answer does no harm.
	folderAnswerFor = 2 * time.Second
	// folderGoneFor is the same for a folder that was deleted.
	folderGoneFor    = 30 * time.Second
	folderAskTimeout = 10 * time.Second
	folderRetryWait  = 250 * time.Millisecond
)

// folderNonsenseFor is how long the server may have a folder and no path for it. A rename
// lasts a moment. After that the save goes by its name: it must not wait for good.
var folderNonsenseFor = time.Minute // tests make it short

// folderListWait bounds how long an upload waits until this Mac lists the folder under its
// new name.
var folderListWait = 10 * time.Second // tests make it short

var errFolderElsewhere = errors.New("the folder of the save is being renamed")

// folderPlaces remembers what the server said about folders that were not at their path.
type folderPlaces struct {
	mu   sync.Mutex // held during a question: the other files of a copy wait for one answer
	last map[uint64]folderAnswer

	// written has the open saves that went to a renamed folder, each with the folder by
	// which its program knows it: *SpoolEntry -> string.
	written sync.Map
}

type folderAnswer struct {
	place metadata.FolderPlace
	err   error
	at    time.Time
	first time.Time // when the server first said this
}

// whereIsFolder asks the server for the present path of folder. It is not at notAt.
func (d *Drainer) whereIsFolder(folder uint64, notAt string) (folderAnswer, error) {
	var rc *metadata.RedisClient
	if d.ns != nil {
		rc = d.ns.redisClient.Load()
	}
	if rc == nil {
		return folderAnswer{}, fs.ErrNotExist // nobody knows numbers: by the name, as before
	}
	p := &d.places
	p.mu.Lock()
	defer p.mu.Unlock()
	was, known := p.last[folder]
	if known {
		age := time.Since(was.at)
		switch {
		case was.err == nil && age < folderAnswerFor && was.place.Path != notAt,
			errors.Is(was.err, fs.ErrNotExist) && age < folderGoneFor,
			was.err != nil && age < folderRetryWait:
			return was, was.err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), folderAskTimeout)
	defer cancel()
	now := folderAnswer{first: time.Now()}
	now.place, now.err = rc.WhereIsFolder(ctx, folder)
	now.at = time.Now()
	if known && (was.err == nil) == (now.err == nil) && was.place.Path == now.place.Path {
		now.first = was.first
	}
	if errors.Is(now.err, metadata.ErrMirrorConflict) && now.at.Sub(now.first) > folderNonsenseFor {
		jmlog.Warn("drain: the server has no path for a folder; its saves go by the name", "was", notAt, "error", now.err.Error())
		now.err = fs.ErrNotExist
	} else if now.err == nil && now.place.Path != notAt {
		jmlog.Info("drain: a folder has another name on the server; the saves for it go there", "was", notAt, "now", now.place.Path)
	}
	if p.last == nil || len(p.last) > 1000 {
		p.last = make(map[uint64]folderAnswer)
	}
	p.last[folder] = now
	return now, now.err
}

// folderOf looks at the folder of name, whose number was folder when the save was
// accepted, or 0. there: a folder is at the path, and it is the right one as far as anybody
// knows. moved: the folder of the save has another path now. An error: nobody can say.
func (d *Drainer) folderOf(rt drainRoute, name string, folder uint64) (there bool, moved *folderAnswer, _ error) {
	dir := dirRelFromNFSPath(name)
	fi, err := d.nsStat(rt, dir, true)
	there = err == nil && fi.IsDir()
	if folder == 0 || dir == "" || there && statInode(fi) == folder {
		return there, nil, nil
	}
	if err != nil && !missing(err) && !errors.Is(err, syscall.ENOTDIR) {
		return false, nil, nil // as before: the next step fails with the same error
	}
	at, err := d.whereIsFolder(folder, dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return there, nil, nil
	case err != nil:
		return false, nil, fmt.Errorf("ask where the folder of %q is now: %w", name, err)
	case at.place.Path == dir:
		return false, nil, errFolderElsewhere // it came back between the two looks
	}
	return false, &at, nil
}

// uploadFollows moves the save of row when its folder has another path now. Then, or when
// the server does not say it, the row is in other hands and the result is true. stage is
// the complete upload of the save, or nil. The caller holds no lease of the name.
func (d *Drainer) uploadFollows(rt drainRoute, row *metadata.SpoolRow, stage *drainStage) (gone, there bool) {
	folder, err := d.spool.Meta().SaveFolder(row.ID)
	if err != nil {
		stage.discard()
		d.failTransient(row, err)
		return true, false
	}
	there, moved, err := d.folderOf(rt, row.NFSPath, folder)
	if err == nil && moved == nil {
		return false, there
	}
	var next int64
	if err == nil {
		next, err = d.followFolder(rt, savedAt{id: row.ID, name: row.NFSPath, file: row.SpoolFile,
			still: func() (bool, error) { return d.drainStillClaimed(row) }}, stage, folder, moved)
	}
	if err != nil {
		// It costs the save no attempt: the folder or its row here is on its way.
		stage.discard()
		jmlog.Debug("drain: a save waits for its renamed folder", "path", row.NFSPath, "error", err.Error())
		if err := d.spool.Meta().DeferReady(row.ID, time.Now().Add(folderRetryWait)); err != nil {
			jmlog.Warn("drain: put back an upload whose folder was renamed", "path", row.NFSPath, "error", err.Error())
		}
		d.scheduleDelayedWake(folderRetryWait)
		return true, false
	}
	if next == 0 {
		return true, false // removed or renamed here meanwhile
	}
	if claimed := d.claimRow(next); claimed != nil {
		d.besideNext.Store(row.ID, claimed) // drainOneRoute goes on with it
	}
	d.spool.SignalReady()
	return true, false
}

// listFolderAt brings the file list of this Mac to a renamed folder. An error: not yet.
func (h *JuiceMountHandler) listFolderAt(at *folderAnswer) error {
	if !h.redisClient.Load().ShowFolderAt(at.place) && time.Since(at.first) < folderListWait {
		return fmt.Errorf("this Mac does not list %q yet: %w", at.place.Path, errFolderElsewhere)
	}
	return nil
}

// savedAt is a save that waits here.
type savedAt struct {
	id         int64
	name, file string
	// still reports that the save is as it was. It is asked while the name is held.
	still func() (bool, error)
}

var errNameInUse = errors.New("the name is in use")

// followHook runs in the steps of followFolder. Test-only.
var followHook func(step, from, to string)

func followStep(step, from, to string) {
	if followHook != nil {
		followHook(step, from, to)
	}
}

// followFolder gives the save its path in the folder at place. It returns the row that the
// save has then, or 0 when the save has gone. An error: nothing has changed.
func (d *Drainer) followFolder(rt drainRoute, save savedAt, stage *drainStage, folder uint64, at *folderAnswer) (int64, error) {
	if err := d.ns.listFolderAt(at); err != nil {
		return 0, err
	}
	to := path.Join(at.place.Path, path.Base(save.name))
	if d.spool.HasPending(to) || d.spool.waitsForUpload(to) {
		return 0, fmt.Errorf("another save of this Mac waits at %q: %w", to, errNameInUse) // it goes first
	}
	op, ok := d.reserveBoth(save.name, to)
	if !ok {
		return 0, errNameInUse
	}
	var ended error
	defer func() {
		if op != nil {
			op.finish(ended)
		}
	}()
	followStep("held", save.name, to)
	if still, err := save.still(); err != nil || !still {
		return 0, err
	}
	base, epoch, err := d.spool.Meta().DrainBase(save.id)
	if err != nil {
		return 0, err
	}
	if projectOf(save.name) != projectOf(to) {
		epoch = 0 // as for a rename at this Mac (renameOver)
	}
	// The bytes are on the server already: the stage went along with its folder.
	var staged uint64
	if stage != nil && stage.replace == nil {
		staged = stage.ino
	}
	entry, moved, err := d.spool.moveAlong(save, to, folder, staged, epoch)
	if err != nil {
		return 0, err
	}
	followStep("moved", save.name, to)
	d.ns.store.FolderBehindStandIn(path.Dir(save.name)) // used a moment ago
	if entry != nil && entry.writing.Load() {
		d.places.written.LoadOrStore(entry, path.Dir(save.name))
	}
	d.stagesFollow(path.Dir(save.name), path.Dir(to))
	if stage != nil {
		stage.path = siblingOf(d.destOf(to), stage.path)
		if staged == 0 {
			stage.discard()
		} else if err := d.nsRename(rt, stage.path, d.destOf(to), wire.RenameFlagNoReplace); err != nil {
			// The next attempt finds the file at its name, or sends it again.
			jmlog.Info("drain: the uploaded file did not get its name in the renamed folder yet", "path", to, "error", err.Error())
			stage.discard()
		}
	}
	jmlog.Debug("drain: a save goes to the renamed folder", "was", save.name, "now", to)
	show := func() error { return d.ns.showFollowed(save.name, to, entry, base.Kind != metadata.SpoolBaseAbsent) }
	if op != nil {
		op.mutated = true
		op.settle = show
	}
	if ended = show(); ended != nil {
		jmlog.Info("drain: the names of a save that followed its folder are not settled yet", "path", to, "error", ended.Error())
	}
	return moved, nil
}

// writtenFrom reports that a program still writes a file which it made in the folder dir,
// and which is in the renamed folder already. Its next file can come to dir too.
func (d *Drainer) writtenFrom(dir string) (known bool) {
	d.places.written.Range(func(e, from any) bool {
		open := e.(*SpoolEntry).writing.Load()
		if !open {
			d.places.written.Delete(e)
			d.ns.store.FolderBehindStandIn(from.(string)) // counts from here
		}
		known = known || from == dir
		return true
	})
	return known
}

// moveAlong gives the save its new path in the queue, on this Mac only.
func (s *SpoolStore) moveAlong(save savedAt, to string, folder, staged, epoch uint64) (*SpoolEntry, int64, error) {
	s.lockAllShards()
	defer s.unlockAllShards()
	if s.hasPendingBoundContinuationUnder(save.name, to) {
		return nil, 0, &metadata.PendingSpoolContinuation{Cause: metadata.ErrSpoolContinuationConflict}
	}
	m, err := s.meta.SaveFollows(save.id, save.name, to, folder, staged, epoch)
	if err != nil {
		return nil, 0, err
	}
	return s.followMigration(m), m.NewID, nil
}

// listFollowed is for a start after the app died between the two halves of moveAlong and
// showFollowed: the queue has the save under its new path, and the file list has it under the
// former one, or nowhere. It returns the row that the save has then, nil when all is right.
// The handler asks the server about both names later (settleRenamedSaves).
func (s *SpoolStore) listFollowed(r *metadata.SpoolRow, listed *metadata.Entry) (*metadata.Entry, error) {
	from, err := s.meta.FollowedFrom(r.ID)
	if from == "" || err != nil {
		return nil, err
	}
	owner := s.meta.Owner()
	was := owner.LookupByPath(from)
	if was != nil && was.IsDir {
		was = nil
	}
	if was != nil && !s.waitsForUpload(from) {
		s.renamedMu.Lock()
		s.renamed = append(s.renamed, renamedSave{from: from, to: r.NFSPath})
		s.renamedMu.Unlock()
	}
	if listed != nil {
		return nil, nil
	}
	row := metadata.MakeEntry(r.NFSPath, false, r.Size, r.CreatedAt, metadata.NewSyntheticInode())
	if was != nil {
		row.Mtime = was.Mtime
	}
	row.LocalOnly = true
	return row, owner.Insert(row)
}

// showFollowed shows the save at its new path in the file list. A row that is there is the
// file that the save replaces, when the save was made over one: the folder took it along.
func (h *JuiceMountHandler) showFollowed(from, to string, entry *SpoolEntry, over bool) error {
	if row := h.store.LookupByPath(from); row != nil && !row.IsDir {
		if err := h.moveRowOver(from, to, over); err != nil {
			return err
		}
	} else if entry != nil && entry.Inode() == 0 {
		entry.inode.Store(h.nextSyntheticInode())
	}
	h.dropNameCaches(from)
	h.dropNameCaches(to)
	return h.settleName(to)
}

// frontWithFolder looks for the hidden file of a large save in the folder of the save,
// when that has another path now. The save itself can still be written.
func (d *Drainer) frontWithFolder(rt drainRoute, e *SpoolEntry, own string, ino uint64) (string, error) {
	folder, err := d.spool.meta.SaveFolder(e.ID())
	if err != nil || folder == 0 {
		return "", errors.Join(err, errFrontGone)
	}
	at, err := d.whereIsFolder(folder, "")
	if errors.Is(err, fs.ErrNotExist) {
		return "", errFrontGone
	} else if err != nil {
		return "", err
	}
	dir := d.destOf(at.place.Path)
	for _, name := range []string{filepath.Join(dir, filepath.Base(own)), filepath.Join(dir, path.Base(e.NFSPath()))} {
		st, err := d.nsLstatUnix(rt, name)
		if err == nil && uint64(st.Ino) == ino { //nolint:unconvert // int types differ on Darwin
			return name, nil
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) && !missing(err) {
			return "", err
		}
	}
	return "", errFrontGone
}

// uploadedElsewhere looks for the uploaded file of row, which is not at its path, by its
// number on the server. It returns the name that the file has when only a folder above it
// was renamed. "" is: the file was deleted, or has another name or length itself. Then
// somebody changed the file, and that decides nothing about this save.
func (d *Drainer) uploadedElsewhere(rt drainRoute, row *metadata.SpoolRow, result metadata.DrainCommitResult) (name string, st unix.Stat_t, _ error) {
	ino, ok := serverFileOf(result.BackingIdentity)
	if !ok || d.ns == nil {
		return "", st, nil
	}
	rc := d.ns.redisClient.Load()
	if rc == nil {
		return "", st, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), folderAskTimeout)
	defer cancel()
	place, err := rc.WhereIsFolder(ctx, ino)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, metadata.ErrMirrorConflict) {
		return "", st, nil
	} else if err != nil {
		return "", st, fmt.Errorf("ask where the uploaded file %q is now: %w", row.NFSPath, err)
	}
	if place.Path == row.NFSPath || path.Base(place.Path) != path.Base(row.NFSPath) {
		return "", st, nil
	}
	st, err = d.nsLstatUnix(rt, filepath.Join(d.fuseRoot, place.Path))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", st, err
	}
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Ino) != ino || st.Size != row.Size { //nolint:unconvert // int types differ on Darwin
		return "", st, nil
	}
	return place.Path, st, nil
}

// ---- folders and links that wait -----------------------------------------------------

// folderElsewhere: the folder that a new folder is in has another path now.
type folderElsewhere struct {
	to string
	at folderAnswer
}

func (e *folderElsewhere) Error() string {
	return "the folder that it is in is now at " + path.Dir(e.to)
}

// folderFollows returns a folderElsewhere when the new folder p must be made at another
// path. A new folder is made in the folder with a number (mkdirReserved), so nothing is
// asked while the list has that folder at its path. missing: the server has none there.
func (d *Drainer) folderFollows(p metadata.PendingDir, missing bool) error {
	dir := path.Dir(p.Path)
	if p.Folder == 0 || dir == "." || d.spool.pendingAncestor(p.Path) {
		return nil
	}
	if owner := d.spool.Meta().Owner(); owner != nil && !missing {
		if e := owner.LookupByPath(dir); e != nil && e.IsDir && e.Inode == p.Folder {
			return nil
		}
	}
	at, err := d.whereIsFolder(p.Folder, dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil // deleted: it is made again
	case err != nil:
		return err
	case at.place.Path == dir:
		return nil
	}
	return &folderElsewhere{path.Join(at.place.Path, path.Base(p.Path)), at}
}

// moveWaitingFolder gives the new folder p, with everything in it, its path in the renamed
// folder, as if a program had renamed it here. The caller holds no name: the list moves the
// renamed folder only when nobody holds one inside.
func (h *JuiceMountHandler) moveWaitingFolder(d *Drainer, p metadata.PendingDir, moved *folderElsewhere) error {
	if err := h.listFolderAt(&moved.at); err != nil {
		return err
	}
	to := moved.to
	there := h.store.LookupByPath(to)
	if there == nil {
		return (&juiceFS{handler: h}).Rename(p.Path, to)
	}
	if !there.IsDir || syntheticInode(there.Inode) {
		_, err := h.resolvePendingDirNameTaken(p.Path) // and it follows under that name
		return err
	}
	// A folder with this name is there: one of a teammate, or this one, whose answer was
	// lost. As without a rename, both are one folder, and what waits inside goes there.
	if err := d.spool.folderMade(p.Path, there.Inode); err != nil {
		return err
	}
	if err := d.spool.removePendingDir(p); err != nil {
		return err
	}
	return h.store.Delete(p.Path)
}

// folderMade tells everything that waits directly in dir the number of dir on the server.
func (s *SpoolStore) folderMade(dir string, inode uint64) error {
	s.dirs.mu.Lock()
	defer s.dirs.mu.Unlock()
	if err := s.meta.FolderMade(dir, inode); err != nil {
		return err
	}
	for at, p := range s.dirs.byPath {
		if path.Dir(at) == dir {
			p.Folder = inode
			s.dirs.byPath[at] = p
		}
	}
	return nil
}

// linkFollows gives a link that waits its path in the renamed folder.
func (d *Drainer) linkFollows(rt drainRoute, p metadata.PendingSymlink) (bool, error) {
	_, at, err := d.folderOf(rt, p.LinkPath, p.Folder)
	if at == nil || err != nil {
		return false, err
	}
	if err := d.ns.listFolderAt(at); err != nil {
		return false, err
	}
	to := path.Join(at.place.Path, path.Base(p.LinkPath))
	op, ok := d.reserveBoth(p.LinkPath, to)
	if !ok {
		return false, errNameInUse
	}
	if op != nil {
		defer op.finish(nil)
	}
	// The list first: after a stop between the two the link follows again. The renamed folder
	// can have taken the row along. Of a teammate's file with this name nothing changes: the
	// link then waits, as it does for any other name that is taken.
	if d.ns.store.LookupByPath(p.LinkPath) != nil {
		if d.ns.store.LookupByPath(to) == nil {
			err = d.ns.moveRow(p.LinkPath, to)
		} else {
			err = d.ns.store.Delete(p.LinkPath)
		}
		if err != nil {
			return false, err
		}
	}
	return true, d.spool.Meta().MovePendingSymlink(p.ID, to)
}

// ---- programs that know the old name -------------------------------------------------

// FollowedName implements internal/nfs.NameFollower. A stand-in folder holds the old name
// while a program here still works there (metadata/saved_names.go). What it asks for by
// that name, and what is not in the stand-in any more, is in the renamed folder.
func (jfs *juiceFS) FollowedName(name string) string {
	store := jfs.handler.store
	folder := store.FolderBehindStandIn(path.Dir(name))
	if folder == 0 {
		return ""
	}
	dir := store.LookupByInode(folder)
	if dir == nil || !dir.IsDir || dir.Inode != folder {
		return ""
	}
	to := path.Join(dir.Path, path.Base(name))
	if _, found := jfs.StatCacheOnly(to); !found {
		return ""
	}
	return to
}
