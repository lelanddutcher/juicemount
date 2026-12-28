package nfs

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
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
	// Carry the first timestamp only across consecutive answers of the same kind so
	// unrelated transient lookup errors never consume the missing-name grace window.
	sameErr := (was.err == nil) == (now.err == nil) &&
		errors.Is(was.err, metadata.ErrMirrorConflict) == errors.Is(now.err, metadata.ErrMirrorConflict) &&
		errors.Is(was.err, fs.ErrNotExist) == errors.Is(now.err, fs.ErrNotExist)
	if known && sameErr && was.place.Path == now.place.Path {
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

// movedFolder describes where a save's folder lives now. When the immediate parent
// folder itself was deleted beneath a surviving renamed ancestor, at holds the server
// answer for that surviving ancestor, dir holds the full target directory path including
// the deleted suffix, folder is 0 so only the deleted suffix is recreated there, and
// ancestors retains the surviving ancestor inodes followed by 0s for the deleted suffix.
type movedFolder struct {
	at        folderAnswer
	dir       string
	folder    uint64
	ancestors []uint64
}

func hasAnyInode(inos []uint64) bool {
	for _, n := range inos {
		if n != 0 {
			return true
		}
	}
	return false
}

// ancestorMoved walks upward from dir to find its nearest surviving ancestor using the
// durably persisted ancestor inode chain (falling back to the mirror only for legacy rows
// that predate folder_ancestors). When skipSelf is true, the immediate directory dir was
// already confirmed deleted and the walk starts at its parent.
func (d *Drainer) ancestorMoved(rt drainRoute, dir string, ancestors []uint64, skipSelf bool) (*movedFolder, error) {
	if dir == "" || dir == "." || dir == "/" {
		return nil, nil
	}
	parts := strings.Split(strings.Trim(dir, "/"), "/")
	if len(ancestors) == len(parts) {
		start := len(parts) - 1
		if skipSelf {
			start--
		}
		for i := start; i >= 0; i-- {
			ancIno := ancestors[i]
			if ancIno == 0 {
				continue
			}
			anc := strings.Join(parts[:i+1], "/")
			fi, err := d.nsStat(rt, anc, true)
			if err == nil && fi.IsDir() && statInode(fi) == ancIno {
				return nil, nil // nearest surviving ancestor did not move
			}
			if err != nil && !missing(err) && !errors.Is(err, syscall.ENOTDIR) {
				return nil, nil
			}
			at, err := d.whereIsFolder(ancIno, anc)
			switch {
			case errors.Is(err, fs.ErrNotExist):
				continue // this ancestor was deleted too; check higher up
			case err != nil:
				return nil, fmt.Errorf("ask where ancestor folder %q of %q is now: %w", anc, dir, err)
			case at.place.Path == anc:
				return nil, errFolderElsewhere
			}
			targetDir := at.place.Path
			targetFolder := ancIno
			targetAnc := at.place.AncestorInodes()
			if i+1 < len(parts) {
				suffix := strings.Join(parts[i+1:], "/")
				targetDir = path.Join(at.place.Path, suffix)
				targetFolder = 0
				targetAnc = append(targetAnc, make([]uint64, len(parts)-(i+1))...)
			}
			return &movedFolder{at: at, dir: targetDir, folder: targetFolder, ancestors: targetAnc}, nil
		}
		return nil, nil
	}
	if !skipSelf || d.ns == nil || d.ns.store == nil {
		return nil, nil
	}
	for anc := path.Dir(dir); anc != "." && anc != "" && anc != "/"; anc = path.Dir(anc) {
		ancIno := d.ns.store.FolderNumberQuiet(anc)
		if ancIno == 0 {
			continue
		}
		fi, err := d.nsStat(rt, anc, true)
		if err == nil && fi.IsDir() && statInode(fi) == ancIno {
			return nil, nil // nearest surviving ancestor did not move
		}
		if err != nil && !missing(err) && !errors.Is(err, syscall.ENOTDIR) {
			return nil, nil
		}
		at, err := d.whereIsFolder(ancIno, anc)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			continue // this ancestor was deleted too; check higher up
		case err != nil:
			return nil, fmt.Errorf("ask where ancestor folder %q of %q is now: %w", anc, dir, err)
		case at.place.Path == anc:
			return nil, errFolderElsewhere
		}
		suffix := dir[len(anc)+1:]
		suffixCount := strings.Count(suffix, "/") + 1
		targetAnc := append(at.place.AncestorInodes(), make([]uint64, suffixCount)...)
		return &movedFolder{at: at, dir: path.Join(at.place.Path, suffix), folder: 0, ancestors: targetAnc}, nil
	}
	return nil, nil
}

// folderOf looks at the folder of name, whose number was folder (and ancestor chain
// ancestors) when the save was accepted, or 0. there: a folder is at the path, and it is
// the right one as far as anybody knows. moved: the folder of the save (or its nearest
// surviving ancestor) has another path now. An error: nobody can say.
func (d *Drainer) folderOf(rt drainRoute, name string, folder uint64, ancestors []uint64) (there bool, moved *movedFolder, _ error) {
	dir := dirRelFromNFSPath(name)
	fi, err := d.nsStat(rt, dir, true)
	there = err == nil && fi.IsDir()
	if dir == "" {
		return there, nil, nil
	}
	if folder == 0 {
		if !hasAnyInode(ancestors) {
			return there, nil, nil
		}
		anc, ancErr := d.ancestorMoved(rt, dir, ancestors, false)
		if ancErr != nil {
			return false, nil, ancErr
		}
		if anc != nil {
			return false, anc, nil
		}
		return there, nil, nil
	}
	if there && statInode(fi) == folder {
		return true, nil, nil
	}
	if err != nil && !missing(err) && !errors.Is(err, syscall.ENOTDIR) {
		return false, nil, nil // as before: the next step fails with the same error
	}
	at, err := d.whereIsFolder(folder, dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		anc, ancErr := d.ancestorMoved(rt, dir, ancestors, true)
		if ancErr != nil {
			return false, nil, ancErr
		}
		if anc != nil {
			return false, anc, nil
		}
		return there, nil, nil
	case err != nil:
		return false, nil, fmt.Errorf("ask where the folder of %q is now: %w", name, err)
	case at.place.Path == dir:
		return false, nil, errFolderElsewhere // it came back between the two looks
	}
	return false, &movedFolder{at: at, dir: at.place.Path, folder: folder, ancestors: at.place.AncestorInodes()}, nil
}

// uploadFollows moves the save of row when its folder has another path now. Then, or when
// the server does not say it, the row is in other hands and the result is true. stage is
// the complete upload of the save, or nil. The caller holds no lease of the name.
func (d *Drainer) uploadFollows(rt drainRoute, row *metadata.SpoolRow, stage *drainStage) (gone, there bool) {
	folder, ancestors, err := d.spool.Meta().SaveFolderRef(row.ID)
	if err != nil {
		stage.discard()
		d.failTransient(row, err)
		return true, false
	}
	if folder == 0 && !hasAnyInode(ancestors) {
		// SaveFolderRef returns 0/nil when the row was already rotated, renamed, or canceled;
		// stop here so a stale worker never uploads a row that is no longer claimed.
		if still, serr := d.drainStillClaimed(row); serr == nil && !still {
			stage.discard()
			return true, false
		}
	}
	there, moved, err := d.folderOf(rt, row.NFSPath, folder, ancestors)
	if err == nil && moved == nil {
		return false, there
	}
	var next int64
	if err == nil {
		next, err = d.followFolder(rt, savedAt{id: row.ID, name: row.NFSPath, file: row.SpoolFile,
			still: func() (bool, error) { return d.drainStillClaimed(row) }}, stage, moved)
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
	d.wakeNonBlocking()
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

// listFoldersAt brings the file list of this Mac to all folders in answers without
// letting swapped folders overwrite each other in the mirror.
func (h *JuiceMountHandler) listFoldersAt(answers []folderAnswer) error {
	if len(answers) == 0 {
		return nil
	}
	places := make([]metadata.FolderPlace, len(answers))
	earliest := answers[0].first
	for i, a := range answers {
		places[i] = a.place
		if a.first.Before(earliest) {
			earliest = a.first
		}
	}
	if !h.redisClient.Load().ShowFoldersAt(places) && time.Since(earliest) < folderListWait {
		return fmt.Errorf("this Mac does not list rotated folders yet: %w", errFolderElsewhere)
	}
	return nil
}

type cycleStep struct {
	id        int64
	from      string
	to        string
	folder    uint64
	ancestors []uint64
	at        folderAnswer
}

// detectFollowCycle checks whether save's destination is occupied by another waiting save
// that is itself blocked in a rename cycle back to save.name (e.g. swapped folders in <-> out).
// Cycle closure is detected with a visited set rather than an artificial fixed ceiling.
func (d *Drainer) detectFollowCycle(rt drainRoute, save savedAt, first *movedFolder) ([]cycleStep, error) {
	firstTo := path.Join(first.dir, path.Base(save.name))
	steps := []cycleStep{{id: save.id, from: save.name, to: firstTo, folder: first.folder, ancestors: first.ancestors, at: first.at}}
	seen := map[string]bool{save.name: true}
	cur := firstTo
	for !seen[cur] {
		seen[cur] = true
		row, err := d.spool.Meta().LookupByPath(cur)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		nextFolder, nextAnc, err := d.spool.Meta().SaveFolderRef(row.ID)
		if err != nil {
			return nil, err
		}
		if nextFolder == 0 && !hasAnyInode(nextAnc) {
			return nil, nil
		}
		_, nextMoved, err := d.folderOf(rt, row.NFSPath, nextFolder, nextAnc)
		if err != nil {
			return nil, err
		}
		if nextMoved == nil {
			return nil, nil
		}
		nextTo := path.Join(nextMoved.dir, path.Base(row.NFSPath))
		steps = append(steps, cycleStep{id: row.ID, from: row.NFSPath, to: nextTo, folder: nextMoved.folder, ancestors: nextMoved.ancestors, at: nextMoved.at})
		if nextTo == save.name {
			return steps, nil
		}
		if seen[nextTo] {
			return nil, nil
		}
		cur = nextTo
	}
	return nil, nil
}

// reserveMany takes the namespace lease of all paths atomically.
func (d *Drainer) reserveMany(paths []string) (*namespaceOperation, bool) {
	if d.onDrainAdmission == nil {
		return nil, true
	}
	if d.ns == nil {
		op := d.onDrainAdmission(paths[0])
		return op, op != nil
	}
	op := d.ns.namespace.begin(paths)
	if op != nil {
		op.what = "folder follow cycle"
	}
	return op, op != nil
}

// followFolderCycle rotates a cycle of queued saves atomically while preserving each save's
// original folder number.
func (d *Drainer) followFolderCycle(rt drainRoute, save savedAt, stage *drainStage, steps []cycleStep) (int64, error) {
	answers := make([]folderAnswer, len(steps))
	paths := make([]string, len(steps))
	fromDirs := make([]string, len(steps))
	for i, s := range steps {
		answers[i] = s.at
		paths[i] = s.from
		fromDirs[i] = path.Dir(s.from)
	}
	if err := d.ns.listFoldersAt(answers); err != nil {
		return 0, err
	}
	op, ok := d.reserveMany(paths)
	if !ok {
		return 0, errNameInUse
	}
	var ended error
	defer func() {
		if op != nil {
			op.finish(ended)
		}
	}()
	if still, err := save.still(); err != nil || !still {
		return 0, err
	}
	moves := make([]metadata.FollowedSaveMove, len(steps))
	for i, s := range steps {
		_, epoch, err := d.spool.Meta().DrainBase(s.id)
		if err != nil {
			return 0, err
		}
		if projectOf(s.from) != projectOf(s.to) {
			epoch = 0
		}
		moves[i] = metadata.FollowedSaveMove{
			ID:        s.id,
			From:      s.from,
			To:        s.to,
			Folder:    s.folder,
			Ancestors: s.ancestors,
			Epoch:     epoch,
		}
	}
	stage.discard()
	endFollow := d.beginStageFollow(fromDirs...)
	defer endFollow()
	entries, migs, err := d.spool.rotateAlong(moves)
	if err != nil {
		return 0, err
	}
	for i, m := range migs {
		d.ns.store.TouchStandIn(path.Dir(m.OldPath))
		if entries[i] != nil && entries[i].writing.Load() {
			d.places.written.LoadOrStore(entries[i], path.Dir(m.OldPath))
		}
		d.stagesFollow(path.Dir(m.OldPath), path.Dir(m.NewPath))
		jmlog.Debug("drain: a save rotates with its renamed folder", "was", m.OldPath, "now", m.NewPath)
	}
	followStep("before-show-cycle", migs[0].OldPath, migs[0].NewPath)
	show := func() error { return d.ns.showFollowedCycle(migs, entries) }
	if op != nil {
		op.mutated = true
		op.settle = show
	}
	if ended = show(); ended != nil {
		jmlog.Info("drain: the names of rotated saves are not settled yet", "path", migs[0].NewPath, "error", ended.Error())
	}
	return migs[0].NewID, nil
}

// followFolder gives the save its path in the folder at moved. It returns the row that the
// save has then, or 0 when the save has gone. An error: nothing has changed.
func (d *Drainer) followFolder(rt drainRoute, save savedAt, stage *drainStage, moved *movedFolder) (int64, error) {
	to := path.Join(moved.dir, path.Base(save.name))
	if d.spool.HasPending(to) || d.spool.waitsForUpload(to) {
		cycle, err := d.detectFollowCycle(rt, save, moved)
		if err != nil {
			return 0, err
		}
		if len(cycle) >= 2 {
			return d.followFolderCycle(rt, save, stage, cycle)
		}
		return 0, fmt.Errorf("another save of this Mac waits at %q: %w", to, errNameInUse) // it goes first
	}
	if err := d.ns.listFolderAt(&moved.at); err != nil {
		return 0, err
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
	if stage != nil && stage.replace == nil && moved.folder != 0 {
		staged = stage.ino
	}
	endFollow := d.beginStageFollow(path.Dir(save.name))
	defer endFollow()
	entry, nextID, err := d.spool.moveAlong(save, to, moved.folder, staged, epoch, moved.ancestors)
	if err != nil {
		return 0, err
	}
	followStep("moved", save.name, to)
	d.ns.store.TouchStandIn(path.Dir(save.name)) // used a moment ago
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
	return nextID, nil
}

// writtenFrom reports that a program still writes a file which it made in the folder dir,
// and which is in the renamed folder already. Its next file can come to dir too.
func (d *Drainer) writtenFrom(dir string) (known bool) {
	d.places.written.Range(func(e, from any) bool {
		open := e.(*SpoolEntry).writing.Load()
		if !open {
			d.places.written.Delete(e)
			d.ns.store.TouchStandIn(from.(string)) // counts from here
		}
		known = known || from == dir
		return true
	})
	return known
}

// rotateAlong atomically rotates a cycle of saves in SQLite and the in-memory spool index.
func (s *SpoolStore) rotateAlong(moves []metadata.FollowedSaveMove) ([]*SpoolEntry, []metadata.SpoolPathMigration, error) {
	s.lockAllShards()
	defer s.unlockAllShards()
	for _, mv := range moves {
		if s.hasPendingBoundContinuationUnder(mv.From, mv.To) {
			return nil, nil, &metadata.PendingSpoolContinuation{Cause: metadata.ErrSpoolContinuationConflict}
		}
	}
	migs, err := s.meta.RotateFollowedSaves(moves)
	if err != nil {
		return nil, nil, err
	}
	return s.rotateFollowMigrations(migs), migs, nil
}

func (s *SpoolStore) rotateFollowMigrations(migs []metadata.SpoolPathMigration) []*SpoolEntry {
	entries := make([]*SpoolEntry, len(migs))
	rot := make([]spoolIndexRotate, 0, len(migs))
	for i, m := range migs {
		s.clearReadFault(m.OldPath, m.OldID)
		s.clearReadFault(m.NewPath, m.NewID)
		if e, ok := s.index.Lookup(m.OldPath); ok && e.ID() == m.OldID {
			entries[i] = e
		}
	}
	// Adopt the new path/ID on each entry BEFORE mutating the index so acquiring an
	// entry mutex can never leave a partial gap in s.index.
	for i, m := range migs {
		e := entries[i]
		if e == nil {
			continue
		}
		e.adoptRename(m.NewPath, m.NewID)
		drop := false
		if row, gerr := s.meta.Get(m.NewID); gerr == nil && row != nil &&
			(row.DrainState == metadata.DrainDone || row.DrainState == metadata.DrainFailed) {
			drop = true
		}
		rot = append(rot, spoolIndexRotate{
			oldPath: m.OldPath,
			newPath: m.NewPath,
			entry:   e,
			drop:    drop,
		})
	}
	s.index.Rotate(rot)
	return entries
}

// rotatePendingSubtrees atomically rotates a cycle of pending directory subtrees in SQLite,
// the in-memory pending directory map, and the in-memory spool index.
func (s *SpoolStore) rotatePendingSubtrees(moves []metadata.FollowedDirMove) ([]*SpoolEntry, []metadata.SpoolPathMigration, error) {
	s.lockAllShards()
	defer s.unlockAllShards()
	for _, mv := range moves {
		if s.hasPendingBoundContinuationUnder(mv.From, mv.To) {
			return nil, nil, &metadata.PendingSpoolContinuation{Cause: metadata.ErrSpoolContinuationConflict}
		}
	}
	migs, updatedDirs, err := s.meta.RotatePendingSubtrees(moves)
	if err != nil {
		return nil, nil, err
	}
	s.dirs.mu.Lock()
	if s.dirs.byPath != nil {
		for d := range s.dirs.byPath {
			for _, mv := range moves {
				if metadata.PathAtOrUnder(d, mv.From) {
					delete(s.dirs.byPath, d)
					break
				}
			}
		}
		for _, p := range updatedDirs {
			s.dirs.byPath[p.Path] = p
		}
	}
	s.dirs.mu.Unlock()
	return s.rotateFollowMigrations(migs), migs, nil
}

// moveAlong gives the save its new path in the queue, on this Mac only.
func (s *SpoolStore) moveAlong(save savedAt, to string, folder, staged, epoch uint64, ancestors []uint64) (*SpoolEntry, int64, error) {
	s.lockAllShards()
	defer s.unlockAllShards()
	if s.hasPendingBoundContinuationUnder(save.name, to) {
		return nil, 0, &metadata.PendingSpoolContinuation{Cause: metadata.ErrSpoolContinuationConflict}
	}
	m, err := s.meta.SaveFollows(save.id, save.name, to, folder, staged, epoch, ancestors...)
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

// showFollowedCycle rotates mirror rows for a cyclic folder follow atomically in a single
// metadata transaction so no temporary visible row ever exists on disk or in memory.
func (h *JuiceMountHandler) showFollowedCycle(migs []metadata.SpoolPathMigration, entries []*SpoolEntry) error {
	moves := make([]metadata.MirrorRotateMove, 0, len(migs))
	for i, m := range migs {
		if row := h.store.LookupByPath(m.OldPath); row != nil && !row.IsDir {
			moves = append(moves, metadata.MirrorRotateMove{OldPath: m.OldPath, NewPath: m.NewPath})
		} else if entries[i] != nil && entries[i].Inode() == 0 {
			entries[i].inode.Store(h.nextSyntheticInode())
		}
	}
	if len(moves) > 0 {
		if _, err := h.store.RotateSubtrees(moves); err != nil {
			return err
		}
	}
	var err error
	for _, m := range migs {
		h.dropNameCaches(m.OldPath)
		h.dropNameCaches(m.NewPath)
		err = errors.Join(err, h.settleName(m.NewPath))
	}
	return err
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
// was renamed (verifying the destination parent folder inode matches the save's folder).
// "" is: the file was deleted, moved to a different folder, or has another name or length.
func (d *Drainer) uploadedElsewhere(rt drainRoute, row *metadata.SpoolRow, result metadata.DrainCommitResult) (name string, st unix.Stat_t, _ error) {
	ino, ok := serverFileOf(result.BackingIdentity)
	if !ok || d.ns == nil {
		return "", st, nil
	}
	folder, err := d.spool.Meta().SaveFolder(row.ID)
	if err != nil {
		return "", st, err
	}
	if folder == 0 {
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
	parentDir := dirRelFromNFSPath(place.Path)
	if parentDir == "" {
		return "", st, nil
	}
	parentFi, err := d.nsStat(rt, parentDir, true)
	if err != nil && !missing(err) {
		return "", st, err
	}
	if err != nil || !parentFi.IsDir() || statInode(parentFi) != folder {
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
	to        string
	at        folderAnswer
	folder    uint64
	ancestors []uint64
}

func (e *folderElsewhere) Error() string {
	return "the folder that it is in is now at " + path.Dir(e.to)
}

// folderFollows returns a folderElsewhere when the new folder p must be made at another
// path. A new folder is made in the folder with a number (mkdirReserved), so nothing is
// asked while the list has that folder at its path. missing: the server has none there
// (or has a different folder inode there).
func (d *Drainer) folderFollows(rt drainRoute, p metadata.PendingDir, missing bool) error {
	dir := path.Dir(p.Path)
	if (p.Folder == 0 && !hasAnyInode(p.Ancestors)) || dir == "." || d.spool.pendingAncestor(p.Path) {
		return nil
	}
	if p.Folder == 0 {
		anc, ancErr := d.ancestorMoved(rt, dir, p.Ancestors, false)
		if ancErr != nil {
			return ancErr
		}
		if anc != nil {
			return &folderElsewhere{to: path.Join(anc.dir, path.Base(p.Path)), at: anc.at, folder: anc.folder, ancestors: anc.ancestors}
		}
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
		anc, ancErr := d.ancestorMoved(rt, dir, p.Ancestors, true)
		if ancErr != nil {
			return ancErr
		}
		if anc != nil {
			return &folderElsewhere{to: path.Join(anc.dir, path.Base(p.Path)), at: anc.at, folder: anc.folder, ancestors: anc.ancestors}
		}
		return nil // deleted: it is made again
	case err != nil:
		return err
	case at.place.Path == dir:
		return nil
	}
	return &folderElsewhere{to: path.Join(at.place.Path, path.Base(p.Path)), at: at, folder: p.Folder, ancestors: at.place.AncestorInodes()}
}

type pendingDirCycleStep struct {
	p         metadata.PendingDir
	to        string
	folder    uint64
	ancestors []uint64
	at        folderAnswer
}

// detectPendingDirCycle checks whether p's target path is occupied by another pending
// directory participating in a rename cycle back to p.Path.
func (d *Drainer) detectPendingDirCycle(rt drainRoute, p metadata.PendingDir, first *folderElsewhere) ([]pendingDirCycleStep, bool, error) {
	steps := []pendingDirCycleStep{{p: p, to: first.to, folder: first.folder, ancestors: first.ancestors, at: first.at}}
	seen := map[string]bool{p.Path: true}
	cur := first.to
	targetMoves := false
	for !seen[cur] {
		seen[cur] = true
		other, ok := d.spool.pendingDir(cur)
		if !ok {
			return nil, targetMoves, nil
		}
		err := d.folderFollows(rt, other, true)
		if err == nil {
			return nil, targetMoves, nil
		}
		var nextMoved *folderElsewhere
		if !errors.As(err, &nextMoved) {
			return nil, false, err
		}
		targetMoves = true
		steps = append(steps, pendingDirCycleStep{p: other, to: nextMoved.to, folder: nextMoved.folder, ancestors: nextMoved.ancestors, at: nextMoved.at})
		if nextMoved.to == p.Path {
			return steps, true, nil
		}
		if seen[nextMoved.to] {
			return nil, true, nil
		}
		cur = nextMoved.to
	}
	return nil, targetMoves, nil
}

// rotateWaitingFolders atomically rotates a cycle of pending directory subtrees (pending
// dirs, pending symlinks, active spool entries, and mirror subtrees) without assigning
// conflict names or creating temporary mirror rows.
func (h *JuiceMountHandler) rotateWaitingFolders(d *Drainer, steps []pendingDirCycleStep) error {
	answers := make([]folderAnswer, len(steps))
	paths := make([]string, len(steps))
	fromDirs := make([]string, len(steps))
	for i, s := range steps {
		answers[i] = s.at
		paths[i] = s.p.Path
		fromDirs[i] = path.Dir(s.p.Path)
	}
	if err := h.listFoldersAt(answers); err != nil {
		return err
	}
	op, ok := d.reserveMany(paths)
	if !ok {
		return errNameInUse
	}
	var ended error
	defer func() {
		if op != nil {
			op.finish(ended)
		}
	}()
	moves := make([]metadata.FollowedDirMove, len(steps))
	mirrorMoves := make([]metadata.MirrorRotateMove, len(steps))
	for i, s := range steps {
		cur, ok := d.spool.pendingDir(s.p.Path)
		if !ok || cur.ID != s.p.ID {
			return errNameInUse
		}
		moves[i] = metadata.FollowedDirMove{
			ID:        s.p.ID,
			From:      s.p.Path,
			To:        s.to,
			Folder:    s.folder,
			Ancestors: s.ancestors,
		}
		mirrorMoves[i] = metadata.MirrorRotateMove{
			OldPath:        s.p.Path,
			NewPath:        s.to,
			IncludeSubtree: true,
		}
	}
	endFollow := d.beginStageFollow(fromDirs...)
	defer endFollow()
	entries, migs, err := d.spool.rotatePendingSubtrees(moves)
	if err != nil {
		return err
	}
	if _, err := h.store.RotateSubtrees(mirrorMoves); err != nil {
		return err
	}
	if op != nil {
		op.mutated = true
	}
	for i, m := range migs {
		h.store.TouchStandIn(path.Dir(m.OldPath))
		if entries[i] != nil && entries[i].writing.Load() {
			d.places.written.LoadOrStore(entries[i], path.Dir(m.OldPath))
		}
		d.stagesFollow(path.Dir(m.OldPath), path.Dir(m.NewPath))
		h.dropNameCaches(m.OldPath)
		h.dropNameCaches(m.NewPath)
	}
	for _, s := range steps {
		h.store.TouchStandIn(path.Dir(s.p.Path))
		d.stagesFollow(path.Dir(s.p.Path), path.Dir(s.to))
		h.dropNameCaches(s.p.Path)
		h.dropNameCaches(s.to)
	}
	return nil
}

// moveWaitingFolder gives the new folder p, with everything in it, its path in the renamed
// folder, as if a program had renamed it here. The caller holds no name: the list moves the
// renamed folder only when nobody holds one inside.
func (h *JuiceMountHandler) moveWaitingFolder(d *Drainer, p metadata.PendingDir, moved *folderElsewhere) error {
	rt := d.nsRoute()
	to := moved.to
	if _, isPending := d.spool.pendingDir(to); isPending {
		cycle, targetMoves, err := d.detectPendingDirCycle(rt, p, moved)
		if err != nil {
			return err
		}
		if len(cycle) >= 2 {
			return h.rotateWaitingFolders(d, cycle)
		}
		if targetMoves {
			return errNameInUse // destination pending folder is moving out first
		}
	}
	if err := h.listFolderAt(&moved.at); err != nil {
		return err
	}
	there := h.store.LookupByPath(to)
	if there == nil {
		return (&juiceFS{handler: h}).Rename(p.Path, to)
	}
	if _, isPending := d.spool.pendingDir(to); isPending || !there.IsDir || syntheticInode(there.Inode) {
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
	anc := s.meta.FolderAncestorsOf(dir + "/x")
	if len(anc) > 0 {
		anc[len(anc)-1] = inode
	}
	for at, p := range s.dirs.byPath {
		if path.Dir(at) == dir {
			p.Folder = inode
			p.Ancestors = slices.Clone(anc)
			s.dirs.byPath[at] = p
		}
	}
	return nil
}

type linkCycleStep struct {
	p         metadata.PendingSymlink
	to        string
	folder    uint64
	ancestors []uint64
	at        folderAnswer
}

// detectLinkFollowCycle checks whether p's target path is occupied by another pending
// symlink participating in a rename cycle back to p.LinkPath.
func (d *Drainer) detectLinkFollowCycle(rt drainRoute, p metadata.PendingSymlink, first *movedFolder) ([]linkCycleStep, error) {
	firstTo := path.Join(first.dir, path.Base(p.LinkPath))
	steps := []linkCycleStep{{p: p, to: firstTo, folder: first.folder, ancestors: first.ancestors, at: first.at}}
	seen := map[string]bool{p.LinkPath: true}
	cur := firstTo
	for !seen[cur] {
		seen[cur] = true
		other, err := d.spool.Meta().LookupPendingSymlink(cur)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if other.Folder == 0 && !hasAnyInode(other.Ancestors) {
			return nil, nil
		}
		_, nextMoved, err := d.folderOf(rt, other.LinkPath, other.Folder, other.Ancestors)
		if err != nil {
			return nil, err
		}
		if nextMoved == nil {
			return nil, nil
		}
		nextTo := path.Join(nextMoved.dir, path.Base(other.LinkPath))
		steps = append(steps, linkCycleStep{p: other, to: nextTo, folder: nextMoved.folder, ancestors: nextMoved.ancestors, at: nextMoved.at})
		if nextTo == p.LinkPath {
			return steps, nil
		}
		if seen[nextTo] {
			return nil, nil
		}
		cur = nextTo
	}
	return nil, nil
}

// followLinkCycle atomically rotates a cycle of pending symlinks in SQLite before rotating
// their mirror rows in one transaction.
func (d *Drainer) followLinkCycle(steps []linkCycleStep) (bool, error) {
	answers := make([]folderAnswer, len(steps))
	paths := make([]string, len(steps))
	for i, s := range steps {
		answers[i] = s.at
		paths[i] = s.p.LinkPath
	}
	if err := d.ns.listFoldersAt(answers); err != nil {
		return false, err
	}
	op, ok := d.reserveMany(paths)
	if !ok {
		return false, errNameInUse
	}
	if op != nil {
		defer op.finish(nil)
	}
	moves := make([]metadata.FollowedSymlinkMove, len(steps))
	mirrorMoves := make([]metadata.MirrorRotateMove, 0, len(steps))
	for i, s := range steps {
		cur, err := d.spool.Meta().GetPendingSymlinkByID(s.p.ID)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && (cur.LinkPath != s.p.LinkPath || cur.Target != s.p.Target)) {
			return false, errNameInUse
		}
		if err != nil {
			return false, err
		}
		moves[i] = metadata.FollowedSymlinkMove{
			ID:        s.p.ID,
			From:      s.p.LinkPath,
			To:        s.to,
			Target:    s.p.Target,
			Folder:    s.folder,
			Ancestors: s.ancestors,
		}
		if d.ns.store.LookupByPath(s.p.LinkPath) != nil {
			mirrorMoves = append(mirrorMoves, metadata.MirrorRotateMove{OldPath: s.p.LinkPath, NewPath: s.to})
		}
	}
	if err := d.spool.Meta().RotatePendingSymlinks(moves); err != nil {
		return false, err
	}
	if len(mirrorMoves) > 0 {
		if _, err := d.ns.store.RotateSubtrees(mirrorMoves); err != nil {
			return false, err
		}
	}
	for _, s := range steps {
		d.ns.dropNameCaches(s.p.LinkPath)
		d.ns.dropNameCaches(s.to)
	}
	return true, nil
}

// linkFollows gives a link that waits its path in the renamed folder.
func (d *Drainer) linkFollows(rt drainRoute, p metadata.PendingSymlink) (bool, error) {
	_, moved, err := d.folderOf(rt, p.LinkPath, p.Folder, p.Ancestors)
	if moved == nil || err != nil {
		return false, err
	}
	to := path.Join(moved.dir, path.Base(p.LinkPath))
	if _, err := d.spool.Meta().GetPendingSymlink(to); err == nil {
		cycle, cerr := d.detectLinkFollowCycle(rt, p, moved)
		if cerr != nil {
			return false, cerr
		}
		if len(cycle) >= 2 {
			return d.followLinkCycle(cycle)
		}
		return false, errNameInUse // destination pending link moves out first
	}
	if err := d.ns.listFolderAt(&moved.at); err != nil {
		return false, err
	}
	op, ok := d.reserveBoth(p.LinkPath, to)
	if !ok {
		return false, errNameInUse
	}
	if op != nil {
		defer op.finish(nil)
	}
	cur, err := d.spool.Meta().GetPendingSymlinkByID(p.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if cur.LinkPath != p.LinkPath || cur.Target != p.Target {
		return false, errNameInUse
	}
	if err := d.spool.Meta().MovePendingSymlink(p.ID, to, moved.folder, moved.ancestors...); err != nil {
		return false, err
	}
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
	d.ns.dropNameCaches(p.LinkPath)
	d.ns.dropNameCaches(to)
	return true, nil
}

// ---- programs that know the old name -------------------------------------------------

// FollowedName implements internal/nfs.NameFollower. A stand-in folder holds the old name
// while a program here still works there (metadata/saved_names.go). What it asks for by
// that name, and what is not in the stand-in any more, is in the renamed folder.
func (jfs *juiceFS) FollowedName(name string) string {
	store := jfs.handler.store
	parent := path.Dir(name)
	folder := store.FolderBehindStandIn(parent)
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
	store.TouchStandIn(parent)
	return to
}
