package nfs

import (
	"errors"
	"fmt"
	"io/fs"
	"log"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// Stages that a stop left on the server.
//
// The sweep runs once in each process, as soon as the volume can be written, and
// is tried again until it has looked into every folder. At a start the volume is
// normally not there yet, so a single try at the start removed nothing.

// stageSweep is the state of the sweep of one process.
type stageSweep struct {
	job       sideJob
	started   time.Time // a stage named after this moment is not swept
	done      atomic.Bool
	mu        sync.Mutex      // coordinates gone/snapshot reconciliation with in-flight folder follows
	following map[string]int  // dirs mid-transfer in followFolder / rotatePendingCycle
	snapshot  map[string]bool // pre-startup stage dirs (and followed targets) needing sweep reconciliation
	noted     sync.Map        // folders that this process recorded (NoteStageDir)
	own       sync.Map        // names of stages this process made with timestamps before started
	left      sync.Map        // folders with stages of an earlier process, until they were looked at
	gone      sync.Map        // those of left that were not at their path (stagesFollow)
}

// beginStageFollow pins dirs in d.sweep.gone until the returned finish function runs so
// concurrent stage registrations cannot prune a missing directory marker while its saves
// are mid-transfer before stagesFollow moves it.
func (d *Drainer) beginStageFollow(dirs ...string) func() {
	d.sweep.mu.Lock()
	if d.sweep.following == nil {
		d.sweep.following = make(map[string]int)
	}
	for _, dir := range dirs {
		d.sweep.following[dir]++
	}
	d.sweep.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			d.sweep.mu.Lock()
			for _, dir := range dirs {
				if n := d.sweep.following[dir] - 1; n <= 0 {
					delete(d.sweep.following, dir)
				} else {
					d.sweep.following[dir] = n
				}
			}
			d.sweep.mu.Unlock()
		})
	}
}

// keepsStageNames reports whether own stage names still need to be tracked for a sweep.
// Once the startup sweep is done, any missing/snapshot directory that no longer has active
// rows (and is not mid-transfer) is dropped so completed sweeps never retain stage names
// unboundedly.
func (d *Drainer) keepsStageNames() bool {
	if !d.sweep.done.Load() {
		return true
	}
	d.sweep.mu.Lock()
	defer d.sweep.mu.Unlock()
	if !d.sweep.done.Load() {
		return true
	}
	dirHasPending := func(dir string) bool {
		if d.sweep.following[dir] > 0 {
			return true
		}
		if d.spool != nil && d.spool.Meta() != nil {
			has, err := d.spool.Meta().HasUnresolvedInDir(dir)
			if err != nil || has {
				return true
			}
			if d.spool.pendingAtOrUnder(dir) {
				return true
			}
		}
		return false
	}
	keeps := false
	d.sweep.gone.Range(func(k, _ any) bool {
		dir, _ := k.(string)
		if !dirHasPending(dir) {
			d.sweep.gone.Delete(dir)
			return true
		}
		keeps = true
		return true
	})
	for dir := range d.sweep.snapshot {
		if !dirHasPending(dir) {
			delete(d.sweep.snapshot, dir)
		} else {
			keeps = true
		}
	}
	if !keeps {
		d.sweep.own.Clear()
	}
	return keeps
}

// stageTimestampBefore reports whether a stage filename's encoded creation timestamp is
// strictly before cutoff (possible only if the wall clock jumped backwards after cutoff).
func stageTimestampBefore(base string, cutoff time.Time) bool {
	m := drainStageName.FindStringSubmatch(base)
	if m == nil {
		return false
	}
	nanos, err := strconv.ParseInt(m[3], 16, 64)
	if err != nil {
		return false
	}
	return time.Unix(0, nanos).Before(cutoff)
}

// stagesFollow: a teammate renamed the folder from while a save in it waited. The stage that
// an earlier process left there went along, so reconcile against the startup sweep snapshot
// and rescan the destination even if the old name raced ENOENT or was recreated empty.
func (d *Drainer) stagesFollow(from, to string) {
	d.sweep.mu.Lock()
	defer d.sweep.mu.Unlock()
	_, gone := d.sweep.gone.Load(from)
	_, left := d.sweep.left.Load(from)
	inSnap := d.sweep.snapshot[from]
	if !gone && !left && !inSnap {
		return
	}
	if err := d.spool.Meta().NoteStageDir(to, d.sweep.started.UnixNano()-1); err != nil {
		log.Printf("drainer: a stage in %q may stay on the server: %v", to, err)
		return
	}
	if d.sweep.snapshot == nil {
		d.sweep.snapshot = make(map[string]bool)
	}
	d.sweep.snapshot[to] = true
	d.sweep.left.Store(to, true)
	d.sweep.gone.Delete(from)
	d.sweep.done.Store(false)
}

// noteLeft lists the folders where an earlier process made stages.
func (d *Drainer) noteLeft() {
	if d.spool == nil || d.spool.Meta() == nil {
		return
	}
	dirs, err := d.spool.Meta().StageDirsBefore(d.sweep.started.UnixNano())
	if err != nil {
		log.Printf("drainer: %v", err)
	}
	d.sweep.mu.Lock()
	if len(dirs) > 0 && d.sweep.snapshot == nil {
		d.sweep.snapshot = make(map[string]bool, len(dirs))
	}
	for _, dir := range dirs {
		d.sweep.left.Store(dir, true)
		d.sweep.snapshot[dir] = true
	}
	d.sweep.mu.Unlock()
}

// stageIsLeftIn reports that the rest of an upload can still be in dir on the server. It
// is removed soon, and that moves the date of dir.
func (d *Drainer) stageIsLeftIn(dir string) bool {
	if _, left := d.sweep.left.Load(dir); left && !d.sweep.done.Load() {
		if _, persisted := d.instanceID(); persisted { // else nothing is swept
			return true
		}
	}
	d.lost.mu.Lock()
	defer d.lost.mu.Unlock()
	for stage, away := range d.lost.away {
		if rel, err := d.engineRel(stage); err == nil && away.IsZero() && path.Dir(rel) == dir {
			return true
		}
	}
	return false
}

// noteStage records a stage before it is made: its folder for a later start, and
// its name for the sweep of this process. The clock can go back after the start,
// so the time in the name alone does not prove that a stage is older.
func (d *Drainer) noteStage(rt drainRoute, stage string) {
	if d == nil || d.spool == nil {
		return // a test makes a stage without a spool
	}
	base := filepath.Base(stage)
	if stageTimestampBefore(base, d.sweep.started) && (!d.sweep.done.Load() || d.keepsStageNames()) {
		d.sweep.own.Store(base, true)
	}
	dir := d.relativeStageDir(rt, filepath.Dir(stage))
	if _, noted := d.sweep.noted.Load(dir); noted {
		return
	}
	if err := d.spool.Meta().NoteStageDir(dir, d.sweep.started.UnixNano()); err != nil {
		log.Printf("drainer: a stage in %q may stay on the server after a stop: %v", dir, err)
		return
	}
	d.sweep.noted.Store(dir, true)
}

// relativeStageDir names a folder relative to the volume; "" is the volume.
func (d *Drainer) relativeStageDir(rt drainRoute, dir string) string {
	if !rt.active() {
		if rel, err := filepath.Rel(d.fuseRoot, dir); err == nil {
			dir = rel
		}
	}
	return dirRelFromNFSPath(filepath.Join(dir, "x"))
}

func (d *Drainer) startStageSweep() {
	if d.sweep.done.Load() {
		return
	}
	d.runBeside(&d.sweep.job, func() bool {
		removed, done, err := d.sweepDrainStages(d.sweep.started)
		if removed > 0 {
			log.Printf("drainer: removed %d orphan drain stage(s) left by a crash", removed)
		}
		if err != nil {
			log.Printf("drainer: %v", err)
		}
		if done {
			d.sweep.done.Store(true)
			d.sweep.left.Range(func(_, _ any) bool { // noted meanwhile (stagesFollow)
				d.sweep.done.Store(false)
				return false
			})
			if !d.keepsStageNames() {
				d.sweep.own.Clear()
			}
		}
		return d.sweep.done.Load()
	})
}

// SweepDrainStages removes stages left by a crash. It deletes a file only when
// all of these hold:
//   - its name matches drainStageName exactly;
//   - its instance ID is THIS spool's persisted ID, so another Mac's stage stays;
//   - its row ID is one that THIS spool database gave out. The row itself may be
//     finished, canceled or moved to another folder. After a power cut a number can
//     be given a second time; the age below then keeps the stage of the new row;
//   - the creation time in its name is before cutoff and this process did not
//     make it, so no upload that runs can own it;
//   - it is a regular file.
//
// It looks into the folders where uploads made stages (NoteStageDir) and into
// those of the rows in this spool.
func (d *Drainer) SweepDrainStages(cutoff time.Time) (removed int, err error) {
	removed, _, err = d.sweepDrainStages(cutoff)
	return removed, err
}

// sweepDrainStages also reports whether every folder was looked at.
func (d *Drainer) sweepDrainStages(cutoff time.Time) (removed int, done bool, err error) {
	if d == nil || d.spool == nil {
		return 0, true, nil
	}
	rt := d.nsRoute()
	if !rt.active() && d.fuseRoot == "" {
		return 0, false, nil
	}
	if ok, _ := rt.canDrain(); !ok {
		return 0, false, nil
	}
	instance, persisted := d.instanceID()
	if !persisted {
		return 0, false, fmt.Errorf("drain stage sweep: spool instance ID not persisted; sweep skipped")
	}
	meta := d.spool.Meta()
	lastID, err := meta.HighestRowID()
	if err != nil {
		return 0, false, fmt.Errorf("drain stage sweep: %w", err)
	}
	dirs, err := meta.StageDirs()
	if err != nil {
		return 0, false, fmt.Errorf("drain stage sweep: %w", err)
	}
	if preDirs, perr := meta.StageDirsBefore(d.sweep.started.UnixNano()); perr == nil && len(preDirs) > 0 {
		d.sweep.mu.Lock()
		if d.sweep.snapshot == nil {
			d.sweep.snapshot = make(map[string]bool, len(preDirs))
		}
		for _, dir := range preDirs {
			d.sweep.snapshot[dir] = true
		}
		d.sweep.mu.Unlock()
	}
	rows, err := meta.ListAll()
	if err != nil {
		return 0, false, fmt.Errorf("drain stage sweep: list rows: %w", err)
	}
	waitingDirs := make(map[string]bool)
	for _, r := range rows {
		if r.NFSPath != "" {
			dir := dirRelFromNFSPath(r.NFSPath)
			dirs = append(dirs, dir)
			if (r.DrainState == metadata.DrainWriting || r.DrainState == metadata.DrainReady || r.DrainState == metadata.DrainDraining) && r.RetiredBy == 0 {
				waitingDirs[dir] = true
			}
		}
	}
	seen := make(map[string]bool, len(dirs))
	done = true
	for _, dir := range dirs {
		if seen[dir] {
			continue
		}
		seen[dir] = true
		select {
		case <-d.stop:
			return removed, false, nil
		default:
		}
		if ok, _ := rt.canDrain(); !ok {
			return removed, false, nil // the volume went away
		}
		n, dirErr := d.sweepStageDir(rt, dir, instance, lastID, cutoff, waitingDirs[dir])
		removed += n
		if dirErr == nil {
			d.sweep.left.Delete(dir)
			if !waitingDirs[dir] {
				dirErr = meta.ForgetStageDir(dir, d.sweep.started.UnixNano())
			}
		}
		if dirErr != nil {
			done = false
			err = errors.Join(err, fmt.Errorf("drain stage sweep of %q: %w", dir, dirErr))
		}
	}
	return removed, done, err
}

func (d *Drainer) sweepStageDir(rt drainRoute, dir, instance string, lastID int64, cutoff time.Time, hasWaiting bool) (removed int, err error) {
	at := dir
	if !rt.active() {
		at = filepath.Join(d.fuseRoot, dir)
	}
	ents, err := d.nsReadDir(rt, at)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		if hasWaiting {
			followStep("before-sweep-gone", dir, "")
			d.sweep.gone.Store(dir, true)
		} else {
			d.sweep.gone.Delete(dir)
		}
		return 0, nil // the folder is gone or replaced by a non-directory, and its stages with it or renamed
	}
	if err != nil {
		return 0, err
	}
	for _, e := range ents {
		m := drainStageName.FindStringSubmatch(e.Name())
		if m == nil || m[1] != instance {
			continue
		}
		id, perr := strconv.ParseInt(m[2], 10, 64)
		if perr != nil || id <= 0 || id > lastID {
			continue
		}
		nanos, perr := strconv.ParseInt(m[3], 16, 64)
		ts := time.Unix(0, nanos)
		if perr != nil || !ts.Before(cutoff) || (!d.sweep.started.IsZero() && !ts.Before(d.sweep.started)) {
			continue
		}
		if _, own := d.sweep.own.Load(e.Name()); own {
			continue
		}
		p := filepath.Join(at, e.Name())
		fi, serr := d.nsStat(rt, p, false)
		if errors.Is(serr, fs.ErrNotExist) {
			continue
		}
		if serr == nil && !fi.Mode().IsRegular() {
			continue
		}
		if serr == nil && !d.folderReady(rt, p) {
			serr = errFolderNotReady
		}
		if serr == nil {
			serr = d.nsUnlink(rt, p)
		}
		switch {
		case serr == nil:
			removed++
		case !errors.Is(serr, fs.ErrNotExist):
			err = errors.Join(err, serr)
		}
	}
	return removed, err
}

// moveStageDirs follows a folder that was renamed on the server.
func (s *SpoolStore) moveStageDirs(oldDir, newDir string) {
	if err := s.meta.MoveStageDirs(strings.Trim(oldDir, "/"), strings.Trim(newDir, "/")); err != nil {
		log.Printf("spool: stages under %q, now %q, may stay on the server: %v", oldDir, newDir, err)
	}
}
