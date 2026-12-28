package nfs

import (
	"cmp"
	"database/sql"
	"errors"
	"os"
	"slices"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// THE SAVE BEHIND A WAITING MOVE.
//
// A program renames a file of the server over a save that waits for its upload, and there
// is no link. This Mac gives the answer alone, and the server follows later
// (waiting_moves.go). The save ends for everybody who looks: the name shows the renamed
// file. But the server can refuse, or a teammate has removed the file. So the local copy
// of the save stays, and the record of the move names it (metadata/kept_saves.go):
//
//	the server makes the move, also      the copy goes away
//	  to a conflict name
//	the file does not come               the copy is listed as a failed save, and the
//	                                     person can save it to this Mac
//	the program deletes the renamed      the copy goes away with the record: the program
//	  file, or saves over it               ended that text itself
//	the program moves the renamed        the copy goes along
//	  file on, or another one over it
//
// The copy counts as used room until then.

const savedButReplaced = "Without a link, a program put another file in the place of this save, and the server did not follow. " +
	"This Mac kept the save. It was not uploaded."

// keepReplaced ends the save that waits at name, where a waiting move has put another
// file, and keeps its local copy behind that move. After an error the save waits as before.
func (s *SpoolStore) keepReplaced(name string) (had bool, err error) {
	shard := s.pathShard(name)
	shard.Lock()
	defer shard.Unlock()
	if s.hasPendingBoundContinuationPath(name) {
		return false, &metadata.PendingSpoolContinuation{Cause: metadata.ErrSpoolContinuationConflict}
	}
	e, open := s.index.Lookup(name)
	if open {
		// The note in the copy says which bytes are on the server only (front.go). A WRITE
		// after the last note can have brought some of them back.
		e.mu.Lock()
		if !e.closed && e.file != nil {
			err = e.commitLocked(false)
		}
		e.mu.Unlock()
		if err != nil {
			return false, err
		}
	} else {
		e = nil
	}
	var rows []*metadata.SpoolRow
	var kept []metadata.SetAsideFile
	moved := make([]metadata.WaitingMove, 1)
	moved[0], _ = s.movedTo(name)
	err = s.changeMoves(func() (err error) {
		rows, kept, err = s.meta.KeepReplaced(name, moved[0].File.Ino, func(rows []*metadata.SpoolRow) (keep []metadata.SetAsideFile) {
			if len(rows) == 0 {
				return nil
			}
			last := slices.MaxFunc(rows, func(a, b *metadata.SpoolRow) int { return cmp.Compare(a.ID, b.ID) })
			// An empty file has no text, and a preview is made again.
			if f := asideFile(last.SpoolFile, last.SpoolFile, name, savedButReplaced); f.Size > 0 && !isDerivativeSpoolPath(name) {
				keep = append(keep, f)
			}
			return keep
		})
		for _, f := range kept {
			moved[0].Kept = append(moved[0].Kept[:len(moved[0].Kept):len(moved[0].Kept)], f.File)
		}
		return err
	}, moved)
	if err != nil {
		return false, err
	}
	gone := rows
	for _, f := range kept {
		gone = nil
		for _, r := range rows {
			if r.SpoolFile != f.File {
				gone = append(gone, r)
			}
		}
		jmlog.Info("offline: a file took the place of a save that waits; the save stays on this Mac until the server has done the same",
			"path", name, "file", f.File, "bytes", f.Size)
	}
	had, remove := s.canceled(name, e, rows, gone)
	if len(gone) > 0 {
		s.flushLog() // else a power cut brings a row back whose file is gone
	}
	_ = remove() // it says so in the log
	return had, nil
}

func (s *SpoolStore) flushLog() {
	if owner := s.meta.Owner(); owner != nil {
		if err := testFlushLog(owner); err != nil {
			jmlog.Warn("the database's log could not be flushed", "error", err.Error())
		}
	}
}

// keptComesBack decides about the saves behind m, whose file does not get its new name.
// Those that it returns are on the list of failed saves as soon as no record names them:
// the caller writes m next, or ends it, and then calls keptListed.
func (s *SpoolStore) keptComesBack(m *metadata.WaitingMove) (listed []string, _ error) {
	if len(m.Kept) > 0 && m.To != "" {
		row, err := s.meta.LookupUndrainedByPath(m.To)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		// A failed save at the name is older: it has not got the name (held_names.go).
		if err != nil || row.RetiredBy != 0 || row.DrainState == metadata.DrainFailed { // no newer save has the name
			listed, m.Kept = m.Kept, nil
			return listed, nil
		}
	}
	return nil, s.dropKept(m)
}

// keptListed: the room of a failed save is not counted.
func (s *SpoolStore) keptListed(m metadata.WaitingMove, files []string) {
	for _, file := range files {
		if fi, err := os.Lstat(file); err == nil {
			s.releaseLocal(file, fi.Size())
		}
		jmlog.Warn("the server did not follow a move over a save that waited; the save is on the list of failed saves", "path", m.To, "file", file)
	}
}

// dropKept removes the saves behind m: the server has made the move, or the program ended
// them itself.
func (s *SpoolStore) dropKept(m *metadata.WaitingMove) error {
	if len(m.Kept) == 0 {
		return nil
	}
	s.flushLog() // what ended them must not get lost with the power
	for _, file := range m.Kept {
		// The file goes first. The start would list one that nothing names.
		if fi, err := os.Lstat(file); err == nil {
			if err := os.Remove(file); err != nil {
				jmlog.Warn("a local copy that nobody needs stays", "file", file, "error", err.Error())
			}
			s.releaseLocal(file, fi.Size())
		}
	}
	now, ok := s.moveOf(m.File.Ino)
	if !ok {
		return nil
	}
	now.Kept = nil
	if err := s.changeMoves(func() error { return s.meta.ForgetKept(m.File.Ino) }, []metadata.WaitingMove{now}); err != nil {
		return err
	}
	for _, file := range m.Kept {
		s.frontEnded(file)
	}
	m.Kept = nil
	return nil
}

// countKept, at the start, takes room for the kept copies.
func (s *SpoolStore) countKept(moves []metadata.WaitingMove) {
	for _, m := range moves {
		for _, file := range m.Kept {
			f, err := os.Open(file)
			if err != nil {
				continue // an older version of the app gave it to the person
			}
			if fi, err := f.Stat(); err == nil {
				s.openLocal(file, extentBytes(holesOf(f, fi.Size())))
				s.countLocal(file, fi.Size())
			}
			_ = f.Close()
		}
	}
}
