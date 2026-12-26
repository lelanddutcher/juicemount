package metadata

import (
	"database/sql"
)

// replacementObservation is a read-only ownership snapshot of the uploads whose
// end is not in the file list yet. Its caller holds replacementObservationMu until
// the whole subscription event has completed; the end of an upload cannot change
// ownership between this read and the event's callbacks or Store mutations. No
// SQLite transaction remains open while those callbacks execute.
type replacementObservation struct {
	paths  map[string]struct{}
	inodes map[uint64]struct{}
}

func (s *Store) replacementObservationSnapshot() (replacementObservation, error) {
	out := replacementObservation{paths: make(map[string]struct{}), inodes: make(map[uint64]struct{})}
	tx, err := s.db.Begin()
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	if err := s.addCompletionObservation(tx, &out); err != nil {
		return out, err
	}
	if err := s.addObservationAliases(tx, &out); err != nil {
		return out, err
	}
	// Close the snapshot before any callback, RAM publication or Store writer.
	if err := tx.Rollback(); err != nil && err != sql.ErrTxDone {
		return out, err
	}
	return out, nil
}

func (o replacementObservation) protectsPath(p string) bool {
	_, ok := o.paths[p]
	return ok
}

func (s *Store) subscriptionEventProtected(evt MetadataEvent) (protected, active bool, err error) {
	o, err := s.replacementObservationSnapshot()
	if err != nil {
		return true, true, err
	}
	if len(o.paths) == 0 {
		return false, false, nil
	}
	for _, p := range []string{evt.Path, evt.OldPath} {
		if p != "" && !validCustodyPath(p) {
			return true, true, nil
		}
	}
	if o.protectsPath(evt.Path) || o.protectsPath(evt.OldPath) {
		return true, true, nil
	}
	if _, ok := o.inodes[evt.Inode]; ok && evt.Inode != 0 {
		return true, true, nil
	}
	// A directory callback drops the read caches of a whole subtree. A
	// delete/rename may omit the type on wire.
	if evt.IsDir {
		return true, true, nil
	}
	for _, p := range []string{evt.Path, evt.OldPath} {
		if p != "" {
			e := s.LookupByPath(p) // RAM or durable fallback after eviction
			if e == nil {
				continue
			}
			if e.IsDir {
				return true, true, nil
			}
			if _, ok := o.inodes[e.Inode]; ok {
				return true, true, nil
			}
		}
	}
	return false, true, nil
}
