package respproxy

import "slices"

// JuiceFS creates the top directory without a name and publishes it only
// after copying its children. Both transactions identify the same inode
// with a single detachedNodes member. GC writes of trusted principals
// aren't in u.Project, so inspect the original writes.
func cloneMarker(p Principal, u *Unit, op string, n uint64) bool {
	if u.Kind != UnitTxn || (p.Kind != KindBG && p.Kind != KindAdmin) || n <= rootIno || isTrashIno(n) {
		return false
	}
	found := false
	for _, w := range u.Writes {
		if w.Key.Shape != "detachedNodes" {
			continue
		}
		c := u.Cmds[w.Cmd]
		size := 3
		if op == "ZADD" {
			size = 4
		}
		if found || c.Info.Name != op || len(c.Args) != size || string(c.Args[size-1]) != inoStr(n) {
			return false
		}
		found = true
	}
	return found
}

// Validate the published parent against the one recorded at creation.
// A ZREM alone doesn't establish that this isn't a directory hard link.
func (a *ancestry) attachesClone(p Principal, u *Unit, f *unitFacts, n, parent uint64) bool {
	if len(f.dentries) != 1 || !cloneMarker(p, u, "ZREM", n) {
		return false
	}
	op := f.dentries[0]
	if !op.isDir || op.ino != n || op.dir != parent || isTrashIno(parent) || f.setAttr[parent].typ != typeDir {
		return false
	}
	if _, _, exists, err := a.entryAt(parent, op.name); err != nil || exists {
		return false
	}
	detached, err := a.detachedDirectory(n)
	return err == nil && detached
}

func (a *ancestry) detachedDirectory(n uint64) (bool, error) {
	a.sideReads.Add(1)
	v, err := a.side.Do(a.db, []byte("ZSCORE"), []byte("detachedNodes"), []byte(inoStr(n)))
	if err != nil {
		return false, err
	}
	if err = v.Err(); err != nil {
		return false, err
	}
	if v.Null {
		return false, nil
	}
	if len(v.Str) == 0 {
		return false, errUnresolved
	}
	return true, nil
}

// A new child outside history cannot promote an open file into history.
// Keep these creates (one per cloned file) on the shared topology lock.
// Existing inodes, moves and unknown destinations keep the exclusive lock.
func (e *LeaseEngine) freshChild(u *Unit, f *unitFacts) bool {
	if u.Kind != UnitTxn || len(f.dentries) != 1 || len(f.setAttr) != 1 {
		return false
	}
	op := f.dentries[0]
	at, ok := f.setAttr[op.ino]
	if !ok || at.parent != op.dir || at.typ != op.typ || op.trash || op.del {
		return false
	}
	pl, err := e.placement(f, op.ino)
	if err != nil || pl.exists {
		return false
	}
	dirs, err := e.historyDirs()
	if err != nil {
		return false
	}
	if dirs.root == 0 {
		return true
	}
	depth, err := e.levelsBelow(op.dir, dirs.root)
	return err == nil && depth < 0
}

// A policy without the lease engine must enforce the same restriction.
// With the engine, report more specific path rules first.
func clientCloneMarker(p Principal, u *Unit) *Denial {
	if p.Kind != KindBG && p.Kind != KindAdmin {
		for _, w := range u.Writes {
			if w.Key.Shape == "detachedNodes" {
				return deny(ReasonServerOnly, "detachedNodes is reserved for server directory clones")
			}
		}
	}
	return nil
}

// A client cannot omit the marker to hide a clone in an otherwise
// unplaceable transaction. Check before observe can relax lease denials.
func (e *LeaseEngine) clientDirectories(u *Unit, f *unitFacts) *Denial {
	for _, w := range u.Project {
		if w.Key.Shape != ShapeInode || w.Key.Trash {
			continue
		}
		c := u.Cmds[w.Cmd]
		if (c.Info.Name != "SET" && c.Info.Name != "SETNX") || len(c.Args) < 3 {
			continue
		}
		at, ok := parseAttr(c.Args[2])
		if !ok || at.typ != typeDir {
			continue
		}
		n := w.Key.Ino
		pl, err := e.placement(f, n)
		if err != nil || !pl.exists && !slices.ContainsFunc(f.dentries, func(op dentryOp) bool {
			// In enforce mode newInodeGate checks the type and returns
			// the standard UNKNOWN_KEY for a mismatched entry.
			return (op.isDir || u.Mode == ModeEnforce) && !op.del && !op.trash && op.ino == n && op.dir == at.parent
		}) {
			return deny(ReasonServerOnly, "new directory requires its entry in the same transaction")
		}
	}
	for _, op := range f.dentries {
		if op.del || isTrashIno(op.ino) {
			continue
		}
		pl, err := e.placement(f, op.ino)
		if err != nil {
			return deny(ReasonServerOnly, "cannot resolve directory entry")
		}
		if pl.isDir {
			if detached, err := e.anc.detachedDirectory(op.ino); err != nil || detached {
				return deny(ReasonServerOnly, "cannot place a detached directory")
			}
		}
	}
	return nil
}
