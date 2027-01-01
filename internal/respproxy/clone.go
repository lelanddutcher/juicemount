package respproxy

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

// Read Redis on cold start and after a marker change. Holding topology
// exclusively across those changes makes the snapshot valid through EXEC.
type detachedRoots map[uint64]bool

func changesDetached(u *Unit) bool {
	for _, w := range u.Writes {
		if w.Key.Shape == "detachedNodes" {
			return true
		}
	}
	return false
}

func (e *LeaseEngine) shieldDetached(u *Unit, f *unitFacts) *Denial {
	roots := e.detached.Load()
	if roots == nil {
		e.anc.sideReads.Add(1)
		v, err := e.anc.side.Do(e.anc.db, []byte("ZRANGE"), []byte("detachedNodes"), []byte("0"), []byte("-1"))
		if err != nil || v.Err() != nil || v.Type != '*' {
			return deny(ReasonServerOnly, "cannot read detached directories")
		}
		set := detachedRoots{}
		for _, item := range v.Elems {
			n, ok := digits(string(item.Str))
			if !ok {
				return deny(ReasonServerOnly, "invalid detached directory")
			}
			set[n] = true
		}
		roots = &set
		e.detached.Store(roots)
	}
	if len(*roots) == 0 {
		return nil
	}
	check := func(n uint64) bool {
		if n <= rootIno || isTrashIno(n) {
			return true
		}
		if (*roots)[n] {
			return false
		}
		pl, err := e.placement(f, n)
		if err != nil {
			return false
		}
		for _, dir := range pl.parents {
			for i := 0; dir > rootIno && !isTrashIno(dir); i++ {
				if i >= 4096 || (*roots)[dir] {
					return false
				}
				dir, err = e.anc.parentOfDir(dir)
				if err != nil {
					return false
				}
			}
		}
		return true
	}
	for _, n := range f.touched {
		if !check(n) {
			return deny(ReasonServerOnly, "cannot write inside a detached directory")
		}
	}
	// Check every proposed parent. A later SETNX may leave an earlier SET intact.
	for _, w := range u.Project {
		c := u.Cmds[w.Cmd]
		if w.Key.Shape == ShapeInode && (c.Info.Name == "SET" || c.Info.Name == "SETNX") && len(c.Args) >= 3 {
			if at, ok := parseAttr(c.Args[2]); ok && !check(at.parent) {
				return deny(ReasonServerOnly, "cannot place an inode inside a detached directory")
			}
		}
	}
	for _, r := range f.statRows {
		if !check(r.dir) {
			return deny(ReasonServerOnly, "cannot update a detached directory")
		}
	}
	return nil
}

// Directory names must survive the complete transaction. Refuse ambiguous
// edits even in observe mode, before an unrelated placement error can mask them.
func (e *LeaseEngine) clientDirectories(u *Unit, f *unitFacts) *Denial {
	if d := e.shieldDetached(u, f); d != nil {
		return d
	}
	type field struct {
		dir  uint64
		name string
	}
	edits := map[field]int{}
	final := map[field]dentryOp{}
	for _, op := range f.dentries {
		key := field{op.dir, op.name}
		edits[key]++
		final[key] = op
	}
	names := map[uint64][]dentryOp{}
	for _, op := range final {
		if !op.del {
			names[op.ino] = append(names[op.ino], op)
		}
	}
	for _, w := range u.Project {
		c := u.Cmds[w.Cmd]
		if w.Key.Shape == ShapeDentry {
			switch c.Info.Name {
			case "HSET", "HMSET", "HDEL":
			default:
				return deny(ReasonServerOnly, "unsupported directory edit")
			}
		}
		if w.Key.Shape != ShapeInode || w.Key.Trash {
			continue
		}
		switch c.Info.Name {
		case "DEL", "UNLINK":
			continue
		case "SET", "SETNX":
		default:
			return deny(ReasonServerOnly, "unsupported inode write")
		}
		if len(c.Args) != 3 {
			return deny(ReasonServerOnly, "invalid inode write")
		}
		at, ok := parseAttr(c.Args[2])
		if !ok {
			return deny(ReasonServerOnly, "invalid inode attributes")
		}
		n := w.Key.Ino
		folder := at.typ == typeDir
		exists, d := e.sameKind(f, n, folder)
		if d != nil {
			return deny(ReasonServerOnly, d.Detail)
		}
		if exists || !folder {
			continue
		}
		if len(names[n]) != 1 {
			return deny(ReasonServerOnly, "new directory requires exactly one entry")
		}
		op := names[n][0]
		// In enforce mode newInodeGate reports type mismatches as UNKNOWN_KEY.
		if (!op.isDir && u.Mode != ModeEnforce) || op.trash || op.dir != at.parent || len(f.unresolvable) > 0 {
			return deny(ReasonServerOnly, "new directory requires a persistent entry in its parent")
		}
	}
	for _, op := range f.dentries {
		if op.del || op.trash || isTrashIno(op.ino) {
			continue
		}
		pl, err := e.placement(f, op.ino)
		if err != nil {
			return deny(ReasonServerOnly, "cannot resolve directory entry")
		}
		if !pl.isDir {
			continue
		}
		// A rename removes the old name. An exchange overwrites it.
		removed := false
		for _, old := range f.dentries {
			if old.dir != pl.parent || old.ino == op.ino || edits[field{old.dir, old.name}] != 1 {
				continue
			}
			ino, _, found, err := e.anc.entryAt(old.dir, old.name)
			if err != nil {
				return deny(ReasonServerOnly, "cannot read previous directory entry")
			}
			if found && ino == op.ino {
				removed = true
				break
			}
		}
		if !removed || len(names[op.ino]) != 1 || edits[field{op.dir, op.name}] != 1 || len(f.unresolvable) > 0 {
			return deny(ReasonServerOnly, "cannot attach an existing directory without moving it")
		}
	}
	return nil
}
