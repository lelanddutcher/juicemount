package respproxy

import (
	"path"

	"github.com/lelanddutcher/juicemount/internal/historypath"
)

// The path is independent of project depth. A missing directory is cached
// too, so a volume without history pays no per-write Redis lookup.
type historyDirs struct{ system, root uint64 }

var historyName = path.Base(historypath.Dir)

// With topology locked, only the current system directory can hold
// history. On a cold cache any parent is possible. Check the raw commands
// for whole hashes and malformed entries with no decoded dentryOp.
func (e *LeaseEngine) writesHistoryPath(u *Unit) bool {
	dirs := e.history.Load()
	for _, w := range u.Project {
		if w.Key.Shape != ShapeDentry || w.Key.Trash {
			continue
		}
		c := u.Cmds[w.Cmd]
		if (dirs == nil || w.Key.Ino == dirs.system) && writesField(c.Info.Name, c.Args, historyName) ||
			w.Key.Ino == rootIno && writesField(c.Info.Name, c.Args, systemDir[1:]) {
			return true
		}
	}
	return false
}

func (e *LeaseEngine) historyDirs() (*historyDirs, error) {
	if dirs := e.history.Load(); dirs != nil {
		return dirs, nil
	}
	system, err := e.lookupPath(systemDir)
	if err != nil {
		return nil, err
	}
	dirs := &historyDirs{system: system}
	if system != 0 {
		dirs.root, _, _, err = e.anc.entryAt(system, historyName)
		if err != nil {
			return nil, err
		}
	}
	e.history.Store(dirs)
	return dirs, nil
}

func historyDenial(detail string) *Denial {
	return deny(ReasonServerOnly, historypath.Dir+": "+detail)
}

// historyRule runs before the lease rules: even an unplaceable command
// beside a history write must not turn it into an observe-only refusal.
func (e *LeaseEngine) historyRule(u *Unit, f *unitFacts) *Denial {
	dirs, err := e.historyDirs()
	if err != nil {
		return historyDenial("cannot resolve the history path: " + err.Error())
	}
	system, root := dirs.system, dirs.root
	for _, op := range f.dentries {
		if op.dir != rootIno || op.name != systemDir[1:] || op.del {
			continue
		}
		// Clients bootstrap .juicemount for derivatives. They cannot
		// install a populated tree, even when history doesn't exist yet.
		fresh, _, err := e.newDir(op, f)
		if system != 0 || !op.isDir || err != nil || !fresh || f.setAttr[op.ino].typ != typeDir {
			return historyDenial("cannot replace the system folder")
		}
		if _, _, found, err := e.anc.entryAt(op.ino, historyName); err != nil || found {
			return historyDenial("cannot install a folder containing history")
		}
		system = op.ino
	}
	for _, w := range u.Project {
		c, n := u.Cmds[w.Cmd], w.Key.Ino
		switch w.Key.Shape {
		case ShapeDentry:
			if n == system && writesField(c.Info.Name, c.Args, historyName) ||
				n == rootIno && root != 0 && writesField(c.Info.Name, c.Args, systemDir[1:]) {
				return historyDenial("cannot change the history path")
			}
		case ShapeInode:
			if root == 0 {
				continue
			}
			// Inspect each SET: a later SETNX need not take effect. A
			// detached clone names its destination only in this attribute.
			var at attrInfo
			if (c.Info.Name == "SET" || c.Info.Name == "SETNX") && len(c.Args) >= 3 {
				at, _ = parseAttr(c.Args[2])
			}
			if n == system && (at.typ != typeDir || at.parent != rootIno || len(c.Args) != 3) {
				// mkdir derivatives updates its parent, but never detaches it.
				return historyDenial("cannot detach the system folder")
			}
			if d := e.historyInode(f, root, at.parent); d != nil {
				return d
			}
		}
	}
	if root == 0 {
		return nil
	}

	// touched includes the directory of every entry write, the inodes it
	// names (including links out), and all inode, chunk, xattr, symlink,
	// parent-map and cleanup writes. Use *stored* parents, including every
	// hard link, even if the unit also supplies a different parent.
	for _, n := range f.touched {
		if d := e.historyInode(f, root, n); d != nil {
			return d
		}
	}
	// Include accounting rows riding alongside unrelated commands.
	for _, r := range f.statRows {
		if d := e.historyInode(f, root, r.dir); d != nil {
			return d
		}
	}
	return nil
}

func (e *LeaseEngine) historyInode(f *unitFacts, root, n uint64) *Denial {
	if n == 0 || n == rootIno || isTrashIno(n) {
		return nil
	}
	if n == root {
		return historyDenial("write to the history folder")
	}
	pl, err := e.placement(f, n)
	if err != nil {
		return historyDenial("cannot place inode " + inoStr(n) + ": " + err.Error())
	}
	for _, parent := range pl.parents {
		below, err := e.levelsBelow(parent, root)
		if err != nil {
			return historyDenial("cannot place parent " + inoStr(parent) + ": " + err.Error())
		}
		if below >= 0 {
			return historyDenial("write to history inode " + inoStr(n))
		}
	}
	return nil
}
