package respproxy

// server_rules.go: rules that keep a client login out of the work of the
// server. The lease engine asks serverRules once for each project write unit,
// before the lease rules. Like person grants, they hold in every proxy mode:
// passthrough and observe relax only the project leases.
//
// 1. The backup turn (SERVER_ONLY). Every juicefs mount can run a backup job.
// All jobs of a volume share one record, "when did the last backup start":
// the extended attribute lastBackup of the volume's root, in Redis the field
// lastBackup of the hash x1 (pkg/vfs/backup.go asks for inode 0, which
// checkRoot turns into 1; the same in juicefs 1.0 to 1.4). A job writes the
// time first and the dump after it. So a mount that may not write the dump
// made the server skip its turn, and no dump was written at all. Only the bg
// and admin logins may write the record. A refused job logs a warning and
// asks again later (after a tenth of its interval); its mount goes on.
// backup_record.go removes a record that is dated in the future.
//
// 2. The derivative folders (FILES_ONLY). The farm keeps its files flat, in
// /.juicemount/derivatives/<asset>/, and replaces and removes them by name.
// juicefs has no removal that takes files only, so these folders must hold
// nothing else. For a Mac login (a person writes through one):
//
//   - a new, empty <asset> folder may be created (clients do that when they
//     are the first to write for an asset), renamed inside derivatives, and
//     deleted, as well as every file;
//   - no folder is created inside an <asset> folder, or moved, exchanged,
//     cloned or restored into the tree;
//   - an <asset> folder leaves the tree only into the trash, and derivatives
//     and .juicemount stay where they are: the rule holds only inside;
//   - an inode that exists stays a folder, or stays none, on the whole volume:
//     the checks above ask which inodes are folders.
//
// The farm, manager, bg and admin logins are not limited by the second rule.
//
// 3. Version history (SERVER_ONLY). Only bg and admin may write kept
// versions or change the path to them (history.go).

import (
	"strconv"
	"sync"
)

const (
	lastBackupField = "lastBackup"
	systemDir       = "/.juicemount"
	derivativesDir  = systemDir + "/derivatives"
)

// serverRules refuses a unit that breaks one of the rules. The topology
// lock is held.
func (e *LeaseEngine) serverRules(p Principal, u *Unit, f *unitFacts) *Denial {
	if p.Kind == KindAdmin || p.Kind == KindBG {
		return nil
	}
	if d := backupTurn(u); d != nil {
		return d
	}
	if p.Kind == KindMac || p.Kind == KindAgent {
		if d := e.keepsKind(u, f); d != nil {
			return d
		}
		if d := e.derivativeFolders(f); d != nil {
			return d
		}
	}
	if d := e.historyRule(u, f); d != nil {
		return d
	}
	if d := clientCloneMarker(p, u); d != nil {
		return d
	}
	return e.clientDirectories(u, f)
}

// backupTurn refuses a write to the record of the last backup.
func backupTurn(u *Unit) *Denial {
	for _, w := range u.Project {
		if w.Key.Shape != ShapeXattr || w.Key.Ino != rootIno {
			continue
		}
		c := u.Cmds[w.Cmd]
		if writesField(c.Info.Name, c.Args, lastBackupField) {
			return &Denial{Reason: ReasonServerOnly,
				Detail: c.Info.Name + " " + w.Raw + " " + lastBackupField + ": only the server's own logins (bg, admin) take the backup turn"}
		}
	}
	return nil
}

// writesField reports whether a write to a hash can change field: the
// commands juicefs uses name their fields, any other one is taken to.
func writesField(name string, args [][]byte, field string) bool {
	first, step := 2, 1
	last := len(args)
	switch name {
	case "HSET", "HMSET":
		step = 2
	case "HSETNX", "HINCRBY", "HINCRBYFLOAT":
		last = min(last, 3)
	case "HDEL":
	default:
		return true
	}
	for i := first; i < last; i += step {
		if string(args[i]) == field {
			return true
		}
	}
	return false
}

func filesOnly(detail string) *Denial { return &Denial{Reason: ReasonFilesOnly, Detail: detail} }

// keepsKind refuses a unit that turns a folder into something else or something
// else into a folder: no juicefs operation does. An entry that calls its inode a
// folder must be right as well, because the proxy learns from it where folders
// are (learnCommitted). It adds no Redis read: placeUnit needs the same inodes.
func (e *LeaseEngine) keepsKind(u *Unit, f *unitFacts) *Denial {
	made := map[uint64]bool{} // the unit writes the inode as a folder
	for _, w := range u.Project {
		if w.Key.Shape != ShapeInode || w.Key.Trash {
			continue
		}
		c, n := u.Cmds[w.Cmd], w.Key.Ino
		folder := false
		switch c.Info.Name {
		case "DEL", "UNLINK":
			continue
		case "SET", "SETNX":
			// The type alone, not parseAttr: juicefs 1.4 can write a longer record.
			folder = len(c.Args) > 2 && len(c.Args[2]) > 1 && c.Args[2][1]>>4 == typeDir
		default:
			return filesOnly(c.Info.Name + " " + w.Raw + ": an inode is only written whole")
		}
		made[n] = made[n] || folder
		if _, d := e.sameKind(f, n, folder); d != nil {
			return d
		}
	}
	for _, op := range f.dentries {
		if op.del || !op.isDir {
			continue
		}
		exists, d := e.sameKind(f, op.ino, true)
		if d == nil && !exists && !made[op.ino] {
			d = filesOnly("entry " + strconv.Quote(op.name) + " calls inode " + inoStr(op.ino) + " a folder, and it is none")
		}
		if d != nil {
			return d
		}
	}
	return nil
}

// sameKind refuses to call inode n a folder, or none, when it is the other.
func (e *LeaseEngine) sameKind(f *unitFacts, n uint64, folder bool) (exists bool, d *Denial) {
	pl, err := e.placement(f, n)
	if err != nil {
		if !folder {
			return false, nil // placeUnit judges it: no folder comes from this
		}
		return false, filesOnly("cannot read inode " + inoStr(n) + ": " + err.Error())
	}
	if !pl.exists || pl.isDir == folder {
		return pl.exists, nil
	}
	// The proxy can remember a number from before the volume was loaded anew
	// from a backup. A refusal needs what Redis holds now.
	at, found, err := e.anc.getAttr(n)
	if err == nil && !found {
		f.placements[n] = placement{}
		return false, nil
	}
	if err == nil && (at.typ == typeDir) == folder {
		return true, nil
	}
	return true, filesOnly("inode " + inoStr(n) + " would change between a folder and a file")
}

// derivativeFolders refuses a unit that puts a folder into the derivative tree
// or takes one out of it. It adds no Redis read to a unit that writes only files.
func (e *LeaseEngine) derivativeFolders(f *unitFacts) *Denial {
	deny := filesOnly
	unread := func(n uint64, err error) *Denial {
		return deny("cannot place folder " + inoStr(n) + ": " + err.Error())
	}
	var system, tree uint64 // the inodes of the two folders; 0 = not there
	looked := false
	look := func() (err error) {
		if looked {
			return nil
		}
		system, tree, err = e.derivativeTree()
		looked = err == nil
		return err
	}

	placed := map[uint64]bool{}
	for _, op := range f.dentries {
		if op.del || op.trash {
			continue
		}
		folder, err := e.becomesDir(op, f)
		if err != nil {
			return unread(op.ino, err)
		}
		if !folder {
			continue
		}
		placed[op.ino] = true
		if err := look(); err != nil {
			return unread(op.ino, err)
		}
		if op.dir == rootIno && op.name == systemDir[1:] || op.dir == system && op.name == "derivatives" {
			isNew, _, err := e.newDir(op, f)
			if err != nil {
				return unread(op.ino, err)
			}
			if !isNew {
				return deny("folder " + inoStr(op.ino) + " moved to " + strconv.Quote(op.name) + " of the derivative tree")
			}
			continue
		}
		if tree == 0 {
			continue
		}
		below, err := e.levelsBelow(op.dir, tree)
		if err != nil {
			return unread(op.dir, err)
		}
		if below > 0 {
			return deny("folder " + strconv.Quote(op.name) + " inside a derivative folder, which holds files only")
		}
		isNew, from, err := e.newDir(op, f)
		if err != nil {
			return unread(op.ino, err)
		}
		switch {
		case isNew:
		case below == 0 && from != tree:
			return deny("folder " + strconv.Quote(op.name) + " moved into the derivative tree")
		case below < 0 && (from == tree || op.ino == tree || op.ino == system):
			return deny("folder " + strconv.Quote(op.name) + " moved out of the derivative tree")
		}
	}

	// A new folder that no entry names yet: juicefs clone writes the copy first
	// and its entry last.
	for n, at := range f.setAttr {
		if at.typ != typeDir || placed[n] {
			continue
		}
		pl, err := e.placement(f, n)
		if err != nil {
			return unread(n, err)
		}
		if pl.exists { // a folder already (keepsKind)
			continue
		}
		if err := look(); err != nil {
			return unread(n, err)
		}
		if tree == 0 {
			continue
		}
		below, err := e.levelsBelow(at.parent, tree)
		if err != nil {
			return unread(n, err)
		}
		if below >= 0 {
			return deny("new folder " + inoStr(n) + " in the derivative tree without its entry")
		}
	}
	return nil
}

// becomesDir reports whether the inode an entry names is a folder after the
// unit. A client can write a type into the entry that differs from the inode's.
func (e *LeaseEngine) becomesDir(op dentryOp, f *unitFacts) (bool, error) {
	if op.isDir {
		return true, nil
	}
	if at, ok := f.setAttr[op.ino]; ok {
		return at.typ == typeDir, nil
	}
	pl, err := e.placement(f, op.ino)
	return pl.isDir, err
}

// newDir reports whether the unit creates the folder it places, or else the
// folder it is in now (for a trashed one, the folder it was deleted from).
func (e *LeaseEngine) newDir(op dentryOp, f *unitFacts) (isNew bool, from uint64, err error) {
	pl, err := e.placement(f, op.ino)
	if err != nil {
		return false, 0, err
	}
	if !pl.exists {
		at, ok := f.setAttr[op.ino]
		return ok && at.parent == op.dir, 0, nil
	}
	if len(pl.parents) > 0 {
		from = pl.parents[0]
	}
	if isTrashIno(from) {
		for _, d := range f.dentries {
			if dir, ino, ok := trashEntryOrigin(d.name); d.trash && d.del && ok && ino == op.ino {
				from = dir
			}
		}
	}
	return false, from, nil
}

// placement is placementOf for the checks of one unit, which all ask for the
// same inodes: a new inode and a hard-linked file are not in any cache.
func (e *LeaseEngine) placement(f *unitFacts, n uint64) (placement, error) {
	if pl, ok := f.placements[n]; ok {
		return pl, nil
	}
	pl, err := e.anc.placementOf(n)
	if err == nil {
		if f.placements == nil {
			f.placements = map[uint64]placement{}
		}
		f.placements[n] = pl
	}
	return pl, err
}

// levelsBelow counts the folders from tree down to d: 0 is tree itself, -1
// means that d is not in it.
func (e *LeaseEngine) levelsBelow(d, tree uint64) (int, error) {
	for i := 0; i < 4096; i++ {
		if d == tree {
			return i, nil
		}
		if d == rootIno || isTrashIno(d) {
			return -1, nil
		}
		p, err := e.anc.parentOfDir(d)
		if err != nil {
			return 0, err
		}
		d = p
	}
	return 0, errUnresolved
}

// treeCache holds the inodes of .juicemount and derivatives (0: not there).
type treeCache struct {
	mu           sync.Mutex
	key          treeKey
	valid        bool
	system, tree uint64
}

// treeKey changes whenever one of the two folders can have changed: a unit
// wrote an entry above the project depth (the grant epoch), or a committed one
// made a folder of that name. Moves of other folders leave it alone.
type treeKey struct{ epoch, gen, system, tree uint64 }

func (e *LeaseEngine) treeKey() treeKey {
	k := treeKey{epoch: e.grants.epoch.Load()}
	e.anc.mu.RLock()
	k.system, k.tree = e.anc.jmDir, e.anc.derivRoot
	e.anc.mu.RUnlock()
	if e.anc.depth < 2 { // .juicemount is then a project, and the epoch skips it
		k.gen = e.anc.memo.generation()
	}
	return k
}

// derivativeTree finds the two folders; it reads Redis only after a change.
func (e *LeaseEngine) derivativeTree() (system, tree uint64, err error) {
	c, key := &e.tree, e.treeKey()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.valid && c.key == key {
		return c.system, c.tree, nil
	}
	c.valid = false
	if system, err = e.lookupPath(systemDir); err != nil {
		return 0, 0, err
	}
	if tree, err = e.lookupPath(derivativesDir); err != nil {
		return 0, 0, err
	}
	c.key, c.valid, c.system, c.tree = key, true, system, tree
	return system, tree, nil
}
