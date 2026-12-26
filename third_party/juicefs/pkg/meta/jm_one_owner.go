package meta

import "syscall"

// JuiceMount patch 0049, `--one-owner`: every file and folder counts as owned by
// the user who runs this client. The number of that user is an accident of the
// computer (501 is the first account of a Mac, 502 the second), and who can log in
// to the metadata server can read and write the whole volume anyway. The rights
// that count are those of the owner, so a file that somebody made read-only (0444)
// stays read-only for everybody. The numbers in the volume do not change.

// jmOwns reports whether the caller may do what only root and the owner of attr may.
func (m *baseMeta) jmOwns(ctx Context, attr *Attr) bool {
	return ctx.Uid() == 0 || ctx.Uid() == attr.Uid || m.conf.OneOwner
}

// jmSetOwner is the rule for a new owner number: only root sets one. The caller is
// told that every file is its own already, so its own number is taken and changes
// nothing (cp -p sends it). A kernel mount sends that number for everybody's file
// and has checked it, so mergeAttr alone would write it into the volume.
func (m *baseMeta) jmSetOwner(ctx Context, set uint16, cur, attr *Attr) (uint16, syscall.Errno) {
	if !m.conf.OneOwner || ctx.Uid() == 0 || set&SetAttrUID == 0 {
		return set, 0
	}
	if attr.Uid != ctx.Uid() && attr.Uid != cur.Uid {
		return set, syscall.EPERM
	}
	return set &^ SetAttrUID, 0
}

// jmOwnerAccess is the answer of Access for the owner of attr. The owner's rights
// are in the mode also when the file has an ACL.
func jmOwnerAccess(attr *Attr, mmask uint8) syscall.Errno {
	if uint8(attr.Mode>>6)&7&mmask != mmask {
		return syscall.EACCES
	}
	return 0
}
