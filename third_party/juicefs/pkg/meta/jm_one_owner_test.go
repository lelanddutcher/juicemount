package meta

import (
	"syscall"
	"testing"

	aclAPI "github.com/juicedata/juicefs/pkg/acl"
)

// kernelChecked is the context of a request through a kernel mount: the kernel
// checked the rights before, so JuiceFS does not.
type kernelChecked struct{ Context }

func (kernelChecked) CheckPermission() bool { return false }

func (c kernelChecked) WithValue(k, v interface{}) Context {
	return kernelChecked{c.Context.WithValue(k, v)}
}

// TestJMOneOwner: with --one-owner the user with the number 502 changes everything
// that root and the user 501 made, on both engines; a read-only file and folder
// stay read-only, and no owner changes. Without the option all of it is refused.
func TestJMOneOwner(t *testing.T) {
	m, _ := countedMeta(t)
	root := Background()
	const me = 502
	direct := NewContext(1, me, []uint32{20})
	for _, owner := range []uint32{0, 501} {
		for _, c := range []struct {
			name         string
			ctx          Context
			folder, file uint16
		}{
			{"engine without a mount, usual rights", direct, 0755, 0644},
			{"engine without a mount, private rights", direct, 0700, 0600},
			{"kernel mount", kernelChecked{direct}, 0755, 0644},
		} {
			for _, one := range []bool{false, true} {
				m.conf.OneOwner = one
				t.Run(c.name, func(t *testing.T) {
					for _, old := range []string{"theirs", "away"} {
						if st := m.Remove(root, RootInode, old, true, 1, nil); st != 0 && st != syscall.ENOENT {
							t.Fatal(st)
						}
					}
					theirs := NewContext(1, owner, []uint32{20})
					var dir, locked, file, readOnly, other Ino
					var attr Attr
					ok := func(what string, st syscall.Errno) {
						t.Helper()
						if st != 0 {
							t.Fatalf("%s: %v", what, st)
						}
					}
					ok("the root", m.SetAttr(root, RootInode, SetAttrMode, 0, &Attr{Mode: 0777}))
					ok("mkdir", m.Mkdir(theirs, RootInode, "theirs", 0755, 0, 0, &dir, &attr))
					for name, ino := range map[string]*Ino{"file": &file, "gone": &other, "moved": &other, "read-only": &readOnly} {
						ok("create "+name, m.Create(theirs, dir, name, c.file, 0, 0, ino, &attr))
						ok("close", m.Close(theirs, *ino))
					}
					ok("mkdir", m.Mkdir(theirs, dir, "locked", 0755, 0, 0, &locked, &attr))
					ok("mkdir", m.Mkdir(theirs, dir, "empty", 0755, 0, 0, &other, &attr))
					ok("mkdir", m.Mkdir(theirs, dir, "away", 0755, 0, 0, &other, &attr))
					ok("lock a file", m.SetAttr(root, readOnly, SetAttrMode, 0, &Attr{Mode: 0444}))
					ok("lock a folder", m.SetAttr(root, locked, SetAttrMode, 0, &Attr{Mode: 0555}))
					// Sticky, as a shared folder on many systems: only the owner deletes there.
					ok("chmod", m.SetAttr(root, dir, SetAttrMode, 0, &Attr{Mode: 01000 | c.folder}))

					_, byKernel := c.ctx.(kernelChecked)
					open := func(ino Ino) syscall.Errno {
						var a Attr
						st := m.Open(c.ctx, ino, syscall.O_WRONLY, &a)
						if st == 0 {
							_ = m.Close(c.ctx, ino)
						}
						return st
					}
					var ino, made Ino
					for _, op := range []struct {
						name  string
						asked bool // JuiceFS checks this itself on a kernel mount too
						do    func() syscall.Errno
					}{
						{"new file", false, func() syscall.Errno { return m.Create(c.ctx, dir, "new", 0644, 0, 0, &made, &Attr{}) }},
						{"new folder", false, func() syscall.Errno { return m.Mkdir(c.ctx, dir, "sub", 0755, 0, 0, &ino, &Attr{}) }},
						{"write", false, func() syscall.Errno { return open(file) }},
						{"truncate", false, func() syscall.Errno { return m.Truncate(c.ctx, file, 0, 10, &Attr{}, false) }},
						{"mode", true, func() syscall.Errno { return m.SetAttr(c.ctx, file, SetAttrMode, 0, &Attr{Mode: 0640}) }},
						{"mode back", true, func() syscall.Errno { return m.SetAttr(c.ctx, file, SetAttrMode, 0, &Attr{Mode: 0604}) }},
						{"date", owner == 0, func() syscall.Errno {
							return m.SetAttr(c.ctx, file, SetAttrMtime|SetAttrAtime, 0, &Attr{Mtime: 1600000000, Atime: 1600000000})
						}},
						{"rename", true, func() syscall.Errno { return m.Rename(c.ctx, dir, "moved", dir, "moved-2", 0, &ino, &Attr{}) }},
						{"rename over", true, func() syscall.Errno { return m.Rename(c.ctx, dir, "moved-2", dir, "gone", 0, &ino, &Attr{}) }},
						{"delete", true, func() syscall.Errno { return m.Unlink(c.ctx, dir, "gone") }},
						{"touch", false, func() syscall.Errno { return m.SetAttr(c.ctx, readOnly, SetAttrMtimeNow|SetAttrAtimeNow, 0, &Attr{}) }},
						{"group", true, func() syscall.Errno { return m.SetAttr(c.ctx, file, SetAttrGID, 0, &Attr{Gid: 20}) }},
						{"move to another folder", true, func() syscall.Errno { return m.Rename(c.ctx, dir, "away", RootInode, "away", 0, &ino, &Attr{}) }},
						{"access list", true, func() syscall.Errno {
							return m.SetFacl(c.ctx, file, aclAPI.TypeAccess, &aclAPI.Rule{Owner: 6, Group: 0, Mask: 0xFFFF, Other: 4})
						}},
						{"delete a folder", true, func() syscall.Errno { return m.Rmdir(c.ctx, dir, "empty") }},
						{"unlock a file", true, func() syscall.Errno { return m.SetAttr(c.ctx, readOnly, SetAttrMode, 0, &Attr{Mode: 0444 | 01000}) }},
					} {
						st := op.do()
						switch {
						case one && st != 0:
							t.Errorf("%s by user %d of a thing of user %d: %v", op.name, me, owner, st)
						case !one && st == 0 && (op.asked || !byKernel):
							t.Errorf("%s was allowed without --one-owner", op.name)
						}
					}
					if !one {
						return
					}
					ok("attributes", m.GetAttr(root, file, &attr))
					if attr.Uid != owner || attr.Mtime != 1600000000 || attr.Mode != 0604 {
						t.Errorf("the changed file has owner %d, date %d, mode %o", attr.Uid, attr.Mtime, attr.Mode)
					}
					ok("attributes", m.GetAttr(root, made, &attr))
					if attr.Uid != me {
						t.Errorf("a new file belongs to %d, not to the user who made it", attr.Uid)
					}
					// The owner's number. A kernel mount calls every file the user's own, so
					// it lets a chown to the own number through (cp -p, chown).
					for _, thing := range []Ino{file, readOnly, locked} {
						ok("chown to myself", m.SetAttr(c.ctx, thing, SetAttrUID, 0, &Attr{Uid: me}))
						ok("chown to myself with the group", m.SetAttr(c.ctx, thing, SetAttrUID|SetAttrGID, 0, &Attr{Uid: me, Gid: 20}))
						if st := m.SetAttr(c.ctx, thing, SetAttrUID, 0, &Attr{Uid: 7}); st != syscall.EPERM {
							t.Errorf("a new owner: %v", st)
						}
						ok("attributes", m.GetAttr(root, thing, &attr))
						if attr.Uid != owner {
							t.Errorf("a chown gave the thing of user %d to user %d", owner, attr.Uid)
						}
					}
					ok("chown by root", m.SetAttr(root, file, SetAttrUID, 0, &Attr{Uid: 7}))
					ok("attributes", m.GetAttr(root, file, &attr))
					if attr.Uid != 7 {
						t.Errorf("root gave the file to user 7, it has %d", attr.Uid)
					}
					if byKernel {
						return // the kernel refuses these before JuiceFS sees them
					}
					if st := open(readOnly); st != syscall.EACCES {
						t.Errorf("write to a read-only file of user %d: %v", owner, st)
					}
					if st := m.Create(c.ctx, locked, "new", 0644, 0, 0, &ino, &Attr{}); st != syscall.EACCES {
						t.Errorf("new file in a read-only folder of user %d: %v", owner, st)
					}
				})
			}
		}
	}
}
