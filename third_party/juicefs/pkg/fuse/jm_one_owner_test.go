package fuse

import (
	"os"
	"testing"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/vfs"

	"github.com/hanwen/go-fuse/v2/fuse"
)

// TestNonDarwinJMOneOwner: the kernel checks the rights with the owner that it is
// told. With --one-owner that is the user who runs the mount, without it the
// owner that the volume has.
func TestNonDarwinJMOneOwner(t *testing.T) {
	for one, want := range map[bool]uint32{true: uint32(os.Getuid()), false: 4711} {
		fs := &fileSystem{conf: &vfs.Config{Meta: &meta.Config{OneOwner: one}}, v: &vfs.VFS{}}
		entry := &meta.Entry{Inode: 7, Attr: &meta.Attr{Typ: meta.TypeDirectory, Uid: 4711, Gid: 12, Mode: 0750, Full: true}}
		var out fuse.EntryOut
		fs.replyEntry(&fuseContext{}, &out, entry)
		if out.Uid != want || out.Gid != 12 || out.Mode&0777 != 0750 {
			t.Errorf("one owner %v: owner %d, group %d, mode %o", one, out.Uid, out.Gid, out.Mode)
		}
		if entry.Attr.Uid != 4711 {
			t.Errorf("the entry itself changed to %d", entry.Attr.Uid)
		}
	}
}
