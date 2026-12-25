package metadata

import (
	"io/fs"
	"maps"
	"os"
	"slices"
	"testing"
	"time"
)

// An event with a temporary inode is about a save that is not uploaded yet, or
// about a file whose inode the sender does not know. The list must not promise its
// size: the server still has the former version. The folder is read instead.
func TestAnEventAboutAnUnsentSaveChangesNoRow(t *testing.T) {
	const temporary = 1<<63 | 5
	then := time.Unix(1700000000, 123)
	event := MetadataEvent{Size: 200, Mtime: 1700000900, Inode: temporary, Origin: "other"}
	was := map[string]string{"dir/x": "inode 7, 100 bytes"}
	for what, tc := range map[string]struct {
		op, path, old string
		want          map[string]string
		reads         []uint64
	}{
		"saved":                          {"create", "dir/x", "", was, []uint64{2}},
		"changed":                        {"update", "dir/x", "", was, []uint64{2}},
		"new":                            {"create", "dir/new", "", was, []uint64{2}},
		"its temporary file gets a name": {"rename", "dir/x", "to/tmp", was, []uint64{2, 3}},
		// The file that we know moved. Its bytes are not those of the save.
		"renamed": {"rename", "dir/y", "dir/x", map[string]string{"dir/y": "inode 7, 100 bytes"}, []uint64{2}},
	} {
		t.Run(what, func(t *testing.T) {
			rc, _ := echoClient(t, MakeEntry("dir/x", false, 100, then, 7))
			var reads []uint64
			read := requeueFunc(func(inode uint64) { reads = append(reads, inode) })
			rc.keyspaceRequeue.Store(&read)
			evt := event
			evt.Op, evt.Path, evt.OldPath = tc.op, tc.path, tc.old
			rc.applyEvent(evt)
			if got := listed(t, rc.store, "dir"); !maps.Equal(got, tc.want) {
				t.Errorf("the folder lists %v, want %v", got, tc.want)
			}
			for name := range tc.want {
				if at := rc.store.LookupByPath(name).Mtime; !at.Equal(then) {
					t.Errorf("%s has the date %v, want %v", name, at, then)
				}
			}
			if slices.Sort(reads); !slices.Equal(slices.Compact(reads), tc.reads) {
				t.Errorf("the folders %v are read, want %v", reads, tc.reads)
			}
		})
	}
	// Without a push session nobody would read the folder. Folders and symlinks
	// have no bytes that could be missing.
	for what, evt := range map[string]MetadataEvent{
		"no push session": {Path: "dir/x"},
		"a folder":        {Path: "dir/new", IsDir: true},
		"a symlink":       {Path: "dir/new", IsSymlink: true},
	} {
		rc, _ := echoClient(t, MakeEntry("dir/x", false, 100, then, 7))
		if what == "no push session" {
			rc.keyspaceRequeue.Store(nil)
		}
		evt.Op, evt.Size, evt.Mtime, evt.Inode, evt.Origin = "create", 200, 1700000900, temporary, "other"
		rc.applyEvent(evt)
		e := rc.store.LookupByPath(evt.Path)
		if e == nil || e.Inode != temporary {
			t.Errorf("%s: the row is %+v, want the event's", what, e)
		} else if evt.IsSymlink && e.Mode&fs.ModeType != os.ModeSymlink {
			t.Errorf("%s: mode %v", what, e.Mode)
		}
	}
}
