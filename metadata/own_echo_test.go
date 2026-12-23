package metadata

import (
	"io/fs"
	"testing"
	"time"
)

// Only this client's own events are known already. The same event from another
// client, or from a version that does not name itself, still applies.
func TestOnlyTheOwnEchoIsIgnored(t *testing.T) {
	for origin, stays := range map[string]bool{"me": true, "other": false, "": false} {
		for _, evt := range []MetadataEvent{
			{Op: "delete", Path: "x", Origin: origin},
			{Op: "rename", OldPath: "x", Path: "y", Inode: 9, Origin: origin},
		} {
			s := openTestStore(t)
			if err := s.Insert(MakeEntry("x", false, 5, time.Now(), 9)); err != nil {
				t.Fatal(err)
			}
			rc := &RedisClient{store: s, origin: "me"}
			rc.applyEvent(evt)
			if got := s.LookupByPath("x") != nil; got != stays {
				t.Errorf("%s from %q: x stays %v, want %v", evt.Op, origin, got, stays)
			}
		}
	}
}

// echoClient is a client that is called "me". read reports the folders it asks
// the push to read.
func echoClient(t *testing.T, rows ...*Entry) (rc *RedisClient, read chan uint64) {
	t.Helper()
	old := attrRetryBase
	attrRetryBase = time.Millisecond
	s := openTestStore(t)
	for _, e := range append([]*Entry{MakeEntry("dir", true, 0, time.Now(), 2), MakeEntry("to", true, 0, time.Now(), 3)}, rows...) {
		if err := s.Insert(e); err != nil {
			t.Fatal(err)
		}
	}
	rc = &RedisClient{store: s, origin: "me", stopCh: make(chan struct{})}
	t.Cleanup(func() { close(rc.stopCh); attrRetryBase = old })
	read = make(chan uint64, 16)
	requeue := requeueFunc(func(dir uint64) { read <- dir })
	rc.keyspaceRequeue.Store(&requeue)
	return rc, read
}

// Another client's older event arrives between our change and its echo, and
// overwrites our row. The echo shows it: the folder is read again.
func TestOwnEchoRepairsAWrongRow(t *testing.T) {
	now := time.Now()
	link := MakeEntry("dir/x", false, 0, now, 7)
	link.Mode = fs.ModeSymlink | 0o644
	for _, tc := range []struct {
		name  string
		ours  *Entry
		older *MetadataEvent
		echo  MetadataEvent
		read  uint64 // the folder; 0: none
	}{
		{"rename over a file", MakeEntry("dir/x", false, 10, now, 7),
			&MetadataEvent{Op: "create", Path: "dir/x", Inode: 5, Size: 20},
			MetadataEvent{Op: "rename", OldPath: "a", Path: "dir/x", Inode: 7, Size: 10}, 2},
		{"rename, and the row is gone", MakeEntry("dir/x", false, 10, now, 7),
			&MetadataEvent{Op: "delete", Path: "dir/x"},
			MetadataEvent{Op: "rename", OldPath: "a", Path: "dir/x", Inode: 7, Size: 10}, 2},
		{"write in place", MakeEntry("dir/x", false, 10, now, 7),
			&MetadataEvent{Op: "create", Path: "dir/x", Inode: 7, Size: 50},
			MetadataEvent{Op: "create", Path: "dir/x", Inode: 7, Size: 10}, 2},
		{"new folder", MakeEntry("dir/x", true, 0, now, 7),
			&MetadataEvent{Op: "create", Path: "dir/x", Inode: 5, IsDir: true},
			MetadataEvent{Op: "create", Path: "dir/x", Inode: 7, IsDir: true}, 2},
		{"delete", nil,
			&MetadataEvent{Op: "create", Path: "dir/x", Inode: 5, Size: 20},
			MetadataEvent{Op: "delete", Path: "dir/x", Inode: 7}, 2},
		{"rename away", nil,
			&MetadataEvent{Op: "create", Path: "dir/x", Inode: 7, Size: 20},
			MetadataEvent{Op: "rename", OldPath: "dir/x", Path: "dir/x2", Inode: 7}, 2},

		{"a right row", MakeEntry("dir/x", false, 10, now, 7), nil,
			MetadataEvent{Op: "rename", OldPath: "a", Path: "dir/x", Inode: 7, Size: 10}, 0},
		{"a right folder", MakeEntry("dir/x", true, 4096, now, 7), nil,
			MetadataEvent{Op: "create", Path: "dir/x", Inode: 7, IsDir: true}, 0},
		{"a right symlink", link, nil,
			MetadataEvent{Op: "create", Path: "dir/x", Inode: 7, Size: 3, IsSymlink: true}, 0},
		{"moved to the trash, which is not listed", nil, nil,
			MetadataEvent{Op: "rename", OldPath: "a", Path: ".trash/x", Inode: 7, Size: 10}, 0},
		{"a newer save waits at the name", MakeEntry("dir/waits", false, 99, now, 8), nil,
			MetadataEvent{Op: "rename", OldPath: "a", Path: "dir/waits", Inode: 7, Size: 10}, 0},
		{"a new save waits at the deleted name", MakeEntry("dir/waits", false, 99, now, 8), nil,
			MetadataEvent{Op: "delete", Path: "dir/waits", Inode: 7}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rows []*Entry
			if tc.ours != nil {
				rows = append(rows, tc.ours)
			}
			rc, read := echoClient(t, rows...)
			rc.SetSpoolGuard(func(p string) bool { return p == "dir/waits" })
			if tc.older != nil {
				tc.older.Origin = "other"
				rc.applyEvent(*tc.older)
			}
			at := tc.echo.Path
			if tc.echo.Op == "rename" && tc.ours == nil {
				at = tc.echo.OldPath
			}
			before := rc.store.LookupByPath(at)
			tc.echo.Origin = "me"
			rc.applyEvent(tc.echo)
			if after := rc.store.LookupByPath(at); (before == nil) != (after == nil) ||
				before != nil && (before.Inode != after.Inode || before.Size != after.Size || before.Version != after.Version) {
				t.Errorf("our own event changed the row %+v to %+v", before, after)
			}
			if tc.read == 0 {
				rc.ownedDeferrals.mu.Lock()
				defer rc.ownedDeferrals.mu.Unlock()
				if rc.ownedDeferrals.armed || len(read) != 0 {
					t.Error("a folder is read for a row that is right")
				}
				return
			}
			select {
			case dir := <-read:
				if dir != tc.read {
					t.Errorf("read folder %d, want %d", dir, tc.read)
				}
			case <-time.After(30 * time.Second):
				t.Error("the folder was not read again")
			}
		})
	}
}

// Our next WRITE has often changed the row before the echo of the last one
// arrives. With the attribute push only that file is read, not its folder.
func TestOwnWriteEchoReadsOnlyTheFile(t *testing.T) {
	rc, folders := echoClient(t, MakeEntry("dir/x", false, 50, time.Now(), 7))
	files := make(chan uint64, 1)
	requeue := requeueFunc(func(inode uint64) { files <- inode })
	rc.attrRequeue.Store(&requeue)
	rc.applyEvent(MetadataEvent{Op: "create", Path: "dir/x", Inode: 7, Size: 10, Origin: "me"})
	select {
	case inode := <-files:
		if inode != 7 || len(folders) != 0 {
			t.Errorf("read file %d and %d folders", inode, len(folders))
		}
	case <-time.After(30 * time.Second):
		t.Error("the file was not read again")
	}
}

// Without a push session nobody reads the folder. A deleted file that another
// client's older event brought back goes at once.
func TestOwnDeleteEchoNeedsNoPushSession(t *testing.T) {
	rc, _ := echoClient(t)
	rc.keyspaceRequeue.Store(nil)
	rc.applyEvent(MetadataEvent{Op: "create", Path: "dir/x", Inode: 9, Origin: "other"})
	rc.applyEvent(MetadataEvent{Op: "delete", Path: "dir/x", Inode: 9, Origin: "me"})
	if e := rc.store.LookupByPath("dir/x"); e != nil {
		t.Errorf("the deleted file is listed: %+v", e)
	}
	if n, err := rc.store.ListChildren("dir"); err != nil || len(n) != 0 {
		t.Errorf("the folder lists %d files (%v)", len(n), err)
	}
}

// The Mac's NFS client reads a folder again when its change time moved. Our own
// change must move it, although it changes no row.
func TestOwnEchoMovesTheFoldersChangeTime(t *testing.T) {
	for _, tc := range []struct {
		evt     MetadataEvent
		folders []string
	}{
		{MetadataEvent{Op: "create", Path: "dir/x", Inode: 7}, []string{"dir"}},
		{MetadataEvent{Op: "delete", Path: "dir/x", Inode: 7}, []string{"dir"}},
		{MetadataEvent{Op: "rename", OldPath: "dir/x", Path: "to/x", Inode: 7}, []string{"dir", "to"}},
	} {
		rc, _ := echoClient(t)
		before := map[string]time.Time{}
		for _, dir := range tc.folders {
			before[dir] = rc.store.DirectoryVisibilityMtime(dir, time.Time{})
		}
		tc.evt.Origin = "me"
		rc.applyEvent(tc.evt)
		for _, dir := range tc.folders {
			if now := rc.store.DirectoryVisibilityMtime(dir, time.Time{}); !now.After(before[dir]) {
				t.Errorf("%s %s: the change time of %s stays %v", tc.evt.Op, tc.evt.Path, dir, now)
			}
		}
	}
}

// After an upload this client tells everyone, itself too, to read the folder.
func TestOwnReconcileEventReadsTheFolder(t *testing.T) {
	rc, read := echoClient(t)
	rc.applyEvent(MetadataEvent{Op: "reconcile", Path: "dir/x", Origin: "me"})
	select {
	case dir := <-read:
		if dir != 2 {
			t.Errorf("read folder %d, want 2", dir)
		}
	case <-time.After(30 * time.Second):
		t.Error("the folder was not read")
	}
}

// Another client renames d to e and makes a new d. One folder read brings both,
// in any order. The number of the old d first leads to the new d, and that must
// not make the new d's row go when e's arrives.
func TestNewFolderAtTheOldNameOfARenamedOneIsListed(t *testing.T) {
	now := time.Now()
	for _, order := range [][]*Entry{
		{MakeEntry("d", true, 0, now, 20), MakeEntry("e", true, 0, now, 10)},
		{MakeEntry("e", true, 0, now, 10), MakeEntry("d", true, 0, now, 20)},
	} {
		s := openTestStore(t)
		if err := s.Insert(MakeEntry("d", true, 0, now, 10)); err != nil {
			t.Fatal(err)
		}
		for _, e := range order {
			if err := s.Insert(e); err != nil {
				t.Fatal(err)
			}
		}
		for name, inode := range map[string]uint64{"d": 20, "e": 10} {
			if e := s.LookupByPath(name); e == nil || e.Inode != inode {
				t.Errorf("first %s: %s is %+v, want inode %d", order[0].Path, name, e, inode)
			}
			if e := s.LookupByInode(inode); e == nil || e.Path != name {
				t.Errorf("first %s: inode %d leads to %+v, want %s", order[0].Path, inode, e, name)
			}
		}
	}
}
