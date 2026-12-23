package metadata

import (
	"fmt"
	"maps"
	"sync/atomic"
	"testing"
	"time"
)

// orders returns every order of n things.
func orders(n int) (all [][]int) {
	if n == 0 {
		return [][]int{nil}
	}
	for _, o := range orders(n - 1) {
		for at := range n {
			next := append(append(append([]int(nil), o[:at]...), n-1), o[at:]...)
			all = append(all, next)
		}
	}
	return all
}

func listed(t *testing.T, s *Store, dir string) map[string]string {
	t.Helper()
	rows, err := s.ListChildren(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, e := range rows {
		out[e.Path] = fmt.Sprintf("inode %d, %d bytes", e.Inode, e.Size)
	}
	return out
}

// What this Mac did itself is in its rows already. The echoes of it change no
// row, in whatever order they come, and when each comes twice.
func TestOwnEchoesInAnyOrder(t *testing.T) {
	now := time.Now()
	// x was made and renamed to y, a new x was made and written twice, z deleted.
	echoes := []MetadataEvent{
		{Op: "create", Path: "dir/x", Inode: 7, Size: 10},
		{Op: "rename", OldPath: "dir/x", Path: "dir/y", Inode: 7, Size: 10},
		{Op: "create", Path: "dir/x", Inode: 9, Size: 20},
		{Op: "create", Path: "dir/x", Inode: 9, Size: 30},
		{Op: "delete", Path: "dir/z", Inode: 8},
	}
	for _, order := range orders(len(echoes)) {
		rc, _ := echoClient(t, MakeEntry("dir/x", false, 30, now, 9), MakeEntry("dir/y", false, 10, now, 7))
		drop := requeueFunc(func(uint64) {})
		rc.keyspaceRequeue.Store(&drop)
		want := listed(t, rc.store, "dir")
		for _, i := range append(append([]int(nil), order...), order...) {
			evt := echoes[i]
			evt.Origin = "me"
			rc.applyEvent(evt)
		}
		if got := listed(t, rc.store, "dir"); !maps.Equal(got, want) {
			t.Fatalf("order %v twice: the folder lists %v, want %v", order, got, want)
		}
	}
}

// A teammate's events can come in a wrong order, and each twice. The rows are
// right then, or the folder is read again and becomes right.
func TestTeammatesEventsInAnyOrder(t *testing.T) {
	now := time.Now()
	for what, tc := range map[string]struct {
		before []*Entry
		events []MetadataEvent
		want   map[string]string
	}{
		"renamed aside and saved anew": {
			[]*Entry{MakeEntry("dir/x", false, 10, now, 7)},
			[]MetadataEvent{
				{Op: "rename", OldPath: "dir/x", Path: "dir/y", Inode: 7, Size: 10},
				{Op: "create", Path: "dir/x", Inode: 9, Size: 20},
				{Op: "delete", Path: "dir/y", Inode: 7},
			},
			map[string]string{"dir/x": "inode 9, 20 bytes"},
		},
		"written twice and renamed": {
			[]*Entry{MakeEntry("dir/x", false, 10, now, 7)},
			[]MetadataEvent{
				{Op: "create", Path: "dir/x", Inode: 7, Size: 20},
				{Op: "create", Path: "dir/x", Inode: 7, Size: 30},
				{Op: "rename", OldPath: "dir/x", Path: "dir/y", Inode: 7, Size: 30},
			},
			map[string]string{"dir/y": "inode 7, 30 bytes"},
		},
		"made and deleted": {
			nil,
			[]MetadataEvent{
				{Op: "create", Path: "dir/x", Inode: 7, Size: 20},
				{Op: "delete", Path: "dir/x", Inode: 7},
			},
			map[string]string{},
		},
	} {
		for _, times := range []int{1, 2} {
			for _, order := range orders(len(tc.events)) {
				var rows []*Entry
				for _, e := range tc.before {
					rows = append(rows, MakeEntry(e.Path, false, e.Size, e.Mtime, e.Inode))
				}
				rc, _ := echoClient(t, rows...)
				var reads atomic.Int64
				read := requeueFunc(func(uint64) { reads.Add(1) })
				rc.keyspaceRequeue.Store(&read)
				rc.attrRequeue.Store(&read)
				for range times {
					for _, i := range order {
						evt := tc.events[i]
						evt.Origin = "other"
						rc.applyEvent(evt)
					}
				}
				got := listed(t, rc.store, "dir")
				if maps.Equal(got, tc.want) || (times == 1 && deletedUnseen(tc.events, order)) {
					continue
				}
				for end := time.Now().Add(2 * time.Second); reads.Load() == 0 && time.Now().Before(end); {
					time.Sleep(5 * time.Millisecond)
				}
				if reads.Load() == 0 {
					t.Errorf("%s, order %v, %d times: the folder lists %v, want %v, and nobody reads it again", what, order, times, got, tc.want)
				}
			}
		}
	}
}

// deletedUnseen reports an order in which the delete of a file comes before the
// first event that names the file there. Nothing here tells that the later event
// is older; the folder read that the volume announces for each change does.
func deletedUnseen(events []MetadataEvent, order []int) bool {
	seen := map[string]bool{}
	for _, i := range order {
		if evt := events[i]; evt.Op == "delete" && !seen[evt.Path] {
			return true
		} else {
			seen[evt.Path] = true
		}
	}
	return false
}

// Our own echo below a folder that a teammate renames at the moment does not
// wait behind the rename. It would come out of there as a teammate's event.
func TestOwnEchoDoesNotWaitBehindAFolderRename(t *testing.T) {
	r := newPeerRig(t, openTestStore(t))
	r.rc.origin = "me"
	day1(t, r)
	moves := &r.rc.folderMoves
	moves.mu.Lock()
	moves.active = true
	moves.blockLocked("Day1")
	moves.mu.Unlock()
	waiting := func() int {
		moves.mu.Lock()
		defer moves.mu.Unlock()
		return len(moves.queue)
	}
	r.rc.applyEvent(MetadataEvent{Op: "create", Path: "Day1/clip1.mov", Inode: 11, Size: 5, Origin: "me"})
	if n := waiting(); n != 0 {
		t.Errorf("%d own echoes wait behind the rename", n)
	}
	r.rc.applyEvent(MetadataEvent{Op: "create", Path: "Day1/clip1.mov", Inode: 11, Size: 5, Origin: "other"})
	if n := waiting(); n != 1 {
		t.Errorf("precondition: %d of a teammate's events wait, want 1", n)
	}
	if e := r.s.LookupByPath("Day1/clip1.mov"); e.Size != 1000 {
		t.Errorf("our file is listed with %d bytes, want 1000", e.Size)
	}
	moves.mu.Lock()
	moves.active, moves.queue, moves.blocked = false, nil, nil
	moves.mu.Unlock()
}
