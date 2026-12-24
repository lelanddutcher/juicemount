package metadata

import (
	"slices"
	"testing"
	"time"
)

// One file can have several numbers (NoteFileInode).
func TestSameFile(t *testing.T) {
	const local, other, third = 1<<63 | 5, 1<<63 | 6, 1<<63 | 7
	s := &Store{}
	if _, known := s.FileOnVolume(local); known {
		t.Error("a local number is known on the volume")
	}
	s.NoteFileInode("a", local, 100)
	s.NoteFileInode("a", 100, 200) // our next save got a new inode
	s.NoteFileInode("b", other, 300)
	same := func(a, b uint64, want bool) {
		t.Helper()
		if got := s.SameFile(a, b); got != want {
			t.Errorf("SameFile(%x, %x) = %v, want %v", a, b, got, want)
		}
	}
	same(local, 100, true)
	same(local, 200, true)
	same(100, 200, true)
	same(200, local, true)
	same(local, 300, false)
	same(200, 300, false)
	same(7, 7, true)
	same(7, 8, false)
	if inode, known := s.FileOnVolume(local); inode != 200 || !known {
		t.Errorf("the file is %d on the volume now (known %v), want 200", inode, known)
	}
	s.AdoptFileInode("a", local, 900) // known already
	same(local, 900, false)
	// Two numbers were seen for one file before our save told that they are one.
	s.NoteFileInode("a", third, 400)
	s.NoteFileInode("a", 400, 500)
	s.NoteFileInode("a", local, 400)
	for _, n := range []uint64{local, 100, 200, 400, 500, third} {
		same(n, 500, true)
		same(third, n, true)
		same(n, other, false)
		if inode, _ := s.FileOnVolume(n); inode != 500 {
			t.Errorf("%x is %d on the volume, want 500", n, inode)
		}
	}
}

// Our app saves over one file all day. Each number still leads to the file in
// one step.
func TestEachNumberLeadsToItsFileInOneStep(t *testing.T) {
	const local, first, saves = 1<<63 | 5, 1000, 10000
	s := &Store{}
	s.NoteFileInode("a", local, first)
	for n := uint64(1); n <= saves; n++ {
		save := uint64(local)
		if n%2 == 0 { // the row's number at that time
			save = first + n - 1
		}
		s.NoteFileInode("a", save, first+n)
	}
	for n := uint64(1); n <= saves; n++ {
		if id := s.fileInodes.volume[first+n]; id != first {
			t.Fatalf("save %d leads to %d, want %d", n, id, first)
		}
	}
	if now, _ := s.FileOnVolume(local); now != first+saves || !s.SameFile(local, first+saves/2) {
		t.Errorf("the file is %d on the volume, want %d", now, first+saves)
	}
}

// Many more files get a handle than the table holds. A handle that still leads
// to its file stays, and what is known about its file stays with it. The others
// go, and leave nothing behind.
func TestFileIdentityLivesWithItsHandle(t *testing.T) {
	limit := maxSyntheticHandles
	maxSyntheticHandles = 1000
	defer func() { maxSyntheticHandles = limit }()
	const alias, atName, gone, renamed = 1<<63 | 1, 1<<63 | 2, 1<<63 | 3, 1<<63 | 4
	s := openTestStore(t)
	now := time.Now()
	for i, name := range []string{"alias", "atName", "gone", "renamed"} {
		s.RecordSyntheticHandle(1<<63|uint64(i+1), name)
		s.NoteFileInode(name, 1<<63|uint64(i+1), uint64(101+i))
	}
	insert := func(name string, inode uint64) {
		t.Helper()
		if err := s.Insert(MakeEntry(name, false, 5, now, inode)); err != nil {
			t.Fatal(err)
		}
	}
	insert("alias", alias)
	insert("alias", 101) // the feed: the old number leads to the new row
	insert("atName", 102)
	insert("gone", 900) // another client's file has the name
	insert("moved", renamed)
	insert("moved", 104)
	for i := uint64(0); i < 10000; i++ {
		s.RecordSyntheticHandle(1<<63|1<<40|i, "other")
		s.NoteFileInode("other", 1<<63|1<<40|i, 1<<41|i)
	}
	for number, inode := range map[uint64]uint64{alias: 101, atName: 102, renamed: 104} {
		if _, held := s.SyntheticHandlePath(number); !held || !s.SameFile(number, inode) {
			t.Errorf("handle %x is held: %v, is of its file: %v", number, held, s.SameFile(number, inode))
		}
	}
	if _, held := s.SyntheticHandlePath(gone); held {
		t.Error("a handle that leads to no file is still held")
	}
	if handles, files, order := len(s.syntheticHandles), len(s.fileInodes.local), len(s.syntheticOrder); handles > 1000 || files != handles || order != handles {
		t.Errorf("%d handles, %d with a file, %d in order; want at most 1000 of each, all with their file", handles, files, order)
	}
	// A number that no handle carries takes no room.
	s.mu.Lock()
	s.noteFileLocked("", 1<<63|1<<50, 7)
	s.mu.Unlock()
	if s.SameFile(1<<63|1<<50, 7) {
		t.Error("a number without a handle has an entry")
	}
}

// Our save by rename waits. A folder read brings back the row of the file that
// it replaces. The upload ends: the row must get the uploaded file's inode with
// its size and date, or a new LOOKUP gives the replaced file's handle.
func TestEndOfAnUploadMovesTheRowToTheUploadedFile(t *testing.T) {
	const name, uploaded = "cut.mov", uint64(77)
	const save, eventNumber = 1<<63 | 9, 1<<63 | 10
	for _, tc := range []struct {
		what           string
		row, save, was uint64 // the row's number, the save's, an inode known for the save
		want           uint64
	}{
		{"a folder read brought the replaced file back", 42, save, 0, uploaded},
		{"another client's event is in the row", eventNumber, save, 0, uploaded},
		{"the row is the save's", save, save, 0, save},
		{"the save's number is not known, the row is local", save, 0, 0, save},
		{"the save's number is not known, the row is the replaced file's", 42, 0, 0, uploaded},
		{"a save over the file, uploaded as a new one", 42, 42, 0, uploaded},
		{"the row has a former inode of the save's file", 42, save, 42, uploaded},
		{"a local row of a file that the save replaced", save, save, 42, save},
	} {
		t.Run(tc.what, func(t *testing.T) {
			s, spool := openStoreWithSpool(t)
			id := seedReadyRow(t, s, spool, name, 4096)
			if err := s.Insert(MakeEntry(name, false, 100, time.Unix(1700000000, 0), tc.row)); err != nil {
				t.Fatal(err)
			}
			if tc.was != 0 {
				s.NoteFileInode(name, tc.save, tc.was)
			}
			before := s.LookupByPath(name)
			var dropped []uint64
			s.SetOnScanContentInvalidated(func(_ string, inode uint64) { dropped = append(dropped, inode) })
			mtime := time.Unix(1700000500, 0)
			result, err := s.DrainComplete(DrainCommitItem{SpoolID: id, NFSPath: name, SpoolFile: "/spool/files/" + name, Size: 4096, Mtime: mtime, BackingIdentity: "1:77", Inode: tc.save})
			if err != nil || !result.Done {
				t.Fatalf("%+v, %v", result, err)
			}
			row := s.LookupByPath(name)
			var durable int64
			if err := s.DB().QueryRow(`SELECT inode FROM entries WHERE path=?`, name).Scan(&durable); err != nil {
				t.Fatal(err)
			}
			if row.Inode != tc.want || uint64(durable) != tc.want || row.Size != 4096 || !row.Mtime.Equal(mtime) {
				t.Errorf("the row has inode %x (SQLite %x), %d bytes, %v; want inode %x, 4096 bytes, %v", row.Inode, uint64(durable), row.Size, row.Mtime, tc.want, mtime)
			}
			if row.MtimeNsecKnown {
				t.Error("the row claims to know the fraction of the second; the upload reports whole seconds")
			}
			if result.Inode != row.Inode || result.Published != row.Version || row.Version.Revision != before.Version.Revision+1 || row.Version.Incarnation != before.Version.Incarnation {
				t.Errorf("the result has inode %x and %+v, the row %x and %+v, before %+v", result.Inode, result.Published, row.Inode, row.Version, before.Version)
			}
			if files := s.subtreeFiles["."]; files != 1 || s.subtreeBytes["."] != 4096 {
				t.Errorf("the folder counts %d files and %d bytes, want 1 and 4096", files, s.subtreeBytes["."])
			}
			var wantDropped []uint64
			own := tc.row == tc.save || tc.row == tc.was // the row was of the save's file
			if tc.was != 0 {
				wantDropped = []uint64{tc.was}
			}
			if tc.want != tc.row {
				wantDropped = []uint64{tc.row}
				if at := s.LookupByInode(tc.row); at == nil || at.Path != name {
					t.Errorf("the replaced file's handle leads to %+v, want the name", at)
				}
				if s.SameFile(tc.row, uploaded) != own {
					t.Errorf("the file of the row and the uploaded one are said to be one file: %v", !own)
				}
				if shown := s.ShownInode(uploaded); own && shown != tc.row {
					t.Errorf("programs see number %x, before the upload it was %x", shown, tc.row)
				}
			}
			if !slices.Equal(dropped, wantDropped) {
				t.Errorf("caches dropped for %x, want %x", dropped, wantDropped)
			}
			number := tc.save
			if number == 0 && tc.row&localInode != 0 {
				number = tc.row
			}
			if number != 0 && !s.SameFile(number, uploaded) {
				t.Errorf("the save's number %x is not known to be the uploaded file", number)
			}
			if err := s.ApplyLegacyDrainEffects(DrainCommitItem{SpoolID: id, NFSPath: name, SpoolFile: "/spool/files/" + name, Size: 4096, Mtime: mtime, BackingIdentity: "1:77"}, result, func(DrainCommitResult) {}); err != nil {
				t.Errorf("the rest of the completion refuses the row: %v", err)
			}
		})
	}
}

// The end of an upload leaves the row's number alone if the upload did not say
// which file it made, and in a row that is not of a file.
func TestEndOfAnUploadKeepsARowItCannotMove(t *testing.T) {
	for _, tc := range []struct {
		what    string
		folder  bool
		backing string
	}{{"no inode reported", false, ""}, {"the row is a folder", true, "1:77"}} {
		t.Run(tc.what, func(t *testing.T) {
			s, spool := openStoreWithSpool(t)
			id := seedReadyRow(t, s, spool, "cut.mov", 4096)
			if err := s.Insert(MakeEntry("cut.mov", tc.folder, 100, time.Unix(1700000000, 0), 42)); err != nil {
				t.Fatal(err)
			}
			if result, err := s.DrainComplete(DrainCommitItem{SpoolID: id, NFSPath: "cut.mov", SpoolFile: "/spool/files/cut.mov", Size: 4096, Mtime: time.Unix(1700000500, 0), BackingIdentity: tc.backing, Inode: 1<<63 | 9}); err != nil || !result.Done {
				t.Fatalf("%+v, %v", result, err)
			}
			if row := s.LookupByPath("cut.mov"); row.Inode != 42 || row.IsDir != tc.folder {
				t.Errorf("the row is %+v, want inode 42", row)
			}
		})
	}
}
