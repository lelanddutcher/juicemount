package metadata

import (
	"encoding/binary"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// A feed reads a file from Redis while this client changes it. The answer is
// older than the mirror row: it must not land, and the file is read again.
func TestReadOvertakenByALocalChangeIsReadAgain(t *testing.T) {
	const name = "media.mov"
	for _, feed := range []string{"attribute push", "folder"} {
		for _, change := range []string{"write in place", "replace"} {
			t.Run(feed+"/"+change, func(t *testing.T) {
				store, err := Open(filepath.Join(t.TempDir(), "mirror.db"))
				if err != nil {
					t.Fatal(err)
				}
				defer store.Close()
				inode, attr := uint32(42), encodeTestAttr(1700000000, 4096)
				var during func()
				rc := &RedisClient{
					store: store, stopCh: make(chan struct{}),
					testReadDirRaw: func(uint64) (map[string]string, error) {
						value := make([]byte, 9)
						value[0] = jfsTypeFile
						binary.BigEndian.PutUint32(value[5:], inode)
						return map[string]string{name: string(value)}, nil
					},
					testReadAttrs: func(keys []string) ([]interface{}, error) {
						answer := string(attr)
						if during != nil {
							during()
						}
						out := make([]interface{}, len(keys))
						for i := range keys {
							out[i] = answer
						}
						return out, nil
					},
				}
				defer close(rc.stopCh)
				push := requeueFunc(func(uint64) {})
				rc.attrRequeue.Store(&push)
				if err := rc.reconcileDir(1); err != nil {
					t.Fatal(err)
				}
				var fresh []int64
				var again []uint64 // what the feed will read again
				store.SetOnFreshSize(func(p string, size int64, proven bool) bool { fresh = append(fresh, size); return !proven })
				read := func() {
					t.Helper()
					if feed == "folder" {
						err = rc.reconcileDir(1)
					} else {
						gen, _, _ := rc.backendAdmission()
						_, again, err = rc.reconcileFileAttrsOwned([]uint64{42}, gen)
					}
					if err != nil {
						t.Fatal(err)
					}
				}

				at, wantInode, wantSize := time.Unix(1700000300, 0), uint64(42), int64(8192)
				attr = encodeTestAttr(1700000100, 4097) // the row to come is a change
				during = func() {
					if change == "replace" {
						wantInode, wantSize = 43, 9000
						err = store.Insert(MakeEntry(name, false, wantSize, at, wantInode))
					} else {
						err = store.SetSizeExact(name, wantSize, at)
					}
					if err != nil {
						t.Error(err)
					}
				}
				read()
				if row := store.LookupByPath(name); row.Size != wantSize || row.Inode != wantInode {
					t.Fatalf("an answer from before our change landed: inode %d, %d bytes; want %d, %d", row.Inode, row.Size, wantInode, wantSize)
				}
				if len(fresh) != 0 {
					t.Fatalf("reported as fresh: %v", fresh)
				}
				want := []uint64{42}
				if feed == "folder" {
					files, dirs := queuedAgain(rc)
					again = files
					if change == "replace" { // the new file has no row to read it by
						again, want = dirs, []uint64{1}
					} else if len(dirs) != 0 {
						t.Fatalf("one busy file makes the folder be read again: %v", dirs)
					}
				}
				if !slices.Equal(again, want) {
					t.Fatalf("to read again: %v, want %v", again, want)
				}

				// Nothing changes during the next read: any size lands, a smaller too.
				during, inode, attr = nil, uint32(wantInode), encodeTestAttr(1600000000, 700)
				if change == "replace" {
					feed = "folder" // the push asks for inode 42, which is gone
				}
				read()
				if row := store.LookupByPath(name); row.Size != 700 || len(fresh) != 1 || fresh[0] != 700 {
					t.Fatalf("another client's shorter version: %d bytes, fresh %v; want 700", row.Size, fresh)
				}
			})
		}
	}
}

// queuedAgain empties the queue of files and folders to read again.
func queuedAgain(rc *RedisClient) (files, dirs []uint64) {
	q := &rc.ownedDeferrals
	q.mu.Lock()
	defer q.mu.Unlock()
	for inode := range q.files {
		files = append(files, inode)
	}
	for inode := range q.dirs {
		dirs = append(dirs, inode)
	}
	clear(q.files)
	clear(q.dirs)
	return files, dirs
}

// oneFileFeed is a client whose Redis has one file in the root folder.
type oneFileFeed struct {
	*RedisClient
	inode  uint32
	size   int64
	during func() // runs when Redis has answered and the answer is on its way
}

func newOneFileFeed(t *testing.T) *oneFileFeed {
	t.Helper()
	store, err := Open(filepath.Join(t.TempDir(), "mirror.db"))
	if err != nil {
		t.Fatal(err)
	}
	f := &oneFileFeed{inode: 42, size: 4096}
	f.RedisClient = &RedisClient{
		store: store, stopCh: make(chan struct{}),
		testReadDirRaw: func(uint64) (map[string]string, error) {
			value := make([]byte, 9)
			value[0] = jfsTypeFile
			binary.BigEndian.PutUint32(value[5:], f.inode)
			return map[string]string{"media.mov": string(value)}, nil
		},
		testReadAttrs: func(keys []string) ([]interface{}, error) {
			answer := string(encodeTestAttr(1700000000, f.size))
			if f.during != nil {
				f.during()
			}
			return []interface{}{answer}, nil
		},
	}
	push := requeueFunc(func(uint64) {})
	f.attrRequeue.Store(&push)
	t.Cleanup(func() { close(f.stopCh); _ = store.Close() })
	if err := f.reconcileDir(1); err != nil {
		t.Fatal(err)
	}
	return f
}

// A row can change during a read and still have the size and file that Redis
// answered: a late event of our own set them. The answer lands, but it does not
// prove that Redis is past our last write. The file is read once more, and that
// read proves it, also when it changes nothing.
func TestAnswerOfTheRowsSizeProvesNothingIfTheRowMoved(t *testing.T) {
	for _, feed := range []string{"attribute push", "folder"} {
		t.Run(feed, func(t *testing.T) {
			f := newOneFileFeed(t)
			type report struct {
				size   int64
				proven bool
			}
			var got []report
			f.store.SetOnFreshSize(func(_ string, size int64, proven bool) bool {
				got = append(got, report{size, proven})
				return !proven
			})
			f.size = 5000
			f.during = func() { // our write to 6000, then the late event
				for _, size := range []int64{6000, 5000} {
					if err := f.store.SetSizeExact("media.mov", size, time.Unix(1700000300, 0)); err != nil {
						t.Error(err)
					}
				}
			}
			read := func(feed string) (again []uint64) {
				t.Helper()
				var err error
				if feed == "folder" {
					if err = f.reconcileDir(1); err == nil {
						var dirs []uint64
						if again, dirs = queuedAgain(f.RedisClient); len(dirs) != 0 {
							t.Errorf("folders to read again: %v", dirs)
						}
					}
				} else {
					gen, _, _ := f.backendAdmission()
					_, again, err = f.reconcileFileAttrsOwned([]uint64{42}, gen)
				}
				if err != nil {
					t.Fatal(err)
				}
				return again
			}
			if again := read(feed); !slices.Equal(got, []report{{5000, false}}) || !slices.Equal(again, []uint64{42}) {
				t.Fatalf("reported %v, to read again %v; want one unproven 5000, and the file", got, again)
			}
			f.during, got = nil, nil
			if again := read("attribute push"); !slices.Contains(got, report{5000, true}) || len(again) != 0 {
				t.Fatalf("the second read reported %v, to read again %v; want a proven 5000, nothing", got, again)
			}
		})
	}
}

// Our app writes one file all the time. Its folder is not read again for that.
// If only the folder can bring the row (a new inode), it is read a few times
// and then rarely.
func TestABusyFileDoesNotKeepItsFolderBeingRead(t *testing.T) {
	pause := overtakenDirPause
	overtakenDirPause = time.Hour
	defer func() { overtakenDirPause = pause }()
	for _, tc := range []struct {
		name  string
		inode uint64
		want  int
	}{{"written in place", 42, 0}, {"replaced", 43, publicationRaceBudget}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newOneFileFeed(t)
			grow := int64(5000)
			f.during = func() {
				grow++
				if err := f.store.Insert(MakeEntry("media.mov", false, grow, time.Unix(1700000300, 0), tc.inode)); err != nil {
					t.Error(err)
				}
			}
			folder := 0
			for range 10 {
				if err := f.reconcileDir(1); err != nil {
					t.Fatal(err)
				}
				if _, dirs := queuedAgain(f.RedisClient); len(dirs) != 0 {
					folder++
				}
			}
			if folder != tc.want {
				t.Errorf("10 reads of the folder asked %d times for one more, want %d", folder, tc.want)
			}
			// A read that nothing overtakes starts the count again.
			f.during = nil
			f.inode, f.size = uint32(tc.inode), 9000
			if err := f.reconcileDir(1); err != nil {
				t.Fatal(err)
			}
			if row := f.store.LookupByPath("media.mov"); row.Size != 9000 {
				t.Errorf("the row has %d bytes, want 9000", row.Size)
			}
			if n := f.ownedDeferrals.overtaken[1]; n != 0 {
				t.Errorf("count %d after a quiet read, want 0", n)
			}
		})
	}
}

// One file can have several numbers (NoteFileInode).
func TestSameFile(t *testing.T) {
	const local, other = 1<<63 | 5, 1<<63 | 6
	s := &Store{}
	if _, known := s.FileOnVolume(local); known {
		t.Error("a local number is known on the volume")
	}
	s.NoteFileInode(local, 100)
	s.NoteFileInode(100, 200) // our next save got a new inode
	s.NoteFileInode(other, 300)
	for _, tc := range []struct {
		a, b uint64
		want bool
	}{{local, 100, true}, {local, 200, true}, {100, 200, true}, {200, local, true}, {local, 300, false}, {200, 300, false}, {7, 7, true}, {7, 8, false}} {
		if got := s.SameFile(tc.a, tc.b); got != tc.want {
			t.Errorf("SameFile(%x, %x) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
	s.AdoptFileInode(local, 900) // known already
	if s.SameFile(local, 900) {
		t.Error("a second inode was adopted")
	}
	// A file system that uses a number again (JuiceFS does not): no loop.
	s.NoteFileInode(200, 100)
	s.NoteFileInode(300, 100)
	s.NoteFileInode(100, 300)
	if !s.SameFile(100, 300) {
		t.Error("300 is not the file 100")
	}
	// The record is bounded; the newest entries stay.
	for i := uint64(1000); i < 1000+maxFileIdentities+10; i++ {
		s.NoteFileInode(1<<63|i, 1<<40|i)
	}
	if n := len(s.fileInodes.next); n > maxFileIdentities {
		t.Errorf("%d entries, want at most %d", n, maxFileIdentities)
	}
	if last := uint64(1000 + maxFileIdentities); !s.SameFile(1<<63|last, 1<<40|last) {
		t.Error("a new entry was dropped")
	}
}

// Our own rename or delete ends while an answer about the old name is on its
// way. The answer must not bring the old name back: with a rename it would take
// the row of the new name away, because both have one inode.
func TestAnswerAboutANameWeRemovedDoesNotBringItBack(t *testing.T) {
	for _, feed := range []string{"attribute push", "folder"} {
		for _, change := range []string{"rename", "delete"} {
			t.Run(feed+"/"+change, func(t *testing.T) {
				f := newOneFileFeed(t)
				f.size = 5000 // the feed has something to report
				list, reads := f.testReadDirRaw, 0
				f.testReadDirRaw = func(dir uint64) (map[string]string, error) {
					reads++
					raw, err := list(dir)
					if f.during == nil { // Redis has our change too, if the folder is read again
						file := raw["media.mov"]
						delete(raw, "media.mov")
						if change == "rename" {
							raw["new.mov"] = file
						}
					}
					return raw, err
				}
				f.during = func() {
					f.during = nil
					var err error
					if change == "delete" {
						err = f.store.Delete("media.mov")
					} else if from, to, cerr := f.store.CaptureRename("media.mov", "new.mov"); cerr != nil {
						err = cerr
					} else {
						_, err = f.store.RenameExpected(from, to)
					}
					if err != nil {
						t.Error(err)
					}
				}
				var again []uint64
				var err error
				if feed == "folder" {
					if err = f.reconcileDir(1); err == nil {
						_, again = queuedAgain(f.RedisClient)
					}
				} else {
					gen, _, _ := f.backendAdmission()
					_, again, err = f.reconcileFileAttrsOwned([]uint64{42}, gen)
				}
				if err != nil {
					t.Fatal(err)
				}
				if row := f.store.LookupByPath("media.mov"); row != nil {
					t.Errorf("the old name is back: %+v", row)
				}
				if change == "rename" && f.store.LookupByPath("new.mov") == nil {
					t.Error("the new name is gone")
				}
				if len(again) != 1 && reads < 2 {
					t.Errorf("to read again: %v, want the file or its folder", again)
				}
			})
		}
	}
}
