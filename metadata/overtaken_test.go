package metadata

import (
	"encoding/binary"
	"path/filepath"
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
				if err := rc.reconcileDir(1); err != nil {
					t.Fatal(err)
				}
				var fresh []int64
				var again []uint64 // what the feed will read again
				store.SetOnFreshSize(func(p string, size int64) { fresh = append(fresh, size) })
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
				if feed == "folder" {
					rc.ownedDeferrals.mu.Lock()
					for inode := range rc.ownedDeferrals.dirs {
						again = append(again, inode)
					}
					rc.ownedDeferrals.mu.Unlock()
				}
				if len(again) != 1 {
					t.Fatalf("to read again: %v, want the file or its folder", again)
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
