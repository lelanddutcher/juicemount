package nfs

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

// peerVolume is a handler over a folder that stands for the mount. Another
// client changes the folder; the mirror hears of it only when the test says so.
type peerVolume struct {
	t    *testing.T
	root string
	h    *JuiceMountHandler
	fs   *juiceFS
}

func newPeerVolume(t *testing.T) *peerVolume {
	t.Helper()
	v := &peerVolume{t: t, root: t.TempDir()}
	v.h = NewHandler(newMetaPathStore(t), v.root)
	t.Cleanup(func() { v.h.StopHandler() })
	v.fs = &juiceFS{handler: v.h}
	return v
}

func (v *peerVolume) inode(name string) uint64 {
	v.t.Helper()
	fi, err := os.Lstat(filepath.Join(v.root, name))
	if err != nil {
		v.t.Fatal(err)
	}
	return statInode(fi)
}

func (v *peerVolume) write(name string, body []byte) uint64 {
	v.t.Helper()
	if err := os.WriteFile(filepath.Join(v.root, name), body, 0o644); err != nil {
		v.t.Fatal(err)
	}
	return v.inode(name)
}

// mirror publishes name's present state, as the feed does.
func (v *peerVolume) mirror(name string) {
	v.t.Helper()
	fi, err := os.Lstat(filepath.Join(v.root, name))
	if err != nil {
		v.t.Fatal(err)
	}
	if err := v.h.store.Insert(entryOf(name, fi)); err != nil {
		v.t.Fatal(err)
	}
}

func (v *peerVolume) replace(name string, body []byte) uint64 {
	v.t.Helper()
	ino := v.write(".incoming", body)
	if err := os.Rename(filepath.Join(v.root, ".incoming"), filepath.Join(v.root, name)); err != nil {
		v.t.Fatal(err)
	}
	return ino
}

func readFile(f io.ReaderAt, size int) ([]byte, error) {
	buf := make([]byte, size)
	n, err := f.ReadAt(buf, 0)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return buf[:n], err
}

func TestReadOfAFileAnotherClientReplaced(t *testing.T) {
	first, second := []byte("version one"), []byte("version two, which is longer")
	for _, opened := range []string{"before the replace", "after the replace"} {
		t.Run("opened "+opened, func(t *testing.T) {
			v := newPeerVolume(t)
			v.write("cut.prproj", first)
			v.mirror("cut.prproj")
			// With the SSD reader on, an open defers the volume's open to the
			// first miss. Build that handle for the first case.
			row := v.h.store.LookupByPath("cut.prproj")
			f := &cachedFile{name: "cut.prproj", handler: v.h, reads: v.h.reads, inode: row.Inode, fileSize: row.Size,
				fusePath: filepath.Join(v.root, "cut.prproj"), cachedInfo: &snapshotFileInfo{name: "cut.prproj", size: row.Size, inode: row.Inode}}
			ino := v.replace("cut.prproj", second)
			var got []byte
			var err error
			if opened == "before the replace" {
				if size, serr := f.AuthoritativeSize(); serr != nil || size != int64(len(second)) {
					t.Errorf("size = %d, %v, want %d", size, serr, len(second))
				}
				got, err = readFile(f, 64)
				if info := f.CachedInfo(); info.Size() != int64(len(second)) {
					t.Errorf("the reply carries size %d, want the new file's", info.Size())
				}
				if err := f.Close(); err != nil {
					t.Error(err)
				}
			} else {
				bf, oerr := v.fs.Open("cut.prproj")
				if oerr != nil {
					t.Fatal(oerr)
				}
				defer bf.Close()
				got, err = readFile(bf, 64)
			}
			if err != nil || !bytes.Equal(got, second) {
				t.Fatalf("read = %q, %v, want the new file", got, err)
			}
			if row := v.h.store.LookupByPath("cut.prproj"); row.Inode != ino || row.Size != int64(len(second)) {
				t.Errorf("mirror row = inode %d, %d bytes, want inode %d, %d bytes", row.Inode, row.Size, ino, len(second))
			}
		})
	}
}

// The event is here before the mount: the kernel keeps the old name for up to
// its entry timeout. The read waits; it never puts the old file back.
func TestReadWaitsForAMountThatIsBehind(t *testing.T) {
	v := newPeerVolume(t)
	v.write("cut.prproj", []byte("old"))
	v.mirror("cut.prproj")
	incoming := v.write(".incoming", []byte("new body"))
	event := metadata.MakeEntry("cut.prproj", false, 8, time.Now(), incoming)
	if _, err := v.h.store.InsertFromFeed(event); err != nil {
		t.Fatal(err)
	}

	defer func(d time.Duration) { replacedWait = d }(replacedWait)
	replacedWait = 150 * time.Millisecond
	_, err := v.fs.Open("cut.prproj")
	if !errors.Is(err, errBackendBlip) {
		t.Errorf("the mount never caught up: open = %v, want the retryable error", err)
	}
	if row := v.h.store.LookupByPath("cut.prproj"); row.Inode != incoming {
		t.Fatalf("the old file came back: row = %+v", row)
	}

	replacedWait = 5 * time.Second
	moved := make(chan error, 1)
	go func() {
		time.Sleep(250 * time.Millisecond)
		moved <- os.Rename(filepath.Join(v.root, ".incoming"), filepath.Join(v.root, "cut.prproj"))
	}()
	f, err := v.fs.Open("cut.prproj")
	if merr := <-moved; merr != nil {
		t.Fatal(merr)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if got, err := readFile(f, 64); err != nil || string(got) != "new body" {
		t.Errorf("read = %q, %v, want the new body", got, err)
	}
}

// A client keeps the handle of a file that was deleted and written anew.
func TestOldHandleDoesNotBringADeletedFileBack(t *testing.T) {
	v := newPeerVolume(t)
	const name = "final.mov"
	old := v.write(name, make([]byte, 1000))
	v.mirror(name)
	handle := v.h.ToHandle(v.fs, []string{name})
	next := v.replace(name, make([]byte, 5000))
	if next == old {
		t.Skip("the file system reused the inode")
	}
	v.h.store.DeleteFromCache(name)
	if err := v.h.store.Delete(name); err != nil {
		t.Fatal(err)
	}
	v.mirror(name)
	if _, parts, err := v.h.FromHandle(handle); err == nil {
		t.Errorf("the deleted file's handle resolves to %v, want stale", parts)
	}
	fi, err := v.fs.Stat(name)
	if err != nil || fi.Size() != 5000 {
		t.Errorf("stat = %v, %v, want 5000 bytes", fi, err)
	}
	if row := v.h.store.LookupByPath(name); row.Inode != next {
		t.Errorf("row = %+v, want inode %d", row, next)
	}
}

func TestHandleOfANameTheMirrorDoesNotHold(t *testing.T) {
	v := newPeerVolume(t)
	if fh := v.h.ToHandle(v.fs, []string{"gone.mov"}); fh != nil {
		t.Error("a name that is not on the volume got a handle")
	}
	if row := v.h.store.LookupByPath("gone.mov"); row != nil {
		t.Errorf("a name that is not on the volume got a row: %+v", row)
	}
	ino := v.write("clip.mov", make([]byte, 4096))
	fh := v.h.ToHandle(v.fs, []string{"clip.mov"})
	if row := v.h.store.LookupByPath("clip.mov"); fh == nil || row == nil || row.Size != 4096 || row.Inode != ino {
		t.Errorf("row of a file on the volume = %+v, want its size and inode", row)
	}
}

// dirRedis answers HMGET from the listings a test gives it: what the volume
// has, whatever the mount still shows.
type dirRedis struct {
	mu   sync.Mutex
	dirs map[string]map[string]uint64 // "d<inode>" -> name -> inode
}

func (d *dirRedis) set(dir uint64, names map[string]uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dirs[fmt.Sprintf("d%d", dir)] = names
}

func (d *dirRedis) reply(args []string) string {
	switch strings.ToUpper(args[0]) {
	case "HMGET":
	case "HELLO":
		return "-ERR unknown command\r\n"
	default:
		return "+OK\r\n"
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	out := fmt.Sprintf("*%d\r\n", len(args)-2)
	for _, name := range args[2:] {
		inode := d.dirs[args[1]][name]
		if inode == 0 {
			out += "$-1\r\n"
			continue
		}
		val := append([]byte{1}, binary.BigEndian.AppendUint64(nil, inode)...) // a file
		out += fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)
	}
	return out
}

func (v *peerVolume) redis() *dirRedis {
	v.t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		v.t.Fatal(err)
	}
	v.t.Cleanup(func() { _ = ln.Close() })
	d := &dirRedis{dirs: map[string]map[string]uint64{}}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				r := bufio.NewReader(c)
				for {
					args, err := readRESPArray(r)
					if err != nil {
						return
					}
					if _, err := io.WriteString(c, d.reply(args)); err != nil {
						return
					}
				}
			}()
		}
	}()
	rc, err := metadata.NewRedisClientDeferred("redis://"+ln.Addr().String()+"/1", v.h.store)
	if err != nil {
		v.t.Fatal(err)
	}
	v.h.SetRedisClient(rc)
	return d
}

// The rename a.mov -> b.mov has reached the mirror, and the mount still shows
// a.mov. A request that names a.mov, or holds its handle, must not bring it
// back: the mirror keeps one name per inode, so b.mov would be lost for good.
func TestAMountThatIsBehindDoesNotUndoARename(t *testing.T) {
	ask := map[string]func(v *peerVolume, handle []byte){
		"stat":   func(v *peerVolume, _ []byte) { _, _ = v.fs.Stat("a.mov") },
		"lstat":  func(v *peerVolume, _ []byte) { _, _ = v.fs.Lstat("a.mov") },
		"handle": func(v *peerVolume, _ []byte) { v.h.ToHandle(v.fs, []string{"a.mov"}) },
		"old handle": func(v *peerVolume, handle []byte) {
			_, _, _ = v.h.FromHandle(handle)
		},
		"listing": func(v *peerVolume, _ []byte) {
			entries, err := os.ReadDir(v.root)
			if err != nil {
				v.t.Fatal(err)
			}
			got := v.fs.coldDirListing(metrics.FUSESrcForeground, ".", entries, nfsLstatGate)
			if len(got.infos)+len(got.toInsert) > 0 {
				v.t.Errorf("the listing shows %d names, %d to insert, want none", len(got.infos), len(got.toInsert))
			}
		},
	}
	for name, request := range ask {
		t.Run(name, func(t *testing.T) {
			v := newPeerVolume(t)
			ino := v.write("a.mov", []byte("clip"))
			v.redis().set(1, map[string]uint64{"b.mov": ino})
			v.mirror("a.mov")
			handle := v.h.ToHandle(v.fs, []string{"a.mov"})
			v.h.store.DeleteFromCache("a.mov")
			if err := v.h.store.Delete("a.mov"); err != nil {
				t.Fatal(err)
			}
			if name != "old handle" { // that one comes between the two halves of the rename
				if err := v.h.store.Insert(metadata.MakeEntry("b.mov", false, 4, time.Now(), ino)); err != nil {
					t.Fatal(err)
				}
			}
			request(v, handle)
			time.Sleep(50 * time.Millisecond) // rows are persisted in the background
			if row := v.h.store.LookupByPath("a.mov"); row != nil {
				t.Errorf("the former name is back: %+v", row)
			}
			if name != "old handle" && v.h.store.LookupByPath("b.mov") == nil {
				t.Error("the present name is lost")
			}
		})
	}
}

// A stat of a file that is not on the mount drops its row, but not when the
// volume has the file and only the mount is behind.
func TestAMountThatIsBehindDoesNotPurgeANewFile(t *testing.T) {
	forceLinkClass(t, netprofile.ClassFast)
	v := newPeerVolume(t)
	redis := v.redis()
	redis.set(1, map[string]uint64{"new.mov": 77})
	for i, name := range []string{"new.mov", "gone.mov"} {
		if err := v.h.store.Insert(metadata.MakeEntry(name, false, 4, time.Now(), uint64(77+i))); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"new.mov", "gone.mov"} {
		v.h.asyncConfirmPhantomPurge(name, filepath.Join(v.root, name))
	}
	for end := time.Now().Add(5 * time.Second); v.h.store.LookupByPath("gone.mov") != nil; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("fixture: the row of a file that is gone was not dropped")
		}
	}
	time.Sleep(200 * time.Millisecond)
	if v.h.store.LookupByPath("new.mov") == nil {
		t.Error("the new file's row was purged")
	}
}

// JuiceFS answers a read of an open file with ENOENT once another client has
// deleted it. The read goes to the file that has the name now, or the client
// is told to try again.
func TestReadOfAnOpenFileAnotherClientDeleted(t *testing.T) {
	v := newPeerVolume(t)
	v.write("cut.prproj", []byte("old"))
	v.mirror("cut.prproj")
	row := v.h.store.LookupByPath("cut.prproj")
	open := func() *cachedFile {
		return &cachedFile{name: "cut.prproj", handler: v.h, reads: v.h.reads, inode: row.Inode, fileSize: row.Size,
			fusePath: filepath.Join(v.root, "cut.prproj"), cachedInfo: &snapshotFileInfo{name: "cut.prproj", size: row.Size, inode: row.Inode}}
	}
	defer func(d time.Duration) { replacedWait = d }(replacedWait)
	replacedWait = 100 * time.Millisecond
	if err := os.Remove(filepath.Join(v.root, "cut.prproj")); err != nil {
		t.Fatal(err)
	}
	f := open()
	if _, err := readFile(f, 64); !errors.Is(err, errBackendBlip) {
		t.Errorf("deleted: read = %v, want the retryable error", err)
	}
	_ = f.Close()
}
