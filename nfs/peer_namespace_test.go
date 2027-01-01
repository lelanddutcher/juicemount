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

	billy "github.com/go-git/go-billy/v5"

	"github.com/lelanddutcher/juicemount/internal/metrics"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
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
	v.h.settling.files = nil // a new dispute, with its own wait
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

// The row of a file of the volume is there when its handle is. A row that
// lands later can land after a RENAME of the name.
func TestAHandleComesWithItsRow(t *testing.T) {
	v := newPeerVolume(t)
	for i := range 50 {
		name := fmt.Sprintf("clip%d.mov", i)
		ino := v.write(name, []byte("bytes"))
		handle := v.h.ToHandle(v.fs, []string{name})
		if row := v.h.store.LookupByPath(name); row == nil || row.Inode != ino {
			t.Fatalf("%s: row = %+v right after its handle, want inode %d", name, row, ino)
		}
		if got, err := v.h.export.inode(handle); err != nil || got != ino {
			t.Fatalf("%s: the handle is of %d, %v, want %d", name, got, err, ino)
		}
	}
}

// A LOOKUP of a file that the list does not have, while a RENAME of it runs. A
// row that lands after the RENAME takes the inode from the new name, and the
// file is "not found" there.
func TestAHandleMakesNoRowForANameInWork(t *testing.T) {
	v := newPeerVolume(t)
	ino := v.write("x.tmp", []byte("the save"))
	op := v.h.namespace.begin([]string{"x.tmp", "x"})
	if v.h.ToHandle(v.fs, []string{"x.tmp"}) == nil {
		t.Error("no handle for a file on the volume")
	}
	if err := os.Rename(filepath.Join(v.root, "x.tmp"), filepath.Join(v.root, "x")); err != nil {
		t.Fatal(err)
	}
	v.mirror("x")
	op.finish(nil)
	time.Sleep(200 * time.Millisecond)
	if row := v.h.store.LookupByPath("x.tmp"); row != nil {
		t.Errorf("the old name is listed: %+v", row)
	}
	if row := v.h.store.LookupByPath("x"); row == nil || row.Inode != ino {
		t.Errorf("row of the new name = %+v, want inode %d", row, ino)
	}
}

// dirRedis answers HMGET from the listings a test gives it: what the volume
// has, whatever the mount still shows.
type dirRedis struct {
	mu   sync.Mutex
	dirs map[string]map[string]uint64 // "d<inode>" -> name -> inode
	// The folder of each file that still exists; a former one is absent.
	files map[uint64]uint64
	// The trash folder of a hard-linked file (files[inode] == 0) with no other.
	trashed map[uint64]uint64
	gets    int           // GETs so far
	silent  bool          // no answer about files
	slow    time.Duration // the round trip of an answer about a file
}

func (d *dirRedis) file(inode, folder uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.files[inode] = folder
}

func (d *dirRedis) set(dir uint64, names map[string]uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dirs[fmt.Sprintf("d%d", dir)] = names
}

func (d *dirRedis) reply(args []string) string {
	switch strings.ToUpper(args[0]) {
	case "HMGET":
	case "GET":
		d.mu.Lock()
		slow := d.slow
		d.mu.Unlock()
		time.Sleep(slow)
		d.mu.Lock()
		defer d.mu.Unlock()
		d.gets++
		if d.silent {
			return "-ERR no answer\r\n"
		}
		var inode uint64
		_, _ = fmt.Sscanf(args[1], "i%d", &inode)
		folder, ok := d.files[inode]
		if !ok {
			return "$-1\r\n"
		}
		attr := make([]byte, 71) // meta.Attr: one link, and its folder
		attr[50] = 1
		binary.BigEndian.PutUint64(attr[63:], folder)
		if folder == 0 {
			attr[1], attr[42] = 0x10, 1 // a regular file with a ctime
		}
		return fmt.Sprintf("$%d\r\n%s\r\n", len(attr), attr)
	case "HGETALL":
		d.mu.Lock()
		defer d.mu.Unlock()
		var inode uint64
		_, _ = fmt.Sscanf(args[1], "p%d", &inode)
		dir := fmt.Sprint(d.trashed[inode])
		return fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$1\r\n1\r\n", len(dir), dir)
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
	d := &dirRedis{dirs: map[string]map[string]uint64{}, files: map[uint64]uint64{}}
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
		"settle": func(v *peerVolume, _ []byte) { // after a failed change of a.mov
			if err := v.h.settleName("a.mov"); err != nil {
				v.t.Error(err)
			}
		},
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

func shortWait(t *testing.T, d time.Duration) {
	old := replacedWait
	replacedWait = d
	t.Cleanup(func() { replacedWait = old })
}

// A teammate renamed a folder, and this client's mirror has not heard of it. An
// application reads a file in it through the handle it holds. The file exists,
// so neither the read nor the handle may fail, and its row stays.
func TestReadOfAFileInAFolderATeammateJustRenamed(t *testing.T) {
	for _, heard := range []bool{true, false} {
		v := newPeerVolume(t)
		shortWait(t, 5*time.Second)
		if !heard {
			shortWait(t, 300*time.Millisecond)
		}
		if err := os.MkdirAll(filepath.Join(v.root, "Day1"), 0o755); err != nil {
			t.Fatal(err)
		}
		v.mirror("Day1")
		ino := v.write("Day1/a.mov", []byte("clip bytes"))
		v.mirror("Day1/a.mov")
		redis := v.redis()
		redis.file(ino, v.inode("Day1"))
		handle := v.h.ToHandle(v.fs, []string{"Day1", "a.mov"})
		if err := os.Rename(filepath.Join(v.root, "Day1"), filepath.Join(v.root, "Day1_selects")); err != nil {
			t.Fatal(err)
		}
		if heard { // the event comes while the read waits
			event := time.AfterFunc(300*time.Millisecond, func() {
				for _, name := range []string{"Day1_selects", "Day1_selects/a.mov"} {
					fi, err := os.Lstat(filepath.Join(v.root, name))
					if err == nil {
						_, err = v.h.store.InsertFromFeed(entryOf(name, fi))
					}
					if err != nil {
						t.Error(err)
					}
				}
			})
			t.Cleanup(func() { event.Stop() })
		}
		f, err := v.fs.Open("Day1/a.mov")
		if heard {
			if err != nil {
				t.Fatalf("open: %v, want the file at its new path", err)
			}
			if got, err := readFile(f, 64); err != nil || string(got) != "clip bytes" {
				t.Errorf("read = %q, %v", got, err)
			}
			_ = f.Close()
		} else if !errors.Is(err, errBackendBlip) {
			t.Errorf("open = %v, want the retryable error", err)
		}
		time.Sleep(50 * time.Millisecond) // a purge runs in the background
		if _, _, err := v.h.FromHandle(handle); err != nil {
			t.Errorf("heard of it: %v: the handle of a file that exists answers %v", heard, err)
		}
	}
}

// A folder read dropped the file from its former folder, and the present one is
// not read yet. The handle waits for that; it is stale only once the volume
// does not have the file.
func TestHandleOfAFileBetweenTwoFolders(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 300*time.Millisecond)
	redis := v.redis()
	redis.file(77, 9)
	handle := v.h.export.handle(77)
	if _, _, err := v.h.FromHandle(handle); !errors.Is(err, errBackendBlip) {
		t.Errorf("nothing brings the row: %v, want the retryable error", err)
	}
	shortWait(t, 5*time.Second)
	redis.file(78, 9)
	time.AfterFunc(200*time.Millisecond, func() {
		_ = v.h.store.Insert(metadata.MakeEntry("out/a.mov", false, 4, time.Now(), 78))
	})
	if _, parts, err := v.h.FromHandle(v.h.export.handle(78)); err != nil || filepath.Join(parts...) != "out/a.mov" {
		t.Errorf("the handle resolves to %v, %v", parts, err)
	}
	start := time.Now()
	var status *nfslib.NFSStatusError
	if _, _, err := v.h.FromHandle(v.h.export.handle(79)); !errors.As(err, &status) || status.NFSStatus != nfslib.NFSStatusStale {
		t.Errorf("a file that is gone: %v, want stale", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("a file that is gone was waited for: %v", took)
	}
	redis.file(80, 0x7FFFFFFF10000001) // in the volume's trash
	if _, _, err := v.h.FromHandle(v.h.export.handle(80)); !errors.As(err, &status) || status.NFSStatus != nfslib.NFSStatusStale {
		t.Errorf("a file in the trash: %v, want stale", err)
	}
}

// A player sends several READs of one file at once. While the mount is behind,
// they share one wait, and later ones do not start another.
func TestReadsOfOneFileShareOneWait(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 600*time.Millisecond)
	v.write("cut.prproj", []byte("old"))
	v.mirror("cut.prproj")
	incoming := v.write(".incoming", []byte("new body"))
	if _, err := v.h.store.InsertFromFeed(metadata.MakeEntry("cut.prproj", false, 8, time.Now(), incoming)); err != nil {
		t.Fatal(err)
	}
	one := &cachedFile{name: "cut.prproj", handler: v.h, reads: v.h.reads, inode: incoming, fileSize: 8,
		fusePath: filepath.Join(v.root, "cut.prproj"), cachedInfo: &snapshotFileInfo{name: "cut.prproj", size: 8, inode: incoming}}
	start := time.Now()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var err error
			if i%2 == 0 {
				_, err = one.ReadAt(make([]byte, 16), 0) // READs of one open file
			} else {
				_, err = v.fs.Open("cut.prproj") // and new ones
			}
			if !errors.Is(err, errBackendBlip) {
				t.Errorf("read = %v, want the retryable error", err)
			}
		}()
	}
	wg.Wait()
	if took := time.Since(start); took > 2*replacedWait {
		t.Errorf("8 reads took %v, want one wait of %v", took, replacedWait)
	}
	start = time.Now()
	for range 5 {
		if _, err := v.fs.Open("cut.prproj"); !errors.Is(err, errBackendBlip) {
			t.Errorf("a retry = %v, want the retryable error", err)
		}
	}
	if took := time.Since(start); took > replacedWait {
		t.Errorf("5 retries took %v, want an answer at once", took)
	}
	// The mount catches up: the next retry reads the new file.
	if err := os.Rename(filepath.Join(v.root, ".incoming"), filepath.Join(v.root, "cut.prproj")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * replacedPoll)
	f, err := v.fs.Open("cut.prproj")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if got, err := readFile(f, 64); err != nil || string(got) != "new body" {
		t.Errorf("read = %q, %v", got, err)
	}
}

// After a folder rename the mirror has no row for the former folder. What the
// mount still shows in it is not there any more.
func TestAFormerFolderHasNoFiles(t *testing.T) {
	v := newPeerVolume(t)
	v.redis()
	if err := os.MkdirAll(filepath.Join(v.root, "Day1"), 0o755); err != nil {
		t.Fatal(err)
	}
	ino := v.write("Day1/a.mov", []byte("clip"))
	if err := v.h.store.Insert(metadata.MakeEntry("Day1_selects/a.mov", false, 4, time.Now(), ino)); err != nil {
		t.Fatal(err)
	}
	if fh := v.h.ToHandle(v.fs, []string{"Day1", "a.mov"}); fh != nil {
		t.Error("the former name got a handle")
	}
	if v.h.store.LookupByPath("Day1_selects/a.mov") == nil {
		t.Error("the present name lost its row")
	}
}

func TestAnExecutableKeepsItsMode(t *testing.T) {
	v := newPeerVolume(t)
	v.write("tool", []byte("#!/bin/sh"))
	if err := os.Chmod(filepath.Join(v.root, "tool"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, how := range []string{"first stat", "second stat"} {
		if fi, err := v.fs.Stat("tool"); err != nil || fi.Mode() != 0o755 {
			t.Errorf("%s: mode %v, %v, want 0755", how, fi.Mode(), err)
		}
		time.Sleep(50 * time.Millisecond) // the row is stored in the background
	}
}

// A teammate moved the former version of a file this client saves over. A
// lookup of its new name must not take the handle from the waiting save.
func TestLookupOfAFormerVersionLeavesTheSaveAlone(t *testing.T) {
	v := newPeerVolume(t)
	ino := v.write("clip_v1.mov", []byte("former"))
	mine := metadata.MakeEntry("clip.mov", false, 4242, time.Now(), ino)
	mine.LocalOnly = true
	if err := v.h.store.Insert(mine); err != nil {
		t.Fatal(err)
	}
	if fh := v.h.ToHandle(v.fs, []string{"clip_v1.mov"}); fh == nil {
		t.Error("the former version has no handle")
	}
	time.Sleep(50 * time.Millisecond)
	if e := v.h.store.LookupByInode(ino); e == nil || e.Path != "clip.mov" || e.Size != 4242 {
		t.Errorf("the save's handle resolves to %+v", e)
	}
	if e := v.h.store.LookupByPath("clip_v1.mov"); e == nil || e.Size != 6 {
		t.Errorf("the former version is %+v", e)
	}
}

// The upload of a save is done, and the volume has the version it replaced
// under another name. Until the folder is read again, the row still carries the
// former version's inode, and that must not lead a read to its bytes.
func TestReadOfASaveAfterItsUploadIsNotTheFormerVersion(t *testing.T) {
	v := newPeerVolume(t)
	ino := v.write("clip.mov", []byte("former"))
	v.h.ToHandle(v.fs, []string{"clip.mov"})
	before, err := v.fs.Open("clip.mov") // pools a descriptor of it under this name
	if err != nil {
		t.Fatal(err)
	}
	defer before.Close()
	if got, err := readFile(before, 64); err != nil || string(got) != "former" {
		t.Fatalf("the former version reads %q, %v", got, err)
	}
	if err := os.Rename(filepath.Join(v.h.fusePath, "clip.mov"), filepath.Join(v.h.fusePath, "clip_v1.mov")); err != nil {
		t.Fatal(err)
	}
	mine := metadata.MakeEntry("clip.mov", false, 10, time.Now(), ino)
	mine.LocalOnly = true
	if err := v.h.store.Insert(mine); err != nil {
		t.Fatal(err)
	}
	v.h.ToHandle(v.fs, []string{"clip_v1.mov"}) // lists the former version
	former, err := v.fs.Open("clip_v1.mov")
	if err != nil {
		t.Fatal(err)
	}
	defer former.Close()
	if got, err := readFile(former, 64); err != nil || string(got) != "former" {
		t.Fatalf("the former version reads %q, %v", got, err)
	}
	v.write("clip.mov", []byte("saved here"))
	done := *mine
	done.LocalOnly = false
	done.Version = metadata.MirrorToken{}
	if err := v.h.store.Insert(&done); err != nil {
		t.Fatal(err)
	}
	f, err := v.fs.Open("clip.mov")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if got, err := readFile(f, 64); err != nil || string(got) != "saved here" {
		t.Errorf("the save reads %q, %v", got, err)
	}
}

// The mirror publishes a row while this client's own rename of it starts: the
// rename looks again instead of failing.
func TestOwnRenameWhileTheRowIsRefreshed(t *testing.T) {
	v := newPeerVolume(t)
	v.write("a.mov", []byte("bytes"))
	v.mirror("a.mov")
	looks := 0
	v.h.testRenameObserved = func() {
		if looks++; looks <= 2 {
			v.mirror("a.mov")
		}
	}
	if err := v.fs.Rename("a.mov", "b.mov"); err != nil {
		t.Fatalf("rename: %v after %d looks", err, looks)
	}
	if v.h.store.LookupByPath("a.mov") != nil || v.h.store.LookupByPath("b.mov") == nil || looks != 3 {
		t.Errorf("after the rename: %v, %v, %d looks", v.h.store.LookupByPath("a.mov"), v.h.store.LookupByPath("b.mov"), looks)
	}
}

// An application has a file open that it created here. The upload gives the file
// its inode, and then it gets another name, by this client or a teammate.
func TestHandleOfANewFileFollowsItsRenames(t *testing.T) {
	v := newPeerVolume(t)
	made := metadata.MakeEntry("a.mov", false, 5, time.Now(), metadata.NewSyntheticInode())
	if err := v.h.store.Insert(made); err != nil {
		t.Fatal(err)
	}
	handle := v.h.ToHandle(v.fs, []string{"a.mov"})
	ino := v.write("a.mov", []byte("bytes"))
	v.mirror("a.mov")
	want := func(name string) {
		t.Helper()
		if _, at, err := v.h.FromHandle(handle); err != nil || len(at) != 1 || at[0] != name {
			t.Errorf("the handle leads to %v, %v, want %s", at, err, name)
		}
	}
	want("a.mov")
	if err := v.fs.Rename("a.mov", "b.mov"); err != nil {
		t.Fatal(err)
	}
	want("b.mov")
	if err := os.Rename(filepath.Join(v.root, "b.mov"), filepath.Join(v.root, "c.mov")); err != nil {
		t.Fatal(err)
	}
	if _, err := v.h.store.InsertFromFeed(metadata.MakeEntry("c.mov", false, 5, time.Now(), ino)); err != nil {
		t.Fatal(err)
	}
	want("c.mov")
}

// An application writes in place through the handle it holds, in the moment
// between a teammate's rename and its event. The bytes go to the file under its
// new name, and never to the file the teammate made under the old one.
func TestWriteToAFileATeammateJustRenamed(t *testing.T) {
	for _, c := range []struct{ heard, newFile bool }{{true, false}, {true, true}, {false, false}, {false, true}} {
		v := newPeerVolume(t)
		shortWait(t, 5*time.Second)
		if !c.heard {
			shortWait(t, 300*time.Millisecond)
		}
		if err := os.MkdirAll(filepath.Join(v.root, "Day1"), 0o755); err != nil {
			t.Fatal(err)
		}
		v.mirror("Day1")
		ino := v.write("Day1/a.mov", []byte("clip bytes"))
		v.mirror("Day1/a.mov")
		redis := v.redis()
		redis.file(ino, v.inode("Day1"))
		handle := v.h.ToHandle(v.fs, []string{"Day1", "a.mov"})
		if err := os.Rename(filepath.Join(v.root, "Day1"), filepath.Join(v.root, "Day1_selects")); err != nil {
			t.Fatal(err)
		}
		if c.newFile { // as long as the other, so its size does not give it away
			if err := os.MkdirAll(filepath.Join(v.root, "Day1"), 0o755); err != nil {
				t.Fatal(err)
			}
			redis.file(v.write("Day1/a.mov", []byte("other clip")), v.inode("Day1"))
		}
		if c.heard {
			event := time.AfterFunc(200*time.Millisecond, func() {
				for _, name := range []string{"Day1_selects", "Day1_selects/a.mov"} {
					fi, err := os.Lstat(filepath.Join(v.root, name))
					if err == nil {
						_, err = v.h.store.InsertFromFeed(entryOf(name, fi))
					}
					if err != nil {
						t.Error(err)
					}
				}
			})
			t.Cleanup(func() { event.Stop() })
		}
		var err error
		for range 3 { // as internal/nfs followRename
			fs, parts, ferr := v.h.FromHandle(handle)
			if ferr != nil {
				t.Fatal(ferr)
			}
			var f billy.File
			if f, err = fs.OpenFile(fs.Join(parts...), os.O_RDWR, 0o644); err == nil {
				if _, err = f.(io.WriterAt).WriteAt([]byte("NEW"), 0); err == nil {
					err = f.Close()
				}
			}
			if err == nil {
				break
			}
			if err = v.h.SettleHandle(handle, fs.Join(parts...), err); err != nil {
				break
			}
		}
		want := "NEWp bytes"
		if !c.heard {
			want = "clip bytes"
			if !errors.Is(err, errBackendBlip) {
				t.Errorf("%+v: write = %v, want the retryable error", c, err)
			}
		} else if err != nil {
			t.Errorf("%+v: write: %v", c, err)
		}
		if got, err := os.ReadFile(filepath.Join(v.root, "Day1_selects/a.mov")); err != nil || string(got) != want {
			t.Errorf("%+v: the file holds %q, %v, want %q", c, got, err, want)
		}
		if got, _ := os.ReadFile(filepath.Join(v.root, "Day1/a.mov")); c.newFile && string(got) != "other clip" {
			t.Errorf("%+v: the WRITE landed in another file: %q", c, got)
		}
	}
}

// While a WRITE changes a file, a LOOKUP of it is answered with "try later". It
// said "no such file", and the Mac then took the file for deleted.
func TestAFileIsNotGoneWhileItIsWritten(t *testing.T) {
	v := newPeerVolume(t)
	v.write("a.mov", []byte("clip bytes"))
	v.mirror("a.mov")
	op := v.h.namespace.begin([]string{"a.mov"})
	op.blockReads()
	if _, found := v.fs.StatCacheOnly("a.mov"); found {
		t.Fatal("the file is served during the WRITE")
	}
	if err := v.fs.HeldName("/a.mov"); !errors.Is(err, errFUSETimeout) {
		t.Errorf("LOOKUP during a WRITE: %v, want the retryable status", err)
	}
	op.finish(nil)
	if err := v.fs.HeldName("/a.mov"); err != nil {
		t.Errorf("LOOKUP after the WRITE: %v", err)
	}
	if err := v.fs.HeldName("new.mov"); err != nil {
		t.Errorf("LOOKUP of a name that nobody has: %v", err)
	}
}

// A teammate renames an open file and saves a new one under the old name. The
// mirror hears of the new file first. The handle belongs to the renamed file.
func TestAHandleDoesNotChangeToTheFileThatTookTheName(t *testing.T) {
	for _, gone := range []bool{false, true} {
		v := newPeerVolume(t)
		shortWait(t, 150*time.Millisecond)
		ino := v.write("cut.prproj", []byte("first version"))
		v.mirror("cut.prproj")
		redis := v.redis()
		handle := v.h.ToHandle(v.fs, []string{"cut.prproj"})
		if err := os.Rename(filepath.Join(v.root, "cut.prproj"), filepath.Join(v.root, "cut_v1.prproj")); err != nil {
			t.Fatal(err)
		}
		if !gone {
			redis.file(ino, 1)
		}
		redis.file(v.write("cut.prproj", []byte("second version")), 1)
		v.mirror("cut.prproj")
		for _, kind := range []metadata.WaitKind{metadata.WaitName, metadata.WaitWrite} {
			_, at, err := v.h.fromHandle(handle, kind)
			var status *nfslib.NFSStatusError
			if gone && kind == metadata.WaitName && (!errors.As(err, &status) || status.NFSStatus != nfslib.NFSStatusStale) {
				t.Errorf("WaitName handle of a file that is gone = %v, %v, want STALE", at, err)
			} else if gone && kind == metadata.WaitWrite && (err != nil || at[0] != "cut.prproj") {
				t.Errorf("WaitWrite handle of a file that is gone = %v, %v, want the file with its name", at, err)
			} else if !gone && !errors.Is(err, errBackendBlip) {
				t.Errorf("the handle of a renamed file = %v, %v, want the retryable status", at, err)
			}
		}
		if gone {
			if redis.gets != 1 {
				t.Errorf("Redis was asked %d times about a file that is gone", redis.gets)
			}
			continue
		}
		v.mirror("cut_v1.prproj")
		if _, at, err := v.h.fromHandle(handle, metadata.WaitWrite); err != nil || at[0] != "cut_v1.prproj" {
			t.Errorf("the handle leads to %v, %v, want the renamed file", at, err)
		}
	}
}

// This Mac saved over a file that a teammate then renamed. The application still
// has its save open by the former file's handle, also after the upload.
func TestTheHandleOfASaveStaysWithTheSave(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 150*time.Millisecond)
	ino := v.write("clip.mov", []byte("former"))
	handle := v.h.ToHandle(v.fs, []string{"clip.mov"})
	if err := os.Rename(filepath.Join(v.root, "clip.mov"), filepath.Join(v.root, "clip_v1.mov")); err != nil {
		t.Fatal(err)
	}
	mine := metadata.MakeEntry("clip.mov", false, 10, time.Now(), ino)
	mine.LocalOnly = true
	if err := v.h.store.Insert(mine); err != nil {
		t.Fatal(err)
	}
	v.h.ToHandle(v.fs, []string{"clip_v1.mov"}) // lists the former version
	v.write("clip.mov", []byte("saved here"))
	v.mirror("clip.mov")
	v.redis().file(ino, 1)
	if _, at, err := v.h.fromHandle(handle, metadata.WaitWrite); err != nil || at[0] != "clip.mov" {
		t.Errorf("the save's handle leads to %v, %v, want clip.mov", at, err)
	}
}

// Nobody can tell whether the file of a handle still exists. A WRITE may not go
// to the file that has its name now; "try later" keeps the bytes in the client.
func TestAWriteDoesNotFollowTheNameWhenRedisIsSilent(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 150*time.Millisecond)
	v.write("cut.prproj", []byte("first version"))
	v.mirror("cut.prproj")
	v.redis().silent = true
	handle := v.h.ToHandle(v.fs, []string{"cut.prproj"})
	v.replace("cut.prproj", []byte("second version"))
	v.mirror("cut.prproj")
	for _, kind := range []metadata.WaitKind{metadata.WaitWrite, metadata.WaitChange} {
		if _, at, err := v.h.fromHandle(handle, kind); !errors.Is(err, errBackendBlip) {
			t.Errorf("kind %v: the handle leads to %v, %v, want the retryable status", kind, at, err)
		}
	}
}

// The teammate's rename, the new file under the old name and both events come
// after the WRITE has looked at its handle and before it opens the file. The
// mirror and the mount agree by then.
func TestAWriteWhoseFileMovesBeforeTheOpen(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 300*time.Millisecond)
	ino := v.write("a.mov", []byte("first version"))
	v.mirror("a.mov")
	redis := v.redis()
	redis.file(ino, 1)
	fs, at, err := v.h.fromHandle(v.h.ToHandle(v.fs, []string{"a.mov"}), metadata.WaitWrite)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(v.root, "a.mov"), filepath.Join(v.root, "b.mov")); err != nil {
		t.Fatal(err)
	}
	v.mirror("b.mov")
	redis.file(v.write("a.mov", []byte("second version")), 1)
	v.mirror("a.mov")
	f, err := fs.OpenFile(fs.Join(at...), os.O_RDWR, 0o644)
	if err == nil {
		if _, err = f.(io.WriterAt).WriteAt([]byte("NEW"), 0); err == nil {
			err = f.Close()
		}
	}
	if err == nil {
		t.Error("the WRITE was answered OK")
	}
	if got, err := os.ReadFile(filepath.Join(v.root, "a.mov")); err != nil || string(got) != "second version" {
		t.Errorf("the new file holds %q, %v after the WRITE", got, err)
	}
}

// A refused WRITE to a save of this Mac does not go looking for the version
// that the save replaced: a teammate has renamed that one.
func TestARefusedWriteToASaveStaysWithTheSave(t *testing.T) {
	for what, madeHere := range map[string]bool{"a file of the server": false, "a file that was made here": true} {
		t.Run(what, func(t *testing.T) { refusedWriteToASave(t, madeHere) })
	}
}

func refusedWriteToASave(t *testing.T, madeHere bool) {
	v := newPeerVolume(t)
	shortWait(t, 150*time.Millisecond)
	ino := v.write("clip.mov", []byte("former"))
	if madeHere { // its handle has the local number for good
		local := metadata.NewSyntheticInode()
		if err := v.h.store.Insert(metadata.MakeEntry("clip.mov", false, 6, time.Now(), local)); err != nil {
			t.Fatal(err)
		}
		v.h.store.NoteFileInode("clip.mov", local, ino)
		v.mirror("clip.mov")
	}
	handle := v.h.ToHandle(v.fs, []string{"clip.mov"})
	if err := os.Rename(filepath.Join(v.root, "clip.mov"), filepath.Join(v.root, "clip_v1.mov")); err != nil {
		t.Fatal(err)
	}
	mine := metadata.MakeEntry("clip.mov", false, 10, time.Now(), ino)
	mine.LocalOnly = true
	if err := v.h.store.Insert(mine); err != nil {
		t.Fatal(err)
	}
	v.h.ToHandle(v.fs, []string{"clip_v1.mov"}) // lists the former version
	redis := v.redis()
	redis.file(ino, 1)
	if err := v.h.SettleHandle(handle, "/clip.mov", metadata.ErrMirrorConflict); !errors.Is(err, metadata.ErrMirrorConflict) || redis.gets != 0 {
		t.Errorf("the refused WRITE = %v after %d questions to Redis, want its own error at once", err, redis.gets)
	}
}

// The mirror does not get the new name of a file for more than a minute. The
// answer needs an NFS status; without one the client takes the reply for broken.
func TestAWriteThatCannotBeSettledIsStale(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 100*time.Millisecond)
	ino := v.write("a.mov", []byte("clip bytes"))
	v.mirror("a.mov")
	v.redis().file(ino, 999) // a folder that this mirror does not know
	handle := v.h.ToHandle(v.fs, []string{"a.mov"})
	if err := os.Rename(filepath.Join(v.root, "a.mov"), filepath.Join(v.root, "elsewhere.mov")); err != nil {
		t.Fatal(err)
	}
	if err := v.h.SettleHandle(handle, "/a.mov", os.ErrNotExist); !errors.Is(err, errBackendBlip) {
		t.Fatalf("in the first minute: %v, want the retryable status", err)
	}
	v.h.settling.mu.Lock()
	for _, f := range v.h.settling.files {
		f.started = time.Now().Add(-2 * settleGiveUp)
	}
	v.h.settling.mu.Unlock()
	var status *nfslib.NFSStatusError
	if err := v.h.SettleHandle(handle, "/a.mov", os.ErrNotExist); !errors.As(err, &status) || status.NFSStatus != nfslib.NFSStatusStale {
		t.Errorf("after a minute: %T %v, want STALE", err, err)
	}
}
