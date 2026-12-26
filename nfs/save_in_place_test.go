package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
)

// saveOver is `cat > name`: look the name up, cut the file, write, commit. Like a
// program on a Mac it gets no error, and it does not wait for the server.
func (a *offlineApp) saveOver(name string, body []byte) {
	a.t.Helper()
	a.quick("save over "+name, func() bool {
		st, fh := a.c.lookup("/" + name)
		return st == stOK && a.c.cut(fh) && a.c.fill(fh, body)
	})
}

// uploads lets the uploads, and new folders, take names, or not.
func (a *offlineApp) uploads(allowed bool) {
	if allowed {
		a.atAdmission.Store(nil)
		return
	}
	none := func(func(string) *namespaceOperation, string) *namespaceOperation { return nil }
	a.atAdmission.Store(&none)
}

// fill writes body from the start of the file and commits it.
func (c *macClient) fill(fh, body []byte) bool {
	for off := 0; off < len(body); off += 256 << 10 {
		if st, _ := c.call("WRITE", writeCallAt(fh, uint64(off), body[off:min(off+256<<10, len(body))])); st != stOK {
			return false
		}
	}
	return c.commit(fh) == stOK
}

func (c *macClient) cutAt(fh []byte, size uint64) bool {
	_, err := c.v.SetAttr(fh, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true, Size: size}})
	return err == nil
}

func (c *macClient) commit(fh []byte) uint32 {
	st, _ := c.call("COMMIT", &struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{hdr(nfsc.NFSProc3Commit), fh, 0, 0})
	return st
}

// serverFile is the file as the server has it. The number counts its inodes.
func (a *offlineApp) serverFile(name string) (body []byte, inode uint64) {
	a.t.Helper()
	if a.cl != nil {
		body, _ = a.cl.fileBytes(name)
		a.cl.mu.Lock()
		defer a.cl.mu.Unlock()
		inode, _ = a.cl.resolveInoLocked(name)
		return body, inode
	}
	_, read := a.server()
	fi, err := os.Lstat(filepath.Join(a.nas, name))
	if err != nil {
		a.t.Fatal(err)
	}
	return read(name), inodeOnVolume(fi)
}

func eachEngine(t *testing.T, run func(t *testing.T, a *offlineApp)) {
	t.Run("fuse", func(t *testing.T) { run(t, startOfflineApp(t)) })
	t.Run("direct", func(t *testing.T) { run(t, startOfflineDirectApp(t)) })
}

// A program empties a file of the server and writes it again. The server keeps the
// whole old file until it gets the whole new one, and this Mac shows the new one at
// once, through the handle that the program had before.
func TestSaveInPlaceGoesToTheLocalCopy(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		old, body := patternedPayload(700<<10, 3), patternedPayload(600<<10, 4)
		a.onServer("/x.txt", old)
		_, before := a.serverFile("x.txt")
		_, fh := a.c.lookup("/x.txt")

		stop, done := make(chan struct{}), make(chan struct{})
		var other []int
		go func() { // the looks of a teammate
			defer close(done)
			for {
				if got, _ := a.serverFile("x.txt"); !bytes.Equal(got, old) && !bytes.Equal(got, body) {
					other = append(other, len(got))
				}
				select {
				case <-stop:
					return
				case <-time.After(time.Millisecond):
				}
			}
		}()
		a.quick("cut", func() bool { return a.c.cut(fh) })
		if got, _ := a.serverFile("x.txt"); !bytes.Equal(got, old) {
			t.Errorf("the server has %d bytes after the cut", len(got))
		}
		a.quick("write", func() bool { return a.c.fill(fh, body) })
		a.holds(a.c, "before the upload", "/x.txt", body, false)
		a.ends(map[string][]byte{"x.txt": body})
		close(stop)
		<-done
		if len(other) != 0 {
			t.Errorf("%d looks saw another file on the server, for example one of %d bytes", len(other), other[0])
		}
		a.holds(a.c, "after the upload", "/x.txt", body, false)
		if _, now := a.serverFile("x.txt"); now == before {
			t.Error("the server's file was written over, not replaced")
		}
		// The old handle leads to the new file: a line is added to it in place.
		if st := a.c.writeOnceAt(fh, uint64(len(body)), oneLine); st != stOK {
			t.Fatalf("a WRITE through the old handle: %d", st)
		}
		if got, _ := a.serverFile("x.txt"); !bytes.Equal(got, append(bytes.Clone(body), oneLine...)) {
			t.Errorf("the server has %d bytes after a line was added", len(got))
		}
	})
}

// The new file has what the old one had.
func TestSaveInPlaceKeepsWhatTheFileHad(t *testing.T) {
	a := startOfflineApp(t)
	file := filepath.Join(a.nas, "x.sh")
	a.onServer("/x.sh", []byte("old"))
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.Chmod(file, 0o750))
	must(unix.Setxattr(file, "user.com.apple.metadata:_kMDItemUserTags", []byte("red"), 0))
	must(unix.Setxattr(file, "user.empty", nil, 0))
	_, before := a.serverFile("x.sh")
	a.saveOver("x.sh", []byte("new body"))
	a.ends(map[string][]byte{"x.sh": []byte("new body")})
	fi, err := os.Stat(file)
	must(err)
	if fi.Mode().Perm() != 0o750 {
		t.Errorf("mode %v", fi.Mode())
	}
	value := make([]byte, 10)
	if n, err := unix.Getxattr(file, "user.com.apple.metadata:_kMDItemUserTags", value); err != nil || string(value[:n]) != "red" {
		t.Errorf("the tag is %q, %v", value[:max(n, 0)], err)
	}
	if _, err := unix.Getxattr(file, "user.empty", value); err != nil {
		t.Errorf("the empty attribute: %v", err)
	}
	if _, now := a.serverFile("x.sh"); now == before {
		t.Error("the file was not replaced, so this proves nothing")
	}
}

// Files that cannot be replaced by a new one keep today's way: the server's own file
// is changed.
func TestSaveInPlaceIntoTheServersFile(t *testing.T) {
	a := startOfflineApp(t)
	body := patternedPayload(5000, 9)
	for name, prepare := range map[string]func(file string) error{
		"two-names.txt":     func(file string) error { return os.Link(file, file+".link") },
		"db.sqlite-journal": func(string) error { return nil },
		"render.lock":       func(string) error { return nil },
	} {
		a.onServer("/"+name, patternedPayload(7000, 2))
		if err := prepare(filepath.Join(a.nas, name)); err != nil {
			t.Fatal(err)
		}
		_, before := a.serverFile(name)
		_, fh := a.c.lookup("/" + name)
		if !a.c.cut(fh) {
			t.Fatalf("%s: cut: %s", name, strings.Join(a.c.log, "\n"))
		}
		if got, _ := a.serverFile(name); len(got) != 0 {
			t.Errorf("%s: the server has %d bytes after the cut", name, len(got))
		}
		if !a.c.fill(fh, body) {
			t.Fatalf("%s: write: %s", name, strings.Join(a.c.log, "\n"))
		}
		if got, now := a.serverFile(name); !bytes.Equal(got, body) || now != before {
			t.Errorf("%s: %d bytes, the same file: %v", name, len(got), now == before)
		}
		if n := a.waiting(); n != 0 {
			t.Errorf("%s: %d uploads wait", name, n)
		}
	}
	if got, err := os.ReadFile(filepath.Join(a.nas, "two-names.txt.link")); err != nil || !bytes.Equal(got, body) {
		t.Errorf("the other name has %d bytes, %v", len(got), err)
	}
}

// Another name for the file appears while there is no link. Both names get the bytes.
func TestSaveInPlaceOfAFileThatGotAnotherName(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x.txt", patternedPayload(7000, 2))
	if err := os.Link(filepath.Join(a.nas, "x.txt"), filepath.Join(a.nas, "y.txt")); err != nil {
		t.Fatal(err)
	}
	a.offline()
	body := patternedPayload(6000, 3)
	a.saveOver("x.txt", body)
	a.online()
	a.ends(map[string][]byte{"x.txt": body, "y.txt": body})
}

// The program saves again while the save before is in its upload. It does not wait for
// that upload, and only the last save gets the name.
func TestSaveInPlaceAgainDuringTheUpload(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x.bin", patternedPayload(3<<20, 1))
		second, third := patternedPayload(3<<20, 2), patternedPayload(2<<20, 3)
		// Hold the first upload when all its bytes are on the server, before it takes
		// the name: the second time that it asks for the name.
		reached, free := make(chan struct{}), make(chan struct{})
		var asked atomic.Int32
		hold := func(admit func(string) *namespaceOperation, name string) *namespaceOperation {
			if asked.Add(1) == 2 {
				close(reached)
				<-free
			}
			return admit(name)
		}
		a.atAdmission.Store(&hold)
		a.saveOver("x.bin", second)
		a.send()
		select {
		case <-reached:
		case <-time.After(20 * time.Second):
			t.Fatal("no upload")
		}
		a.saveOver("x.bin", third)
		a.holds(a.c, "during the upload", "/x.bin", third, false)
		close(free)
		a.ends(map[string][]byte{"x.bin": third})
	})
}

// A program empties a file and writes much later, when the empty file is on the
// server already.
func TestSaveInPlaceWithAPause(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x.txt", patternedPayload(7000, 2))
		_, fh := a.c.lookup("/x.txt")
		a.quick("cut", func() bool { return a.c.cut(fh) })
		a.ends(map[string][]byte{"x.txt": nil})
		body := patternedPayload(600<<10, 4)
		a.quick("write", func() bool { return a.c.fill(fh, body) })
		if got, _ := a.serverFile("x.txt"); len(got) != 0 {
			t.Errorf("the server has %d bytes before the upload", len(got))
		}
		a.ends(map[string][]byte{"x.txt": body})
	})
}

// A restart, before and after the upload.
func TestSaveInPlaceAndARestart(t *testing.T) {
	a := startOfflineApp(t)
	body, last := patternedPayload(600<<10, 4), patternedPayload(20<<10, 5)
	a.onServer("/x.txt", patternedPayload(700<<10, 3))
	a.uploads(false) // no upload
	a.saveOver("x.txt", body)
	a.spool.sweepOnce(0)
	a.restart()
	a.holds(a.c, "after the restart", "/x.txt", body, false)
	a.ends(map[string][]byte{"x.txt": body})
	a.restart()
	a.saveOver("x.txt", last)
	a.ends(map[string][]byte{"x.txt": last})
	a.holds(a.c, "at the end", "/x.txt", last, false)
}

// A teammate changes the file while the save waits. The change stays, and the save is
// beside it. This Mac then shows the teammate's file.
func TestSaveInPlaceKeepsATeammatesChange(t *testing.T) {
	theirs, mine := patternedPayload(7000, 7), patternedPayload(5000, 3)
	for how, change := range map[string]func(file string) error{
		"a new file at the name": func(file string) error {
			return errors.Join(os.WriteFile(file+".t", theirs, 0o644), os.Rename(file+".t", file))
		},
		"the same file, the same length and date": func(file string) error {
			fi, err := os.Stat(file)
			return errors.Join(err, os.WriteFile(file, theirs, 0o644), os.Chtimes(file, fi.ModTime(), fi.ModTime()))
		},
	} {
		for _, offline := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, offline %v", how, offline), func(t *testing.T) {
				a := startOfflineApp(t)
				a.onServer("/x.txt", patternedPayload(7000, 2))
				if offline {
					a.offline()
					time.Sleep(20 * time.Millisecond)
				}
				a.saveOver("x.txt", mine)
				a.link(true)
				time.Sleep(20 * time.Millisecond) // the change time moves in steps of some ms
				if err := change(filepath.Join(a.nas, "x.txt")); err != nil {
					t.Fatal(err)
				}
				if offline {
					a.online()
				}
				a.send()
				copies := func() []string { // without the file that an upload still fills
					c, _ := filepath.Glob(filepath.Join(a.nas, "*conflict*"))
					return slices.DeleteFunc(c, func(name string) bool { return drainStageName.MatchString(filepath.Base(name)) })
				}
				for end := time.Now().Add(20 * time.Second); len(copies()) == 0 && time.Now().Before(end); {
					time.Sleep(20 * time.Millisecond)
				}
				if got := a.volume("x.txt"); !bytes.Equal(got, theirs) {
					t.Errorf("the server's file has %d bytes, not the teammate's", len(got))
				}
				if c := copies(); len(c) != 1 {
					t.Errorf("conflict copies: %q; %s", c, a.rows())
				} else if got, _ := os.ReadFile(c[0]); !bytes.Equal(got, mine) {
					t.Errorf("the conflict copy has %d bytes", len(got))
				}
			})
		}
	}
}

// What else happens to a save that waits: a new mode, a date, another name for the
// file or its folder, a save by rename over it, a delete. None of it makes a conflict
// copy.
func TestSaveInPlaceThenAnotherChange(t *testing.T) {
	body, third := patternedPayload(5000, 3), patternedPayload(4000, 4)
	date := time.Date(2020, 1, 2, 3, 4, 5, 6000, time.UTC)
	for what, tc := range map[string]struct {
		change func(a *offlineApp) error
		want   map[string][]byte
	}{
		"a mode": {func(a *offlineApp) error {
			return a.srv.Handler().Change(nil).(*juiceChange).Chmod("d/x", 0o600)
		}, map[string][]byte{"x": body}},
		"a date": {func(a *offlineApp) error {
			return a.srv.Handler().Change(nil).(*juiceChange).Chtimes("d/x", date, date)
		}, map[string][]byte{"x": body}},
		"another name": {func(a *offlineApp) error {
			return did(a.c.rename("/d/x", "/d/y"))
		}, map[string][]byte{"y": body}},
		"a save by rename over it": {func(a *offlineApp) error {
			return did(a.c.save("/d/x.tmp", third) && a.c.rename("/d/x.tmp", "/d/x"))
		}, map[string][]byte{"x": third}},
		"moved aside, and a new file": {func(a *offlineApp) error {
			return did(a.c.rename("/d/x", "/d/x.bak") && a.c.save("/d/x", third))
		}, map[string][]byte{"x": third, "x.bak": body}},
		"in place again": {func(a *offlineApp) error {
			a.saveOver("d/x", third)
			return nil
		}, map[string][]byte{"x": third}},
		"deleted": {func(a *offlineApp) error {
			return did(a.c.remove("/d/x") == stOK)
		}, map[string][]byte{}},
	} {
		t.Run(what, func(t *testing.T) {
			a := startOfflineApp(t)
			if err := os.Mkdir(filepath.Join(a.nas, "d"), 0o755); err != nil {
				t.Fatal(err)
			}
			dir, err := os.Stat(filepath.Join(a.nas, "d"))
			if err != nil {
				t.Fatal(err)
			}
			if err := a.store.Insert(metadata.MakeEntry("d", true, 0, time.Now(), inodeOnVolume(dir))); err != nil {
				t.Fatal(err)
			}
			a.onServer("/d/x", patternedPayload(7000, 2))
			a.saveOver("d/x", body)
			if err := tc.change(a); err != nil {
				t.Fatal(err, strings.Join(a.c.log, "\n"))
			}
			a.send()
			for end := time.Now().Add(20 * time.Second); a.waiting() > 0 && time.Now().Before(end); {
				time.Sleep(20 * time.Millisecond)
			}
			entries, err := os.ReadDir(filepath.Join(a.nas, "d"))
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				if want, ok := tc.want[e.Name()]; !ok || !bytes.Equal(a.volume("d/"+e.Name()), want) {
					t.Errorf("the server's %s has %d bytes; %s", e.Name(), len(a.volume("d/"+e.Name())), a.rows())
				}
			}
			if len(entries) != len(tc.want) {
				t.Errorf("%d files on the server, want %d", len(entries), len(tc.want))
			}
			fi, _ := os.Stat(filepath.Join(a.nas, "d/x"))
			if what == "a mode" && fi.Mode().Perm() != 0o600 {
				t.Errorf("mode %v", fi.Mode())
			}
			if what == "a date" && !fi.ModTime().Equal(date) {
				t.Errorf("date %v", fi.ModTime())
			}
		})
	}
}

func did(ok bool) error {
	if !ok {
		return errors.New("refused")
	}
	return nil
}

// A save by rename over a save in place that waits: the new file is one of its own and
// takes nothing over.
func TestSaveByRenameOverASaveInPlaceTakesNothingOver(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", patternedPayload(7000, 2))
	if err := unix.Setxattr(filepath.Join(a.nas, "x"), "user.tag", []byte("red"), 0); err != nil {
		t.Fatal(err)
	}
	body := patternedPayload(4000, 4)
	a.saveOver("x", patternedPayload(5000, 3))
	if !a.c.save("/x.tmp", body) || !a.c.rename("/x.tmp", "/x") {
		t.Fatal(a.c.log)
	}
	a.ends(map[string][]byte{"x": body})
	if n, err := unix.Getxattr(filepath.Join(a.nas, "x"), "user.tag", make([]byte, 10)); err == nil {
		t.Errorf("the tag of the old file is on the new one (%d bytes)", n)
	}
}

// A teammate changes the file while a save in place waits, and then this Mac saves by
// rename over that save. The change stays all the same.
func TestSaveByRenameOverASaveInPlaceKeepsATeammatesChange(t *testing.T) {
	a := startOfflineApp(t)
	theirs, mine := patternedPayload(7000, 7), patternedPayload(4000, 4)
	a.onServer("/x", patternedPayload(7000, 2))
	a.saveOver("x", patternedPayload(5000, 3))
	time.Sleep(20 * time.Millisecond) // the change time moves in steps of some ms
	if err := os.WriteFile(filepath.Join(a.nas, "x"), theirs, 0o644); err != nil {
		t.Fatal(err)
	}
	if !a.c.save("/x.tmp", mine) || !a.c.rename("/x.tmp", "/x") {
		t.Fatal(a.c.log)
	}
	a.send()
	for end := time.Now().Add(20 * time.Second); a.waiting() > 0 && time.Now().Before(end); {
		time.Sleep(20 * time.Millisecond)
	}
	if got := a.volume("x"); !bytes.Equal(got, theirs) {
		t.Errorf("the server's file has %d bytes, not the teammate's", len(got))
	}
	copies, _ := filepath.Glob(filepath.Join(a.nas, "*conflict*"))
	if len(copies) != 1 {
		t.Fatalf("conflict copies: %q; %s", copies, a.rows())
	}
	if got, _ := os.ReadFile(copies[0]); !bytes.Equal(got, mine) {
		t.Errorf("the conflict copy has %d bytes", len(got))
	}
}

// The disk of this Mac gets full during the save. The program gets "no space left",
// and the server keeps the whole old file, which this Mac shows again.
func TestSaveInPlaceWithoutRoom(t *testing.T) {
	a := startOfflineApp(t)
	old, body := patternedPayload(7000, 2), patternedPayload(3<<20, 3)
	a.onServer("/x", old)
	was := capacityWaitDeadline
	capacityWaitDeadline = 50 * time.Millisecond
	t.Cleanup(func() { capacityWaitDeadline = was })
	_, fh := a.c.lookup("/x")
	if !a.c.cut(fh) {
		t.Fatal(a.c.log)
	}
	save, _ := a.spool.LookupActive("x")
	if st, _ := a.c.call("WRITE", writeCallAt(fh, 0, body[:1<<20])); st != stOK {
		t.Fatal(a.c.log)
	}
	used := a.spool.used.Load()
	a.spool.used.Store(a.spool.capacity) // something else fills the disk
	const stNoSpace = 28
	if st, _ := a.c.call("WRITE", writeCallAt(fh, 1<<20, body[1<<20:2<<20])); st != stNoSpace {
		t.Fatalf("a WRITE without room: %d", st)
	}
	a.spool.used.Store(used)

	// The program writes the same bytes again when there is room: nothing is lost.
	if st, _ := a.c.call("WRITE", writeCallAt(fh, 1<<20, body[1<<20:2<<20])); st != stOK || save.lost.some.Load() {
		t.Fatalf("a WRITE when there is room again: %d, %v", st, save.lost.parts)
	}
	a.spool.used.Store(a.spool.capacity)
	if st, _ := a.c.call("WRITE", writeCallAt(fh, 2<<20, body[2<<20:])); st != stNoSpace {
		t.Fatalf("a WRITE without room: %d", st)
	}
	a.spool.used.Store(used + 1<<20)
	a.ends(map[string][]byte{"x": old})
	a.holds(a.c, "at the end", "/x", old, true)
	if n := a.spool.used.Load(); n != 0 {
		t.Errorf("%d bytes of the disk are still counted", n)
	}
}

// Without room for a file of the old one's size the server's file is changed, as
// before.
func TestSaveInPlaceOfAFileLargerThanTheRoom(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", patternedPayload(3<<20, 2))
	a.spool.used.Store(a.spool.capacity - roomToSpare - 2<<20)
	_, fh := a.c.lookup("/x")
	if !a.c.cut(fh) {
		t.Fatal(a.c.log)
	}
	if _, saved := a.spool.LookupActive("x"); saved || len(a.volume("x")) != 0 {
		t.Errorf("in the local copy: %v, on the server %d bytes", saved, len(a.volume("x")))
	}
}

// An attribute that cannot be given to the new file: the bytes go into the old file,
// which keeps it.
func TestSaveInPlaceWithAnAttributeThatCannotBeCopied(t *testing.T) {
	for how, refuse := range map[string]func(t *testing.T, a *offlineApp){
		"the server refuses it": func(*testing.T, *offlineApp) {
			setPathAttr = func(string, string, []byte, int) error { return unix.EPERM }
		},
		"the mount passes none": func(t *testing.T, a *offlineApp) {
			listPathAttrs = func(string, []byte) (int, error) { return 0, unix.ENOTSUP }
			truthfulRedis(t, &juiceFS{handler: a.srv.Handler()}, a.nas, false)
		},
	} {
		t.Run(how, func(t *testing.T) {
			a := startOfflineApp(t)
			file := filepath.Join(a.nas, "x")
			a.onServer("/x", patternedPayload(7000, 2))
			if err := unix.Setxattr(file, "user.tag", []byte("red"), 0); err != nil {
				t.Fatal(err)
			}
			wasSet, wasList := setPathAttr, listPathAttrs
			t.Cleanup(func() { setPathAttr, listPathAttrs = wasSet, wasList })
			refuse(t, a)
			_, before := a.serverFile("x")
			body := patternedPayload(5000, 3)
			a.saveOver("x", body)
			a.ends(map[string][]byte{"x": body})
			if _, now := a.serverFile("x"); now != before {
				t.Error("the file was replaced")
			}
			if n, err := unix.Getxattr(file, "user.tag", make([]byte, 10)); err != nil || n != 3 {
				t.Errorf("the tag: %d, %v", n, err)
			}
		})
	}
}

// A handle that got "try later" cuts the file again after another file took the name.
// The other file stays whole, also when a teammate made it and this Mac has not heard
// of it.
func TestCutAgainThroughAnOldHandle(t *testing.T) {
	theirs := patternedPayload(4000, 9)
	for who, replace := range map[string]func(a *offlineApp) error{
		"this Mac": func(a *offlineApp) error {
			return did(a.c.save("/y", theirs) && a.c.rename("/y", "/x"))
		},
		"a teammate": func(a *offlineApp) error {
			y := filepath.Join(a.nas, "y")
			return errors.Join(os.WriteFile(y, theirs, 0o644), os.Rename(y, filepath.Join(a.nas, "x")))
		},
	} {
		t.Run(who, func(t *testing.T) {
			a := startOfflineApp(t)
			a.onServer("/x", patternedPayload(7000, 2))
			_, fh := a.c.lookup("/x")
			h := a.srv.Handler()
			inode, err := h.export.inode(fh)
			if err != nil {
				t.Fatal(err)
			}
			h.refusedWrites.again(inode)
			if err := replace(a); err != nil {
				t.Fatal(err, a.c.log)
			}
			a.ends(map[string][]byte{"x": theirs})
			if a.c.cut(fh) {
				t.Error("the cut through the old handle worked")
			}
			a.ends(map[string][]byte{"x": theirs})
		})
	}
}

// A program that gets "no space left" at several places, or that cuts the file before
// the missing part and goes on: only a file without its bytes is given up.
func TestSaveInPlaceKnowsWhatIsMissing(t *testing.T) {
	noRoom := fmt.Errorf("write: %w", unix.ENOSPC)
	for what, tc := range map[string]struct {
		do      func(l *lostWrites)
		missing bool
	}{
		"two places, the first written again": {func(l *lostWrites) {
			l.add(100, 200, noRoom)
			l.add(300, 400, noRoom)
			l.came(100, 200)
		}, true},
		"two places, the last written again": {func(l *lostWrites) {
			l.add(100, 200, noRoom)
			l.add(300, 400, noRoom)
			l.came(300, 400)
			l.came(400, 500)
		}, true},
		"both written again": {func(l *lostWrites) {
			l.add(100, 200, noRoom)
			l.add(300, 400, noRoom)
			l.came(0, 300)
			l.came(300, 400)
		}, false},
		"written again in parts": {func(l *lostWrites) {
			l.add(100, 400, noRoom)
			l.came(200, 300)
			l.came(100, 200)
			l.came(300, 400)
		}, false},
		"a part is still missing": {func(l *lostWrites) {
			l.add(100, 400, noRoom)
			l.came(100, 200)
			l.came(300, 400)
		}, true},
		"refused twice, written once": {func(l *lostWrites) {
			l.add(100, 200, noRoom)
			l.add(100, 200, noRoom)
			l.came(100, 200)
		}, false},
		"cut before it": {func(l *lostWrites) { l.add(300, 400, noRoom); l.came(300, math.MaxInt64) }, false},
		"cut in it":     {func(l *lostWrites) { l.add(300, 400, noRoom); l.came(301, math.MaxInt64) }, true},
		"another error": {func(l *lostWrites) { l.add(300, 400, unix.EIO) }, false},
	} {
		l := &lostWrites{}
		tc.do(l)
		if missing := l.some.Load(); missing != tc.missing {
			t.Errorf("%s: bytes are missing: %v, want %v (%v)", what, missing, tc.missing, l.parts)
		}
	}
}

// Two WRITEs find no room, and only the later one is sent again. The file has a hole
// then, and must not replace the whole one on the server.
func TestSaveInPlaceWithAHoleAfterNoRoom(t *testing.T) {
	for _, both := range []bool{false, true} {
		t.Run(fmt.Sprintf("both sent again %v", both), func(t *testing.T) {
			a := startOfflineApp(t)
			old, body := patternedPayload(7000, 2), patternedPayload(4<<20, 3)
			a.onServer("/x", old)
			was := capacityWaitDeadline
			capacityWaitDeadline = 50 * time.Millisecond
			t.Cleanup(func() { capacityWaitDeadline = was })
			_, fh := a.c.lookup("/x")
			if !a.c.cut(fh) {
				t.Fatal(a.c.log)
			}
			write := func(mib int, want uint32) {
				t.Helper()
				if st, _ := a.c.call("WRITE", writeCallAt(fh, uint64(mib)<<20, body[mib<<20:(mib+1)<<20])); st != want {
					t.Fatalf("WRITE at %d MiB: %d, want %d", mib, st, want)
				}
			}
			const stNoSpace = 28
			write(0, stOK)
			used := a.spool.used.Load()
			a.spool.used.Store(a.spool.capacity)
			write(1, stNoSpace)
			write(2, stNoSpace)
			a.spool.used.Store(used)
			write(2, stOK)
			write(3, stOK)
			want := old
			if both {
				write(1, stOK)
				want = body
			}
			a.c.commit(fh)
			a.ends(map[string][]byte{"x": want})
		})
	}
}

// The program got "no space left", empties the file again and writes something small.
func TestSaveInPlaceSmallerAfterNoRoom(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", patternedPayload(7000, 2))
	was := capacityWaitDeadline
	capacityWaitDeadline = 50 * time.Millisecond
	t.Cleanup(func() { capacityWaitDeadline = was })
	_, fh := a.c.lookup("/x")
	if !a.c.cut(fh) || !a.c.fill(fh, patternedPayload(256<<10, 3)) {
		t.Fatal(a.c.log)
	}
	used := a.spool.used.Load()
	a.spool.used.Store(a.spool.capacity)
	if st, _ := a.c.call("WRITE", writeCallAt(fh, 256<<10, patternedPayload(1000, 3))); st == stOK {
		t.Fatal("there was room")
	}
	a.spool.used.Store(used)
	small := patternedPayload(900, 4)
	if !a.c.cut(fh) || !a.c.fill(fh, small) {
		t.Fatal(a.c.log)
	}
	a.ends(map[string][]byte{"x": small})
}

// The file is kept offline. It stays so, and the save is seen at once. After the upload
// the pin loads the new blocks, as after any other save (it has none in this test).
func TestSaveInPlaceOfAPinnedFile(t *testing.T) {
	a := startOfflineApp(t)
	old, body := patternedPayload(5000, 1), patternedPayload(4000, 3)
	a.onServer("/x", old)
	pins, err := pin.Open(filepath.Join(a.dir, "pins.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer pins.Close()
	const x = "/volume/x"
	if err := errors.Join(pins.SetReadyValidator(func(pin.Entry) bool { return true }), pins.Pin(x, int64(len(old)), "/volume")); err != nil {
		t.Fatal(err)
	}
	e, _ := pins.Get(x)
	_, err1 := pins.UpdateStatusForEntry(*e, pin.StatusPrefetching, 0, "")
	_, err2 := pins.CompleteReady(*e, []byte("the blocks are here"))
	e, _ = pins.Get(x)
	ready, err3 := pins.AdmitReady(*e)
	if err := errors.Join(err1, err2, err3); err != nil || !ready {
		t.Fatal(ready, err)
	}
	a.srv.Handler().SetPinStore(pins, "/volume")
	a.saveOver("x", body)
	a.holds(a.c, "before the upload", "/x", body, false)
	a.ends(map[string][]byte{"x": body})
	if e, ok := pins.Get(x); !ok || e == nil {
		t.Error("the file is not kept offline any more")
	}
}

// The Finder data of a file (`._x`) is a file like any other.
func TestSaveInPlaceOfFinderData(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		data, tag := patternedPayload(5000, 1), patternedPayload(4096, 3)
		a.onServer("/x", data)
		a.onServer("/._x", patternedPayload(4096, 2))
		a.saveOver("._x", tag)
		a.holds(a.c, "before the upload", "/._x", tag, false)
		a.ends(map[string][]byte{"x": data, "._x": tag})
		a.holds(a.c, "after the upload", "/._x", tag, false)
	})
}

// The folder gets another name while the save waits.
func TestSaveInPlaceInAFolderThatIsRenamed(t *testing.T) {
	a := startOfflineApp(t)
	if err := os.Mkdir(filepath.Join(a.nas, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	dir, err := os.Stat(filepath.Join(a.nas, "d"))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.store.Insert(metadata.MakeEntry("d", true, 0, time.Now(), inodeOnVolume(dir))); err != nil {
		t.Fatal(err)
	}
	body := patternedPayload(5000, 3)
	a.onServer("/d/x", patternedPayload(7000, 2))
	a.saveOver("d/x", body)
	if !a.c.rename("/d", "/e") {
		t.Fatal(a.c.log)
	}
	a.holds(a.c, "after the rename", "/e/x", body, false)
	a.ends(map[string][]byte{"e": nil, "e/x": body})
	if entries, _ := os.ReadDir(filepath.Join(a.nas, "e")); len(entries) != 1 {
		t.Errorf("%d files in the folder", len(entries))
	}
}

// In the middle of a save nothing goes to the server, also not of a big file: only the
// whole new file may leave the local copy.
func TestSaveInPlaceThatWasNotFinished(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		old := patternedPayload(9<<20, 2)
		a.onServer("/x", old)
		_, fh := a.c.lookup("/x")
		if !a.c.cut(fh) {
			t.Fatal(a.c.log)
		}
		if st, _ := a.c.call("WRITE", writeCallAt(fh, 0, patternedPayload(1<<20, 3))); st != stOK {
			t.Fatal(a.c.log)
		}
		save, ok := a.spool.LookupActive("x")
		if !ok {
			t.Fatal("no local copy")
		}
		if why := streamIneligible(save); !strings.Contains(why, "it replaces a file") {
			t.Errorf("an upload can start before the save is complete: %q", why)
		}
		if got, _ := a.serverFile("x"); !bytes.Equal(got, old) {
			t.Errorf("the server has %d bytes", len(got))
		}
	})
}

// A file cut to 0 bytes and then made longer (truncate -s 0; truncate -s 3000).
func TestSaveInPlaceMadeLongerWithoutBytes(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x", patternedPayload(7000, 2))
		a.quick("cut and grow", func() bool {
			_, fh := a.c.lookup("/x")
			return a.c.cut(fh) && a.c.cutAt(fh, 3000)
		})
		a.ends(map[string][]byte{"x": make([]byte, 3000)})
	})
}

// This Mac still believes that the file is empty, but a teammate has written into it.
// A WRITE does not make a new file then: the teammate's bytes stay.
func TestSaveInPlaceIntoAFileEmptyByTheRow(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", nil)
	h := a.srv.Handler()
	start := func() *SpoolEntry {
		op := h.namespace.begin([]string{"x"})
		defer op.finish(nil)
		save, err := (&juiceFS{handler: h}).startOver(op, "x", false)
		if err != nil {
			t.Fatal(err)
		}
		return save
	}
	if err := os.WriteFile(filepath.Join(a.nas, "x"), patternedPayload(7000, 7), 0o644); err != nil {
		t.Fatal(err)
	}
	if start() != nil {
		t.Error("a WRITE began a new file, without the teammate's bytes")
	}
	if err := os.Truncate(filepath.Join(a.nas, "x"), 0); err != nil {
		t.Fatal(err)
	}
	if save := start(); save == nil {
		t.Error("a WRITE into an empty file did not begin a new one, so this proves nothing")
	} else {
		save.ReleaseHandle()
	}
}

// The file moves into a folder that is not on the server yet, while its save waits.
// The server's old file moves with it.
func TestSaveInPlaceMovedIntoANewFolder(t *testing.T) {
	a := startOfflineDirectApp(t) // its server can make the folder
	a.onServer("/x", patternedPayload(7000, 2))
	body := patternedPayload(5000, 3)
	a.saveOver("x", body)
	a.uploads(false) // the folder waits
	dir := metadata.MakeEntry("n", true, 0, time.Now(), 1<<20)
	dir.LocalOnly = true
	if err := errors.Join(a.spool.addPendingDir("n", dir.Inode), a.store.Insert(dir)); err != nil {
		t.Fatal(err)
	}
	if !a.spool.pendingAncestor("n/x") {
		t.Fatal("the folder is on the server already, so this proves nothing")
	}
	if e := a.store.LookupByPath("x"); !e.LocalOnly {
		t.Fatal("the row knows about the file on the server already, so this proves nothing")
	}
	if a.c.log = nil; !a.c.rename("/x", "/n/x") || strings.Contains(strings.Join(a.c.log, "\n"), "-> 10008") {
		t.Fatalf("the rename: %q", a.c.log)
	}
	a.uploads(true)
	a.ends(map[string][]byte{"n": nil, "n/x": body})
}

// The server does not answer, and the app does not know yet that it is offline: the
// save goes on with what this Mac knows.
func TestSaveInPlaceWhileTheServerIsSilent(t *testing.T) {
	for _, theirChange := range []bool{false, true} {
		t.Run(fmt.Sprintf("a change %v", theirChange), func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				old, theirs, body := patternedPayload(7000, 2), patternedPayload(6000, 7), patternedPayload(5000, 3)
				a.onServer("/x", old)
				_, fh := a.c.lookup("/x")
				if theirChange && a.cl == nil {
					if err := os.WriteFile(filepath.Join(a.nas, "x"), theirs, 0o644); err != nil {
						t.Fatal(err)
					}
				}
				a.link(false)
				if !a.c.cut(fh) || !a.c.fill(fh, body) {
					t.Fatal(a.c.log)
				}
				a.link(true)
				if !theirChange || a.cl != nil {
					a.ends(map[string][]byte{"x": body})
					return
				}
				a.send()
				untilTrue(t, "a conflict copy", func() bool {
					c, _ := filepath.Glob(filepath.Join(a.nas, "x (conflict*"))
					return len(c) == 1
				})
				if got := a.volume("x"); !bytes.Equal(got, theirs) {
					t.Errorf("the server's file has %d bytes, not the teammate's", len(got))
				}
			})
		})
	}
}

// A date that waits for the file was for its bytes before the save.
func TestSaveInPlaceDropsAWaitingDate(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x", patternedPayload(7000, 2))
	h := a.srv.Handler()
	row := h.store.LookupByPath("x")
	if err := h.dateLater(row, chosenDate, rowMtimeNs(row)); err != nil {
		t.Fatal(err)
	}
	a.saveOver("x", patternedPayload(5000, 3))
	if h.store.CountWaitingAttrs() != 0 {
		t.Error("the old date still waits for the file")
	}
}

func TestOrdinaryFile(t *testing.T) {
	st := func(change func(st *unix.Stat_t)) *unix.Stat_t {
		s := &unix.Stat_t{Mode: unix.S_IFREG | 0o644, Uid: uint32(derivClobberEUID()), Nlink: 1}
		change(s)
		return s
	}
	for what, tc := range map[string]struct {
		st   *unix.Stat_t
		want bool
	}{
		"a file":             {st(func(*unix.Stat_t) {}), true},
		"two names":          {st(func(s *unix.Stat_t) { s.Nlink = 2 }), false},
		"another owner":      {st(func(s *unix.Stat_t) { s.Uid++ }), false},
		"may not be written": {st(func(s *unix.Stat_t) { s.Mode = unix.S_IFREG | 0o444 }), false},
		"a link":             {st(func(s *unix.Stat_t) { s.Mode = unix.S_IFLNK | 0o777 }), false},
	} {
		if got := ordinaryFile(tc.st); got != tc.want {
			t.Errorf("%s: %v", what, got)
		}
	}
}

// The upload of a save in place takes the name, and its answer is lost. The next save
// in place, offline or online, replaces that file: it has the bytes that this Mac sent.
func TestSaveInPlaceOverAnUploadWithALostAnswer(t *testing.T) {
	for _, offline := range []bool{true, false} {
		t.Run(fmt.Sprintf("offline %v", offline), func(t *testing.T) {
			var landed atomic.Bool
			replace := drainRenameReplace
			t.Cleanup(func() { drainRenameReplace = replace })
			drainRenameReplace = func(from, to string) error {
				err := replace(from, to)
				if a := offlineAppNow.Load(); a != nil && landed.CompareAndSwap(false, true) {
					a.link(false)
					pin.SetOffline(true)
					return unix.EIO
				}
				return err
			}
			a := startSentApp(t, startOfflineApp)
			a.onServer("/x", sentOld)
			a.saveOver("x", sentFirst)
			a.send()
			untilTrue(t, "the upload has landed", func() bool {
				row, err := a.spool.Meta().LookupByPath("x")
				return landed.Load() && err == nil && row != nil && row.DrainState == metadata.DrainReady
			})
			if !offline {
				a.uploads(false) // no upload before the next save
				a.link(true)
				pin.SetOffline(false)
			}
			a.saveOver("x", sentNext)
			a.uploads(true)
			a.online()
			a.ends(map[string][]byte{"x": sentNext})
			a.noneKept()
		})
	}
}
