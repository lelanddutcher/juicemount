package nfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A date goes to the file that is meant, and to no other one.

var chosenDate = time.Date(2019, 3, 4, 5, 6, 7, 89012345, time.UTC)

func dateOnDisk(t *testing.T, name string) time.Time {
	t.Helper()
	fi, err := os.Lstat(name)
	if err != nil {
		t.Fatal(err)
	}
	return fi.ModTime()
}

func isStale(err error) bool {
	var status *nfslib.NFSStatusError
	if errors.As(err, &status) {
		return status.NFSStatus == nfslib.NFSStatusStale
	}
	return err != nil && strings.Contains(err.Error(), "NFS3ERR_STALE")
}

// beforeDate runs change once, after the look at the file's number and before
// the date is set.
func beforeDate(t *testing.T, change func()) (ran *bool) {
	ran = new(bool)
	testBeforeDate = func(string) {
		if !*ran {
			*ran = true
			change()
		}
	}
	t.Cleanup(func() { testBeforeDate = nil })
	return ran
}

// An application holds the handle of an uploaded file. A teammate puts something
// else at the name, and then the application sets a date through its handle.
func TestDateThroughAnOldHandle(t *testing.T) {
	put := map[string]func(x *oldHandleCase){
		"a file": func(x *oldHandleCase) { x.replaced(700) },
		"a folder": func(x *oldHandleCase) {
			if err := errors.Join(os.Remove(x.p.volume(x.name)), os.Mkdir(x.p.volume(x.name), 0o755)); err != nil {
				x.Fatal(err)
			}
		},
		"a link": func(x *oldHandleCase) {
			other := x.p.volume(x.name) + ".target"
			if err := errors.Join(os.WriteFile(other, []byte("x"), 0o644), os.Remove(x.p.volume(x.name)), os.Symlink(other, x.p.volume(x.name))); err != nil {
				x.Fatal(err)
			}
		},
	}
	for what, change := range put {
		for _, name := range []string{"/f.mov", "/._f.mov"} {
			for _, heard := range []bool{false, true} {
				if heard && what != "a file" {
					continue // fed waits for a file
				}
				t.Run(fmt.Sprintf("%s at %s, the mirror knows it: %v", what, name[1:], heard), func(t *testing.T) {
					p := startPeerApp(t)
					defer p.stop()
					c := p.dial()
					x := &oldHandleCase{T: t, p: p, c: c, name: name}
					x.uploadedFile()
					fh := c.handleOf(t, name)
					change(x)
					was := dateOnDisk(t, p.volume(name))
					if heard {
						p.redis.changed("d", "/")
						x.fed(name)
					}
					if err := c.setAttr(fh, dateAttr(chosenDate.UnixNano())); !isStale(err) {
						t.Errorf("the answer is %v, want STALE as for a WRITE", err)
					}
					if now := dateOnDisk(t, p.volume(name)); !now.Equal(was) {
						t.Errorf("the teammate's %s got the date %v", what[2:], now)
					}
					if what == "a link" {
						if now := dateOnDisk(t, p.volume(name)+".target"); now.Equal(chosenDate) {
							t.Error("the date went through the link")
						}
					}
				})
			}
		}
	}
}

// The teammate's file comes between the look at the number and the date.
func TestDateWhileATeammateReplacesTheFile(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	const name = "/f.mov"
	x := &oldHandleCase{T: t, p: p, c: c, name: name}
	x.uploadedFile()
	fh := c.handleOf(t, name)
	var was time.Time
	ran := beforeDate(t, func() {
		x.replaced(700)
		was = dateOnDisk(t, p.volume(name))
	})
	_ = c.setAttr(fh, dateAttr(chosenDate.UnixNano())) // done for the old file, or refused
	if now := dateOnDisk(t, p.volume(name)); !*ran || !now.Equal(was) {
		t.Errorf("ran %v; the teammate's file got the date %v, was %v", *ran, now, was)
	}
}

// A teammate renamed the file, and maybe put a new one at the old name: the date
// follows the file.
func TestDateFollowsARenamedFile(t *testing.T) {
	for _, taken := range []bool{true, false} {
		t.Run(fmt.Sprintf("the old name has a new file: %v", taken), func(t *testing.T) {
			v := newPeerVolume(t)
			shortWait(t, 5*time.Second)
			ino := v.write("f.mov", []byte("clip bytes"))
			v.mirror("f.mov")
			redis := v.redis()
			redis.file(ino, 1)
			handle := v.h.ToHandle(v.fs, []string{"f.mov"})
			if err := os.Rename(filepath.Join(v.root, "f.mov"), filepath.Join(v.root, "g.mov")); err != nil {
				t.Fatal(err)
			}
			var was time.Time
			if taken {
				redis.file(v.write("f.mov", []byte("other clip")), 1)
				was = dateOnDisk(t, filepath.Join(v.root, "f.mov"))
			}
			event := time.AfterFunc(200*time.Millisecond, func() {
				if _, err := v.h.store.InsertFromFeed(entryOf("g.mov", must(os.Lstat(filepath.Join(v.root, "g.mov"))))); err != nil {
					t.Error(err)
				}
			})
			t.Cleanup(func() { event.Stop() })
			var err error
			for range 3 { // as internal/nfs followRename
				fs, parts, ferr := v.h.FromHandle(handle)
				if ferr != nil {
					t.Fatal(ferr)
				}
				name := fs.Join(parts...)
				if err = v.h.Change(fs).Chtimes(name, chosenDate, chosenDate); err == nil {
					break
				}
				if err = v.h.SettleHandle(handle, name, err); err != nil {
					break
				}
			}
			if err != nil {
				t.Errorf("SETATTR: %v", err)
			}
			if taken && !dateOnDisk(t, filepath.Join(v.root, "f.mov")).Equal(was) {
				t.Error("the new file at the old name got a date")
			}
			if now := dateOnDisk(t, filepath.Join(v.root, "g.mov")); !now.Equal(chosenDate) {
				t.Errorf("the renamed file has the date %v, want %v", now, chosenDate)
			}
		})
	}
}

// Only a file is dated, never what a link names: that can be a file of this Mac.
func TestDateGoesToAFileOnly(t *testing.T) {
	root := t.TempDir()
	clip, link, dir := filepath.Join(root, "clip"), filepath.Join(root, "link"), filepath.Join(root, "dir")
	if err := errors.Join(os.WriteFile(clip, nil, 0o644), os.Symlink(clip, link), os.Mkdir(dir, 0o755)); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{link, dir} {
		var asked uint64
		if _, err := dateOpenedFile(name, chosenDate, false, func(inode uint64) error { asked = inode; return nil }); err == nil {
			t.Errorf("%s took a date", name)
		}
		if want := statInode(must(os.Lstat(name))); asked != want {
			t.Errorf("%s: judged by the number %d, want %d", name, asked, want)
		}
	}
	if dateOnDisk(t, clip).Equal(chosenDate) || dateOnDisk(t, dir).Equal(chosenDate) {
		t.Error("the link's file or the folder has the date")
	}
}

// The date of a folder is not kept, and is no error.
func TestDateOfAFolder(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	if err := os.Mkdir(filepath.Join(root, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	was := dateOnDisk(t, filepath.Join(root, "d"))
	if err := jfs.handler.store.Insert(metadata.MakeEntry("d", true, 0, was, 9001)); err != nil {
		t.Fatal(err)
	}
	if err := jfs.handler.Change(jfs).Chtimes("d", chosenDate, chosenDate); err != nil {
		t.Error(err)
	}
	if now := dateOnDisk(t, filepath.Join(root, "d")); !now.Equal(was) {
		t.Errorf("the folder got the date %v", now)
	}
}

// A CREATE that sets a date has no handle yet: the row says which file is meant.
func TestDateWithoutAHandle(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	const name = "/f.mov"
	x := &oldHandleCase{T: t, p: p, c: p.dial(), name: name}
	x.uploadedFile()
	x.replaced(700)
	was := dateOnDisk(t, p.volume(name))
	h := p.srv.Handler()
	if err := (&juiceChange{handler: h}).Chtimes(name, chosenDate, chosenDate); err == nil {
		t.Error("the answer is done")
	}
	if now := dateOnDisk(t, p.volume(name)); !now.Equal(was) {
		t.Errorf("the teammate's file got the date %v", now)
	}
}

// The same over the engine, which knows files by their numbers.
func TestDateOverTheEngine(t *testing.T) {
	for _, how := range []string{"same file", "replaced before", "replaced after the look", "gone after the look", "a folder"} {
		t.Run(how, func(t *testing.T) {
			f := newPubDirectFixture(t, noFUSERoot)
			put := func(ino uint64, kind uint8) {
				f.cl.mu.Lock()
				defer f.cl.mu.Unlock()
				f.cl.attrs[ino] = wire.Attr{Inode: ino, Type: kind, Mode: 0o644, Nlink: 1, Size: 4, Mtime: 5e9}
				f.cl.children[60]["f.mov"] = ino
			}
			put(700, 1)
			row := metadata.MakeEntry("w/f.mov", false, 4, time.Unix(5, 0), 700)
			row.Mode = 0o644
			if err := f.h.store.Insert(row); err != nil {
				t.Fatal(err)
			}
			switch how {
			case "replaced before":
				put(701, 1)
			case "a folder":
				put(701, 2)
			case "replaced after the look":
				beforeDate(t, func() { put(701, 1) })
			case "gone after the look":
				beforeDate(t, func() {
					f.cl.mu.Lock()
					defer f.cl.mu.Unlock()
					f.cl.writeErr = syscall.ESTALE
				})
			}
			err := (&juiceChange{handler: f.h, file: 700}).Chtimes("w/f.mov", chosenDate, chosenDate)
			f.cl.mu.Lock()
			theirs, ours := f.cl.attrs[701].Mtime, f.cl.attrs[700].Mtime
			f.cl.mu.Unlock()
			if theirs != 0 && theirs != 5e9 {
				t.Errorf("the teammate's file got the date %d", theirs)
			}
			if how == "same file" || how == "replaced after the look" {
				if err != nil || ours != chosenDate.UnixNano() {
					t.Errorf("our file has the date %d, %v", ours, err)
				}
			} else if how == "gone after the look" {
				if !errors.Is(err, errFileReplaced) {
					t.Errorf("the answer is %v, want another look (SettleHandle)", err)
				}
			} else if !isStale(err) {
				t.Errorf("the answer is %v, want STALE", err)
			}
			if got := f.h.store.LookupByPath("w/f.mov"); how == "same file" && (!got.Mtime.Equal(chosenDate) || !got.MtimeNsecKnown) {
				t.Errorf("the row has %v (known %v)", got.Mtime, got.MtimeNsecKnown)
			}
		})
	}
}

// The engine's way over the mount, when its door does not know the call.
func TestDateOverTheMountEngineStaysWithTheFile(t *testing.T) {
	root := t.TempDir()
	name := filepath.Join(root, "f")
	if err := os.WriteFile(name, []byte("ours"), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(name)
	if err != nil {
		t.Fatal(err)
	}
	var was time.Time
	ran := beforeDate(t, func() {
		swapFile(t, name, []byte("theirs"))
		was = dateOnDisk(t, name)
	})
	_, _ = NewFUSEEngine(root).SetAttr(context.Background(), NodeRef{Ino: inodeOf(fi), RelPath: "f"},
		EngineSetAttr{Set: wire.SetAttrAtime | wire.SetAttrMtime, Atime: chosenDate, Mtime: chosenDate})
	if now := dateOnDisk(t, name); !*ran || !now.Equal(was) {
		t.Errorf("ran %v; the teammate's file got the date %v", *ran, now)
	}
}

// The end of an upload was held, an application set a date, and a teammate
// replaces the file at the moment the date is given to it.
func TestDateOfAHeldUploadStaysWithTheFile(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	const name = "clip.mov"
	failLastStepOnce(d, name, func() {})
	simulateNFSCreateThenWrite(t, jfs, name, patternedPayload(9000, 1), 9000)
	spool.sweepOnce(0)
	drainAllForTest(t, d)
	if err := jfs.handler.Change(jfs).Chtimes(name, chosenDate, chosenDate); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(root, name)
	var was time.Time
	finished := d.onDrainEffects
	d.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
		err := finished(i, r, f, b)
		swapFile(t, dest, []byte("theirs"))
		was = dateOnDisk(t, dest)
		fi := must(os.Stat(dest)) // and the feed shows it
		row := metadata.MakeEntry(name, false, fi.Size(), was, statInode(fi))
		row.Mode = fi.Mode()
		return errors.Join(err, jfs.handler.store.Insert(row))
	})
	untilNothingHeld(t, spool, d)
	if now := dateOnDisk(t, dest); was.IsZero() || !now.Equal(was) {
		t.Errorf("the teammate's file got the date %v, was %v", now, was)
	}
}

// The upload dates what it wrote, not what has the name by then.
func TestDateOfAnUploadStaysWithTheFile(t *testing.T) {
	_, d := newTestDrainer(t, DrainerConfig{})
	name := filepath.Join(d.fuseRoot, "f")
	f, err := os.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	ours := inodeOf(must(f.Stat()))
	swapFile(t, name, []byte("theirs"))
	was := dateOnDisk(t, name)
	if got, err := d.dateUploaded(drainRoute{}, f, name, ours, chosenDate); err != nil || !got.Equal(chosenDate) {
		t.Errorf("our file: %v, %v", got, err)
	}
	if err := d.nsChtimes(drainRoute{}, "f", ours, chosenDate); !errors.Is(err, metadata.ErrMirrorConflict) {
		t.Errorf("by name the answer is %v", err)
	}
	if now := dateOnDisk(t, name); !now.Equal(was) {
		t.Errorf("the teammate's file got the date %v", now)
	}
}

// The same in a whole upload.
func TestAnUploadDatesOnlyItsOwnFile(t *testing.T) {
	jfs, spool, d, _ := newSpoolWiredHandlerNoDrain(t)
	simulateNFSCreateThenWrite(t, jfs, "f.mov", patternedPayload(9<<20, 2), 9<<20)
	spool.sweepOnce(0)
	var theirs *os.File
	var was time.Time
	beforeDate(t, func() {
		if theirs != nil {
			return
		}
		var name string
		if err := filepath.WalkDir(d.fuseRoot, func(p string, e os.DirEntry, err error) error {
			if err == nil && !e.IsDir() {
				name = p // the only file: the one that is uploaded
			}
			return err
		}); err != nil || name == "" {
			t.Fatalf("no file is uploaded: %v", err)
		}
		swapFile(t, name, []byte("theirs"))
		theirs = must2(os.Open(name))
		was = must(theirs.Stat()).ModTime()
	})
	drainAllForTest(t, d)
	if theirs == nil {
		t.Fatal("the upload set no date")
	}
	defer theirs.Close()
	if now := must(theirs.Stat()).ModTime(); !now.Equal(was) {
		t.Errorf("the other file got the date %v", now)
	}
}

// The end of an upload does not ask twice for a date that the mount cuts, and
// marks the date that the file has then.
func TestSettledDateThatTheMountCuts(t *testing.T) {
	cutDates(t)
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	jfs.handler.store.SetSpoolStore(spool.Meta())
	simulateNFSCreateThenWrite(t, jfs, "f.mov", []byte("abc"), 3)
	save, _ := spool.LookupActive("f.mov")
	if _, err := save.setDate(chosenDate, false); err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(root, "f.mov")
	if err := os.WriteFile(name, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	f := must2(os.Open(name))
	defer f.Close()
	was := dateOnDisk(t, name)
	if err := jfs.handler.store.Insert(metadata.MakeEntry("f.mov", false, 3, was, 9001)); err != nil {
		t.Fatal(err)
	}
	p := pendingDrain{row: &metadata.SpoolRow{ID: save.ID(), NFSPath: "f.mov", Size: 3}, mtime: was, exact: true, asked: chosenDate, fd: f}
	if d.settleDate(&p); !dateOnDisk(t, name).Equal(was) {
		t.Error("the date was set again")
	}
	p.asked = time.Time{}
	cut := chosenDate.Truncate(time.Microsecond)
	if d.settleDate(&p); !p.mtime.Equal(cut) || !jfs.handler.store.OwnBytesMarked("f.mov", 3, cut) {
		t.Errorf("the date is %v, marked %v", p.mtime, jfs.handler.store.OwnBytesMarked("f.mov", 3, cut))
	}
}

// Offline the mirror decides: a handle of a file that a teammate replaced is
// stale for a date too.
func TestDateThroughAnOldHandleOffline(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	row := metadata.MakeEntry("f.mov", false, 3, time.Unix(5, 0), 701)
	row.Mode = 0o644
	jfs.handler.store.AdoptFileInode("f.mov", 700, 700)
	if err := jfs.handler.store.Insert(row); err != nil {
		t.Fatal(err)
	}
	pin.SetOffline(true)
	defer pin.SetOffline(false)
	if err := (&juiceChange{handler: jfs.handler, file: 700}).Chtimes("f.mov", chosenDate, chosenDate); !isStale(err) {
		t.Errorf("the answer is %v, want STALE", err)
	}
	if err := (&juiceChange{handler: jfs.handler, file: 701}).Chtimes("f.mov", chosenDate, chosenDate); err != nil {
		t.Errorf("the file itself: %v", err)
	}
}

// A date that an application sets on a waiting save goes through the handle of
// that save only.
func TestDateThroughAHandleOfAnotherFileThanTheSave(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	simulateNFSCreateThenWrite(t, jfs, "f.mov", []byte("abc"), 3)
	save, _ := spool.LookupActive("f.mov")
	was := save.ModTime()
	jfs.handler.goneInodes.add(4711) // an earlier file at the name
	if err := (&juiceChange{handler: jfs.handler, file: 4711}).Chtimes("f.mov", chosenDate, chosenDate); !isStale(err) {
		t.Errorf("the answer is %v, want STALE", err)
	}
	if now := save.ModTime(); !now.Equal(was) {
		t.Errorf("the save got the date %v", now)
	}
}

// cutDates plays a mount that keeps microseconds.
func cutDates(t *testing.T) {
	testDateRead = func(f *os.File) (os.FileInfo, error) {
		fi, err := f.Stat()
		if err != nil {
			return nil, err
		}
		if err := replacementFDSetMtime(int(f.Fd()), fi.ModTime().Truncate(time.Microsecond).UnixNano()); err != nil {
			return nil, err
		}
		return f.Stat()
	}
	t.Cleanup(func() { testDateRead = (*os.File).Stat })
}

// The mount cuts the date. The row shows what the server has, and the feed then
// moves nothing.
func TestDateThatTheMountCuts(t *testing.T) {
	cutDates(t)
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	for _, how := range []string{"small upload", "large upload", "date during the wait", "date after the upload"} {
		name, size := "/"+strings.ReplaceAll(how, " ", "-"), 300
		if how == "large upload" {
			size = 9 << 20
		}
		fh := c.create(t, name, patternedPayload(size, 2))
		if how == "date during the wait" {
			if err := c.setAttr(fh, dateAttr(chosenDate.UnixNano())); err != nil {
				t.Fatal(err)
			}
		}
		p.uploaded(name)
		if how == "date after the upload" {
			if err := c.setAttr(fh, dateAttr(chosenDate.UnixNano())); err != nil {
				t.Fatal(err)
			}
		}
		server := dateOnDisk(t, p.volume(name))
		if server.Nanosecond()%1000 != 0 {
			t.Fatalf("%s: precondition: the date was not cut: %v", how, server)
		}
		row := p.store.LookupByPath(name[1:])
		if !row.Mtime.Equal(server) {
			t.Errorf("%s: the row is %v off the server's date (known: %v)", how, row.Mtime.Sub(server), row.MtimeNsecKnown)
		}
		p.redis.changed("d", "/")
		p.redis.changed("i", name)
		time.Sleep(300 * time.Millisecond)
		if shown, err := c.date(name); err != nil || shown != server.UnixNano() {
			t.Errorf("%s: the feed moved the date by %d ns, %v", how, shown-server.UnixNano(), err)
		}
	}
}

// The server refuses the date of an upload: the row does not call it known.
func TestDateThatTheServerRefuses(t *testing.T) {
	testDateRead = func(*os.File) (os.FileInfo, error) { return nil, syscall.EPERM }
	t.Cleanup(func() { testDateRead = (*os.File).Stat })
	jfs, spool, drainer, root := newSpoolWiredHandlerNoDrain(t)
	simulateNFSCreateThenWrite(t, jfs, "f.mov", patternedPayload(9<<20, 2), 9<<20)
	spool.sweepOnce(0)
	drainAllForTest(t, drainer)
	if _, err := os.Stat(filepath.Join(root, "f.mov")); err != nil {
		t.Fatal(err)
	}
	if row := jfs.handler.store.LookupByPath("f.mov"); row.MtimeNsecKnown {
		t.Errorf("the row calls %v known", row.Mtime)
	}
}

// 1970-01-01 00:00:00 is a date like any other.
func TestDatesAtTheEdges(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	for i, ns := range []int64{0, 1, 1e9, time.Date(2100, 1, 2, 3, 4, 5, 678, time.UTC).UnixNano(),
		int64(^uint32(0))*1e9 + 999999999, time.Now().Add(24 * time.Hour).UnixNano()} {
		for _, waits := range []bool{true, false} {
			name := fmt.Sprintf("/e%d-%v.mov", i, waits)
			fh := c.create(t, name, patternedPayload(3000, 2))
			if !waits {
				p.uploaded(name)
			}
			if err := c.setAttr(fh, dateAttr(ns)); err != nil {
				t.Errorf("date %d, waits %v: SETATTR: %v", ns, waits, err)
				continue
			}
			if shown, err := c.date(name); err != nil || shown != ns {
				t.Errorf("date %d, waits %v: %d ns off after the SETATTR, %v", ns, waits, shown-ns, err)
			}
			p.uploaded(name)
			shown, err := c.date(name)
			if server := dateOnDisk(t, p.volume(name)).UnixNano(); err != nil || shown != ns || server != ns {
				t.Errorf("date %d, waits %v: after the upload %d ns off, the server %d ns, %v", ns, waits, shown-ns, server-ns, err)
			}
		}
	}
}

// The upload of an older save ends after a newer save has the name: it gives its
// own date, not the newer one's.
func TestUploadSettlesTheDateOfItsOwnSave(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	jfs.handler.store.SetSpoolStore(spool.Meta())
	simulateNFSCreateThenWrite(t, jfs, "f.mov", []byte("abc"), 3)
	save, _ := spool.LookupActive("f.mov")
	name := filepath.Join(root, "f.mov")
	if err := os.WriteFile(name, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	at := time.Now().Add(-time.Hour).Truncate(time.Second) // another date than the save's
	if err := os.Chtimes(name, at, at); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := jfs.handler.store.Insert(metadata.MakeEntry("f.mov", false, 3, at, 9001)); err != nil {
		t.Fatal(err)
	}
	p := pendingDrain{row: &metadata.SpoolRow{ID: save.ID() - 1, NFSPath: "f.mov", Size: 3}, mtime: at, exact: true, fd: f}
	if d.settleDate(&p); !p.mtime.Equal(at) || !dateOnDisk(t, name).Equal(at) {
		t.Errorf("the older upload got the date %v of the newer save", p.mtime)
	}
	p.row.ID = save.ID()
	if d.settleDate(&p); !p.mtime.Equal(save.ModTime()) || !dateOnDisk(t, name).Equal(save.ModTime()) {
		t.Errorf("the upload of the save itself has the date %v, want %v", p.mtime, save.ModTime())
	}
	if !jfs.handler.store.OwnBytesMarked("f.mov", 3, save.ModTime()) {
		t.Error("the feed takes the settled date for another client's change")
	}
}

// The feed can bring the change of a date before the call returns.
func TestDateIsMarkedOwnBeforeItIsSet(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	name := filepath.Join(root, "f.mov")
	if err := os.WriteFile(name, []byte("abc"), 0o644); err != nil {
		t.Fatal(err)
	}
	row := metadata.MakeEntry("f.mov", false, 3, dateOnDisk(t, name), inodeOf(must(os.Stat(name))))
	row.Mode = 0o644
	if err := jfs.handler.store.Insert(row); err != nil {
		t.Fatal(err)
	}
	marked := false
	beforeDate(t, func() { marked = jfs.handler.store.OwnBytesMarked("f.mov", 3, chosenDate) })
	if err := jfs.handler.Change(jfs).Chtimes("f.mov", chosenDate, chosenDate); err != nil {
		t.Fatal(err)
	}
	if !marked {
		t.Error("the date was not marked as our own before the change")
	}
}

// After each way to save, a date that the row calls known is the server's. A
// teammate then changes the bytes and brings back the same date and size: a
// tool chose the date, so it says nothing about whose bytes these are.
func TestKnownDateIsTheServersDate(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	p.redis.mu.Lock()
	p.redis.slices = true
	p.redis.mu.Unlock()
	stampAsJuiceFS(t, p)
	c := p.dial()
	const name = "/f.mov"
	(&oldHandleCase{T: t, p: p, c: c, name: name}).uploadedFile()
	check := func(when string) {
		t.Helper()
		row, server := p.store.LookupByPath(name[1:]), dateOnDisk(t, p.volume(name))
		if row.MtimeNsecKnown && !row.Mtime.Equal(server) {
			t.Errorf("%s: the row calls a date known that is %v off the server's", when, row.Mtime.Sub(server))
		}
	}
	check("after the upload")
	fh := c.handleOf(t, name)
	held := false
	for try := 0; !held && try < 50; try++ { // two WRITEs within a second, on a slow machine too
		c.inPlaceWrite(fh, uint64(try%2), 0)
		check("after an in-place WRITE")
		held = !p.store.LookupByPath(name[1:]).Mtime.Equal(dateOnDisk(t, p.volume(name)))
	}
	if !held {
		t.Error("precondition: no WRITE kept the date of before")
	}
	c.inPlaceCommit(fh)
	check("after the COMMIT")
	if err := c.setAttr(fh, dateAttr(chosenDate.UnixNano())); err != nil {
		t.Fatal(err)
	}
	check("after a date set by the application")
	// Our own change comes back. The second read of the slices comes after the
	// first one was judged.
	var reads atomic.Int32
	p.redis.mu.Lock()
	p.redis.late = func(cmd, _ string) {
		if cmd == "LINDEX" {
			reads.Add(1)
		}
	}
	p.redis.mu.Unlock()
	untilTrue(t, "our own change comes back", func() bool {
		p.redis.changed("i", name)
		time.Sleep(50 * time.Millisecond)
		return reads.Load() >= 2
	})
	if at, err := c.date(name); err != nil || at != chosenDate.UnixNano() {
		t.Fatalf("our own change moved the date by %d ns, %v", at-chosenDate.UnixNano(), err)
	}
	f, err := os.OpenFile(p.volume(name), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteAt([]byte{0xEE}, 9)
	if err := errors.Join(err, f.Close(), os.Chtimes(p.volume(name), chosenDate, chosenDate)); err != nil {
		t.Fatal(err)
	}
	untilTrue(t, "the date moves with the teammate's bytes", func() bool {
		p.redis.changed("i", name)
		time.Sleep(50 * time.Millisecond)
		at, err := c.date(name)
		return err == nil && at != chosenDate.UnixNano()
	})
	if got, err := c.readAt(c.handleOf(t, name), 9, 1); err != nil || len(got) != 1 || got[0] != 0xEE {
		t.Errorf("READ of the teammate's byte: %v, %v", got, err)
	}
}

// A teammate changes a tag in the second of our own date, with the same size.
func TestTagChangedInTheSameSecond(t *testing.T) {
	for _, shift := range []time.Duration{time.Millisecond, -time.Millisecond} {
		t.Run(shift.String(), func(t *testing.T) {
			p := startPeerApp(t)
			defer p.stop()
			c := p.dial()
			const name = "/._shot.png"
			fh := c.create(t, name, patternedPayload(4096, 3))
			middle := time.Now().Truncate(time.Second).Add(-time.Second / 2) // no shift leaves the second
			if err := c.setAttr(fh, dateAttr(middle.UnixNano())); err != nil {
				t.Fatal(err)
			}
			p.uploaded(name)
			(&oldHandleCase{T: t, p: p, c: c, name: name}).fed(name)
			fh = c.handleOf(t, name)
			if _, err := c.readAt(fh, 0, 4096); err != nil { // the caches have the body
				t.Fatal(err)
			}
			f, err := os.OpenFile(p.volume(name), os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, err = f.WriteAt([]byte{0xEE}, 100)
			if err := errors.Join(err, f.Close(), os.Chtimes(p.volume(name), middle.Add(shift), middle.Add(shift))); err != nil {
				t.Fatal(err)
			}
			untilTrue(t, "the new tag", func() bool {
				p.redis.changed("i", name)
				time.Sleep(50 * time.Millisecond)
				got, err := c.readAt(fh, 100, 1)
				return err == nil && len(got) == 1 && got[0] == 0xEE
			})
		})
	}
}

// A file of an older version has whole seconds; the next save of the cache keeps
// what is known of each body.
func TestSidecarPersistKeepsNanoseconds(t *testing.T) {
	name := filepath.Join(t.TempDir(), "sidecars")
	open := func() *sidecarCache {
		c := newSidecarCache()
		c.persistPath = name
		c.loadFromDisk()
		return c
	}
	c := open()
	c.put("d/._new", []byte("new"), 7e9+5, 3)
	c.put("d/._old", []byte("old"), 7e9, 3)
	c.m["d/._old"].seconds = true
	for range 2 {
		c.saveToDisk()
		c = open()
		if _, ok := c.get("d/._new", 7e9+5, 3); !ok {
			t.Error("the body is gone")
		}
		if _, ok := c.get("d/._new", 7e9+6, 3); ok {
			t.Error("a body of another date in the same second is served")
		}
		if _, ok := c.get("d/._old", 7e9+6, 3); !ok {
			t.Error("a body with whole seconds is gone")
		}
		if _, ok := c.get("d/._old", 8e9, 3); ok {
			t.Error("a body of another second is served")
		}
	}
}

// An offline save by rename is proven by the date of its local copy: the copy
// keeps it, and the wanted date shows. (TestDateOfAnOfflineSaveOverAFile settles
// one on a volume.)
func TestWantedDateOfAnOfflineSaveShows(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	simulateNFSCreateThenWrite(t, jfs, "f.mov", []byte("abc"), 3)
	save, _ := spool.LookupActive("f.mov")
	spool.sweepOnce(0)
	was := dateOnDisk(t, save.SpoolFilePath())
	save.replacement = &metadata.SpoolReplacementWitness{}
	defer func() { save.replacement = nil }()
	if err := jfs.handler.Change(jfs).Chtimes("f.mov", chosenDate, chosenDate); err != nil {
		t.Fatal(err)
	}
	if fi, err := jfs.Lstat("f.mov"); err != nil || !fi.ModTime().Equal(chosenDate) {
		t.Errorf("the date shown is %v, %v", fi.ModTime(), err)
	}
	if now := dateOnDisk(t, save.SpoolFilePath()); !now.Equal(was) {
		t.Errorf("the accepted copy has another date: %v", now)
	}
}

func must2(f *os.File, err error) *os.File {
	if err != nil {
		panic(err)
	}
	return f
}

func must(fi os.FileInfo, err error) os.FileInfo {
	if err != nil {
		panic(err)
	}
	return fi
}
