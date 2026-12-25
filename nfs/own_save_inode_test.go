package nfs

import (
	"bytes"
	"errors"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// writeWorks writes through fh, which is of the file at name, and wants the
// bytes in it.
func (x *oldHandleCase) writeWorks(step, name string, fh []byte, off int64) {
	x.Helper()
	line := []byte(time.Now().Format("line 150405.000000000\n"))
	status, err := x.c.writeAt(fh, off, line)
	x.p.uploaded(name)
	got := x.onVolume(name)
	landed := int64(len(got)) >= off+int64(len(line)) && bytes.Equal(got[off:off+int64(len(line))], line)
	x.Logf("RESULT right write | %s, %s | status %d, %v | in the file: %v", x.Name(), step, status, err, landed)
	if status != 0 || err != nil || !landed {
		x.Errorf("%s: status %d, %v, in the file: %v", step, status, err, landed)
	}
}

// folderRead waits until the feed has read the case's folder: another client
// makes a file in it.
func (x *oldHandleCase) folderRead() {
	x.Helper()
	other := path.Dir(x.name) + "/other.txt"
	if err := os.WriteFile(x.p.volume(other), []byte("x"), 0o644); err != nil {
		x.Fatal(err)
	}
	x.p.redis.changed("d", path.Dir(x.name))
	for end := time.Now().Add(30 * time.Second); x.p.store.LookupByPath(other[1:]) == nil; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			x.Fatal("the folder was not read")
		}
	}
}

// Our app saves by rename over a file. While the save waits, another client's
// change makes the feed read the folder, and the replaced file's row comes
// back. After the upload an application that opens the file can write to it at
// once. One that has held the replaced file since before still cannot.
func TestNewLookupAfterOurSaveByRenameCanWrite(t *testing.T) {
	cases := map[string]func(x *oldHandleCase){}
	for _, read := range []bool{true, false} {
		label := "folder read during the wait"
		if !read {
			label = "folder not read"
		}
		cases[label] = func(x *oldHandleCase) {
			x.uploadedFile()
			info, err := os.Stat(x.p.volume(x.name))
			if err != nil {
				x.Fatal(err)
			}
			replaced := x.c.handleOf(x.T, x.name)
			held := x.c.create(x.T, x.name+".tmp", patternedPayload(150000, 7))
			if err := x.c.rename(x.name+".tmp", x.name); err != nil {
				x.Fatal(err)
			}
			if read {
				x.folderRead()
				if row := x.p.store.LookupByPath(x.name[1:]); row.Inode == inodeOf(info) && x.p.spool.HasPending(x.name[1:]) {
					x.Fatalf("the read of the folder brought the replaced file's row back: inode %x", row.Inode)
				}
			}
			x.p.uploaded(x.name)
			x.writeWorks("a new LOOKUP right after the upload", x.name, x.c.handleOf(x.T, x.name), 300)
			x.writeWorks("the saving app's handle", x.name, held, 400)
			before := x.onVolume(x.name)
			if status, err := x.c.writeAt(replaced, 100, oldHandleBytes); status != nfs3Stale {
				x.Errorf("the replaced file's handle: status %d, %v, want NFS3ERR_STALE", status, err)
			}
			if !bytes.Equal(x.onVolume(x.name), before) {
				x.Error("a write through the replaced file's handle is in our save")
			}
			x.fed(x.name)
			x.writeWorks("a new LOOKUP after the feed", x.name, x.c.handleOf(x.T, x.name), 500)
		}
	}
	runOldHandleCases(t, cases)
}

// Two files have the same name one after the other, and the mirror has neither
// when they are looked up. Each handle is of its own file.
func TestTwoUnmirroredFilesAtOneNameGetTheirOwnHandles(t *testing.T) {
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		if err := os.WriteFile(x.p.volume(x.name), patternedPayload(150000, 5), 0o644); err != nil {
			x.Fatal(err)
		}
		x.keep()
		first := x.unmirroredHandle()
		theirs := x.replaced(150000)
		// The mirror loses the name before it gets the new file.
		for end := time.Now().Add(20 * time.Second); x.p.store.LookupByPath(x.name[1:]) != nil; time.Sleep(10 * time.Millisecond) {
			if err := x.p.store.DeletePaths([]string{x.name[1:]}); err != nil || time.Now().After(end) {
				x.Fatalf("the row is still there: %v", err)
			}
		}
		second := x.unmirroredHandle()
		if bytes.Equal(first, second) {
			x.Error("the second file has the first one's handle")
		}
		if status, err := x.c.writeAt(first, 100, oldHandleBytes); status != nfs3Stale {
			x.Errorf("the first file's handle: status %d, %v, want NFS3ERR_STALE", status, err)
		}
		if !bytes.Equal(x.onVolume(x.name), theirs) {
			x.Error("a write through the first file's handle is in the second file")
		}
		x.fed(x.name)
		x.writeWorks("the second file's handle", x.name, second, 300)
	}})
}

// Another client's event brings that client's own number for its new file. An
// application looks the file up, waits, and writes after the feed has brought
// the file's inode.
func TestHandleOfAnEventsNumberWorksAfterTheFeed(t *testing.T) {
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		if err := os.WriteFile(x.p.volume(x.name), patternedPayload(150000, 5), 0o644); err != nil {
			x.Fatal(err)
		}
		info, err := os.Stat(x.p.volume(x.name))
		if err != nil {
			x.Fatal(err)
		}
		number := 1<<63 | inodeOf(info)
		x.event(metadata.MetadataEvent{Op: "create", Path: x.name[1:], Size: info.Size(), Mtime: info.ModTime().Unix(), Inode: number})
		h := x.p.srv.Handler()
		fh := h.ToHandle(&juiceFS{handler: h}, []string{x.name[1:]})
		if got, err := h.export.inode(fh); err != nil || got != number {
			x.Fatalf("the handle has %x, %v, want the event's number %x", got, err, number)
		}
		x.fed(x.name)
		x.writeWorks("after the feed", x.name, fh, 300)
	}})
}

// Without a spool, CREATE makes the file on the volume at once. Its handle
// keeps working when the feed brings the file's inode.
func TestHandleFromACreateWithoutASpoolWorksAfterTheFeed(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	h := p.srv.Handler()
	h.SetSpool(nil, nil)
	x := &oldHandleCase{T: t, p: p, c: p.dial(), name: "/direct.mov"}
	fh := x.c.create(t, x.name, nil) // the first WRITE comes after the feed
	if row := p.store.LookupByPath(x.name[1:]); row == nil || !syntheticInode(row.Inode) {
		t.Fatalf("the row is %+v before a feed ran, want a local number", row)
	}
	h.invalidateWriteFDs(x.name[1:], false)
	x.fed(x.name)
	line := []byte("written after the feed")
	if status, err := x.c.writeAt(fh, 0, line); status != 0 || err != nil {
		t.Errorf("status %d, %v", status, err)
	}
	if got := x.onVolume(x.name); !bytes.Contains(got, line) {
		t.Error("the write is not in the file")
	}
}

// A write through an old handle makes a row for a file that the mirror does not
// have. Another application gets the row's number with LOOKUP, and writes only
// after the feed has brought the file's inode.
func TestHandleOfARowThatAWriteMadeWorksAfterTheFeed(t *testing.T) {
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		if err := os.WriteFile(x.p.volume(x.name), patternedPayload(150000, 5), 0o644); err != nil {
			x.Fatal(err)
		}
		h := x.p.srv.Handler()
		first := h.nextSyntheticInode()
		h.store.RecordSyntheticHandle(first, x.name[1:])
		x.writeWorks("no row", x.name, h.export.handle(first), 300)
		looked := x.c.handleOf(x.T, x.name)
		if number, err := h.export.inode(looked); err != nil || number == first || !syntheticInode(number) {
			x.Fatalf("the handle has %x, %v, want the new row's local number", number, err)
		}
		x.fed(x.name)
		x.writeWorks("after the feed", x.name, looked, 400)
	}})
}

// LOOKUP of a name that the mirror does not have asks the mount, which can take
// long. A CREATE that comes meanwhile decides the handle: another one for the
// same file would replace the row's number.
func TestLookupGivesTheHandleOfACreateThatCameMeanwhile(t *testing.T) {
	a := startSaveApp(t, t.TempDir())
	defer a.stop()
	h := a.srv.Handler()
	for range cap(nfsLstatGate) { // the mount does not answer
		nfsLstatGate <- struct{}{}
	}
	full := true
	release := func() {
		for range cap(nfsLstatGate) {
			if full {
				<-nfsLstatGate
			}
		}
		full = false
	}
	defer release()
	looked := make(chan []byte, 1)
	go func() { looked <- h.ToHandle(&juiceFS{handler: h}, []string{"new.mov"}) }()
	// It waits for the mount.
	stacks := make([]byte, 16<<20)
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(time.Millisecond) {
		waiting := false
		for _, one := range strings.Split(string(stacks[:runtime.Stack(stacks, true)]), "\n\n") {
			waiting = waiting || strings.Contains(one, "ToHandle") && strings.Contains(one, "acquireFUSEGate")
		}
		if waiting {
			break
		}
		if len(looked) != 0 || time.Now().After(end) {
			t.Fatal("ToHandle did not ask the mount")
		}
	}
	const number = 1<<63 | 4711
	if err := a.store.Insert(metadata.MakeEntry("new.mov", false, 0, time.Now(), number)); err != nil {
		t.Fatal(err)
	}
	release()
	if got, err := h.export.inode(<-looked); err != nil || got != number {
		t.Errorf("LOOKUP gave %x, %v, want CREATE's %x", got, err, uint64(number))
	}
	if row := a.store.LookupByPath("new.mov"); row.Inode != number {
		t.Errorf("LOOKUP changed the row's number to %x", row.Inode)
	}
}

// Local numbers of two servers, or of one before and after a restart, meet in
// the mirror. One number is one file.
func TestLocalNumbersOfTwoServersDiffer(t *testing.T) {
	seen := map[uint64]bool{}
	for range 2 {
		h := &JuiceMountHandler{}
		for range 1000 {
			n := h.nextSyntheticInode()
			if !syntheticInode(n) || seen[n] {
				t.Fatalf("%x: not local, or given out before", n)
			}
			seen[n] = true
		}
	}
}

// Offline, an application can only empty a file that is on the server. It must
// be the file that it opened.
func TestOfflineTruncateThroughAnOldHandle(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	p.redis.mu.Lock()
	p.redis.noEcho = true
	p.redis.mu.Unlock()
	c := p.dial()
	open := func(name string) (*oldHandleCase, []byte) {
		x := &oldHandleCase{T: t, p: p, c: c, name: name}
		x.uploadedFile()
		return x, c.handleOf(t, name)
	}
	replaced, old := open("/replaced.mov")
	theirs := replaced.replaced(150000)
	replaced.fed(replaced.name)
	// Another client's event brings that client's number. Which file it is
	// cannot be found out offline, so the write goes on, as without the event.
	event, own := open("/event.mov")
	info, err := os.Stat(p.volume(event.name))
	if err != nil {
		t.Fatal(err)
	}
	event.event(metadata.MetadataEvent{Op: "create", Path: event.name[1:], Size: info.Size(), Mtime: info.ModTime().Unix() + 1, Inode: 1<<63 | inodeOf(info)})

	was := pin.IsUserOffline()
	pin.SetOffline(true)
	defer pin.SetOffline(was)
	empty := nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true, Size: 0}}
	if err := c.setAttr(old, empty); err == nil {
		t.Error("a handle of the replaced file emptied the new one")
	}
	if p.spool.HasPending(replaced.name[1:]) {
		t.Error("an empty save of the new file waits for its upload")
	}
	if err := c.setAttr(own, empty); err != nil {
		t.Errorf("a file whose number is not known: %v", err)
	}
	if save, ok := p.spool.LookupActive(event.name[1:]); !ok || save.WrittenEnd() != 0 {
		t.Errorf("no empty save of the application's own file waits: %v", ok)
	}
	pin.SetOffline(was)
	p.uploaded(replaced.name)
	if !bytes.Equal(replaced.onVolume(replaced.name), theirs) {
		t.Error("the new file changed")
	}
}

// The mirror says that the handle is of another file, so the volume is asked.
// Only a clear "not there" lets the write go on: another error says nothing
// about the file, and the client asks again.
func TestHandleCheckNeedsAnAnswerFromTheVolume(t *testing.T) {
	a := startSaveApp(t, t.TempDir())
	defer a.stop()
	h := a.srv.Handler()
	nas := filepath.Join(a.dir, "nas")
	if err := errors.Join(os.Symlink("loop", filepath.Join(nas, "loop")), os.Mkdir(filepath.Join(nas, "dir"), 0o755),
		os.WriteFile(filepath.Join(nas, "file"), nil, 0o644), os.WriteFile(filepath.Join(nas, "dir/there"), nil, 0o644)); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]error{"dir/gone": nil, "file/below": nil, "loop/error": errFUSETimeout, "dir/there": &nfslib.NFSStatusError{NFSStatus: nfslib.NFSStatusStale}} {
		if err := a.store.Insert(metadata.MakeEntry(name, false, 5, time.Now(), 500)); err != nil {
			t.Fatal(err)
		}
		if err := (&juiceFS{handler: h, file: 400}).checkHandleName(name); !errors.Is(err, want) && !(err != nil && want != nil && err.Error() == want.Error()) {
			t.Errorf("%s: %v, want %v", name, err, want)
		}
	}
}
