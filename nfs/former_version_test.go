package nfs

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// This Mac saves over clip.mov. A teammate renamed the former version to
// clip_v1.mov, whose inode on the volume the save holds as its handle. A read or
// a write of clip_v1.mov is of that file, never of our save.
// (metadata/former_version_test.go has the numbers.)

func TestHandleOfAFormerVersion(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 150*time.Millisecond)
	ino := v.write("clip_v1.mov", []byte("former"))
	mine := metadata.MakeEntry("clip.mov", false, 4242, time.Now(), ino)
	mine.LocalOnly = true
	if err := v.h.store.Insert(mine); err != nil {
		t.Fatal(err)
	}
	fh := v.h.ToHandle(v.fs, []string{"clip_v1.mov"})
	if fh == nil {
		t.Fatal("the former version has no handle")
	}
	row := v.h.store.LookupByPath("clip_v1.mov")
	if row == nil {
		t.Fatal("no row for the former version")
	}
	if e := v.h.store.LookupByInode(row.Inode); e == nil || e.Path != "clip_v1.mov" {
		t.Errorf("LookupByInode(temporary inode of clip_v1.mov) = %+v, want the row of clip_v1.mov", e)
	}
	for _, kind := range []metadata.WaitKind{metadata.WaitName, metadata.WaitRead, metadata.WaitWrite} {
		_, at, err := v.h.fromHandle(fh, kind)
		if err != nil || len(at) != 1 || at[0] != "clip_v1.mov" {
			t.Errorf("kind %v: the handle of clip_v1.mov leads to %v, %v", kind, at, err)
		}
	}
}

// heardOf waits until the mirror has a row at name in folder dir.
func (p *peerApp) heardOf(t *testing.T, dir, name string) {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); p.store.LookupByPath(name) == nil; time.Sleep(50 * time.Millisecond) {
		p.redis.changed("d", dir)
		if time.Now().After(end) {
			t.Fatalf("the mirror did not get %s", name)
		}
	}
}

func formerVersionApp(t *testing.T) (*peerApp, *oldHandleCase) {
	t.Helper()
	p := startPeerApp(t)
	p.redis.mu.Lock()
	p.redis.noEcho = true
	p.redis.mu.Unlock()
	if err := os.Mkdir(p.volume("/p1"), 0o755); err != nil {
		t.Fatal(err)
	}
	p.heardOf(t, "/", "p1")
	return p, &oldHandleCase{T: t, p: p, c: p.dial(), name: "/p1/clip.mov"}
}

func TestFormerVersionWhileOurSaveWaits(t *testing.T) {
	p, x := formerVersionApp(t)
	defer p.stop()
	former := x.uploadedFile()       // 150,000 bytes, on the volume, in the mirror
	p.drainer.Stop(10 * time.Second) // our next upload takes long
	mine := x.c.handleOf(t, x.name)
	ours := patternedPayload(150000, 7)
	x.saveOver(mine, ours) // our save over clip.mov waits, with the row's inode
	// A teammate renames the former version; the folder feed reads it.
	if err := os.Rename(p.volume("/p1/clip.mov"), p.volume("/p1/clip_v1.mov")); err != nil {
		t.Fatal(err)
	}
	p.heardOf(t, "/p1", "p1/clip_v1.mov")
	// The user opens the former version under its new name.
	fh := x.c.handleOf(t, "/p1/clip_v1.mov")
	got, err := x.c.readAt(fh, 0, 150000)
	switch {
	case err != nil:
		t.Errorf("READ of clip_v1.mov: %v", err)
	case bytes.Equal(got, ours[:len(got)]) && len(got) > 0:
		t.Errorf("READ of clip_v1.mov returns %d bytes of OUR WAITING SAVE of clip.mov, not the former version", len(got))
	case !bytes.Equal(got, former[:len(got)]):
		t.Errorf("READ of clip_v1.mov returns %d bytes that are neither version", len(got))
	}
	// ... and changes four bytes of it.
	if status, err := x.c.writeAt(fh, 0, []byte("XXXX")); status != 0 || err != nil {
		t.Errorf("WRITE of clip_v1.mov: status %d, %v", status, err)
	}
	save, err := x.c.readAt(mine, 0, 16)
	if err != nil || !bytes.Equal(save, ours[:16]) {
		t.Errorf("our waiting save of clip.mov starts with %q, %v after a WRITE to clip_v1.mov; want %q", save, err, ours[:16])
	}
	onVolume := x.onVolume("/p1/clip_v1.mov")
	if !bytes.Equal(onVolume[:4], []byte("XXXX")) {
		t.Errorf("the WRITE to clip_v1.mov was answered OK, but the file on the volume still starts with %q", onVolume[:4])
	}
}

// The whole way: an offline save, the teammate's rename, the former version
// opened, the upload, and then a change of the former version.
func TestFormerVersionAfterOurUpload(t *testing.T) {
	p, x := formerVersionApp(t)
	defer p.stop()
	defer pin.SetOffline(false)
	former := x.uploadedFile()
	mine := x.c.handleOf(t, x.name)

	pin.SetOffline(true)
	ours := patternedPayload(150000, 7)
	if err := x.c.setAttr(mine, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true}}); err != nil {
		t.Fatalf("offline truncate: %v", err)
	}
	for off := 0; off < len(ours); off += 50000 {
		if status, err := x.c.writeAt(mine, int64(off), ours[off:off+50000]); err != nil || status != 0 {
			t.Fatalf("offline WRITE: status %d, %v", status, err)
		}
	}
	if _, waits := p.spool.LookupActive("p1/clip.mov"); !waits {
		t.Fatal("the offline save does not wait in the spool")
	}
	if err := os.Rename(p.volume("/p1/clip.mov"), p.volume("/p1/clip_v1.mov")); err != nil {
		t.Fatal(err)
	}
	p.heardOf(t, "/p1", "p1/clip_v1.mov")
	fh := x.c.handleOf(t, "/p1/clip_v1.mov") // the user opens the former version
	if got, err := x.c.readAt(fh, 0, 16); err != nil || !bytes.Equal(got, former[:16]) {
		t.Errorf("READ of clip_v1.mov while our save waits: %q, %v; want the former version %q (ours starts %q)", got, err, former[:16], ours[:16])
	}

	pin.SetOffline(false)
	p.spool.SignalReady()
	p.uploaded(x.name)
	for end := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		p.redis.changed("d", "/p1")
		info, err := os.Stat(p.volume(x.name))
		if row := p.store.LookupByPath("p1/clip.mov"); err == nil && row != nil && row.Inode == inodeOf(info) {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("the mirror did not get the uploaded file: %+v", p.store.LookupByPath("p1/clip.mov"))
		}
	}
	if got := x.onVolume(x.name); !bytes.Equal(got, ours) {
		t.Fatalf("the upload of our save has %d other bytes", len(got))
	}
	if got, err := x.c.readAt(fh, 0, 16); err != nil || !bytes.Equal(got, former[:16]) {
		t.Errorf("READ through the handle of clip_v1.mov after our upload: %q, %v; want the former version %q (ours starts %q)", got, err, former[:16], ours[:16])
	}
	status, err := x.c.writeAt(fh, 0, []byte("XXXX"))
	if got := x.onVolume(x.name); !bytes.Equal(got, ours) {
		t.Errorf("clip.mov ON THE VOLUME now starts with %q: the WRITE to clip_v1.mov landed in our uploaded file", got[:8])
	}
	if got := x.onVolume("/p1/clip_v1.mov"); err != nil || status != 0 || !bytes.Equal(got[:4], []byte("XXXX")) {
		t.Errorf("WRITE of clip_v1.mov: status %d, %v; on the volume it starts with %q", status, err, got[:4])
	}
	// The application that made the save still holds it open by its first
	// handle: a WRITE through it belongs in clip.mov (Mac check 21).
	status, err = x.c.writeAt(mine, 8, []byte("MINE"))
	if got := x.onVolume(x.name); err != nil || status != 0 || !bytes.Equal(got[8:12], []byte("MINE")) {
		t.Errorf("WRITE through the save's own handle after the upload: status %d, %v; clip.mov has %q at 8", status, err, got[8:12])
	}
}

// A file with two names: the second is listed with a local number, which its
// handle keeps, also once the first name is gone.
func TestSecondNameKeepsItsNumber(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 150*time.Millisecond)
	v.write("a.mov", []byte("one file"))
	v.mirror("a.mov")
	if err := os.Link(filepath.Join(v.root, "a.mov"), filepath.Join(v.root, "b.mov")); err != nil {
		t.Fatal(err)
	}
	fh := v.h.ToHandle(v.fs, []string{"b.mov"})
	if fh == nil {
		t.Fatal("no handle for the second name")
	}
	row := v.h.store.LookupByPath("b.mov")
	if row == nil {
		t.Fatal("no row for the second name")
	}
	fs, at, err := v.h.fromHandle(fh, metadata.WaitName)
	if err != nil {
		t.Fatal(err)
	}
	fi, err := fs.Lstat(fs.Join(at...))
	if err != nil {
		t.Fatal(err)
	}
	got := nfslib.ToFileAttribute(fi, fs.Join(at...)).Fileid
	if len(at) != 1 || at[0] != "b.mov" || got != row.Inode {
		t.Errorf("LOOKUP of b.mov gave file number %x; GETATTR through that handle answers for %v with file number %x", row.Inode, at, got)
	}
	// REMOVE of the first name: the second must still work through its handle.
	if err := v.fs.Remove("a.mov"); err != nil {
		t.Fatalf("remove a.mov: %v", err)
	}
	_, at, err = v.h.fromHandle(fh, metadata.WaitName)
	if err != nil || len(at) != 1 || at[0] != "b.mov" {
		t.Errorf("after REMOVE of a.mov the handle of b.mov leads to %v, %v", at, err)
	}
}

// A teammate renames the former version once more and saves a new file under its
// name. This Mac has heard of the new file only. The handle of the former version
// waits for its file. It does not go to our save, which holds the same inode.
func TestFormerVersionRenamedOnceMore(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 150*time.Millisecond)
	ino := v.write("clip_v1.mov", []byte("former"))
	mine := metadata.MakeEntry("clip.mov", false, 4242, time.Now(), ino)
	mine.LocalOnly = true
	if err := v.h.store.Insert(mine); err != nil {
		t.Fatal(err)
	}
	fh := v.h.ToHandle(v.fs, []string{"clip_v1.mov"})
	r := v.redis()
	r.file(ino, 1)
	if err := os.Rename(filepath.Join(v.root, "clip_v1.mov"), filepath.Join(v.root, "clip_v2.mov")); err != nil {
		t.Fatal(err)
	}
	r.file(v.write("clip_v1.mov", []byte("a new file")), 1)
	v.mirror("clip_v1.mov")
	for _, kind := range []metadata.WaitKind{metadata.WaitRead, metadata.WaitWrite} {
		if _, at, err := v.h.fromHandle(fh, kind); writeAnswer(err) != "try later" {
			t.Errorf("kind %v: the handle leads to %v, %v; want try later", kind, at, err)
		}
	}
}
