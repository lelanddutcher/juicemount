package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

func nfscSetTimes(when time.Time) nfsc.Sattr3 {
	t := nfsc.SetTime{SetIt: 2, Time: nfsc.NFS3Time{Seconds: uint32(when.Unix()), Nseconds: uint32(when.Nanosecond())}} //nolint:gosec // a date of the test
	return nfsc.Sattr3{Atime: t, Mtime: t}
}

func nfscSetMode(mode uint32) nfsc.Sattr3 {
	return nfsc.Sattr3{Mode: nfsc.SetMode{SetIt: true, Mode: mode}}
}

// volumeCompares makes the stand-in for the mounted volume compare at a delete, as
// juicefs with patch 0058 does. The stand-in of the helper does it by itself
// (pubDoorClient.Unlink). It returns how many deletes said which file they remove.
func (a *offlineApp) volumeCompares() (compared func() int) {
	a.t.Helper()
	if a.cl == nil {
		return startComparingUnlinks(a.t, a.nas)
	}
	n := 0
	was := tellUnlink
	tellUnlink = func(h *JuiceMountHandler, what byte, parent uint64, name string, fields ...uint64) error {
		if what == unlinkExpectNow || what == unlinkExpectSet {
			n++
		}
		return was(h, what, parent, name, fields...)
	}
	a.t.Cleanup(func() { tellUnlink = was })
	return func() int { return n }
}

// startComparingUnlinks makes the folder root, which stands for the mounted volume,
// compare at a delete as juicefs with patch 0058 (what=3, JMUnlinkIf) does. The top
// folder has the number 1, as on the volume; every other one its own.
func startComparingUnlinks(t *testing.T, root string) (compared func() int) {
	t.Helper()
	var mu sync.Mutex
	n, expects := 0, map[string]metadata.FileNow{}
	cleanRoot := filepath.Clean(root)
	dirByIno := func(parent uint64) (string, bool) {
		if parent == directRootInode {
			return cleanRoot, true
		}
		var found string
		_ = filepath.WalkDir(cleanRoot, func(p string, d fs.DirEntry, err error) error {
			if err != nil || !d.IsDir() || p == cleanRoot {
				return nil
			}
			var st unix.Stat_t
			if unix.Lstat(p, &st) == nil && uint64(st.Ino) == parent { //nolint:unconvert // int types differ on Darwin
				found = p
				return filepath.SkipAll
			}
			return nil
		})
		return found, found != ""
	}
	was, remove := tellUnlink, mountRemove
	tellUnlink = func(_ *JuiceMountHandler, what byte, parent uint64, name string, fields ...uint64) error {
		if what == unlinkExpectNow {
			mu.Lock()
			n++
			mu.Unlock()
			dir, ok := dirByIno(parent)
			if !ok {
				return syscall.ENOENT
			}
			full := filepath.Join(dir, name)
			var st unix.Stat_t
			if err := unix.Lstat(full, &st); err != nil {
				return err
			}
			want := metadata.FileNow{Inode: fields[0], MtimeNs: int64(fields[1]), CtimeNs: int64(fields[2]), Size: int64(fields[3])} //nolint:gosec // a test's numbers
			now := fileNow(&st)
			if !now.Regular || now.Inode != want.Inode || now.Size != want.Size || now.MtimeNs != want.MtimeNs || want.CtimeNs != 0 && now.CtimeNs != want.CtimeNs {
				return syscall.EBUSY
			}
			return remove(full)
		}
		mu.Lock()
		defer mu.Unlock()
		key := fmt.Sprintf("%d/%s", parent, name)
		if delete(expects, key); what == unlinkExpectSet {
			n++
			expects[key] = metadata.FileNow{Inode: fields[0], MtimeNs: int64(fields[1]), CtimeNs: int64(fields[2]), Size: int64(fields[3])} //nolint:gosec // a test's numbers
		}
		return nil
	}
	mountRemove = func(full string) error {
		dir := directRootInode
		if d := filepath.Dir(full); d != cleanRoot {
			var st unix.Stat_t
			if unix.Lstat(d, &st) == nil {
				dir = uint64(st.Ino) //nolint:unconvert // int types differ on Darwin
			}
		}
		key := fmt.Sprintf("%d/%s", dir, filepath.Base(full))
		mu.Lock()
		want, known := expects[key]
		delete(expects, key)
		mu.Unlock()
		var st unix.Stat_t
		if known && unix.Lstat(full, &st) == nil {
			if now := fileNow(&st); !now.Regular || now.Inode != want.Inode || now.Size != want.Size || now.MtimeNs != want.MtimeNs || want.CtimeNs != 0 && now.CtimeNs != want.CtimeNs {
				return &os.PathError{Op: "remove", Path: full, Err: syscall.EBUSY}
			}
		}
		return remove(full)
	}
	t.Cleanup(func() { tellUnlink, mountRemove = was, remove })
	return func() int { mu.Lock(); defer mu.Unlock(); return n }
}

// teammateIn is teammate for a file in the folder dir.
func (a *offlineApp) teammateIn(dir, name string, body []byte) {
	a.t.Helper()
	if a.cl == nil {
		a.teammate(dir+"/"+name, body)
		return
	}
	a.cl.mu.Lock()
	defer a.cl.mu.Unlock()
	parent, ok := a.cl.resolveInoLocked(dir)
	if !ok {
		a.t.Fatal("no folder ", dir)
	}
	now := time.Now().UnixNano()
	made := a.cl.add(parent, name, wire.Attr{Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()), Nlink: 1, //nolint:gosec // a test's user
		Mtime: now, Ctime: now, Atime: now, Size: uint64(len(body))})
	a.cl.data[made.Inode] = bytes.Clone(body)
}

// writeInto changes the server's file name in place: the same number, another length
// and date. This Mac hears nothing.
func (a *offlineApp) writeInto(name string, body []byte) {
	a.t.Helper()
	if a.cl == nil {
		if err := os.WriteFile(filepath.Join(a.nas, name), body, 0o644); err != nil {
			a.t.Fatal(err)
		}
		return
	}
	a.cl.mu.Lock()
	defer a.cl.mu.Unlock()
	ino, ok := a.cl.resolveInoLocked(name)
	if !ok {
		a.t.Fatal("no file ", name)
	}
	at := a.cl.attrs[ino]
	now := time.Now().UnixNano()
	at.Size, at.Mtime, at.Ctime = uint64(len(body)), now, now
	a.cl.attrs[ino] = at
	a.cl.data[ino] = bytes.Clone(body)
}

// A teammate saves a new version of a file a moment before the person here deletes
// it, and this Mac still shows the old one. The delete leaves the new version: the
// program hears "done", and the name comes back with the teammate's version.
func TestADeleteLeavesATeammatesNewVersion(t *testing.T) {
	for _, how := range []string{"a new file", "written into"} {
		t.Run(how, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				compared := a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				if how == "a new file" {
					a.teammate("x.json", teamTheirs)
				} else {
					a.writeInto("x.json", teamTheirs)
				}
				before := deletesKept.Load()
				var told []metadata.MetadataEvent
				hear := func(evt metadata.MetadataEvent) { told = append(told, evt) }
				a.srv.Handler().hearEvent.Store(&hear)
				if st := a.c.remove("/x.json"); st != stOK {
					t.Fatalf("remove: status %d", st)
				}
				a.srv.Handler().hearEvent.Store(nil)
				for _, evt := range told {
					if evt.Op == "delete" { // it goes by the name, and would take their version from the lists of others
						t.Errorf("teammates are told of a delete: %+v", evt)
					}
				}
				if compared() == 0 && a.cl == nil { // the helper's look before the unlink can see it already
					t.Error("the delete did not say which file it removes")
				}
				if n := deletesKept.Load() - before; n != 1 {
					t.Errorf("%d deletes kept the file, want 1", n)
				}
				// The folder is read again (showAgain), and the feed brings the version too.
				// This stand-in has neither, so only the server can show it.
				a.ends(map[string][]byte{"x.json": teamTheirs})
			})
		})
	}
}

// What this Mac itself did to a file just before the person deletes it does not keep
// the file alive: its own upload, a date, a mode, a tag, a write in place, a rename.
func TestADeleteOfThisMacsOwnChange(t *testing.T) {
	for _, k := range []struct {
		name   string
		change func(a *offlineApp, name string)
	}{
		{"its own upload", func(a *offlineApp, name string) {}},
		{"its own upload, the row with this Mac's number", nil},
		{"its own upload, a row without nanoseconds", func(a *offlineApp, name string) {
			row := *a.store.LookupByPath(name)
			row.MtimeNsecKnown = false
			if err := a.store.Insert(&row); err != nil {
				a.t.Fatal(err)
			}
		}},
		{"a date", func(a *offlineApp, name string) {
			_, fh := a.c.lookup("/" + name)
			when := time.Date(2020, 3, 4, 5, 6, 7, 891011, time.UTC)
			if _, err := a.c.v.SetAttr(fh, nfscSetTimes(when)); err != nil {
				a.t.Fatal(err)
			}
		}},
		{"a mode", func(a *offlineApp, name string) {
			_, fh := a.c.lookup("/" + name)
			if _, err := a.c.v.SetAttr(fh, nfscSetMode(0o600)); err != nil {
				a.t.Fatal(err)
			}
		}},
		{"a tag", func(a *offlineApp, name string) {
			if !a.c.save("/._"+name, patternedPayload(4096, 9)) {
				a.t.Fatal(a.c.log)
			}
		}},
		{"a save over it", func(a *offlineApp, name string) {
			a.onServer("/"+name, teamMine)
		}},
		{"a save over it that did not go up", func(a *offlineApp, name string) {
			a.uploads(false)
			if !a.c.save("/"+name, teamMine) {
				a.t.Fatal(a.c.log)
			}
		}},
		{"a rename", func(a *offlineApp, name string) {
			a.move(name, name+".moved")
			a.move(name+".moved", name)
		}},
	} {
		t.Run(k.name, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				if k.change != nil {
					a.known("x.json")
					k.change(a, "x.json")
				}
				before := deletesKept.Load()
				if st := a.c.remove("/x.json"); st != stOK {
					t.Fatalf("remove: status %d", st)
				}
				if k.name == "a tag" {
					if st := a.c.remove("/._x.json"); st != stOK {
						t.Fatalf("remove of the tag: status %d", st)
					}
				}
				a.uploads(true)
				a.ends(map[string][]byte{})
				if n := deletesKept.Load() - before; n != 0 {
					t.Errorf("%d deletes kept the file", n)
				}
			})
		})
	}
}

func (c *macClient) rmdir(name string) uint32 {
	st, _ := c.call("RMDIR "+name, &struct {
		rpc.Header
		Dir  []byte
		Name string
	}{hdr(nfsc.NFSProc3RmDir), c.dir(name), path.Base(name)})
	return st
}

// A save here waits for the name, made from the version that this Mac showed, and a
// teammate's version has the name on the server by now. The delete ends the save and
// leaves the teammate's version.
func TestADeleteOverASaveThatWaitsLeavesATeammatesVersion(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.volumeCompares()
		a.onServer("/x.json", teamOld)
		a.known("x.json")
		a.uploads(false)
		if !a.c.save("/x.json", teamMine) {
			t.Fatal(a.c.log)
		}
		a.teammate("x.json", teamTheirs)
		if st := a.c.remove("/x.json"); st != stOK {
			t.Fatalf("remove: status %d", st)
		}
		a.uploads(true)
		a.ends(map[string][]byte{"x.json": teamTheirs})
	})
}

// rm -r of a folder in which a teammate saved a new version: that file stays, and the
// folder is not empty. The program hears that, as from any folder that is not empty.
func TestRemoveOfAFolderWithATeammatesNewVersion(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.volumeCompares()
		if st := a.c.mkdir("/d"); st != stOK {
			t.Fatalf("mkdir: %d", st)
		}
		a.onServer("/d/x.json", teamOld)
		a.onServer("/d/y.json", teamOld)
		a.known("d/x.json")
		a.known("d/y.json")
		a.teammateIn("d", "x.json", teamTheirs)
		before := deletesKept.Load()
		for _, name := range []string{"/d/x.json", "/d/y.json"} {
			if st := a.c.remove(name); st != stOK {
				t.Fatalf("remove %s: status %d", name, st)
			}
		}
		if n := deletesKept.Load() - before; n != 1 {
			t.Errorf("%d deletes kept the file, want 1", n)
		}
		if st := a.c.rmdir("/d"); st == stOK {
			t.Error("the folder went with the teammate's version in it")
		}
		if body, _ := a.serverFile("d/x.json"); !bytes.Equal(body, teamTheirs) {
			t.Errorf("the teammate's version: %d bytes", len(body))
		}
	})
}

// A juicefs without patch 0058 does not compare: the delete goes by the name, as
// before, and is counted.
func TestADeleteWithAnOlderJuicefs(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x.json", teamOld)
		a.known("x.json")
		was := tellUnlink
		tellUnlink = func(*JuiceMountHandler, byte, uint64, string, ...uint64) error { return errControlUnsupported }
		t.Cleanup(func() { tellUnlink = was })
		before := deletesUnchecked.Load()
		if st := a.c.remove("/x.json"); st != stOK {
			t.Fatalf("remove: status %d", st)
		}
		if deletesUnchecked.Load() == before {
			t.Error("the delete by the name is not counted")
		}
		a.ends(map[string][]byte{})
	})
}

// juicefs does not confirm the conditional unlink message: with atomic what=3, a
// lost reply never downgrades to an unchecked delete by name; the file stays and the
// client receives a retryable status.
func TestADeleteWhoseMessageIsNotConfirmed(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x.json", teamOld)
		a.known("x.json")
		was := tellUnlink
		tellUnlink = func(*JuiceMountHandler, byte, uint64, string, ...uint64) error { return errControlLost }
		t.Cleanup(func() { tellUnlink = was })
		before := deletesUnchecked.Load()
		a.c.end = time.Now().Add(150 * time.Millisecond)
		st := a.c.remove("/x.json")
		a.c.end = time.Time{}
		if st != stJukebox {
			t.Fatalf("remove: status %d, want JUKEBOX (%d)", st, stJukebox)
		}
		if deletesUnchecked.Load() != before {
			t.Error("a lost control reply must not fall back to an unchecked delete")
		}
		a.ends(map[string][]byte{"x.json": teamOld})
	})
}

// A program moves the old version away and deletes it (moved_away.go). The delete
// removes the file that the look found under the former name, and no other: one that
// takes that name between the look and the delete stays.
func TestADeleteAfterAMoveAwayRemovesTheFileThatWasLookedAt(t *testing.T) {
	const size = 5000
	mine, theirs := patternedPayload(size, 2), patternedPayload(size, 7)
	e := startTwoEditors(t, size)
	compared := startComparingUnlinks(t, filepath.Dir(e.dest))
	simulateNFSCreateThenWrite(t, e.jfs, e.name+".tmp", mine, 1<<20)
	if err := errors.Join(e.jfs.Rename(e.name, e.name+".old"), e.jfs.Rename(e.name+".tmp", e.name)); err != nil {
		t.Fatal(err)
	}
	betweenLookAndUnlink = func(name string, _ metadata.FileNow) {
		if name == e.name+".old" {
			betweenLookAndUnlink = nil
			swapFile(t, e.dest+".old", theirs)
		}
	}
	t.Cleanup(func() { betweenLookAndUnlink = nil })
	if err := e.jfs.Remove(e.name + ".old"); err == nil {
		t.Error("the delete succeeded at once")
	}
	if compared() == 0 {
		t.Error("the delete did not say which file it removes")
	}
	_ = e.jfs.Remove(e.name + ".old") // macOS asks again
	found := false
	entries, _ := os.ReadDir(filepath.Dir(e.dest))
	for _, f := range entries {
		if got, _ := os.ReadFile(filepath.Join(filepath.Dir(e.dest), f.Name())); bytes.Equal(got, theirs) {
			found = true
		}
	}
	if !found {
		t.Error("the file that came between the look and the delete is gone")
	}
}

// The list does not say enough (a row without nanoseconds), so the app looks first, and
// the look finds the file that this Mac shows. A teammate replaces it between the look
// and the unlink. The unlink refuses, and the teammate's version stays.
func TestADeleteAfterALookThatAChangeOvertakes(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.volumeCompares()
		a.onServer("/x.json", teamOld)
		a.known("x.json")
		row := *a.store.LookupByPath("x.json")
		row.MtimeNsecKnown = false
		if err := a.store.Insert(&row); err != nil {
			t.Fatal(err)
		}
		betweenLookAndUnlink = func(name string, _ metadata.FileNow) {
			betweenLookAndUnlink = nil
			a.teammate(name, teamTheirs)
		}
		t.Cleanup(func() { betweenLookAndUnlink = nil })
		if st := a.c.remove("/x.json"); st != stOK {
			t.Fatalf("remove: status %d", st)
		}
		a.ends(map[string][]byte{"x.json": teamTheirs})
	})
}

// TestAuditFinding2OnlineRemoveOverWaitingOfflineSaveKeepsTeammate verifies that
// an online REMOVE over a waiting offline save (which has negative CtimeNs upper bound)
// never downgrades to an unchecked fsRemove and destroys a teammate's newer version.
func TestAuditFinding2OnlineRemoveOverWaitingOfflineSaveKeepsTeammate(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x", teamOld)
		a.known("x")

		// Save over /x while offline -> waiting save gets SpoolBaseReplace with CtimeNs < 0.
		a.offline()
		a.saveByRename("x", teamMine)
		save := a.srv.Handler().localSave("x")
		if !save.waits || save.base.CtimeNs >= 0 {
			t.Fatalf("precondition: want waiting save with negative CtimeNs, got waits=%v base=%+v", save.waits, save.base)
		}
		if !(shownFile{entry: a.store.LookupByPath("x"), save: save}).namesAFile() {
			t.Fatal("shownFile.namesAFile() returned false for waiting offline save with negative CtimeNs")
		}

		// Teammate replaces /x on the server while Mac A is offline.
		theirs := patternedPayload(len(teamOld)+23, 83)
		a.behindTheLink(func() error { a.teammate("x", theirs); return nil })

		// Mac A reconnects online with drainer paused so the waiting save is still pending,
		// and issues REMOVE /x. The teammate's version on the server MUST NOT be deleted.
		a.uploads(false)
		a.online()
		if st := a.c.remove("/x"); st != stOK {
			t.Fatalf("REMOVE /x returned status %v, want stOK", st)
		}
		got := a.onServerNow("x")
		if !bytes.Equal(got, theirs) {
			t.Fatalf("teammate's /x was destroyed or altered by REMOVE over waiting offline save: got len=%d, want len=%d", len(got), len(theirs))
		}
	})
}
