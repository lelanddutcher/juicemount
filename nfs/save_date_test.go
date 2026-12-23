package nfs

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

func nfsDate(t nfsc.NFS3Time) int64 { return int64(t.Seconds)*1e9 + int64(t.Nseconds) }

func dateAttr(ns int64) nfsc.Sattr3 {
	return nfsc.Sattr3{Mtime: nfsc.SetTime{SetIt: nfsc.SetToClientTime,
		Time: nfsc.NFS3Time{Seconds: uint32(ns / 1e9), Nseconds: uint32(ns % 1e9)}}}
}

// date is what GETATTR says about name.
func (c *saveClient) date(name string) (ns int64, err error) {
	err = again(func() error {
		_, fh, err := c.v.Lookup(name)
		if err != nil {
			return err
		}
		a, err := c.v.GetAttr(fh)
		if err == nil {
			ns = nfsDate(a.Mtime)
		}
		return err
	})
	return ns, err
}

// listedDate is what READDIRPLUS says.
func (c *saveClient) listedDate(name string) (ns int64, err error) {
	var entries []*nfsc.EntryPlus
	for i := 0; i < 20; i++ {
		err = again(func() (err error) { entries, err = c.v.ReadDirPlus(path.Dir(name)); return err })
		if err == nil || !strings.Contains(err.Error(), "BAD_COOKIE") {
			break
		}
	}
	for _, e := range entries {
		if e.FileName == path.Base(name) {
			return nfsDate(e.Attr.Attr.Mtime), err
		}
	}
	return 0, errors.Join(err, os.ErrNotExist)
}

// stampAsJuiceFS gives an in-place write the date of the write itself. The disk
// below the test rounds it down to a clock tick.
func stampAsJuiceFS(t *testing.T, p *peerApp) {
	p.srv.Handler().testAfterInPlaceMutation = func(name, _ string) {
		now := time.Now()
		if err := os.Chtimes(p.volume("/"+name), now, now); err != nil {
			t.Error(err)
		}
	}
}

// One save has one date, the server's to the nanosecond: while it waits, through
// the upload, after the feeds and after a restart.
func TestOneDatePerSave(t *testing.T) {
	old := time.Date(2019, 3, 4, 5, 6, 7, 89012345, time.UTC).UnixNano()
	body := patternedPayload(70000, 3)
	uploaded := func(p *peerApp, c *saveClient, name string) {
		x := &oldHandleCase{T: c.t, p: p, c: c, name: name}
		x.uploadedFile()
	}
	ways := []struct {
		name string
		date int64 // what the application set last
		save func(p *peerApp, c *saveClient, name string) error
	}{
		{"new file", 0, func(p *peerApp, c *saveClient, name string) error { return c.save(name, body) }},
		{"sidecar", 0, func(p *peerApp, c *saveClient, name string) error {
			return c.save("/._"+name[1:], patternedPayload(300, 1))
		}},
		{"rename over", 0, func(p *peerApp, c *saveClient, name string) error {
			uploaded(p, c, name)
			if err := c.save(name+".tmp", body); err != nil {
				return err
			}
			return c.rename(name+".tmp", name)
		}},
		{"offline save over", 0, func(p *peerApp, c *saveClient, name string) error {
			uploaded(p, c, name)
			(&oldHandleCase{T: c.t, p: p, c: c, name: name}).saveOver(c.handleOf(c.t, name), body)
			return nil
		}},
		{"append", 0, func(p *peerApp, c *saveClient, name string) error {
			uploaded(p, c, name)
			return c.append(name, 150000, oneLine)
		}},
		{"copy with date", old, func(p *peerApp, c *saveClient, name string) error {
			return c.setAttr(c.create(c.t, name, body), dateAttr(old))
		}},
		{"date of an uploaded file", old, func(p *peerApp, c *saveClient, name string) error {
			uploaded(p, c, name)
			return c.setAttr(c.handleOf(c.t, name), dateAttr(old))
		}},
	}
	p := startPeerApp(t)
	stampAsJuiceFS(t, p)
	dates := make([]int64, len(ways))
	file := func(i int) string {
		if ways[i].name == "sidecar" {
			return fmt.Sprintf("/._d%d", i)
		}
		return fmt.Sprintf("/d%d", i)
	}
	t.Run("upload", func(t *testing.T) {
		for i, w := range ways {
			t.Run(w.name, func(t *testing.T) {
				t.Parallel()
				c := p.dial()
				c.t = t
				if err := w.save(p, c, fmt.Sprintf("/d%d", i)); err != nil {
					t.Fatal(err)
				}
				name := file(i)
				first, err := c.date(name)
				if err != nil {
					t.Fatal(err)
				}
				dates[i] = first
				same := func(when string) {
					t.Helper()
					if at, err := c.date(name); err != nil || at != first {
						t.Errorf("%s: the date moved by %d ns, %v", when, at-first, err)
					}
					if at, err := c.listedDate(name); err != nil || at != first {
						t.Errorf("%s: the listing has a date %d ns off, %v", when, at-first, err)
					}
				}
				if w.date != 0 && first != w.date {
					t.Errorf("the date is %d ns off the one that was set", first-w.date)
				}
				same("before the upload")
				stop := make(chan struct{})
				var watch sync.WaitGroup
				watch.Add(1)
				go func() {
					defer watch.Done()
					w := p.dial()
					for {
						select {
						case <-stop:
							return
						case <-time.After(5 * time.Millisecond):
						}
						if at, err := w.date(name); err != nil || at != first {
							t.Errorf("during the upload: the date moved by %d ns, %v", at-first, err)
							return
						}
					}
				}()
				p.uploaded(name)
				p.redis.changed("d", "/")
				p.redis.changed("i", name)
				time.Sleep(300 * time.Millisecond)
				p.redis.changed("i", name)
				time.Sleep(300 * time.Millisecond)
				close(stop)
				watch.Wait()
				same("after the feeds")
				if fi, err := os.Stat(p.volume(name)); err != nil || fi.ModTime().UnixNano() != first {
					t.Errorf("the server has another date: %v, %v", fi.ModTime().UnixNano()-first, err)
				}
			})
		}
	})
	// Two saves that are not uploaded when the app stops.
	c := p.dial()
	late := []string{"/late", "/latedate"}
	if err := c.save(late[0], body); err != nil {
		t.Fatal(err)
	}
	if err := c.setAttr(c.create(t, late[1], body), dateAttr(old)); err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{}
	for _, name := range late {
		at, err := c.date(name)
		if err != nil {
			t.Fatal(err)
		}
		want[name] = at
	}
	for i := range ways {
		want[file(i)] = dates[i]
	}
	p.stop()
	a := startSaveApp(t, p.dir) // no feed: what the app itself kept
	defer a.stop()
	c = a.dial()
	check := func(when string) {
		t.Helper()
		for name, first := range want {
			if at, err := c.date(name); err != nil || at != first {
				t.Errorf("%s %s: the date moved by %d ns, %v", name, when, at-first, err)
			}
		}
	}
	check("after a restart")
	a.uploaded(late...)
	check("after the upload")
}

// An application sets the date while the upload runs, after the upload has read
// it and before its end.
func TestDateSetDuringTheUploadWins(t *testing.T) {
	want := time.Date(2020, 1, 2, 3, 4, 5, 678901234, time.UTC)
	for _, size := range []int{300, 9 << 20} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			jfs, spool, drainer, root := newSpoolWiredHandlerNoDrain(t)
			body := patternedPayload(size, 2)
			simulateNFSCreateThenWrite(t, jfs, "f.mov", body, len(body))
			save, _ := spool.LookupActive("f.mov")
			spool.sweepOnce(0)
			drainPreInstallHook = func(*metadata.SpoolRow) {
				if done, err := save.setDate(want, false); !done || err != nil {
					t.Errorf("set the date: %v, %v", done, err)
				}
			}
			defer func() { drainPreInstallHook = nil }()
			drainAllForTest(t, drainer)
			if _, waits := spool.LookupActive("f.mov"); waits {
				t.Fatal("the upload did not end")
			}
			fi, err := os.Stat(filepath.Join(root, "f.mov"))
			if err != nil || !fi.ModTime().Equal(want) {
				t.Errorf("the server's date is %v, %v; want %v", fi.ModTime(), err, want)
			}
			if row := jfs.handler.store.LookupByPath("f.mov"); !row.Mtime.Equal(want) || !row.MtimeNsecKnown {
				t.Errorf("the row's date is %v (known %v), want %v", row.Mtime, row.MtimeNsecKnown, want)
			}
		})
	}
}

// Something other than a write moves the date of the local copy.
func TestLocalCopyKeepsTheShownDate(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	simulateNFSCreateThenWrite(t, jfs, "f.mov", []byte("abc"), 3)
	save, _ := spool.LookupActive("f.mov")
	shown := save.ModTime()
	other := shown.Add(time.Hour)
	if err := os.Chtimes(save.SpoolFilePath(), other, other); err != nil {
		t.Fatal(err)
	}
	spool.sweepOnce(0)
	if fi, err := os.Stat(save.SpoolFilePath()); err != nil || !fi.ModTime().Equal(shown) {
		t.Errorf("the finished copy has the date %v, %v; shown was %v", fi.ModTime(), err, shown)
	}
}

// The feed's answer can be older than an in-place write. Only a date from the
// write itself is called known.
func TestInPlaceWriteDoesNotCallAnOldDateKnown(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	const name = "/f.mov"
	body := (&oldHandleCase{T: t, p: p, c: c, name: name}).uploadedFile()
	before := time.Now().Add(-time.Minute)
	p.srv.Handler().testAfterInPlaceMutation = func(string, string) { _ = os.Chtimes(p.volume(name), before, before) }
	if err := c.append(name, int64(len(body)), oneLine); err != nil {
		t.Fatal(err)
	}
	if row := p.store.LookupByPath(name[1:]); row.MtimeNsecKnown {
		t.Errorf("the row calls %v known", row.Mtime)
	}
}

// A teammate's change of our file still moves the date, also when its own date
// is just below ours.
func TestTeammatesChangeMovesOurDate(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	const name = "/f.mov"
	(&oldHandleCase{T: t, p: p, c: c, name: name}).uploadedFile()
	ours, err := c.date(name)
	if err != nil {
		t.Fatal(err)
	}
	theirs := time.Unix(0, ours-1)
	if err := os.WriteFile(p.volume(name), patternedPayload(700, 9), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(p.volume(name), theirs, theirs); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(20 * time.Second); c.sizeOf(name) != 700; time.Sleep(20 * time.Millisecond) {
		p.redis.changed("i", name)
		if time.Now().After(end) {
			t.Fatal("the change did not arrive")
		}
	}
	if now, err := c.date(name); err != nil || now <= ours {
		t.Errorf("the date moved by %d ns, %v; the Mac keeps its old pages", now-ours, err)
	}
}

// The verifier of a listing stays the same while a file of it is written.
func TestListingVerifierDuringAWrite(t *testing.T) {
	jfs, spool, _, _ := newSpoolWiredHandlerNoDrain(t)
	simulateNFSCreateThenWrite(t, jfs, "d/f.mov", []byte("abc"), 3)
	save, _ := spool.LookupActive("d/f.mov")
	verifier := func() uint64 {
		infos, err := jfs.ReadDir("d")
		if err != nil || len(infos) != 1 || !infos[0].ModTime().Equal(save.ModTime()) {
			t.Fatalf("listing %v, %v; want the date %v", infos, err, save.ModTime())
		}
		return jfs.handler.VerifierFor("d", infos)
	}
	before := verifier()
	if _, err := save.setDate(time.Unix(1500000000, 5), true); err != nil {
		t.Fatal(err)
	}
	if after := verifier(); after != before {
		t.Error("the listing starts over when a WRITE moves the date")
	}
}

// The app stopped after an atomic save had taken its name on the server, and an
// application had set a date since. The save must not conflict with itself.
func TestLandedReplacementWithANewDateIsOurs(t *testing.T) {
	spool, d := newTestDrainer(t, DrainerConfig{MaxAttempts: 5, BackoffBase: time.Millisecond})
	const name = "proj/edit.prproj"
	dest := writeBackendFile(t, d, name, []byte("version 1 on the server"))
	mirrorSeesBackend(t, spool, name, dest)
	payload := patternedPayload(2<<20, 2)
	e := writeSpoolEntry(t, spool, name+".tmp", payload)
	if _, _, err := spool.MigrateForRename(name+".tmp", name); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dest+".stage", payload, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dest+".stage", dest); err != nil {
		t.Fatal(err)
	}
	want := time.Unix(1500000000, 123456789)
	if _, err := e.setDate(want, false); err != nil {
		t.Fatal(err)
	}
	probeDrainLoop(d)
	assertOnlyOwnFile(t, spool, e, dest, payload)
	if fi, err := os.Stat(dest); err != nil || !fi.ModTime().Equal(want) {
		t.Errorf("the server's date is %v, %v; want %v", fi.ModTime(), err, want)
	}
}

// An application sets the date while the end of an upload is held.
func TestDateSetWhileTheEndIsHeld(t *testing.T) {
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	d.ns = jfs.handler
	const name = "clip.mov"
	failLastStepOnce(d, name, func() {})
	simulateNFSCreateThenWrite(t, jfs, name, patternedPayload(9000, 1), 9000)
	spool.sweepOnce(0)
	drainAllForTest(t, d)
	want := time.Unix(1500000000, 123456789)
	if err := jfs.handler.Change(jfs).Chtimes(name, want, want); err != nil {
		t.Fatal(err)
	}
	untilNothingHeld(t, spool, d)
	if fi, err := os.Stat(filepath.Join(root, name)); err != nil || !fi.ModTime().Equal(want) {
		t.Errorf("the server's date is %v, %v; want %v", fi.ModTime(), err, want)
	}
	if fi, err := jfs.Lstat(name); err != nil || !fi.ModTime().Equal(want) {
		t.Errorf("the date shown is %v, %v; want %v", fi.ModTime(), err, want)
	}
}

// Our file had an old date, then our own write moved it. A teammate's save with
// that old date again must not look like the version we had.
func TestTeammateBringsBackOurOldDate(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	stampAsJuiceFS(t, p)
	c := p.dial()
	const name = "/f.mov"
	body := (&oldHandleCase{T: t, p: p, c: c, name: name}).uploadedFile()
	old := time.Now().Add(-48 * time.Hour)
	if err := c.setAttr(c.handleOf(t, name), dateAttr(old.UnixNano())); err != nil {
		t.Fatal(err)
	}
	if err := c.append(name, int64(len(body)), oneLine); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(os.WriteFile(p.volume(name), patternedPayload(700, 9), 0o644), os.Chtimes(p.volume(name), old, old)); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(20 * time.Second); c.sizeOf(name) != 700; time.Sleep(20 * time.Millisecond) {
		p.redis.changed("i", name)
		if time.Now().After(end) {
			t.Fatal("the change did not arrive")
		}
	}
	if at, err := c.date(name); err != nil || at == old.UnixNano() {
		t.Errorf("the date is again the one of our own version, %v", err)
	}
}

// The bytes of a save are on the server, but its upload could not end. Then the
// application sets a date: the retry still knows its own file, and one file with
// this date is left.
func TestDateSetAfterAnUploadThatDidNotEnd(t *testing.T) {
	want := time.Date(2020, 1, 2, 3, 4, 5, 678901234, time.UTC)
	for _, how := range []string{"refused", "failed", "killed"} {
		for _, size := range []int{smallFile, largeFile} {
			t.Run(fmt.Sprint(how, " ", size), func(t *testing.T) {
				u := startEndless(t, how, size, false, nil)
				save, ok := u.spool.LookupActive(u.name)
				if !ok {
					t.Fatal("no save waits")
				}
				if done, err := save.setDate(want, false); !done || err != nil {
					t.Fatalf("set the date: %v, %v", done, err)
				}
				u.ends(u.first, 0)
				if st := u.stat(u.name); st.Mtim.Nano() != want.UnixNano() {
					t.Errorf("the server's date is off by %d ns", st.Mtim.Nano()-want.UnixNano())
				}
			})
		}
	}
}

// The last step changes the date on the server, and then it fails. The record of
// the upload has the older date.
func TestDateSettledBeforeTheLastStepFailed(t *testing.T) {
	want := time.Date(2020, 1, 2, 3, 4, 5, 678901234, time.UTC)
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	u := &endlessUpload{t: t, jfs: jfs, spool: spool, d: d, root: root, name: "clip.mov", first: patternedPayload(largeFile, 1)}
	jfs.handler.drainer.Store(d)
	u.save(u.first)
	save, _ := spool.LookupActive(u.name)
	drainPreInstallHook = func(*metadata.SpoolRow) { _, _ = save.setDate(want, false) }
	defer func() { drainPreInstallHook = nil }()
	commit, failed := d.onDrainCommit, false
	d.onDrainCommit = func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
		if failed {
			return commit(item)
		}
		failed = true
		row, err := spool.Meta().Get(item.SpoolID)
		if err != nil {
			t.Fatal(err)
		}
		d.failTransient(row, unix.EIO)
		return metadata.DrainCommitResult{SpoolID: item.SpoolID}, nil
	}
	u.drain(1)
	if st := u.stat(u.name); !failed || st.Mtim.Nano() != want.UnixNano() {
		t.Fatalf("precondition: failed %v, the server's date is off by %d ns", failed, st.Mtim.Nano()-want.UnixNano())
	}
	u.ends(u.first, 0)
	if st := u.stat(u.name); st.Mtim.Nano() != want.UnixNano() {
		t.Errorf("the server's date is off by %d ns", st.Mtim.Nano()-want.UnixNano())
	}
}

// A date that the volume did not take is not answered "done".
func TestFailedDateChangeIsNotDone(t *testing.T) {
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	const name = "clip.mov"
	if err := os.Symlink(name, filepath.Join(root, name)); err != nil { // to itself: every call fails
		t.Fatal(err)
	}
	was := time.Unix(1700000000, 5)
	row := metadata.MakeEntry(name, false, 4, was, 9001)
	row.Mode = 0o644
	if err := jfs.handler.store.Insert(row); err != nil {
		t.Fatal(err)
	}
	if err := (&juiceChange{handler: jfs.handler}).Chtimes(name, time.Time{}, was.Add(time.Hour)); err == nil {
		t.Error("the answer is done")
	}
	if got := jfs.handler.store.LookupByPath(name).Mtime; !got.Equal(was) {
		t.Errorf("the mirror has the date %v, want %v", got, was)
	}
}
