package nfs

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

func writeCall(fh, body []byte) any {
	return &struct {
		rpc.Header
		FH            []byte
		Offset        uint64
		Count, Stable uint32
		Data          []byte
	}{hdr(nfsc.NFSProc3Write), fh, 0, uint32(len(body)), 0, body}
}

func (c *macClient) write(fh, body []byte) uint32 {
	st, _ := c.call("WRITE", writeCall(fh, body))
	return st
}

const (
	stIO    = 5
	stStale = 70
)

// heldWrite sends a WRITE, and runs change after the server has looked its handle
// up and before the WRITE gets its turn.
func (a *timeoutApp) heldWrite(name string, send func() uint32, change func()) uint32 {
	a.t.Helper()
	h := a.srv.Handler()
	free, err := h.continuations.acquire(name, time.Now().Add(5*time.Second), nil)
	if err != nil {
		a.t.Fatal(err)
	}
	done := make(chan uint32, 1)
	go func() { done <- send() }()
	for end := time.Now().Add(30 * time.Second); ; time.Sleep(time.Millisecond) {
		h.continuations.mu.Lock()
		n := h.continuations.waiters
		h.continuations.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(end) {
			a.t.Fatal("the WRITE did not wait")
		}
	}
	change()
	free()
	return <-done
}

// feedRow gives name's row another inode, as a feed does.
func (a *timeoutApp) feedRow(name string, inode uint64) {
	a.t.Helper()
	if err := a.store.Insert(metadata.MakeEntry(name, false, 0, time.Now(), inode)); err != nil {
		a.t.Fatal(err)
	}
}

// rowAnew is feedRow with the inode of name's file on the volume. The row is a
// new one, also if it had this inode before.
func (a *timeoutApp) rowAnew(name string) {
	a.t.Helper()
	info, err := os.Stat(filepath.Join(a.dir, "nas", name))
	if err != nil {
		a.t.Error(err)
		return
	}
	a.feedRow(name, 4711)
	a.feedRow(name, inodeOnVolume(info))
}

func (a *timeoutApp) volume(name string) []byte {
	b, _ := os.ReadFile(filepath.Join(a.dir, "nas", name))
	return b
}

// writeOnce is write without a resend.
func (c *macClient) writeOnce(fh, body []byte) uint32 {
	r, err := c.v.Call(writeCall(fh, body))
	if err != nil {
		c.t.Fatal(err)
	}
	st, err := xdr.ReadUint32(r)
	if err != nil {
		c.t.Fatal(err)
	}
	return st
}

// Finder makes the file first and writes it later. A WRITE that finds the row
// of its file changed since it was sent has written nothing yet. An I/O error
// then leaves an empty file that is uploaded as the finished copy, so the
// WRITE must be sent again.
func TestWriteOutlivesAChangedRow(t *testing.T) {
	body := patternedPayload(20<<10, 3)
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, a *timeoutApp, s *echoServer)
	}{
		{"the late echo of an earlier delete", func(t *testing.T, a *timeoutApp, s *echoServer) { s.deliver(t, "delete") }},
		{"a feed row with the inode of the volume", func(t *testing.T, a *timeoutApp, _ *echoServer) { a.feedRow("x", 4711) }},
		{"a row that is not saved yet", func(t *testing.T, a *timeoutApp, _ *echoServer) {
			e := metadata.MakeEntry("x", false, 0, time.Now(), a.store.LookupByPath("x").Inode)
			e.LocalOnly = true
			a.store.InsertToCache(e)
			time.AfterFunc(300*time.Millisecond, func() { _ = a.store.Insert(e) })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, c, s := startEchoApp(t, "5")
			if !c.save("/x", nil) || c.remove("/x") != stOK || !c.save("/x", nil) {
				t.Fatal(c.log)
			}
			st, fh := c.lookup("/x")
			if st != stOK {
				t.Fatal(st)
			}
			if st := a.heldWrite("x", func() uint32 { return c.write(fh, body) }, func() { tc.change(t, a, s) }); st != stOK {
				t.Errorf("WRITE: %d", st)
			}
			if n := a.finish(); n != 0 {
				t.Errorf("%d uploads are stuck", n)
			}
			if got := a.volume("x"); !bytes.Equal(got, body) {
				t.Errorf("the volume holds %d of %d bytes", len(got), len(body))
			}
		})
	}
}

// finish uploads what waits, without the idle time and the wait for refused
// WRITEs, which are longer than a test. It returns what is left.
func (a *timeoutApp) finish() int {
	a.t.Helper()
	for _, e := range a.spool.index.Snapshot() {
		e.awaitWrite(time.Time{})
		e.finalizeIfIdle(0)
	}
	return a.uploaded(40 * time.Second)
}

// A handle leads to a name. When the name got another file, a WRITE that is
// sent again must not write there. Its own file gets it, wherever it is.
func TestRepeatedWriteReachesOnlyItsOwnFile(t *testing.T) {
	theirs, ours := patternedPayload(20<<10, 7), patternedPayload(20<<10, 2)
	type step func(t *testing.T, a *timeoutApp, c *macClient)
	replace := func(t *testing.T, _ *timeoutApp, c *macClient) {
		if !c.save("/y", theirs) || !c.rename("/y", "/x") {
			t.Fatal(c.log)
		}
	}
	upload := func(t *testing.T, a *timeoutApp, _ *macClient) {
		if n := a.finish(); n != 0 {
			t.Fatalf("%d uploads are stuck", n)
		}
	}
	nothing := func(*testing.T, *timeoutApp, *macClient) {}
	for _, tc := range []struct {
		name          string
		before, after step   // before the refused WRITE, and between it and its resend
		at            string // where the WRITE must be; "": nowhere, x holds the other file
	}{
		{"replaced by a save that waits", nothing, replace, ""},
		{"replaced by an uploaded save", nothing, func(t *testing.T, a *timeoutApp, c *macClient) { replace(t, a, c); upload(t, a, c) }, ""},
		{"deleted and made again", nothing, func(t *testing.T, a *timeoutApp, c *macClient) {
			if c.remove("/x") != stOK || !c.save("/x", theirs) {
				t.Fatal(c.log)
			}
		}, ""},
		{"on the volume, and replaced", upload, replace, ""},
		{"on the volume, and replaced there by another client", upload, func(t *testing.T, a *timeoutApp, _ *macClient) {
			tmp := filepath.Join(a.dir, "nas/theirs")
			if err := os.WriteFile(tmp, theirs, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(tmp, filepath.Join(a.dir, "nas/x")); err != nil {
				t.Fatal(err)
			}
			a.srv.Handler().invalidateWriteFDs("x", false) // as after some idle time
		}, ""},
		{"nothing happened", nothing, nothing, "x"},
		{"uploaded meanwhile", nothing, upload, "x"},
		{"on the volume", upload, nothing, "x"},
		{"renamed", nothing, func(t *testing.T, a *timeoutApp, c *macClient) {
			save, _ := a.spool.LookupActive("x")
			a.feedRow("x", save.Inode()) // the row is right again
			if !c.rename("/x", "/z") {
				t.Fatal(c.log)
			}
		}, "z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a, c := startQuietApp(t)
			if !c.save("/x", nil) {
				t.Fatal(c.log)
			}
			_, fh := c.lookup("/x")
			tc.before(t, a, c)
			_, saved := a.spool.LookupActive("x")
			if st := a.refuseOnce(c, fh, ours, saved); st != stJukebox {
				t.Fatalf("the refused WRITE got %d, want try later", st)
			}
			tc.after(t, a, c)
			st := c.write(fh, ours)
			upload(t, a, c)
			if tc.at != "" {
				if got := a.volume(tc.at); st != stOK || !bytes.Equal(got, ours) {
					t.Errorf("WRITE: %d; its file on the volume does not have the bytes (%d)", st, len(got))
				}
				return
			}
			if st != stStale {
				t.Errorf("WRITE: %d, want %d", st, stStale)
			}
			if !bytes.Equal(a.volume("x"), theirs) {
				t.Error("x does not hold the other file")
			}
		})
	}
}

// refuseOnce sends one WRITE that is refused because the row of x changed.
func (a *timeoutApp) refuseOnce(c *macClient, fh, body []byte, saved bool) uint32 {
	a.t.Helper()
	if saved {
		return a.heldWrite("x", func() uint32 { return c.writeOnce(fh, body) }, func() { a.feedRow("x", 4711) })
	}
	return a.refuseAt("write", func() uint32 { return c.writeOnce(fh, body) }, func() { a.rowAnew("x") })
}

// refuseAt runs change when the operation on x that send starts reaches phase.
func (a *timeoutApp) refuseAt(phase string, send func() uint32, change func()) uint32 {
	var once sync.Once
	a.atPhase.Store(func(at, name string) {
		if at == phase && name == "x" {
			once.Do(change)
		}
	})
	defer a.atPhase.Store(func(string, string) {})
	return send()
}

// The WRITE that waits while this Mac puts another file at its name gets the
// error, as it always did, and not "try later".
func TestWriteWhoseFileWasReplacedIsNotSentAgain(t *testing.T) {
	ours, theirs := patternedPayload(20<<10, 2), patternedPayload(20<<10, 7)
	a, c := startQuietApp(t)
	if !c.save("/x", nil) {
		t.Fatal(c.log)
	}
	_, fh := c.lookup("/x")
	c.log = nil
	st := a.heldWrite("x", func() uint32 { return c.write(fh, ours) }, func() {
		if c2 := a.dial(); !c2.save("/y", theirs) || !c2.rename("/y", "/x") {
			t.Fatal(c2.log)
		}
	})
	if st != stIO || len(c.log) != 1 {
		t.Errorf("WRITE: %d after %d answers, want one I/O error", st, len(c.log))
	}
	if n := a.finish(); n != 0 || !bytes.Equal(a.volume("x"), theirs) {
		t.Errorf("%d uploads are stuck; the volume holds the new save: %v", n, bytes.Equal(a.volume("x"), theirs))
	}
}

// startQuietApp starts the app with no feed.
func startQuietApp(t *testing.T) (*timeoutApp, *macClient) {
	t.Helper()
	a := startTimeoutApp(t, t.TempDir())
	t.Cleanup(a.stop)
	return a, a.dial()
}

// The same after the upload of the empty file: the WRITE goes to the volume,
// and the row changes between its open and its turn to write.
func TestWriteToTheVolumeOutlivesAChangedRow(t *testing.T) {
	a, c, _ := startEchoApp(t, "1")
	if !c.save("/x", nil) || a.uploaded(10*time.Second) != 0 {
		t.Fatal(c.log)
	}
	_, fh := c.lookup("/x")
	fs, _, err := a.srv.Handler().FromHandle(fh)
	if err != nil {
		t.Fatal(err)
	}
	f, err := fs.OpenFile("x", os.O_RDWR, 0)
	for end := time.Now().Add(5 * time.Second); errors.Is(err, errFUSETimeout) && time.Now().Before(end); { // the upload still owns the name
		time.Sleep(10 * time.Millisecond)
		f, err = fs.OpenFile("x", os.O_RDWR, 0)
	}
	if err != nil {
		t.Fatal(err)
	}
	a.rowAnew("x")
	if _, err := f.(*writeFile).WriteAt([]byte("x"), 0); !errors.Is(err, errFUSETimeout) {
		t.Errorf("WRITE after the row changed: %v", err)
	}
	if err := f.Truncate(0); !errors.Is(err, errFUSETimeout) {
		t.Errorf("truncate after the row changed: %v", err)
	}
	_ = f.Close()
	// The row changes after the check of the row and before the first byte.
	if st := a.refuseAt("write", func() uint32 { return c.writeOnce(fh, []byte("body")) }, func() { a.rowAnew("x") }); st != stJukebox {
		t.Errorf("WRITE whose row changed just before its first byte: %d", st)
	}
	if _, fh := c.lookup("/x"); c.write(fh, []byte("body")) != stOK {
		t.Error(c.log)
	}
	if got, _ := os.ReadFile(filepath.Join(a.dir, "nas/x")); string(got) != "body" {
		t.Errorf("the volume holds %q", got)
	}
}

// Once a truncate has cut the file, a changed row is no reason to send it again.
func TestChangedFileIsNotSentAgain(t *testing.T) {
	a, c := startQuietApp(t)
	if !c.save("/x", []byte("body")) || a.finish() != 0 {
		t.Fatal(c.log)
	}
	_, fh := c.lookup("/x")
	h := a.srv.Handler()
	h.testAfterInPlaceMutation = func(string, string) { a.feedRow("x", 4711) }
	fs, _, err := h.FromHandle(fh)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.OpenFile("x", os.O_RDWR|os.O_TRUNC, 0); !errors.Is(err, metadata.ErrMirrorConflict) || errors.Is(err, errFUSETimeout) {
		t.Errorf("the truncate that cut the file: %v, want the error", err)
	}
	h.testAfterInPlaceMutation = nil
	// The name stays blocked (as before). Let the app stop.
	h.namespace.mu.Lock()
	clear(h.namespace.active)
	h.namespace.mu.Unlock()
}

// Only refusals count for the limit, and only those in a row.
func TestRefusedWriteEnds(t *testing.T) {
	const file, sec = 7, time.Second
	type tries struct {
		after time.Duration
		what  string
	}
	run := func(what string, after time.Duration, n int) (all []tries) {
		for range n {
			all = append(all, tries{after, what})
		}
		return all
	}
	join := func(parts ...[]tries) (all []tries) {
		for _, p := range parts {
			all = append(all, p...)
		}
		return all
	}
	for _, tc := range []struct {
		name  string
		tries []tries
		ends  bool // the last refusal is an error
	}{
		{"a first refusal", run("refused", 0, 1), false},
		{"refused for two minutes", run("refused", 30*sec, 5), false},
		{"refused for longer", run("refused", 30*sec, 6), true},
		{"many WRITEs of one file at once", run("refused", 0, 500), false},
		{"an hour between two refusals", run("refused", time.Hour, 5), false},
		{"the upload of the file had its name in between", join(run("refused", 0, 1), run("waited", 30*sec, 20), run("refused", 30*sec, 1)), false},
		{"refused, waited, and so on", join(run("refused", 30*sec, 3), run("waited", 30*sec, 1), run("refused", 30*sec, 3)), false},
		{"waits do not start it again", join(run("refused", 30*sec, 4), run("waited", 30*sec, 1), run("refused", 30*sec, 3)), true},
		{"a WRITE worked in between", join(run("refused", 30*sec, 4), run("worked", 0, 1), run("refused", 30*sec, 4)), false},
	} {
		now := time.Unix(1000, 0)
		r := &refusedWrites{now: func() time.Time { return now }}
		ends := false
		for _, try := range tc.tries {
			now = now.Add(try.after)
			switch try.what {
			case "refused":
				ends = !r.again(file)
			case "waited":
				r.waited(file)
			case "worked":
				r.worked(file)
			}
		}
		if ends != tc.ends {
			t.Errorf("%s: error %v, want %v", tc.name, ends, tc.ends)
		}
		if !r.known(file) {
			t.Errorf("%s: the handle is forgotten, and its next WRITE is not checked", tc.name)
		}
	}
	r := &refusedWrites{}
	for file := range uint64(2 * maxRefusedFiles) {
		r.again(file)
	}
	if len(r.files) != maxRefusedFiles || len(r.order) != maxRefusedFiles {
		t.Errorf("%d handles are remembered, want %d", len(r.files), maxRefusedFiles)
	}
}

// The limit holds for a file that waits here and for one on the volume. Waits
// for another reason do not count, and a new file at the name starts anew.
func TestLimitOfRefusedWrites(t *testing.T) {
	for _, where := range []string{"in the spool", "on the volume"} {
		t.Run(where, func(t *testing.T) {
			a, c := startQuietApp(t)
			h := a.srv.Handler()
			var passed atomic.Int64
			h.refusedWrites.now = func() time.Time { return time.Unix(1000+passed.Load(), 0) }
			file := func() []byte {
				if !c.save("/x", nil) {
					t.Fatal(c.log)
				}
				_, fh := c.lookup("/x")
				if where == "on the volume" && a.finish() != 0 {
					t.Fatal("stuck")
				}
				return fh
			}
			refuse := func(fh []byte) uint32 {
				if where == "on the volume" {
					return a.refuseAt("write", func() uint32 { return c.writeOnce(fh, []byte("body")) }, func() { a.rowAnew("x") })
				}
				own, err := h.export.inode(fh)
				if err != nil {
					t.Fatal(err)
				}
				a.feedRow("x", own) // the handle leads to its save again
				return a.heldWrite("x", func() uint32 { return c.writeOnce(fh, []byte("body")) }, func() { a.feedRow("x", 4711) })
			}
			fh := file()
			for n := range 3 {
				if st := refuse(fh); st != stJukebox {
					t.Fatalf("refusal %d: %d", n, st)
				}
				passed.Add(30)
			}
			op := h.namespace.begin([]string{"x"}) // an upload has the name
			if op == nil {
				t.Fatal("x is in use")
			}
			for range 10 {
				if st := c.writeOnce(fh, []byte("body")); st != stJukebox {
					t.Fatalf("a WRITE while the upload has the name: %d", st)
				}
				passed.Add(30)
			}
			op.finish(nil)
			for n := range 3 {
				if st := refuse(fh); st != stJukebox {
					t.Fatalf("refusal %d after a wait of 5 minutes: %d", n, st)
				}
				passed.Add(30)
			}
			if st := refuse(fh); st != stIO {
				t.Errorf("after more than two minutes of refusals: %d, want the I/O error", st)
			}
			// The user gives up and copies the file again.
			if st := c.remove("/x"); st != stOK {
				t.Fatal(st)
			}
			fh = file()
			if st := refuse(fh); st != stJukebox {
				t.Errorf("the first refusal of a new file: %d, want try later", st)
			}
			if st := c.write(fh, []byte("body")); st != stOK {
				t.Errorf("the new file's WRITE: %d", st)
			}
		})
	}
}

// The Mac waits up to 30 s before it sends the WRITE again. The empty file is
// not finished then, and must not be uploaded.
func TestFileIsNotUploadedWhileItsWriteIsAwaited(t *testing.T) {
	a, c := startQuietApp(t)
	if !c.save("/x", nil) {
		t.Fatal(c.log)
	}
	_, fh := c.lookup("/x")
	if st := a.refuseOnce(c, fh, []byte("body"), true); st != stJukebox {
		t.Fatal(st)
	}
	save, ok := a.spool.LookupActive("x")
	if !ok {
		t.Fatal("the save is gone")
	}
	save.lastWrite.Store(time.Now().Add(-40 * time.Second).UnixNano())
	if save.finalizeIfIdle(30 * time.Second) {
		t.Error("the file was finished while its WRITE was awaited")
	}
	save.awaitWrite(time.Now())
	if !save.finalizeIfIdle(30 * time.Second) {
		t.Error("the file is never finished")
	}
}

func TestUploadedInodesFollowTheFile(t *testing.T) {
	const local, other = 1<<63 | 1, 1<<63 | 2
	u := &uploadedInodes{}
	u.noteUpload(local, "51:100")
	u.noteUpload(100, "51:200") // the next save through the same handle
	u.adopt(local, 300)         // known already
	u.adopt(other, 300)
	for _, tc := range []struct {
		inode, node uint64
		want        bool
	}{{local, 200, true}, {100, 200, true}, {local, 300, false}, {other, 300, true}, {other, 200, false}, {200, 200, true}} {
		if got := u.same(tc.inode, tc.node); got != tc.want {
			t.Errorf("%x is %d: %v, want %v", tc.inode, tc.node, got, tc.want)
		}
	}
	for n := range uint64(maxUploadedInodes + 10) {
		u.note(1<<62|n, 1<<61|n)
	}
	if len(u.next) > maxUploadedInodes || len(u.order) > maxUploadedInodes {
		t.Errorf("%d files are remembered, want %d", len(u.next), maxUploadedInodes)
	}
}
