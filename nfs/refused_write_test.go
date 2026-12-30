package nfs

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

func writeCall(fh, body []byte) any { return writeCallAt(fh, 0, body) }

func writeCallAt(fh []byte, off uint64, body []byte) any {
	return &struct {
		rpc.Header
		FH            []byte
		Offset        uint64
		Count, Stable uint32
		Data          []byte
	}{hdr(nfsc.NFSProc3Write), fh, off, uint32(len(body)), 0, body}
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

// feedRow gives name's row another inode, as a feed does, and the size that the
// file has on the volume.
func (a *timeoutApp) feedRow(name string, inode uint64) {
	a.t.Helper()
	size := int64(0)
	if info, err := os.Stat(filepath.Join(a.dir, "nas", name)); err == nil {
		size = info.Size()
	}
	if err := a.store.Insert(metadata.MakeEntry(name, false, size, time.Now(), inode)); err != nil {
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
func (c *macClient) writeOnce(fh, body []byte) uint32 { return c.writeOnceAt(fh, 0, body) }

func (c *macClient) writeOnceAt(fh []byte, off uint64, body []byte) uint32 {
	r, err := c.v.Call(writeCallAt(fh, off, body))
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
		e.awaited.mu.Lock()
		e.awaited.list, e.awaited.more = nil, time.Time{}
		e.awaited.mu.Unlock()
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
	noRow := func(t *testing.T, a *timeoutApp, _ *macClient) { // only the name is known for the handle then
		save, _ := a.spool.LookupActive("x")
		a.feedRow("x", save.Inode())
		if err := a.store.Delete("x"); err != nil {
			t.Fatal(err)
		}
		if a.store.LookupByInode(save.Inode()) != nil {
			t.Fatal("the handle still leads to a row")
		}
	}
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
		{"the row went, and replaced", nothing, func(t *testing.T, a *timeoutApp, c *macClient) { noRow(t, a, c); replace(t, a, c) }, ""},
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
			a, c := startQuietApp(t)
			initBody := []byte("old")
			if strings.HasPrefix(tc.name, "on the volume") {
				// Partial write into an existing file on the volume (must stay larger than
				// ours so it exercises direct in-place writes rather than whole-file spooling).
				initBody = patternedPayload(len(ours)+4096, 1)
			}
			if !c.save("/x", initBody) {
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
				want := ours
				if strings.HasPrefix(tc.name, "on the volume") {
					want = append(bytes.Clone(ours), initBody[len(ours):]...)
				}
				if got := a.volume(tc.at); st != stOK || !bytes.Equal(got, want) {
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
	return a.refuseAt("x", func() uint32 { return c.writeOnce(fh, body) }, func() { a.rowAnew("x") })
}

// refuseAt runs change just before the operation that send starts writes to
// name on the volume.
func (a *timeoutApp) refuseAt(name string, send func() uint32, change func()) uint32 {
	var once sync.Once
	a.atPhase.Store(func(at, on string) {
		if at == "write" && on == name {
			once.Do(change)
		}
	})
	defer a.atPhase.Store(func(string, string) {})
	return send()
}

// The WRITE that waits while this Mac puts another file at its name hears that its file is
// gone, once, and not "try later".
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
	if st != uint32(nfslib.NFSStatusStale) || len(c.log) != 1 {
		t.Errorf("WRITE: %d after %d answers, want one \"stale\"", st, len(c.log))
	}
	if n := a.finish(); n != 0 || !bytes.Equal(a.volume("x"), theirs) {
		t.Errorf("%d uploads are stuck; the volume holds the new save: %v", n, bytes.Equal(a.volume("x"), theirs))
	}
}

// startQuietApp starts the app with no feed.
func startQuietApp(t *testing.T) (*timeoutApp, *macClient) {
	t.Helper()
	// On a busy machine a WRITE that a test holds back must not time out.
	if os.Getenv("JM_MUTATION_OP_TIMEOUT_MS") == "" {
		t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "60000")
	}
	a := startTimeoutApp(t, t.TempDir())
	t.Cleanup(a.stop)
	return a, a.dial()
}

// The same after the upload of the file: the WRITE goes to the volume,
// and the row changes between its open and its turn to write.
func TestWriteToTheVolumeOutlivesAChangedRow(t *testing.T) {
	a, c, _ := startEchoApp(t, "1")
	if !c.save("/x", []byte("123456")) || a.uploaded(10*time.Second) != 0 {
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
	// The row changes after the check of the row and before the first byte. The
	// server looks at the handle again by itself, and then writes, or says "try
	// later" (SettleHandle).
	if st := a.refuseAt("x", func() uint32 { return c.writeOnce(fh, []byte("body")) }, func() { a.rowAnew("x") }); st != stJukebox && st != stOK {
		t.Errorf("WRITE whose row changed just before its first byte: %d", st)
	}
	if _, fh := c.lookup("/x"); c.write(fh, []byte("body")) != stOK {
		t.Error(c.log)
	}
	if got, _ := os.ReadFile(filepath.Join(a.dir, "nas/x")); string(got) != "body56" {
		t.Errorf("the volume holds %q", got)
	}
}

// Once a truncate has cut the file, a changed row is no reason to send it again.
func TestChangedFileIsNotSentAgain(t *testing.T) {
	for name, truncate := range map[string]func(fs *juiceFS) error{
		"open and cut": func(fs *juiceFS) error { _, err := fs.OpenFile("x", os.O_RDWR|os.O_TRUNC, 0); return err },
		"cut an open file": func(fs *juiceFS) error {
			f, err := fs.OpenFile("x", os.O_RDWR, 0)
			if err != nil {
				return err
			}
			defer f.Close()
			return f.Truncate(1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			a, c := startQuietApp(t)
			fh := a.onVolume(c, "/x", []byte("body"))
			h := a.srv.Handler()
			h.testAfterInPlaceMutation = func(string, string) { a.rowAnew("x") }
			if err := truncate(a.request(fh)); !errors.Is(err, metadata.ErrMirrorConflict) || errors.Is(err, errFUSETimeout) {
				t.Errorf("a truncate that cut the file: %v, want the error", err)
			}
			h.namespace.mu.Lock()
			clear(h.namespace.active) // the name stays blocked, as before; let the app stop
			h.namespace.mu.Unlock()
		})
	}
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
	turns := func(n int) (all []tries) {
		for range n {
			all = append(all, tries{30 * sec, "refused"}, tries{30 * sec, "waited"})
		}
		return append(all, tries{0, "refused"})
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
		{"an hour after a long run", join(run("refused", 30*sec, 5), run("refused", time.Hour, 1), run("refused", 30*sec, 2)), false},
		{"the upload of the file had its name in between", join(run("refused", 0, 1), run("waited", 30*sec, 18), run("refused", 30*sec, 1)), false},
		{"the upload had it until more than 10 minutes after the first refusal", join(run("refused", 0, 1), run("waited", 30*sec, 20), run("refused", 30*sec, 1)), true},
		{"refused, waited, and so on", join(run("refused", 30*sec, 3), run("waited", 30*sec, 1), run("refused", 30*sec, 3)), false},
		{"refused, waited, and so on for 10 minutes", turns(10), false},
		{"refused, waited, and so on for longer", turns(11), true},
		{"a first refusal an hour after a wait", join(run("refused", 0, 1), run("waited", 30*sec, 1), run("refused", time.Hour, 1)), false},
		{"a wait an hour after a refusal", join(run("refused", 0, 1), run("waited", time.Hour, 1), run("refused", 30*sec, 1)), false},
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
				if !c.save("/x", []byte("123456")) { // longer than "body" so WRITE stays in place on the volume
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
					return a.refuseAt("x", func() uint32 { return c.writeOnce(fh, []byte("body")) }, func() { a.rowAnew("x") })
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
			op := a.own("x") // an upload has the name
			patience := writeTurnPatience
			writeTurnPatience = 50 * time.Millisecond
			bound := os.Getenv("JM_MUTATION_OP_TIMEOUT_MS")
			t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "100") // each open waits half of it for the name
			for range 10 {
				if st := c.writeOnce(fh, []byte("body")); st != stJukebox {
					t.Fatalf("a WRITE while the upload has the name: %d", st)
				}
				passed.Add(30)
			}
			op.finish(nil)
			writeTurnPatience = patience
			t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", bound)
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
// not finished then, and must not be uploaded. A WRITE that never comes must not
// keep the file here.
func TestFileIsNotUploadedWhileItsWriteIsAwaited(t *testing.T) {
	a, c := startQuietApp(t)
	if !c.save("/x", nil) {
		t.Fatal(c.log)
	}
	_, fh := c.lookup("/x")
	if st := a.refuseOnce(c, fh, []byte("body"), true); st != stJukebox {
		t.Fatal(st)
	}
	save := a.idleSave("x")
	if save.finalizeIfIdle(30 * time.Second) {
		t.Error("the file was finished while its WRITE was awaited")
	}
	if len(save.awaited.list) != 1 {
		t.Fatalf("%d WRITEs are awaited, want 1", len(save.awaited.list))
	}
	if held := time.Until(save.awaited.list[0].until); held < 35*time.Second || held > 45*time.Second {
		t.Errorf("the file is held for %v, want more than the 30 s of macOS and at most 45 s", held)
	}
	save.awaited.list[0].until = time.Now()
	if !save.finalizeIfIdle(30 * time.Second) {
		t.Error("the file is never finished")
	}
}

// The same when the WRITE did not get its turn in time: another operation had the
// name, or the WRITEs before it took too long (a busy machine: the first part of
// a file was uploaded with a hole at its end, and the program got an I/O error).
func TestFileIsNotUploadedWhileALateWriteIsAwaited(t *testing.T) {
	t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "200")
	for _, what := range []string{"the name is busy", "a WRITE before it takes long"} {
		a, c := startQuietApp(t)
		body := patternedPayload(20<<10, 5)
		if !c.save("/x", body[:10<<10]) {
			t.Fatal(c.log)
		}
		_, fh := c.lookup("/x")
		h := a.srv.Handler()
		var free func()
		if what == "the name is busy" {
			op := h.namespace.begin([]string{"x"})
			if op == nil {
				t.Fatal("busy already")
			}
			free = func() { op.finish(nil) }
		} else {
			var err error
			if free, err = h.continuations.acquire("x", time.Now().Add(5*time.Second), nil); err != nil {
				t.Fatal(err)
			}
		}
		st := c.writeOnceAt(fh, 10<<10, body[10<<10:])
		free()
		if st != stJukebox {
			t.Fatalf("%s: status %d, want try later", what, st)
		}
		if a.idleSave("x").finalizeIfIdle(30 * time.Second) {
			t.Errorf("%s: the file was finished while its WRITE was awaited", what)
		}
		if st := c.writeOnceAt(fh, 10<<10, body[10<<10:]); st != stOK {
			t.Fatalf("%s: the WRITE again: %d", what, st)
		}
		if !a.idleSave("x").finalizeIfIdle(30 * time.Second) {
			t.Errorf("%s: the file is not finished after its WRITE came", what)
		}
		if n := a.uploaded(40 * time.Second); n != 0 || !bytes.Equal(a.volume("x"), body) {
			t.Errorf("%s: %d wait, the volume has %d bytes", what, n, len(a.volume("x")))
		}
	}
}

// A CREATE that was told to come later has made an empty save. It is not uploaded
// before the client has sent the CREATE again and had its answer.
func TestEmptyFileIsNotUploadedBeforeItsCreateIsAnswered(t *testing.T) {
	t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "300")
	a := startLateApp(t, t.TempDir())
	defer a.stop(t)
	release := make(chan struct{})
	a.srv.Handler().namespace.phase = func(stage, name string) {
		if stage == "publish" && name == "new.mov" {
			<-release
		}
	}
	v := a.dial(t)
	if st, _ := wireCreate(t, v, "new.mov", 0); st != wireLater {
		t.Fatalf("a CREATE that takes long: status %d", st)
	}
	close(release)
	var save *SpoolEntry
	for end := time.Now().Add(10 * time.Second); save == nil || save.Inode() == 0 || !save.awaitsWrite(); time.Sleep(10 * time.Millisecond) {
		if save, _ = a.spool.LookupActive("new.mov"); time.Now().After(end) {
			t.Fatal("the CREATE did not end, or its save is not held")
		}
	}
	idle := func() bool {
		save.lastWrite.Store(time.Now().Add(-40 * time.Second))
		return save.finalizeIfIdle(30 * time.Second)
	}
	if idle() {
		t.Fatal("the empty file was finished")
	}
	st := uint32(wireLater)
	for end := time.Now().Add(10 * time.Second); st == wireLater && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		st, _ = wireCreate(t, v, "new.mov", 0)
	}
	if st != wireDone {
		t.Fatalf("the CREATE again: status %d", st)
	}
	for end := time.Now().Add(10 * time.Second); !idle(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the file is never finished")
		}
	}
}

// idleSave returns the save at name, as if its last WRITE was 40 s ago.
func (a *timeoutApp) idleSave(name string) *SpoolEntry {
	a.t.Helper()
	save, ok := a.spool.LookupActive(name)
	if !ok {
		a.t.Fatal("the save is gone")
	}
	save.lastWrite.Store(time.Now().Add(-40 * time.Second))
	return save
}

// When each refused WRITE has arrived, the save has no reason to wait any more.
// A COMMIT says nothing: the Mac can send it while another WRITE still waits.
func TestFileIsUploadedWhenItsRefusedWritesArrived(t *testing.T) {
	a, c := startQuietApp(t)
	if !c.save("/x", nil) {
		t.Fatal(c.log)
	}
	body := patternedPayload(30<<10, 4)
	_, fh := c.lookup("/x")
	own := a.request(fh).file
	const part = 10 << 10
	for n := range uint64(3) {
		at := body[n*part : (n+1)*part]
		if st := a.heldWrite("x", func() uint32 { return c.writeOnceAt(fh, n*part, at) }, func() { a.feedRow("x", 4711) }); st != stJukebox {
			t.Fatalf("WRITE %d: %d, want try later", n, st)
		}
		a.feedRow("x", own) // the handle leads to its save again
	}
	arrives := func(what string, from, to int, done bool) {
		t.Helper()
		if st := c.writeOnceAt(fh, uint64(from), body[from:to]); st != stOK {
			t.Fatalf("%s: %d", what, st)
		}
		if st, _ := c.call("COMMIT", &struct {
			rpc.Header
			FH     []byte
			Offset uint64
			Count  uint32
		}{hdr(nfsc.NFSProc3Commit), fh, 0, 0}); st != stOK {
			t.Fatalf("COMMIT after %s: %d", what, st)
		}
		if got := a.idleSave("x").finalizeIfIdle(30 * time.Second); got != done {
			t.Errorf("after %s the file is finished: %v, want %v", what, got, done)
		}
	}
	arrives("the third WRITE", 2*part, 3*part, false)
	arrives("half of the first WRITE", 0, part/2, false)
	arrives("the rest of the first and half of the second", part/2, part+part/2, false)
	arrives("the rest", part+part/2, 2*part, true)
	if n := a.uploaded(40 * time.Second); n != 0 || !bytes.Equal(a.volume("x"), body) {
		t.Errorf("%d uploads are stuck, or the volume does not hold the save", n)
	}
}

func TestAwaitedWritesOfASave(t *testing.T) {
	const ours, other = 7, 8
	soon := time.Now().Add(time.Hour)
	at := func(off, end int64) *byteRange { return &byteRange{off, end} }
	for _, tc := range []struct {
		name  string
		do    func(e *SpoolEntry)
		holds bool
	}{
		{"nothing was refused", func(e *SpoolEntry) { e.writeArrived(ours, at(0, 9)) }, false},
		{"refused twice, arrived once", func(e *SpoolEntry) {
			e.awaitWrite(ours, at(0, 9), soon)
			if n := len(e.awaited.list); n != 1 {
				t.Errorf("one WRITE is listed %d times", n)
			}
			e.writeArrived(ours, at(0, 9))
		}, false},
		{"a larger WRITE has all of it", func(e *SpoolEntry) { e.writeArrived(ours, at(0, 20)) }, false},
		{"the middle arrived", func(e *SpoolEntry) { e.writeArrived(ours, at(3, 6)) }, true},
		{"the middle and the end", func(e *SpoolEntry) { e.writeArrived(ours, at(3, 6)); e.writeArrived(ours, at(6, 9)) }, true},
		{"the start and the middle", func(e *SpoolEntry) { e.writeArrived(ours, at(0, 3)); e.writeArrived(ours, at(3, 6)) }, true},
		{"the middle and both ends", func(e *SpoolEntry) {
			e.writeArrived(ours, at(3, 6))
			e.writeArrived(ours, at(6, 9))
			e.writeArrived(ours, at(0, 3))
		}, false},
		{"other bytes", func(e *SpoolEntry) { e.writeArrived(ours, at(9, 20)) }, true},
		{"the same bytes through another handle", func(e *SpoolEntry) { e.writeArrived(other, at(0, 9)) }, true},
		{"a truncate", func(e *SpoolEntry) { e.writeArrived(ours, nil) }, true},
		{"a refused truncate", func(e *SpoolEntry) { e.awaitWrite(ours, nil, soon); e.writeArrived(ours, at(0, 9)) }, true},
		{"a refused truncate that arrived", func(e *SpoolEntry) {
			e.awaitWrite(ours, nil, soon)
			e.writeArrived(ours, at(0, 9))
			e.writeArrived(ours, nil)
		}, false},
		{"one that never came, long ago", func(e *SpoolEntry) {
			e.awaited.list[0].until = time.Now().Add(-time.Second)
			e.awaitWrite(ours, at(20, 30), soon)
			e.writeArrived(ours, at(20, 30))
		}, false},
		{"more than the list holds", func(e *SpoolEntry) {
			for n := range int64(2 * maxAwaitedWrites) {
				e.awaitWrite(ours, at(10*n, 10*n+9), soon)
			}
			if len(e.awaited.list) > maxAwaitedWrites {
				t.Errorf("%d WRITEs are listed, want %d", len(e.awaited.list), maxAwaitedWrites)
			}
			e.writeArrived(ours, at(0, 20*maxAwaitedWrites))
		}, true},
		{"a full list, and a WRITE that would split one", func(e *SpoolEntry) {
			for n := range int64(maxAwaitedWrites) {
				e.awaitWrite(ours, at(10*n, 10*n+9), soon)
			}
			e.awaited.more = time.Time{}
			e.writeArrived(ours, at(3, 6))
			if len(e.awaited.list) > maxAwaitedWrites {
				t.Errorf("%d WRITEs are listed, want %d", len(e.awaited.list), maxAwaitedWrites)
			}
			e.writeArrived(ours, at(0, 20*maxAwaitedWrites))
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &SpoolEntry{}
			e.awaitWrite(ours, at(0, 9), soon)
			if !e.awaitsWrite() {
				t.Fatal("a refused WRITE does not hold the save")
			}
			tc.do(e)
			if tc.name == "nothing was refused" {
				e = &SpoolEntry{}
				tc.do(e)
			}
			if got := e.awaitsWrite(); got != tc.holds {
				t.Errorf("the save is held: %v, want %v", got, tc.holds)
			}
		})
	}
}

// A WRITE that was opened on the volume can meet a new save of its file at the
// name. That save waits for these bytes, not for a truncate.
func TestWriteOpenedOnTheVolumeHoldsTheNewSave(t *testing.T) {
	a, c := startQuietApp(t)
	jfs := a.request(a.onVolume(c, "/x", []byte("body")))
	f, err := jfs.OpenFile("x", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	save, err := a.spool.OpenWrite("x")
	if err != nil {
		t.Fatal(err)
	}
	save.SetInode(jfs.file)
	a.rowAnew("x")
	if _, err := f.(*writeFile).WriteAt([]byte("late"), 2); !errors.Is(err, errFUSETimeout) {
		t.Errorf("WRITE after the row changed: %v, want try later", err)
	}
	_ = f.Close()
	if len(save.awaited.list) != 1 || save.awaited.list[0].bytes == nil || *save.awaited.list[0].bytes != (byteRange{2, 6}) {
		t.Errorf("the save waits for %+v, want the bytes 2 to 6", save.awaited.list)
	}
	a.spool.CancelForDelete("x")
}

// SETATTR with a size goes through the same record.
func TestTruncateThatArrivedReleasesTheSave(t *testing.T) {
	a, c := startQuietApp(t)
	if !c.save("/x", []byte("body")) {
		t.Fatal(c.log)
	}
	_, fh := c.lookup("/x")
	jfs := a.request(fh)
	save := a.idleSave("x")
	save.awaitWrite(jfs.file, jfs.write, time.Now().Add(time.Hour))
	f, err := jfs.OpenFile("x", os.O_WRONLY|os.O_EXCL, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !save.awaitsWrite() {
		t.Error("the open alone released the save")
	}
	if err := errors.Join(f.Truncate(2), f.Close()); err != nil {
		t.Fatal(err)
	}
	if save.awaitsWrite() {
		t.Error("the truncate worked, and the save is still held")
	}
}

// A request by name comes through the handle of the folder, and that is not the
// file. In the record of refused WRITEs, the folder's number made each later
// request by name in the folder an error.
func TestFolderIsNotTheFileOfARequest(t *testing.T) {
	a, c := startQuietApp(t)
	h := a.srv.Handler()
	if _, err := c.v.Mkdir("/d", 0o755); err != nil {
		t.Fatal(err)
	}
	if st, _ := c.lookup("/d"); st != stOK {
		t.Fatal(st)
	}
	a.onVolume(c, "/d/x", []byte("ours"))
	folder := a.request(c.dir("/d/x"))
	// The number that a new folder had before the volume gave it one: only the
	// name is known for it.
	const local = 1<<63 | 99
	h.store.RecordSyntheticHandle(local, "d")
	if by := a.request(h.export.handle(local)); by.file != 0 {
		t.Errorf("the folder's first handle carries %x as the file", by.file)
	}
	for range cap(nfsLstatGate) { // the volume does not answer
		nfsLstatGate <- struct{}{}
	}
	err := folder.sendAgain("d/x", metadata.ErrMirrorConflict)
	for range cap(nfsLstatGate) {
		<-nfsLstatGate
	}
	if folder.file != 0 || errors.Is(err, errFUSETimeout) || !errors.Is(err, metadata.ErrMirrorConflict) {
		t.Errorf("a refused open by name in a folder (its number: %x): %v, want the error as before", folder.file, err)
	}
	if n := len(h.refusedWrites.files); n != 0 {
		t.Errorf("%d handles are in the record, want none", n)
	}
	f, err := a.request(c.dir("/d/x")).OpenFile("d/x", os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatalf("the next open by name: %v", err)
	}
	_ = f.Close()
}

// "Try later" is for a changed row only, and only while the name holds the file.
func TestOnlyAChangedRowIsSentAgain(t *testing.T) {
	a, c := startQuietApp(t)
	h := a.srv.Handler()
	fh := a.onVolume(c, "/x", []byte("ours"))
	jfs := a.request(fh)
	for _, other := range []error{os.ErrPermission, syscall.EIO, ErrSpoolFull} {
		if err := jfs.sendAgain("x", other); err != other {
			t.Errorf("%v became %v", other, err)
		}
	}
	if h.refusedWrites.known(jfs.file) {
		t.Error("another error is in the record of refused WRITEs")
	}
	if err := jfs.sendAgain("x", metadata.ErrMirrorConflict); !errors.Is(err, errFUSETimeout) {
		t.Errorf("a changed row: %v, want try later", err)
	}
	if err := os.Remove(filepath.Join(a.dir, "nas/x")); err != nil { // another client deletes it
		t.Fatal(err)
	}
	if same, known := jfs.holdsFile("x", 0); same || !known {
		t.Errorf("the volume has no such file: same %v, known %v", same, known)
	}
	var status *nfslib.NFSStatusError
	if err := jfs.sendAgain("x", metadata.ErrMirrorConflict); !errors.As(err, &status) || status.NFSStatus != nfslib.NFSStatusStale {
		t.Errorf("a changed row of a deleted file: %v, want \"stale\"", err)
	}
}

// The upload of an older save must not give its file to the save that took its
// place at the name.
func TestUploadIsNotedForItsOwnSaveOnly(t *testing.T) {
	const older, newer = 1<<63 | 1, 1<<63 | 2
	for _, replaced := range []bool{false, true} {
		f := newCompletionCustodyFixture(t)
		save := &SpoolEntry{id: f.row.ID, nfsPath: f.row.NFSPath}
		save.SetInode(older)
		if replaced {
			save = &SpoolEntry{id: f.row.ID + 1, nfsPath: f.row.NFSPath}
			save.SetInode(newer)
		}
		f.spool.index.Insert(f.row.NFSPath, save)
		p := f.pending()
		p.backingIdentity = "51:100"
		if result, err := f.store.DrainComplete(f.drainer.commitItem(p)); err != nil || !result.Done {
			t.Fatalf("result=%+v err=%v", result, err)
		}
		if got := f.store.SameFile(save.Inode(), 100); got == replaced {
			t.Errorf("replaced %v: the save at the name is known as the uploaded file: %v", replaced, got)
		}
	}
}

func TestUploadedInodesFollowTheFile(t *testing.T) {
	const local, other, third = 1<<63 | 1, 1<<63 | 2, 1<<63 | 3
	store, err := metadata.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.NoteFileInode("x", local, 100)
	store.NoteFileInode("x", 100, 200)    // the next save through the same handle
	store.AdoptFileInode("x", local, 300) // known already
	store.AdoptFileInode("y", other, 300)
	store.NoteFileInode("z", third, 400)
	store.NoteFileInode("z", third, 500) // through the first handle; a LOOKUP in between gave 400
	for _, tc := range []struct {
		inode, node uint64
		want        bool
	}{{local, 200, true}, {local, 300, false}, {other, 300, true}, {other, 200, false}, {200, 200, true}, {third, 500, true}, {400, 500, true}} {
		if got := store.SameFile(tc.inode, tc.node); got != tc.want {
			t.Errorf("%x is %d: %v, want %v", tc.inode, tc.node, got, tc.want)
		}
	}
}

// onVolume makes a file, waits for its upload and returns its handle.
func (a *timeoutApp) onVolume(c *macClient, name string, body []byte) []byte {
	a.t.Helper()
	if !c.save(name, body) || a.finish() != 0 {
		a.t.Fatal(c.log)
	}
	st, fh := c.lookup(name)
	if st != stOK {
		a.t.Fatal(st)
	}
	return fh
}

// own takes name for an operation. A finished upload can have it for a moment
// after its save is booked out.
func (a *timeoutApp) own(name string) *namespaceOperation {
	a.t.Helper()
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if op := a.srv.Handler().namespace.begin([]string{name}); op != nil {
			return op
		}
		if time.Now().After(end) {
			a.t.Fatalf("%s is in use", name)
		}
	}
}

func (a *timeoutApp) request(fh []byte) *juiceFS {
	a.t.Helper()
	fs, _, err := a.srv.Handler().FromHandle(fh)
	if err != nil {
		a.t.Fatal(err)
	}
	if jfs, ok := fs.(*juiceFS); ok {
		return jfs
	}
	return fs.(*continuationFS).juiceFS
}

// replaceThere puts another client's file at name.
func (a *timeoutApp) replaceThere(name string, body []byte) {
	a.t.Helper()
	at := filepath.Join(a.dir, "nas", name)
	if err := os.WriteFile(at+".theirs", body, 0o644); err != nil {
		a.t.Fatal(err)
	}
	if err := os.Rename(at+".theirs", at); err != nil {
		a.t.Fatal(err)
	}
}

// Every other reason for "try later" stops the clock of the limit, and every
// WRITE or truncate that worked sets it back.
func TestOnlyRefusalsRunTheClock(t *testing.T) {
	t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "2000")
	a, c := startQuietApp(t)
	h := a.srv.Handler()
	var passed atomic.Int64
	h.refusedWrites.now = func() time.Time { return time.Unix(1000+passed.Load(), 0) }
	clock := func(fh []byte, what string, do func(jfs *juiceFS) error, wantErr error, wantSpent time.Duration) {
		t.Helper()
		jfs := a.request(fh)
		h.refusedWrites.worked(jfs.file)
		h.refusedWrites.again(jfs.file)
		passed.Add(30)
		h.refusedWrites.again(jfs.file)
		if err := do(jfs); !errors.Is(err, wantErr) {
			t.Errorf("%s: %v, want %v", what, err, wantErr)
		}
		h.refusedWrites.mu.Lock()
		defer h.refusedWrites.mu.Unlock()
		if f := h.refusedWrites.files[jfs.file]; !f.first.IsZero() && !f.wait || f.spent != wantSpent {
			t.Errorf("%s: the clock runs since %v and shows %v, want it stopped at %v", what, f.seen, f.spent, wantSpent)
		}
	}
	busy := func(do func() error) error { // another operation has the name
		op := a.own("x")
		defer op.finish(nil)
		return do()
	}
	var open *writeFile
	opened := func(jfs *juiceFS) *writeFile {
		f, err := jfs.OpenFile("x", os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		open = f.(*writeFile)
		return open
	}

	fh := a.onVolume(c, "/x", []byte("body"))
	clock(fh, "open", func(jfs *juiceFS) error {
		return busy(func() error { _, err := jfs.OpenFile("x", os.O_RDWR, 0); return err })
	}, errFUSETimeout, 30*time.Second)
	clock(fh, "write", func(jfs *juiceFS) error {
		f := opened(jfs)
		return busy(func() error { _, err := f.WriteAt([]byte("a"), 0); return err })
	}, errFUSETimeout, 30*time.Second)
	_ = open.Close()
	clock(fh, "truncate", func(jfs *juiceFS) error {
		f := opened(jfs)
		return busy(func() error { return f.Truncate(1) })
	}, errFUSETimeout, 30*time.Second)
	_ = open.Close()
	clock(fh, "a write that works", func(jfs *juiceFS) error {
		_, err := opened(jfs).WriteAt([]byte("a"), 0)
		return err
	}, nil, 0)
	_ = open.Close()
	clock(fh, "a truncate that works", func(jfs *juiceFS) error { return opened(jfs).Truncate(1) }, nil, 0)
	_ = open.Close()

	if !c.save("/y", nil) {
		t.Fatal(c.log)
	}
	_, fh = c.lookup("/y")
	throughGate := func(*juiceFS) error {
		fs, _, err := h.FromHandle(fh)
		if err != nil {
			t.Fatal(err)
		}
		f, err := fs.OpenFile("y", os.O_RDWR, 0)
		if err == nil {
			_ = f.Close()
		}
		return err
	}
	free, err := h.continuations.acquire("y", time.Now().Add(5*time.Second), nil)
	if err != nil {
		t.Fatal(err)
	}
	clock(fh, "a turn that does not come", throughGate, errFUSETimeout, 30*time.Second)
	free()
	clock(fh, "a write to a save that waits", throughGate, nil, 0)

	a.drainer.Stop(10 * time.Second) // the upload of y takes long
	clock(fh, "a save that was finished meanwhile", func(*juiceFS) error {
		fs, _, err := h.FromHandle(fh)
		if err != nil {
			t.Fatal(err)
		}
		if !a.idleSave("y").finalizeIfIdle(0) {
			t.Fatal("y was not finished")
		}
		_, err = fs.OpenFile("y", os.O_RDWR, 0)
		return err
	}, ErrSpoolBusy, 30*time.Second)
}

// A sidecar's WRITE can start a new save from the cached body, without a look at
// the file on the volume.
func TestRepeatedSidecarWriteReachesOnlyItsOwnFile(t *testing.T) {
	a, c := startQuietApp(t)
	h := a.srv.Handler()
	fh := a.onVolume(c, "/._x", []byte("ours"))
	h.refusedWrites.again(a.request(fh).file) // a WRITE got "try later"
	a.replaceThere("._x", []byte("theirs"))
	a.rowAnew("._x")
	row := a.store.LookupByPath("._x")
	h.sidecar.put("._x", []byte("theirs"), row.Mtime.UnixNano(), row.Size)
	if _, ok := h.offlineMetadataSeed("._x"); !ok {
		t.Fatal("the body is not cached")
	}
	for range cap(nfsLstatGate) { // the volume does not answer
		nfsLstatGate <- struct{}{}
	}
	st := c.writeOnce(fh, []byte("late"))
	for range cap(nfsLstatGate) {
		<-nfsLstatGate
	}
	if st != stJukebox {
		t.Errorf("WRITE while the volume does not answer: %d, want try later", st)
	}
	if st := c.write(fh, []byte("late")); st != stStale {
		t.Errorf("WRITE: %d, want %d", st, stStale)
	}
	if n := a.finish(); n != 0 || string(a.volume("._x")) != "theirs" {
		t.Errorf("%d uploads are stuck, the volume holds %q", n, a.volume("._x"))
	}
}

// Offline, SETATTR size 0 starts a new save at the name.
func TestRepeatedTruncateOfflineReachesOnlyItsOwnFile(t *testing.T) {
	a, c := startQuietApp(t)
	h := a.srv.Handler()
	fh := a.onVolume(c, "/x", []byte("ours-file"))
	if st := a.refuseAt("x", func() uint32 { return c.writeOnce(fh, []byte("late")) }, func() { a.rowAnew("x") }); st != stJukebox {
		t.Fatal(st)
	}
	jfs := a.request(fh)
	wasOffline := pin.IsOffline()
	t.Cleanup(func() { pin.SetOffline(wasOffline) })
	pin.SetOffline(true)
	for range cap(nfsLstatGate) { // the volume does not answer
		nfsLstatGate <- struct{}{}
	}
	if same, known := jfs.holdsFile("x", 0); !same || !known {
		t.Errorf("offline, before the replace: same %v, known %v", same, known)
	}
	row := *a.store.LookupByPath("x")
	if err := a.store.Delete("x"); err != nil {
		t.Error(err)
	}
	if same, known := jfs.holdsFile("x", 0); same || !known {
		t.Errorf("offline, and nothing is known at the name: same %v, known %v", same, known)
	}
	row.Version = metadata.MirrorToken{}
	if err := a.store.Insert(&row); err != nil {
		t.Error(err)
	}
	for range cap(nfsLstatGate) {
		<-nfsLstatGate
	}
	pin.SetOffline(false)
	a.replaceThere("x", []byte("theirs"))
	a.rowAnew("x")
	pin.SetOffline(true)
	var status *nfslib.NFSStatusError
	if _, err := jfs.TruncateFile("x", 0); !errors.As(err, &status) || status.NFSStatus != nfslib.NFSStatusStale {
		t.Errorf("truncate of another client's file: %v, want %v", err, nfslib.NFSStatusStale)
	}
	if _, saved := h.spool.Load().LookupActive("x"); saved {
		t.Error("an empty save waits for the name")
	}
}

// A volume that does not answer does not say that the file is another one.
func TestRefusedWriteWhileTheVolumeDoesNotAnswer(t *testing.T) {
	a, c := startQuietApp(t)
	fh := a.onVolume(c, "/x", []byte("ours-file"))
	for range cap(nfsLstatGate) {
		nfsLstatGate <- struct{}{}
	}
	st := a.refuseAt("x", func() uint32 { return c.writeOnce(fh, []byte("late")) }, func() { a.rowAnew("x") })
	for range cap(nfsLstatGate) {
		<-nfsLstatGate
	}
	if st != stJukebox {
		t.Errorf("WRITE: %d, want try later", st)
	}
	if st := c.write(fh, []byte("late")); st != stOK || string(a.volume("x")) != "late-file" {
		t.Errorf("the WRITE that is sent again: %d, the volume holds %q", st, a.volume("x"))
	}
}

// Two ways to a handle whose number is not the volume's: another client's event
// brought its own local number, and the upload of a save from before a restart.
func TestRefusedWriteKnowsTheFileOfALocalNumber(t *testing.T) {
	t.Run("another client's event", func(t *testing.T) {
		a, c := startQuietApp(t)
		a.onVolume(c, "/x", []byte("ours-file"))
		a.feedRow("x", 1<<63|77)
		_, fh := c.lookup("/x")
		if st := a.refuseAt("x", func() uint32 { return c.writeOnce(fh, []byte("late")) }, func() {
			a.feedRow("x", 4711)
			a.feedRow("x", 1<<63|77)
		}); st != stJukebox {
			t.Errorf("WRITE: %d, want try later", st)
		}
		if st := c.write(fh, []byte("late")); st != stOK {
			t.Errorf("the WRITE that is sent again: %d", st)
		}
	})
	t.Run("a save from before a restart", func(t *testing.T) {
		a := startTimeoutApp(t, t.TempDir())
		c := a.dial()
		if !c.save("/x", []byte("body")) {
			t.Fatal(c.log)
		}
		a.drainer.Stop(10 * time.Second) // nothing is uploaded in this run
		inode := a.store.LookupByPath("x").Inode
		for _, e := range a.spool.index.Snapshot() {
			e.finalizeIfIdle(0)
		}
		a.stop()
		a = startTimeoutApp(t, a.dir)
		defer a.stop()
		if n := a.uploaded(40 * time.Second); n != 0 {
			t.Fatalf("%d uploads are stuck", n)
		}
		info, err := os.Stat(filepath.Join(a.dir, "nas/x"))
		if err != nil {
			t.Fatal(err)
		}
		if !a.store.SameFile(inode, inodeOnVolume(info)) {
			t.Errorf("inode %x is not known as %d", inode, inodeOnVolume(info))
		}
	})
}

// The save that waits at the name has the number of the volume, and the handle
// the local one from before the upload. Both are of one file, so a WRITE that
// finds the row changed is sent again.
func TestRefusedWriteKnowsTheSaveByBothNumbers(t *testing.T) {
	a, c := startQuietApp(t)
	fh := a.onVolume(c, "/x", []byte("ours"))
	jfs := a.request(fh)
	info, err := os.Stat(filepath.Join(a.dir, "nas/x"))
	if err != nil {
		t.Fatal(err)
	}
	node := inodeOnVolume(info)
	if jfs.file == node || !a.store.SameFile(jfs.file, node) {
		t.Fatalf("precondition: the handle has %x for the file %d", jfs.file, node)
	}
	save, err := a.spool.OpenWrite("x")
	if err != nil {
		t.Fatal(err)
	}
	defer save.ReleaseHandle()
	save.SetInode(node)
	if err := jfs.sendAgain("x", metadata.ErrMirrorConflict); !errors.Is(err, errFUSETimeout) {
		t.Errorf("a changed row: %v, want try later", err)
	}
}

// A descriptor that is opened a second time, because the first one was of a file
// that a teammate replaced, still belongs to the handle of the request. Without
// its number no later WRITE through it would be checked.
func TestSecondOpenKeepsTheHandle(t *testing.T) {
	a, c := startQuietApp(t)
	fh := a.onVolume(c, "/x", patternedPayload(20<<10, 2))
	open := func(fh []byte) (*juiceFS, *writeFile) {
		t.Helper()
		jfs := a.request(fh)
		f, err := jfs.OpenFile("x", os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		wf, ok := f.(*writeFile)
		if !ok {
			t.Fatalf("precondition: a write to the volume, got %T", f)
		}
		return jfs, wf
	}
	_, first := open(fh)
	pooled := first.entry
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	a.replaceThere("x", patternedPayload(20<<10, 7))
	a.rowAnew("x")
	_, now := c.lookup("/x")
	jfs, wf := open(now)
	defer wf.Close()
	if wf.entry == pooled {
		t.Fatal("precondition: the pooled descriptor was not used again")
	}
	if jfs.file == 0 || wf.file != jfs.file {
		t.Errorf("the descriptor belongs to handle %x, want %x", wf.file, jfs.file)
	}
}

// Another program saves over the file while a WRITE opens it: the list changes under the
// open. The WRITE hears that its file is gone, as it would a moment later, and not
// "input/output error". A WRITE of the file that is there now is asked for again.
func TestAWriteWhoseFileWasReplacedAtThatMoment(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x", teamOld)
		a.known("x")
		before := a.store.LookupByPath("x").Inode
		a.uploads(false)
		a.saveByRename("x", teamMine)
		now := a.store.LookupByPath("x").Inode
		if now == before {
			t.Fatal("setup: the save has the number of the old file")
		}
		answer := func(file uint64) error {
			return (&juiceFS{handler: a.srv.Handler(), file: file}).sendAgain("x", metadata.ErrMirrorConflict)
		}
		var status *nfslib.NFSStatusError
		if err := answer(before); !errors.As(err, &status) || status.NFSStatus != nfslib.NFSStatusStale {
			t.Errorf("the old file: %v, want stale", err)
		}
		if err := answer(now); !errors.Is(err, errFUSETimeout) {
			t.Errorf("the file that is there: %v, want try later", err)
		}
		if err := answer(0); errors.As(err, &status) || errors.Is(err, errFUSETimeout) {
			t.Errorf("no file known: %v, want the error itself", err)
		}
	})
}
