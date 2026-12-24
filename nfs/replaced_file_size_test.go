package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/metadata"
)

// The client library sends a request again after 5 s; macOS does not on a live
// connection, and a second RENAME or REMOVE could undo a later save. Set here
// because the clients of all tests read it.
func init() { rpc.DefaultReadTimeout = 5 * time.Minute }

// saveApp is one run of the app over a plain folder that stands for the
// volume: the real store, spool, drainer and NFS server, and an NFS client.
type saveApp struct {
	t       *testing.T
	dir     string
	store   *metadata.Store
	srv     *Server
	spool   *SpoolStore
	drainer *Drainer
}

// saveClient is one connection of the machine that saves.
type saveClient struct {
	t *testing.T
	v *nfsc.Target
}

func startSaveApp(t *testing.T, dir string) *saveApp {
	t.Helper()
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "1")
	nas := filepath.Join(dir, "nas")
	if err := os.MkdirAll(nas, 0o755); err != nil {
		t.Fatal(err)
	}
	store, err := metadata.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	a := &saveApp{t: t, dir: dir, store: store}
	initServerTestSpoolSchema(t, store)
	eng, opts := folderEngine(t, nas), []HandlerOption(nil)
	if eng != nil {
		nas, opts = "", []HandlerOption{WithEngine(eng)}
	}
	a.srv = NewServerWithOptions(Config{ListenAddr: "127.0.0.1:0", FUSEPath: nas}, store, opts...)
	meta := metadata.NewSpoolStore(store.DB())
	store.SetSpoolStore(meta)
	if a.spool, err = NewSpoolStore(filepath.Join(dir, "spool"), 1<<30, meta); err != nil {
		t.Fatal(err)
	}
	a.drainer, err = NewDrainer(a.spool, DrainerConfig{FuseRoot: nas, Engine: eng, BackoffBase: 20 * time.Millisecond, PollFallback: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.spool.RecoverOnBoot(context.Background()); err != nil {
		t.Fatal(err)
	}
	a.srv.Handler().SetSpool(a.spool, a.drainer)
	a.drainer.Start()
	if err := a.srv.Start(); err != nil {
		t.Fatal(err)
	}
	return a
}

func (a *saveApp) dial() *saveClient {
	a.t.Helper()
	c, err := rpc.DialTCP("tcp", a.srv.Addr(), false)
	for n := 0; err != nil && n < 50; n++ { // it picks a random port, maybe one in use
		c, err = rpc.DialTCP("tcp", a.srv.Addr(), false)
	}
	if err != nil {
		a.t.Fatal(err)
	}
	a.t.Cleanup(c.Close)
	v, err := (&nfsc.Mount{Client: c}).Mount(a.srv.Handler().ExportPath(), rpc.NewAuthUnix("t", 0, 0).Auth())
	if err != nil {
		a.t.Fatal(err)
	}
	return &saveClient{t: a.t, v: v}
}

func (a *saveApp) stop() {
	a.t.Helper()
	if err := a.srv.Stop(); err != nil && !errors.Is(err, net.ErrClosed) {
		a.t.Error(err)
	}
	if !a.drainer.Stop(10 * time.Second) {
		a.t.Error("the drainer did not stop")
	}
	if !a.srv.Handler().StopHandler() {
		a.t.Error("the handler did not stop")
	}
	a.spool.Stop()
	if err := a.store.Close(); err != nil {
		a.t.Error(err)
	}
}

// again repeats call while the server answers "try later" (NFS3ERR_JUKEBOX,
// which this client reports as os.ErrInvalid).
func again(call func() error) error {
	for n := 0; ; n++ {
		if err := call(); !errors.Is(err, os.ErrInvalid) || n == 1200 {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *saveClient) save(name string, body []byte) error {
	var f *nfsc.File
	if err := again(func() (err error) { f, err = c.v.OpenFile(name, 0o644); return err }); err != nil {
		return fmt.Errorf("create %s: %w", name, err)
	}
	for off := 0; off < len(body); {
		n := min(256<<10, len(body)-off)
		if err := again(func() error {
			if _, err := f.Seek(int64(off), io.SeekStart); err != nil {
				return err
			}
			_, err := f.Write(body[off : off+n])
			return err
		}); err != nil {
			return fmt.Errorf("write %s: %w", name, err)
		}
		off += n
	}
	if err := again(f.Close); err != nil {
		return fmt.Errorf("commit %s: %w", name, err)
	}
	return nil
}

func (c *saveClient) rename(from, to string) error {
	tried := false
	return again(func() error {
		err := c.v.Rename(from, to)
		if tried && errors.Is(err, os.ErrNotExist) {
			return nil // the first try did it, its answer was "try later"
		}
		tried = true
		return err
	})
}

// readAt sends one READ, without a look at the file's size.
func (c *saveClient) readAt(fh []byte, off uint64, count uint32) (data []byte, err error) {
	type args struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}
	type reply struct {
		Attr   nfsc.PostOpAttr
		Count  uint32
		EOF    uint32
		Length uint32
	}
	err = again(func() error {
		r, err := c.v.Call(&args{Header: rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: nfsc.NFSProc3Read,
			Cred: rpc.NewAuthUnix("t", 0, 0).Auth(), Verf: rpc.AuthNull}, FH: fh, Offset: off, Count: count})
		if err != nil {
			return err
		}
		status, err := xdr.ReadUint32(r)
		if err != nil {
			return err
		}
		if status == 10008 { // NFS3ERR_JUKEBOX
			return os.ErrInvalid
		}
		if status != 0 {
			return fmt.Errorf("READ: NFS status %d", status)
		}
		var res reply
		if err := xdr.Read(r, &res); err != nil {
			return err
		}
		data = make([]byte, res.Length)
		_, err = io.ReadFull(r, data)
		return err
	})
	return data, err
}

// look compares what the server says about name with want: the size and the
// file number of LOOKUP, GETATTR and (listed) READDIRPLUS, the bytes, and
// nothing behind them.
func (c *saveClient) look(when, name string, want []byte, listed bool) {
	c.t.Helper()
	size := int64(len(want))
	var fi os.FileInfo
	var fh []byte
	if err := again(func() (err error) { fi, fh, err = c.v.Lookup(name); return err }); err != nil {
		c.t.Errorf("%s %s: LOOKUP: %v", name, when, err)
		return
	}
	if fi.Size() != size {
		c.t.Errorf("%s %s: LOOKUP says %d bytes, want %d", name, when, fi.Size(), size)
	}
	var attr *nfsc.Fattr
	if err := again(func() (err error) { attr, err = c.v.GetAttr(fh); return err }); err != nil {
		c.t.Errorf("%s %s: GETATTR: %v", name, when, err)
		return
	}
	if int64(attr.Filesize) != size {
		c.t.Errorf("%s %s: GETATTR says %d bytes, want %d", name, when, attr.Filesize, size)
	}
	got := make([]byte, 0, len(want))
	for off := uint64(0); off < uint64(size); {
		part, err := c.readAt(fh, off, 256<<10)
		if err != nil || len(part) == 0 {
			c.t.Errorf("%s %s: READ at %d: %d bytes, %v", name, when, off, len(part), err)
			return
		}
		got = append(got, part...)
		off += uint64(len(part))
	}
	if !bytes.Equal(got, want) {
		c.t.Errorf("%s %s: read %d other bytes than the %d saved ones", name, when, len(got), size)
	}
	if tail, err := c.readAt(fh, uint64(size), 256<<10); err != nil || len(tail) != 0 {
		c.t.Errorf("%s %s: READ behind the end: %d bytes, %v", name, when, len(tail), err)
	}
	if !listed {
		return
	}
	var entries []*nfsc.EntryPlus
	list := func() (err error) { entries, err = c.v.ReadDirPlus(path.Dir(name)); return err }
	err := again(list)
	// The other workers change the folder between two pages: start over, as an
	// NFS client does.
	for i := 0; i < 20 && err != nil && strings.Contains(err.Error(), "BAD_COOKIE"); i++ {
		err = again(list)
	}
	if err != nil {
		c.t.Errorf("%s %s: list: %v", name, when, err)
		return
	}
	for _, e := range entries {
		if e.FileName == path.Base(name) {
			if int64(e.Attr.Attr.Filesize) != size {
				c.t.Errorf("%s %s: the listing says %d bytes, want %d", name, when, e.Attr.Attr.Filesize, size)
			}
			return
		}
	}
	c.t.Errorf("%s %s: not listed", name, when)
}

// uploaded waits until every save of names has left the spool.
func (a *saveApp) uploaded(names ...string) {
	a.t.Helper()
	var open, last string
	for end := time.Now().Add(2 * time.Minute); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		open = ""
		for _, n := range names {
			var left int
			if err := a.store.DB().QueryRow(`SELECT (SELECT count(*) FROM spool_entries WHERE nfs_path=?1 AND drain_state<>'done')+
 (SELECT count(*) FROM spool_completion_holds WHERE nfs_path=?1)`, n[1:]).Scan(&left); err != nil {
				a.t.Error(err)
				return
			}
			if left > 0 {
				open = n
			}
		}
		if open == "" {
			return
		}
		last = open
	}
	rows, _ := a.spool.Meta().ListAll()
	for _, r := range rows {
		if r.NFSPath == last[1:] {
			a.t.Logf("row %d %s %s %q", r.ID, r.NFSPath, r.DrainState, r.LastError)
		}
	}
	a.t.Errorf("the upload of %s did not finish", last)
}

// replacement is one way to replace an uploaded file with a new save.
type replacement struct {
	size   int           // of the new file; the old one has 1,500,000 bytes
	wait   time.Duration // between the save of the temporary file and the rename
	landed bool          // the temporary file is uploaded before the rename
	old    string        // the old file is "unread", "read" or "open" (read on during the change)
	listed bool          // the folder is listed after each step
	twice  bool          // the new file is replaced again at once
}

func replacements() (all []replacement) {
	for _, size := range []int{20 << 10, 1500000, 2500000} {
		for _, wait := range []time.Duration{0, 1200 * time.Millisecond, -1} {
			for _, old := range []string{"unread", "read", "open"} {
				for _, listed := range []bool{false, true} {
					for _, twice := range []bool{false, true} {
						all = append(all, replacement{size, max(wait, 0), wait < 0, old, listed, twice})
					}
				}
			}
		}
	}
	return all
}

func (r replacement) run(a *saveApp, c *saveClient, name string, seed byte) (final []byte, err error) {
	old := patternedPayload(1500000, seed)
	if err := c.save(name, old); err != nil {
		return nil, err
	}
	a.uploaded(name)
	if r.old != "unread" {
		c.look("before the change", name, old, r.listed)
	}
	if r.old == "open" {
		_, fh, err := c.v.Lookup(name)
		if err != nil {
			return nil, err
		}
		stop, reader := make(chan struct{}), a.dial()
		done := make(chan struct{})
		go func() { // an app that still has the old file open
			defer close(done)
			for off := uint64(0); ; off = (off + 256<<10) % 1500000 {
				select {
				case <-stop:
					return
				case <-time.After(20 * time.Millisecond):
					_, _ = reader.readAt(fh, off, 256<<10)
				}
			}
		}()
		defer func() { close(stop); <-done }()
	}
	rounds := 1
	if r.twice {
		rounds = 2
	}
	saved := []string{name}
	for n := range rounds {
		tmp := fmt.Sprintf("%s.tmp%d", name, n)
		saved = append(saved, tmp)
		final = patternedPayload(r.size-n*4096, seed+byte(n)+1)
		if err := c.save(tmp, final); err != nil {
			return nil, err
		}
		if r.landed {
			a.uploaded(tmp)
		}
		time.Sleep(r.wait)
		if err := c.rename(tmp, name); err != nil {
			return nil, err
		}
	}
	c.look("at once", name, final, r.listed)
	a.uploaded(saved...)
	c.look("after the upload", name, final, r.listed)
	return final, nil
}

// An app replaces an uploaded file the usual way: a temporary file, then a
// rename over the old name. Every later look at the name must show the new
// file only: at once, after the upload and after a restart.
// JM_TEST_REPLACEMENTS sets how many replacements to make; 108 is each way once.
func TestReplacedFileShowsOnlyTheNewFile(t *testing.T) {
	ways := replacements()
	rand.New(rand.NewPCG(1, 1)).Shuffle(len(ways), func(i, j int) { ways[i], ways[j] = ways[j], ways[i] })
	total := 18
	if v, err := strconv.Atoi(os.Getenv("JM_TEST_REPLACEMENTS")); err == nil && v > 0 {
		total = v
	}
	dir := t.TempDir()
	a := startSaveApp(t, dir)
	first := a.dial()
	folder := func(i int) string { return fmt.Sprintf("/w%d", i/40) }
	for i := 0; i < total; i += 40 {
		if err := again(func() error { _, err := first.v.Mkdir(folder(i), 0o755); return err }); err != nil && !errors.Is(err, os.ErrExist) {
			t.Fatal(err)
		}
	}
	finals := make([][]byte, total)
	name := func(i int) string { return fmt.Sprintf("%s/f%04d.mov", folder(i), i) }
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range 6 {
		c := a.dial()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				way := ways[i%len(ways)]
				var err error
				if finals[i], err = way.run(a, c, name(i), byte(i)); err != nil {
					t.Errorf("%s %+v: %v", name(i), way, err)
				}
			}
		}()
	}
	for i := range total {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	a.stop()
	for i, want := range finals {
		if got, err := os.ReadFile(filepath.Join(dir, "nas", name(i))); want != nil && (err != nil || !bytes.Equal(got, want)) {
			t.Errorf("%s: the volume holds %d bytes, %v; want the %d saved ones", name(i), len(got), err, len(want))
		}
	}
	if copies, _ := filepath.Glob(filepath.Join(dir, "nas/*/*conflict*")); len(copies) != 0 {
		t.Errorf("conflict copies: %v", copies)
	}
	a = startSaveApp(t, dir)
	c := a.dial()
	for i, want := range finals {
		if want != nil {
			c.look("after a restart", name(i), want, ways[i%len(ways)].listed)
		}
	}
	a.stop()
}

// With the old size, an app that added a line to the new file wrote it at the
// old file's end: the volume then held the new file, zeros and the line. The
// size must also follow another client that makes a file of ours shorter.
func TestReplacedFileCanBeAppendedTo(t *testing.T) {
	dir := t.TempDir()
	a := startSaveApp(t, dir)
	defer a.stop()
	c := a.dial()
	const name, tmp = "/clip.mov", "/clip.tmp"
	size := func() uint64 {
		var attr *nfsc.Fattr
		if err := again(func() (err error) { attr, err = c.v.Getattr(name); return err }); err != nil {
			t.Fatal(err)
		}
		return attr.Filesize
	}
	if err := c.save(name, patternedPayload(1500000, 3)); err != nil {
		t.Fatal(err)
	}
	a.uploaded(name)
	want := patternedPayload(20<<10, 9)
	if err := c.save(tmp, want); err != nil {
		t.Fatal(err)
	}
	if err := c.rename(tmp, name); err != nil {
		t.Fatal(err)
	}
	a.uploaded(name, tmp)
	end, line := size(), []byte("one more line\n")
	f, err := c.v.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := again(func() error {
		if _, err := f.Seek(int64(end), io.SeekStart); err != nil {
			return err
		}
		_, err := f.Write(line)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := again(f.Close); err != nil {
		t.Fatal(err)
	}
	want = append(want, line...)
	c.look("after the append", name, want, true)
	if got, err := os.ReadFile(filepath.Join(dir, "nas", name)); err != nil || !bytes.Equal(got, want) {
		t.Errorf("the volume holds %d bytes, %v; want %d", len(got), err, len(want))
	}

	if err := c.save("/mine.mov", patternedPayload(1500000, 5)); err != nil {
		t.Fatal(err)
	}
	a.uploaded("/mine.mov")
	theirs := a.store.LookupByPath("mine.mov")
	theirs.Version, theirs.Size, theirs.Mtime = metadata.MirrorToken{}, 700, theirs.Mtime.Add(3*time.Second)
	if applied, err := a.store.InsertFromFeed(theirs); err != nil || !applied {
		t.Fatalf("the other client's save: %v, %v", applied, err)
	}
	if attr, err := c.v.Getattr("/mine.mov"); err != nil || attr.Filesize != 700 {
		t.Errorf("after another client's shorter save: %+v, %v; want 700 bytes", attr, err)
	}
}

// Our save became a conflict copy, so the name belongs to the other person's
// file. Once the failed row is cleared, the name must show that file's size,
// not the size of our save.
func TestConflictCopyLeavesNoSizeUnderTheName(t *testing.T) {
	jfs, spool, drainer, dest, _, saved := atomicSaveFixture(t, 2<<20)
	drainer.ns = jfs.handler // as SetSpool wires it
	spool.sweepOnce(0)
	row, err := spool.Meta().LookupByPath("edit.prproj")
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := spool.Meta().MarkDraining(row.ID); err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	drainer.failPermanent(row, "test: published as conflict copy edit (conflict).prproj")
	theirs := []byte("the other person's shorter file")
	if err := os.WriteFile(dest, theirs, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := jfs.handler.store.Insert(metadata.MakeEntry("edit.prproj", false, int64(len(theirs)), time.Now(), 987654)); err != nil {
		t.Fatal(err)
	}
	if _, cleared, _, err := spool.ClearFailed(true); err != nil || cleared != 1 {
		t.Fatalf("clear: %d %v", cleared, err)
	}
	info, err := jfs.Stat("edit.prproj")
	if err != nil || info.Size() != int64(len(theirs)) {
		t.Fatalf("got %+v (err %v), want %d bytes; our save had %d", info, err, len(theirs), len(saved))
	}
}
