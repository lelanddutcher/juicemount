package nfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/metadata"
)

// timeoutApp is one run of the app over a plain folder that stands for the
// volume: the real store, spool, drainer and NFS server.
type timeoutApp struct {
	// atAdmission, when set, decides whether an upload, or a new folder, gets a name. admit is the
	// app's own answer. It can change while the uploads run.
	atAdmission atomic.Pointer[func(admit func(string) *namespaceOperation, name string) *namespaceOperation]
	t           *testing.T
	dir         string
	store       *metadata.Store
	srv         *Server
	spool       *SpoolStore
	drainer     *Drainer
	atPhase     atomic.Value // func(phase, name string): where an operation is
}

func init() { rpc.DefaultReadTimeout = 5 * time.Minute } // the client must not send a call again by itself

func startTimeoutApp(t *testing.T, dir string) *timeoutApp {
	t.Helper()
	return startTimeoutAppOn(t, dir, folderEngine(t, filepath.Join(dir, "nas")))
}

// startTimeoutAppOn runs over eng, or over the plain folder (nil).
func startTimeoutAppOn(t *testing.T, dir string, eng Engine) *timeoutApp {
	return startTimeoutAppWith(t, dir, eng, Config{})
}

func startTimeoutAppWith(t *testing.T, dir string, eng Engine, cfg Config) *timeoutApp {
	t.Helper()
	nas := cfg.FUSEPath
	if nas == "" {
		nas = filepath.Join(dir, "nas")
	}
	if err := os.MkdirAll(nas, 0o755); err != nil {
		t.Fatal(err)
	}
	store, err := metadata.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	a := &timeoutApp{t: t, dir: dir, store: store}
	initServerTestSpoolSchema(t, store)
	var opts []HandlerOption
	if eng != nil {
		nas, opts = "", []HandlerOption{WithEngine(eng)}
	}
	cfg.ListenAddr, cfg.FUSEPath = "127.0.0.1:0", nas
	a.srv = NewServerWithOptions(cfg, store, opts...)
	a.atPhase.Store(func(string, string) {})
	a.srv.Handler().namespace.phase = func(phase, name string) { a.atPhase.Load().(func(string, string))(phase, name) }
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
	if err := a.srv.Start(); err != nil { // refuses while an upload runs, so before the drainer
		t.Fatal(err)
	}
	held := func(admit func(string) *namespaceOperation) func(string) *namespaceOperation {
		return func(name string) *namespaceOperation {
			if at := a.atAdmission.Load(); at != nil {
				return (*at)(admit, name)
			}
			return admit(name)
		}
	}
	a.drainer.SetOnDrainAdmission(held(a.drainer.onDrainAdmission))
	a.drainer.SetOnDirAdmission(held(a.drainer.onDirAdmission))
	a.drainer.Start()
	return a
}

func (a *timeoutApp) stop() {
	a.t.Helper()
	if err := a.srv.Stop(); err != nil && !errors.Is(err, net.ErrClosed) {
		a.t.Error(err)
	}
	if !a.drainer.Stop(10 * time.Second) {
		a.t.Error("the drainer did not stop")
	}
	if !a.srv.Handler().StopHandler() {
		a.t.Error("the handler kept a failed operation")
	}
	a.spool.Stop()
	if err := a.store.Close(); err != nil {
		a.t.Error(err)
	}
}

// NFS status codes the client below acts on.
const (
	stOK      = 0
	stNoEnt   = 2
	stExist   = 17
	stJukebox = 10008
)

// macClient sends single NFS calls and sees the exact status of each answer.
// Like macOS it sends a call again only after "try later" (NFS3ERR_JUKEBOX),
// and takes "not found" on a RENAME for the answer to a resend: success.
type macClient struct {
	t         *testing.T
	v         *nfsc.Target
	dirs      map[string][]byte
	log       []string  // every answer since the last reset
	end       time.Time // when set: stop to send calls again
	jukeboxes atomic.Int64
}

func (a *timeoutApp) dial() *macClient {
	a.t.Helper()
	c, err := rpc.DialTCP("tcp", a.srv.Addr(), false)
	for n := 0; err != nil && n < 50; n++ { // it picks a random port, maybe one in use
		c, err = rpc.DialTCP("tcp", a.srv.Addr(), false)
	}
	if err != nil {
		a.t.Fatal(err)
	}
	a.t.Cleanup(c.Close) // or its goroutines stay until the last test
	v, err := (&nfsc.Mount{Client: c}).Mount(a.srv.Handler().ExportPath(), rpc.NewAuthUnix("t", 0, 0).Auth())
	if err != nil {
		a.t.Fatal(err)
	}
	return &macClient{t: a.t, v: v, dirs: map[string][]byte{}}
}

// testCred is the credential of the calls of a macClient. A test of who_writes.go changes it.
var testCred = rpc.NewAuthUnix("t", 0, 0).Auth()

func hdr(proc uint32) rpc.Header {
	return rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: proc,
		Cred: testCred, Verf: rpc.AuthNull}
}

// call sends args until the answer is not "try later".
func (c *macClient) call(what string, args any) (uint32, io.ReadSeeker) {
	for n := 0; ; n++ {
		start := time.Now()
		r, err := c.v.Call(args)
		if err != nil {
			c.log = append(c.log, fmt.Sprintf("%s %s: %v", start.Format("05.000"), what, err))
			return 1 << 31, nil
		}
		st, err := xdr.ReadUint32(r)
		if err != nil {
			c.t.Fatal(err)
		}
		c.log = append(c.log, fmt.Sprintf("%s %s -> %d (%d ms)", start.Format("05.000"), what, st, time.Since(start).Milliseconds()))
		if st == stJukebox {
			c.jukeboxes.Add(1)
		}
		if st != stJukebox || n == 4800 || (!c.end.IsZero() && time.Now().After(c.end)) { // with a 10 ms limit a busy machine needs many turns
			return st, r
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *macClient) lookup(name string) (uint32, []byte) {
	dir := []byte(nil)
	if d := path.Dir(name); d == "/" {
		_, fh, err := c.v.Lookup("/")
		if err != nil {
			c.t.Fatal(err)
		}
		dir = fh
	} else if dir = c.dirs[d]; dir == nil {
		var st uint32
		if st, dir = c.lookup(d); st != stOK {
			return st, nil
		}
		c.dirs[d] = dir
	}
	st, r := c.call("LOOKUP "+name, &struct {
		rpc.Header
		Dir  []byte
		Name string
	}{hdr(nfsc.NFSProc3Lookup), dir, path.Base(name)})
	if st != stOK {
		return st, nil
	}
	fh, err := xdr.ReadOpaque(r)
	if err != nil {
		c.t.Fatal(err)
	}
	return st, fh
}

func (c *macClient) dir(name string) []byte {
	if d := path.Dir(name); d != "/" {
		if c.dirs[d] == nil {
			c.lookup(name)
		}
		return c.dirs[d]
	}
	_, fh, err := c.v.Lookup("/")
	if err != nil {
		c.t.Fatal(err)
	}
	return fh
}

// save creates name, writes body and commits it. It returns false when any
// answer is an error the app would see.
func (c *macClient) save(name string, body []byte) bool {
	st, r := c.call("CREATE "+name, &struct {
		rpc.Header
		Dir                                    []byte
		Name                                   string
		How, SetMode, Mode, UID, GID, Size, At uint32
		Mt                                     uint32
	}{hdr(nfsc.NFSProc3Create), c.dir(name), path.Base(name), 0, 1, 0o644, 0, 0, 0, 0, 0})
	var fh []byte
	var err error
	if st == stExist { // as macOS does: look the name up and cut the file
		if st, fh = c.lookup(name); st != stOK || !c.cut(fh) {
			return false
		}
	} else if st != stOK {
		return false
	} else if has, _ := xdr.ReadUint32(r); has != 1 {
		c.t.Fatal("CREATE without a handle")
	} else if fh, err = xdr.ReadOpaque(r); err != nil {
		c.t.Fatal(err)
	}
	for off := 0; off < len(body); off += 256 << 10 {
		part := body[off:min(off+256<<10, len(body))]
		if st, _ := c.call(fmt.Sprintf("WRITE %s %d+%d", name, off, len(part)), &struct {
			rpc.Header
			FH            []byte
			Offset        uint64
			Count, Stable uint32
			Data          []byte
		}{hdr(nfsc.NFSProc3Write), fh, uint64(off), uint32(len(part)), 0, part}); st != stOK {
			return false
		}
	}
	st, _ = c.call("COMMIT "+name, &struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{hdr(nfsc.NFSProc3Commit), fh, 0, 0})
	return st == stOK
}

// cut sets the size to 0. Like call, it comes again after "try later".
func (c *macClient) cut(fh []byte) bool {
	for n := 0; ; n++ {
		_, err := c.v.SetAttr(fh, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true}})
		c.log = append(c.log, fmt.Sprintf("%s cut -> %v", time.Now().Format("05.000"), err))
		// The library does not know the answer "try later", and says "invalid argument".
		if !errors.Is(err, os.ErrInvalid) || n == 100 {
			return err == nil
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// rename reports whether the app is told that the rename is done.
func (c *macClient) rename(from, to string) bool {
	st := c.renameStatus(from, to)
	return st == stOK || st == stNoEnt
}

func (c *macClient) renameStatus(from, to string) uint32 {
	st, _ := c.call("RENAME "+from+" "+path.Base(to), &struct {
		rpc.Header
		FromDir []byte
		From    string
		ToDir   []byte
		To      string
	}{hdr(nfsc.NFSProc3Rename), c.dir(from), path.Base(from), c.dir(to), path.Base(to)})
	return st
}

// read returns the size GETATTR reports and the bytes READ returns.
func (c *macClient) read(name string) (size int64, body []byte, err error) {
	st, fh := c.lookup(name)
	if st != stOK {
		return 0, nil, fmt.Errorf("LOOKUP %d", st)
	}
	st, r := c.call("GETATTR "+name, &struct {
		rpc.Header
		FH []byte
	}{hdr(nfsc.NFSProc3GetAttr), fh})
	if st != stOK {
		return 0, nil, fmt.Errorf("GETATTR %d", st)
	}
	var attr [28]byte
	if _, err := io.ReadFull(r, attr[:]); err != nil {
		return 0, nil, err
	}
	size = int64(binary.BigEndian.Uint64(attr[20:]))
	for {
		st, r := c.call("READ "+name, &struct {
			rpc.Header
			FH     []byte
			Offset uint64
			Count  uint32
		}{hdr(nfsc.NFSProc3Read), fh, uint64(len(body)), 256 << 10})
		if st != stOK {
			return size, body, fmt.Errorf("READ %d", st)
		}
		var attr nfsc.PostOpAttr
		if err := xdr.Read(r, &attr); err != nil {
			return size, body, err
		}
		_, _ = xdr.ReadUint32(r) // count
		eof, _ := xdr.ReadUint32(r)
		part, err := xdr.ReadOpaque(r)
		if err != nil {
			return size, body, err
		}
		body = append(body, part...)
		if eof != 0 || len(part) == 0 {
			return size, body, nil
		}
	}
}

// uploaded waits until no save waits for its upload.
func (a *timeoutApp) uploaded(limit time.Duration) (left int) {
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if err := a.store.DB().QueryRow(`SELECT (SELECT count(*) FROM spool_entries WHERE drain_state<>'done')+
 (SELECT count(*) FROM spool_completion_holds)`).Scan(&left); err != nil {
			a.t.Fatal(err)
		}
		if left == 0 {
			break
		}
	}
	return left
}

// remove sends one REMOVE and returns its status.
func (c *macClient) remove(name string) uint32 {
	st, _ := c.call("REMOVE "+name, &struct {
		rpc.Header
		Dir  []byte
		Name string
	}{hdr(nfsc.NFSProc3Remove), c.dir(name), path.Base(name)})
	return st
}

// holds checks that a save the app was told is done is there, for the client
// and, once uploaded, on the volume.
func (a *timeoutApp) holds(c *macClient, when, name string, want []byte, uploaded bool) bool {
	a.t.Helper()
	size, got, err := c.read(name)
	ok := err == nil && size == int64(len(want)) && bytes.Equal(got, want)
	if !ok {
		a.t.Errorf("%s %s: size %d, %d bytes, %v; want the %d saved ones", name, when, size, len(got), err, len(want))
	}
	if uploaded {
		if b, err := os.ReadFile(filepath.Join(a.dir, "nas", name)); err != nil || sha256.Sum256(b) != sha256.Sum256(want) {
			a.t.Errorf("%s %s: the volume holds %d bytes, %v; want the %d saved ones", name, when, len(b), err, len(want))
			ok = false
		}
	}
	return ok
}

// replaced makes an uploaded /x and saves a new version over it through /x.tmp.
func replaced(t *testing.T) (*timeoutApp, *macClient, []byte) {
	t.Helper()
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "1")
	a := startTimeoutApp(t, t.TempDir())
	c := a.dial()
	body := patternedPayload(20<<10, 3)
	if !c.save("/x", patternedPayload(500, 2)) || a.uploaded(20*time.Second) != 0 || !c.save("/x.tmp", body) || !c.rename("/x.tmp", "/x") {
		t.Fatalf("setup: %s", strings.Join(c.log, "\n"))
	}
	return a, c, body
}

// afterUploadAndRestart checks the save again later, and that no other name is left.
func (a *timeoutApp) afterUploadAndRestart(c *macClient, want []byte) {
	a.t.Helper()
	a.holds(c, "at once", "/x", want, false)
	if n := a.uploaded(20 * time.Second); n != 0 {
		a.t.Errorf("%d uploads left", n)
	}
	a.holds(c, "after the upload", "/x", want, true)
	a.stop()
	b := startTimeoutApp(a.t, a.dir)
	defer b.stop()
	c = b.dial()
	b.holds(c, "after a restart", "/x", want, true)
	if e := b.store.LookupByPath("x.tmp"); e != nil {
		a.t.Errorf("x.tmp is still listed: %+v", e)
	}
}

// The answer to a RENAME is lost and the client sends the call again. The
// second one must not delete the save that the first one moved.
func TestResentRenameKeepsTheSave(t *testing.T) {
	a, c, body := replaced(t)
	if !c.rename("/x.tmp", "/x") {
		t.Errorf("second RENAME: %s", c.log[len(c.log)-1])
	}
	a.afterUploadAndRestart(c, body)
}

// The same, when the mirror wrongly has a row for the old name (a late event).
func TestResentRenameWithAStaleRowKeepsTheSave(t *testing.T) {
	a, c, body := replaced(t)
	if err := a.store.Insert(metadata.MakeEntry("x.tmp", false, 0, time.Now(), 1<<63|77)); err != nil {
		t.Fatal(err)
	}
	c.rename("/x.tmp", "/x")
	if err := a.store.Delete("x.tmp"); err != nil {
		t.Fatal(err)
	}
	a.afterUploadAndRestart(c, body)
}

// slowRename makes the next RENAME of name take longer than its limit, so the
// client is told "try later" and sends it again.
func (a *timeoutApp) slowRename(name string) {
	a.t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "300")
	var once sync.Once
	a.srv.Handler().namespace.phase = func(phase, n string) {
		if phase == "publish" && n == name {
			once.Do(func() { time.Sleep(600 * time.Millisecond) })
		}
	}
}

// A RENAME or REMOVE that is sent again must not bring its old name back.
func TestResentCallMakesNoRow(t *testing.T) {
	a, c, _ := replaced(t)
	slow := patternedPayload(30<<10, 4)
	c.save("/x.tmp", slow)
	a.slowRename("x.tmp")
	if !c.rename("/x.tmp", "/x") {
		t.Fatal(c.log)
	}
	c.save("/gone", slow)
	if first, second := c.remove("/gone"), c.remove("/gone"); first != stOK || (second != stOK && second != stNoEnt) {
		t.Errorf("REMOVE %d, again %d", first, second)
	}
	time.Sleep(200 * time.Millisecond) // a row was saved in the background
	for _, name := range []string{"x.tmp", "gone"} {
		if e := a.store.LookupByPath(name); e != nil {
			t.Errorf("%s has a row again: %+v", name, e)
		}
	}
	a.afterUploadAndRestart(c, slow)
}

// Another process looks at x.tmp when its CREATE has a spool file but no row
// yet. x.tmp is uploaded, and its RENAME is slow and sent again. A row made for
// the look took the place of the save: x was on the volume, but missing here.
func TestLookDuringCreateKeepsTheSave(t *testing.T) {
	a, c, _ := replaced(t)
	body := patternedPayload(30<<10, 5)
	entry, err := a.spool.OpenWrite("x.tmp") // the first half of CREATE
	if err != nil {
		t.Fatal(err)
	}
	if st, _ := c.lookup("/x.tmp"); st != stOK {
		t.Fatalf("LOOKUP %d", st)
	}
	time.Sleep(200 * time.Millisecond) // a row was saved in the background
	if e := a.store.LookupByPath("x.tmp"); e != nil {
		t.Errorf("the look made a row: %+v", e)
	}
	ok := c.save("/x.tmp", body)
	entry.ReleaseHandle()
	if !ok || a.uploaded(20*time.Second) != 0 { // x.tmp is on the volume before the RENAME
		t.Fatal(c.log)
	}
	a.slowRename("x.tmp")
	if !c.rename("/x.tmp", "/x") {
		t.Fatal(c.log)
	}
	a.afterUploadAndRestart(c, body)
}

// The same look when the spool file already has its inode number: it gets the
// handle that CREATE answers, and makes no row.
func TestLookDuringCreateGetsItsHandle(t *testing.T) {
	a, c, _ := replaced(t)
	entry, err := a.spool.OpenWrite("x.tmp")
	if err != nil {
		t.Fatal(err)
	}
	entry.SetInode(a.srv.Handler().nextSyntheticInode())
	st, during := c.lookup("/x.tmp")
	if st != stOK {
		t.Fatalf("LOOKUP %d", st)
	}
	if e := a.store.LookupByPath("x.tmp"); e != nil {
		t.Errorf("the look made a row: %+v", e)
	}
	body := patternedPayload(30<<10, 6)
	ok := c.save("/x.tmp", body)
	entry.ReleaseHandle()
	if st, after := c.lookup("/x.tmp"); !ok || st != stOK || !bytes.Equal(during, after) {
		t.Errorf("handle %x during CREATE, %x after it (LOOKUP %d)\n%s", during, after, st, strings.Join(c.log, "\n"))
	}
	if !c.rename("/x.tmp", "/x") {
		t.Fatal(c.log)
	}
	a.afterUploadAndRestart(c, body)
}

// Saves by replacement while calls to the mount time out after 10 ms. Each one
// that the app is told is done must be there, at once, on the volume and after
// a restart. JM_TEST_TIMEOUT_SAVES sets how many.
func TestSavesSurviveMountTimeouts(t *testing.T) {
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "1")
	total := 24
	if v, err := strconv.Atoi(os.Getenv("JM_TEST_TIMEOUT_SAVES")); err == nil && v > 0 {
		total = v
	}
	a := startTimeoutApp(t, t.TempDir())
	if _, err := a.dial().v.Mkdir("/w", 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "10")
	var mu sync.Mutex
	done, refused, late, lost := map[string][]byte{}, 0, 0, map[string]bool{}
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range 12 {
		c, finder := a.dial(), a.dial()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				c.log = nil
				name := fmt.Sprintf("/w/f%04d.mov", i)
				stop := make(chan struct{})
				var looks sync.WaitGroup
				looks.Go(func() { // another process looks at the folder meanwhile
					for n := 0; ; n++ {
						select {
						case <-stop:
							return
						case <-time.After(3 * time.Millisecond):
							finder.log = nil
							finder.lookup([]string{name + ".tmp", name}[n%2])
						}
					}
				})
				old, body := patternedPayload(500, byte(i)), patternedPayload([]int{700, 20 << 10, 300 << 10}[i%3], byte(i+1))
				ok := c.save(name, old)
				if i%3 == 0 { // the old file is uploaded, or its upload is running
					time.Sleep(1500 * time.Millisecond)
				}
				for range 1 + i%2 { // the app uses the same temporary name again
					ok = ok && c.save(name+".tmp", body)
					if i%5 == 0 {
						time.Sleep(1500 * time.Millisecond)
					}
					ok = ok && c.rename(name+".tmp", name)
				}
				close(stop)
				looks.Wait()
				good := !ok || a.holds(c, "at once", name, body, false)
				mu.Lock()
				late += strings.Count(strings.Join(c.log, " "), fmt.Sprint(stJukebox))
				if ok {
					done[name] = body
				} else {
					refused++
					t.Logf("refused: %s", c.log[len(c.log)-1])
				}
				if !good {
					lost[name] = true
					t.Logf("%s:\n  %s", name, strings.Join(c.log, "\n  "))
				}
				mu.Unlock()
			}
		}()
	}
	for i := range total {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	t.Setenv("JM_FUSE_OP_TIMEOUT_MS", "2000")
	left := a.uploaded(time.Minute)
	check := func(when string) {
		c := a.dial()
		for name, body := range done {
			if !a.holds(c, when, name, body, true) {
				lost[name] = true
			}
		}
	}
	check("after the upload")
	a.stop()
	a = startTimeoutApp(t, a.dir)
	check("after a restart")
	rows := 0
	for name := range done {
		if a.store.LookupByPath(name[1:]+".tmp") != nil {
			rows++
		}
	}
	a.stop()
	t.Logf("RESULT %d saves: %d told done, %d told an error, %d answers 'try later', %d not right, %d uploads left, %d old names still listed", total, len(done), refused, late, len(lost), left, rows)
	if len(done) == 0 || refused != 0 || len(lost) != 0 || left != 0 || rows != 0 {
		t.Error("see RESULT")
	}
}
