// Command fresh-look counts how often a save of this Mac replaces a teammate's
// change of the last seconds without a conflict copy.
//
//	fresh-look feed -listen ADDR -to ADDR -ctl ADDR   Redis proxy; /feed?on=0 stops the change feed
//	fresh-look run  ...                               the saves, the changes and the table
//
// See README.md.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelanddutcher/juicemount/internal/controlport"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
	"golang.org/x/sys/unix"
)

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	rpc.DefaultReadTimeout = 10 * time.Minute // macOS does not send a call again on one connection
	if len(os.Args) < 2 {
		log.Fatal("fresh-look feed|run")
	}
	var err error
	switch os.Args[1] {
	case "feed":
		err = feed(os.Args[2:])
	case "run":
		err = run(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		log.Fatal(err)
	}
}

// feed forwards Redis connections. While it is off, the messages of a
// connection that subscribed are dropped; its other answers go through.
func feed(args []string) error {
	fs := flag.NewFlagSet("feed", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:6380", "")
	to := fs.String("to", "", "")
	ctl := fs.String("ctl", "127.0.0.1:6381", "")
	_ = fs.Parse(args)
	var off atomic.Bool
	http.HandleFunc("/feed", func(w http.ResponseWriter, r *http.Request) {
		off.Store(r.URL.Query().Get("on") == "0")
		fmt.Fprintln(w, !off.Load())
	})
	go func() { log.Fatal(http.ListenAndServe(*ctl, nil)) }()
	l, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	for {
		c, err := l.Accept()
		if err != nil {
			return err
		}
		go forward(c, *to, &off)
	}
}

func forward(c net.Conn, to string, off *atomic.Bool) {
	defer c.Close()
	up, err := net.Dial("tcp", to)
	if err != nil {
		return
	}
	defer up.Close()
	var subscribed atomic.Bool
	go func() {
		defer up.Close()
		buf := make([]byte, 64<<10)
		for {
			n, err := c.Read(buf)
			if n > 0 {
				if bytes.Contains(bytes.ToLower(buf[:min(n, 64)]), []byte("subscribe")) {
					subscribed.Store(true)
				}
				if _, err := up.Write(buf[:n]); err != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	r := bufio.NewReaderSize(up, 256<<10)
	for {
		if _, err := r.Peek(1); err != nil {
			return
		}
		if !subscribed.Load() {
			b, _ := r.Peek(r.Buffered())
			if _, err := c.Write(b); err != nil {
				return
			}
			_, _ = r.Discard(len(b))
			continue
		}
		msg, kind, err := reply(r)
		if err != nil {
			return
		}
		if off.Load() && (kind == "message" || kind == "pmessage") {
			continue
		}
		if _, err := c.Write(msg); err != nil {
			return
		}
	}
}

// reply reads one RESP value and the first bulk string in it.
func reply(r *bufio.Reader) (raw []byte, first string, err error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, "", err
	}
	raw = line
	n, _ := strconv.Atoi(strings.TrimSpace(string(line[1:])))
	switch line[0] {
	case '$':
		if n < 0 {
			return raw, "", nil
		}
		b := make([]byte, n+2)
		if _, err := io.ReadFull(r, b); err != nil {
			return nil, "", err
		}
		return append(raw, b...), string(b[:n]), nil
	case '%':
		n *= 2
	case '*', '>', '~':
	default:
		return raw, "", nil
	}
	for i := range n {
		b, f, err := reply(r)
		if err != nil {
			return nil, "", err
		}
		if raw = append(raw, b...); i == 0 {
			first = f
		}
	}
	return raw, first, nil
}

// ---- an NFS client that sends single calls, as macOS does ----

type status uint32

const (
	noEntry  status = 2
	stale    status = 70
	tryLater status = 10008
)

func (s status) Error() string { return fmt.Sprintf("NFS status %d", uint32(s)) }

type client struct {
	v   *nfsc.Target
	dir []byte // the lab's folder
}

var auth = rpc.NewAuthUnix("fresh-look", 0, 0).Auth()

func dial(addr, export, dir string) (*client, error) {
	c, err := rpc.DialTCP("tcp", addr, false)
	for n := 0; err != nil && n < 50; n++ { // the library picks a random port, maybe one in use
		c, err = rpc.DialTCP("tcp", addr, false)
	}
	if err != nil {
		return nil, err
	}
	v, err := (&nfsc.Mount{Client: c}).Mount(export, auth)
	if err != nil {
		return nil, err
	}
	cl := &client{v: v}
	_, cl.dir, err = v.Lookup("/")
	for _, part := range strings.Split(strings.Trim(dir, "/"), "/") {
		for end := time.Now().Add(30 * time.Second); err == nil; time.Sleep(200 * time.Millisecond) {
			var fh []byte
			if fh, err = cl.lookup(part); err == nil {
				cl.dir = fh
				break
			} else if err == noEntry && time.Now().Before(end) {
				err = nil
			}
		}
	}
	return cl, err
}

func header(proc uint32) rpc.Header {
	return rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: proc, Cred: auth, Verf: rpc.AuthNull}
}

func (c *client) call(args any) (io.ReadSeeker, error) {
	for start := time.Now(); ; time.Sleep(100 * time.Millisecond) {
		r, err := c.v.Call(args)
		if err != nil {
			return nil, err
		}
		n, err := xdr.ReadUint32(r)
		if err != nil {
			return nil, err
		}
		if status(n) == tryLater && time.Since(start) < time.Minute {
			continue
		}
		if n != 0 {
			return r, status(n)
		}
		return r, nil
	}
}

type inDir struct {
	rpc.Header
	Dir  []byte
	Name string
}

func (c *client) lookup(name string) ([]byte, error) {
	r, err := c.call(&inDir{header(nfsc.NFSProc3Lookup), c.dir, name})
	if err != nil {
		return nil, err
	}
	return xdr.ReadOpaque(r)
}

func (c *client) getattr(name string) (a nfsc.Fattr, err error) {
	fh, err := c.lookup(name)
	if err != nil {
		return a, err
	}
	r, err := c.call(&struct {
		rpc.Header
		FH []byte
	}{header(nfsc.NFSProc3GetAttr), fh})
	if err == nil {
		err = xdr.Read(r, &a)
	}
	return a, err
}

func (c *client) setattr(fh []byte, a nfsc.Sattr3) error {
	_, err := c.call(&struct {
		rpc.Header
		FH    []byte
		Attr  nfsc.Sattr3
		Guard uint32
	}{header(nfsc.NFSProc3SetAttr), fh, a, 0})
	return err
}

// put writes a whole file as open(O_CREAT|O_TRUNC), write, close do: into the
// file that has the name, or into a new one. date: then sets it.
func (c *client) put(name string, body []byte, date time.Time) error {
	fh, err := c.lookup(name)
	switch {
	case err == nil:
		err = c.setattr(fh, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true}})
	case err == noEntry:
		var r io.ReadSeeker
		if r, err = c.call(&struct {
			rpc.Header
			Dir  []byte
			Name string
			How  uint32
			Attr nfsc.Sattr3
		}{header(nfsc.NFSProc3Create), c.dir, name, 0, nfsc.Sattr3{Mode: nfsc.SetMode{SetIt: true, Mode: 0o644}}}); err == nil {
			if has, _ := xdr.ReadUint32(r); has == 1 {
				fh, err = xdr.ReadOpaque(r)
			} else {
				fh, err = c.lookup(name)
			}
		}
	}
	for off := 0; err == nil && off < len(body); off += 512 << 10 {
		p := body[off:min(off+512<<10, len(body))]
		_, err = c.call(&struct {
			rpc.Header
			FH         []byte
			Offset     uint64
			Count, How uint32
			Contents   []byte
		}{header(nfsc.NFSProc3Write), fh, uint64(off), uint32(len(p)), 0, p})
	}
	if err == nil && !date.IsZero() {
		err = c.setattr(fh, nfsc.Sattr3{Mtime: nfsc.SetTime{SetIt: nfsc.SetToClientTime, Time: nfsc.NFS3Time{Seconds: uint32(date.Unix())}}})
	}
	if err == nil {
		_, err = c.call(&struct {
			rpc.Header
			FH     []byte
			Offset uint64
			Count  uint32
		}{header(nfsc.NFSProc3Commit), fh, 0, 0})
	}
	if err != nil {
		return fmt.Errorf("put %s: %w", name, err)
	}
	return nil
}

func (c *client) rename(a, b string) error {
	_, err := c.call(&struct {
		rpc.Header
		Dir    []byte
		Name   string
		ToDir  []byte
		ToName string
	}{header(nfsc.NFSProc3Rename), c.dir, a, c.dir, b})
	if err == noEntry {
		return nil // macOS takes it for the answer to a resend
	}
	return err
}

func (c *client) read(name string) error {
	fh, err := c.lookup(name)
	if err != nil {
		return err
	}
	_, err = c.call(&struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{header(nfsc.NFSProc3Read), fh, 0, 64 << 10})
	return err
}

// ---- the lab ----

type lab struct {
	addrA, expA, addrB, expB string
	truth, mate, dav, dir    string
	offline, spoolA, spoolB  string
	who, feed                string
	n                        int
	leases                   bool
	left                     atomic.Int64 // the teammate's changes that are still to come

	mu    sync.Mutex
	files map[string]*file
	rep   []*file
}

// file is one trial: this Mac's save, a teammate's change, T seconds.
type file struct {
	Who     string  `json:"who"`
	Feed    string  `json:"feed"`
	Save    string  `json:"save"`
	Change  string  `json:"change"`
	T       float64 `json:"t"`
	Name    string  `json:"name"`
	Actual  float64 `json:"actual_t"` // from the change to the look
	Shown   bool    `json:"shown"`    // this Mac showed the change before the save began
	Outcome string  `json:"outcome"`
	Note    string  `json:"note,omitempty"`

	mu       sync.Mutex
	size     int
	saved    bool // the save to judge is made
	again    int  // looks before it
	first    float64
	looked   chan struct{}
	changed  time.Time
	changing sync.Once
	err      error
}

var dayOld = time.Unix(time.Now().Unix()-86400, 0)

func body(who, name string, size int) []byte {
	b := bytes.Repeat([]byte(who+" "), size/5+1)[:size]
	copy(b, fmt.Sprintf("%s %s\n", who, name))
	return b
}

const (
	small = 64 << 10
	big   = 1200 << 10
)

// change makes the teammate's change and waits until it is on the server.
func (l *lab) change(f *file) {
	f.changing.Do(func() {
		before, err := l.stat(f.Name)
		if err == nil {
			err = l.changeNow(f, time.Unix(before.Mtim.Unix()))
		}
		most := 40 * time.Second
		if l.leases {
			most = 15 * time.Second // the other Mac can wait for ours
		}
		for end := time.Now().Add(most); err == nil; time.Sleep(10 * time.Millisecond) {
			now, serr := l.stat(f.Name)
			if serr == nil && (now.Ino != before.Ino || now.Ctim != before.Ctim) && now.Size == int64(f.size) &&
				(f.Change != "samedate" || now.Mtim == before.Mtim) {
				break
			}
			if time.Now().After(end) {
				err = fmt.Errorf("%w: %v, date %v, was %v", errNotThere, serr, now.Mtim, before.Mtim)
			}
		}
		f.mu.Lock()
		f.changed, f.err = time.Now(), errors.Join(f.err, err)
		f.mu.Unlock()
		if l.left.Add(-1) == 0 {
			l.done("127.0.0.1:22051")
		}
	})
}

var errNotThere = errors.New("the teammate's change is not on the server")

// done is "Done editing" in the menu of the Mac whose lab address is given.
func (l *lab) done(at string) {
	if !l.leases {
		return
	}
	req, _ := http.NewRequest(http.MethodPost, "http://"+at+"/project-leases/release?project="+url.QueryEscape(l.dir), nil)
	req.Header.Set("X-JM-Control", "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Print(err)
		return
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	log.Printf("done editing at %s: %s", at, bytes.TrimSpace(b))
}

func (l *lab) stat(name string) (st unix.Stat_t, err error) {
	return st, unix.Lstat(filepath.Join(l.truth, l.dir, name), &st)
}

func (l *lab) changeNow(f *file, old time.Time) error {
	b := body("TEAM", f.Name, f.size)
	var date time.Time
	if f.Change == "samedate" {
		date = old
	}
	switch l.who {
	case "mac":
		c, err := dial(l.addrB, l.expB, l.dir)
		if err != nil {
			return err
		}
		defer c.v.Close()
		if f.Change != "rename" {
			return c.put(f.Name, b, date)
		}
		tmp := f.Name + ".team"
		if err := c.put(tmp, b, date); err != nil {
			return err
		}
		return c.rename(tmp, f.Name)
	case "webdav":
		req, _ := http.NewRequest(http.MethodPut, l.dav+path.Join("/", l.dir, f.Name), bytes.NewReader(b))
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			if resp.Body.Close(); resp.StatusCode >= 300 {
				err = errors.New(resp.Status)
			}
		}
		return err
	}
	p := filepath.Join(l.mate, l.dir, f.Name)
	if f.Change == "rename" {
		if err := os.WriteFile(p+".team", b, 0o644); err != nil {
			return err
		}
		return os.Rename(p+".team", p)
	}
	w, err := os.OpenFile(p, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if _, err = w.Write(b); err == nil {
		err = w.Close()
	}
	if err == nil && !date.IsZero() {
		err = os.Chtimes(p, date, date)
	}
	return err
}

// look is called by the server when an upload is about to look at the file. The
// answer is what makes the upload go on.
func (l *lab) look(w http.ResponseWriter, r *http.Request) {
	name, at := path.Base(r.URL.Query().Get("path")), r.URL.Query().Get("at")
	l.mu.Lock()
	f := l.files[name]
	l.mu.Unlock()
	if f == nil {
		return
	}
	f.mu.Lock()
	saved := f.saved
	f.mu.Unlock()
	if strings.HasPrefix(f.Save, "again") {
		if !saved { // the first upload: its last step is refused
			if at == "open" && f.again == 0 {
				f.again++ // the save itself replaces the file; refuse after that
				return
			}
			if f.again++; f.again == 2 {
				close(f.looked)
			}
			_, _ = w.Write([]byte("refuse"))
			return
		}
	} else if at == "open" && (f.Save == "rename" || f.Save == "twice") {
		// The look directly before the replacing rename decides. This one can
		// refuse already, and then that one does not come.
		f.mu.Lock()
		if !f.changed.IsZero() {
			f.first = time.Since(f.changed).Seconds()
		}
		f.mu.Unlock()
		return
	}
	if !saved {
		return
	}
	if f.T <= 1 {
		l.change(f)
		time.Sleep(time.Until(f.changed.Add(time.Duration(f.T * float64(time.Second)))))
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.Actual == 0 && !f.changed.IsZero() {
		f.Actual = time.Since(f.changed).Seconds()
	}
}

func secs(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// toLook is the time from the end of a save to the upload's look: 5 s of quiet
// and up to one tick of the sweeper.
const toLook = 5.6

// trial makes the save and, for T > 1, the change.
func (l *lab) trial(f *file) error {
	c, err := dial(l.addrA, l.expA, l.dir)
	if err != nil {
		return err
	}
	defer c.v.Close()
	save := func() error {
		if a, err := c.getattr(f.Name); err == nil {
			st, _ := l.stat(f.Name)
			f.mu.Lock()
			// A change that kept its date is shown with a date 1 ns later (metadata/mtime_span.go).
			f.Shown = !f.changed.IsZero() && a.Fileid == st.Ino && int64(a.Mtime.Seconds) == st.Mtim.Sec &&
				(f.Change != "samedate" || a.Mtime.Nseconds != uint32(st.Mtim.Nsec))
			f.mu.Unlock()
		}
		if f.Save == "rename" || f.Save == "twice" || strings.HasPrefix(f.Save, "again") && !f.saved && f.again == 0 {
			if err := c.put(f.Name+".tmp", body("OURS", f.Name, f.size), time.Time{}); err != nil {
				return err
			}
			if f.Save == "rename" || f.Save == "twice" {
				f.mu.Lock()
				f.saved = true
				f.mu.Unlock()
			}
			return c.rename(f.Name+".tmp", f.Name)
		}
		f.mu.Lock()
		f.saved = true
		f.mu.Unlock()
		return c.put(f.Name, body("OURS", f.Name+" again", f.size), time.Time{})
	}
	if err := c.read(f.Name); err != nil { // the user opens the document
		return err
	}
	if strings.HasPrefix(f.Save, "again") {
		if err := save(); err != nil {
			return err
		}
		select {
		case <-f.looked: // on the server, and its end refused
		case <-time.After(40 * time.Second):
			return errors.New("the first upload did not come")
		}
	}
	time.Sleep(500 * time.Millisecond)
	switch {
	case f.Save == "twice": // the change comes between two saves, before any upload
		if f.T >= 4 {
			return errors.New("the first save is uploaded after 5 s: use a shorter T")
		}
		if err := save(); err != nil {
			return err
		}
		l.change(f)
		time.Sleep(secs(f.T))
		return save()
	case f.Save == "direct":
		l.change(f)
		time.Sleep(time.Until(f.changed.Add(secs(f.T))))
		f.Actual = time.Since(f.changed).Seconds()
		return save()
	case f.T <= 1:
		return save()
	case f.T <= toLook:
		if err := save(); err != nil {
			return err
		}
		time.Sleep(secs(toLook-f.T) / 2)
		l.change(f)
		return nil
	}
	l.change(f)
	time.Sleep(time.Until(f.changed.Add(secs(f.T - toLook))))
	return save()
}

// tokenOf finds the token of the Mac whose control port is asked. Each of the
// two has a home folder of its own, so the ordinary client would find neither.
func tokenOf(u *url.URL) string {
	home := map[string]string{"21050": "/var/jm/a", "22050": "/var/jm/b"}[u.Port()]
	if home == "" {
		return ""
	}
	t, _ := controlport.ReadToken(filepath.Join(home, ".config/JuiceMount/service/control-"+u.Port()+".token"))
	return t
}

func get(at string) (string, error) {
	req, err := http.NewRequest(http.MethodGet, at, nil)
	if err != nil {
		return "", err
	}
	if t := tokenOf(req.URL); t != "" {
		req.Header.Set(controlport.Header, t)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return string(b), err
}

// settle waits until no upload waits.
func settle(url string, most time.Duration) error {
	for end := time.Now().Add(most); ; time.Sleep(300 * time.Millisecond) {
		s, err := get(url)
		var st struct {
			Pending int `json:"pending_files"`
		}
		if err == nil {
			err = json.Unmarshal([]byte(s), &st)
		}
		if err == nil && st.Pending == 0 {
			return nil
		}
		if time.Now().After(end) {
			return fmt.Errorf("uploads still wait: %d, %v", st.Pending, err)
		}
	}
}

// judge says what became of the teammate's bytes and of ours.
func (l *lab) judge(f *file) {
	names, _ := filepath.Glob(filepath.Join(l.truth, l.dir, strings.TrimSuffix(f.Name, ".txt")+"*"))
	var team, ours bool
	copies := 0
	for _, p := range names {
		b, err := os.ReadFile(p)
		if err != nil || strings.HasSuffix(p, ".team") || strings.HasSuffix(p, ".tmp") {
			continue
		}
		whole := len(b) == f.size
		team = team || whole && bytes.HasPrefix(b, []byte("TEAM "))
		ours = ours || whole && bytes.HasPrefix(b, []byte("OURS "))
		if strings.Contains(p, "(conflict ") {
			copies++
		}
	}
	if f.Actual == 0 {
		f.Actual = f.first
	}
	switch {
	case l.leases && errors.Is(f.err, errNotThere):
		f.Outcome = "other_mac_waits"
	case f.err != nil:
		f.Outcome, f.Note = "error", f.err.Error()
	case !team:
		f.Outcome = "lost"
	case !ours:
		f.Outcome = "ours_missing"
	case copies > 0:
		f.Outcome = "conflict_copy"
	default:
		f.Outcome = "both"
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	l := &lab{files: map[string]*file{}}
	fs.StringVar(&l.addrA, "a", "127.0.0.1:21049", "this Mac's server")
	fs.StringVar(&l.expA, "a-export", "", "")
	fs.StringVar(&l.addrB, "b", "127.0.0.1:22049", "the teammate's server")
	fs.StringVar(&l.expB, "b-export", "", "")
	fs.StringVar(&l.truth, "truth", "/mnt/t", "a juicefs mount without caches: the volume's word")
	fs.StringVar(&l.mate, "mate", "/mnt/b", "the teammate's juicefs mount")
	fs.StringVar(&l.dav, "dav", "", "")
	fs.StringVar(&l.dir, "dir", "lab", "a folder that exists")
	fs.StringVar(&l.offline, "offline", "http://127.0.0.1:21051/offline", "")
	fs.StringVar(&l.spoolA, "spool-a", "http://127.0.0.1:21050/spool", "")
	fs.StringVar(&l.spoolB, "spool-b", "http://127.0.0.1:22050/spool", "")
	fs.StringVar(&l.who, "who", "plain", "plain, mac or webdav")
	fs.StringVar(&l.feed, "feed", "on", "on or off")
	fs.BoolVar(&l.leases, "leases", false, "the Macs take turns in the folder: each is done with it after its save")
	feedCtl := fs.String("feed-ctl", "http://127.0.0.1:6381/feed", "")
	fs.IntVar(&l.n, "n", 20, "files in each cell")
	listen := fs.String("listen", "127.0.0.1:21060", "where the server asks")
	ts := fs.String("t", "0.1,1,5,9,15,30,55", "")
	saves := fs.String("saves", "rename,direct,again,again-big", "rename, twice, direct, again, again-big, offline")
	changes := fs.String("changes", "inplace,rename,samedate", "")
	_ = fs.Parse(args)
	http.HandleFunc("/look", l.look)
	go func() { log.Fatal(http.ListenAndServe(*listen, nil)) }()

	kinds := strings.Split(*saves, ",")
	for _, t := range strings.Split(*ts, ",") {
		sec, err := strconv.ParseFloat(t, 64)
		if err != nil {
			return err
		}
		for _, group := range [][]string{slices.DeleteFunc(slices.Clone(kinds), func(s string) bool { return s == "offline" }),
			slices.DeleteFunc(slices.Clone(kinds), func(s string) bool { return s != "offline" })} {
			if len(group) == 0 {
				continue
			}
			if err := l.batch(sec, group, strings.Split(*changes, ","), *feedCtl); err != nil {
				return err
			}
		}
	}
	return l.table()
}

func (l *lab) batch(t float64, saves, changes []string, feedCtl string) error {
	var files []*file
	stamp := time.Now().UnixMilli()
	for _, s := range saves {
		for _, ch := range changes {
			for i := range l.n {
				f := &file{Who: l.who, Feed: l.feed, Save: s, Change: ch, T: t, size: small, looked: make(chan struct{}),
					Name: fmt.Sprintf("fl-%d-%s-%s-%d.txt", stamp, s, ch, i)}
				if s == "again-big" {
					f.size = big
				}
				files = append(files, f)
			}
		}
	}
	if _, err := get(feedCtl + "?on=1"); err != nil {
		return err
	}
	each := func(do func(f *file) error) {
		var wg sync.WaitGroup
		for _, f := range files {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := do(f); err != nil {
					f.mu.Lock()
					f.err = errors.Join(f.err, err)
					f.mu.Unlock()
				}
			}()
		}
		wg.Wait()
	}
	// The file as this Mac saved it earlier, with a date of yesterday.
	each(func(f *file) error {
		c, err := dial(l.addrA, l.expA, l.dir)
		if err != nil {
			return err
		}
		defer c.v.Close()
		return c.put(f.Name, body("BASE", f.Name, f.size), dayOld)
	})
	if err := settle(l.spoolA, 2*time.Minute); err != nil {
		return err
	}
	l.left.Store(int64(len(files)))
	l.done("127.0.0.1:21051")
	for _, f := range files { // whole seconds: all that an NFS client's clock call may keep
		if err := os.Chtimes(filepath.Join(l.truth, l.dir, f.Name), dayOld, dayOld); err != nil {
			return err
		}
	}
	time.Sleep(11 * time.Second) // what the upload left in the kernel's cache is gone
	l.mu.Lock()
	for _, f := range files {
		l.files[f.Name] = f
	}
	l.mu.Unlock()
	if l.feed == "off" {
		if _, err := get(feedCtl + "?on=0"); err != nil {
			return err
		}
	}
	if saves[0] == "offline" {
		l.offlineTrials(t, files, each)
	} else {
		each(l.trial)
	}
	if t > 1 {
		time.Sleep(secs(max(t, toLook) + 3))
	}
	err := errors.Join(settle(l.spoolA, 3*time.Minute), settle(l.spoolB, time.Minute))
	if err != nil {
		log.Print(err)
	}
	for _, f := range files {
		f.mu.Lock()
		l.judge(f)
		b, _ := json.Marshal(f)
		fmt.Println(string(b))
		f.mu.Unlock()
	}
	l.rep = append(l.rep, files...)
	return nil
}

// offlineTrials: the save is made in place while this Mac is offline, the
// teammate changes the file meanwhile, and the Mac comes back.
func (l *lab) offlineTrials(t float64, files []*file, each func(func(*file) error)) {
	each(func(f *file) error {
		c, err := dial(l.addrA, l.expA, l.dir)
		if err != nil {
			return err
		}
		defer c.v.Close()
		return c.read(f.Name)
	})
	_, err := get(l.offline + "?on=1")
	each(func(f *file) error {
		if err != nil {
			return err
		}
		c, err := dial(l.addrA, l.expA, l.dir)
		if err != nil {
			return err
		}
		defer c.v.Close()
		f.mu.Lock()
		f.saved = true
		f.mu.Unlock()
		return c.put(f.Name, body("OURS", f.Name, f.size), time.Time{})
	})
	time.Sleep(6 * time.Second)
	if t > 1 {
		each(func(f *file) error { l.change(f); return nil })
		time.Sleep(secs(t - 1))
	}
	_, _ = get(l.offline + "?on=0")
}

type cell struct{ who, feed, save, change string }

func (l *lab) table() error {
	var ts []float64
	count, all := map[cell]map[float64]int{}, map[cell]map[float64]int{}
	others := map[string]int{}
	for _, f := range l.rep {
		c := cell{f.Who, f.Feed, f.Save, f.Change}
		if count[c] == nil {
			count[c], all[c] = map[float64]int{}, map[float64]int{}
		}
		if !slices.Contains(ts, f.T) {
			ts = append(ts, f.T)
		}
		all[c][f.T]++
		if f.Outcome == "lost" {
			count[c][f.T]++
		}
		others[f.Outcome]++
	}
	fmt.Fprintf(os.Stderr, "| teammate | feed | our save | the change | %s |\n", strings.Trim(strings.Join(strings.Fields(fmt.Sprint(ts)), " s | "), "[]"))
	cells := make([]cell, 0, len(all))
	for c := range all {
		cells = append(cells, c)
	}
	slices.SortFunc(cells, func(a, b cell) int { return strings.Compare(fmt.Sprint(a), fmt.Sprint(b)) })
	for _, c := range cells {
		fmt.Fprintf(os.Stderr, "| %s | %s | %s | %s |", c.who, c.feed, c.save, c.change)
		for _, t := range ts {
			fmt.Fprintf(os.Stderr, " %d/%d |", count[c][t], all[c][t])
		}
		fmt.Fprintln(os.Stderr)
	}
	fmt.Fprintf(os.Stderr, "outcomes: %v\n", others)
	return nil
}
