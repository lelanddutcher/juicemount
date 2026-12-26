// Command own-saves saves files as one client in the ways macOS programs do,
// while the client's background feeds arrive late and again, and checks that
// no save is stuck, doubled as a conflict copy, empty, missing or changed.
//
//	own-saves feed -listen ADDR -to ADDR -max 3s    Redis proxy with a slow feed
//	own-saves run  -addr ADDR -export X -mount DIR ...
//
// See README.md.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/controlport"
	"github.com/redis/go-redis/v9"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

func main() {
	log.SetFlags(0)
	// The library sends a request again after 5 s, on the same connection. macOS
	// does not: a second REMOVE that runs after the next CREATE deletes the save.
	rpc.DefaultReadTimeout = 10 * time.Minute
	if len(os.Args) < 2 {
		log.Fatal("own-saves feed|run")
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

// feed forwards Redis connections. What Redis sends on a connection that has
// subscribed waits a random time up to max, in order: that is what a busy
// machine does to the goroutine that applies the feed.
func feed(args []string) error {
	fs := flag.NewFlagSet("feed", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:6380", "")
	to := fs.String("to", "", "")
	most := fs.Duration("max", 3*time.Second, "longest delay of one feed message")
	_ = fs.Parse(args)
	l, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	for {
		c, err := l.Accept()
		if err != nil {
			return err
		}
		go forward(c, *to, *most)
	}
}

func forward(c net.Conn, to string, most time.Duration) {
	defer c.Close()
	up, err := net.Dial("tcp", to)
	if err != nil {
		return
	}
	defer up.Close()
	var feedConn atomic.Bool
	go func() {
		defer up.Close()
		buf := make([]byte, 64<<10)
		for {
			n, err := c.Read(buf)
			if n > 0 {
				if bytes.Contains(bytes.ToLower(buf[:min(n, 64)]), []byte("subscribe")) {
					feedConn.Store(true)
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
	type part struct {
		b  []byte
		at time.Time
	}
	parts := make(chan part, 1<<16)
	go func() {
		defer close(parts)
		buf := make([]byte, 64<<10)
		for {
			n, err := up.Read(buf)
			if n > 0 {
				p := part{b: bytes.Clone(buf[:n]), at: time.Now()}
				if feedConn.Load() && most > 0 {
					p.at = p.at.Add(rand.N(most))
				}
				parts <- p
			}
			if err != nil {
				return
			}
		}
	}()
	for p := range parts {
		time.Sleep(time.Until(p.at))
		if _, err := c.Write(p.b); err != nil {
			return
		}
	}
}

type lab struct {
	addr, export, mount, status string
	idle                        time.Duration

	mu    sync.Mutex
	want  map[string][]byte // name -> what the last acknowledged save holds
	fails []string          // each save that the program was told is not done
	kinds map[string]string
}

// client sends single NFS calls and sees the exact status of each answer. It
// follows macOS: a call is sent again only after "try later", a RENAME that
// answers "not found" after a resend is done, and a stale handle is looked up
// again when a file is opened.
type client struct {
	v     *nfsc.Target
	l     *lab
	r     *rand.Rand
	jbox  int
	dirs  map[string][]byte
	calls []string // the answers of this save, "try later" left out
}

func (l *lab) dial(seed uint64) (*client, error) {
	c, err := rpc.DialTCP("tcp", l.addr, false)
	for n := 0; err != nil && n < 50; n++ { // the library picks a random port, maybe one in use
		c, err = rpc.DialTCP("tcp", l.addr, false)
	}
	if err != nil {
		return nil, err
	}
	v, err := (&nfsc.Mount{Client: c}).Mount(l.export, rpc.NewAuthUnix("own-saves", 0, 0).Auth())
	if err != nil {
		return nil, err
	}
	return &client{v: v, l: l, r: rand.New(rand.NewPCG(seed, 1)), dirs: map[string][]byte{}}, nil
}

// again repeats a call of the library while the answer is "try later", which
// the library reports as os.ErrInvalid.
func again(call func() error) error {
	for start := time.Now(); ; time.Sleep(100 * time.Millisecond) {
		if err := call(); !errors.Is(err, os.ErrInvalid) || time.Since(start) > time.Minute {
			return err
		}
	}
}

// status is the NFS status of an answer that is not "OK".
type status uint32

const (
	noEntry  status = 2
	stale    status = 70
	tryLater status = 10008
)

func (s status) Error() string { return fmt.Sprintf("NFS status %d", uint32(s)) }

func header(proc uint32) rpc.Header {
	return rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: proc,
		Cred: rpc.NewAuthUnix("own-saves", 0, 0).Auth(), Verf: rpc.AuthNull}
}

// call sends args until the answer is not "try later", at most a minute.
func (c *client) call(what string, args any) (r io.ReadSeeker, tries int, err error) {
	for start := time.Now(); ; tries++ {
		r, err = c.v.Call(args)
		if err != nil {
			return nil, tries, err
		}
		n, err := xdr.ReadUint32(r)
		if err != nil {
			return nil, tries, err
		}
		if status(n) == tryLater && time.Since(start) < time.Minute {
			c.jbox++
			time.Sleep(100 * time.Millisecond)
			continue
		}
		c.calls = append(c.calls, fmt.Sprintf("%s %s=%d (%d tries, %d ms)", start.UTC().Format("15:04:05.000"), what, n, tries+1, time.Since(start).Milliseconds()))
		if n != 0 {
			return r, tries, status(n)
		}
		return r, tries, nil
	}
}

type inDir struct {
	rpc.Header
	Dir  []byte
	Name string
}

func (c *client) dir(name string) ([]byte, error) {
	d := path.Dir(name)
	if fh := c.dirs[d]; fh != nil {
		return fh, nil
	}
	if d == "/" {
		_, fh, err := c.v.Lookup("/")
		c.dirs[d] = fh
		return fh, err
	}
	fh, err := c.lookup(d)
	if err == nil {
		c.dirs[d] = fh
	}
	return fh, err
}

func (c *client) lookup(name string) ([]byte, error) {
	d, err := c.dir(name)
	if err != nil {
		return nil, err
	}
	r, _, err := c.call("LOOKUP "+path.Base(name), &inDir{header(nfsc.NFSProc3Lookup), d, path.Base(name)})
	if err != nil {
		return nil, err
	}
	return xdr.ReadOpaque(r)
}

func (c *client) size(fh []byte) (uint64, error) {
	r, _, err := c.call("GETATTR", &struct {
		rpc.Header
		FH []byte
	}{header(nfsc.NFSProc3GetAttr), fh})
	if err != nil {
		return 0, err
	}
	var a nfsc.Fattr
	err = xdr.Read(r, &a)
	return a.Filesize, err
}

func (c *client) setattr(fh []byte, what string, a nfsc.Sattr3) error {
	_, _, err := c.call("SETATTR "+what, &struct {
		rpc.Header
		FH    []byte
		Attr  nfsc.Sattr3
		Guard uint32
	}{header(nfsc.NFSProc3SetAttr), fh, a, 0})
	return err
}

// create opens name for writing the way open(O_CREAT|O_TRUNC) does.
func (c *client) create(name string) (fh []byte, err error) {
	for range 3 { // macOS looks the name up again after a stale handle
		if fh, err = c.lookup(name); err == nil {
			var n uint64
			if n, err = c.size(fh); err == nil && n != 0 {
				err = c.setattr(fh, "size=0", nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true}})
			}
		} else if err == noEntry {
			var d []byte
			if d, err = c.dir(name); err != nil {
				return nil, err
			}
			var r io.ReadSeeker
			r, _, err = c.call("CREATE "+path.Base(name), &struct {
				rpc.Header
				Dir  []byte
				Name string
				How  uint32
				Attr nfsc.Sattr3
			}{header(nfsc.NFSProc3Create), d, path.Base(name), 0, nfsc.Sattr3{Mode: nfsc.SetMode{SetIt: true, Mode: 0o644}}})
			if err == nil {
				if has, _ := xdr.ReadUint32(r); has == 1 {
					return xdr.ReadOpaque(r)
				}
				return c.lookup(name)
			}
		}
		if err != stale {
			break
		}
	}
	return fh, err
}

func (c *client) write(fh []byte, body []byte) error {
	for off := 0; off < len(body); {
		p := body[off:min(off+512<<10, len(body))]
		if _, _, err := c.call(fmt.Sprintf("WRITE %d+%d", off, len(p)), &struct {
			rpc.Header
			FH         []byte
			Offset     uint64
			Count, How uint32
			Contents   []byte
		}{header(nfsc.NFSProc3Write), fh, uint64(off), uint32(len(p)), 0, p}); err != nil {
			return fmt.Errorf("WRITE: %w", err)
		}
		off += len(p)
	}
	return nil
}

func (c *client) commit(fh []byte) error {
	_, _, err := c.call("COMMIT", &struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{header(nfsc.NFSProc3Commit), fh, 0, 0})
	return err
}

func (c *client) attrs(fh []byte, mode uint32) error {
	return c.setattr(fh, "mode,mtime", nfsc.Sattr3{Mode: nfsc.SetMode{SetIt: true, Mode: mode},
		Mtime: nfsc.SetTime{SetIt: nfsc.SetToClientTime, Time: nfsc.NFS3Time{Seconds: uint32(time.Now().Unix()) - 86400}}})
}

func (c *client) rename(a, b string) error {
	from, err := c.dir(a)
	if err != nil {
		return err
	}
	to, err := c.dir(b)
	if err != nil {
		return err
	}
	_, _, err = c.call("RENAME "+path.Base(a), &struct {
		rpc.Header
		Dir    []byte
		Name   string
		ToDir  []byte
		ToName string
	}{header(nfsc.NFSProc3Rename), from, path.Base(a), to, path.Base(b)})
	if err == noEntry {
		return nil // macOS takes it for the answer to a resend
	}
	return err
}

func (c *client) remove(name string) error {
	d, err := c.dir(name)
	if err != nil {
		return err
	}
	if _, _, err = c.call("REMOVE "+path.Base(name), &inDir{header(nfsc.NFSProc3Remove), d, path.Base(name)}); err == noEntry {
		return nil
	}
	return err
}

// read returns the whole file as this client sees it.
func (c *client) read(name string) (body []byte, err error) {
	fh, err := c.lookup(name)
	if err != nil {
		return nil, err
	}
	for {
		r, _, err := c.call("READ", &struct {
			rpc.Header
			FH     []byte
			Offset uint64
			Count  uint32
		}{header(nfsc.NFSProc3Read), fh, uint64(len(body)), 512 << 10})
		if err != nil {
			return body, err
		}
		var res struct {
			Attr       nfsc.PostOpAttr
			Count, EOF uint32
		}
		if err := xdr.Read(r, &res); err != nil {
			return body, err
		}
		part, err := xdr.ReadOpaque(r)
		if err != nil {
			return body, err
		}
		body = append(body, part...)
		if res.EOF != 0 || len(part) == 0 {
			return body, nil
		}
	}
}

func (c *client) pause(most time.Duration) { time.Sleep(time.Duration(c.r.Int64N(int64(most) + 1))) }

// put writes one whole file: create, write, attributes, commit.
func (c *client) put(name string, body []byte) error {
	fh, err := c.create(name)
	if err != nil {
		return fmt.Errorf("CREATE %s: %w", name, err)
	}
	if err := c.write(fh, body); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if err := c.attrs(fh, 0o644); err != nil {
		return fmt.Errorf("SETATTR %s: %w", name, err)
	}
	if err := c.commit(fh); err != nil {
		return fmt.Errorf("COMMIT %s: %w", name, err)
	}
	return nil
}

func side(name string) string { return path.Join(path.Dir(name), "._"+path.Base(name)) }

// The ways to save a file. again: the name already holds an earlier save.
var ways = []struct {
	name string
	save func(c *client, name string, body, extra []byte) error
}{
	{"cp", func(c *client, name string, body, extra []byte) error {
		if err := c.put(name, body); err != nil {
			return err
		}
		return c.put(side(name), extra)
	}},
	{"ditto", func(c *client, name string, body, extra []byte) error {
		tmp := path.Join(path.Dir(name), ".BC.T_"+path.Base(name))
		if err := c.put(tmp, body); err != nil {
			return err
		}
		if err := c.put(side(name), extra); err != nil {
			return err
		}
		return c.rename(tmp, name)
	}},
	{"tar", func(c *client, name string, body, extra []byte) error {
		// tar removes an existing name first, and unpacks the attributes
		// through a file it removes again.
		if err := c.remove(name); err != nil {
			return err
		}
		if err := c.put(side(name), extra); err != nil {
			return err
		}
		if err := c.remove(side(name)); err != nil {
			return err
		}
		if err := c.put(name, body); err != nil {
			return err
		}
		return c.put(side(name), extra)
	}},
	{"finder", func(c *client, name string, body, extra []byte) error {
		// Finder makes the empty files, closes them, and fills them later
		// through the same handle. It makes the ._ file twice.
		fh, err := c.create(name)
		if err != nil {
			return fmt.Errorf("CREATE: %w", err)
		}
		if err := c.commit(fh); err != nil {
			return fmt.Errorf("COMMIT of the empty file: %w", err)
		}
		if err := c.put(side(name), extra[:len(extra)/2]); err != nil {
			return err
		}
		c.pause(2 * c.l.idle)
		if err := c.write(fh, body); err != nil {
			return err
		}
		if err := c.commit(fh); err != nil {
			return fmt.Errorf("COMMIT: %w", err)
		}
		if err := c.remove(side(name)); err != nil {
			return err
		}
		if err := c.put(side(name), extra); err != nil {
			return err
		}
		return c.attrs(fh, 0o644)
	}},
	{"replace", func(c *client, name string, body, extra []byte) error {
		// The atomic save of most editors, with one fixed temporary name.
		tmp := name + ".tmp"
		if err := c.put(tmp, body); err != nil {
			return err
		}
		c.pause(c.l.idle / 2)
		if err := c.rename(tmp, name); err != nil {
			return err
		}
		return c.put(side(name), extra)
	}},
	{"again", func(c *client, name string, body, extra []byte) error {
		// Delete, and at once copy the same name again.
		if err := c.remove(name); err != nil {
			return err
		}
		if err := c.remove(side(name)); err != nil {
			return err
		}
		if err := c.put(name, body); err != nil {
			return err
		}
		return c.put(side(name), extra)
	}},
}

func content(r *rand.Rand, name string, gen, size int) []byte {
	b := make([]byte, size)
	copy(b, fmt.Sprintf("%s save %d ", name, gen))
	for i := 64; i < size; i += 97 {
		b[i] = byte(r.Uint32()) | 1
	}
	return b
}

// refusedWrite is in the server's log for each WRITE that it refused because its
// row changed, and that the client must send again.
const refusedWrite = "(mount wedged): mirror observation no longer current"

type report struct {
	Saves       int               `json:"saves"`
	Seconds     float64           `json:"seconds"`
	Failed      int               `json:"failed_saves"` // the program got an error
	Stuck       int               `json:"stuck"`
	Conflicts   int               `json:"conflict_copies"`
	EmptyOrGone int               `json:"empty_or_missing"` // of the acknowledged saves
	Wrong       int               `json:"wrong_bytes"`
	WrongHere   int               `json:"wrong_through_nfs"`
	Ghosts      int               `json:"ghost_names"`
	Jukebox     int               `json:"try_later"`
	Refused     int               `json:"refused_writes"`
	Settle      float64           `json:"settle_seconds"`
	Failures    []string          `json:"failures,omitempty"`
	Examples    map[string]string `json:"examples,omitempty"`
}

func (rep *report) note(kind, format string, a ...any) {
	if rep.Examples == nil {
		rep.Examples = map[string]string{}
	}
	if _, ok := rep.Examples[kind]; !ok {
		rep.Examples[kind] = fmt.Sprintf(format, a...)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	l := &lab{want: map[string][]byte{}, kinds: map[string]string{}}
	fs.StringVar(&l.addr, "addr", "127.0.0.1:21049", "the server")
	fs.StringVar(&l.export, "export", "", "")
	fs.StringVar(&l.mount, "mount", "/mnt/b", "another juicefs mount of the volume: the truth")
	fs.StringVar(&l.status, "status", "http://127.0.0.1:21050/spool", "")
	fs.DurationVar(&l.idle, "idle", 5*time.Second, "how long the server waits before it takes a file as finished")
	dir := fs.String("dir", "/own", "")
	names := fs.Int("names", 200, "files")
	gens := fs.Int("saves", 5, "saves of each file")
	workers := fs.Int("workers", 8, "")
	seed := fs.Uint64("seed", 1, "")
	only := fs.String("only", "", "one way to save")
	meta := fs.String("meta", "", "Redis address: repeat refreshes that carry nothing new")
	logFile := fs.String("log", "", "the server's log: count the refused WRITEs")
	refuses := fs.Bool("refuses", false, "the server is built to refuse WRITEs: 0 refused ones is a failure")
	every := fs.Duration("refresh", 100*time.Millisecond, "")
	_ = fs.Parse(args)

	first, err := l.dial(*seed)
	if err != nil {
		return err
	}
	mkdir := func(d string) error {
		return again(func() error {
			if _, err := first.v.Mkdir(d, 0o755); !errors.Is(err, os.ErrExist) {
				return err
			}
			return nil
		})
	}
	if err := mkdir(*dir); err != nil {
		return err
	}
	const folders = 6
	for i := range folders {
		if err := mkdir(fmt.Sprintf("%s/d%d", *dir, i)); err != nil {
			return err
		}
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	if *meta != "" {
		go l.refresh(ctx, *meta, *dir, *every)
	}
	start := time.Now()
	jobs := make(chan int)
	var wg sync.WaitGroup
	var jbox atomic.Int64
	for w := range *workers {
		c, err := l.dial(*seed*1000 + uint64(w))
		if err != nil {
			return err
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				name := fmt.Sprintf("%s/d%d/f%04d.bin", *dir, i%folders, i)
				for gen := range *gens {
					way := ways[(i+gen*5)%len(ways)]
					if *only != "" {
						for _, w := range ways {
							if w.name == *only {
								way = w
							}
						}
					}
					size := []int{300, 20 << 10, 100 << 10, 1500 << 10}[c.r.IntN(4)]
					body, extra := content(c.r, name, gen, size), content(c.r, side(name), gen, 4096)
					c.calls = nil
					err := way.save(c, name, body, extra)
					l.mu.Lock()
					l.kinds[name] = way.name
					if err != nil {
						l.fails = append(l.fails, fmt.Sprintf("%s save %d %s: %v | %s", name, gen, way.name, err, strings.Join(c.calls[max(0, len(c.calls)-9):], "; ")))
						delete(l.want, name)
						delete(l.want, side(name))
					} else {
						l.want[name], l.want[side(name)] = body, extra
					}
					l.mu.Unlock()
					c.pause(3 * l.idle / 2)
				}
			}
			jbox.Add(int64(c.jbox))
		}()
	}
	for i := range *names {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	rep := report{Saves: *names * *gens, Seconds: time.Since(start).Seconds(), Jukebox: int(jbox.Load())}
	rep.Failed, rep.Failures = len(l.fails), l.fails
	settling := time.Now()
	l.settle(&rep)
	rep.Settle = time.Since(settling).Seconds()
	stop()
	time.Sleep(4 * time.Second) // the last late echoes
	l.judge(first, *dir, &rep)
	if *logFile != "" {
		b, err := os.ReadFile(*logFile)
		if err != nil {
			return err
		}
		rep.Refused = bytes.Count(b, []byte(refusedWrite))
	}
	out, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(out))
	if rep.Failed+rep.Stuck+rep.Conflicts+rep.EmptyOrGone+rep.Wrong+rep.WrongHere+rep.Ghosts > 0 || *refuses && rep.Refused == 0 {
		os.Exit(1)
	}
	return nil
}

// refresh tells the server again and again that its folders and files changed,
// as Redis does after each publish, although nothing is new.
func (l *lab) refresh(ctx context.Context, meta, dir string, every time.Duration) {
	rdb := redis.NewClient(&redis.Options{Addr: meta, DB: 1})
	defer rdb.Close()
	for ctx.Err() == nil {
		dirs, _ := filepath.Glob(filepath.Join(l.mount, dir, "d*"))
		for _, d := range dirs {
			if fi, err := os.Stat(d); err == nil {
				rdb.Publish(ctx, fmt.Sprintf("__keyspace@1__:d%d", fi.Sys().(*syscall.Stat_t).Ino), "hset")
			}
			if files, _ := os.ReadDir(d); len(files) > 0 {
				if fi, err := files[rand.IntN(len(files))].Info(); err == nil {
					rdb.Publish(ctx, fmt.Sprintf("__keyspace@1__:i%d", fi.Sys().(*syscall.Stat_t).Ino), "set")
				}
			}
			time.Sleep(every)
		}
	}
}

// settle waits until nothing is queued, or nothing changed for a minute.
func (l *lab) settle(rep *report) {
	type entry struct {
		Path  string `json:"path"`
		State string `json:"drain_state"`
		Error string `json:"last_error"`
	}
	var st struct {
		Pending int     `json:"pending_files"`
		Failed  int     `json:"failed_files"`
		Entries []entry `json:"entries"`
	}
	last, since := -1, time.Now()
	for {
		resp, err := controlport.Client(10 * time.Second).Get(l.status)
		if err == nil {
			err = json.NewDecoder(resp.Body).Decode(&st)
			resp.Body.Close()
		}
		if err == nil && st.Pending == 0 {
			break
		}
		if st.Pending != last {
			last, since = st.Pending, time.Now()
		}
		if time.Since(since) > time.Minute {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	rep.Stuck = st.Pending
	for _, e := range st.Entries {
		switch {
		case strings.Contains(e.Error, "conflict copy"):
			rep.note("conflict", "%s (%s): %s", e.Path, l.kinds["/"+strings.TrimPrefix(e.Path, "/")], e.Error)
		case e.State == "done":
		case e.State == "failed":
			rep.Stuck++
			fallthrough
		default:
			rep.note("stuck", "%s %s: %s", e.Path, e.State, e.Error)
		}
	}
}

func (l *lab) judge(c *client, dir string, rep *report) {
	for name, body := range l.want {
		got, err := os.ReadFile(filepath.Join(l.mount, name))
		if err != nil || (len(got) == 0 && len(body) > 0) {
			rep.EmptyOrGone++
			rep.note("empty_or_missing", "%s (%s): %d bytes, %v", name, l.kinds[name], len(got), err)
		} else if !bytes.Equal(got, body) {
			rep.Wrong++
			rep.note("wrong", "%s (%s): %d bytes %.40q, want %d %.40q", name, l.kinds[name], len(got), got, len(body), body)
		}
		here, err := c.read(name)
		if err != nil || !bytes.Equal(here, body) {
			rep.WrongHere++
			rep.note("wrong_through_nfs", "%s (%s): %d bytes, %v; want %d", name, l.kinds[name], len(here), err, len(body))
		}
	}
	dirs, _ := filepath.Glob(filepath.Join(l.mount, dir, "d*"))
	for _, d := range dirs {
		rel := path.Join(dir, filepath.Base(d))
		there := map[string]bool{}
		files, _ := os.ReadDir(d)
		for _, f := range files {
			there[f.Name()] = true
			if strings.Contains(f.Name(), "(conflict ") {
				rep.Conflicts++
				rep.note("conflict_name", "%s/%s", rel, f.Name())
			}
		}
		var list []*nfsc.EntryPlus
		if err := again(func() (err error) { list, err = c.v.ReadDirPlus(rel); return err }); err != nil {
			rep.Ghosts++
			rep.note("ghost", "%s cannot be listed: %v", rel, err)
			continue
		}
		for _, e := range list {
			if e.FileName != "." && e.FileName != ".." && !there[e.FileName] {
				rep.Ghosts++
				rep.note("ghost", "%s/%s is listed and not on the volume", rel, e.FileName)
			}
		}
	}
}
