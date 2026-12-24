package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path"
	"sync"
	"syscall"
	"time"
)

// A tap stands between an NFS client and a server, passes every byte on
// unchanged, and writes one line per call: what was asked, about which file,
// when, and how long the answer took. On a Mac it shows what Finder really
// sends; the replay sends the same calls to a server on Linux.

// call is one line of a tap's log.
type call struct {
	T      float64 `json:"t"`              // seconds since the tap started, when the call was sent
	Ms     float64 `json:"ms"`             // until the answer was complete
	Proc   string  `json:"proc"`           // LOOKUP, GETATTR, …
	Path   string  `json:"path"`           // the file or folder the handle names; "?" if the tap never saw its name
	Name   string  `json:"name,omitempty"` // LOOKUP, CREATE, REMOVE, …: the name asked about
	To     string  `json:"to,omitempty"`   // RENAME: the new path
	Off    uint64  `json:"off,omitempty"`
	Count  uint32  `json:"count,omitempty"`
	Status uint32  `json:"status"`
	Bytes  int     `json:"bytes,omitempty"`  // READ: bytes returned
	Names  int     `json:"names,omitempty"`  // READDIR, READDIRPLUS: entries returned
	Dir    bool    `json:"dir,omitempty"`    // the answer carried attributes of a folder
	Date   uint64  `json:"date,omitempty"`   // that folder's modification time
	Conn   int     `json:"conn,omitempty"`   // which TCP connection, from 1
	Flight int     `json:"flight,omitempty"` // calls not yet answered when this one was sent
}

var nfsProcs = []string{"NULL", "GETATTR", "SETATTR", "LOOKUP", "ACCESS", "READLINK", "READ", "WRITE", "CREATE", "MKDIR",
	"SYMLINK", "MKNOD", "REMOVE", "RMDIR", "RENAME", "LINK", "READDIR", "READDIRPLUS", "FSSTAT", "FSINFO", "PATHCONF", "COMMIT"}

type pending struct {
	c    call
	prog uint32
	proc uint32
	fh   string
	sent time.Time
}

type tapLog struct {
	mu     sync.Mutex
	w      *bufio.Writer
	start  time.Time
	paths  map[string]string // handle -> path from the export's root
	export string
}

func (l *tapLog) write(c call) {
	b, _ := json.Marshal(c)
	l.mu.Lock()
	l.w.Write(b)
	l.w.WriteByte('\n')
	l.mu.Unlock()
}

func (l *tapLog) pathOf(fh []byte) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if p, ok := l.paths[string(fh)]; ok {
		return p
	}
	return "?"
}

func (l *tapLog) learn(fh []byte, p string) {
	if len(fh) == 0 || p == "?" {
		return
	}
	l.mu.Lock()
	l.paths[string(fh)] = p
	l.mu.Unlock()
}

func child(dir, name string) string {
	switch {
	case dir == "?":
		return "?"
	case name == ".":
		return dir
	case name == "..":
		return path.Dir(dir)
	}
	return path.Join(dir, name)
}

// records calls fn with each complete RPC message that passes from src to dst.
func records(src io.Reader, dst io.Writer, fn func([]byte)) error {
	r := bufio.NewReaderSize(src, 1<<20)
	var msg []byte
	for {
		var mark [4]byte
		if _, err := io.ReadFull(r, mark[:]); err != nil {
			return err
		}
		v := binary.BigEndian.Uint32(mark[:])
		n := int(v &^ (1 << 31))
		start := len(msg)
		msg = append(msg, make([]byte, n)...)
		if _, err := io.ReadFull(r, msg[start:]); err != nil {
			return err
		}
		// The message is read before its last part is passed on: a call is
		// "answered" before the client can send its next one. The parts are
		// passed on whole, each as one write, as they came.
		last := v&(1<<31) != 0
		if last {
			fn(msg)
		}
		out := make([]byte, 0, 4+n)
		out = append(out, mark[:]...)
		out = append(out, msg[start:]...)
		if _, err := dst.Write(out); err != nil {
			return err
		}
		if last {
			msg = msg[:0]
		}
	}
}

func (l *tapLog) serve(client net.Conn, to string, id int) {
	defer client.Close()
	server, err := net.Dial("tcp", to)
	if err != nil {
		fmt.Fprintln(os.Stderr, "tap:", err)
		return
	}
	defer server.Close()
	for _, c := range []net.Conn{client, server} {
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
	}
	var mu sync.Mutex
	open := map[uint32]*pending{}
	go func() {
		_ = records(client, server, func(m []byte) {
			now := time.Now()
			r := &xdrr{b: m}
			xid := r.u32()
			r.u32()
			r.u32()
			p := &pending{prog: r.u32(), sent: now}
			r.u32()
			p.proc = r.u32()
			r.u32()
			r.opaque()
			r.u32()
			r.opaque()
			p.c = call{T: now.Sub(l.start).Seconds(), Conn: id, Path: "?"}
			switch {
			case p.prog == progMount:
				p.c.Proc = fmt.Sprintf("MOUNT%d", p.proc)
				if p.proc == 1 {
					p.c.Name = r.str()
				}
			case p.prog == progNFS && int(p.proc) < len(nfsProcs):
				p.c.Proc = nfsProcs[p.proc]
				if p.proc != 0 {
					fh := r.opaque()
					p.fh = string(fh)
					p.c.Path = l.pathOf(fh)
				}
				switch p.c.Proc {
				case "LOOKUP", "CREATE", "MKDIR", "SYMLINK", "MKNOD", "REMOVE", "RMDIR":
					p.c.Name = r.str()
				case "RENAME":
					p.c.Name = r.str()
					p.c.To = child(l.pathOf(r.opaque()), r.str())
				case "READ", "WRITE", "COMMIT":
					p.c.Off, p.c.Count = r.u64(), r.u32()
				case "READDIR", "READDIRPLUS":
					p.c.Off = r.u64()
				}
			default:
				p.c.Proc = fmt.Sprintf("prog%d.%d", p.prog, p.proc)
			}
			mu.Lock()
			p.c.Flight = len(open)
			open[xid] = p
			mu.Unlock()
		})
		server.Close()
	}()
	_ = records(server, client, func(m []byte) {
		now := time.Now()
		r := &xdrr{b: m}
		xid := r.u32()
		mu.Lock()
		p := open[xid]
		delete(open, xid)
		mu.Unlock()
		if p == nil {
			return
		}
		p.c.Ms = float64(now.Sub(p.sent).Microseconds()) / 1000
		if r.u32() != 1 || r.u32() != 0 {
			p.c.Status = 1 << 31
			l.write(p.c)
			return
		}
		r.u32()
		r.opaque()
		if r.u32() != 0 {
			p.c.Status = 1 << 31
			l.write(p.c)
			return
		}
		p.c.Status = r.u32()
		l.answer(p, r)
		l.write(p.c)
	})
}

// answer reads what the log keeps of a successful answer, and learns the
// names of the handles in it.
func (l *tapLog) answer(p *pending, r *xdrr) {
	c := &p.c
	folder := func(a attr) {
		if a.present && a.dir {
			c.Dir, c.Date = true, a.mtime
		}
	}
	if p.prog == progMount {
		if p.proc == 1 && c.Status == 0 {
			l.learn(r.opaque(), ".")
			c.Path = "."
		}
		return
	}
	if c.Status != 0 {
		if c.Proc == "LOOKUP" || c.Proc == "ACCESS" {
			folder(r.postOp())
		}
		return
	}
	switch c.Proc {
	case "GETATTR":
		folder(r.fattr())
	case "LOOKUP":
		fh := r.opaque()
		l.learn(fh, child(c.Path, c.Name))
		r.postOp()
		folder(r.postOp())
	case "ACCESS":
		folder(r.postOp())
	case "CREATE", "MKDIR", "SYMLINK", "MKNOD":
		if r.u32() == 1 {
			l.learn(r.opaque(), child(c.Path, c.Name))
		}
	case "READ":
		r.postOp()
		c.Bytes = int(r.u32())
	case "READDIR", "READDIRPLUS":
		folder(r.postOp())
		r.bytes(8)
		for r.u32() == 1 && r.err == nil {
			r.u64()
			name := r.str()
			r.u64()
			if c.Proc == "READDIRPLUS" {
				r.postOp()
				if r.u32() == 1 {
					l.learn(r.opaque(), child(c.Path, name))
				}
			}
			c.Names++
		}
	}
}

// tap runs until it is interrupted.
func tap(args []string) error {
	fs := flag.NewFlagSet("tap", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:12049", "address the NFS client mounts")
	to := fs.String("to", "127.0.0.1:2049", "the real NFS server")
	out := fs.String("out", "calls.jsonl", "log file, one line per call")
	_ = fs.Parse(args)
	l, err := startTap(*listen, *to, *out)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "tap: %s -> %s, log %s. Mount with port=%s,mountport=%s. Stop with Ctrl-C.\n",
		*listen, *to, *out, portOf(*listen), portOf(*listen))
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	return l.close()
}

func portOf(addr string) string {
	_, port, _ := net.SplitHostPort(addr)
	return port
}

type runningTap struct {
	log  *tapLog
	file *os.File
	ln   net.Listener
}

func startTap(listen, to, out string) (*runningTap, error) {
	f, err := os.OpenFile(out, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, err
	}
	l := &tapLog{w: bufio.NewWriterSize(f, 1<<20), start: time.Now(), paths: map[string]string{}}
	go func() {
		for range time.Tick(200 * time.Millisecond) {
			l.mu.Lock()
			l.w.Flush()
			l.mu.Unlock()
		}
	}()
	go func() {
		for id := 1; ; id++ {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go l.serve(c, to, id)
		}
	}()
	return &runningTap{l, f, ln}, nil
}

func (t *runningTap) close() error {
	t.ln.Close()
	t.log.mu.Lock()
	defer t.log.mu.Unlock()
	if err := t.log.w.Flush(); err != nil {
		return err
	}
	return t.file.Close()
}
