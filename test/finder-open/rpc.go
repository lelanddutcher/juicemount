package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"time"
)

// A minimal NFSv3 client: one TCP connection, one call at a time, no cache.
// It exists because the replay must send exactly the calls it names and time
// each one; a client library with its own name cache would hide them.

const (
	progNFS   = 100003
	progMount = 100005

	procGetattr     = 1
	procLookup      = 3
	procAccess      = 4
	procRead        = 6
	procWrite       = 7
	procCreate      = 8
	procRemove      = 12
	procCommit      = 21
	procReaddir     = 16
	procReaddirplus = 17
	procFSInfo      = 19

	nfsOK      = 0
	nfsNoEnt   = 2
	nfsJukebox = 10008
)

var procName = map[uint32]string{
	procGetattr: "GETATTR", procLookup: "LOOKUP", procAccess: "ACCESS", procRead: "READ",
	procReaddir: "READDIR", procReaddirplus: "READDIRPLUS", procFSInfo: "FSINFO",
	procWrite: "WRITE", procCreate: "CREATE", procRemove: "REMOVE", procCommit: "COMMIT",
}

type status uint32

func (s status) Error() string { return fmt.Sprintf("NFS status %d", uint32(s)) }

// timing is what one kind of call cost, seen from the client.
type timing struct {
	samples []time.Duration
	total   time.Duration
}

func (t *timing) add(d time.Duration) { t.samples = append(t.samples, d); t.total += d }

func (t *timing) percentile(p float64) time.Duration {
	if len(t.samples) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), t.samples...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[int(float64(len(s)-1)*p)]
}

type conn struct {
	c       net.Conn
	r       *bufio.Reader
	xid     uint32
	cred    []byte
	root    []byte
	retries int                // calls sent again after "try later"
	times   map[string]*timing // by kind; LOOKUP is split by its answer
}

func dial(addr, export string) (*conn, error) {
	c, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		return nil, err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	n := &conn{c: c, r: bufio.NewReaderSize(c, 1<<20), xid: uint32(time.Now().UnixNano()), times: map[string]*timing{}}
	// AUTH_UNIX: stamp, machine name, uid, gid, no further groups.
	var cred xdrw
	cred.u32(1)
	cred.str("finder-open")
	cred.u32(0)
	cred.u32(0)
	cred.u32(0)
	n.cred = cred.b
	var arg xdrw
	arg.str(export)
	res, err := n.call(progMount, 3, 1, arg.b)
	if err != nil {
		return nil, fmt.Errorf("mount %s: %w", export, err)
	}
	if st := res.u32(); st != 0 {
		return nil, fmt.Errorf("mount %s: status %d", export, st)
	}
	n.root = res.opaque()
	return n, res.err
}

func (n *conn) reset() { n.times = map[string]*timing{}; n.retries = 0 }

func (n *conn) note(kind string, d time.Duration) {
	t := n.times[kind]
	if t == nil {
		t = &timing{}
		n.times[kind] = t
	}
	t.add(d)
}

// call sends one request and waits for its answer.
func (n *conn) call(prog, vers, proc uint32, args []byte) (*xdrr, error) {
	n.xid++
	var m xdrw
	m.u32(0) // record mark, set below
	m.u32(n.xid)
	m.u32(0) // CALL
	m.u32(2)
	m.u32(prog)
	m.u32(vers)
	m.u32(proc)
	m.u32(1) // AUTH_UNIX
	m.opaque(n.cred)
	m.u32(0) // no verifier
	m.u32(0)
	m.b = append(m.b, args...)
	binary.BigEndian.PutUint32(m.b, uint32(len(m.b)-4)|1<<31)
	if _, err := n.c.Write(m.b); err != nil {
		return nil, err
	}
	var body []byte
	for {
		var mark [4]byte
		if _, err := io.ReadFull(n.r, mark[:]); err != nil {
			return nil, err
		}
		v := binary.BigEndian.Uint32(mark[:])
		frag := make([]byte, v&^(1<<31))
		if _, err := io.ReadFull(n.r, frag); err != nil {
			return nil, err
		}
		body = append(body, frag...)
		if v&(1<<31) != 0 {
			break
		}
	}
	r := &xdrr{b: body}
	if xid := r.u32(); xid != n.xid {
		return nil, fmt.Errorf("answer to call %d, sent %d", xid, n.xid)
	}
	if r.u32() != 1 || r.u32() != 0 {
		return nil, errors.New("the call was not accepted")
	}
	r.u32() // verifier flavor
	r.opaque()
	if st := r.u32(); st != 0 {
		return nil, fmt.Errorf("RPC accept status %d", st)
	}
	return r, r.err
}

// nfs sends one NFS call, again after each "try later", and notes its time
// under kind (or under the procedure's name).
func (n *conn) nfs(proc uint32, kind string, args []byte) (*xdrr, status, error) {
	if kind == "" {
		kind = procName[proc]
	}
	for try := 0; ; try++ {
		start := time.Now()
		r, err := n.call(progNFS, 3, proc, args)
		if err != nil {
			return nil, 0, err
		}
		st := status(r.u32())
		if st == nfsJukebox && try < 200 {
			n.retries++
			time.Sleep(25 * time.Millisecond)
			continue
		}
		if proc == procLookup && kind == "LOOKUP" {
			kind = "LOOKUP found"
			if st == nfsNoEnt {
				kind = "LOOKUP no such file"
			}
		}
		n.note(kind, time.Since(start))
		return r, st, r.err
	}
}

// attr is the part of an NFS attribute block that the replay uses.
type attr struct {
	present      bool
	dir          bool
	size, fileid uint64
	mtime, ctime uint64 // seconds<<32 | nanoseconds
}

func (r *xdrr) fattr() attr {
	b := r.bytes(84)
	if len(b) != 84 {
		return attr{}
	}
	return attr{
		present: true, dir: binary.BigEndian.Uint32(b) == 2,
		size: binary.BigEndian.Uint64(b[20:]), fileid: binary.BigEndian.Uint64(b[52:]),
		mtime: binary.BigEndian.Uint64(b[68:]), ctime: binary.BigEndian.Uint64(b[76:]),
	}
}

func (r *xdrr) postOp() attr {
	if r.u32() == 0 {
		return attr{}
	}
	return r.fattr()
}

func (n *conn) getattr(fh []byte) (attr, error) {
	var a xdrw
	a.opaque(fh)
	r, st, err := n.nfs(procGetattr, "", a.b)
	if err != nil {
		return attr{}, err
	}
	if st != nfsOK {
		return attr{}, st
	}
	return r.fattr(), r.err
}

// lookup returns the handle and attributes of name in dir. A missing name is
// (nil, attr{}, nil).
func (n *conn) lookup(dir []byte, name, kind string) ([]byte, attr, error) {
	var a xdrw
	a.opaque(dir)
	a.str(name)
	r, st, err := n.nfs(procLookup, kind, a.b)
	if err != nil {
		return nil, attr{}, err
	}
	if st == nfsNoEnt {
		return nil, attr{}, nil
	}
	if st != nfsOK {
		return nil, attr{}, st
	}
	fh := r.opaque()
	at := r.postOp()
	return fh, at, r.err
}

func (n *conn) access(fh []byte) (attr, error) {
	var a xdrw
	a.opaque(fh)
	a.u32(0x3f)
	r, st, err := n.nfs(procAccess, "", a.b)
	if err != nil {
		return attr{}, err
	}
	if st != nfsOK {
		return attr{}, st
	}
	at := r.postOp()
	return at, r.err
}

func (n *conn) read(fh []byte, count uint32) ([]byte, error) {
	var a xdrw
	a.opaque(fh)
	a.u64(0)
	a.u32(count)
	r, st, err := n.nfs(procRead, "", a.b)
	if err != nil {
		return nil, err
	}
	if st != nfsOK {
		return nil, st
	}
	r.postOp()
	r.u32()
	r.u32()
	return r.opaque(), r.err
}

// save writes a small file as a macOS program does: CREATE without the
// exclusive flag, one WRITE that need not be on disk yet, COMMIT.
func (n *conn) save(dir []byte, name string, data []byte) error {
	var a xdrw
	a.opaque(dir)
	a.str(name)
	a.u32(0) // UNCHECKED
	a.u32(1) // mode
	a.u32(0o644)
	a.u32(0) // no uid, gid, size, atime, mtime
	a.u32(0)
	a.u32(0)
	a.u32(0)
	a.u32(0)
	r, st, err := n.nfs(procCreate, "", a.b)
	if err != nil {
		return err
	}
	if st != nfsOK {
		return st
	}
	if r.u32() != 1 {
		return errors.New("CREATE gave no handle")
	}
	fh := r.opaque()
	a = xdrw{}
	a.opaque(fh)
	a.u64(0)
	a.u32(uint32(len(data)))
	a.u32(0) // UNSTABLE
	a.opaque(data)
	if _, st, err = n.nfs(procWrite, "", a.b); err != nil {
		return err
	} else if st != nfsOK {
		return st
	}
	a = xdrw{}
	a.opaque(fh)
	a.u64(0)
	a.u32(0)
	if _, st, err = n.nfs(procCommit, "", a.b); err != nil {
		return err
	} else if st != nfsOK {
		return st
	}
	return nil
}

type dirent struct {
	name   string
	fileid uint64
	fh     []byte // READDIRPLUS only
	at     attr   // READDIRPLUS only
}

// readdir lists dir to its end, with READDIRPLUS if plus. size is the reply
// size the client asks for; macOS asks for its "dsize".
func (n *conn) readdir(dir []byte, plus bool, size uint32) ([]dirent, int, error) {
	var out []dirent
	var cookie uint64
	verf := make([]byte, 8)
	for calls := 1; ; calls++ {
		var a xdrw
		a.opaque(dir)
		a.u64(cookie)
		a.b = append(a.b, verf...)
		proc := uint32(procReaddir)
		if plus {
			proc = procReaddirplus
			a.u32(size)
		}
		a.u32(size)
		r, st, err := n.nfs(proc, "", a.b)
		if err != nil {
			return nil, calls, err
		}
		if st != nfsOK {
			return nil, calls, st
		}
		r.postOp()
		verf = append([]byte(nil), r.bytes(8)...)
		for r.u32() == 1 {
			e := dirent{fileid: r.u64(), name: r.str()}
			cookie = r.u64()
			if plus {
				e.at = r.postOp()
				if r.u32() == 1 {
					e.fh = r.opaque()
				}
			}
			if r.err != nil {
				return nil, calls, r.err
			}
			if e.name != "." && e.name != ".." {
				out = append(out, e)
			}
		}
		if eof := r.u32(); r.err != nil || eof == 1 {
			return out, calls, r.err
		}
	}
}

// walk looks up a path from the export's root.
func (n *conn) walk(p []string) ([]byte, error) {
	fh := n.root
	for _, name := range p {
		next, _, err := n.lookup(fh, name, "enter")
		if err != nil {
			return nil, err
		}
		if next == nil {
			return nil, fmt.Errorf("no folder %q", name)
		}
		fh = next
	}
	return fh, nil
}

type xdrw struct{ b []byte }

func (w *xdrw) u32(v uint32) { w.b = binary.BigEndian.AppendUint32(w.b, v) }
func (w *xdrw) u64(v uint64) { w.b = binary.BigEndian.AppendUint64(w.b, v) }
func (w *xdrw) opaque(p []byte) {
	w.u32(uint32(len(p)))
	w.b = append(w.b, p...)
	for len(w.b)%4 != 0 {
		w.b = append(w.b, 0)
	}
}
func (w *xdrw) str(s string) { w.opaque([]byte(s)) }

type xdrr struct {
	b   []byte
	err error
}

func (r *xdrr) bytes(n int) []byte {
	if r.err != nil || len(r.b) < n {
		r.err = io.ErrUnexpectedEOF
		return nil
	}
	p := r.b[:n]
	r.b = r.b[n:]
	return p
}

func (r *xdrr) u32() uint32 {
	if p := r.bytes(4); p != nil {
		return binary.BigEndian.Uint32(p)
	}
	return 0
}

func (r *xdrr) u64() uint64 {
	if p := r.bytes(8); p != nil {
		return binary.BigEndian.Uint64(p)
	}
	return 0
}

func (r *xdrr) opaque() []byte {
	n := int(r.u32())
	p := r.bytes(n)
	r.bytes((4 - n%4) % 4)
	return p
}

func (r *xdrr) str() string { return string(r.opaque()) }
