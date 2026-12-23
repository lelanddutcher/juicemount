// Command two-client checks that one JuiceMount client shows the truth after
// another one renames, moves, replaces or deletes something.
//
// Client A and client B are two JuiceMount servers (jm5), each over its own
// juicefs mount of the same volume. The probe changes files as A and reads them
// as B, over NFS, as a Mac does. "juicemount" cases change through A's NFS
// server, which tells the other clients; "plain" cases change through A's
// juicefs mount alone, as a Linux machine or a farm does, which does not.
//
//	two-client run   -a ADDR -a-export X -a-mount DIR -b ADDR -b-export X ...
//	two-client check -b ADDR -b-export X -state FILE   (after a restart of B)
//	two-client kill  ... -pid FILE   (kills B's server while it moves a folder)
//
// A case is right once B's listing, lookup, size and bytes all match the
// volume. The probe holds B's old handles the whole time and uses them on
// every poll, as an open application does. It does the same on A, for a file
// that was not deleted. Every status but OK and "retry later" that such a
// handle gets is an error, ESTALE and "no such file" included, and so is every
// change that A's own server refuses.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

const (
	statusIO      = 5
	statusStale   = 70
	statusJukebox = 10008
	statusNoEnt   = 2
	giveUp        = 20 * time.Second // a case later than -bound is late; past this it is wrong
)

var (
	ioErrors  atomic.Int64 // hard errors an application would see
	oldBytes  atomic.Int64 // the former file's bytes where the new one was already shown
	jukebox   atomic.Int64 // retries a server asked for
	overtaken atomic.Int64 // listings by a handle whose folder got its new name meanwhile
	firstBad  sync.Map     // kind -> first example

	writes bool   // B writes into the files it has open
	mountA string // A's juicefs mount: the volume's own word

	countMu sync.Mutex
	counts  = map[string]map[string]int{} // kind -> "A GETATTR status 70" -> how often
)

// count notes an error of one kind: "live_file_errors" for a request on a file
// that exists, "partial_listings" for a renamed folder listed without all its
// files, "refused_by_a" for a change A's own server refused. The changes
// are made again, so that B still has something to show.
func count(kind, op, name string, err error) {
	what := fmt.Sprintf("%s status %d", op, statusOf(err))
	if statusOf(err) == 0 {
		what = op
	}
	countMu.Lock()
	if counts[kind] == nil {
		counts[kind] = map[string]int{}
	}
	counts[kind][what]++
	countMu.Unlock()
	note(kind, "%s %s: %v at %s", op, name, err, time.Now().UTC().Format("15:04:05.000"))
}

func note(kind, format string, args ...any) {
	firstBad.LoadOrStore(kind, fmt.Sprintf(format, args...))
}

// client is one NFS connection. It is used by one goroutine.
type client struct {
	v    *nfsc.Target
	auth rpc.Auth
	b    bool // the reading side: its hard errors count
	side string
	app  *client // a second connection, for the application that has files open
	peer *client // on B: A's connection, and the handles A holds in this case
	held []held
}

func dial(addr, export string, b bool) (*client, error) {
	c, err := rpc.DialTCP("tcp", addr, false)
	for try := 0; err != nil && try < 20; try++ { // the library picks a random local port, maybe one in use
		c, err = rpc.DialTCP("tcp", addr, false)
	}
	if err != nil {
		return nil, err
	}
	auth := rpc.NewAuthUnix("two-client", 0, 0).Auth()
	v, err := (&nfsc.Mount{Client: c}).Mount(export, auth)
	if err != nil {
		return nil, fmt.Errorf("mount %s: %w", addr, err)
	}
	return &client{v: v, auth: auth, b: b, side: map[bool]string{false: "A", true: "B"}[b]}, nil
}

type statusError uint32

func (e statusError) Error() string { return fmt.Sprintf("NFS status %d", uint32(e)) }

func statusOf(err error) uint32 {
	var s statusError
	var e *nfsc.Error
	switch {
	case errors.As(err, &s):
		return uint32(s)
	case errors.As(err, &e):
		return e.ErrorNum
	case errors.Is(err, os.ErrNotExist):
		return statusNoEnt
	case errors.Is(err, os.ErrInvalid): // the client library's name for JUKEBOX
		return statusJukebox
	}
	return 0
}

// judge counts what an application would see as an error.
func (c *client) judge(op, name string, err error) error {
	if err == nil || !c.b || errors.Is(err, os.ErrNotExist) {
		return err
	}
	switch statusOf(err) {
	case statusStale:
	case statusJukebox:
		jukebox.Add(1)
	default:
		ioErrors.Add(1)
		note("io_error", "%s %s: %v", op, name, err)
	}
	return err
}

// again sends a request that was answered JUKEBOX again, like macOS.
func again(request func() error) {
	for end := time.Now().Add(giveUp / 4); statusOf(request()) == statusJukebox && time.Now().Before(end); {
		time.Sleep(50 * time.Millisecond)
	}
}

// read returns the bytes of a file by handle with the size its reply carries.
func (c *client) read(fh []byte, name string) (data []byte, size uint64, err error) {
	again(func() error { data, size, err = c.readOnce(fh, name); return err })
	return data, size, err
}

func (c *client) readOnce(fh []byte, name string) ([]byte, uint64, error) {
	type readArgs struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}
	type readRes struct {
		Attr   nfsc.PostOpAttr
		Count  uint32
		EOF    uint32
		Length uint32
	}
	r, err := c.v.Call(&readArgs{
		Header: rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: nfsc.NFSProc3Read, Cred: c.auth, Verf: rpc.AuthNull},
		FH:     fh, Count: 64 << 10,
	})
	if err != nil {
		return nil, 0, c.judge("READ", name, err)
	}
	status, err := xdr.ReadUint32(r)
	if err == nil && status == 2 {
		err = os.ErrNotExist
	} else if err == nil && status != 0 {
		err = statusError(status)
	}
	if err != nil {
		return nil, 0, c.judge("READ", name, err)
	}
	var res readRes
	if err := xdr.Read(r, &res); err != nil {
		return nil, 0, err
	}
	buf := make([]byte, res.Length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, 0, err
	}
	return buf, res.Attr.Attr.Filesize, nil
}

// writeOnce writes data at the start of the file, as durable as a WRITE can be.
func (c *client) writeOnce(fh, data []byte, name string) error {
	type writeArgs struct {
		rpc.Header
		FH       []byte
		Offset   uint64
		Count    uint32
		How      uint32
		Contents []byte
	}
	r, err := c.v.Call(&writeArgs{
		Header: rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: nfsc.NFSProc3Write, Cred: c.auth, Verf: rpc.AuthNull},
		FH:     fh, Count: uint32(len(data)), How: 2, Contents: data,
	})
	var status uint32
	if err == nil {
		status, err = xdr.ReadUint32(r)
	}
	if err == nil && status != 0 {
		err = statusError(status)
	}
	return c.judge("WRITE", name, err)
}

func (c *client) lookup(name string) (size uint64, fh []byte, err error) {
	again(func() error {
		var fi os.FileInfo
		if fi, fh, err = c.v.Lookup(name); err != nil {
			return c.judge("LOOKUP", name, err)
		}
		at, _ := fi.(*nfsc.Fattr)
		if at != nil && at.Type == 0 { // a reply may come without attributes: ask for them, as macOS does
			at, err = c.v.GetAttr(fh)
		}
		if err == nil && at != nil {
			size = at.Filesize
		}
		return c.judge("GETATTR after LOOKUP", name, err)
	})
	return size, fh, err
}

func (c *client) list(dir string) (map[string]uint64, error) {
	var entries []*nfsc.EntryPlus
	var err error
	again(func() error { entries, err = c.v.ReadDirPlus(dir); return c.judge("READDIRPLUS", dir, err) })
	if err != nil {
		return nil, err
	}
	out := make(map[string]uint64, len(entries))
	for _, e := range entries {
		if e.FileName == "." || e.FileName == ".." || strings.HasPrefix(e.FileName, "._") {
			continue
		}
		size := e.Attr.Attr.Filesize
		if e.IsDir() {
			size = 0
		}
		out[e.FileName] = size
	}
	return out, nil
}

// body is the content of generation gen of a file: it names itself, and its
// size depends on the generation.
func body(tag string, gen int) []byte {
	line := fmt.Sprintf("%s generation %d\n", tag, gen)
	return bytes.Repeat([]byte(line), 20*gen+3)
}

// writer changes the volume as client A.
type writer interface {
	write(name string, data []byte) error
	rename(from, to string) error
	remove(name string) error
	mkdir(name string) error
	link(from, to string) error
}

type plain struct{ root string }

func (p plain) write(name string, data []byte) error {
	return os.WriteFile(filepath.Join(p.root, name), data, 0o644)
}
func (p plain) rename(a, b string) error {
	return os.Rename(filepath.Join(p.root, a), filepath.Join(p.root, b))
}
func (p plain) remove(n string) error { return os.Remove(filepath.Join(p.root, n)) }
func (p plain) link(a, b string) error {
	return os.Link(filepath.Join(p.root, a), filepath.Join(p.root, b))
}
func (p plain) mkdir(n string) error { return os.MkdirAll(filepath.Join(p.root, n), 0o777) }

type viaNFS struct {
	c    *client
	root string // A's juicefs mount: when it shows a save, the upload is done
	// setup writes the first state. Every fourth case makes it through A's
	// server too, so the change meets files A saved itself a moment ago.
	setup writer
}

// link has no NFS form here: the volume gets it, as from a Linux machine.
func (w viaNFS) link(a, b string) error {
	if err := (plain{w.root}).link(a, b); err != nil {
		return err
	}
	for end := time.Now().Add(giveUp); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if _, _, err := w.c.v.Lookup(b); err == nil {
			break
		}
	}
	return nil
}

func retry(op func() error) error {
	for try := 0; ; try++ {
		err := op()
		if statusOf(err) != statusJukebox || try >= 100 {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (w viaNFS) write(name string, data []byte) error {
	save := func() error {
		var f *nfsc.File
		err := retry(func() (err error) { f, err = w.c.v.OpenFile(name, 0o644); return err })
		if err == nil {
			err = retry(func() error { _, err := f.Write(data); return err })
		}
		if err == nil {
			err = retry(f.Close)
		}
		return err
	}
	err := save()
	for try := 0; err != nil && try < 5; try++ {
		count("refused_by_a", "save", name, err)
		time.Sleep(200 * time.Millisecond)
		err = save()
	}
	if err != nil {
		return err
	}
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if got, err := os.ReadFile(filepath.Join(w.root, name)); err == nil && bytes.Equal(got, data) {
			return nil
		}
	}
	return fmt.Errorf("%s: the upload did not finish", name)
}

// change makes one change through A's server. A change that A itself refuses is
// counted and made again: what B shows afterwards is what this checks.
func (w viaNFS) change(name string, op func() error, done func() bool) error {
	err := retry(op)
	for try := 0; err != nil && !done() && try < 40; try++ {
		if kind, file, _ := strings.Cut(name, " "); statusOf(err) != statusJukebox { // that is a wait: see a_took_s
			count("refused_by_a", kind, file, err)
		}
		time.Sleep(50 * time.Millisecond)
		err = retry(op)
	}
	if done() {
		return nil
	}
	return err
}

func (w viaNFS) on(name string) bool {
	_, err := os.Lstat(filepath.Join(w.root, name))
	return err == nil
}

func (w viaNFS) rename(a, b string) error {
	return w.change("rename "+a, func() error { return w.c.v.Rename(a, b) }, func() bool { return w.on(b) && !w.on(a) })
}

func (w viaNFS) remove(n string) error {
	return w.change("remove "+n, func() error { return w.c.v.Remove(n) }, func() bool { return !w.on(n) })
}

func (w viaNFS) mkdir(n string) error {
	tries := 0
	return retry(func() error {
		_, err := w.c.v.Mkdir(n, 0o777)
		if tries++; tries > 1 && errors.Is(err, os.ErrExist) {
			return nil // the first try did it and its reply was "retry"
		}
		return err
	})
}

// tree is what B must show: folder -> name -> content (nil for a folder).
type tree map[string]map[string][]byte

type held struct {
	name string
	fh   []byte
	old  []byte // bytes that must not come back once the new state was seen
	live bool   // the file lives on under this handle: every request must work
	own  []byte // what the application writes there again and again: the file's first bytes, so in any other file it shows

	wrote time.Time // the last WRITE
	since time.Time // "retry later" since then
}

// right compares B with want once.
func right(b *client, want tree, gone []string) string {
	for dir, files := range want {
		got, err := b.list(dir)
		if err != nil {
			return fmt.Sprintf("list %s: %v", dir, err)
		}
		for name, data := range files {
			if size, ok := got[name]; !ok {
				if strings.Contains(dir, "Day1_selects") || strings.HasSuffix(dir, "out/Day1") {
					count("partial_listings", b.side+" READDIRPLUS", dir, fmt.Errorf("%d names, no %s", len(got), name))
				}
				return fmt.Sprintf("%s does not list %s", dir, name)
			} else if size != uint64(len(data)) {
				return fmt.Sprintf("%s lists %s with %d bytes, want %d", dir, name, size, len(data))
			}
		}
		for name := range got {
			if _, ok := files[name]; !ok {
				return fmt.Sprintf("%s still lists %s", dir, name)
			}
		}
		for name, data := range files {
			full := path.Join(dir, name)
			size, fh, err := b.lookup(full)
			if err != nil {
				return fmt.Sprintf("lookup %s: %v", full, err)
			}
			if data == nil {
				continue
			}
			if size != uint64(len(data)) {
				return fmt.Sprintf("%s has %d bytes, want %d", full, size, len(data))
			}
			bytesGot, shown, err := b.read(fh, full)
			if err != nil && slices.Contains([]uint32{statusStale, statusNoEnt}, statusOf(err)) {
				// The lookup a moment ago returned this handle.
				count("live_file_errors", b.side+" READ after LOOKUP", full, err)
			}
			if err != nil {
				return fmt.Sprintf("read %s: %v", full, err)
			}
			if !bytes.Equal(bytesGot, data) {
				if shown == uint64(len(data)) {
					oldBytes.Add(1)
					fmt.Fprintf(os.Stderr, "%s old bytes: %s shows %d bytes and gives %q\n", time.Now().UTC().Format("15:04:05.000"),
						full, shown, bytesGot[:min(len(bytesGot), 80)])
					note("old_bytes", "%s: the reply carries the new size and the old bytes", full)
				}
				return fmt.Sprintf("%s has the wrong bytes: %d of %d, the first are %.60q", full, len(bytesGot), len(data), bytesGot)
			}
		}
	}
	for _, name := range gone {
		if _, _, err := b.lookup(name); err == nil {
			return fmt.Sprintf("%s still exists", name)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Sprintf("lookup %s: %v", name, err)
		}
	}
	return ""
}

// useHeld does what an application with the file open does. seen: B already
// showed the new state, so the former file's bytes are wrong from now on. An
// answer "retry later" is fine for as long as a case may take.
func useHeld(b *client, hs []held, seen bool, bound time.Duration) {
	for i := range hs {
		h := &hs[i]
		// The first WRITE comes before B has heard of the rename.
		if writes && h.live && b.b && h.own != nil && time.Since(h.wrote) > time.Second {
			h.wrote = time.Now()
			if err := b.writeOnce(h.fh, h.own, h.name); err != nil {
				h.failed(b.side+" WRITE", err, bound)
				continue
			}
		}
		if _, err := b.v.GetAttr(h.fh); err != nil {
			_ = b.judge("GETATTR", h.name, err)
			h.failed(b.side+" GETATTR", err, bound)
			continue
		}
		got, _, err := b.readOnce(h.fh, h.name)
		if err != nil {
			h.failed(b.side+" READ", err, bound)
			continue
		}
		h.since = time.Time{}
		if err == nil && seen && h.old != nil && bytes.Equal(got, h.old) {
			oldBytes.Add(1)
			note("old_bytes", "%s: the old handle still reads the old file", h.name)
		}
	}
}

func (h *held) failed(op string, err error, bound time.Duration) {
	switch {
	case !h.live:
	case statusOf(err) != statusJukebox:
		count("live_file_errors", op, h.name, err)
	case h.since.IsZero():
		h.since = time.Now()
	case time.Since(h.since) > bound:
		count("live_file_errors", op+" still not served after "+bound.String(), h.name, err)
		h.since = time.Now()
	}
}

// await polls B until it is right, and then makes sure it stays right.
func await(a, b *client, want tree, gone []string, hs, as []held, bound time.Duration) (time.Duration, string) {
	start := time.Now()
	var seen atomic.Bool
	stop := make(chan struct{})
	var apps sync.WaitGroup
	for _, app := range []struct {
		c  *client
		hs []held
	}{{b.app, hs}, {a.app, as}} {
		apps.Add(1)
		go func() {
			defer apps.Done()
			for {
				useHeld(app.c, app.hs, seen.Load() && app.c.b, bound)
				select {
				case <-stop:
					return
				case <-time.After(20 * time.Millisecond):
				}
			}
		}()
	}
	defer apps.Wait()
	defer close(stop)
	for {
		why := right(b, want, gone)
		if why == "" {
			break
		}
		if time.Since(start) > giveUp {
			return -1, why
		}
		time.Sleep(20 * time.Millisecond)
	}
	took := time.Since(start)
	seen.Store(true)
	for range 5 {
		time.Sleep(150 * time.Millisecond)
		if why := right(b, want, gone); why != "" {
			return -1, "right at first, then: " + why
		}
	}
	return took, ""
}

func (c *client) hold(name string, old []byte) (held, error) {
	for end := time.Now().Add(giveUp); ; time.Sleep(20 * time.Millisecond) {
		_, fh, err := c.lookup(name)
		if err == nil {
			got, _, err := c.read(fh, name)
			if old == nil || (err == nil && bytes.Equal(got, old)) {
				return held{name: name, fh: fh, old: old}, nil
			}
		}
		if time.Now().After(end) {
			return held{}, fmt.Errorf("setup: %s never showed %s", c.side, name)
		}
	}
}

// operation prepares a folder, changes it, and says what B must show then.
type operation struct {
	name string
	run  func(w writer, b *client, dir string) (want tree, gone []string, hs []held, err error)
}

// begin writes the first state and waits until B shows it.
func begin(w writer, b *client, dir string, folders []string, files map[string]int) ([]held, error) {
	via, ok := w.(viaNFS)
	if ok && via.setup != nil {
		w = via.setup
	}
	for _, d := range append([]string{dir}, folders...) {
		if d != dir {
			d = path.Join(dir, d)
		}
		if err := w.mkdir(d); err != nil {
			return nil, fmt.Errorf("mkdir %s: %w", d, err)
		}
	}
	var hs []held
	for f := range files {
		name := path.Join(dir, f)
		if err := w.write(name, body(name, 1)); err != nil {
			return nil, fmt.Errorf("write %s: %w", name, err)
		}
	}
	for f := range files { // whoever changes a file has seen it
		for end := time.Now().Add(giveUp); ok && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			if _, _, err := via.c.v.Lookup(path.Join(dir, f)); err == nil {
				break
			}
		}
	}
	for f := range files {
		h, err := b.hold(path.Join(dir, f), body(path.Join(dir, f), 1))
		if err != nil {
			return nil, err
		}
		hs = append(hs, h)
		if h, err = b.peer.hold(path.Join(dir, f), body(path.Join(dir, f), 1)); err != nil {
			return nil, err
		}
		b.peer.held = append(b.peer.held, h)
	}
	return hs, nil
}

// saveDuringRename: an application on B saves over Day1/a.mov, and A renames
// Day1 while the save is not finished. B shows its own save at every moment.
// The save lands in Day1, which the upload makes again; the renamed folder has
// the former version.
func saveDuringRename(w writer, b *client, dir string) (tree, []string, []held, error) {
	hs, err := begin(w, b, dir, []string{"Day1"}, map[string]int{"Day1/a.mov": 1, "Day1/b.mov": 1})
	if err != nil {
		return nil, nil, nil, err
	}
	name := dir + "/Day1/a.mov"
	next := body(name, 40)
	if err := retry(func() error { _, err := b.v.Create(name, 0o644); return err }); err != nil {
		return nil, nil, nil, fmt.Errorf("save on B: %w", err)
	}
	var f *nfsc.File
	if err := retry(func() (err error) { f, err = b.v.OpenFile(name, 0o644); return err }); err != nil {
		return nil, nil, nil, fmt.Errorf("save on B: %w", err)
	}
	_, fh, err := b.lookup(name)
	if err != nil {
		return nil, nil, nil, err
	}
	const parts = 20
	size := len(next) / parts
	for i := range parts {
		part := next[i*size:]
		if i < parts-1 {
			part = part[:size]
		}
		if err := retry(func() error { _, err := f.Write(part); return err }); err != nil {
			count("live_file_errors", "B WRITE", name, err)
			return nil, nil, nil, fmt.Errorf("save on B: %w", err)
		}
		if i == 2 {
			if err := w.rename(dir+"/Day1", dir+"/Day1_selects"); err != nil {
				return nil, nil, nil, err
			}
		}
		written := next[:i*size+len(part)]
		_, before, _ := b.lookup(dir + "/Day1")
		got, err := b.list(dir + "/Day1")
		if _, after, lerr := b.lookup(dir + "/Day1"); lerr == nil && !bytes.Equal(before, after) {
			// The rename came between the client's LOOKUP and its READDIRPLUS:
			// that handle is the renamed folder, and this was its listing.
			overtaken.Add(1)
			got, err = b.list(dir + "/Day1")
		}
		if err != nil || got["a.mov"] != uint64(len(written)) {
			_, listed := got["a.mov"]
			count("hidden_saves", fmt.Sprintf("listing (listed %v, right size %v, error %v)", listed, got["a.mov"] == uint64(len(written)), err), name, errors.New("after "+strconv.Itoa(i+1)+" parts"))
		}
		if got, _, err := b.read(fh, name); err != nil || !bytes.Equal(got, written[:min(len(written), 64<<10)]) {
			count("hidden_saves", "read by the open handle", name, fmt.Errorf("%d bytes (%v)", len(got), err))
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := retry(f.Close); err != nil {
		return nil, nil, nil, fmt.Errorf("save on B: %w", err)
	}
	for end := time.Now().Add(30 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if got, err := os.ReadFile(filepath.Join(mountA, name)); err == nil && bytes.Equal(got, next) {
			break
		}
		if time.Now().After(end) {
			return nil, nil, nil, fmt.Errorf("%s: the upload did not finish", name)
		}
	}
	var others []held
	for _, h := range hs { // a.mov's handle is the save's now
		if h.name != name {
			others = append(others, h)
		}
	}
	b.peer.held = nil // on A, the save replaced nothing: a.mov moved with the folder
	return tree{dir: {"Day1": nil, "Day1_selects": nil}, dir + "/Day1": {"a.mov": next},
		dir + "/Day1_selects": {"a.mov": body(name, 1), "b.mov": body(dir+"/Day1/b.mov", 1)}}, nil, keepBytes(others), nil
}

func keepBytes(hs []held) []held { // the file lives on under its handle
	out := slices.Clone(hs)
	for i := range out {
		if old := out[i].old; old != nil {
			out[i].own = old[:min(len(old), 100)]
		}
		out[i].old, out[i].live = nil, true
	}
	return out
}

var operations = []operation{
	{"rename", func(w writer, b *client, dir string) (tree, []string, []held, error) {
		hs, err := begin(w, b, dir, nil, map[string]int{"a.mov": 1})
		if err == nil {
			err = w.rename(dir+"/a.mov", dir+"/b.mov")
		}
		return tree{dir: {"b.mov": body(dir+"/a.mov", 1)}}, []string{dir + "/a.mov"}, keepBytes(hs), err
	}},
	{"move", func(w writer, b *client, dir string) (tree, []string, []held, error) {
		hs, err := begin(w, b, dir, []string{"in", "out"}, map[string]int{"in/a.mov": 1})
		if err == nil {
			err = w.rename(dir+"/in/a.mov", dir+"/out/a.mov")
		}
		return tree{dir + "/in": {}, dir + "/out": {"a.mov": body(dir+"/in/a.mov", 1)}}, []string{dir + "/in/a.mov"}, keepBytes(hs), err
	}},
	{"replace", func(w writer, b *client, dir string) (tree, []string, []held, error) {
		hs, err := begin(w, b, dir, nil, map[string]int{"cut.prproj": 1})
		next := body(dir+"/cut.prproj", 2)
		if err == nil {
			err = w.write(dir+"/cut.tmp", next)
		}
		if err == nil {
			err = w.rename(dir+"/cut.tmp", dir+"/cut.prproj")
		}
		return tree{dir: {"cut.prproj": next}}, []string{dir + "/cut.tmp"}, hs, err
	}},
	{"delete-recreate", func(w writer, b *client, dir string) (tree, []string, []held, error) {
		hs, err := begin(w, b, dir, nil, map[string]int{"final.mov": 1})
		next := body(dir+"/final.mov", 2)
		if err == nil {
			err = w.remove(dir + "/final.mov")
		}
		if err == nil {
			err = w.write(dir+"/final.mov", next)
		}
		return tree{dir: {"final.mov": next}}, nil, hs, err
	}},
	// "Save a version aside, then save anew": the old file lives on under the
	// new name, and a new file takes the old one.
	{"version-aside", func(w writer, b *client, dir string) (tree, []string, []held, error) {
		hs, err := begin(w, b, dir, nil, map[string]int{"cut.prproj": 1})
		next := body(dir+"/cut.prproj", 2)
		if err == nil {
			err = w.rename(dir+"/cut.prproj", dir+"/cut_v1.prproj")
		}
		if err == nil {
			err = w.write(dir+"/cut.prproj", next)
		}
		return tree{dir: {"cut_v1.prproj": body(dir+"/cut.prproj", 1), "cut.prproj": next}}, nil, keepBytes(hs), err
	}},
	// B has a save of its own on the way when A renames the folder.
	{"save-during-rename", saveDuringRename},
	// A file with two links, of which one is renamed.
	{"hard-link", func(w writer, b *client, dir string) (tree, []string, []held, error) {
		hs, err := begin(w, b, dir, []string{"in", "out"}, map[string]int{"in/take.mov": 1})
		if err == nil {
			err = w.link(dir+"/in/take.mov", dir+"/out/best.mov")
		}
		if err == nil {
			err = w.rename(dir+"/in/take.mov", dir+"/in/take1.mov")
		}
		data := body(dir+"/in/take.mov", 1)
		return tree{dir + "/in": {"take1.mov": data}, dir + "/out": {"best.mov": data}}, []string{dir + "/in/take.mov"}, keepBytes(hs), err
	}},
	{"folder-rename", func(w writer, b *client, dir string) (tree, []string, []held, error) {
		hs, err := begin(w, b, dir, []string{"Day1", "Day1/sub"}, map[string]int{"Day1/a.mov": 1, "Day1/b.mov": 1, "Day1/sub/c.mov": 1})
		if err == nil {
			err = w.rename(dir+"/Day1", dir+"/Day1_selects")
		}
		return tree{dir: {"Day1_selects": nil},
			dir + "/Day1_selects":     {"a.mov": body(dir+"/Day1/a.mov", 1), "b.mov": body(dir+"/Day1/b.mov", 1), "sub": nil},
			dir + "/Day1_selects/sub": {"c.mov": body(dir+"/Day1/sub/c.mov", 1)}}, []string{dir + "/Day1"}, keepBytes(hs), err
	}},
	{"folder-move", func(w writer, b *client, dir string) (tree, []string, []held, error) {
		hs, err := begin(w, b, dir, []string{"in", "in/Day1", "out"}, map[string]int{"in/Day1/a.mov": 1, "in/Day1/b.mov": 1})
		if err == nil {
			err = w.rename(dir+"/in/Day1", dir+"/out/Day1")
		}
		return tree{dir + "/in": {}, dir + "/out": {"Day1": nil},
			dir + "/out/Day1": {"a.mov": body(dir+"/in/Day1/a.mov", 1), "b.mov": body(dir+"/in/Day1/b.mov", 1)}}, []string{dir + "/in/Day1"}, keepBytes(hs), err
	}},
}

type row struct {
	Op     string  `json:"op"`
	Client string  `json:"client"`
	Cases  int     `json:"cases"`
	Right  int     `json:"right_in_bound"`
	Late   int     `json:"late"`
	Wrong  int     `json:"wrong"`
	P50    float64 `json:"p50_s"`
	Max    float64 `json:"max_s"`
	Why    string  `json:"first_failure,omitempty"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: two-client run|check|kill [flags]")
		os.Exit(2)
	}
	fs := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	aAddr := fs.String("a", "127.0.0.1:21049", "client A's NFS server")
	aExport := fs.String("a-export", "", "client A's export path")
	aMount := fs.String("a-mount", "/mnt/a", "client A's juicefs mount")
	bAddr := fs.String("b", "127.0.0.1:22049", "client B's NFS server")
	bExport := fs.String("b-export", "", "client B's export path")
	n := fs.Int("n", 100, "cases of each operation, for each kind of client")
	workers := fs.Int("workers", 10, "cases at the same time")
	fs.BoolVar(&writes, "write", true, "run: client B writes into the files that live on")
	only := fs.String("only", "", "run this operation alone")
	big := fs.Int("big", 10000, "files in the large folder (0: skip it)")
	bound := fs.Duration("bound", 5*time.Second, "B must be right within this")
	state := fs.String("state", "/tmp/two-client.json", "where run keeps the final state for check")
	within := fs.Duration("within", 3*time.Second, "check: B must be right this soon after its start")
	pidFile := fs.String("pid", "", "kill: the file with the process number of B's server")
	_ = fs.Parse(os.Args[2:])
	rpc.DefaultReadTimeout = 20 * time.Second // the server may hold a request for 8 s, and macOS waits for 40
	if *only != "" {
		operations = slices.DeleteFunc(operations, func(o operation) bool { return o.name != *only })
	}
	var err error
	ok := false
	switch os.Args[1] {
	case "run":
		ok, err = run(*aAddr, *aExport, *aMount, *bAddr, *bExport, *n, *workers, *big, *bound, *state)
	case "check":
		ok, err = check(*bAddr, *bExport, *state, *within)
	case "kill":
		ok, err = killDuringMove(*aAddr, *aExport, *aMount, *bAddr, *bExport, *pidFile, *big, *state)
	default:
		err = fmt.Errorf("unknown step %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "two-client:", err)
		os.Exit(2)
	}
	if !ok {
		os.Exit(1)
	}
}

func emit(v any) {
	b, _ := json.Marshal(v)
	fmt.Println(string(b))
}

func run(aAddr, aExport, aMount, bAddr, bExport string, n, workers, big int, bound time.Duration, state string) (bool, error) {
	type job struct {
		op   operation
		kind string
		i    int
	}
	mountA = aMount
	stalls.watch(filepath.Dir(state))
	var mu sync.Mutex
	times := map[[2]string][]time.Duration{}
	why := map[[2]string]string{}
	final := map[string]map[string]uint64{}
	jobs := make(chan job)
	var cases sync.WaitGroup
	for range workers {
		a, err := dial(aAddr, aExport, false)
		if err != nil {
			return false, err
		}
		b, err := dial(bAddr, bExport, true)
		if err != nil {
			return false, err
		}
		b.peer = a
		if a.app, err = dial(aAddr, aExport, false); err == nil {
			b.app, err = dial(bAddr, bExport, true)
		}
		if err != nil {
			return false, err
		}
		go func() {
			for j := range jobs {
				a.held = nil
				began := time.Now()
				var w writer = plain{aMount}
				if j.kind == "juicemount" {
					w = viaNFS{a, aMount, []writer{nil, plain{aMount}}[min(j.i%4, 1)]}
				}
				key := [2]string{j.op.name, j.kind}
				want, gone, hs, err := j.op.run(w, b, fmt.Sprintf("%s-%s-%03d", j.op.name, j.kind, j.i))
				took, reason := time.Duration(-1), ""
				if err != nil {
					reason = "setup: " + err.Error()
				} else {
					var as []held
					if len(hs) > 0 && hs[0].live {
						as = keepBytes(a.held)
					}
					began = time.Now()
					took, reason = await(a, b, want, gone, hs, as, bound)
				}
				if took > bound || took < 0 {
					fmt.Fprintf(os.Stderr, "%s %s %s %d: %.1f s; the machine stood still: %s\n", time.Now().UTC().Format("15:04:05.000"),
						j.op.name, j.kind, j.i, time.Since(began).Seconds(), stalls.during(began, time.Now()))
				}
				mu.Lock()
				times[key] = append(times[key], took)
				if reason != "" {
					fmt.Fprintf(os.Stderr, "%s %s %s %d: %s\n", time.Now().UTC().Format("15:04:05.000"), j.op.name, j.kind, j.i, reason)
				}
				if reason != "" && why[key] == "" {
					why[key] = reason
				}
				if err != nil {
					want = nil // it never got to the state the restart check compares
				}
				for d, files := range want {
					final[d] = map[string]uint64{}
					for name, data := range files {
						final[d][name] = uint64(len(data))
					}
				}
				mu.Unlock()
				cases.Done()
			}
		}()
	}
	ok := true
	for _, op := range operations { // one after the other, so a row is out when its cases are done
		cases.Add(2 * n)
		for i := range n {
			for _, kind := range []string{"juicemount", "plain"} {
				jobs <- job{op, kind, i}
			}
		}
		cases.Wait()
		for _, kind := range []string{"juicemount", "plain"} {
			r := row{Op: op.name, Client: kind, Why: why[[2]string{op.name, kind}]}
			var good []time.Duration
			for _, d := range times[[2]string{op.name, kind}] {
				r.Cases++
				switch {
				case d < 0:
					r.Wrong++
				case d > bound:
					r.Late++
					good = append(good, d)
				default:
					r.Right++
					good = append(good, d)
				}
			}
			slices.Sort(good)
			if len(good) > 0 {
				r.P50, r.Max = good[len(good)/2].Seconds(), good[len(good)-1].Seconds()
			}
			ok = ok && r.Right == r.Cases
			emit(r)
		}
	}
	close(jobs)
	if big > 0 {
		r, err := largeFolder(aAddr, aExport, aMount, bAddr, bExport, big, bound, final)
		if err != nil {
			return false, err
		}
		ok = ok && r["right_in_bound"] == true && r["partial_listings"] == 0
		emit(r)
	}
	sum := map[string]any{"io_errors": ioErrors.Load(), "old_bytes": oldBytes.Load(), "retries": jukebox.Load(),
		"overtaken_listings": overtaken.Load(), "machine_stalls": stalls.summary()}
	bad := false
	for _, kind := range []string{"live_file_errors", "hidden_saves", "partial_listings", "refused_by_a"} {
		sum[kind], bad = counts[kind], bad || len(counts[kind]) > 0
	}
	firstBad.Range(func(k, v any) bool { sum["first_"+k.(string)] = v; return true })
	emit(sum)
	data, err := json.Marshal(final)
	if err != nil {
		return false, err
	}
	return ok && !bad && ioErrors.Load() == 0 && oldBytes.Load() == 0, os.WriteFile(state, data, 0o644)
}

// largeFolder renames a folder of n files as A while A also renames one small
// file after the other elsewhere: B must show those without waiting for it.
func largeFolder(aAddr, aExport, aMount, bAddr, bExport string, n int, bound time.Duration, final map[string]map[string]uint64) (map[string]any, error) {
	a, err := dial(aAddr, aExport, false)
	if err != nil {
		return nil, err
	}
	b, err := dial(bAddr, bExport, true)
	if err != nil {
		return nil, err
	}
	p := plain{aMount}
	if err := p.mkdir("large/seq"); err != nil {
		return nil, err
	}
	if err := fill(p, "large/seq", n); err != nil {
		return nil, err
	}
	whole := func(dir string) (int, bool) {
		got, err := b.list(dir)
		if err != nil || len(got) != n {
			return len(got), false
		}
		for _, size := range got {
			if size != 5 {
				return len(got), false
			}
		}
		return n, true
	}
	setup := time.Now()
	for ok := false; !ok; time.Sleep(200 * time.Millisecond) {
		var got int
		if got, ok = whole("large/seq"); !ok && time.Since(setup) > 2*time.Minute {
			return nil, fmt.Errorf("setup: B lists %d of %d files", got, n)
		}
	}
	// The other work: B sees each small rename after `beat`.
	stop, beats := make(chan struct{}), make(chan []time.Duration, 1)
	beatA, err := dial(aAddr, aExport, false)
	if err != nil {
		return nil, err
	}
	beatB, err := dial(bAddr, bExport, true)
	if err != nil {
		return nil, err
	}
	if err := p.mkdir("large/beat"); err != nil {
		return nil, err
	}
	for end := time.Now().Add(bound); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if _, _, err := beatA.lookup("large/beat"); err == nil {
			break // A shows the other client's folder
		}
	}
	if err := (viaNFS{c: beatA, root: aMount}).write("large/beat/0", []byte("x")); err != nil {
		return nil, err
	}
	if _, err := beatB.hold("large/beat/0", nil); err != nil {
		return nil, err
	}
	go func() {
		var out []time.Duration
		defer func() { beats <- out }()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := (viaNFS{c: beatA, root: aMount}).rename(fmt.Sprintf("large/beat/%d", i), fmt.Sprintf("large/beat/%d", i+1)); err != nil {
				return
			}
			at := time.Now()
			for {
				if _, _, err := beatB.lookup(fmt.Sprintf("large/beat/%d", i+1)); err == nil || time.Since(at) > giveUp {
					break
				}
				time.Sleep(2 * time.Millisecond)
			}
			out = append(out, time.Since(at))
		}
	}()
	time.Sleep(time.Second)
	asked := time.Now()
	if err := (viaNFS{c: a, root: aMount}).rename("large/seq", "large/seq_v2"); err != nil {
		return nil, err
	}
	start := time.Now()
	partial, right, got := 0, false, 0
	for !right && time.Since(start) < giveUp {
		got, right = whole("large/seq_v2")
		if !right && got > 0 {
			partial++
		}
		if right {
			_, _, err := b.lookup("large/seq")
			right = errors.Is(err, os.ErrNotExist)
		}
		time.Sleep(20 * time.Millisecond)
	}
	took := time.Since(start)
	if !right || took > bound {
		fmt.Fprintf(os.Stderr, "large folder: %.1f s from %s; the machine stood still: %s\n", took.Seconds(), start.UTC().Format("15:04:05.000"), stalls.during(start, time.Now()))
	}
	close(stop)
	seen := <-beats
	slowest := time.Duration(0)
	if len(seen) > 0 {
		slowest = slices.Max(seen)
	}
	want := map[string]uint64{}
	for i := range n {
		want[fmt.Sprintf("frame_%05d.exr", i)] = 5
	}
	final["large/seq_v2"] = want
	return map[string]any{"op": "large-folder-rename", "files": n, "right_in_bound": right && took <= bound,
		"listed": got, "a_took_s": start.Sub(asked).Seconds(), "took_s": took.Seconds(), "partial_listings": partial,
		"other_changes": len(seen), "slowest_other_change_s": slowest.Seconds()}, nil
}

// check compares B, after its restart, with the state run left.
func check(addr, export, state string, within time.Duration) (bool, error) {
	data, err := os.ReadFile(state)
	if err != nil {
		return false, err
	}
	var final map[string]map[string]uint64
	if err := json.Unmarshal(data, &final); err != nil {
		return false, err
	}
	b, err := dial(addr, export, true)
	if err != nil {
		return false, err
	}
	wrong, first, start := 0, "", time.Now()
	for dir, files := range final {
		var why string
		for end := start.Add(within); ; time.Sleep(50 * time.Millisecond) {
			why = ""
			got, err := b.list(dir)
			if err != nil {
				why = fmt.Sprintf("%s: %v", dir, err)
			}
			for name, size := range got {
				if want, ok := files[name]; !ok || want != size {
					why = fmt.Sprintf("%s lists %s with %d bytes", dir, name, size)
				}
			}
			if why == "" && len(got) != len(files) {
				why = fmt.Sprintf("%s lists %d names, want %d", dir, len(got), len(files))
			}
			if why == "" || time.Now().After(end) {
				break
			}
		}
		if why != "" {
			wrong++
			if first == "" {
				first = why
			}
		}
	}
	r := map[string]any{"op": "after-restart", "folders": len(final), "wrong": wrong, "io_errors": ioErrors.Load(),
		"right_after_s": time.Since(start).Seconds()}
	if first != "" {
		r["first_failure"] = first
	}
	emit(r)
	return wrong == 0 && ioErrors.Load() == 0, nil
}

// stallLog records when this machine stood still: a goroutine that slept too
// long (no processor), and an fsync that took too long, on the disk that holds
// the servers' databases. A late case is compared with it.
type stallLog struct {
	mu  sync.Mutex
	all []stall
}

type stall struct {
	kind     string
	from, to time.Time
}

const stallMin = 200 * time.Millisecond

var stalls stallLog

func (l *stallLog) add(kind string, from time.Time) {
	if took := time.Since(from); took >= stallMin {
		l.mu.Lock()
		l.all = append(l.all, stall{kind, from, time.Now()})
		l.mu.Unlock()
	}
}

func (l *stallLog) watch(dir string) {
	go func() {
		for {
			at := time.Now()
			time.Sleep(20 * time.Millisecond)
			l.add("processor", at)
		}
	}()
	f, err := os.CreateTemp(dir, ".fsync-probe")
	if err != nil {
		fmt.Fprintln(os.Stderr, "two-client: no fsync probe:", err)
		return
	}
	_ = os.Remove(f.Name())
	go func() {
		for {
			at := time.Now()
			_, _ = f.WriteAt([]byte(at.String()), 0)
			_ = f.Sync()
			l.add("fsync", at)
			time.Sleep(50 * time.Millisecond)
		}
	}()
}

func (l *stallLog) during(from, to time.Time) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := []string{}
	for _, s := range l.all {
		if s.to.After(from) && s.from.Before(to) {
			out = append(out, fmt.Sprintf("%s %s for %.2f s", s.kind, s.from.UTC().Format("15:04:05.000"), s.to.Sub(s.from).Seconds()))
		}
	}
	if len(out) == 0 {
		return "at no time"
	}
	return strings.Join(out, ", ")
}

func (l *stallLog) summary() map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := map[string]any{}
	for _, kind := range []string{"processor", "fsync"} {
		n, longest := 0, 0.0
		for _, s := range l.all {
			if s.kind == kind {
				n, longest = n+1, max(longest, s.to.Sub(s.from).Seconds())
			}
		}
		out[kind], out[kind+"_max_s"] = n, longest
	}
	return out
}

// killDuringMove renames a folder of n files as A and kills B's server (pid)
// while B applies it. check then compares B after its restart.
func killDuringMove(aAddr, aExport, aMount, bAddr, bExport, pidFile string, n int, state string) (bool, error) {
	a, err := dial(aAddr, aExport, false)
	if err != nil {
		return false, err
	}
	b, err := dial(bAddr, bExport, true)
	if err != nil {
		return false, err
	}
	raw, err := os.ReadFile(pidFile)
	if err != nil {
		return false, err
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		return false, err
	}
	p := plain{aMount}
	if err := p.mkdir("kill/seq"); err != nil {
		return false, err
	}
	if err := fill(p, "kill/seq", n); err != nil {
		return false, err
	}
	for end := time.Now().Add(2 * time.Minute); ; time.Sleep(200 * time.Millisecond) {
		if got, err := b.list("kill/seq"); err == nil && len(got) == n {
			break
		}
		if time.Now().After(end) {
			return false, errors.New("setup: B never listed the folder")
		}
	}
	done := make(chan error, 1)
	go func() { done <- (viaNFS{c: a, root: aMount}).rename("kill/seq", "kill/seq_v2") }()
	for end := time.Now().Add(giveUp); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if _, _, err := b.lookup("kill/seq_v2"); err == nil {
			break // B's row of the folder has moved; its files follow
		}
	}
	time.Sleep(100 * time.Millisecond)
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		return false, err
	}
	if err := <-done; err != nil {
		return false, err
	}
	want := map[string]uint64{}
	for i := range n {
		want[fmt.Sprintf("frame_%05d.exr", i)] = 5
	}
	data, err := json.Marshal(map[string]map[string]uint64{"kill": {"seq_v2": 0}, "kill/seq_v2": want})
	if err != nil {
		return false, err
	}
	return true, os.WriteFile(state, data, 0o644)
}

// fill writes n small files into dir.
func fill(p plain, dir string, n int) error {
	var wg sync.WaitGroup
	var failed atomic.Pointer[error]
	for w := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; i < n; i += 32 {
				if err := p.write(fmt.Sprintf("%s/frame_%05d.exr", dir, i), []byte("frame")); err != nil {
					failed.Store(&err)
				}
			}
		}()
	}
	wg.Wait()
	if e := failed.Load(); e != nil {
		return *e
	}
	return nil
}
