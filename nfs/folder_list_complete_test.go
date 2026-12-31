package nfs

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"net"
	"sort"
	"strings"
	"testing"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// A folder list is read in pages. While it is read, other programs make and
// delete files in the folder and list it too. Each name that was there before
// the list began and is still there after it ended must be in it exactly once:
// a backup or sync program takes a missing name for a deleted file.
//
// The tests talk to the real server over TCP, with pages small enough to need
// several of them.

// listWire is one connection to the server under test.
type listWire struct {
	t testing.TB
	c net.Conn
}

func dialList(t testing.TB, address string) *listWire {
	t.Helper()
	c, err := net.DialTimeout("tcp", address, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return &listWire{t, c}
}

type listedName struct {
	name   string
	cookie uint64
}

type listPage struct {
	status   uint32
	verifier uint64
	names    []listedName
	eof      bool
}

// page asks for the names after cookie, with READDIR or READDIRPLUS.
func (w *listWire) page(plus bool, handle []byte, cookie, verifier uint64, count uint32) listPage {
	w.t.Helper()
	proc, args := nfslib.NFSProcedureReadDir, any(struct {
		Handle           []byte
		Cookie, Verifier uint64
		Count            uint32
	}{handle, cookie, verifier, count})
	if plus {
		proc, args = nfslib.NFSProcedureReadDirPlus, struct {
			Handle             []byte
			Cookie, Verifier   uint64
			DirCount, MaxCount uint32
		}{handle, cookie, verifier, count, count}
	}
	var call bytes.Buffer
	_ = binary.Write(&call, binary.BigEndian, []uint32{7, 0, 2, 100003, 3, uint32(proc), 0, 0, 0, 0})
	if err := xdr.Write(&call, args); err != nil {
		w.t.Fatal(err)
	}
	record := binary.BigEndian.AppendUint32(nil, uint32(call.Len())|1<<31)
	_ = w.c.SetDeadline(time.Now().Add(20 * time.Second))
	if _, err := w.c.Write(append(record, call.Bytes()...)); err != nil {
		w.t.Fatal(err)
	}
	head := make([]byte, 4)
	if _, err := io.ReadFull(w.c, head); err != nil {
		w.t.Fatal(err)
	}
	body := make([]byte, binary.BigEndian.Uint32(head)&^(1<<31))
	if _, err := io.ReadFull(w.c, body); err != nil {
		w.t.Fatal(err)
	}
	return decodeListPage(body[24:], plus)
}

func decodeListPage(b []byte, plus bool) (p listPage) {
	u32 := func() uint32 { v := binary.BigEndian.Uint32(b); b = b[4:]; return v }
	u64 := func() uint64 { v := binary.BigEndian.Uint64(b); b = b[8:]; return v }
	opaque := func() string {
		n := u32()
		s := string(b[:n])
		b = b[(n+3)&^3:]
		return s
	}
	if p.status = u32(); p.status != 0 {
		return p
	}
	if u32() == 1 {
		b = b[84:]
	}
	p.verifier = u64()
	for u32() == 1 {
		_ = u64() // file number
		e := listedName{name: opaque()}
		e.cookie = u64()
		if plus {
			if u32() == 1 {
				b = b[84:]
			}
			if u32() == 1 {
				_ = opaque()
			}
		}
		p.names = append(p.names, e)
	}
	p.eof = u32() == 1
	return p
}

// How a client's requests carry the verifier of the folder.
const (
	ownVerifier    = "own"    // the one of this program's last page
	sharedVerifier = "shared" // macOS: one for each folder, from the last page of any program
	zeroVerifier   = "zero"   // Linux, after a refusal
)

// lister is a program that reads one folder list, page by page.
type lister struct {
	w        *listWire
	handle   []byte
	plus     bool
	count    uint32
	mode     string
	shared   *uint64
	cookie   uint64
	verifier uint64
	seen     []listedName
	eof      bool
	status   uint32
}

// next reads one page. A refused page ends the list, as on macOS, where the
// program is told that the list is whole.
func (l *lister) next() bool {
	v := l.verifier
	switch {
	case l.cookie == 0, l.mode == zeroVerifier:
		v = 0
	case l.mode == sharedVerifier:
		v = *l.shared
	}
	p := l.w.page(l.plus, l.handle, l.cookie, v, l.count)
	if l.status = p.status; p.status != 0 {
		return false
	}
	l.verifier, l.eof = p.verifier, p.eof
	if l.shared != nil {
		*l.shared = p.verifier
	}
	for _, e := range p.names {
		l.seen = append(l.seen, e)
		l.cookie = e.cookie
	}
	if len(p.names) == 0 && !p.eof {
		l.w.t.Fatal("a page without names that is not the last one: the client would ask for ever")
	}
	return !p.eof
}

func (l *lister) all() {
	for i := 0; l.next(); i++ {
		if i > 100_000 {
			l.w.t.Fatal("the list does not end")
		}
	}
}

// faults says what is wrong with the list, given the names that stayed.
func (l *lister) faults(stay []string) (missed, doubled []string) {
	n, cookies := map[string]int{}, map[uint64]string{}
	for _, e := range l.seen {
		n[e.name]++
		if other, ok := cookies[e.cookie]; ok && other != e.name {
			doubled = append(doubled, fmt.Sprintf("cookie %#x of %s and %s", e.cookie, other, e.name))
		}
		cookies[e.cookie] = e.name
	}
	for name, times := range n {
		if times > 1 {
			doubled = append(doubled, name)
		}
	}
	for _, name := range stay {
		if n[name] == 0 {
			missed = append(missed, name)
		}
	}
	sort.Strings(doubled)
	return missed, doubled
}

// listedFolder is a server with one folder that holds names.
type listedFolder struct {
	t       testing.TB
	store   *metadata.Store
	jfs     *juiceFS
	address string
	handle  []byte
	inode   uint64
}

func newListedFolder(t *testing.T, names ...string) *listedFolder {
	t.Helper()
	jfs, store, _ := newDirRefreshHarness(t)
	f := &listedFolder{t: t, store: store, jfs: jfs, inode: 5000}
	entries := []*metadata.Entry{metadata.MakeEntry("d", true, 0, time.Unix(1700000000, 0), 4000)}
	for _, name := range names {
		entries = append(entries, f.entry(name))
	}
	if err := store.BulkInsert(entries, 1000); err != nil {
		t.Fatal(err)
	}
	f.handle = jfs.handler.ToHandle(jfs, []string{"d"})
	f.address = bindingRPCAddress(t, jfs.handler)
	return f
}

func (f *listedFolder) entry(name string) *metadata.Entry {
	f.inode++
	return metadata.MakeEntry("d/"+name, false, 1, time.Unix(1700000000, 0), f.inode)
}

func (f *listedFolder) add(name string) {
	if err := f.store.Insert(f.entry(name)); err != nil {
		f.t.Error(err)
	}
}

func (f *listedFolder) remove(name string) {
	if err := f.store.Delete("d/" + name); err != nil {
		f.t.Error(err)
	}
}

func (f *listedFolder) program(plus bool, mode string, shared *uint64) *lister {
	count := uint32(1024)
	if plus {
		count = 4096
	}
	return &lister{w: dialList(f.t, f.address), handle: f.handle, plus: plus, count: count, mode: mode, shared: shared}
}

func numbered(format string, n int) (names []string) {
	for i := range n {
		names = append(names, fmt.Sprintf(format, i))
	}
	return names
}

func eachKindOfList(t *testing.T, run func(t *testing.T, plus bool, mode string)) {
	for _, plus := range []bool{false, true} {
		for _, mode := range []string{ownVerifier, sharedVerifier, zeroVerifier} {
			name := map[bool]string{false: "READDIR", true: "READDIRPLUS"}[plus] + "/" + mode
			t.Run(name, func(t *testing.T) { run(t, plus, mode) })
		}
	}
}

// Program A has read one page. A file on that page goes away and another one
// comes before it, and program B lists the folder. A reads on.
func TestAFolderListMissesNoFileWhileOthersWorkInIt(t *testing.T) {
	stay := numbered("f%03d.mov", 100)
	for _, change := range []string{"removed", "added", "both"} {
		t.Run(change, func(t *testing.T) {
			eachKindOfList(t, func(t *testing.T, plus bool, mode string) {
				f := newListedFolder(t, append([]string{"a-gone-1", "a-gone-2"}, stay...)...)
				var shared uint64
				a, b := f.program(plus, mode, &shared), f.program(plus, mode, &shared)
				if !a.next() {
					t.Fatal("the folder fits in one page: the test shows nothing")
				}
				if change != "added" {
					f.remove("a-gone-1")
					f.remove("a-gone-2")
				}
				if change != "removed" {
					f.add("b-new-1")
					f.add("b-new-2")
					f.add("b-new-3")
				}
				b.all()
				a.all()
				for who, l := range map[string]*lister{"A": a, "B": b} {
					if missed, doubled := l.faults(stay); l.status != 0 || len(missed)+len(doubled) > 0 {
						t.Errorf("program %s: status %d, misses %v, has twice %v", who, l.status, missed, doubled)
					}
				}
			})
		})
	}
}

// Many programs at random. Runs on a fixed seed.
func TestAFolderListMissesNoFileAtRandom(t *testing.T) {
	stay := numbered("f%03d.db", 120)
	eachKindOfList(t, func(t *testing.T, plus bool, mode string) {
		f := newListedFolder(t, stay...)
		r := rand.New(rand.NewSource(1))
		var shared uint64
		programs, there := make([]*lister, 4), map[string]bool{}
		lists, bad := 0, 0
		for range 3000 {
			name := fmt.Sprintf("f%03d.db-journal", r.Intn(120))
			if r.Intn(3) == 0 {
				name = "._" + name
			}
			switch k := r.Intn(6); {
			case k < 2 && !there[name]:
				f.add(name)
				there[name] = true
			case k < 2:
				f.remove(name)
				delete(there, name)
			default:
				i := r.Intn(len(programs))
				if programs[i] == nil {
					programs[i] = f.program(plus, mode, &shared)
				}
				if l := programs[i]; !l.next() {
					lists++
					if missed, doubled := l.faults(stay); l.status != 0 || len(missed)+len(doubled) > 0 {
						if bad++; bad < 4 {
							t.Errorf("status %d, misses %v, has twice %v", l.status, missed, doubled)
						}
					}
					programs[i] = &lister{w: l.w, handle: l.handle, plus: plus, count: l.count, mode: mode, shared: &shared}
				}
			}
		}
		t.Logf("%d of %d lists are wrong", bad, lists)
		if lists < 50 {
			t.Fatalf("only %d lists", lists)
		}
	})
}

// The order in a list: each "._name" directly before its "name".
func TestAFolderListKeepsItsOrder(t *testing.T) {
	f := newListedFolder(t, "b.mov", "._b.mov", "a.mov", "._a.mov", "c.mov", "._alone")
	l := f.program(false, ownVerifier, nil)
	l.all()
	var got []string
	for _, e := range l.seen {
		got = append(got, e.name)
	}
	if want := ". .. ._a.mov a.mov ._alone ._b.mov b.mov c.mov"; strings.Join(got, " ") != want {
		t.Fatalf("order %q, want %q", strings.Join(got, " "), want)
	}
}
