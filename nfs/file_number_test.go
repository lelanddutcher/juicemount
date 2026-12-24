package nfs

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
)

// An NFS client that sees another file number for a handle takes the file for
// replaced: each call on the open file is then "stale file handle".

// numberIn reads the file number in the attributes of an answer. before is what
// stands in front of them: nothing (READ) or the attributes before the change.
func (c *macClient) numberIn(what string, r io.Reader, before bool) uint64 {
	c.t.Helper()
	word := func() (n uint32) {
		if err := binary.Read(r, binary.BigEndian, &n); err != nil {
			c.t.Fatalf("%s: %v", what, err)
		}
		return n
	}
	if before && word() != 0 {
		_, _ = io.CopyN(io.Discard, r, 24)
	}
	if word() == 0 {
		c.t.Fatalf("%s: no attributes in the answer", what)
	}
	var attr nfsc.Fattr
	if err := binary.Read(r, binary.BigEndian, &attr); err != nil {
		c.t.Fatalf("%s: %v", what, err)
	}
	return attr.Fileid
}

// numbers asks for the file of fh in each way that a program's calls do, and returns
// the numbers in the answers. write is false where the engine cannot change a file.
func (c *macClient) numbers(fh []byte, write bool) map[string]uint64 {
	c.t.Helper()
	out := map[string]uint64{}
	attr, err := c.v.GetAttr(fh)
	if err != nil {
		c.t.Fatal(err)
	}
	out["GETATTR"] = attr.Fileid
	ask := func(what string, args any, before bool) {
		st, r := c.call(what, args)
		if st != stOK {
			c.t.Fatalf("%s: %d", what, st)
		}
		out[what] = c.numberIn(what, r, before)
	}
	ask("READ", &struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{hdr(nfsc.NFSProc3Read), fh, 0, 100}, false)
	ask("ACCESS", &struct {
		rpc.Header
		FH     []byte
		Access uint32
	}{hdr(nfsc.NFSProc3Access), fh, 63}, false)
	if write {
		ask("WRITE", writeCallAt(fh, 0, oneLine), true)
		ask("COMMIT", &struct {
			rpc.Header
			FH     []byte
			Offset uint64
			Count  uint32
		}{hdr(nfsc.NFSProc3Commit), fh, 0, 0}, true)
	}
	return out
}

// named returns the number and the handle that a look at the name gives, and checks
// that the folder listing has the same.
func (c *macClient) named(when, name string) (number uint64, fh []byte) {
	c.t.Helper()
	st, fh := c.lookup("/" + name)
	if st != stOK {
		c.t.Fatalf("%s: LOOKUP %s: %d", when, name, st)
	}
	attr, err := c.v.GetAttr(fh)
	if err != nil {
		c.t.Fatal(err)
	}
	entries, err := c.v.ReadDirPlus("/")
	if err != nil {
		c.t.Fatal(err)
	}
	for _, e := range entries {
		if e.FileName != name {
			continue
		}
		if e.FileId != attr.Fileid || e.Attr.Attr.Fileid != attr.Fileid || !bytes.Equal(e.Handle.FH, fh) {
			c.t.Errorf("%s: the listing of %s has %d and %d, GETATTR %d; the same handle: %v",
				when, name, e.FileId, e.Attr.Attr.Fileid, attr.Fileid, bytes.Equal(e.Handle.FH, fh))
		}
		return attr.Fileid, fh
	}
	c.t.Errorf("%s: %s is not listed", when, name)
	return attr.Fileid, fh
}

// neverAgain keeps the number of the server's file from being given to another one.
// JuiceFS does not do that; some file systems of a test folder do.
func (a *offlineApp) neverAgain(name string) {
	if a.cl != nil {
		return
	}
	f, err := os.Open(filepath.Join(a.nas, name))
	if err != nil {
		a.t.Fatal(err)
	}
	a.t.Cleanup(func() { f.Close() })
}

func TestOpenFileKeepsItsNumberOverSavesInPlace(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x.txt", patternedPayload(9000, 1))
		a.known("x.txt")
		a.neverAgain("x.txt")
		number, open := a.c.named("before", "x.txt")
		check := func(when string, write bool) {
			t.Helper()
			for call, got := range a.c.numbers(open, write) {
				if got != number {
					t.Errorf("%s: %s says number %d, the file was opened as %d", when, call, got, number)
				}
			}
			if now, fh := a.c.named(when, "x.txt"); now != number || !bytes.Equal(fh, open) {
				t.Errorf("%s: the name has number %d, want %d; the same handle: %v", when, now, number, bytes.Equal(fh, open))
			}
		}
		for i, when := range []string{"first save", "second save"} {
			body := patternedPayload(8000+i, byte(i+2))
			a.uploads(false)
			a.saveOver("x.txt", body)
			check(when+" waits", false)
			a.uploads(true)
			a.ends(map[string][]byte{"x.txt": body})
			a.neverAgain("x.txt")
			check(when+" is uploaded", false)
			a.known("x.txt") // the folder is read again
			if row := a.store.LookupByPath("x.txt"); row.Inode == number {
				t.Fatalf("%s: the row has number %d as before, so this proves nothing", when, row.Inode)
			}
			check(when+" is uploaded and the folder is read", a.cl == nil)
		}
	})
}

// A new file has a number of this Mac until the upload. The program that made it
// keeps the file open, and later the name has the server's number.
func TestNewFileKeepsTheNumberOfItsHandle(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.uploads(false)
		if !a.c.save("/new.txt", patternedPayload(9000, 1)) {
			t.Fatal(strings.Join(a.c.log, "\n"))
		}
		number, open := a.c.named("before", "new.txt")
		a.uploads(true)
		a.ends(map[string][]byte{"new.txt": patternedPayload(9000, 1)})
		a.known("new.txt")
		if now, _ := a.c.named("after", "new.txt"); now == number || !syntheticInode(number) {
			t.Fatalf("number %d, before %d: this proves nothing", now, number)
		}
		for call, got := range a.c.numbers(open, a.cl == nil) {
			if got != number {
				t.Errorf("%s says number %d, the file was opened as %d", call, got, number)
			}
		}
	})
}

// Another file at the name never answers with the number of the open one.
func TestAnotherFileHasAnotherNumber(t *testing.T) {
	for what, replace := range map[string]func(a *offlineApp){
		"a save by rename": func(a *offlineApp) {
			a.saveByRename("x.txt", patternedPayload(5000, 5))
			a.ends(map[string][]byte{"x.txt": patternedPayload(5000, 5)})
			a.known("x.txt")
		},
		"a teammate's file": func(a *offlineApp) {
			row := *a.store.LookupByPath("x.txt")
			row.Inode += 1000
			if err := a.store.Insert(&row); err != nil {
				a.t.Fatal(err)
			}
		},
	} {
		t.Run(what, func(t *testing.T) {
			a := startOfflineApp(t)
			a.onServer("/x.txt", patternedPayload(9000, 1))
			a.known("x.txt")
			a.neverAgain("x.txt")
			a.saveOver("x.txt", patternedPayload(8000, 2)) // so that the name has its former number
			a.ends(map[string][]byte{"x.txt": patternedPayload(8000, 2)})
			a.known("x.txt")
			a.neverAgain("x.txt")
			number, open := a.c.named("before", "x.txt")
			replace(a)
			if now, fh := a.c.named("after", "x.txt"); now == number || bytes.Equal(fh, open) {
				t.Errorf("the new file has number %d, the one before had %d", now, number)
			}
			if attr, err := a.c.v.GetAttr(open); err == nil && attr.Fileid == number {
				t.Errorf("the old handle leads to the new file under the old number %d", number)
			}
		})
	}
}

// A save by rename waits, and a folder read brings back the row of the file that it
// replaces. The listing has the number of the save all the same, as GETATTR has.
func TestListedNumberOfASaveWhoseRowIsTheReplacedFile(t *testing.T) {
	a := startOfflineApp(t)
	a.onServer("/x.txt", patternedPayload(9000, 1))
	a.known("x.txt")
	replaced := a.store.LookupByPath("x.txt").Inode
	a.uploads(false)
	a.saveByRename("x.txt", patternedPayload(5000, 5))
	number, _ := a.c.named("before", "x.txt")
	read := *a.store.LookupByPath("x.txt")
	read.Inode = replaced
	if err := a.store.Insert(&read); err != nil {
		t.Fatal(err)
	}
	if row := a.store.LookupByPath("x.txt"); row.Inode == number {
		t.Fatal("the row is the save's, so this proves nothing")
	}
	if now, _ := a.c.named("after a folder read", "x.txt"); now != number {
		t.Errorf("the save has number %d, before %d", now, number)
	}
}

// A Mac sends many WRITEs of a save at once. Those to a save that is open here do not
// wait for each other's turn at the name, also through a handle from before an upload:
// one that is refused comes again only after 5 s.
func TestWritesThroughAFormerNumberDoNotCollide(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x.txt", patternedPayload(9000, 1))
		a.known("x.txt")
		a.neverAgain("x.txt")
		_, fh := a.c.lookup("/x.txt")
		for i := range byte(3) { // the first number leads past two others
			before := patternedPayload(8000+int(i), 10+i)
			a.saveOver("x.txt", before)
			a.ends(map[string][]byte{"x.txt": before})
			a.known("x.txt")
			a.neverAgain("x.txt")
		}
		body := patternedPayload(4<<20, 3)
		if !a.c.cut(fh) {
			t.Fatal(a.c.log)
		}
		const part = 64 << 10
		answers := make(chan uint32, len(body)/part)
		clients := make([]*macClient, 8)
		for i := range clients {
			clients[i] = a.dial()
		}
		for i, c := range clients {
			go func() {
				for off := i * part; off < len(body); off += len(clients) * part {
					r, err := c.v.Call(writeCallAt(fh, uint64(off), body[off:off+part]))
					st := uint32(1 << 31)
					if err == nil {
						_ = binary.Read(r, binary.BigEndian, &st)
					}
					answers <- st
				}
			}()
		}
		refused := map[uint32]int{}
		for range cap(answers) {
			if st := <-answers; st != stOK {
				refused[st]++
			}
		}
		if len(refused) != 0 {
			t.Errorf("answers other than OK, by status: %v", refused)
			return
		}
		a.c.commit(fh)
		a.ends(map[string][]byte{"x.txt": body})
	})
}
