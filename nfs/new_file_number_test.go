package nfs

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// A program makes a file and keeps it open. It has one number from then on, whatever
// happens to the file: a program that sees another one takes the file for replaced.
// SQLite compares the number of its open database with the number at the name before
// each change, and refuses the change when they differ.

// madeHere is a file that a program made on this Mac and has open.
type madeHere struct {
	*offlineApp
	number uint64
	open   []byte
}

func (a *offlineApp) madeHere(name string, body []byte) *madeHere {
	a.t.Helper()
	if !a.c.save("/"+name, body) {
		a.t.Fatal(a.c.log)
	}
	m := &madeHere{offlineApp: a}
	m.number, m.open = a.c.named("new", name)
	if !syntheticInode(m.number) {
		a.t.Fatalf("the new file has number %x of the server, so this proves nothing", m.number)
	}
	return m
}

// listed is the number of name in READDIR, which has no attributes.
func (c *macClient) listed(name string) uint64 {
	c.t.Helper()
	st, r := c.call("READDIR", &struct {
		rpc.Header
		Dir            []byte
		Cookie, Verify uint64
		Count          uint32
	}{hdr(16), c.dir("/" + name), 0, 0, 64 << 10})
	if st != stOK {
		c.t.Fatalf("READDIR: %d", st)
	}
	word := func() (n uint32) {
		if err := binary.Read(r, binary.BigEndian, &n); err != nil {
			c.t.Fatal(err)
		}
		return n
	}
	if word() != 0 {
		_, _ = io.CopyN(io.Discard, r, 84)
	}
	_, _ = io.CopyN(io.Discard, r, 8)
	for word() != 0 {
		var number uint64
		if err := binary.Read(r, binary.BigEndian, &number); err != nil {
			c.t.Fatal(err)
		}
		at, err := xdr.ReadOpaque(r)
		if err != nil {
			c.t.Fatal(err)
		}
		_, _ = io.CopyN(io.Discard, r, int64(-len(at)&3)) // to the next word
		if _, _ = io.CopyN(io.Discard, r, 8); string(at) == name {
			return number
		}
	}
	c.t.Errorf("%s is not in the list", name)
	return 0
}

// is checks the number by the open file, by the name, and in both listings. write: also
// in the answers to a WRITE and a COMMIT.
func (m *madeHere) is(when, name string, write bool) {
	m.t.Helper()
	for call, got := range m.c.numbers(m.open, write) {
		if got != m.number {
			m.t.Errorf("%s: %s through the open file says %x, it was opened as %x", when, call, got, m.number)
		}
	}
	number, fh := m.c.named(when, name)
	if number != m.number || !bytes.Equal(fh, m.open) {
		m.t.Errorf("%s: the name has number %x, the open file %x; the same handle: %v", when, number, m.number, bytes.Equal(fh, m.open))
	}
	if number = m.c.listed(name); number != m.number {
		m.t.Errorf("%s: READDIR has number %x, the open file %x", when, number, m.number)
	}
}

// rowIs checks that the app's row has the server's number, or not: else a step proves
// nothing.
func (m *madeHere) rowIs(when, name string, server bool) {
	m.t.Helper()
	if row := m.store.LookupByPath(name); row == nil || syntheticInode(row.Inode) == server {
		m.t.Fatalf("%s: the row is %+v, so this proves nothing", when, row)
	}
}

// renamedThere is a teammate's rename: the folder read brings the new name, and the old
// one goes.
func (m *madeHere) renamedThere(from, to string) {
	m.t.Helper()
	row := m.store.LookupByPath(from)
	if m.cl != nil {
		m.cl.mu.Lock()
		ino, _ := m.cl.resolveInoLocked(from)
		delete(m.cl.children[1], from)
		m.cl.children[1][to] = ino
		m.cl.mu.Unlock()
	} else if err := mountRename(filepath.Join(m.nas, from), filepath.Join(m.nas, to)); err != nil {
		m.t.Fatal(err)
	}
	if err := m.store.Insert(metadata.MakeEntry(to, false, row.Size, row.Mtime, row.Inode)); err != nil {
		m.t.Fatal(err)
	}
	m.store.DeleteFromCache(from)
	if err := m.store.Delete(from); err != nil {
		m.t.Fatal(err)
	}
}

func eachStoppable(t *testing.T, run func(t *testing.T, a *offlineApp)) {
	t.Run("fuse", func(t *testing.T) { run(t, startStoppableApp(t, false)) })
	t.Run("direct", func(t *testing.T) { run(t, startStoppableApp(t, true)) })
}

func TestANewFileKeepsItsNumberInEveryState(t *testing.T) {
	eachStoppable(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(9000, 1)
		a.uploads(false)
		m := a.madeHere("new.db", body)
		m.is("not uploaded", "new.db", false)

		_, seen := a.atStep("new.db", "naming", func() { time.Sleep(20 * time.Millisecond) })
		a.uploads(true)
		a.send()
		a.untilStep(seen)
		m.is("its upload is at work", "new.db", false)

		a.ends(map[string][]byte{"new.db": body})
		a.neverAgain("new.db")
		m.rowIs("uploaded", "new.db", false)
		m.is("uploaded", "new.db", false)
		a.known("new.db")
		m.rowIs("the folder is read", "new.db", true)
		m.is("uploaded and the folder is read", "new.db", true)

		for i, size := range []int{8000, 7000} { // each puts another file on the server
			body = patternedPayload(size, byte(i+2))
			_, before := a.serverFile("new.db")
			a.uploads(false)
			a.saveOver("new.db", body)
			m.is("saved again", "new.db", false)
			a.uploads(true)
			a.ends(map[string][]byte{"new.db": body})
			a.neverAgain("new.db")
			if _, now := a.serverFile("new.db"); now == before {
				t.Fatal("the save made no other file on the server, so this proves nothing")
			}
			m.is("saved again and uploaded", "new.db", false)
			a.known("new.db")
			m.is("saved again, uploaded and the folder is read", "new.db", true)
		}

		a.move("new.db", "mine.db")
		m.is("renamed here", "mine.db", true)
		m.renamedThere("mine.db", "theirs.db")
		m.is("renamed by a teammate", "theirs.db", true)

		a.stopAndStart(theStop{kept: true})
		m.is("after a crash, with the mount kept", "theirs.db", true)

		row := *a.store.LookupByPath("theirs.db")
		row.Mtime = row.Mtime.Add(time.Minute) // a teammate wrote into it
		if err := a.store.Insert(&row); err != nil {
			t.Fatal(err)
		}
		m.is("changed by a teammate", "theirs.db", true)

		a.offline()
		number, fh := a.c.named("offline", "theirs.db")
		if attr, err := a.c.v.GetAttr(m.open); err != nil || attr.Fileid != m.number || number != m.number || !bytes.Equal(fh, m.open) || a.c.listed("theirs.db") != m.number {
			t.Errorf("offline: the name has %x, the open file %+v, %v; it was opened as %x", number, attr, err, m.number)
		}
		a.online()
	})
}

// The app dies when the upload is in the database, and before the first look after it.
// The mount stays, and the program goes on.
func TestANewFileKeepsItsNumberOverACrash(t *testing.T) {
	for what, uploads := range map[string]bool{"before its upload": false, "after its upload": true} {
		t.Run(what, func(t *testing.T) {
			eachStoppable(t, func(t *testing.T, a *offlineApp) {
				body := patternedPayload(9000, 1)
				a.uploads(false)
				m := a.madeHere("new.db", body)
				if uploads {
					a.uploads(true)
					a.ends(map[string][]byte{"new.db": body})
				}
				a.stopAndStart(theStop{kept: true})
				m.is("after the crash", "new.db", false)
				a.uploads(true)
				a.ends(map[string][]byte{"new.db": body})
				a.known("new.db")
				m.is("then uploaded, and the folder is read", "new.db", true)
			})
		})
	}
}

// Another file at the name of a file that was made here never has its number, and the
// open one keeps its own or is gone.
func TestAnotherFileAtTheNameOfANewOne(t *testing.T) {
	body, next := patternedPayload(9000, 1), patternedPayload(5000, 5)
	for what, replace := range map[string]func(a *offlineApp){
		"a save by rename": func(a *offlineApp) { a.saveByRename("new.db", next) },
		"removed and made again": func(a *offlineApp) {
			if st := a.c.remove("/new.db"); st != stOK || !a.c.save("/new.db", next) {
				a.t.Fatal(a.c.log)
			}
		},
		"a teammate's save by rename": func(a *offlineApp) {
			a.teammate("new.db", next)
			_, inode := a.serverFile("new.db")
			if err := a.store.Insert(metadata.MakeEntry("new.db", false, int64(len(next)), time.Now(), inode)); err != nil {
				a.t.Fatal(err)
			}
		},
	} {
		t.Run(what, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				m := a.madeHere("new.db", body)
				a.ends(map[string][]byte{"new.db": body})
				a.known("new.db")
				a.neverAgain("new.db")
				replace(a)
				check := func(when string) {
					t.Helper()
					if now, fh := a.c.named(when, "new.db"); now == m.number || bytes.Equal(fh, m.open) || a.c.listed("new.db") == m.number {
						t.Errorf("%s: the other file has the number %x of the one that is open", when, now)
					}
					if attr, err := a.c.v.GetAttr(m.open); err == nil && attr.Fileid == m.number && attr.Filesize != uint64(len(body)) {
						t.Errorf("%s: the open file answers with the other one, under its own number", when)
					}
				}
				check("at once")
				a.ends(map[string][]byte{"new.db": next})
				a.known("new.db")
				check("uploaded")
			})
		})
	}
}

// readBy reads the start of a file through a handle that a program holds.
func (c *macClient) readBy(fh []byte) (st uint32, body []byte) {
	c.t.Helper()
	st, r := c.call("READ by the open file", &struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{hdr(6), fh, 0, 256 << 10})
	if st != stOK {
		return st, nil
	}
	var attr nfsc.PostOpAttr
	var countAndEOF [2]uint32
	if err := errors.Join(xdr.Read(r, &attr), xdr.Read(r, &countAndEOF)); err != nil {
		c.t.Fatal(err)
	}
	body, err := xdr.ReadOpaque(r)
	if err != nil {
		c.t.Fatal(err)
	}
	return st, body
}

// A program has a file open. The file is renamed, another one is made at its first name,
// and then a teammate replaces or deletes the renamed one. The program reads its own
// bytes, or the file that took its name, or it hears that the file is gone. The other
// file at the first name has nothing to do with it.
func TestAnOpenFileNeverReadsTheOneAtItsFirstName(t *testing.T) {
	body, other, theirs := patternedPayload(5000, 1), patternedPayload(6100, 3), patternedPayload(7300, 7)
	for _, opened := range []string{"when it was made", "after the rename"} {
		for what, change := range map[string]func(a *offlineApp){
			"a teammate replaces it": func(a *offlineApp) {
				a.teammate("out_old.mov", theirs)
				_, inode := a.serverFile("out_old.mov")
				if err := a.store.Insert(metadata.MakeEntry("out_old.mov", false, int64(len(theirs)), time.Now(), inode)); err != nil {
					a.t.Fatal(err)
				}
			},
			"a teammate deletes it": func(a *offlineApp) {
				if a.cl != nil {
					a.cl.mu.Lock()
					delete(a.cl.children[1], "out_old.mov")
					a.cl.mu.Unlock()
				} else if err := os.Remove(filepath.Join(a.nas, "out_old.mov")); err != nil {
					a.t.Fatal(err)
				}
				a.store.DeleteFromCache("out_old.mov")
				if err := a.store.Delete("out_old.mov"); err != nil {
					a.t.Fatal(err)
				}
			},
		} {
			t.Run("opened "+opened+"/"+what, func(t *testing.T) {
				askingApps(t, func(t *testing.T, a *offlineApp) {
					open := a.madeHere("out.mov", body).open
					a.ends(map[string][]byte{"out.mov": body})
					a.known("out.mov")
					if !a.c.rename("/out.mov", "/out_old.mov") {
						t.Fatal(a.c.log)
					}
					if opened == "after the rename" {
						_, open = a.c.named("renamed", "out_old.mov")
					}
					if !a.c.save("/out.mov", other) {
						t.Fatal(a.c.log)
					}
					a.ends(map[string][]byte{"out.mov": other, "out_old.mov": body})
					a.known("out.mov")
					if st, got := a.c.readBy(open); st != stOK || !bytes.Equal(got, body) {
						t.Fatalf("before the teammate the open file gives status %d and %d bytes, want its own %d", st, len(got), len(body))
					}
					change(a)
					st, got := a.c.readBy(open)
					if st == stOK && !bytes.Equal(got, body) && !bytes.Equal(got, theirs) {
						t.Errorf("the open file gives %d bytes of another file (the one at its first name: %v)", len(got), bytes.Equal(got, other))
					}
				})
			})
		}
	}
}
