//go:build linux || darwin

package nfs

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"syscall"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// rvAttr is GETATTR by a handle: status, size, file number.
func (c *macClient) rvAttr(fh []byte) (uint32, uint64, uint64) {
	st, r := c.call("GETATTR", &struct {
		rpc.Header
		FH []byte
	}{hdr(nfsc.NFSProc3GetAttr), fh})
	if st != stOK {
		return st, 0, 0
	}
	var b [84]byte
	_, _ = io.ReadFull(r, b[:])
	return st, binary.BigEndian.Uint64(b[20:]), binary.BigEndian.Uint64(b[52:])
}

// rvLookup is LOOKUP with the size and the number that the LOOKUP itself says.
func (c *macClient) rvLookup(name string) (uint32, []byte, uint64, uint64) {
	st, r := c.call("LOOKUP "+name, &struct {
		rpc.Header
		Dir  []byte
		Name string
	}{hdr(nfsc.NFSProc3Lookup), c.dir(name), path.Base(name)})
	if st != stOK {
		return st, nil, 0, 0
	}
	fh, _ := xdr.ReadOpaque(r)
	var a nfsc.PostOpAttr
	_ = xdr.Read(r, &a)
	return st, fh, uint64(a.Attr.Size()), a.Attr.Fileid
}

type rvLook struct {
	t      *testing.T
	c      *macClient
	bodies map[string][]byte // what a text is called
	lines  []string
	bad    []string
}

func (l *rvLook) which(b []byte) string {
	for name, body := range l.bodies {
		if bytes.Equal(b, body) {
			return name
		}
	}
	return fmt.Sprintf("OTHER(%d bytes)", len(b))
}

func (l *rvLook) size(n uint64) string {
	for name, body := range l.bodies {
		if uint64(len(body)) == n {
			return name
		}
	}
	return fmt.Sprintf("OTHER(%d)", n)
}

func (l *rvLook) note(format string, args ...any) {
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *rvLook) wrong(format string, args ...any) {
	l.bad = append(l.bad, fmt.Sprintf(format, args...))
	l.note("  WRONG: "+format, args...)
}

// handle asks by a handle that a program had before the rename. want is its number then.
func (l *rvLook) handle(what string, fh []byte, want uint64) {
	st, size, number := l.c.rvAttr(fh)
	rst, body := l.c.readBy(fh)
	l.note("%s: GETATTR %d size %s number %d (before %d); READ %d %s", what, st, l.size(size), number, want, rst, l.which(body))
	if st == stOK && size == 0 {
		l.wrong("%s: GETATTR says size 0", what)
	}
	if st == stOK && want != 0 && number != want {
		l.wrong("%s: GETATTR says number %d, the handle was of %d", what, number, want)
	}
	if rst == stOK && len(body) == 0 {
		l.wrong("%s: READ gives 0 bytes", what)
	}
	if st == stOK && rst == stOK && uint64(len(body)) != size {
		l.wrong("%s: GETATTR says %d bytes, READ gives %d", what, size, len(body))
	}
}

// name asks by a name.
func (l *rvLook) name(name string) {
	st, fh, size, number := l.c.rvLookup(name)
	if st != stOK {
		l.note("LOOKUP %s: %d", name, st)
		return
	}
	l.note("LOOKUP %s: size %s number %d", name, l.size(size), number)
	if size == 0 {
		l.wrong("LOOKUP %s says size 0", name)
	}
	l.handle("  handle of "+name+" from now", fh, number)
}

// list asks the folder with READDIRPLUS.
func (l *rvLook) list(dir string, names ...string) {
	entries, err := l.c.v.ReadDirPlus(dir)
	if err != nil {
		l.note("READDIRPLUS %s: %v", dir, err)
		return
	}
	for _, name := range names {
		found := false
		for _, e := range entries {
			if e.FileName != name {
				continue
			}
			found = true
			l.note("READDIRPLUS %s: %s size %s number %d/%d", dir, name, l.size(uint64(e.Attr.Attr.Size())), e.FileId, e.Attr.Attr.Fileid)
			if e.Attr.Attr.Size() == 0 && e.Attr.Attr.Type == 1 {
				l.wrong("READDIRPLUS says size 0 for %s", name)
			}
			if len(e.Handle.FH) != 0 {
				if st, size, number := l.c.rvAttr(e.Handle.FH); st == stOK && (size != uint64(e.Attr.Attr.Size()) || number != e.Attr.Attr.Fileid) {
					l.wrong("READDIRPLUS says size %d number %d for %s, GETATTR of its handle size %d number %d", e.Attr.Attr.Size(), e.Attr.Attr.Fileid, name, size, number)
				}
			}
		}
		if !found {
			l.note("READDIRPLUS %s: no %s", dir, name)
		}
	}
}

func (l *rvLook) end(what string) {
	l.t.Logf("%s\n%s", what, strings.Join(l.lines, "\n"))
	for _, b := range l.bad {
		l.t.Errorf("%s: %s", what, b)
	}
}

// rvMoment runs rename from → to and looks at both names in the middle of it (before the mirror
// follows), with the handles that programs had before.
func rvMoment(t *testing.T, a *offlineApp, from, to string, bodies map[string][]byte, list bool) {
	t.Helper()
	reader := a.dial()
	reader.end = time.Now() // it asks once
	l := &rvLook{t: t, c: reader, bodies: bodies}
	type held struct {
		name   string
		fh     []byte
		number uint64
	}
	var olds []held
	for _, name := range []string{from, to} {
		if st, fh := a.c.lookup(name); st == stOK {
			_, _, number := a.c.rvAttr(fh)
			olds = append(olds, held{name, fh, number})
		}
	}
	h := a.srv.Handler()
	looked := false
	h.namespace.phase = func(phase, name string) {
		if phase != "publish" || looked {
			return
		}
		looked = true
		if list { // first: a READ can take a row out of the mirror
			l.list(path.Dir(from), path.Base(from), path.Base(to))
		}
		for _, o := range olds {
			want := o.number
			if o.name == to {
				want = 0 // the file of that handle is replaced: another number is right
			}
			l.handle("handle of "+o.name+" from before", o.fh, want)
		}
		l.name(from)
		l.name(to)
	}
	ok := a.c.rename(from, to)
	h.namespace.phase = nil
	if !ok || !looked {
		t.Errorf("rename %v, looked %v: %v", ok, looked, a.c.log)
	}
	l.end("in the middle of the rename " + from + " -> " + to)
	if n := len(a.spool.index.former); n != 0 {
		t.Errorf("%d saves are kept after the rename", n)
	}
}

func rvBodies() (mine, next, theirs []byte) {
	return patternedPayload(3000, 1), patternedPayload(4000, 2), patternedPayload(5000, 3)
}

// The listing beside the stat: READDIRPLUS carries attributes, and a Mac fills its cache
// from them.
func TestRenameListInTheMoment(t *testing.T) {
	for _, kind := range []string{"over a waiting save", "over a file of the server", "to a free name", "a file of the server over a waiting save"} {
		t.Run(kind, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				mine, next, theirs := rvBodies()
				bodies := map[string][]byte{"mine": mine, "next": next, "theirs": theirs}
				a.uploads(false)
				from := "/x.tmp"
				switch kind {
				case "over a waiting save":
					if !a.c.save("/x.tmp", next) || !a.c.save("/x", mine) {
						t.Fatal(a.c.log)
					}
				case "over a file of the server":
					a.uploads(true)
					a.onServer("/x", theirs)
					a.uploads(false)
					if !a.c.save("/x.tmp", next) {
						t.Fatal(a.c.log)
					}
				case "to a free name":
					if !a.c.save("/x.tmp", next) {
						t.Fatal(a.c.log)
					}
				case "a file of the server over a waiting save":
					a.uploads(true)
					a.onServer("/x.tmp", theirs)
					a.uploads(false)
					if !a.c.save("/x", mine) {
						t.Fatal(a.c.log)
					}
				}
				rvMoment(t, a, from, "/x", bodies, true)
				want := next
				if kind == "a file of the server over a waiting save" {
					want = theirs
				}
				if _, body, err := a.c.read("/x"); err != nil || !bytes.Equal(body, want) {
					t.Errorf("after the rename: %d bytes, %v", len(body), err)
				}
			})
		})
	}
}

// A folder with a save in it gets a new name.
func TestRenameFolderInTheMoment(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		mine, next, theirs := rvBodies()
		bodies := map[string][]byte{"mine": mine, "next": next, "theirs": theirs}
		if st := a.c.mkdir("/d1"); st != stOK {
			t.Fatal(st)
		}
		untilTrue(t, "the folder is on the server", func() bool { a.send(); return a.waiting() == 0 })
		a.uploads(false)
		if !a.c.save("/d1/f", next) {
			t.Fatal(a.c.log)
		}
		_, fh := a.c.lookup("/d1/f")
		_, _, number := a.c.rvAttr(fh)
		reader := a.dial()
		reader.end = time.Now()
		l := &rvLook{t: t, c: reader, bodies: bodies}
		h := a.srv.Handler()
		looked := false
		h.namespace.phase = func(phase, name string) {
			if phase != "publish" || looked {
				return
			}
			looked = true
			l.list("/d1", "f")
			l.handle("handle of d1/f from before", fh, number)
			l.name("/d1/f")
		}
		ok := a.c.rename("/d1", "/d2")
		h.namespace.phase = nil
		if !ok || !looked {
			t.Errorf("rename %v, looked %v: %v", ok, looked, a.c.log)
		}
		l.end("in the middle of the rename of the folder")
		if n := len(a.spool.index.former); n != 0 {
			t.Errorf("%d saves are kept after the rename", n)
		}
		_ = os.Stdout
	})
}

// The long moment on a far link: the server is asked for the rename.
func TestRenameWhileTheServerIsAsked(t *testing.T) {
	for _, kind := range []string{"a save over a file of the server moves", "a file of the server over a waiting save"} {
		for _, refused := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, refused=%v", kind, refused), func(t *testing.T) {
				eachEngine(t, func(t *testing.T, a *offlineApp) {
					mine, next, theirs := rvBodies()
					old := patternedPayload(6000, 4)
					bodies := map[string][]byte{"mine": mine, "next": next, "theirs": theirs, "old": old}
					a.onServer("/x.tmp", theirs)
					a.known("x.tmp")
					if kind == "a save over a file of the server moves" {
						a.onServer("/x", old)
						a.known("x")
						a.uploads(false)
						a.saveOver("x.tmp", next)
					} else {
						a.uploads(false)
						if !a.c.save("/x", mine) {
							t.Fatal(a.c.log)
						}
					}
					reader := a.dial()
					reader.end = time.Now()
					l := &rvLook{t: t, c: reader, bodies: bodies}
					asked := 0
					at := func() error {
						if asked++; asked == 1 {
							l.note("former has %d", len(a.spool.index.former))
							l.list("/", "x.tmp", "x")
							l.name("/x.tmp")
							l.name("/x")
						}
						if refused {
							return syscall.EACCES
						}
						return nil
					}
					a.atRename.Store(&at)
					st := a.c.renameStatus("/x.tmp", "/x")
					a.atRename.Store(nil)
					l.end(fmt.Sprintf("while the server is asked (status %d, asked %d)", st, asked))
					if n := len(a.spool.index.former); n != 0 {
						t.Errorf("%d saves are kept after the rename", n)
					}
					after := &rvLook{t: t, c: a.dial(), bodies: bodies}
					after.c.end = time.Now().Add(2 * time.Second)
					after.name("/x.tmp")
					after.name("/x")
					after.list("/", "x.tmp", "x")
					after.end("after the rename")
				})
			})
		}
	}
}

// Changes that come in the middle of the rename.
func TestRenameChangesInTheMoment(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		mine, next, _ := rvBodies()
		a.uploads(false)
		if !a.c.save("/x.tmp", next) || !a.c.save("/x", mine) {
			t.Fatal(a.c.log)
		}
		_, tmp := a.c.lookup("/x.tmp")
		_, x := a.c.lookup("/x")
		w := a.dial()
		w.end = time.Now()
		var got []string
		h := a.srv.Handler()
		looked := false
		h.namespace.phase = func(phase, name string) {
			if phase != "publish" || looked {
				return
			}
			looked = true
			got = append(got, fmt.Sprintf("WRITE by the handle of x.tmp: %d", w.writeOnceAt(tmp, 0, []byte("0123456789"))))
			got = append(got, fmt.Sprintf("WRITE by the handle of x: %d", w.writeOnceAt(x, 0, []byte("abcdefghij"))))
			got = append(got, fmt.Sprintf("REMOVE x.tmp: %d", w.remove("/x.tmp")))
			got = append(got, fmt.Sprintf("REMOVE x: %d", w.remove("/x")))
		}
		ok := a.c.rename("/x.tmp", "/x")
		h.namespace.phase = nil
		time.Sleep(300 * time.Millisecond)
		_, body, err := a.c.read("/x")
		st, _ := a.c.lookup("/x.tmp")
		t.Logf("rename %v; %s; after: x has %d bytes (%q...), %v; LOOKUP x.tmp %d; former %d; %s", ok, strings.Join(got, "; "), len(body), body[:min(12, len(body))], err, st, len(a.spool.index.former), a.rows())
	})
}

// A LOOKUP by the other Unicode spelling of the name goes its own way (lookup_alias.go).
func TestRenameOtherSpellingInTheMoment(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		mine, next, theirs := rvBodies()
		bodies := map[string][]byte{"mine": mine, "next": next, "theirs": theirs}
		a.uploads(false)
		stored, asked := "/caf\u00e9.tmp", "/cafe\u0301.tmp"
		if !a.c.save(stored, next) {
			t.Fatal(a.c.log)
		}
		reader := a.dial()
		reader.end = time.Now()
		l := &rvLook{t: t, c: reader, bodies: bodies}
		before := &rvLook{t: t, c: a.dial(), bodies: bodies}
		before.name(asked)
		before.end("before the rename")
		h := a.srv.Handler()
		looked := false
		h.namespace.phase = func(phase, name string) {
			if phase != "publish" || looked {
				return
			}
			looked = true
			l.name(stored)
			l.name(asked)
		}
		ok := a.c.rename(stored, "/x")
		h.namespace.phase = nil
		if !ok || !looked {
			t.Errorf("rename %v, looked %v: %v", ok, looked, a.c.log)
		}
		l.end("in the middle of the rename")
	})
}

// The state between handler.go:6137 (the write-size mark moves to the new name) and :6150
// (the mirror follows). Until :6137 the mark gives a name its size, also without the rule, and
// the test of the commit looks before :6137.
func TestRenameAfterTheMarkMoved(t *testing.T) {
	for _, kind := range []string{"a save moves", "a file of the server over a waiting save"} {
		t.Run(kind, func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				mine, next, theirs := rvBodies()
				bodies := map[string][]byte{"mine": mine, "next": next, "theirs": theirs}
				if kind == "a save moves" {
					a.uploads(false)
					if !a.c.save("/x.tmp", next) || !a.c.save("/x", mine) {
						t.Fatal(a.c.log)
					}
				} else {
					a.onServer("/x.tmp", theirs)
					a.uploads(false)
					if !a.c.save("/x", mine) {
						t.Fatal(a.c.log)
					}
				}
				_, fh := a.c.lookup("/x.tmp")
				_, _, number := a.c.rvAttr(fh)
				reader := a.dial()
				reader.end = time.Now()
				l := &rvLook{t: t, c: reader, bodies: bodies}
				h := a.srv.Handler()
				looked := false
				h.namespace.phase = func(phase, name string) {
					if phase != "publish" || looked {
						return
					}
					looked = true
					h.moveWriteSize("x.tmp", "x", false) // the rename's own next step
					if kind == "a save moves" {
						l.handle("handle of x.tmp from before", fh, number)
						l.name("/x.tmp")
						// The app's own reader, which EditFile uses too, asks Stat and not Lstat.
						err := h.ReadFile("x.tmp", func(f io.ReaderAt, size int64) error {
							if size != int64(len(next)) {
								l.wrong("ReadFile of x.tmp gets a file of %d bytes", size)
							}
							return nil
						})
						l.note("ReadFile x.tmp: %v", err)
					}
					l.name("/x")
				}
				ok := a.c.rename("/x.tmp", "/x")
				h.namespace.phase = nil
				if !ok || !looked {
					t.Errorf("rename %v, looked %v: %v", ok, looked, a.c.log)
				}
				l.end("after the mark moved")
			})
		})
	}
}
