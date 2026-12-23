//go:build linux || darwin || windows

package voltrash

import (
	"context"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
)

// vol is a throwaway JuiceFS volume with a client that plays a user. Nothing
// is ever written to its bucket: file contents are the slice records.
type vol struct {
	t   *testing.T
	url string
	m   meta.Meta
	ctx meta.Context
	v   *Mover
}

// closeVol ends the clients of the volume that newVol made last. No test here
// runs in parallel: they share one database.
var closeVol = func() {}

// newVol needs JM_TEST_TRASH_REDIS, a disposable Redis database of its own:
// every test FLUSHes it.
func newVol(t *testing.T) *vol {
	t.Helper()
	url := os.Getenv("JM_TEST_TRASH_REDIS")
	if url == "" {
		t.Skip("set JM_TEST_TRASH_REDIS to a disposable Redis database of its own (it is flushed)")
	}
	// A JuiceFS client that finds its volume gone ends the process, so the
	// clients of the test's last volume must not see the flush.
	closeVol()
	view, err := OpenView(url)
	if err != nil {
		t.Fatal(err)
	}
	if err := view.rdb.FlushDB(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	view.Close()
	conf := meta.DefaultConf()
	conf.NoBGJob, conf.MaxDeletes = true, 0
	m := meta.NewClient(url, conf)
	if err := m.Init(&meta.Format{Name: "trash", UUID: "00000000-0000-4000-8000-000000000001", Storage: "file",
		Bucket: t.TempDir() + "/", BlockSize: 4096, TrashDays: 7, DirStats: true}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Load(true); err != nil {
		t.Fatal(err)
	}
	if err := m.NewSession(false); err != nil {
		t.Fatal(err)
	}
	v, err := OpenMover(url)
	if err != nil {
		t.Fatal(err)
	}
	closeVol = sync.OnceFunc(func() { v.Close(); m.CloseSession(); m.Shutdown() })
	t.Cleanup(closeVol)
	return &vol{t: t, url: url, m: m, ctx: meta.Background(), v: v}
}

func (w *vol) ok(st syscall.Errno, what string) {
	w.t.Helper()
	if st != 0 {
		w.t.Fatalf("%s: %v", what, st)
	}
}

func (w *vol) at(p string) (meta.Ino, meta.Attr, bool) {
	w.t.Helper()
	ino, attr := meta.RootInode, meta.Attr{Typ: meta.TypeDirectory}
	for _, c := range strings.FieldsFunc(p, func(r rune) bool { return r == '/' }) {
		var next meta.Ino
		st := w.m.Lookup(w.ctx, ino, c, &next, &attr, false)
		if st == syscall.ENOENT {
			return 0, attr, false
		}
		w.ok(st, "lookup "+p)
		ino = next
	}
	return ino, attr, true
}

func (w *vol) dir(p string) meta.Ino {
	w.t.Helper()
	ino := meta.RootInode
	at := ""
	for _, c := range strings.FieldsFunc(p, func(r rune) bool { return r == '/' }) {
		at += "/" + c
		next, _, ok := w.at(at)
		if !ok {
			w.ok(w.m.Mkdir(w.ctx, ino, c, 0o755, 0, 0, &next, nil), "mkdir "+at)
		}
		ino = next
	}
	return ino
}

// file makes a file whose content is one slice of n bytes.
func (w *vol) file(p string, n uint32) meta.Ino {
	w.t.Helper()
	parent := w.dir(path.Dir(p))
	var ino meta.Ino
	w.ok(w.m.Create(w.ctx, parent, path.Base(p), 0o640, 0, 0, &ino, nil), "create "+p)
	if n > 0 {
		var id uint64
		w.ok(w.m.NewSlice(w.ctx, &id), "slice")
		w.ok(w.m.Write(w.ctx, ino, 0, 0, meta.Slice{Id: id, Size: n, Len: n}, time.Now()), "write "+p)
	}
	w.ok(w.m.Close(w.ctx, ino), "close "+p)
	return ino
}

func (w *vol) rm(p string) {
	w.t.Helper()
	parent, _, _ := w.at(path.Dir(p))
	w.ok(w.m.Unlink(w.ctx, parent, path.Base(p)), "unlink "+p)
}

// rmdir removes a tree the way Finder and rm do: name by name.
func (w *vol) rmtree(p string) {
	w.t.Helper()
	ino, _, _ := w.at(p)
	var es []*meta.Entry
	w.ok(w.m.Readdir(w.ctx, ino, 0, &es), "readdir "+p)
	for _, e := range es {
		if n := string(e.Name); n == "." || n == ".." {
			continue
		} else if e.Attr.Typ == meta.TypeDirectory {
			w.rmtree(p + "/" + n)
		} else {
			w.rm(p + "/" + n)
		}
	}
	parent, _, _ := w.at(path.Dir(p))
	w.ok(w.m.Rmdir(w.ctx, parent, path.Base(p)), "rmdir "+p)
}

// state describes everything of a tree that a restore must bring back.
func (w *vol) state(p string) map[string]string {
	w.t.Helper()
	out := map[string]string{}
	var walk func(ino meta.Ino, at string)
	walk = func(ino meta.Ino, at string) {
		var a meta.Attr
		w.ok(w.m.GetAttr(w.ctx, ino, &a), "getattr "+at)
		s := fmt.Sprintf("ino=%d typ=%d mode=%o uid=%d gid=%d len=%d mtime=%d.%d nlink=%d", ino, a.Typ, a.Mode, a.Uid, a.Gid, a.Length, a.Mtime, a.Mtimensec, a.Nlink)
		var names []byte
		if w.m.ListXattr(w.ctx, ino, &names) == 0 {
			ns := strings.Split(strings.Trim(string(names), "\x00"), "\x00")
			sort.Strings(ns)
			for _, n := range ns {
				var val []byte
				if n != "" && w.m.GetXattr(w.ctx, ino, n, &val) == 0 {
					s += fmt.Sprintf(" %s=%x", n, val)
				}
			}
		}
		switch a.Typ {
		case meta.TypeFile:
			var sl []meta.Slice
			w.ok(w.m.Read(w.ctx, ino, 0, &sl), "read "+at)
			s += fmt.Sprintf(" slices=%v", sl)
		case meta.TypeSymlink:
			var to []byte
			w.ok(w.m.ReadLink(w.ctx, ino, &to), "readlink "+at)
			s += " -> " + string(to)
		case meta.TypeDirectory:
			var es []*meta.Entry
			w.ok(w.m.Readdir(w.ctx, ino, 0, &es), "readdir "+at)
			for _, e := range es {
				if n := string(e.Name); n != "." && n != ".." {
					walk(e.Inode, at+"/"+n)
				}
			}
		}
		out[at] = s
	}
	if ino, _, ok := w.at(p); ok {
		walk(ino, p)
	}
	return out
}

func (w *vol) list(q Query) []Row {
	w.t.Helper()
	var all []Row
	for {
		p, err := w.v.List(context.Background(), q)
		if err != nil {
			w.t.Fatal(err)
		}
		all = append(all, p.Rows...)
		if p.Next == "" {
			return all
		}
		q.Cursor = p.Next
	}
}

// entry finds the newest trash entry with that name.
func (w *vol) entry(name string) Row {
	w.t.Helper()
	for _, r := range w.list(Query{Match: name}) {
		if r.Name == name {
			return r
		}
	}
	w.t.Fatalf("%q is not in the trash", name)
	return Row{}
}

func (w *vol) count() int64 {
	w.t.Helper()
	p, err := w.v.List(context.Background(), Query{Limit: 1})
	if err != nil {
		w.t.Fatal(err)
	}
	return p.Total
}

func (w *vol) restore(name string) *Restored {
	w.t.Helper()
	e := w.entry(name)
	r, err := w.v.Restore(context.Background(), e.ID, e.Stamp())
	if err != nil {
		w.t.Fatalf("restore %s: %v", name, err)
	}
	return r
}

func same(t *testing.T, want, got map[string]string) {
	t.Helper()
	for p, s := range want {
		if got[p] != s {
			t.Errorf("%s\nbefore: %s\nafter:  %s", p, s, got[p])
		}
	}
	for p := range got {
		if _, ok := want[p]; !ok {
			t.Errorf("%s is new", p)
		}
	}
}
