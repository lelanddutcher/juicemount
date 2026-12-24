package main

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"io/fs"
	"net"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-git/go-billy/v5"

	jmnfs "github.com/lelanddutcher/juicemount/internal/nfs"
	nfsfile "github.com/lelanddutcher/juicemount/internal/nfs/file"
)

// ramFS is a file tree in memory in which every question costs a map lookup.
// It is the "server with nothing behind it" of the null command, and it is
// the NFS handler too: a handle is the number of a node.
type ramFS struct {
	mu        sync.RWMutex
	root      *node
	byID      map[uint64]*node
	next      uint64
	readDelay time.Duration
}

type node struct {
	id     uint64
	name   string
	parent *node
	dir    bool
	data   []byte
	mtime  time.Time
	kids   map[string]*node
	list   []fs.FileInfo // the sorted listing, until the folder changes
	gen    uint64
}

func newRAMFS() *ramFS {
	r := &ramFS{byID: map[uint64]*node{}, next: 1}
	r.root = r.newNode(nil, "", true)
	return r
}

func (r *ramFS) newNode(parent *node, name string, dir bool) *node {
	r.next++
	n := &node{id: r.next, name: name, parent: parent, dir: dir, mtime: time.Now()}
	if dir {
		n.kids = map[string]*node{}
	}
	r.byID[n.id] = n
	if parent != nil {
		parent.kids[name] = n
		parent.changed()
	}
	return n
}

func (n *node) changed() { n.list, n.mtime = nil, time.Now(); n.gen++ }

func parts(p string) []string {
	var out []string
	for _, s := range strings.Split(p, "/") {
		if s != "" && s != "." {
			out = append(out, s)
		}
	}
	return out
}

func (r *ramFS) find(p []string) *node {
	n := r.root
	for _, s := range p {
		if n == nil || !n.dir {
			return nil
		}
		n = n.kids[s]
	}
	return n
}

type ramInfo struct{ n *node }

func (i ramInfo) Name() string       { return i.n.name }
func (i ramInfo) Size() int64        { return int64(len(i.n.data)) }
func (i ramInfo) ModTime() time.Time { return i.n.mtime }
func (i ramInfo) IsDir() bool        { return i.n.dir }
func (i ramInfo) Mode() os.FileMode {
	if i.n.dir {
		return os.ModeDir | 0o755
	}
	return 0o644
}
func (i ramInfo) Sys() any {
	return &nfsfile.FileInfo{Nlink: 1, UID: uint32(os.Getuid()), GID: uint32(os.Getgid()), Fileid: i.n.id}
}

func (r *ramFS) Stat(name string) (os.FileInfo, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if n := r.find(parts(name)); n != nil {
		return ramInfo{n}, nil
	}
	return nil, os.ErrNotExist
}
func (r *ramFS) Lstat(name string) (os.FileInfo, error) { return r.Stat(name) }

func (r *ramFS) ReadDir(name string) ([]os.FileInfo, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.find(parts(name))
	if n == nil || !n.dir {
		return nil, os.ErrNotExist
	}
	if n.list == nil {
		n.list = make([]fs.FileInfo, 0, len(n.kids))
		for _, k := range n.kids {
			n.list = append(n.list, ramInfo{k})
		}
		sort.Slice(n.list, func(i, j int) bool { return n.list[i].Name() < n.list[j].Name() })
	}
	return n.list, nil
}

// VerifierFor and DataForVerifier let a listing of several pages reuse the
// sorted list (internal/nfs.CachingHandler).
func (r *ramFS) VerifierFor(p string, _ []fs.FileInfo) uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if n := r.find(parts(p)); n != nil {
		return n.id<<20 | n.gen&(1<<20-1) | 1<<63
	}
	return 0
}

func (r *ramFS) DataForVerifier(p string, verifier uint64) []fs.FileInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if n := r.find(parts(p)); n != nil && n.list != nil && verifier == n.id<<20|n.gen&(1<<20-1)|1<<63 {
		return n.list
	}
	return nil
}

func (r *ramFS) MkdirAll(name string, _ os.FileMode) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.root
	for _, s := range parts(name) {
		k := n.kids[s]
		if k == nil {
			k = r.newNode(n, s, true)
		} else if !k.dir {
			return os.ErrExist
		}
		n = k
	}
	return nil
}

func (r *ramFS) OpenFile(name string, flag int, _ os.FileMode) (billy.File, error) {
	if flag&(os.O_WRONLY|os.O_RDWR) == 0 && r.readDelay > 0 {
		time.Sleep(r.readDelay)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	p := parts(name)
	n := r.find(p)
	switch {
	case n == nil && flag&os.O_CREATE == 0:
		return nil, os.ErrNotExist
	case n == nil:
		dir := r.find(p[:len(p)-1])
		if dir == nil || !dir.dir {
			return nil, os.ErrNotExist
		}
		n = r.newNode(dir, p[len(p)-1], false)
	case flag&os.O_EXCL != 0:
		return nil, os.ErrExist
	case n.dir:
		return nil, errors.New("is a directory")
	}
	if flag&os.O_TRUNC != 0 {
		n.data, n.mtime = nil, time.Now()
	}
	return &ramFile{r: r, n: n}, nil
}

func (r *ramFS) Create(name string) (billy.File, error) {
	return r.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o666)
}
func (r *ramFS) Open(name string) (billy.File, error) { return r.OpenFile(name, os.O_RDONLY, 0) }

func (r *ramFS) Remove(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.find(parts(name))
	if n == nil || n.parent == nil {
		return os.ErrNotExist
	}
	if n.dir && len(n.kids) > 0 {
		return errors.New("directory not empty")
	}
	delete(n.parent.kids, n.name)
	delete(r.byID, n.id)
	n.parent.changed()
	return nil
}

func (r *ramFS) Rename(from, to string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.find(parts(from))
	tp := parts(to)
	if n == nil || n.parent == nil || len(tp) == 0 {
		return os.ErrNotExist
	}
	dir := r.find(tp[:len(tp)-1])
	if dir == nil || !dir.dir {
		return os.ErrNotExist
	}
	if old := dir.kids[tp[len(tp)-1]]; old != nil {
		delete(r.byID, old.id)
	}
	delete(n.parent.kids, n.name)
	n.parent.changed()
	n.name, n.parent = tp[len(tp)-1], dir
	dir.kids[n.name] = n
	dir.changed()
	return nil
}

func (r *ramFS) Join(elem ...string) string                      { return path.Join(elem...) }
func (r *ramFS) TempFile(string, string) (billy.File, error)     { return nil, billy.ErrNotSupported }
func (r *ramFS) Symlink(string, string) error                    { return billy.ErrNotSupported }
func (r *ramFS) Readlink(string) (string, error)                 { return "", billy.ErrNotSupported }
func (r *ramFS) Chroot(string) (billy.Filesystem, error)         { return nil, billy.ErrNotSupported }
func (r *ramFS) Root() string                                    { return "/" }
func (r *ramFS) Chmod(string, os.FileMode) error                 { return nil }
func (r *ramFS) Lchown(string, int, int) error                   { return nil }
func (r *ramFS) Chown(string, int, int) error                    { return nil }
func (r *ramFS) Chtimes(string, time.Time, time.Time) error      { return nil }
func (r *ramFS) Change(billy.Filesystem) billy.Change            { return r }
func (r *ramFS) HandleLimit() int                                { return 1 << 30 }
func (r *ramFS) InvalidateHandle(billy.Filesystem, []byte) error { return nil }
func (r *ramFS) FSStat(_ context.Context, _ billy.Filesystem, s *jmnfs.FSStat) error {
	s.TotalSize, s.FreeSize, s.AvailableSize = 1<<40, 1<<39, 1<<39
	s.TotalFiles, s.FreeFiles, s.AvailableFiles = 1<<30, 1<<29, 1<<29
	return nil
}

func (r *ramFS) Mount(context.Context, net.Conn, jmnfs.MountRequest) (jmnfs.MountStatus, billy.Filesystem, []jmnfs.AuthFlavor) {
	return jmnfs.MountStatusOk, r, []jmnfs.AuthFlavor{jmnfs.AuthFlavorNull}
}

func (r *ramFS) ToHandle(_ billy.Filesystem, p []string) []byte {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := r.find(parts(strings.Join(p, "/")))
	if n == nil {
		return nil
	}
	return binary.BigEndian.AppendUint64(nil, n.id)
}

func (r *ramFS) FromHandle(fh []byte) (billy.Filesystem, []string, error) {
	if len(fh) != 8 {
		return nil, nil, errors.New("not a handle of this server")
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := r.byID[binary.BigEndian.Uint64(fh)]
	if n == nil {
		return nil, nil, errors.New("no such file any more")
	}
	var p []string
	for ; n.parent != nil; n = n.parent {
		p = append(p, n.name)
	}
	for i, j := 0, len(p)-1; i < j; i, j = i+1, j-1 {
		p[i], p[j] = p[j], p[i]
	}
	return r, p, nil
}

type ramFile struct {
	r   *ramFS
	n   *node
	pos int64
}

func (f *ramFile) Name() string  { return f.n.name }
func (f *ramFile) Close() error  { return nil }
func (f *ramFile) Lock() error   { return nil }
func (f *ramFile) Unlock() error { return nil }

func (f *ramFile) ReadAt(p []byte, off int64) (int, error) {
	f.r.mu.RLock()
	defer f.r.mu.RUnlock()
	if off >= int64(len(f.n.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.n.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *ramFile) Read(p []byte) (int, error) {
	n, err := f.ReadAt(p, f.pos)
	f.pos += int64(n)
	return n, err
}

func (f *ramFile) WriteAt(p []byte, off int64) (int, error) {
	f.r.mu.Lock()
	defer f.r.mu.Unlock()
	if end := off + int64(len(p)); end > int64(len(f.n.data)) {
		f.n.data = append(f.n.data, make([]byte, end-int64(len(f.n.data)))...)
	}
	copy(f.n.data[off:], p)
	f.n.mtime = time.Now()
	return len(p), nil
}

func (f *ramFile) Write(p []byte) (int, error) {
	n, err := f.WriteAt(p, f.pos)
	f.pos += int64(n)
	return n, err
}

func (f *ramFile) Seek(off int64, whence int) (int64, error) {
	switch whence {
	case io.SeekCurrent:
		off += f.pos
	case io.SeekEnd:
		off += int64(len(f.n.data))
	}
	f.pos = off
	return off, nil
}

func (f *ramFile) Truncate(size int64) error {
	f.r.mu.Lock()
	defer f.r.mu.Unlock()
	if size < int64(len(f.n.data)) {
		f.n.data = f.n.data[:size]
	} else {
		f.n.data = append(f.n.data, make([]byte, size-int64(len(f.n.data)))...)
	}
	f.n.mtime = time.Now()
	return nil
}
