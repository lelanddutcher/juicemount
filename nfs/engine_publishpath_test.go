package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"
)

// pubDoorClient is an in-memory mutating door helper with real file data,
// handle tracking, SetAttr, ReadDir, RENAME_NOREPLACE, and JMCreateFiles 1104.
type pubDoorClient struct {
	*mutClient
	fhNext      uint64
	openFH      map[uint64]uint64
	fsyncCount  atomic.Int64
	onOpenWrite func(ino uint64) (uint64, error) // optional race injection
	expects     map[uint64][]uint64              // 1109: what the next rename of a file may replace
}

func newPubDoorClient() *pubDoorClient {
	m := newMutClient()
	uid := uint32(os.Geteuid())
	gid := uint32(os.Getegid())
	for ino, a := range m.attrs {
		a.Uid, a.Gid = uid, gid
		m.attrs[ino] = a
	}
	return &pubDoorClient{
		mutClient: m,
		fhNext:    500,
		openFH:    map[uint64]uint64{},
	}
}

func (c *pubDoorClient) openCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.openFH)
}

func (c *pubDoorClient) resolveInoLocked(rel string) (uint64, bool) {
	cur := uint64(1)
	for _, seg := range strings.Split(strings.Trim(rel, "/"), "/") {
		if seg == "" || seg == "." {
			continue
		}
		next, ok := c.children[cur][seg]
		if !ok {
			return 0, false
		}
		cur = next
	}
	return cur, true
}

func (c *pubDoorClient) fileBytes(rel string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ino, ok := c.resolveInoLocked(rel)
	if !ok {
		return nil, false
	}
	if c.attrs[ino].Type != 1 {
		return nil, false
	}
	return append([]byte(nil), c.data[ino]...), true
}

func (c *pubDoorClient) fileAttr(rel string) (wire.Attr, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ino, ok := c.resolveInoLocked(rel)
	if !ok {
		return wire.Attr{}, false
	}
	return c.attrs[ino], true
}

func (c *pubDoorClient) listNames(dirRel string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	ino, ok := c.resolveInoLocked(dirRel)
	if !ok {
		return nil
	}
	var names []string
	for name := range c.children[ino] {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func (c *pubDoorClient) Open(ctx context.Context, ino uint64, _ uint32) (uint64, wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.runGate(ctx); err != nil {
		return 0, wire.Attr{}, err
	}
	if c.openErr != nil {
		return 0, wire.Attr{}, c.openErr
	}
	a, ok := c.attrs[ino]
	if !ok {
		return 0, wire.Attr{}, syscall.ENOENT
	}
	c.fhNext++
	fh := c.fhNext
	c.openFH[fh] = ino
	return fh, a, nil
}

func (c *pubDoorClient) Release(_ context.Context, _, fh uint64) error {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.openFH, fh)
	return nil
}

func (c *pubDoorClient) Create(ctx context.Context, parent uint64, name string, mode, _ uint16, flags uint32) (uint64, wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.note("create")
	c.lastCreateMode = mode
	if err := c.runGate(ctx); err != nil {
		return 0, wire.Attr{}, err
	}
	if c.writeErr != nil {
		return 0, wire.Attr{}, c.writeErr
	}
	if _, ok := c.children[parent]; !ok {
		return 0, wire.Attr{}, syscall.ENOTDIR
	}
	if existing, ok := c.children[parent][name]; ok {
		if flags&wire.CreateFlagExcl != 0 {
			return 0, wire.Attr{}, syscall.EEXIST
		}
		a := c.attrs[existing]
		if a.Type != 1 {
			return 0, wire.Attr{}, syscall.EISDIR
		}
		if flags&wire.CreateFlagTrunc != 0 {
			c.data[existing] = nil
			a.Size = 0
			c.attrs[existing] = a
		}
		c.fhNext++
		fh := c.fhNext
		c.openFH[fh] = existing
		return fh, a, nil
	}
	now := time.Now().UnixNano()
	a := c.add(parent, name, wire.Attr{
		Type:  1,
		Mode:  mode & 0o7777,
		Uid:   uint32(os.Geteuid()),
		Gid:   uint32(os.Getegid()),
		Nlink: 1,
		Atime: now,
		Mtime: now,
		Ctime: now,
	})
	c.data[a.Inode] = nil
	c.fhNext++
	fh := c.fhNext
	c.openFH[fh] = a.Inode
	return fh, a, nil
}

func (c *pubDoorClient) OpenWrite(ctx context.Context, ino uint64, flags uint32) (uint64, wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.note("openwrite")
	if err := c.runGate(ctx); err != nil {
		return 0, wire.Attr{}, err
	}
	if c.writeErr != nil {
		return 0, wire.Attr{}, c.writeErr
	}
	if c.onOpenWrite != nil {
		hook := c.onOpenWrite
		c.mu.Unlock()
		newIno, err := hook(ino)
		c.mu.Lock()
		if err != nil {
			return 0, wire.Attr{}, err
		}
		if newIno != 0 {
			ino = newIno
		}
	}
	a, ok := c.attrs[ino]
	if !ok {
		return 0, wire.Attr{}, syscall.ENOENT
	}
	if a.Type == 2 {
		return 0, wire.Attr{}, syscall.EISDIR
	}
	if a.Type != 1 {
		return 0, wire.Attr{}, syscall.EINVAL
	}
	if a.Mode&0o200 == 0 {
		return 0, wire.Attr{}, syscall.EACCES
	}
	if flags&wire.OpenFlagTrunc != 0 {
		c.data[ino] = nil
		a.Size = 0
		a.Ctime = time.Now().UnixNano()
		c.attrs[ino] = a
	}
	c.fhNext++
	fh := c.fhNext
	c.openFH[fh] = ino
	return fh, a, nil
}

func (c *pubDoorClient) Write(ctx context.Context, fh, off uint64, data []byte) (uint32, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.runGate(ctx); err != nil {
		return 0, err
	}
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	ino, ok := c.openFH[fh]
	if !ok {
		return 0, syscall.EBADF
	}
	buf := c.data[ino]
	end := int(off) + len(data)
	if end > len(buf) {
		grown := make([]byte, end)
		copy(grown, buf)
		buf = grown
	}
	copy(buf[int(off):], data)
	c.data[ino] = buf
	a := c.attrs[ino]
	a.Size = uint64(len(buf))
	now := time.Now().UnixNano()
	a.Mtime, a.Ctime = now, now
	c.attrs[ino] = a
	return uint32(len(data)), nil
}

func (c *pubDoorClient) Fsync(_ context.Context, fh, ino uint64, _ bool) error {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.writeErr != nil {
		return c.writeErr
	}
	if c.openFH[fh] != ino {
		return syscall.EBADF
	}
	c.fsyncCount.Add(1)
	return nil
}

func (c *pubDoorClient) SetAttr(ctx context.Context, req wire.SetAttrRequest) (wire.Attr, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.note("setattr")
	c.lastSetAttr = req
	if err := c.runGate(ctx); err != nil {
		return wire.Attr{}, err
	}
	if c.writeErr != nil {
		return wire.Attr{}, c.writeErr
	}
	a, ok := c.attrs[req.Ino]
	if !ok {
		return wire.Attr{}, syscall.ENOENT
	}
	if req.Set&wire.SetAttrMode != 0 {
		a.Mode = req.Mode & 0o7777
	}
	if req.Set&wire.SetAttrUid != 0 {
		a.Uid = req.Uid
	}
	if req.Set&wire.SetAttrGid != 0 {
		a.Gid = req.Gid
	}
	if req.Set&wire.SetAttrSize != 0 {
		sz := int(req.Size)
		buf := c.data[req.Ino]
		if sz < len(buf) {
			buf = append([]byte(nil), buf[:sz]...)
		} else if sz > len(buf) {
			grown := make([]byte, sz)
			copy(grown, buf)
			buf = grown
		}
		c.data[req.Ino] = buf
		a.Size = req.Size
	}
	if req.Set&wire.SetAttrAtime != 0 {
		a.Atime = req.Atime*1e9 + int64(req.Atimensec)
	}
	if req.Set&wire.SetAttrMtime != 0 {
		a.Mtime = req.Mtime*1e9 + int64(req.Mtimensec)
	}
	a.Ctime = time.Now().UnixNano()
	c.attrs[req.Ino] = a
	return a, nil
}

func (c *pubDoorClient) Rename(ctx context.Context, parent uint64, name string, newParent uint64, newName string, flags uint32) error {
	c.mu.Lock()
	if flags&wire.RenameFlagNoReplace != 0 {
		if _, exists := c.children[newParent][newName]; exists {
			c.lastRename.parent, c.lastRename.name, c.lastRename.newParent, c.lastRename.newName, c.lastRename.flags = parent, name, newParent, newName, flags
			c.mu.Unlock()
			return syscall.EEXIST
		}
	}
	if want, known := c.expects[c.children[parent][name]]; known && flags == 0 {
		delete(c.expects, c.children[parent][name])
		at := c.attrs[c.children[newParent][newName]]
		if at.Inode != want[0] || uint64(at.Mtime) != want[1] || want[2] != 0 && uint64(at.Ctime) != want[2] || at.Size != want[3] {
			c.mu.Unlock()
			return syscall.EBUSY
		}
	}
	c.mu.Unlock()
	return c.mutClient.Rename(ctx, parent, name, newParent, newName, flags)
}

func (c *pubDoorClient) ReadDir(_ context.Context, ino uint64, plus bool, _ uint64, _ uint32, _ uint64, afterName []byte) (wire.ReadDirReply, error) {
	c.rpcCount.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.readdirErr != nil {
		return wire.ReadDirReply{}, c.readdirErr
	}
	ch, ok := c.children[ino]
	if !ok {
		return wire.ReadDirReply{}, syscall.ENOTDIR
	}
	names := make([]string, 0, len(ch))
	for name := range ch {
		if len(afterName) == 0 || name > string(afterName) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	ents := make([]wire.ReadDirEntry, 0, len(names))
	for _, name := range names {
		cino := ch[name]
		a := c.attrs[cino]
		ent := wire.ReadDirEntry{Name: []byte(name), Ino: cino, Type: a.Type}
		if plus {
			ac := a
			ent.Attr = &ac
		}
		ents = append(ents, ent)
	}
	return wire.ReadDirReply{Entries: ents, NextOffset: uint64(len(ents)), EOF: true}, nil
}

func (c *pubDoorClient) Control(ctx context.Context, cmd uint32, p []byte) ([]byte, error) {
	if cmd == jfsMsgRenameExpect {
		var fields []uint64
		for at := 1; at < len(p); at += 8 {
			fields = append(fields, binary.BigEndian.Uint64(p[at:]))
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if delete(c.expects, fields[0]); p[0] == renameExpectSet {
			if c.expects == nil {
				c.expects = make(map[uint64][]uint64)
			}
			c.expects[fields[0]] = fields[1:]
		}
		return []byte{0}, nil
	}
	c.rpcCount.Add(1)
	if c.controlErr != nil {
		return nil, c.controlErr
	}
	switch cmd {
	case jfsMsgReserveInodes:
		c.mu.Lock()
		first := c.next + 1
		c.next += 4
		c.mu.Unlock()
		reply := make([]byte, 13)
		binary.BigEndian.PutUint64(reply[1:9], first)
		binary.BigEndian.PutUint32(reply[9:13], 4)
		return reply, nil
	case jfsMsgMkdirInode:
		return []byte{0}, nil
	case jfsMsgReleaseInodes:
		reply := make([]byte, 5)
		binary.BigEndian.PutUint32(reply[1:], 1)
		return reply, nil
	default:
		return nil, syscall.ENOSYS
	}
}

func (c *pubDoorClient) ControlBulk(_ context.Context, cmd uint32, payload []byte) ([]byte, error) {
	c.rpcCount.Add(1)
	if cmd != jfsMsgCreateFiles {
		return nil, syscall.ENOSYS
	}
	if len(payload) < 2 {
		return nil, syscall.EINVAL
	}
	count := int(binary.BigEndian.Uint16(payload[0:2]))
	off := 2
	reply := make([]byte, 4+9*count)
	reply[0] = jfsCreateFilesReplyMarker
	binary.BigEndian.PutUint16(reply[2:4], uint16(count))
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := 0; i < count; i++ {
		parent := binary.BigEndian.Uint64(payload[off : off+8])
		preIno := binary.BigEndian.Uint64(payload[off+8 : off+16])
		mode := binary.BigEndian.Uint16(payload[off+16 : off+18])
		sec := int64(binary.BigEndian.Uint64(payload[off+20 : off+28]))
		nsec := int64(binary.BigEndian.Uint32(payload[off+28 : off+32]))
		nameLen := int(payload[off+32])
		name := string(payload[off+33 : off+33+nameLen])
		off += 33 + nameLen
		dataLen := int(binary.BigEndian.Uint32(payload[off : off+4]))
		data := append([]byte(nil), payload[off+4:off+4+dataLen]...)
		off += 4 + dataLen

		slot := 4 + 9*i
		if _, ok := c.children[parent]; !ok {
			reply[slot] = byte(syscall.ENOTDIR)
			continue
		}
		if _, exists := c.children[parent][name]; exists {
			reply[slot] = byte(syscall.EEXIST)
			continue
		}
		ino := preIno
		if ino == 0 {
			c.next++
			ino = c.next
		}
		mt := sec*1e9 + nsec
		a := wire.Attr{
			Inode: ino, Type: 1, Mode: mode & 0o7777,
			Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
			Nlink: 1, Size: uint64(len(data)), Atime: mt, Mtime: mt, Ctime: mt,
		}
		c.attrs[ino] = a
		c.children[parent][name] = ino
		c.data[ino] = data
		reply[slot] = 0
		binary.BigEndian.PutUint64(reply[slot+1:slot+9], ino)
	}
	return reply, nil
}

type pubDirectFixture struct {
	cl      *pubDoorClient
	eng     *DirectEngine
	h       *JuiceMountHandler
	spool   *SpoolStore
	drainer *Drainer
	root    string
}

func newPubDirectFixture(t *testing.T, fuseRoot string) *pubDirectFixture {
	t.Helper()
	useSpoolFixtureMutationBound(t)
	cl := newPubDoorClient()
	eng := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = eng.Close() })
	store := newMetaPathStore(t)
	h := NewHandler(store, fuseRoot, WithEngine(eng))
	t.Cleanup(func() { h.StopHandler() })
	noFUSELstat(t)
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	spool.capCeiling.Store(int64(1) << 50)
	spool.diskAvailAt.Store(time.Now().UnixNano())
	d, err := NewDrainer(spool, DrainerConfig{
		FuseRoot:     fuseRoot,
		Engine:       eng,
		BackoffBase:  5 * time.Millisecond,
		PollFallback: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	h.SetSpool(spool, d)
	t.Cleanup(func() { d.Stop(5 * time.Second) })
	if err := store.Insert(metadata.MakeEntry("w", true, 0, time.Now(), 60)); err != nil {
		t.Fatal(err)
	}
	return &pubDirectFixture{cl: cl, eng: eng, h: h, spool: spool, drainer: d, root: fuseRoot}
}

func (f *pubDirectFixture) createSpooledFile(t *testing.T, nfsPath string, data []byte, mode os.FileMode) *SpoolEntry {
	t.Helper()
	now := time.Now().Truncate(time.Second)
	if existing := f.h.store.LookupByPath(nfsPath); existing == nil {
		ent := metadata.MakeEntry(nfsPath, false, int64(len(data)), now, f.h.nextSyntheticInode())
		ent.Mode = mode
		ent.LocalOnly = true
		if err := f.h.store.Insert(ent); err != nil {
			t.Fatal(err)
		}
	} else {
		existing.Mode = mode
		if err := f.h.store.Insert(existing); err != nil {
			t.Fatal(err)
		}
	}
	e, err := f.spool.OpenWrite(nfsPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) > 0 {
		if _, err := e.WriteAt(data, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	return e
}

func assertFuseRootUntouched(t *testing.T, root string) {
	t.Helper()
	if root == "" {
		return
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("FuseRoot %q was touched on disk: err=%v", root, err)
	}
}

func drainAllOnce(t *testing.T, d *Drainer, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if got := d.DrainOnceForTest(ctx); got != want {
		t.Fatalf("DrainOnceForTest processed=%d, want %d", got, want)
	}
}

func TestPublishPathDirectStagedNewFileZeroFUSE(t *testing.T) {
	t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
	t.Setenv("JM_DRAIN_ATREST_VERIFY", "1")
	for _, tc := range []struct {
		name     string
		fuseRoot func(t *testing.T) string
	}{
		{"empty_fuseroot", func(t *testing.T) string { return "" }},
		{"nonexistent_fuseroot", func(t *testing.T) string { return filepath.Join(t.TempDir(), "nonexistent", "must-not-touch") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := tc.fuseRoot(t)
			f := newPubDirectFixture(t, root)
			rootData := patternedPayload(2048, 1)
			nestedData := patternedPayload(4096, 2)
			eRoot := f.createSpooledFile(t, "root.txt", rootData, 0o640)
			eNested := f.createSpooledFile(t, "a/b/clip.mov", nestedData, 0o600)

			drainAllOnce(t, f.drainer, 2)

			for _, check := range []struct {
				path string
				id   int64
				want []byte
				mode os.FileMode
			}{
				{"root.txt", eRoot.ID(), rootData, 0o640},
				{"a/b/clip.mov", eNested.ID(), nestedData, 0o600},
			} {
				row, err := f.spool.Meta().Get(check.id)
				if err != nil || row.DrainState != metadata.DrainDone {
					t.Fatalf("%s: row=%+v err=%v, want done", check.path, row, err)
				}
				got, ok := f.cl.fileBytes(check.path)
				if !ok || !bytes.Equal(got, check.want) {
					t.Fatalf("%s: bytes ok=%v len=%d want=%d", check.path, ok, len(got), len(check.want))
				}
				attr, ok := f.cl.fileAttr(check.path)
				if !ok || os.FileMode(attr.Mode).Perm() != check.mode {
					t.Fatalf("%s: mode=%#o want=%#o", check.path, attr.Mode, check.mode)
				}
				mirror := f.h.store.LookupByPath(check.path)
				if mirror == nil || mirror.Size != int64(len(check.want)) {
					t.Fatalf("%s: mirror=%+v, want size %d", check.path, mirror, len(check.want))
				}
			}
			if open := f.cl.openCount(); open != 0 {
				t.Fatalf("leaked handles: %d", open)
			}
			assertFuseRootUntouched(t, root)
		})
	}
}

func TestPublishPathDirectStagedOverwriteAndConflictCopy(t *testing.T) {
	t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
	for _, tc := range []struct {
		name     string
		fuseRoot func(t *testing.T) string
	}{
		{"empty_fuseroot", func(t *testing.T) string { return "" }},
		{"nonexistent_fuseroot", func(t *testing.T) string { return filepath.Join(t.TempDir(), "nonexistent", "must-not-touch") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := tc.fuseRoot(t)
			f := newPubDirectFixture(t, root)

			// Seed server file "w/doc.txt" and mirror entry.
			serverV1 := []byte("server-original-v1")
			f.cl.mu.Lock()
			a1 := f.cl.add(60, "doc.txt", wire.Attr{
				Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
				Nlink: 1, Size: uint64(len(serverV1)), Mtime: 1000 * 1e9, Ctime: 1000 * 1e9,
			})
			f.cl.data[a1.Inode] = append([]byte(nil), serverV1...)
			f.cl.mu.Unlock()
			if err := f.h.store.Insert(metadata.MakeEntry("w/doc.txt", false, int64(len(serverV1)), time.Unix(1000, 0), a1.Inode)); err != nil {
				t.Fatal(err)
			}

			// Spool a save (probeBase sees a1 as SpoolBasePresent).
			localV2 := []byte("local-edit-v2-bytes")
			e := f.createSpooledFile(t, "w/doc.txt", localV2, 0o644)

			// Another peer modifies the server file before drain runs.
			serverV2 := []byte("peer-modified-on-server!!")
			f.cl.mu.Lock()
			f.cl.data[a1.Inode] = append([]byte(nil), serverV2...)
			a1.Size = uint64(len(serverV2))
			a1.Mtime = 2000 * 1e9
			a1.Ctime = 2000 * 1e9
			f.cl.attrs[a1.Inode] = a1
			f.cl.mu.Unlock()

			drainOnce(t, f.drainer)

			// Original must stay untouched; conflict copy must exist beside it.
			gotOrig, ok := f.cl.fileBytes("w/doc.txt")
			if !ok || !bytes.Equal(gotOrig, serverV2) {
				t.Fatalf("original clobbered: got=%q want=%q", gotOrig, serverV2)
			}
			row, err := f.spool.Meta().Get(e.ID())
			if err != nil || row.DrainState != metadata.DrainDone {
				t.Fatalf("row=%+v err=%v, want conflict copy failure", row, err)
			}
			foundConflict := false
			for _, name := range f.cl.listNames("w") {
				if strings.Contains(name, "(conflict ") {
					gotCopy, ok := f.cl.fileBytes("w/" + name)
					if ok && bytes.Equal(gotCopy, localV2) {
						foundConflict = true
					}
				}
			}
			if !foundConflict {
				t.Fatalf("conflict copy missing in w/: %v", f.cl.listNames("w"))
			}

			// Atomic replace (SpoolBaseReplace) when destination still matches -> replacing rename.
			repOrig := []byte("replace-original-bytes")
			f.cl.mu.Lock()
			aRep := f.cl.add(60, "replace.txt", wire.Attr{
				Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
				Nlink: 1, Size: uint64(len(repOrig)), Mtime: 3000 * 1e9, Ctime: 3000 * 1e9,
			})
			f.cl.data[aRep.Inode] = append([]byte(nil), repOrig...)
			f.cl.mu.Unlock()
			if err := f.h.store.Insert(metadata.MakeEntry("w/replace.txt", false, int64(len(repOrig)), time.Unix(3000, 0), aRep.Inode)); err != nil {
				t.Fatal(err)
			}
			repData := []byte("atomic-replacement-payload")
			eTmp := f.createSpooledFile(t, "w/replace.tmp", repData, 0o644)
			if err := (&juiceFS{handler: f.h}).Rename("w/replace.tmp", "w/replace.txt"); err != nil {
				t.Fatalf("atomic save rename: %v", err)
			}
			drainOnce(t, f.drainer)
			gotRep, ok := f.cl.fileBytes("w/replace.txt")
			if !ok || !bytes.Equal(gotRep, repData) {
				t.Fatalf("atomic replace dest=%q want=%q", gotRep, repData)
			}
			if rowRep, _ := f.spool.Meta().Get(eTmp.ID()); rowRep == nil || rowRep.DrainState != metadata.DrainDone {
				t.Fatalf("atomic replace row=%+v, want done", rowRep)
			}
			if open := f.cl.openCount(); open != 0 {
				t.Fatalf("leaked handles: %d", open)
			}
			assertFuseRootUntouched(t, root)
		})
	}
}

// Without a mount the message and the rename both go to the helper. A teammate's
// version that arrives between the look and the rename stays.
func TestPublishPathDirectComparesInTheRename(t *testing.T) {
	t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
	fixConflictClock(t)
	f := newPubDirectFixture(t, "")
	f.cl.mu.Lock()
	a := f.cl.add(60, "doc.txt", wire.Attr{Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
		Nlink: 1, Size: 8, Mtime: 3000 * 1e9, Ctime: 3000 * 1e9})
	f.cl.data[a.Inode] = []byte("original")
	f.cl.mu.Unlock()
	if err := f.h.store.Insert(metadata.MakeEntry("w/doc.txt", false, 8, time.Unix(3000, 0), a.Inode)); err != nil {
		t.Fatal(err)
	}
	ours, theirs := []byte("this Mac's version"), []byte("the teammate's version")
	f.createSpooledFile(t, "w/doc.tmp", ours, 0o644)
	if err := (&juiceFS{handler: f.h}).Rename("w/doc.tmp", "w/doc.txt"); err != nil {
		t.Fatal(err)
	}
	changed := false
	betweenLookAndRename = func(over metadata.FileNow) {
		if changed {
			return
		}
		changed = true
		f.cl.mu.Lock()
		defer f.cl.mu.Unlock()
		delete(f.cl.children[60], "doc.txt")
		b := f.cl.add(60, "doc.txt", wire.Attr{Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
			Nlink: 1, Size: uint64(len(theirs)), Mtime: 4000 * 1e9, Ctime: 4000 * 1e9})
		f.cl.data[b.Inode] = theirs
	}
	defer func() { betweenLookAndRename = nil }()
	drainAllForTest(t, f.drainer)
	if !changed {
		t.Fatal("the test did not reach the moment before the rename")
	}
	if got, _ := f.cl.fileBytes("w/doc.txt"); !bytes.Equal(got, theirs) {
		t.Errorf("the name has %q", got)
	}
	copied := wentBeside(t, f.spool, "w/doc.txt").Copy
	if got, _ := f.cl.fileBytes(copied); !bytes.Equal(got, ours) {
		t.Errorf("the conflict copy %s has %q", copied, got)
	}
	if e := f.h.store.LookupByPath("w/doc.txt"); e == nil || e.Size != int64(len(theirs)) || e.LocalOnly {
		t.Errorf("this Mac shows %+v at the name", e)
	}
	if e := f.h.store.LookupByPath(copied); e == nil || e.Size != int64(len(ours)) {
		t.Errorf("this Mac shows %+v for its own version", e)
	}
}

func TestPublishPathDirectInPlaceAndRefusals(t *testing.T) {
	t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
	root := filepath.Join(t.TempDir(), "nonexistent", "must-not-touch")
	f := newPubDirectFixture(t, root)

	// 1. Normal in-place overwrite preserves inode.
	orig := []byte("original-in-place-contents-longer")
	f.cl.mu.Lock()
	a := f.cl.add(60, "inplace.bin", wire.Attr{
		Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
		Nlink: 1, Size: uint64(len(orig)), Mtime: 1500 * 1e9, Ctime: 1500 * 1e9,
	})
	f.cl.data[a.Inode] = append([]byte(nil), orig...)
	f.cl.mu.Unlock()
	if err := f.h.store.Insert(metadata.MakeEntry("w/inplace.bin", false, int64(len(orig)), time.Unix(1500, 0), a.Inode)); err != nil {
		t.Fatal(err)
	}
	updated := []byte("shorter-v2")
	e := f.createSpooledFile(t, "w/inplace.bin", updated, 0o644)
	drainOnce(t, f.drainer)
	if row, _ := f.spool.Meta().Get(e.ID()); row == nil || row.DrainState != metadata.DrainDone {
		t.Fatalf("in-place row=%+v, want done", row)
	}
	gotAttr, ok := f.cl.fileAttr("w/inplace.bin")
	if !ok || gotAttr.Inode != a.Inode {
		t.Fatalf("in-place inode changed: got=%d want=%d", gotAttr.Inode, a.Inode)
	}
	if got, _ := f.cl.fileBytes("w/inplace.bin"); !bytes.Equal(got, updated) {
		t.Fatalf("in-place bytes=%q want=%q", got, updated)
	}

	// 2. O_NOFOLLOW symlink refusal (ELOOP).
	rt := f.drainer.nsRoute()
	if wf, _, err := f.drainer.nsOpenWriteNoFollow(rt, "lf", wire.OpenFlagWrite); !errors.Is(err, syscall.ELOOP) {
		if wf != nil {
			_ = wf.Close()
		}
		t.Fatalf("nsOpenWriteNoFollow(symlink) = %v, want ELOOP", err)
	}
	if err := f.drainer.nsChmodNoFollow(rt, "lf", 0o644); !errors.Is(err, syscall.ELOOP) {
		t.Fatalf("nsChmodNoFollow(symlink) = %v, want ELOOP", err)
	}

	// 3. Inode-mismatch refusal before truncate.
	f.cl.mu.Lock()
	other := f.cl.add(60, "other.bin", wire.Attr{
		Type: 1, Mode: 0o644, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
		Nlink: 1, Size: 9,
	})
	f.cl.data[other.Inode] = []byte("keep-safe")
	f.cl.onOpenWrite = func(uint64) (uint64, error) { return other.Inode, nil }
	f.cl.mu.Unlock()
	if wf, err := f.drainer.openExistingInPlace(rt, filepath.Join(root, "w/inplace.bin"), a.Inode, nil, 0, nil); err == nil {
		_ = wf.Close()
		t.Fatal("openExistingInPlace succeeded despite inode mismatch")
	}
	f.cl.mu.Lock()
	f.cl.onOpenWrite = nil
	f.cl.mu.Unlock()
	if got, _ := f.cl.fileBytes("w/other.bin"); string(got) != "keep-safe" {
		t.Fatalf("mismatched inode was truncated: %q", got)
	}

	// 4. Read-only own file: openOwnReadOnlyInPlace restores write bit, truncates, restores 0444.
	roOrig := []byte("readonly-v1")
	f.cl.mu.Lock()
	roAttr := f.cl.add(60, "ro.sidecar", wire.Attr{
		Type: 1, Mode: 0o444, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()),
		Nlink: 1, Size: uint64(len(roOrig)), Mtime: 1600 * 1e9, Ctime: 1600 * 1e9,
	})
	f.cl.data[roAttr.Inode] = append([]byte(nil), roOrig...)
	f.cl.mu.Unlock()
	if err := f.h.store.Insert(metadata.MakeEntry("w/ro.sidecar", false, int64(len(roOrig)), time.Unix(1600, 0), roAttr.Inode)); err != nil {
		t.Fatal(err)
	}
	roV2 := []byte("readonly-v2-rewritten")
	eRO := f.createSpooledFile(t, "w/ro.sidecar", roV2, 0o444)
	drainOnce(t, f.drainer)
	if row, _ := f.spool.Meta().Get(eRO.ID()); row == nil || row.DrainState != metadata.DrainDone {
		t.Fatalf("read-only in-place row=%+v, want done", row)
	}
	roAfter, ok := f.cl.fileAttr("w/ro.sidecar")
	if !ok || roAfter.Inode != roAttr.Inode || os.FileMode(roAfter.Mode).Perm() != 0o444 {
		t.Fatalf("read-only after = %+v, want ino=%d mode=0444", roAfter, roAttr.Inode)
	}
	if got, _ := f.cl.fileBytes("w/ro.sidecar"); !bytes.Equal(got, roV2) {
		t.Fatalf("read-only bytes=%q want=%q", got, roV2)
	}
	if open := f.cl.openCount(); open != 0 {
		t.Fatalf("leaked handles: %d", open)
	}
	assertFuseRootUntouched(t, root)
}

func TestPublishPathDirect1104AndFinishPublished(t *testing.T) {
	t.Setenv("JM_DRAIN_DIRECT_CREATE", "1")
	t.Setenv("JM_DRAIN_ATREST_VERIFY", "1")
	for _, tc := range []struct {
		name     string
		fuseRoot func(t *testing.T) string
	}{
		{"empty_fuseroot", func(t *testing.T) string { return "" }},
		{"nonexistent_fuseroot", func(t *testing.T) string { return filepath.Join(t.TempDir(), "nonexistent", "must-not-touch") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := tc.fuseRoot(t)
			f := newPubDirectFixture(t, root)
			rootBody := patternedPayload(1024, 7)
			nestedBody := patternedPayload(2048, 9)
			eRoot := f.createSpooledFile(t, "root1104.xmp", rootBody, 0o644)
			eNested := f.createSpooledFile(t, "w/nested1104.xmp", nestedBody, 0o644)

			drainAllOnce(t, f.drainer, 2)

			for _, item := range []struct {
				path string
				id   int64
				want []byte
			}{
				{"root1104.xmp", eRoot.ID(), rootBody},
				{"w/nested1104.xmp", eNested.ID(), nestedBody},
			} {
				row, err := f.spool.Meta().Get(item.id)
				if err != nil || row.DrainState != metadata.DrainDone {
					t.Fatalf("%s: row=%+v err=%v, want done (not held)", item.path, row, err)
				}
				got, ok := f.cl.fileBytes(item.path)
				if !ok || !bytes.Equal(got, item.want) {
					t.Fatalf("%s: bytes ok=%v len=%d want=%d", item.path, ok, len(got), len(item.want))
				}
			}
			if n := f.drainer.Metrics().DrainsDirect.Load(); n != 2 {
				t.Fatalf("DrainsDirect = %d, want 2", n)
			}
			if open := f.cl.openCount(); open != 0 {
				t.Fatalf("leaked handles: %d", open)
			}
			assertFuseRootUntouched(t, root)
		})
	}
}

func TestPublishPathDirectSweepDrainStages(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fuseRoot func(t *testing.T) string
	}{
		{"empty_fuseroot", func(t *testing.T) string { return "" }},
		{"nonexistent_fuseroot", func(t *testing.T) string { return filepath.Join(t.TempDir(), "nonexistent", "must-not-touch") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := tc.fuseRoot(t)
			f := newPubDirectFixture(t, root)
			eRoot := f.createSpooledFile(t, "root.bin", []byte("r"), 0o644)
			eNested := f.createSpooledFile(t, "w/nested.bin", []byte("n"), 0o644)
			inst, persisted := f.drainer.instanceID()
			if !persisted {
				t.Fatal("instance ID not persisted")
			}
			cutoff := time.Now()
			oldTs := cutoff.Add(-time.Minute).UnixNano()
			newTs := cutoff.Add(time.Minute).UnixNano()

			oldRootStage := drainStagePrefix + inst + "-" + itoa64(eRoot.ID()) + "-" + hex64(oldTs) + "-1-root.bin"
			newRootStage := drainStagePrefix + inst + "-" + itoa64(eRoot.ID()) + "-" + hex64(newTs) + "-2-root.bin"
			oldNestedStage := drainStagePrefix + inst + "-" + itoa64(eNested.ID()) + "-" + hex64(oldTs) + "-3-nested.bin"
			otherMacStage := drainStagePrefix + "0123456789abcdef-" + itoa64(eNested.ID()) + "-" + hex64(oldTs) + "-4-nested.bin"

			f.cl.mu.Lock()
			f.cl.add(1, oldRootStage, wire.Attr{Type: 1, Mode: 0o644, Nlink: 1})
			f.cl.add(1, newRootStage, wire.Attr{Type: 1, Mode: 0o644, Nlink: 1})
			f.cl.add(60, oldNestedStage, wire.Attr{Type: 1, Mode: 0o644, Nlink: 1})
			f.cl.add(60, otherMacStage, wire.Attr{Type: 1, Mode: 0o644, Nlink: 1})
			f.cl.mu.Unlock()

			removed, err := f.drainer.SweepDrainStages(cutoff)
			if err != nil {
				t.Fatalf("SweepDrainStages: %v", err)
			}
			if removed != 2 {
				t.Fatalf("removed = %d, want 2", removed)
			}
			if f.cl.has(1, oldRootStage) || f.cl.has(60, oldNestedStage) {
				t.Fatal("old orphan stages were not removed")
			}
			if !f.cl.has(1, newRootStage) || !f.cl.has(60, otherMacStage) {
				t.Fatal("newer or other-Mac stage was wrongly deleted")
			}
			assertFuseRootUntouched(t, root)
		})
	}
}

func TestPublishPathDirectStreamerAndStreamFinish(t *testing.T) {
	t.Setenv("JM_SPOOL_STREAM_DRAIN", "1")
	origMin, origMargin, origHead := spoolStreamMinSize, spoolSealMargin, spoolSealHeadReserve
	spoolStreamMinSize = 1 << 20
	spoolSealMargin = 256 << 10
	spoolSealHeadReserve = 256 << 10
	t.Cleanup(func() {
		spoolStreamMinSize, spoolSealMargin, spoolSealHeadReserve = origMin, origMargin, origHead
	})
	for _, tc := range []struct {
		name     string
		fuseRoot func(t *testing.T) string
	}{
		{"empty_fuseroot", func(t *testing.T) string { return "" }},
		{"nonexistent_fuseroot", func(t *testing.T) string { return filepath.Join(t.TempDir(), "nonexistent", "must-not-touch") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := tc.fuseRoot(t)
			f := newPubDirectFixture(t, root)
			f.drainer.streamer = &streamer{sessions: map[int64]*streamSession{}}
			t.Cleanup(f.drainer.closeAllStreamSessions)

			// 1. On an active engine route, sessionFor keeps streaming FUSE-only so
			// below-punch reads/rewrites never hit raw os.* on FuseRoot or CWD;
			// the whole-file drainer publishes the file cleanly instead.
			total := int64(2<<20) + 12345
			for _, nfsPath := range []string{"stream_root.mov", "sub/stream_nested.mov"} {
				payload := patternedPayload(int(total), 11)
				// A finished upload needs the name in the mirror.
				if err := f.h.store.Insert(metadata.MakeEntry(nfsPath, false, total, time.Now(), f.h.nextSyntheticInode())); err != nil {
					t.Fatal(err)
				}
				e, err := f.spool.OpenWrite(nfsPath)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := e.WriteAt(payload, 0); err != nil {
					t.Fatal(err)
				}
				f.drainer.streamEntryOnce(e)
				if e.PunchedEnd() != 0 {
					t.Fatalf("%s: streamer unexpectedly punched %d bytes on engine route", nfsPath, e.PunchedEnd())
				}
				e.mu.RLock()
				gotDest := e.streamDest
				e.mu.RUnlock()
				if gotDest != "" {
					t.Fatalf("%s: streamer unexpectedly set streamDest=%q on engine route", nfsPath, gotDest)
				}
				// Head read and head rewrite must succeed without touching FuseRoot/CWD.
				rf := &spoolReadFile{name: nfsPath, entry: e}
				head := make([]byte, 16)
				if _, err := rf.ReadAt(head, 0); err != nil {
					rf.Close()
					t.Fatalf("%s: head read failed: %v", nfsPath, err)
				}
				rf.Close()
				if !bytes.Equal(head, payload[:16]) {
					t.Fatalf("%s: head read mismatch", nfsPath)
				}
				newHead := []byte("REWRITTEN-HEADER")
				if _, err := e.WriteAt(newHead, 0); err != nil {
					t.Fatalf("%s: head rewrite failed: %v", nfsPath, err)
				}
				copy(payload[:len(newHead)], newHead)
				if err := e.Close(); err != nil {
					t.Fatal(err)
				}
				drainAllOnce(t, f.drainer, 1)

				got, ok := f.cl.fileBytes(nfsPath)
				if !ok || !bytes.Equal(got, payload) {
					t.Fatalf("%s: published bytes ok=%v len=%d want=%d", nfsPath, ok, len(got), len(payload))
				}
				if open := f.cl.openCount(); open != 0 {
					t.Fatalf("%s: leaked handles: %d", nfsPath, open)
				}
			}

			// 2. finishStreamRoute RENAME_NOREPLACE refuses to clobber an existing file.
			rt := f.drainer.nsRoute()
			existingBytes := []byte("do-not-clobber")
			f.cl.mu.Lock()
			ea := f.cl.add(60, "taken.mov", wire.Attr{Type: 1, Mode: 0o644, Nlink: 1, Size: uint64(len(existingBytes))})
			f.cl.data[ea.Inode] = append([]byte(nil), existingBytes...)
			ta := f.cl.add(60, ".juicemount-streaming-99-taken.mov", wire.Attr{Type: 1, Mode: 0o644, Nlink: 1, Size: 7})
			f.cl.data[ta.Inode] = []byte("newcopy")
			f.cl.mu.Unlock()

			eStub, err := f.spool.OpenWrite("w/taken.mov")
			if err != nil {
				t.Fatal(err)
			}
			defer eStub.Close()
			tempP := filepath.Join(root, "w/.juicemount-streaming-99-taken.mov")
			realP := filepath.Join(root, "w/taken.mov")
			if err := f.drainer.finishStreamRoute(rt, eStub, tempP, realP); !errors.Is(err, syscall.EEXIST) {
				t.Fatalf("finishStreamRoute over existing = %v, want EEXIST", err)
			}
			if got, _ := f.cl.fileBytes("w/taken.mov"); !bytes.Equal(got, existingBytes) {
				t.Fatalf("existing file was clobbered: %q", got)
			}

			// 3. rollbackStreamRoute removes temp file on DirectEngine and clears StreamDest.
			eStub.SetStreamDest(tempP)
			if err := f.drainer.rollbackStreamRoute(rt, eStub, tempP); err != nil {
				t.Fatalf("rollbackStreamRoute: %v", err)
			}
			if f.cl.has(60, ".juicemount-streaming-99-taken.mov") {
				t.Fatal("rollbackStreamRoute left temp file behind on engine")
			}
			if got := eStub.StreamDestPath(); got != "" {
				t.Fatalf("StreamDest = %q after rollback, want empty", got)
			}
			assertFuseRootUntouched(t, root)
		})
	}
}

func TestPublishPathDirectDispatchLoopWithoutFUSEIdentity(t *testing.T) {
	t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
	root := filepath.Join(t.TempDir(), "nonexistent", "must-not-touch")
	f := newPubDirectFixture(t, root)
	f.drainer.dirInodes = nil // synthetic dir inode -> WriteEngine.Mkdir

	ino := f.h.nextSyntheticInode()
	if err := f.spool.addPendingDir("w/qdir", ino); err != nil {
		t.Fatal(err)
	}
	dirEnt := metadata.MakeEntry("w/qdir", true, 0, time.Now(), ino)
	dirEnt.LocalOnly = true
	if err := f.h.store.Insert(dirEnt); err != nil {
		t.Fatal(err)
	}
	if err := f.spool.Meta().PutPendingSymlink("w/qdir/qlink", "target-val"); err != nil {
		t.Fatal(err)
	}
	payload := []byte("queued-file-over-direct-engine")
	e := f.createSpooledFile(t, "w/qdir/qfile.txt", payload, 0o644)

	plain := t.TempDir()
	pin.SetFUSEIdentityPath(plain)
	t.Cleanup(pin.ResetFUSEIdentityForTest)
	if pin.FUSEIdentityOK() {
		t.Skip("identity gate cannot be armed in this environment")
	}

	f.drainer.Start()
	if !pollUntil(t, 5*time.Second, func() bool {
		dirs, _ := f.spool.Meta().ListPendingDirs()
		links, _ := f.spool.Meta().ListPendingSymlinks()
		row, _ := f.spool.Meta().Get(e.ID())
		return len(dirs) == 0 && len(links) == 0 && row != nil && row.DrainState == metadata.DrainDone
	}) {
		t.Fatal("dispatchLoop did not drain queued dir, symlink, and file on DirectEngine without FUSE identity")
	}
	if got, ok := f.cl.fileBytes("w/qdir/qfile.txt"); !ok || !bytes.Equal(got, payload) {
		t.Fatalf("queued file bytes ok=%v got=%q want=%q", ok, got, payload)
	}
	if !f.cl.has(60, "qdir") {
		t.Fatal("queued dir missing")
	}
	qdir := f.cl.children[60]["qdir"]
	qlink := f.cl.children[qdir]["qlink"]
	if qlink == 0 || f.cl.links[qlink] != "target-val" {
		t.Fatalf("queued symlink missing: ino=%d target=%q", qlink, f.cl.links[qlink])
	}
	if open := f.cl.openCount(); open != 0 {
		t.Fatalf("leaked handles: %d", open)
	}
	assertFuseRootUntouched(t, root)
}

func TestPublishPathHybridCompleteAndDoorDropGate(t *testing.T) {
	t.Run("staged_root_and_direct_publish_complete_with_dev_zero", func(t *testing.T) {
		useSpoolFixtureMutationBound(t)
		root := t.TempDir()
		if err := os.MkdirAll(filepath.Join(root, "w"), 0o755); err != nil {
			t.Fatal(err)
		}
		cl := newPubDoorClient()
		door := &hDoor{}
		door.setClient(cl)
		he := newHybridEngine(NewFUSEEngine(root), door, WithMetaOverDoor(true), WithWritesOverDoor(true), WithControlOverDoor(true))
		t.Cleanup(func() { _ = he.Close() })
		store := newMetaPathStore(t)
		h := NewHandler(store, root, WithEngine(he))
		t.Cleanup(func() { h.StopHandler() })
		if err := metadata.InitSpoolSchema(store.DB()); err != nil {
			t.Fatal(err)
		}
		spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
		if err != nil {
			t.Fatal(err)
		}
		spool.capCeiling.Store(int64(1) << 50)
		spool.diskAvailAt.Store(time.Now().UnixNano())
		d, err := NewDrainer(spool, DrainerConfig{FuseRoot: root, Engine: he, BackoffBase: 5 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		h.SetSpool(spool, d)
		t.Cleanup(func() { d.Stop(5 * time.Second) })

		addFile := func(nfsPath string, data []byte) *SpoolEntry {
			ent := metadata.MakeEntry(nfsPath, false, int64(len(data)), time.Now().Truncate(time.Second), h.nextSyntheticInode())
			ent.Mode = 0o644
			ent.LocalOnly = true
			if err := store.Insert(ent); err != nil {
				t.Fatal(err)
			}
			e, err := spool.OpenWrite(nfsPath)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := e.WriteAt(data, 0); err != nil {
				t.Fatal(err)
			}
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			return e
		}

		// Staged nested + staged root-level drains (door Dev == 0 must not abort).
		t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
		d.direct = nil
		p1 := patternedPayload(3000, 13)
		p2 := patternedPayload(1500, 14)
		e1 := addFile("w/hybrid_staged.bin", p1)
		e2 := addFile("hybrid_root.bin", p2)
		drainAllOnce(t, d, 2)

		for _, item := range []struct {
			path string
			id   int64
			want []byte
		}{
			{"w/hybrid_staged.bin", e1.ID(), p1},
			{"hybrid_root.bin", e2.ID(), p2},
		} {
			if row, _ := spool.Meta().Get(item.id); row == nil || row.DrainState != metadata.DrainDone {
				t.Fatalf("%s: row=%+v, want done", item.path, row)
			}
			if got, ok := cl.fileBytes(item.path); !ok || !bytes.Equal(got, item.want) {
				t.Fatalf("%s: door bytes ok=%v len=%d want=%d", item.path, ok, len(got), len(item.want))
			}
		}

		// Direct publish on HybridEngine (using fake juicefs on root + door stat).
		t.Setenv("JM_DRAIN_DIRECT_CREATE", "1")
		d.direct = newDirectPublisher(newEngineJFSControl(root, he))
		fake := withFakeCreateFiles(t, d)
		var st syscall.Stat_t
		if err := syscall.Stat(filepath.Join(root, "w"), &st); err != nil {
			t.Fatal(err)
		}
		origSend := d.direct.send
		d.direct.send = func(files []jfsNewFile) ([]jfsCreated, error) {
			for i := range files {
				files[i].parent = uint64(st.Ino)
			}
			return origSend(files)
		}
		e3 := addFile("w/hybrid_direct.xmp", patternedPayload(1024, 15))
		drainOnce(t, d)
		if fake.count() != 1 {
			t.Fatalf("direct messages = %d, want 1", fake.count())
		}
		if row, _ := spool.Meta().Get(e3.ID()); row == nil || row.DrainState != metadata.DrainDone {
			t.Fatalf("hybrid direct row = %+v, want done", row)
		}
		if open := cl.openCount(); open != 0 {
			t.Fatalf("leaked handles: %d", open)
		}
	})

	t.Run("door_drop_blocks_writes_to_plain_directory", func(t *testing.T) {
		t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
		t.Setenv("JM_SPOOL_STREAM_DRAIN", "1")
		useSpoolFixtureMutationBound(t)
		plain := t.TempDir()
		pin.SetFUSEIdentityPath(plain)
		t.Cleanup(pin.ResetFUSEIdentityForTest)
		if pin.FUSEIdentityOK() {
			t.Skip("identity gate cannot be armed in this environment")
		}

		cl := newPubDoorClient()
		door := &hDoor{}
		door.setClient(cl)
		he := newHybridEngine(NewFUSEEngine(plain), door, WithMetaOverDoor(true), WithWritesOverDoor(true))
		t.Cleanup(func() { _ = he.Close() })
		store := newMetaPathStore(t)
		h := NewHandler(store, plain, WithEngine(he))
		t.Cleanup(func() { h.StopHandler() })
		if err := metadata.InitSpoolSchema(store.DB()); err != nil {
			t.Fatal(err)
		}
		spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
		if err != nil {
			t.Fatal(err)
		}
		spool.capCeiling.Store(int64(1) << 50)
		spool.diskAvailAt.Store(time.Now().UnixNano())
		d, err := NewDrainer(spool, DrainerConfig{FuseRoot: plain, Engine: he, BackoffBase: 5 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		h.SetSpool(spool, d)
		d.streamer = &streamer{sessions: map[int64]*streamSession{}}
		t.Cleanup(func() {
			d.closeAllStreamSessions()
			d.Stop(5 * time.Second)
		})

		// Capture route while door is up, then drop the door before draining!
		rtBeforeDrop := d.nsRoute()
		if !rtBeforeDrop.active() {
			t.Fatal("expected active route before door drop")
		}
		door.setClient(nil)

		// 1. Mid-operation door drop during staged drain (using captured active rt).
		e1, err := spool.OpenWrite("blocked.bin")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e1.WriteAt([]byte("must-not-hit-plain-dir"), 0); err != nil {
			t.Fatal(err)
		}
		if err := e1.Close(); err != nil {
			t.Fatal(err)
		}
		if ok, err := spool.Meta().MarkDraining(e1.ID()); err != nil || !ok {
			t.Fatalf("claim: %v %v", ok, err)
		}
		row1, err := spool.Meta().Get(e1.ID())
		if err != nil {
			t.Fatal(err)
		}
		d.drainOneRoute(rtBeforeDrop, row1)
		if rowAfter, _ := spool.Meta().Get(e1.ID()); rowAfter == nil || rowAfter.DrainState != metadata.DrainReady {
			t.Fatalf("mid-drop row=%+v, want requeued ready", rowAfter)
		}

		// 2. Post-drop staged drain (rt inactive -> FUSEIdentityOK gate blocks).
		d.drainOne(row1)

		// 3. Streamer with door dropped -> blocked by V2.3 G0 gate.
		origMin, origMargin, origHead := spoolStreamMinSize, spoolSealMargin, spoolSealHeadReserve
		spoolStreamMinSize = 1 << 20
		spoolSealMargin = 256 << 10
		spoolSealHeadReserve = 256 << 10
		t.Cleanup(func() {
			spoolStreamMinSize, spoolSealMargin, spoolSealHeadReserve = origMin, origMargin, origHead
		})
		eStream, err := spool.OpenWrite("stream_blocked.mov")
		if err != nil {
			t.Fatal(err)
		}
		defer eStream.Close()
		total := int64(2 << 20)
		if _, err := eStream.WriteAt(patternedPayload(int(total), 17), 0); err != nil {
			t.Fatal(err)
		}
		d.streamEntryOnce(eStream)
		if eStream.PunchedEnd() != 0 {
			t.Fatalf("streamer punched %d bytes with door down on plain dir", eStream.PunchedEnd())
		}

		// Plain directory must remain completely empty!
		ents, err := os.ReadDir(plain)
		if err != nil {
			t.Fatal(err)
		}
		if len(ents) != 0 {
			t.Fatalf("V2.3 G0 violated: files written into plain directory: %v", ents)
		}
	})
}

func itoa64(v int64) string {
	return string(bytes.TrimSpace([]byte(fmtInt(v, 10))))
}

func hex64(v int64) string {
	return fmtInt(v, 16)
}

func fmtInt(v int64, base int) string {
	const digits = "0123456789abcdef"
	if v == 0 {
		return "0"
	}
	var buf [32]byte
	i := len(buf)
	u := uint64(v)
	for u > 0 {
		i--
		buf[i] = digits[u%uint64(base)]
		u /= uint64(base)
	}
	return string(buf[i:])
}

// ---- Round-1 blind review regressions ---------------------------------------

func TestPublishPathDirectDoorDownNeverTouchesDiskOrCWD(t *testing.T) {
	t.Setenv("JM_DRAIN_DIRECT_CREATE", "0")
	t.Setenv("JM_SPOOL_STREAM_DRAIN", "1")
	origMin, origMargin, origHead := spoolStreamMinSize, spoolSealMargin, spoolSealHeadReserve
	spoolStreamMinSize = 1 << 20
	spoolSealMargin = 256 << 10
	spoolSealHeadReserve = 256 << 10
	t.Cleanup(func() {
		spoolStreamMinSize, spoolSealMargin, spoolSealHeadReserve = origMin, origMargin, origHead
	})

	runCase := func(t *testing.T, fuseRoot string, checkDir string) {
		t.Helper()
		useSpoolFixtureMutationBound(t)
		src := newDSource(nil, enginehost.Status{State: enginehost.StateStarting})
		eng := newDirectEngine(src)
		t.Cleanup(func() { _ = eng.Close() })
		store := newMetaPathStore(t)
		h := NewHandler(store, fuseRoot, WithEngine(eng))
		t.Cleanup(func() { h.StopHandler() })
		if err := metadata.InitSpoolSchema(store.DB()); err != nil {
			t.Fatal(err)
		}
		spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
		if err != nil {
			t.Fatal(err)
		}
		spool.capCeiling.Store(int64(1) << 50)
		spool.diskAvailAt.Store(time.Now().UnixNano())
		d, err := NewDrainer(spool, DrainerConfig{
			FuseRoot:     fuseRoot,
			Engine:       eng,
			BackoffBase:  5 * time.Millisecond,
			PollFallback: 20 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		h.SetSpool(spool, d)
		d.streamer = &streamer{sessions: map[int64]*streamSession{}}
		t.Cleanup(func() {
			d.closeAllStreamSessions()
			d.Stop(5 * time.Second)
		})

		rt := d.nsRoute()
		if !rt.active() || rt.ready() {
			t.Fatalf("DirectEngine door-down route: active=%v ready=%v, want active=true ready=false", rt.active(), rt.ready())
		}
		if err := h.fsMkdirAll("leaked_dir/sub", 0o755); !errors.Is(err, syscall.EIO) {
			t.Fatalf("fsMkdirAll door-down = %v, want EIO", err)
		}
		if err := spool.Meta().PutPendingSymlink("leaked_link", "target"); err != nil {
			t.Fatal(err)
		}
		if !d.materializePendingSymlinks() {
			t.Fatal("materializePendingSymlinks returned done while DirectEngine door is down")
		}

		// Direct drainOneRoute while door is down -> requeued, nothing written to disk/CWD.
		e, err := spool.OpenWrite("sub/leaked.bin")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.WriteAt([]byte("must-never-touch-disk"), 0); err != nil {
			t.Fatal(err)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		if ok, err := spool.Meta().MarkDraining(e.ID()); err != nil || !ok {
			t.Fatalf("claim: %v %v", ok, err)
		}
		row, err := spool.Meta().Get(e.ID())
		if err != nil {
			t.Fatal(err)
		}
		d.drainOneRoute(rt, row)
		if after, _ := spool.Meta().Get(e.ID()); after == nil || after.DrainState != metadata.DrainReady || after.DrainAttempts != 0 {
			t.Fatalf("door-down row = %+v, want ready with 0 attempts", after)
		}

		// SweepDrainStages while door is down -> skips without touching disk/CWD.
		if removed, err := d.SweepDrainStages(time.Now().Add(time.Hour)); err != nil || removed != 0 {
			t.Fatalf("SweepDrainStages door-down = %d, %v", removed, err)
		}

		// Streamer sessionFor while door is down -> skips without touching disk/CWD.
		eStream, err := spool.OpenWrite("stream/leaked.mov")
		if err != nil {
			t.Fatal(err)
		}
		defer eStream.Close()
		if _, err := eStream.WriteAt(patternedPayload(2<<20, 19), 0); err != nil {
			t.Fatal(err)
		}
		d.streamEntryOnce(eStream)
		if eStream.PunchedEnd() != 0 {
			t.Fatalf("streamer punched %d bytes while DirectEngine door is down", eStream.PunchedEnd())
		}

		// dispatchLoop parks cleanly without dispatching or clearing identity pause.
		d.noteIdentityPause("door down")
		d.Start()
		time.Sleep(100 * time.Millisecond)
		if after, _ := spool.Meta().Get(e.ID()); after == nil || after.DrainState != metadata.DrainReady {
			t.Fatalf("dispatchLoop dispatched row while DirectEngine door is down: %+v", after)
		}
		d.Stop(5 * time.Second)

		if checkDir == fuseRoot && fuseRoot != "" {
			assertFuseRootUntouched(t, fuseRoot)
		} else {
			ents, err := os.ReadDir(checkDir)
			if err != nil {
				t.Fatal(err)
			}
			if len(ents) != 0 {
				t.Fatalf("files leaked into CWD %q while DirectEngine door is down: %v", checkDir, ents)
			}
		}
	}

	t.Run("nonexistent_fuseroot", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "must-not-touch")
		runCase(t, root, root)
	})
	t.Run("empty_fuseroot_cwd", func(t *testing.T) {
		cwd := t.TempDir()
		t.Chdir(cwd)
		runCase(t, "", cwd)
	})
}

func TestPublishPathSweepDrainStagesRespectsFUSEIdentityGate(t *testing.T) {
	plain := t.TempDir()
	spool, d := newTestDrainer(t, DrainerConfig{})
	d.fuseRoot = plain
	e := writeSpoolEntry(t, spool, "root.bin", []byte("x"))
	inst, persisted := d.instanceID()
	if !persisted {
		t.Fatal("instance ID not persisted")
	}
	cutoff := time.Now()
	oldTs := cutoff.Add(-time.Minute).UnixNano()
	stageName := drainStagePrefix + inst + "-" + itoa64(e.ID()) + "-" + hex64(oldTs) + "-1-root.bin"
	stagePath := filepath.Join(plain, stageName)
	if err := os.WriteFile(stagePath, []byte("keep-me"), 0o644); err != nil {
		t.Fatal(err)
	}
	pin.SetFUSEIdentityPath(plain)
	t.Cleanup(pin.ResetFUSEIdentityForTest)
	if pin.FUSEIdentityOK() {
		t.Skip("identity gate cannot be armed in this environment")
	}
	removed, err := d.SweepDrainStages(cutoff)
	if err != nil || removed != 0 {
		t.Fatalf("SweepDrainStages on plain dir = %d, %v, want 0, nil", removed, err)
	}
	if _, err := os.Stat(stagePath); err != nil {
		t.Fatalf("stage file in plain dir was deleted despite failed FUSE identity gate: %v", err)
	}
}

func TestPublishPathHybridDirectOlderRowAndUnmountedFUSE(t *testing.T) {
	t.Run("olderRowInstalledDest_matches_fuse_dev_against_door_dev_zero", func(t *testing.T) {
		t.Setenv("JM_DRAIN_DIRECT_CREATE", "1")
		useSpoolFixtureMutationBound(t)
		root := t.TempDir()
		if err := os.MkdirAll(filepath.Join(root, "w"), 0o755); err != nil {
			t.Fatal(err)
		}
		cl := newPubDoorClient()
		door := &hDoor{}
		door.setClient(cl)
		he := newHybridEngine(NewFUSEEngine(root), door, WithMetaOverDoor(true), WithWritesOverDoor(true), WithControlOverDoor(true))
		t.Cleanup(func() { _ = he.Close() })
		store := newMetaPathStore(t)
		h := NewHandler(store, root, WithEngine(he))
		t.Cleanup(func() { h.StopHandler() })
		if err := metadata.InitSpoolSchema(store.DB()); err != nil {
			t.Fatal(err)
		}
		spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
		if err != nil {
			t.Fatal(err)
		}
		d, err := NewDrainer(spool, DrainerConfig{FuseRoot: root, Engine: he})
		if err != nil {
			t.Fatal(err)
		}
		h.SetSpool(spool, d)
		t.Cleanup(func() { d.Stop(5 * time.Second) })

		// Older unfinished row recorded with non-zero FUSE dev; door Lstat shows Dev 0.
		cl.mu.Lock()
		a := cl.add(60, "race.xmp", wire.Attr{Type: 1, Mode: 0o644, Nlink: 1, Size: 5})
		cl.data[a.Inode] = []byte("hello")
		cl.mu.Unlock()
		older := writeSpoolEntry(t, spool, "w/race.xmp", []byte("hello"))
		d.recordInstalledIdentity(older.ID(), 99999, a.Inode)
		newer := &metadata.SpoolRow{ID: older.ID() + 1, NFSPath: "w/race.xmp"}
		if !d.olderRowInstalledDestRoute(d.nsRoute(), newer, filepath.Join(root, "w/race.xmp"), false) {
			t.Fatal("olderRowInstalledDestRoute failed to match FUSE dev against door Dev 0")
		}
	})

	t.Run("direct_publish_completes_over_door_when_fuse_unmounted", func(t *testing.T) {
		t.Setenv("JM_DRAIN_DIRECT_CREATE", "1")
		useSpoolFixtureMutationBound(t)
		plain := t.TempDir()
		pin.SetFUSEIdentityPath(plain)
		t.Cleanup(pin.ResetFUSEIdentityForTest)
		if pin.FUSEIdentityOK() {
			t.Skip("identity gate cannot be armed in this environment")
		}
		cl := newPubDoorClient()
		door := &hDoor{}
		door.setClient(cl)
		he := newHybridEngine(NewFUSEEngine(plain), door, WithMetaOverDoor(true), WithWritesOverDoor(true), WithControlOverDoor(true))
		t.Cleanup(func() { _ = he.Close() })
		store := newMetaPathStore(t)
		h := NewHandler(store, plain, WithEngine(he))
		t.Cleanup(func() { h.StopHandler() })
		if err := metadata.InitSpoolSchema(store.DB()); err != nil {
			t.Fatal(err)
		}
		spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
		if err != nil {
			t.Fatal(err)
		}
		spool.capCeiling.Store(int64(1) << 50)
		spool.diskAvailAt.Store(time.Now().UnixNano())
		d, err := NewDrainer(spool, DrainerConfig{FuseRoot: plain, Engine: he, BackoffBase: 5 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		h.SetSpool(spool, d)
		t.Cleanup(func() { d.Stop(5 * time.Second) })

		payload := patternedPayload(2048, 21)
		ent := metadata.MakeEntry("w/unmounted.xmp", false, int64(len(payload)), time.Now().Truncate(time.Second), h.nextSyntheticInode())
		ent.Mode = 0o644
		ent.LocalOnly = true
		if err := store.Insert(ent); err != nil {
			t.Fatal(err)
		}
		e, err := spool.OpenWrite("w/unmounted.xmp")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.WriteAt(payload, 0); err != nil {
			t.Fatal(err)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		drainOnce(t, d)

		if row, _ := spool.Meta().Get(e.ID()); row == nil || row.DrainState != metadata.DrainDone {
			t.Fatalf("hybrid direct publish with unmounted FUSE row = %+v, want done", row)
		}
		if got, ok := cl.fileBytes("w/unmounted.xmp"); !ok || !bytes.Equal(got, payload) {
			t.Fatalf("door bytes ok=%v len=%d want=%d", ok, len(got), len(payload))
		}
		if ents, err := os.ReadDir(plain); err != nil || len(ents) != 0 {
			t.Fatalf("unmounted plain dir was touched: ents=%v err=%v", ents, err)
		}
		if open := cl.openCount(); open != 0 {
			t.Fatalf("leaked handles: %d", open)
		}
	})
}

type chunkedEOFReadFile struct {
	data  []byte
	calls []int
}

func (f *chunkedEOFReadFile) ReadAt(p []byte, off int64) (int, error) {
	f.calls = append(f.calls, len(p))
	if off >= int64(len(f.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.data[off:])
	if off+int64(n) >= int64(len(f.data)) {
		return n, io.EOF
	}
	return n, nil
}
func (f *chunkedEOFReadFile) Stat() (os.FileInfo, error) { return nil, nil }
func (f *chunkedEOFReadFile) Close() error               { return nil }

func TestPublishPathReaderAtVerifierChunkingAndEOF(t *testing.T) {
	// > 4 MiB payload exercises chunked ReadAt AND exact-EOF (n == len(p), io.EOF) return.
	payload := patternedPayload(streamVerifyReadChunk+123456, 23)
	rf := &chunkedEOFReadFile{data: payload}
	if err := (readerAtVerifier{f: rf}).verifyChunk(0, payload); err != nil {
		t.Fatalf("verifyChunk failed on chunked exact-EOF reader: %v", err)
	}
	if len(rf.calls) != 2 || rf.calls[0] != streamVerifyReadChunk || rf.calls[1] != 123456 {
		t.Fatalf("ReadAt chunk sizes = %v, want [%d 123456]", rf.calls, streamVerifyReadChunk)
	}
	// Truncated file (short read + EOF) must still fail.
	short := &chunkedEOFReadFile{data: payload[:len(payload)-1]}
	if err := (readerAtVerifier{f: short}).verifyChunk(0, payload); err == nil {
		t.Fatal("verifyChunk accepted truncated read")
	}
	// Byte mismatch must fail.
	bad := append([]byte(nil), payload...)
	bad[streamVerifyReadChunk+7] ^= 0xff
	if err := (readerAtVerifier{f: &chunkedEOFReadFile{data: bad}}).verifyChunk(0, payload); err == nil {
		t.Fatal("verifyChunk accepted corrupted chunk")
	}
}

func TestPublishPathCreateExclusiveResolvedRefPath(t *testing.T) {
	f := newPubDirectFixture(t, "")
	rt := f.drainer.nsRoute()
	// "la" is a symlink to "a" in newMutClient().
	wf, _, err := f.drainer.nsCreateExclusive(rt, "la/created.bin", 0o644)
	if err != nil {
		t.Fatalf("nsCreateExclusive via symlink parent: %v", err)
	}
	defer wf.Close()
	ewf, ok := wf.(*engineWriteFile)
	if !ok {
		t.Fatalf("got %T, want *engineWriteFile", wf)
	}
	if ewf.ref.RelPath != "a/created.bin" {
		t.Fatalf("ref.RelPath = %q, want resolved symlink-free %q", ewf.ref.RelPath, "a/created.bin")
	}
}

func TestPublishPathStageZeroInoRefusesMatch(t *testing.T) {
	f := newPubDirectFixture(t, "")
	rt := f.drainer.nsRoute()
	stage := &drainStage{d: f.drainer, rt: rt, path: "f", dev: 0, ino: 0}
	if stageAtName(stage, "f") {
		t.Fatal("stageAtName matched when stage.ino == 0")
	}
	// Must not panic or unlink when stage.ino == 0.
	stage.discard()
	if _, err := f.drainer.nsStat(rt, "f", false); err != nil {
		t.Fatalf("stage.discard with ino == 0 removed file: %v", err)
	}
}

func TestPublishPathHybridDoorFlapBackingIdentityAndOlderRow(t *testing.T) {
	// backingIdentityMatches reconciles door Dev 0 against FUSE Dev across a door flap.
	if !backingIdentityMatches(2049, 42, "0:42") {
		t.Fatal("expected FUSE dev to match door dev 0 on same inode")
	}
	if !backingIdentityMatches(0, 42, "2049:42") {
		t.Fatal("expected door dev 0 to match FUSE dev on same inode")
	}
	if backingIdentityMatches(2049, 42, "2050:42") {
		t.Fatal("different non-zero devs must not match")
	}
	if backingIdentityMatches(0, 42, "0:43") {
		t.Fatal("different inodes must not match")
	}
	if backingIdentityMatches(0, 0, "2049:0") || backingIdentityMatches(2049, 0, "0:0") {
		t.Fatal("zero inode must never match")
	}

	// olderRowInstalledDestRoute recognizes an older row installed over the door
	// (dev 0) even after the door drops and the newer row stats via FUSE (!rt.active()).
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "w"), 0o755); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(root, "w/flap.xmp")
	if err := os.WriteFile(dest, []byte("older"), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Lstat(dest)
	if err != nil {
		t.Fatal(err)
	}
	st := fi.Sys().(*syscall.Stat_t)

	door := &hDoor{}
	he := newHybridEngine(NewFUSEEngine(root), door, WithMetaOverDoor(true), WithWritesOverDoor(true))
	t.Cleanup(func() { _ = he.Close() })
	store := newMetaPathStore(t)
	h := NewHandler(store, root, WithEngine(he))
	t.Cleanup(func() { h.StopHandler() })
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	spool, err := NewSpoolStore(t.TempDir(), 0, metadata.NewSpoolStore(store.DB()))
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewDrainer(spool, DrainerConfig{FuseRoot: root, Workers: 1, Engine: he})
	if err != nil {
		t.Fatal(err)
	}
	h.SetSpool(spool, d)
	if d.nsRoute().active() {
		t.Fatal("expected inactive route with door down")
	}
	older := writeSpoolEntry(t, spool, "w/flap.xmp", []byte("older"))
	newerRow := &metadata.SpoolRow{ID: older.ID() + 1, NFSPath: "w/flap.xmp"}
	d.recordInstalledIdentity(older.ID(), 0, uint64(st.Ino))
	if !d.olderRowInstalledDestRoute(d.nsRoute(), newerRow, dest, false) {
		t.Fatal("olderRowInstalledDestRoute failed to match door dev 0 after door drop to FUSE")
	}
}
