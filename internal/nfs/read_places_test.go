package nfs

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/memfs"
	"github.com/go-git/go-billy/v5/util"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// askingFS has one file. Its READs may ask the server first, and may wait in the
// read itself.
type askingFS struct {
	billy.Filesystem
	ask  func() error
	read func()
	far  bool // the READs wait for a far server: they give their places back first
}

type askingFile struct {
	billy.File
	fs    *askingFS
	leave func()
}

func (f *askingFile) GiveReadPlace(leave func()) { f.leave = leave }

func (f *askingFS) Open(name string) (billy.File, error) {
	fh, err := f.Filesystem.Open(name)
	return &askingFile{File: fh, fs: f}, err
}

func (f *askingFile) ServerQuestion(uint64, uint32) func() error {
	if f.fs.ask == nil {
		return nil
	}
	return f.fs.ask
}

func (f *askingFile) ReadAt(p []byte, off int64) (int, error) {
	if f.fs.far && f.leave != nil {
		f.leave()
	}
	if f.fs.read != nil {
		f.fs.read()
	}
	return f.File.ReadAt(p, off)
}

type readStorm struct {
	server *Server
	conn   net.Conn
}

func newReadStorm(t *testing.T, fs *askingFS) *readStorm {
	t.Helper()
	fs.Filesystem = memfs.New()
	if err := util.WriteFile(fs.Filesystem, "f.bin", []byte("the bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Handler: &mockHandler{fs: fs}}
	go func() { _ = s.Serve(ln) }()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(); _ = ln.Close() })
	return &readStorm{s, c}
}

// leftNothing: no READ waits, holds a place or is noted as running. A READ gives its
// place back a moment after its answer.
func (s *readStorm) leftNothing(t *testing.T) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		inflightMu.Lock()
		noted := len(inflightMap)
		inflightMu.Unlock()
		waiting, places := s.server.readsWaiting.Load(), len(s.server.dataReadSem)
		if noted == 0 && waiting == 0 && places == 0 {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("%d calls are noted as running, %d wait, %d places are taken", noted, waiting, places)
		}
	}
}

func (s *readStorm) send(t *testing.T, xid, proc uint32, args any) {
	t.Helper()
	var b bytes.Buffer
	for _, v := range []uint32{xid, 0, 2, nfsServiceID, 3, proc, 0, 0, 0, 0} {
		_ = binary.Write(&b, binary.BigEndian, v)
	}
	if err := xdr.Write(&b, args); err != nil {
		t.Fatal(err)
	}
	head := binary.BigEndian.AppendUint32(nil, uint32(b.Len())|1<<31)
	if _, err := s.conn.Write(append(head, b.Bytes()...)); err != nil {
		t.Fatal(err)
	}
}

func (s *readStorm) reads(t *testing.T, n int) {
	for i := range n {
		s.send(t, uint32(i+1), uint32(NFSProcedureRead), nfsReadArgs{Handle: []byte{1}, Count: 64})
	}
}

// answer returns the xid and the status of the next answer.
func (s *readStorm) answer(t *testing.T) (uint32, NFSStatus) {
	t.Helper()
	_ = s.conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	var head [4]byte
	if _, err := io.ReadFull(s.conn, head[:]); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, binary.BigEndian.Uint32(head[:])&^(1<<31))
	if _, err := io.ReadFull(s.conn, b); err != nil {
		t.Fatal(err)
	}
	if len(b) < 28 { // NULL has no status
		return binary.BigEndian.Uint32(b), NFSStatusOk
	}
	return binary.BigEndian.Uint32(b), NFSStatus(binary.BigEndian.Uint32(b[24:]))
}

// Hundreds of READs come at the same moment. None is told "try later", no more
// than the places run at once, and calls that are not READs are answered
// meanwhile.
func TestManyReadsWaitForAPlace(t *testing.T) {
	const n = 700
	var now, most atomic.Int64
	release := make(chan struct{})
	s := newReadStorm(t, &askingFS{read: func() {
		if at := now.Add(1); at > most.Load() {
			most.Store(at)
		}
		<-release
		now.Add(-1)
	}})
	s.reads(t, n)
	s.send(t, 9999, uint32(NFSProcedureNull), struct{}{})
	if xid, _ := s.answer(t); xid != 9999 {
		t.Fatalf("the connection stood still behind the READs: answer %d", xid)
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	for range n {
		if xid, status := s.answer(t); status != NFSStatusOk {
			t.Fatalf("READ %d: %v", xid, status)
		}
	}
	if most.Load() > DataReadRPCSemaphoreSize {
		t.Fatalf("%d at once", most.Load())
	}
	s.leftNothing(t)
}

// READs that ask the server hold no place: a READ beside them goes on.
func TestAReadThatAsksHoldsNoPlace(t *testing.T) {
	var asked atomic.Int64
	release := make(chan struct{})
	s := newReadStorm(t, &askingFS{ask: func() error {
		if asked.Add(1) <= 2*DataReadRPCSemaphoreSize {
			<-release
		}
		return nil
	}})
	s.reads(t, 2*DataReadRPCSemaphoreSize)
	for end := time.Now().Add(5 * time.Second); asked.Load() < 2*DataReadRPCSemaphoreSize; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("only %d READs ask at once", asked.Load())
		}
	}
	s.send(t, 7777, uint32(NFSProcedureRead), nfsReadArgs{Handle: []byte{1}, Count: 64})
	if xid, status := s.answer(t); xid != 7777 || status != NFSStatusOk {
		t.Fatalf("answer %d: %v", xid, status)
	}
	close(release)
	for range 2 * DataReadRPCSemaphoreSize {
		if xid, status := s.answer(t); status != NFSStatusOk {
			t.Fatalf("READ %d: %v", xid, status)
		}
	}
}

// Both bounds: too many READs wait, and a READ waits too long.
func TestReadsThatFindNoPlace(t *testing.T) {
	release := make(chan struct{})
	s := newReadStorm(t, &askingFS{read: func() { <-release }})
	const extra = 5
	s.reads(t, DataReadRPCSemaphoreSize+DataReadWaiting+extra)
	began := time.Now()
	for range extra {
		if _, status := s.answer(t); status != NFSStatusJukebox || time.Since(began) > readPlaceWait/2 {
			t.Fatalf("a READ over the bound: %v after %s", status, time.Since(began))
		}
	}
	for range DataReadWaiting {
		if _, status := s.answer(t); status != NFSStatusJukebox {
			t.Fatalf("a READ that waited too long: %v", status)
		}
	}
	if took := time.Since(began); took < readPlaceWait/2 || took > 4*readPlaceWait {
		t.Fatalf("they waited %s", took)
	}
	close(release)
	for range DataReadRPCSemaphoreSize {
		if _, status := s.answer(t); status != NFSStatusOk {
			t.Fatal(status)
		}
	}
	s.leftNothing(t)
}

// READs that wait for a far server give their places back: more of them than
// the server has places wait at once, a READ beside them is answered, and so is
// each of them when its bytes are there.
func TestAReadThatWaitsForAFarServerHoldsNoPlace(t *testing.T) {
	const n = 3 * DataReadRPCSemaphoreSize
	var waiting atomic.Int64
	release := make(chan struct{})
	fs := &askingFS{far: true}
	fs.read = func() {
		if waiting.Add(1) <= n {
			<-release
		}
	}
	s := newReadStorm(t, fs)
	s.reads(t, n)
	for end := time.Now().Add(5 * time.Second); waiting.Load() < n; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("only %d READs wait at once, with %d places", waiting.Load(), DataReadRPCSemaphoreSize)
		}
	}
	if places := len(s.server.dataReadSem); places != 0 {
		t.Fatalf("%d places are held by READs that only wait", places)
	}
	s.send(t, 7777, uint32(NFSProcedureRead), nfsReadArgs{Handle: []byte{1}, Count: 64})
	if xid, status := s.answer(t); xid != 7777 || status != NFSStatusOk {
		t.Fatalf("answer %d: %v", xid, status)
	}
	close(release)
	for range n {
		if xid, status := s.answer(t); status != NFSStatusOk {
			t.Fatalf("READ %d: %v", xid, status)
		}
	}
	s.leftNothing(t)
}

// A small READ has a buffer of its own length, and a long one a buffer of the
// pool: hundreds of small READs that wait must not keep 1 MiB each.
func TestASmallReadTakesNoBufferOfThePool(t *testing.T) {
	for _, count := range []uint32{1, 40_000, smallReadData} {
		data, giveBack := readData(count)
		if len(data) != int(count) || cap(data) != int(count) || giveBack != nil {
			t.Fatalf("a READ of %d bytes has a buffer of %d (cap %d), from the pool: %v", count, len(data), cap(data), giveBack != nil)
		}
	}
	data, giveBack := readData(smallReadData + 1)
	if len(data) != smallReadData+1 || cap(data) != 1<<20 || giveBack == nil {
		t.Fatalf("a READ of %d bytes: buffer of %d (cap %d), from the pool: %v", smallReadData+1, len(data), cap(data), giveBack != nil)
	}
	giveBack()
	if data, giveBack := readData(2 << 20); len(data) != 2<<20 || giveBack != nil {
		t.Fatalf("a READ of 2 MiB: %d bytes, from the pool: %v", len(data), giveBack != nil)
	}
}
