package nfs

import (
	"os"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// inPlaceWrite sends one WRITE of a byte with the stability how.
func (c *saveClient) inPlaceWrite(fh []byte, off uint64, how uint32) {
	c.inPlaceCall(&struct {
		rpc.Header
		FH         []byte
		Offset     uint64
		Count, How uint32
		Data       []byte
	}{inPlaceHeader(nfsc.NFSProc3Write), fh, off, 1, how, []byte{7}})
}

func (c *saveClient) inPlaceCommit(fh []byte) {
	c.inPlaceCall(&struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{inPlaceHeader(nfsc.NFSProc3Commit), fh, 0, 0})
}

func inPlaceHeader(proc uint32) rpc.Header {
	return rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: proc,
		Cred: rpc.NewAuthUnix("t", 0, 0).Auth(), Verf: rpc.AuthNull}
}

func (c *saveClient) inPlaceCall(call any) {
	c.t.Helper()
	if err := again(func() error {
		r, err := c.v.Call(call)
		if err != nil {
			return err
		}
		if status, err := xdr.ReadUint32(r); err != nil || status != stOK {
			return os.ErrInvalid
		}
		return nil
	}); err != nil {
		c.t.Fatal(err)
	}
}

// macOS drops its pages of a file when the date moves, so a program that writes
// on and on must not move it at every WRITE. The end of a save shows the date
// that the server has.
func TestDateWhileAProgramWritesInPlace(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	const name = "/f.mov"
	(&oldHandleCase{T: t, p: p, c: c, name: name}).uploadedFile()
	stampAsJuiceFS(t, p)
	fh := c.handleOf(t, name)
	moves, last := 0, int64(0)
	look := func() {
		t.Helper()
		at, err := c.date(name)
		if err != nil {
			t.Fatal(err)
		}
		if last != 0 && at < last {
			t.Errorf("the date went back by %d ns", last-at)
		}
		if at != last {
			moves, last = moves+1, at
		}
	}
	server := func() int64 {
		fi, err := os.Stat(p.volume(name))
		if err != nil {
			t.Fatal(err)
		}
		return fi.ModTime().UnixNano()
	}
	for _, tc := range []struct {
		name string
		how  uint32
	}{{"WRITEs of one save", 0}, {"a save per WRITE", 2}} {
		time.Sleep(2100 * time.Millisecond) // the last save is over
		look()
		moves = 0
		start := time.Now()
		for i := range 30 {
			c.inPlaceWrite(fh, uint64(i), tc.how)
			look()
		}
		if most := inPlaceMoves + int(time.Since(start).Seconds()); moves < 1 || moves > most {
			t.Errorf("%s: the date moved %d times, want 1 to %d", tc.name, moves, most)
		}
	}

	time.Sleep(2100 * time.Millisecond)
	for range 3 { // a save after another, a second between them
		c.inPlaceWrite(fh, 1, 0)
		c.inPlaceWrite(fh, 2, 0)
		c.inPlaceCommit(fh)
		look()
		if want := server(); last != want {
			t.Errorf("after the COMMIT the date is %d ns off", last-want)
		}
		if row := p.store.LookupByPath(name[1:]); !row.MtimeNsecKnown {
			t.Error("the row does not know its date")
		}
		time.Sleep(2100 * time.Millisecond)
	}
	c.inPlaceWrite(fh, 1, 2) // a small save is one stable WRITE
	if look(); last != server() {
		t.Errorf("after a stable WRITE the date is %d ns off", last-server())
	}
}

// A teammate's change that the feed brings between our WRITE and our COMMIT
// keeps its date.
func TestCommitKeepsATeammatesDate(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	const name = "/f.mov"
	(&oldHandleCase{T: t, p: p, c: c, name: name}).uploadedFile()
	stampAsJuiceFS(t, p)
	fh := c.handleOf(t, name)
	waits := func() bool {
		c.inPlaceWrite(fh, 1, 0)
		return !p.srv.Handler().inPlaceDates.files[name[1:]].at.Equal(p.store.LookupByPath(name[1:]).Mtime)
	}
	for try := 0; !waits(); try++ { // two WRITEs within a second, on a slow machine too
		if try == 50 {
			t.Fatal("no date waits for the COMMIT")
		}
	}
	row := p.store.LookupByPath(name[1:])
	theirs := time.Now().Add(time.Hour)
	// On the volume too: the feed can read the file again before the look below.
	if err := os.Chtimes(p.volume(name), theirs, theirs); err != nil {
		t.Fatal(err)
	}
	if err := p.store.SetOwnMtime(name[1:], row.Inode, theirs); err != nil {
		t.Fatal(err)
	}
	c.inPlaceCommit(fh)
	if got, err := c.date(name); err != nil || got != theirs.UnixNano() {
		t.Errorf("the date is %d ns off, %v", got-theirs.UnixNano(), err)
	}
}
