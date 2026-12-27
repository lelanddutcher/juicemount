package nfs

import (
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// macDate is what macOS keeps of the date of one file (nfsnode: n_mtime and n_vattr).
type macDate struct {
	c     *macClient
	fh    []byte
	known [2]uint32 // the date of the bytes that it holds
	flush []string  // the answers after which it writes out and forgets all of them
}

// answered reads one answer: before is what a WRITE says of the date before it.
func (m *macDate) answered(what string, r io.Reader, write bool) {
	m.c.t.Helper()
	u32 := func() (v uint32) {
		v, err := xdr.ReadUint32(r)
		if err != nil {
			m.c.t.Fatal(err)
		}
		return v
	}
	var before [2]uint32
	if write && u32() == 1 {
		u32()
		u32()
		before = [2]uint32{u32(), u32()}
		u32()
		u32()
	}
	if write && u32() != 1 {
		m.c.t.Fatalf("%s: no attributes", what)
	}
	for range 5 + 2 + 2 + 2 + 2 + 2 + 2 { // up to the date of the last access
		u32()
	}
	now := [2]uint32{u32(), u32()}
	switch {
	case write && before == m.known:
		m.known = now
	case !write && now != m.known:
		m.flush = append(m.flush, fmt.Sprintf("%s: %v, the Mac knows %v", what, now, m.known))
		m.known = now
	}
}

func (m *macDate) write(off, n int) {
	m.c.t.Helper()
	st, r := m.c.call("WRITE", writeCallAt(m.fh, uint64(off), make([]byte, n)))
	if st != stOK {
		m.c.t.Fatalf("WRITE at %d: %d", off, st)
	}
	m.answered(fmt.Sprintf("WRITE at %d", off), r, true)
}

func (m *macDate) look(when string) {
	m.c.t.Helper()
	st, r := m.c.call("GETATTR", &struct {
		rpc.Header
		FH []byte
	}{hdr(nfsc.NFSProc3GetAttr), m.fh})
	if st != stOK {
		m.c.t.Fatalf("GETATTR %s: %d", when, st)
	}
	m.answered(when, r, false)
}

// newMacDate makes clip.mov on the volume, as macOS does.
func newMacDate(t *testing.T, c *macClient) *macDate {
	t.Helper()
	_, root, err := c.v.Lookup("/")
	if err != nil {
		t.Fatal(err)
	}
	st, r := c.call("CREATE", &struct {
		rpc.Header
		Where nfsc.Diropargs3
		HW    uint32
		Attrs nfsc.Sattr3
	}{hdr(nfsc.NFSProc3Create), nfsc.Diropargs3{FH: root, Filename: "clip.mov"}, 0, nfsc.Sattr3{Mode: nfsc.SetMode{SetIt: true, Mode: 0o644}}})
	if st != stOK {
		t.Fatal("CREATE: ", st)
	}
	if follows, err := xdr.ReadUint32(r); err != nil || follows != 1 {
		t.Fatal("CREATE: no handle", err)
	}
	fh, err := xdr.ReadOpaque(r)
	if err != nil {
		t.Fatal(err)
	}
	if follows, err := xdr.ReadUint32(r); err != nil || follows != 1 {
		t.Fatal("CREATE: no attributes", err)
	}
	m := &macDate{c: c, fh: fh}
	m.answered("CREATE", r, false)
	m.flush = nil
	return m
}

// A Mac writes a file, and somebody looks at it after each WRITE and each COMMIT. No look
// may show a date that macOS did not get from a WRITE: it would write out all that it holds.
func TestTheMacKnowsTheDatesOfItsOwnWrites(t *testing.T) {
	const mb = 1 << 20
	for _, size := range []int{3 * mb, 24 * mb} {
		t.Run(fmt.Sprint(size/mb, " MB"), func(t *testing.T) {
			a := startTimeoutApp(t, t.TempDir())
			defer a.stop()
			m := newMacDate(t, a.dial())
			c, fh := m.c, m.fh
			first := m.known
			for off := 0; off < size; off += mb {
				m.write(off, mb)
				m.look(fmt.Sprintf("after the WRITE at %d MB", off/mb))
				if off/mb%5 == 4 {
					if c.commit(fh) != stOK {
						t.Fatal("COMMIT")
					}
					m.look(fmt.Sprintf("after a COMMIT at %d MB", off/mb))
				}
			}
			if c.commit(fh) != stOK {
				t.Fatal("COMMIT")
			}
			end := m.known
			m.look("at the end")
			if end == first {
				t.Error("the date never moved")
			}
			a.spool.sweepOnce(0) // the silence after which a large save gets its name
			if left := a.uploaded(20 * time.Second); left != 0 {
				t.Fatalf("%d saves left", left)
			}
			m.look("after the upload")
			for _, f := range m.flush {
				t.Errorf("macOS writes out and forgets what it holds: %s", f)
			}
		})
	}
}

// A program writes and pauses with the file open, and somebody looks at the file (`ls`, Finder,
// the question of Quit which programs hold files). When that look shows a date that macOS did
// not get from a WRITE, macOS sends a COMMIT for the file, and that looks like its close: 5 s
// later half of the file is on the server.
func TestALookInAPauseShowsTheDateThatMacOSKnows(t *testing.T) {
	const mb = 1 << 20
	a := startTimeoutApp(t, t.TempDir())
	defer a.stop()
	m := newMacDate(t, a.dial())
	for off := 0; off < 24*mb; off += mb {
		m.write(off, mb)
	}
	m.flush = nil
	for _, pause := range []time.Duration{time.Second, 1500 * time.Millisecond, 2 * time.Second} {
		time.Sleep(pause)
		m.look(fmt.Sprintf("%v after the last look", pause))
	}
	m.write(24*mb, mb)
	m.look("the program goes on")
	for _, f := range m.flush {
		t.Errorf("macOS writes out what it holds, with a COMMIT: %s", f)
	}
}

// What clients hear of the date of a save, WRITE by WRITE.
func TestWhenTheDateOfASaveMoves(t *testing.T) {
	const mb = 1 << 20
	pin.SetOffline(true)
	was := roomPatience
	roomPatience = 0
	t.Cleanup(func() { pin.SetOffline(false); roomPatience = was })
	s := newTestSpoolStore(t, 64*mb)
	e, err := s.OpenWrite("/export.mov")
	if err != nil {
		t.Fatal(err)
	}
	end := int64(0)
	shown := func() time.Time { return spoolFileInfoForEntry("export.mov", e).ModTime() }
	write := func(n int, newest bool) error {
		t.Helper()
		time.Sleep(12 * time.Millisecond) // a tick of the disk's clock
		heard := shown()
		got, before, err := e.writeAt(make([]byte, n), end, callerPlace{}, writeSender{}, func() bool { return newest })
		if got > 0 && (!before.Date.Equal(heard) || before.Size != end) {
			t.Errorf("a WRITE at %d says %v and %d bytes were before, clients heard %v", end, before.Date, before.Size, heard)
		}
		end += int64(got)
		return err
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	// moved and stays end a step: the date that clients hear is the real one, or the last.
	last := shown()
	moved := func(when string) {
		t.Helper()
		if now := shown(); !now.Equal(e.ModTime()) || now.Equal(last) {
			t.Errorf("%s: clients hear %v, the save has %v, they heard %v", when, now, e.ModTime(), last)
		}
		last = shown()
	}
	stays := func(when string) {
		t.Helper()
		if now := shown(); !now.Equal(last) {
			t.Errorf("%s: clients hear %v, want %v as before", when, now, last)
		}
	}
	ago := func(d time.Duration) { // the last move was so long ago
		at := last.Add(-d)
		e.date.Store(&at)
		e.still.Store(nil)
		last = at
	}

	must(write(mb, true))
	moved("a WRITE to a small save")
	must(write(mb, false))
	stays("a WRITE that is not the newest request")
	must(e.Sync())
	moved("a COMMIT of a small save after it")
	must(write(14*mb, true))
	moved("a small save")

	must(write(mb, true))
	stays("the first WRITE of a large save")
	must(write(mb, true))
	stays("the next one, at once")
	must(e.Sync())
	stays("a COMMIT")
	if !e.ModTime().Equal(last) {
		t.Errorf("a COMMIT: the save has %v, not the date that clients heard, %v", e.ModTime(), last)
	}
	if fi, err := e.file.Stat(); err != nil || !fi.ModTime().Equal(last) {
		t.Errorf("a COMMIT: the local copy has another date than clients heard, %v: %v, %v", last, fi, err)
	}
	must(write(mb, true))
	moved("the first WRITE after a COMMIT")
	ago(3 * dateEvery)
	must(write(mb, false))
	stays("the time is over, but it is not the newest request")
	must(write(mb, true))
	moved("the newest request")
	ago(3 * dateEvery)
	must(write(mb, false))
	must(e.Sync())
	moved("the save ends, and its last WRITEs could not bring the date")
	must(e.Sync())
	stays("a second COMMIT")
	must(write(mb, true))
	moved("a WRITE after it")

	s.used.Add(64 * mb)
	if err := write(mb, true); !errors.Is(err, errRoomLater) {
		t.Fatalf("a WRITE without room: %v", err)
	}
	must(e.Sync())
	stays("a COMMIT while a WRITE sleeps")
	s.releaseCapacity(64 * mb)
	ago(3 * dateEvery)
	must(write(mb, false))
	stays("it came")
	past := time.Now().Add(-time.Minute)
	e.lastWrite.Store(past)
	e.date.Store(&past)
	stays("a long pause of the program")
	must(e.Sync())
	moved("a COMMIT after it")

	chosen := time.Date(2019, 3, 4, 5, 6, 7, 89012345, time.UTC)
	if done, err := e.setDate(chosen, true); !done || err != nil {
		t.Fatal(done, err)
	}
	moved("a program sets the date")
	if !last.Equal(chosen) {
		t.Errorf("the date is %v, not the one that the program set", last)
	}
	must(e.Sync())
	stays("a COMMIT after that")
	must(write(mb, true))
	moved("a WRITE after that")
	must(e.Truncate(end - 5))
	moved("cut")
	end -= 5
	must(write(mb, true))
	stays("a WRITE at once")
	must(e.Close())
	stays("the save has ended")
	if !e.ModTime().Equal(last) {
		t.Errorf("at the end the save has %v, clients heard %v", e.ModTime(), last)
	}
}
