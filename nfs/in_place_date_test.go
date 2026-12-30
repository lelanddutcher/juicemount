package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/cache"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

type bookSeen struct {
	state    ownFileState
	conflict bool
}

// juicefsBook stands for what juicefs knows of its own changes (patches 0056 and 0060),
// over a folder: the state of a file seen on open/list and before/after each change.
type juicefsBook struct {
	t    *testing.T
	p    *peerApp
	mu   sync.Mutex
	runs map[uint64]*ownRun
	seen map[uint64]*bookSeen
	last uint64
	// before and between run in the next change of the app: before its first bytes, and
	// between its bytes and its last ones. A teammate changes the file there.
	before, between func()
}

func stateOnDisk(t *testing.T, name string) (uint64, ownFileState) {
	t.Helper()
	fi, err := os.Stat(name)
	if err != nil {
		t.Fatal(err)
	}
	changed := ctimeOf(fi)
	return fi.Sys().(*syscall.Stat_t).Ino, ownFileState{fi.ModTime().UnixNano(), changed.Nano()}
}

func keepBook(t *testing.T, p *peerApp) *juicefsBook {
	b := &juicefsBook{t: t, p: p, runs: map[uint64]*ownRun{}, seen: map[uint64]*bookSeen{}}
	h := p.srv.Handler()
	h.testBeforeInPlaceMutation = func(name, _ string) error {
		b.see(name) // OpenFile / Lookup in JuiceFS sees the file before the write
		if f := b.take(&b.before); f != nil {
			f()
		}
		b.starts(name)
		return nil
	}
	h.testAfterInPlaceMutation = func(name, _ string) {
		b.ends(name)
		if f := b.take(&b.between); f != nil {
			f()
			b.starts(name)
			b.ends(name)
		}
	}
	h.testOwnRun = func(inode uint64) ownRun {
		b.mu.Lock()
		defer b.mu.Unlock()
		if r := b.runs[inode]; r != nil {
			return *r
		}
		return ownRun{}
	}
	return b
}

func (b *juicefsBook) see(name string) {
	ino, st := stateOnDisk(b.t, b.p.volume(name))
	b.mu.Lock()
	defer b.mu.Unlock()
	if r := b.runs[ino]; r != nil && (r.end == st || r.start == st) {
		return
	}
	prev := b.seen[ino]
	switch {
	case prev == nil:
		b.seen[ino] = &bookSeen{state: st}
	case prev.state == st:
	case prev.state.mtime == st.mtime:
		prev.conflict = true
	default:
		if r := b.runs[ino]; r != nil && r.end == prev.state && st.ctime < prev.state.ctime {
			return
		}
		b.seen[ino] = &bookSeen{state: st}
	}
}

func (b *juicefsBook) take(f *func()) func() {
	b.mu.Lock()
	defer b.mu.Unlock()
	do := *f
	*f = nil
	return do
}

func (b *juicefsBook) starts(name string) {
	ino, now := stateOnDisk(b.t, b.p.volume(name))
	b.mu.Lock()
	defer b.mu.Unlock()
	if r := b.runs[ino]; r == nil || r.end != now {
		b.last++
		s := b.seen[ino]
		matched := s != nil && !s.conflict && s.state == now
		b.runs[ino] = &ownRun{process: 1, id: b.last, seen: matched, start: now}
	}
}

// ends dates the change as JuiceFS does, to the nanosecond: the disk below the test has a
// clock that ticks every few milliseconds.
func (b *juicefsBook) ends(name string) {
	now := time.Now()
	if err := os.Chtimes(b.p.volume(name), now, now); err != nil {
		b.t.Error(err)
	}
	ino, is := stateOnDisk(b.t, b.p.volume(name))
	b.mu.Lock()
	defer b.mu.Unlock()
	b.runs[ino].end = is
	b.seen[ino] = &bookSeen{state: is}
}

// born: the app itself has made the file.
func (b *juicefsBook) born(name string) {
	ino, is := stateOnDisk(b.t, b.p.volume(name))
	b.mu.Lock()
	defer b.mu.Unlock()
	b.last++
	b.runs[ino] = &ownRun{process: 1, id: b.last, born: true, end: is}
	b.seen[ino] = &bookSeen{state: is}
}

const macPage = 1 << 10

// macFile is what macOS keeps of one file: its date (macDate) and its bytes.
type macFile struct {
	macDate
	pages map[int][]byte
	drops int // how often it forgot them
}

func openOnMac(t *testing.T, p *peerApp, c *saveClient, name string) *macFile {
	m := &macFile{macDate: macDate{c: &macClient{t: t, v: c.v}, fh: c.handleOf(t, name)}, pages: map[int][]byte{}}
	m.look("open")
	m.flush, m.drops = nil, 0
	return m
}

func (m *macFile) look(when string) {
	n := len(m.flush)
	m.macDate.look(when)
	if len(m.flush) != n {
		clear(m.pages)
		m.drops++
	}
}

func (m *macFile) writeHow(page int, body []byte, how uint32) {
	m.c.t.Helper()
	call := writeCallAt(m.fh, uint64(page*macPage), body).(*struct {
		rpc.Header
		FH            []byte
		Offset        uint64
		Count, Stable uint32
		Data          []byte
	})
	call.Stable = how
	st, r := m.c.call("WRITE", call)
	if st != stOK {
		m.c.t.Fatalf("WRITE: %d", st)
	}
	m.pages[page] = body
	m.answered(fmt.Sprintf("WRITE of page %d", page), r, true)
}

func (m *macFile) read(page int) {
	m.c.t.Helper()
	if m.pages[page] != nil {
		return
	}
	st, r := m.c.call("READ", &struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{hdr(6), m.fh, uint64(page * macPage), macPage})
	var attr nfsc.PostOpAttr
	var countAndEOF [2]uint32
	if st != stOK || xdr.Read(r, &attr) != nil || xdr.Read(r, &countAndEOF) != nil {
		m.c.t.Fatalf("READ: %d", st)
	}
	body, err := xdr.ReadOpaque(r)
	if err != nil {
		m.c.t.Fatal(err)
	}
	m.pages[page] = body
	m.look("after a READ")
}

func (m *macFile) commitNow() {
	m.c.t.Helper()
	if st := m.c.commit(m.fh); st != stOK {
		m.c.t.Fatalf("COMMIT: %d", st)
	}
	m.look("after a COMMIT")
}

func (m *macFile) date() int64 { return int64(m.known[0])*1e9 + int64(m.known[1]) }

// overBothEngines runs a test over the folder as a mount and over it as an engine helper.
func overBothEngines(t *testing.T, test func(t *testing.T)) {
	for _, direct := range []bool{false, true} {
		t.Run(map[bool]string{false: "fuse", true: "direct"}[direct], func(t *testing.T) {
			onFolderHelper.Store(direct)
			defer onFolderHelper.Store(false)
			test(t)
		})
	}
}

// uploadedPages makes files of so many pages that this app has uploaded.
func uploadedPages(t *testing.T, p *peerApp, c *saveClient, pages int, names ...string) {
	t.Helper()
	for _, name := range names {
		c.create(t, name, patternedPayload(pages*macPage, 5))
	}
	p.uploaded(names...) // together: each save waits a second for its end
	for _, name := range names {
		(&oldHandleCase{T: t, p: p, c: c, name: name}).fed(name)
	}
}

func fileNames(n int) (names []string) {
	for i := range n {
		names = append(names, fmt.Sprintf("/f%d", i))
	}
	return names
}

func randomPage(r *rand.Rand) []byte {
	b := make([]byte, macPage)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

// A teammate changes a file in which this Mac writes, at any moment and with any date.
// Whatever the Mac still keeps of the file afterwards is what the server has.
func TestATeammatesChangeBesideAWriteInPlaceIsNeverHidden(t *testing.T) {
	t.Setenv("JM_PEER_REFRESH_INTERVAL", "20ms")
	overBothEngines(t, func(t *testing.T) {
		const files, steps, pages = 60, 14, 6
		p := startPeerApp(t)
		defer p.stop()
		p.redis.mu.Lock()
		p.redis.slices = true
		p.redis.mu.Unlock()
		b, c := keepBook(t, p), p.dial()
		kept, names := 0, fileNames(files)
		uploadedPages(t, p, c, pages, names...)
		for n, name := range names {
			seed := uint64(n)
			r := rand.New(rand.NewPCG(seed, 65))
			if r.IntN(2) == 0 {
				b.born(name)
			}
			m := openOnMac(t, p, c, name)
			var did []string
			was := time.Unix(1, 0) // the date of the file before our last write
			theirs := func() {
				time.Sleep(6 * time.Millisecond) // a tick of the disk's clock
				at := p.volume(name)
				fi, err := os.Stat(at)
				if err != nil {
					t.Error(err)
					return
				}
				f, err := os.OpenFile(at, os.O_WRONLY, 0)
				if err != nil {
					t.Error(err)
					return
				}
				defer f.Close()
				page := r.IntN(pages)
				if _, err := f.WriteAt(randomPage(r), int64(page*macPage)); err != nil {
					t.Error(err)
				}
				date := time.Now()
				switch r.IntN(4) { // a tool that keeps the date
				case 0:
					date = fi.ModTime()
				case 1:
					date = was // it has read the date before our write
				}
				if r.IntN(2) == 0 {
					p.store.NoteOwnWrite(strings.TrimPrefix(name, "/")) // left by an upload or a rename
				}
				if err := os.Chtimes(at, date, date); err != nil {
					t.Error(err)
				}
				did = append(did, fmt.Sprintf("theirs %d (date kept: %v, the one before our write: %v)", page, date.Equal(fi.ModTime()), date.Equal(was)))
				time.Sleep(6 * time.Millisecond)
			}
			for range steps {
				switch r.IntN(9) {
				case 0, 1, 2:
					page, how := r.IntN(pages), uint32(r.IntN(4)/3*2)
					switch r.IntN(8) {
					case 0:
						b.before = theirs
					case 1:
						b.between = theirs
					}
					if fi, err := os.Stat(p.volume(name)); err == nil {
						was = fi.ModTime()
					}
					m.writeHow(page, randomPage(r), how)
					did = append(did, fmt.Sprintf("WRITE %d how %d", page, how))
					if r.IntN(2) == 0 {
						p.redis.changed("i", name)
					}
				case 3:
					m.commitNow()
					did = append(did, "COMMIT")
				case 4:
					theirs()
					if r.IntN(2) == 0 {
						p.redis.changed("i", name)
						time.Sleep(time.Duration(r.IntN(30)) * time.Millisecond)
					}
				case 5:
					m.look("a look")
					did = append(did, "look")
				default:
					page := r.IntN(pages)
					b.see(name)
					m.read(page)
					did = append(did, fmt.Sprintf("READ %d", page))
				}
			}
			p.redis.changed("i", name)
			var old []int
			for end := time.Now().Add(6 * time.Second); ; time.Sleep(15 * time.Millisecond) {
				m.look("at the end")
				is, err := os.ReadFile(p.volume(name))
				if err != nil {
					t.Fatal(err)
				}
				old = old[:0]
				for page, body := range m.pages {
					if !bytes.Equal(body, is[page*macPage:(page+1)*macPage]) {
						old = append(old, page)
					}
				}
				if len(old) == 0 || time.Now().After(end) {
					break
				}
			}
			if len(old) != 0 {
				t.Errorf("file %d: the Mac keeps old bytes of the pages %v:\n%s", n, old, strings.Join(did, "\n"))
				if t.Failed() && n > 40 {
					return
				}
			}
			kept += len(m.pages)
		}
		if kept == 0 {
			t.Error("the Mac kept nothing: the test shows nothing")
		}
	})
}

// A save inside a server file has one date: at the close, later, on the server (so at a
// teammate), and after a restart. COMMITs in the middle change nothing about that.
func TestOneDateInsideAServerFile(t *testing.T) {
	overBothEngines(t, func(t *testing.T) {
		const saves = 200
		dir := t.TempDir()
		p := startPeerAppIn(t, dir)
		stopped := false
		defer func() {
			if !stopped {
				p.stop()
			}
		}()
		b, c := keepBook(t, p), p.dial()
		r := rand.New(rand.NewPCG(1, 65))
		type save struct {
			m     *macFile
			name  string
			close int64
		}
		var all []save
		const files = 20
		names := fileNames(files)
		uploadedPages(t, p, c, 6, names...)
		for _, name := range names {
			b.born(name)
			all = append(all, save{m: openOnMac(t, p, c, name), name: name})
		}
		for n := range saves {
			s := &all[n%files]
			for range 1 + r.IntN(9) {
				s.m.writeHow(r.IntN(6), randomPage(r), 0)
				switch r.IntN(4) {
				case 0:
					s.m.commitNow()
				case 1:
					s.m.look("beside it")
				}
				if r.IntN(3) == 0 {
					p.redis.changed("i", s.name)
				}
			}
			s.m.commitNow()
			s.close = s.m.date()
			if _, is := stateOnDisk(t, p.volume(s.name)); s.close != is.mtime {
				t.Errorf("save %d: at the close the date is %d ns before the server's", n, is.mtime-s.close)
			}
		}
		for _, s := range all {
			p.redis.changed("i", s.name)
		}
		time.Sleep(quietFor + 500*time.Millisecond)
		later := func(when string, c *saveClient) {
			for _, s := range all {
				if got, err := c.date(s.name); err != nil || got != s.close {
					t.Errorf("%s: %s is %d ns off the date at its close, %v", when, s.name, got-s.close, err)
				}
			}
		}
		later("later", c)
		for _, s := range all {
			for _, f := range s.m.flush {
				t.Errorf("%s: macOS writes out and forgets what it holds: %s", s.name, f)
			}
		}
		p.stop()
		stopped = true
		p = startPeerAppIn(t, dir)
		defer p.stop()
		later("after a restart", p.dial())
	})
}

// While WRITEs wait in the line, no look and no COMMIT moves the date by itself.
func TestTheDateStandsStillWhileWritesWait(t *testing.T) {
	overBothEngines(t, func(t *testing.T) {
		p := startPeerApp(t)
		defer p.stop()
		b, c := keepBook(t, p), p.dial()
		const name = "/f.mov"
		uploadedPages(t, p, c, 6, name)
		b.born(name)
		m := openOnMac(t, p, c, name)
		h := p.srv.Handler()
		start := m.known
		m.writeHow(0, bytes.Repeat([]byte{1}, macPage), 0)
		if m.known == start {
			t.Fatal("the answer to the last WRITE did not bring the date")
		}

		// Another WRITE waits from here on.
		free, err := h.writeTurns.acquire(name[1:], time.Now().Add(time.Minute), nil)
		if err != nil {
			t.Fatal(err)
		}
		waiter := make(chan func())
		go func() {
			done, err := h.writeTurns.acquire(name[1:], time.Now().Add(time.Minute), nil)
			if err != nil {
				t.Error(err)
			}
			waiter <- done
		}()
		untilTrue(t, "the WRITE waits", func() bool { return h.writeTurns.writeWaits(name[1:]) })
		jfs := &juiceFS{handler: h}
		f, err := jfs.OpenFile(name[1:], os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		known := m.known
		if _, err := f.(io.WriterAt).WriteAt([]byte("more"), 0); err != nil {
			t.Fatal(err)
		}
		newest := func() bool { return true }
		if before, _ := jfs.TellDate(name, false, newest); before.Date.UnixNano() == m.date() {
			t.Error("a WRITE in the middle brings a date within a second of the last one")
		}
		if err := jfs.CommitFile(name); err != nil {
			t.Fatal(err)
		}
		if _, _ = jfs.TellDate(name, true, newest); true { // a durable WRITE in the middle
			m.look("after a COMMIT in the middle")
		}
		if m.known != known || m.drops != 0 {
			t.Error("the date moved while WRITEs wait")
		}
		// A second later it may, in the answer to a WRITE that is the newest request.
		d := &h.inPlaceDates
		d.mu.Lock()
		d.files[h.store.LookupByPath(name[1:]).Inode].moved = time.Now().Add(-dateEvery)
		d.mu.Unlock()
		if _, now := jfs.TellDate(name, false, func() bool { return false }); !now.IsZero() && now.UnixNano() != m.date() {
			t.Error("an answer that macOS ignores moved the date")
		}
		m.look("after the answer to an old WRITE")
		if m.known != known {
			t.Error("an answer that macOS ignores moved the date")
		}
		before, now := jfs.TellDate(name, false, newest)
		if before.Date.UnixNano() != int64(known[0])*1e9+int64(known[1]) || before.Size != 6*macPage {
			t.Errorf("the answer names %v and %d bytes as before", before.Date, before.Size)
		}
		if _, is := stateOnDisk(t, p.volume(name)); now.UnixNano() != is.mtime {
			t.Error("the answer does not bring the server's date")
		}
		free()
		(<-waiter)()
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
}

// The answer to the last WRITE could not bring the date. The COMMIT does, and without one
// it comes a moment later.
func TestTheDateComesWithTheCommitOrSoon(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	b, c := keepBook(t, p), p.dial()
	const name = "/f.mov"
	uploadedPages(t, p, c, 6, name)
	b.born(name)
	h := p.srv.Handler()
	jfs := &juiceFS{handler: h}
	shown := func() int64 {
		fi, err := jfs.Lstat(name)
		if err != nil {
			t.Fatal(err)
		}
		return fi.ModTime().UnixNano()
	}
	write := func() int64 {
		t.Helper()
		f, err := jfs.OpenFile(name[1:], os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.(io.WriterAt).WriteAt([]byte("more"), 0); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		_, is := stateOnDisk(t, p.volume(name))
		return is.mtime
	}
	old := func() bool { return false }

	was := shown()
	is := write()
	if before, _ := jfs.TellDate(name, false, old); !before.Date.IsZero() || shown() != was {
		t.Errorf("an answer that macOS ignores: before %v, the date moved by %d ns", before.Date, shown()-was)
	}
	if err := jfs.CommitFile(name); err != nil {
		t.Fatal(err)
	}
	if shown() != is {
		t.Error("the COMMIT does not show the server's date")
	}

	is = write()
	if _, _ = jfs.TellDate(name, true, old); shown() != is {
		t.Error("a WRITE that ends a save by itself does not show the server's date")
	}

	was, is = is, write()
	if shown() != was {
		t.Error("the date moved without an answer to a WRITE")
	}
	time.Sleep(quietFor + 100*time.Millisecond)
	if shown() != is {
		t.Error("without a COMMIT the server's date does not come")
	}

	// A date that a program sets shows at once, also the one that the server has already.
	is = write()
	if shown() == is {
		t.Fatal("no date waits")
	}
	set := time.Unix(0, is)
	if err := (&juiceChange{handler: h}).Chtimes(name, set, set); err != nil {
		t.Fatal(err)
	}
	if shown() != is {
		t.Error("the date that a program set does not show")
	}
	is = write()
	set = time.Date(2020, 2, 3, 4, 5, 6, 789, time.UTC)
	if err := (&juiceChange{handler: h}).Chtimes(name, set, set); err != nil {
		t.Fatal(err)
	}
	if shown() != set.UnixNano() {
		t.Error("the date that a program set does not show")
	}
	_ = is
}

// A database commits many times a second. macOS keeps its pages at each commit.
func TestADatabaseKeepsItsPagesAtEachCommit(t *testing.T) {
	overBothEngines(t, func(t *testing.T) {
		p := startPeerApp(t)
		defer p.stop()
		b, c := keepBook(t, p), p.dial()
		const name, pages = "/library.db", 6
		uploadedPages(t, p, c, pages, name)
		m := openOnMac(t, p, c, name)
		_ = b
		for i := range 100 {
			for page := range pages {
				m.read(page)
			}
			m.writeHow(0, bytes.Repeat([]byte{byte(i)}, macPage), 0)
			m.writeHow(1+i%(pages-1), bytes.Repeat([]byte{byte(i)}, macPage), 0)
			m.commitNow()
			p.redis.changed("i", name)
		}
		if m.drops > 1 { // the first change: nobody knows what happened to the file before
			t.Errorf("macOS forgot its pages %d times in 100 commits", m.drops)
		}
	})
}

// What the app does when juicefs cannot say who changed the file (one without patch 0056,
// or no answer): the date moves about once a second, and the COMMIT shows it.
func TestTheDateWhenJuicefsCannotSay(t *testing.T) {
	overBothEngines(t, func(t *testing.T) {
		p := startPeerApp(t)
		defer p.stop()
		c := p.dial()
		const name = "/f.mov"
		uploadedPages(t, p, c, 6, name)
		stampAsJuiceFS(t, p)
		p.srv.Handler().testOwnRun = func(uint64) ownRun { return ownRun{} }
		m := openOnMac(t, p, c, name)
		start := time.Now()
		for i := range 40 {
			m.writeHow(i%6, bytes.Repeat([]byte{byte(i)}, macPage), 0)
			m.look("beside it")
		}
		if most := 1 + int(time.Since(start).Seconds()); m.drops == 0 || m.drops > most {
			t.Errorf("the date moved %d times, want 1 to %d", m.drops, most)
		}
		m.commitNow()
		if _, is := stateOnDisk(t, p.volume(name)); m.date() != is.mtime {
			t.Error("after the COMMIT the date is not the server's")
		}
	})
}

// A file that nobody changed for long, and that this app sees for the first time. Its date
// stands still to the end of the write, and macOS is not told to keep anything.
func TestTheFirstWriteIntoAnOldFile(t *testing.T) {
	row := metadata.Entry{Path: "f", Inode: 9, Size: 5, Mtime: time.Unix(0, 500), MtimeNsecKnown: true}
	now := time.Now()
	for name, tc := range map[string]struct {
		start ownFileState
		seen  bool
		still bool
	}{
		"old":                           {ownFileState{500, now.Add(-time.Hour).UnixNano()}, false, true},
		"changed a moment ago":          {ownFileState{500, now.Add(-time.Second).UnixNano()}, false, false},
		"changed a moment ago and seen": {ownFileState{500, now.Add(-time.Second).UnixNano()}, true, true},
		"another date than clients see": {ownFileState{501, now.Add(-time.Hour).UnixNano()}, false, false},
		"seen but another date":         {ownFileState{501, now.Add(-time.Second).UnixNano()}, true, false},
	} {
		h := &JuiceMountHandler{}
		at := now.Add(time.Millisecond)
		published, theirs := h.inPlaceDates.changed(&row, at, now, ownRun{process: 1, id: 1, seen: tc.seen, start: tc.start, end: ownFileState{at.UnixNano(), 7}}, false)
		published(true)
		after := row
		after.Mtime = at
		if still := !h.shownDate(&after).Equal(at); still != tc.still || theirs == tc.still {
			t.Errorf("%s: stands still %v, somebody else %v", name, still, theirs)
		}
		if f := h.inPlaceDates.files[9]; f.waits() && f.own {
			t.Errorf("%s: macOS would keep what it has", name)
		}
	}
}

// When a teammate changed the file between two of our changes, what this app and juicefs
// keep of it is dropped, as for their change that the feed brings: else the Mac reads
// the old bytes again, under the new date.
func TestATeammatesChangeInTheMiddleDropsWhatIsKept(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	b, c := keepBook(t, p), p.dial()
	const name = "/f.mov"
	uploadedPages(t, p, c, 6, name)
	b.born(name)
	var asked atomic.Int32
	p.store.SetOnContentChanged(func(string, uint64) { asked.Add(1) })
	m := openOnMac(t, p, c, name)
	m.writeHow(0, make([]byte, macPage), 0)
	if n := asked.Load(); n != 0 || m.drops != 0 {
		t.Errorf("our own change drops %d caches, and macOS forgot its pages %d times", n, m.drops)
	}
	b.between = func() {
		time.Sleep(6 * time.Millisecond)
		if err := os.Chtimes(p.volume(name), time.Unix(5, 0), time.Unix(5, 0)); err != nil {
			t.Error(err)
		}
	}
	m.writeHow(1, make([]byte, macPage), 0)
	m.look("after it")
	if n := asked.Load(); n != 1 || m.drops != 1 {
		t.Errorf("their change drops %d caches, and macOS forgot its pages %d times, want 1 and 1", n, m.drops)
	}
}

func TestOwnRunAnswer(t *testing.T) {
	if jfsMsgOwnChanges != meta.JMOwnChanges {
		t.Errorf("the message is %d here and %d in juicefs", jfsMsgOwnChanges, meta.JMOwnChanges)
	}
	good := append([]byte{0, 1}, bytes.Repeat([]byte{0, 0, 0, 0, 0, 0, 0, 5}, 6)...)
	want := ownRun{process: 5, id: 5, born: true, start: ownFileState{5, 5}, end: ownFileState{5, 5}}
	if got, err := decodeOwnRun(good); err != nil || got != want {
		t.Errorf("%+v, %v", got, err)
	}
	seenOnly := append([]byte{0, 2}, bytes.Repeat([]byte{0, 0, 0, 0, 0, 0, 0, 5}, 6)...)
	wantSeen := ownRun{process: 5, id: 5, seen: true, start: ownFileState{5, 5}, end: ownFileState{5, 5}}
	if got, err := decodeOwnRun(seenOnly); err != nil || got != wantSeen {
		t.Errorf("seen flag: %+v, %v", got, err)
	}
	bornAndSeen := append([]byte{0, 3}, bytes.Repeat([]byte{0, 0, 0, 0, 0, 0, 0, 5}, 6)...)
	wantBoth := ownRun{process: 5, id: 5, born: true, seen: true, start: ownFileState{5, 5}, end: ownFileState{5, 5}}
	if got, err := decodeOwnRun(bornAndSeen); err != nil || got != wantBoth {
		t.Errorf("born+seen flags: %+v, %v", got, err)
	}
	for _, bad := range [][]byte{nil, {0}, {byte(syscall.EINVAL)}, {byte(syscall.ENODATA)}, good[:49], append(good, 0)} {
		if got, err := decodeOwnRun(bad); err == nil || got.known() {
			t.Errorf("% x: %+v", bad, got)
		}
	}
}

// A teammate's change that the feed brings between our WRITE and our COMMIT
// keeps its date.
func TestCommitKeepsATeammatesDate(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	b, c := keepBook(t, p), p.dial()
	const name = "/f.mov"
	uploadedPages(t, p, c, 6, name)
	b.born(name)
	m := openOnMac(t, p, c, name)
	m.writeHow(0, make([]byte, macPage), 0)
	theirs := time.Now().Add(time.Hour)
	// On the volume too: the feed can read the file again before the look below.
	if err := os.Chtimes(p.volume(name), theirs, theirs); err != nil {
		t.Fatal(err)
	}
	if err := p.store.SetOwnMtime(name[1:], p.store.LookupByPath(name[1:]).Inode, theirs); err != nil {
		t.Fatal(err)
	}
	m.commitNow()
	if m.date() != theirs.UnixNano() {
		t.Errorf("the date is %d ns off", m.date()-theirs.UnixNano())
	}
}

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

var _ nfslib.DateTeller = (*juiceFS)(nil)

// The upload of a file leaves a mark: "the next event is about this Mac's own change". When
// a teammate changes the file and gives it our date again, and the feed has not brought our
// own change yet, the next event is about theirs.
func TestATeammatesChangeWithOurDateIsNotOurEcho(t *testing.T) {
	overBothEngines(t, func(t *testing.T) {
		t.Setenv("JM_PEER_REFRESH_INTERVAL", "20ms")
		p := startPeerApp(t)
		defer p.stop()
		p.redis.mu.Lock()
		p.redis.slices = true
		p.redis.mu.Unlock()
		b, c := keepBook(t, p), p.dial()
		const name = "/f.mov"
		uploadedPages(t, p, c, 6, name)
		b.born(name)
		m := openOnMac(t, p, c, name)
		m.writeHow(4, make([]byte, macPage), 0)
		m.commitNow()
		m.read(5)
		// Our own new mode, before the feed has brought the bytes: the date stands still.
		at := p.volume(name)
		time.Sleep(6 * time.Millisecond)
		if err := os.Chmod(at, 0o600); err != nil {
			t.Fatal(err)
		}
		ino, is := stateOnDisk(t, at)
		b.mu.Lock()
		b.runs[ino].end = is
		b.mu.Unlock()
		p.store.NoteOwnWrite("f.mov")
		p.redis.changed("i", name)
		for range 20 {
			time.Sleep(20 * time.Millisecond)
			m.look("after our new mode")
		}
		if m.drops != 0 {
			t.Error("macOS forgets the file at our own new mode")
		}
		m.writeHow(4, make([]byte, macPage), 0) // the feed has not brought this one
		m.commitNow()
		m.read(5)
		p.store.NoteOwnWrite("f.mov") // the mark of an upload, not used yet
		fi, err := os.Stat(at)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(6 * time.Millisecond) // a tick of the disk's clock
		body, err := os.ReadFile(at)
		if err != nil {
			t.Fatal(err)
		}
		copy(body[5*macPage:], bytes.Repeat([]byte("theirs"), 100))
		if err := os.WriteFile(at, body, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(at, fi.ModTime(), fi.ModTime()); err != nil {
			t.Fatal(err)
		}
		p.redis.changed("i", name)
		for end := time.Now().Add(5 * time.Second); m.drops == 0 && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			m.look("after their change")
		}
		if m.drops == 0 {
			t.Error("macOS keeps its bytes of the page that a teammate changed")
		}
	})
}

// theirPage puts other bytes into page 5 of the file, as a teammate whose tool gives the
// file the date that it read before.
func theirPage(t *testing.T, at string, date time.Time) {
	t.Helper()
	time.Sleep(6 * time.Millisecond) // a tick of the disk's clock
	f, err := os.OpenFile(at, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte("theirs"), 100), 5*macPage); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(f.Close(), os.Chtimes(at, date, date)); err != nil {
		t.Fatal(err)
	}
}

// oneFileOnMac is a file that this app has made, with page 5 in the memory of macOS.
func oneFileOnMac(t *testing.T, run func(p *peerApp, b *juicefsBook, m *macFile, at string)) {
	t.Setenv("JM_PEER_REFRESH_INTERVAL", "20ms")
	overBothEngines(t, func(t *testing.T) {
		p := startPeerApp(t)
		defer p.stop()
		p.redis.mu.Lock()
		p.redis.slices = true
		p.redis.mu.Unlock()
		b, c := keepBook(t, p), p.dial()
		uploadedPages(t, p, c, 6, "/f.mov")
		m := openOnMac(t, p, c, "/f.mov")
		m.read(5)
		run(p, b, m, p.volume("/f.mov"))
	})
}

func (m *macFile) forgets(t *testing.T, what string) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); m.drops == 0 && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		m.look(what)
	}
	if m.drops == 0 {
		t.Errorf("%s: macOS keeps its bytes of the page that a teammate changed", what)
	}
}

// While the date that macOS hears stands still, a teammate changes the file and gives it the
// date that it had before our write: the very date that macOS knows.
func TestATeammatesDateFromBeforeOurWrite(t *testing.T) {
	oneFileOnMac(t, func(p *peerApp, _ *juicefsBook, m *macFile, at string) {
		h := p.srv.Handler()
		ask := h.testOwnRun
		h.testOwnRun = func(inode uint64) ownRun { // nobody has changed the file for long
			r := ask(inode)
			if r.known() && !r.born {
				r.start.ctime -= int64(11 * time.Minute)
			}
			return r
		}
		fi, err := os.Stat(at)
		if err != nil {
			t.Fatal(err)
		}
		date := m.date()
		m.writeHow(4, make([]byte, macPage), 0)
		if m.date() != date {
			t.Fatal("setup: the date does not stand still")
		}
		theirPage(t, at, fi.ModTime())
		p.redis.changed("i", "/f.mov")
		m.forgets(t, "after their change")
	})
}

// A teammate changes the file and gives it our date. Before the feed has read that, this Mac
// changes the mode of the file, or its name. What the feed then reads is the end of our own
// last change; but that change began at the teammate's.
func TestATeammatesChangeBeforeOurNewMode(t *testing.T) {
	for _, marked := range []bool{false, true} {
		t.Run(fmt.Sprintf("marked as our own=%v", marked), func(t *testing.T) {
			oneFileOnMac(t, func(p *peerApp, b *juicefsBook, m *macFile, at string) {
				b.born("/f.mov")
				m.writeHow(4, make([]byte, macPage), 0)
				m.commitNow()
				m.read(5)
				m.drops = 0
				fi, err := os.Stat(at)
				if err != nil {
					t.Fatal(err)
				}
				theirPage(t, at, fi.ModTime())
				_, theirs := stateOnDisk(t, at)
				time.Sleep(6 * time.Millisecond)
				if err := os.Chmod(at, 0o600); err != nil {
					t.Fatal(err)
				}
				ino, is := stateOnDisk(t, at)
				b.mu.Lock()
				b.last++
				b.runs[ino] = &ownRun{process: 1, id: b.last, start: theirs, end: is}
				b.mu.Unlock()
				if marked {
					p.store.NoteOwnWrite("f.mov")
				}
				p.redis.changed("i", "/f.mov")
				m.forgets(t, "after their change and our new mode")
			})
		})
	}
}

// juicefs was started again, and then this Mac changes the mode. The new run of changes
// begins at the state that we know: nobody else was there, and macOS keeps the file.
func TestOurNewModeAfterANewJuicefs(t *testing.T) {
	oneFileOnMac(t, func(p *peerApp, b *juicefsBook, m *macFile, at string) {
		b.born("/f.mov")
		m.writeHow(4, make([]byte, macPage), 0)
		m.commitNow()
		m.read(5)
		m.drops = 0
		_, ours := stateOnDisk(t, at)
		time.Sleep(6 * time.Millisecond)
		if err := os.Chmod(at, 0o600); err != nil {
			t.Fatal(err)
		}
		ino, is := stateOnDisk(t, at)
		b.mu.Lock()
		b.last++
		b.runs[ino] = &ownRun{process: 2, id: b.last, start: ours, end: is}
		b.mu.Unlock()
		p.redis.changed("i", "/f.mov")
		for range 20 {
			time.Sleep(20 * time.Millisecond)
			m.look("after our new mode")
		}
		if m.drops != 0 {
			t.Error("macOS forgets the file at our own new mode")
		}
	})
}

// SPEED-18: after a teammate edits a file less than 10 minutes ago, opening/listing and
// then streaming a long in-place write must not move the date unexpectedly on the first
// write (which made macOS stall ls waiting for all in-flight WRITEs).
func TestTeammateEditThenLongInPlaceWriteNoStall(t *testing.T) {
	t.Setenv("JM_PEER_REFRESH_INTERVAL", "20ms")
	overBothEngines(t, func(t *testing.T) {
		p := startPeerApp(t)
		defer p.stop()
		p.redis.mu.Lock()
		p.redis.slices = true
		p.redis.mu.Unlock()
		b, c := keepBook(t, p), p.dial()
		const name = "/f.mov"
		uploadedPages(t, p, c, 6, name)

		// Teammate edits the file just now (< 10 min ago). JuiceFS did NOT make this change.
		time.Sleep(10 * time.Millisecond)
		at := p.volume(name)
		mateNow := time.Now()
		if err := os.WriteFile(at, patternedPayload(6*macPage, 9), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(at, mateNow, mateNow); err != nil {
			t.Fatal(err)
		}
		p.redis.changed("i", name)
		untilTrue(t, "mirror sees teammate edit", func() bool {
			row := p.store.LookupByPath("f.mov")
			return row != nil && row.MtimeNsecKnown && row.Mtime.Equal(mateNow)
		})

		// Mac A opens/lists and reads page 5 of the teammate's version.
		b.see(name)
		m := openOnMac(t, p, c, name)
		m.read(5)
		m.drops = 0
		knownDate := m.date()

		// Slow each server write by 100 ms so a 12-write stream spans ~1.2 s (modeling the
		// 30 MB slow-link stream in test/engine-direct-lab insidedate).
		h := p.srv.Handler()
		origAfter := h.testAfterInPlaceMutation
		h.testAfterInPlaceMutation = func(path, kind string) {
			time.Sleep(100 * time.Millisecond)
			origAfter(path, kind)
		}

		// Separate NFS client for ls (GETATTR) and a mutex around client-side knownDate
		// so concurrent WRITEs and GETATTRs are race-free.
		lsClient := p.dial()
		var out sync.WaitGroup
		var hold sync.Mutex
		var stateMu sync.Mutex
		var unexpected int
		var longestLook time.Duration
		stop, looked := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(looked)
			for {
				select {
				case <-stop:
					return
				case <-time.After(35 * time.Millisecond):
				}
				start := time.Now()
				hold.Lock()
				gotDate, err := lsClient.date(name)
				if err != nil {
					t.Errorf("GETATTR during write: %v", err)
					hold.Unlock()
					return
				}
				stateMu.Lock()
				changed := gotDate != knownDate
				if changed {
					knownDate = gotDate
				}
				stateMu.Unlock()
				if changed {
					unexpected++
					out.Wait() // macOS flushes all in-flight WRITEs before returning ls
				}
				hold.Unlock()
				if d := time.Since(start); d > longestLook {
					longestLook = d
				}
			}
		}()

		const writes = 12
		for i := range writes {
			hold.Lock()
			out.Add(1)
			page := i % 4 // leave page 5 untouched
			body := bytes.Repeat([]byte{byte(i + 1)}, macPage)
			wClient := p.dial()
			fh := m.fh
			go func() {
				defer out.Done()
				mc := &macClient{t: t, v: wClient.v}
				call := writeCallAt(fh, uint64(page*macPage), body).(*struct {
					rpc.Header
					FH            []byte
					Offset        uint64
					Count, Stable uint32
					Data          []byte
				})
				call.Stable = 0
				st, r := mc.call("WRITE", call)
				if st != stOK {
					t.Errorf("WRITE: %d", st)
					return
				}
				md := &macDate{c: mc, fh: fh}
				stateMu.Lock()
				md.known = [2]uint32{uint32(knownDate / 1e9), uint32(knownDate % 1e9)}
				md.answered(fmt.Sprintf("WRITE %d", i), r, true)
				knownDate = int64(md.known[0])*1e9 + int64(md.known[1])
				stateMu.Unlock()
			}()
			hold.Unlock()
			time.Sleep(25 * time.Millisecond)
		}
		out.Wait()
		close(stop)
		<-looked
		m.commitNow()

		t.Logf("SPEED-18 measurement: unexpected_date_changes=%d longest_ls=%v", unexpected, longestLook.Round(time.Millisecond))
		if unexpected != 0 {
			t.Errorf("ls saw %d unexpected date change(s) during long write after recent teammate edit (longest ls %v)", unexpected, longestLook.Round(time.Millisecond))
		}
		if longestLook > 200*time.Millisecond {
			t.Errorf("longest ls beside write = %v, want <= 200ms", longestLook.Round(time.Millisecond))
		}
		if _, is := stateOnDisk(t, at); m.date() != is.mtime {
			t.Errorf("after COMMIT date is %d ns off server's", m.date()-is.mtime)
		}
	})
}

// SPEED-18 safety: if a teammate DOES edit the file between our open/list and our first
// write (either with a new mtime or preserving the exact same mtime), it is caught
// immediately: NotifyContentChanged fires and macOS drops its stale cached pages.
func TestTeammateEditBetweenOpenAndFirstWriteCaught(t *testing.T) {
	t.Setenv("JM_PEER_REFRESH_INTERVAL", "20ms")
	for _, tc := range []struct {
		name      string
		sameMtime bool
		afterOpen bool // edit happens between OpenFile and WriteAt (b.before)
		seeBefore bool // Mac A observed V1 through JuiceFS before the intervening edit
	}{
		{"same_mtime_before_write_open", true, false, true},
		{"same_mtime_between_open_and_write", true, true, true},
		{"same_mtime_never_seen_in_juicefs", true, false, false},
		{"new_mtime_before_write_open", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			overBothEngines(t, func(t *testing.T) {
				p := startPeerApp(t)
				defer p.stop()
				p.redis.mu.Lock()
				p.redis.slices = true
				p.redis.mu.Unlock()
				b, c := keepBook(t, p), p.dial()
				const name = "/f.mov"
				uploadedPages(t, p, c, 6, name)

				// Teammate creates/updates recent version V1 (< 10 min ago).
				time.Sleep(10 * time.Millisecond)
				at := p.volume(name)
				v1Date := time.Now()
				if err := os.WriteFile(at, patternedPayload(6*macPage, 9), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(at, v1Date, v1Date); err != nil {
					t.Fatal(err)
				}
				p.redis.changed("i", name)
				untilTrue(t, "mirror sees V1", func() bool {
					row := p.store.LookupByPath("f.mov")
					return row != nil && row.MtimeNsecKnown && row.Mtime.Equal(v1Date)
				})

				// Mac A opens/lists and reads page 5 of V1.
				if tc.seeBefore {
					b.see(name)
				}
				m := openOnMac(t, p, c, name)
				m.read(5)
				m.drops = 0

				var contentNotified atomic.Int32
				p.store.SetOnContentChanged(func(string, uint64) { contentNotified.Add(1) })

				teammateEdit := func() {
					if tc.sameMtime {
						theirPage(t, at, v1Date)
					} else {
						time.Sleep(6 * time.Millisecond)
						theirPage(t, at, time.Now())
					}
				}
				if tc.afterOpen {
					b.before = teammateEdit
				} else {
					teammateEdit()
				}

				// First write into page 0 (leaving page 5 untouched): must catch the
				// intervening teammate edit immediately without hiding it!
				m.writeHow(0, bytes.Repeat([]byte{0x42}, macPage), 0)
				m.look("after first write")
				if contentNotified.Load() == 0 {
					t.Error("expected NotifyContentChanged to fire when teammate edited between open and first write")
				}
				if m.drops == 0 {
					t.Error("expected macOS to drop stale cached pages immediately when teammate edited between open and first write")
				}
				if m.pages[5] != nil {
					t.Error("stale V1 page 5 was retained in macOS cache")
				}
			})
		})
	}
}

type stubKnownVersion struct {
	ctime int64
	ok    bool
}

func (s stubKnownVersion) KnownVersion(uint64, cache.ResidentAttr) ([32]byte, int64, bool) {
	return [32]byte{}, s.ctime, s.ok
}

type stubObservedCtime struct {
	byIno map[uint64]int64
	got   []uint64
}

func (s *stubObservedCtime) ObservedCtime(ino uint64, _ int64) (int64, bool) {
	s.got = append(s.got, ino)
	ct, ok := s.byIno[ino]
	return ct, ok
}

// SPEED-18: verifySeenState requires positive ctime proof from either the Redis feed
// (ObservedCtime, keyed by server inode) or cacheReader (KnownVersion) and rejects
// whenever either disagrees or neither can prove run.start.ctime.
func TestVerifySeenState(t *testing.T) {
	row := &metadata.Entry{Path: "f", Inode: 9, Size: 4096, Mtime: time.Unix(0, 500), MtimeNsecKnown: true}
	for name, tc := range map[string]struct {
		store    map[uint64]int64
		reader   knownVersionReader
		ino      uint64
		row      *metadata.Entry
		wantSeen bool
		wantIno  uint64
	}{
		"unread_in_cache_and_unknown_feed": {
			store: nil, reader: stubKnownVersion{0, false}, ino: 9, row: row, wantSeen: false, wantIno: 9,
		},
		"feed_same_ctime_no_cache": {
			store: map[uint64]int64{9: 1000}, reader: stubKnownVersion{0, false}, ino: 9, row: row, wantSeen: true, wantIno: 9,
		},
		"cache_same_ctime_no_feed": {
			store: nil, reader: stubKnownVersion{1000, true}, ino: 9, row: row, wantSeen: true, wantIno: 9,
		},
		"cached_and_feed_same_ctime": {
			store: map[uint64]int64{9: 1000}, reader: stubKnownVersion{1000, true}, ino: 9, row: row, wantSeen: true, wantIno: 9,
		},
		"cached_different_ctime": {
			store: map[uint64]int64{9: 1000}, reader: stubKnownVersion{999, true}, ino: 9, row: row, wantSeen: false, wantIno: 9,
		},
		"cached_ambiguous_ctime0": {
			store: map[uint64]int64{9: 1000}, reader: stubKnownVersion{0, true}, ino: 9, row: row, wantSeen: false, wantIno: 9,
		},
		"feed_different_ctime_no_cache": {
			store: map[uint64]int64{9: 999}, reader: stubKnownVersion{0, false}, ino: 9, row: row, wantSeen: false, wantIno: 9,
		},
		"cache_same_ctime_feed_disagrees": {
			store: map[uint64]int64{9: 999}, reader: stubKnownVersion{1000, true}, ino: 9, row: row, wantSeen: false, wantIno: 9,
		},
		"server_inode_used_over_synthetic_row_inode": {
			store:    map[uint64]int64{42: 999, 4611686018427387911: 1000},
			reader:   stubKnownVersion{0, false},
			ino:      42,
			row:      &metadata.Entry{Path: "f", Inode: 4611686018427387911, Size: 4096, Mtime: time.Unix(0, 500), MtimeNsecKnown: true},
			wantSeen: false,
			wantIno:  42,
		},
		"fallback_to_row_inode_when_server_ino_zero": {
			store: map[uint64]int64{9: 1000}, reader: stubKnownVersion{0, false}, ino: 0, row: row, wantSeen: true, wantIno: 9,
		},
	} {
		t.Run(name, func(t *testing.T) {
			st := &stubObservedCtime{byIno: tc.store}
			run := ownRun{process: 1, id: 1, seen: true, start: ownFileState{mtime: 500, ctime: 1000}}
			verifySeenState(st, tc.reader, tc.ino, tc.row, &run)
			if run.seen != tc.wantSeen {
				t.Errorf("%s: run.seen = %v, want %v", name, run.seen, tc.wantSeen)
			}
			if len(st.got) != 1 || st.got[0] != tc.wantIno {
				t.Errorf("%s: ObservedCtime queried inodes %v, want [%d]", name, st.got, tc.wantIno)
			}
		})
	}
}

// SPEED-18 safety: a file discovered only by SCAN (no attrObs ctime and not in
// cacheReader) must never let JuiceFS's write-time Open self-certify run.Seen=true
// over a same-mtime teammate edit.
func TestTeammateEditSameMtimeAfterScanCaught(t *testing.T) {
	t.Setenv("JM_PEER_REFRESH_INTERVAL", "20ms")
	overBothEngines(t, func(t *testing.T) {
		p := startPeerApp(t)
		defer p.stop()
		p.redis.mu.Lock()
		p.redis.slices = true
		p.redis.mu.Unlock()
		keepBook(t, p)
		c := p.dial()
		const name = "/f.mov"

		// File created on server before startup/SCAN: discovered via SCAN only (no attrObs ctime).
		at := p.volume(name)
		v1Date := time.Now().Add(-5 * time.Second).Truncate(time.Millisecond)
		if err := os.WriteFile(at, patternedPayload(6*macPage, 7), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(at, v1Date, v1Date); err != nil {
			t.Fatal(err)
		}
		if err := p.rc.SyncOnce(); err != nil {
			t.Fatalf("SyncOnce: %v", err)
		}
		var row *metadata.Entry
		untilTrue(t, "SCAN sees V1", func() bool {
			row = p.store.LookupByPath("f.mov")
			return row != nil && row.MtimeNsecKnown && row.Mtime.Equal(v1Date)
		})
		if _, ok := p.store.ObservedCtime(row.Inode, row.NFSMtime().UnixNano()); ok {
			t.Fatalf("precondition failed: SCAN row unexpectedly had ObservedCtime")
		}

		// Mac A opens & reads page 5 of V1 without touching JuiceFS or cacheReader.
		m := openOnMac(t, p, c, name)
		m.read(5)
		m.drops = 0

		var contentNotified atomic.Int32
		p.store.SetOnContentChanged(func(string, uint64) { contentNotified.Add(1) })

		// Teammate edits page 5 preserving exact mtime v1Date (ctime advances).
		theirPage(t, at, v1Date)

		// First write into page 0: JuiceFS opens at write time and sees V2, so
		// verifySeenState must reject unproven run.seen and surface the teammate edit.
		m.writeHow(0, bytes.Repeat([]byte{0x42}, macPage), 0)
		m.look("after first write")
		if contentNotified.Load() == 0 {
			t.Error("expected NotifyContentChanged to fire for same-mtime teammate edit after SCAN")
		}
		if m.drops == 0 {
			t.Error("expected macOS to drop stale cached pages immediately")
		}
		if m.pages[5] != nil {
			t.Error("stale V1 page 5 was retained in macOS cache")
		}
	})
}
