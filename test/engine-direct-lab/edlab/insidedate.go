//go:build linux

package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
)

// The date of a file of the server while a program on a Mac changes bytes inside it.
//
// macOS compares each date that it hears with the one that it knows. Another date: it
// writes out all that it holds of the file, and forgets the bytes that it has read,
// before `ls` gets its answer. The kernel's client of Linux does something else, so the
// case sends the calls itself and keeps the date and the pages as macOS does
// (nfs_vnops.c: nfs_getattr_internal, nfs3_write_rpc_async_finish).
//
//	-way stream    -mb MiB inside a file of insidespeed (-run), in WRITEs of -part KB,
//	               with a look every 0.25 s and a COMMIT every 3 s (-pauses 0: none). How long a look
//	               takes: when the date is not the known one, until every WRITE that was
//	               sent before it has its answer.
//	-way dates     -rounds saves of a few WRITEs, with COMMITs in between. The date at the
//	               close, 10 s later, and at the teammate.
//	-way database  -rounds transactions, each with its COMMIT, as fast as they go. How often
//	               macOS forgets the pages of the file.
//	-way teammate  -rounds random orders of WRITE, COMMIT, look and READ here, and of
//	               changes by the teammate of the same length. Nothing old may stay.

const datePage = 4 << 10

// macFile is a file on a Mac.
type macFile struct {
	c    *macConn
	fh   []byte
	mu   sync.Mutex
	what map[uint32]string // of the calls without an answer
	// what macOS keeps: the date of its pages (n_mtime), the last attributes (n_vattr) and
	// the call that brought them (n_xid).
	known, last uint64
	xid         uint32
	pages       map[int][]byte
	drops       int
	broken      error
}

func openMac(calls *nfsCalls, rel string) *macFile {
	fh, err := calls.lookup(rel)
	must(err, "the file")
	m := &macFile{c: dialMac(), fh: fh, what: map[uint32]string{}, pages: map[int][]byte{}}
	m.c.answer = m.answered
	m.look()
	m.drops = 0
	clear(m.pages)
	return m
}

// answered takes one answer, in the order in which they come. body begins behind the status.
func (m *macFile) answered(xid, status uint32, body []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	what := m.what[xid]
	delete(m.what, xid)
	if status != 0 {
		return
	}
	u32 := func() uint32 {
		if len(body) < 4 {
			m.broken = fmt.Errorf("a short answer to a %s", what)
			return 0
		}
		v := binary.BigEndian.Uint32(body)
		body = body[4:]
		return v
	}
	var before uint64
	if (what == "WRITE" || what == "COMMIT") && u32() == 1 && len(body) >= 24 {
		before = binary.BigEndian.Uint64(body[8:])
		body = body[24:]
	}
	if (what == "GETATTR" || u32() == 1) && len(body) >= 84 && (m.xid == 0 || int32(xid-m.xid) > 0) {
		m.last, m.xid = binary.BigEndian.Uint64(body[68:]), xid
	}
	switch {
	case what == "WRITE" && before == m.known:
		m.known = m.last
	case what == "GETATTR" && m.last != m.known:
		m.known = m.last
		m.drops++
		clear(m.pages)
	}
}

// send sends a call, now, and returns where its status will come.
func (m *macFile) send(what string, args any) chan uint32 {
	m.mu.Lock()
	ch, err := m.c.call(args, func(xid uint32) { m.what[xid] = what })
	m.mu.Unlock()
	must(err, what)
	return ch
}

func ended(ch chan uint32, what string) {
	status, ok := <-ch
	if !ok || status != 0 {
		fail("%s: status %d, %v", what, status, ok)
	}
}

func (m *macFile) write(off int, part []byte) chan uint32 {
	return m.send("WRITE", &struct {
		rpc.Header
		FH            []byte
		Offset        uint64
		Count, Stable uint32
		Data          []byte
	}{nfsHeader(nfsc.NFSProc3Write), m.fh, uint64(off), uint32(len(part)), 0, part})
}

func (m *macFile) commit() chan uint32 {
	return m.send("COMMIT", &struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{nfsHeader(nfsc.NFSProc3Commit), m.fh, 0, 0})
}

// look reports whether macOS has to write out and forget what it holds.
func (m *macFile) look() bool {
	m.mu.Lock()
	drops := m.drops
	m.mu.Unlock()
	ended(m.send("GETATTR", &struct {
		rpc.Header
		FH []byte
	}{nfsHeader(nfsc.NFSProc3GetAttr), m.fh}), "GETATTR")
	m.mu.Lock()
	defer m.mu.Unlock()
	must(m.broken, "an answer")
	return m.drops != drops
}

func (m *macFile) date() uint64 { m.mu.Lock(); defer m.mu.Unlock(); return m.known }

// onServer is the date as the teammate's client has it, in the form of the wire.
func onServer(rel string) uint64 {
	st, err := os.Stat(filepath.Join(mate, rel))
	must(err, "the teammate's look")
	return uint64(st.ModTime().Unix())<<32 | uint64(st.ModTime().Nanosecond())
}

func caseInsideDate(l *lab, r *result) {
	rpc.DefaultReadTimeout = 30 * time.Minute
	switch l.way {
	case "stream":
		dateStream(l, r)
	case "dates":
		dateSaves(l, r)
	case "database":
		dateDatabase(l, r)
	case "teammate":
		dateTeammate(l, r)
	default:
		fail("-way is stream, dates, database or teammate")
	}
	l.rec.report(r)
}

func dateStream(l *lab, r *result) {
	rel, each := speedName(l.arm, l.options.run), l.part<<10
	piece := content(uint64(time.Now().UnixNano()), l.mb*mib)
	l.start(serverOpts{})
	l.visible(rel, speedFile)
	time.Sleep(2 * time.Second)
	m := openMac(l.dialNFS(), rel)
	var out sync.WaitGroup // the WRITEs without an answer
	var hold sync.Mutex    // held while macOS writes out what it holds: the program waits
	var looks []float64
	unexpected, stop, looked := 0, make(chan struct{}), make(chan struct{})
	go func() {
		defer close(looked)
		commit := time.Now()
		for {
			select {
			case <-stop:
				return
			case <-time.After(250 * time.Millisecond):
			}
			at := time.Now()
			hold.Lock()
			if m.look() {
				unexpected++
				out.Wait()
			}
			hold.Unlock()
			looks = append(looks, time.Since(at).Seconds())
			if l.pauses > 0 && time.Since(commit) > 3*time.Second {
				commit = time.Now()
				ended(m.commit(), "COMMIT")
			}
		}
	}()
	places := make(chan struct{}, l.atOnce)
	begin, later := time.Now(), 0
	for off := 0; off < len(piece); off += each {
		places <- struct{}{}
		hold.Lock()
		part := piece[off:min(off+each, len(piece))]
		answer := m.write(speedStart+off, part)
		out.Add(1)
		hold.Unlock()
		go func() {
			defer func() { <-places; out.Done() }()
			for {
				status, ok := <-answer
				if ok && status == tryLater {
					later++
					time.Sleep(4 * time.Second)
					answer = m.write(speedStart+off, part)
					continue
				}
				if !ok || status != 0 {
					fail("WRITE: status %d", status)
				}
				return
			}
		}()
	}
	out.Wait()
	close(stop)
	<-looked
	ended(m.commit(), "COMMIT")
	m.look()
	took := time.Since(begin)
	closed := m.date()
	time.Sleep(10 * time.Second)
	m.look()
	r.set("mbit_per_s", round(float64(len(piece))*8/1e6/took.Seconds()))
	r.set("looks", len(looks))
	r.set("looks_with_another_date", unexpected)
	r.set("look_median_s", round(median(looks)))
	r.set("look_longest_s", round(maxOf(looks)))
	r.set("writes_told_try_later", later)
	r.check("the date at the close, 10 s later and at the teammate", closed == m.date() && closed == onServer(rel),
		"%x, %x, %x", closed, m.date(), onServer(rel))
	// All the bytes are the check of insidespeed: over a slow link that takes minutes.
	f, err := os.Open(filepath.Join(mate, rel))
	must(err, "the teammate opens the file")
	defer f.Close()
	for _, at := range []int{0, len(piece) / 2, len(piece) - mib} {
		got := make([]byte, mib)
		_, err := f.ReadAt(got, int64(speedStart+at))
		r.check(fmt.Sprintf("the teammate has the bytes at %d", at), err == nil && bytes.Equal(got, piece[at:at+mib]), "%s", errText(err))
	}
}

// dateFiles makes files of 8 pages on the server: made by the teammate, so that nobody
// here knows what happened to them before.
func dateFiles(l *lab, n int) (names []string) {
	must(os.MkdirAll(filepath.Join(mate, "inside-date"), 0o755), "the folder of the files")
	for i := range n {
		rel := fmt.Sprintf("inside-date/%s-%d-%d", l.arm, time.Now().UnixNano(), i)
		must(os.WriteFile(filepath.Join(mate, rel), content(uint64(i), 8*datePage), 0o644), "a file of the server")
		names = append(names, rel)
	}
	l.start(serverOpts{})
	for _, rel := range names {
		l.visible(rel, 8*datePage)
	}
	time.Sleep(2 * time.Second)
	return names
}

func dateSaves(l *lab, r *result) {
	names := dateFiles(l, 20)
	calls, x := l.dialNFS(), rand.New(rand.NewPCG(uint64(l.options.run), 65))
	files, closed := make([]*macFile, len(names)), make([]uint64, len(names))
	for i, rel := range names {
		files[i] = openMac(calls, rel)
	}
	first, later := 0, 0
	saves := l.rounds
	for n := 0; n < saves; n += len(files) {
		for i, m := range files {
			for range 1 + x.IntN(5) {
				var wait []chan uint32
				for range 1 + x.IntN(6) {
					wait = append(wait, m.write(x.IntN(8)*datePage, content(x.Uint64(), datePage)))
				}
				for _, ch := range wait {
					ended(ch, "WRITE")
				}
				if x.IntN(2) == 0 {
					ended(m.commit(), "COMMIT")
				}
				time.Sleep(time.Duration(x.IntN(30)) * time.Millisecond)
			}
			ended(m.commit(), "COMMIT")
			m.look()
			closed[i] = m.date()
		}
		time.Sleep(3 * time.Second) // the teammate's client keeps attributes for a second
		if n+len(files) >= saves {
			time.Sleep(7 * time.Second)
		}
		for i, m := range files {
			if closed[i] != onServer(names[i]) {
				first++
			}
			if m.look(); closed[i] != m.date() {
				later++
			}
		}
	}
	drops := 0
	for _, m := range files {
		drops += m.drops
	}
	r.set("saves", saves)
	r.set("mac_forgot_its_pages", drops)
	r.check("the date at the close is the teammate's", first == 0, "%d of %d are not", first, saves)
	r.check("the date at the close stays", later == 0, "%d of %d moved", later, saves)
}

func dateDatabase(l *lab, r *result) {
	rel := dateFiles(l, 1)[0]
	m := openMac(l.dialNFS(), rel)
	begin := time.Now()
	for i := range l.rounds {
		wal := m.write((i%8)*datePage, content(uint64(i), datePage))
		page := m.write(0, content(uint64(i+1), datePage))
		ended(wal, "WRITE")
		ended(page, "WRITE")
		ended(m.commit(), "COMMIT")
		m.look()
	}
	took := time.Since(begin).Seconds()
	r.set("transactions", l.rounds)
	r.set("transactions_per_s", round(float64(l.rounds)/took))
	r.set("mac_forgot_its_pages", m.drops)
	r.set("forgot_per_s", round(float64(m.drops)/took))
	closed := m.date()
	time.Sleep(3 * time.Second)
	m.look()
	r.check("the date at the close stays, and is the teammate's", closed == m.date() && closed == onServer(rel),
		"%x, %x, %x", closed, m.date(), onServer(rel))
}

func (m *macFile) read(page int) []byte {
	m.mu.Lock()
	have := m.pages[page]
	m.mu.Unlock()
	if have != nil {
		return have
	}
	reply := make(chan []byte, 1)
	m.mu.Lock()
	ch, err := m.c.call(&struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{nfsHeader(6), m.fh, uint64(page * datePage), datePage}, func(xid uint32) { m.what[xid] = "READ"; m.c.body[xid] = reply })
	m.mu.Unlock()
	must(err, "READ")
	status := <-ch
	body := <-reply
	if status == tryLater {
		time.Sleep(200 * time.Millisecond)
		return m.read(page)
	}
	if status != 0 || len(body) < 4+84+12+datePage {
		fail("READ: status %d, %d bytes", status, len(body))
	}
	data := bytes.Clone(body[4+84+12:][:datePage])
	m.mu.Lock()
	m.pages[page] = data
	m.mu.Unlock()
	m.look()
	return data
}

func dateTeammate(l *lab, r *result) {
	names := dateFiles(l, l.rounds)
	calls, x := l.dialNFS(), rand.New(rand.NewPCG(uint64(l.options.run), 66))
	kept, dropped, theirs, stale := 0, 0, 0, 0
	var slowest time.Duration
	for n, rel := range names {
		m := openMac(calls, rel)
		var did []string // shown when the Mac keeps old bytes
		note := func(format string, args ...any) {
			m.mu.Lock()
			defer m.mu.Unlock()
			did = append(did, fmt.Sprintf("%s "+format+" (the Mac has the date %x, forgot %d times)", append(append([]any{time.Now().Format("05.000")}, args...), m.known, m.drops)...))
		}
		their := func() {
			theirs++
			at := filepath.Join(mate, rel)
			st, err := os.Stat(at)
			must(err, "the teammate's look")
			f, err := os.OpenFile(at, os.O_WRONLY, 0)
			must(err, "the teammate's open")
			part, page, keeps := content(x.Uint64(), datePage), x.IntN(8), false
			_, err = f.WriteAt(part, int64(page*datePage))
			must(err, "the teammate's write")
			if keeps = x.IntN(3) == 0; keeps {
				must(os.Chtimes(at, st.ModTime(), st.ModTime()), "the teammate keeps the date")
			}
			must(f.Close(), "the teammate's close")
			note("the teammate changed page %d, keeps the date %v: %x", page, keeps, onServer(rel))
		}
		for range 12 {
			switch x.IntN(9) {
			case 0, 1, 2:
				var wait []chan uint32
				for _, page := range x.Perm(8)[:1+x.IntN(4)] { // macOS never has two WRITEs of one page on the way
					part := content(x.Uint64(), datePage)
					note("WRITE of page %d", page)
					ch := m.write(page*datePage, part)
					m.mu.Lock()
					m.pages[page] = part
					m.mu.Unlock()
					wait = append(wait, ch)
				}
				if x.IntN(4) == 0 {
					their()
				}
				for _, ch := range wait {
					ended(ch, "WRITE")
				}
				note("the WRITEs have their answers")
			case 3:
				ended(m.commit(), "COMMIT")
				note("COMMIT")
			case 4:
				their()
				time.Sleep(time.Duration(x.IntN(300)) * time.Millisecond)
			case 5:
				m.look()
				note("a look")
			default:
				page := x.IntN(8)
				m.read(page)
				note("READ of page %d", page)
			}
		}
		begin := time.Now()
		for {
			m.look()
			is, err := os.ReadFile(filepath.Join(mate, rel))
			must(err, "the teammate reads")
			var old []int
			for page, part := range m.pages {
				if !bytes.Equal(part, is[page*datePage:(page+1)*datePage]) {
					old = append(old, page)
				}
			}
			same := len(old) == 0
			if took := time.Since(begin); same || took > 40*time.Second {
				if !same {
					stale++
					note("the end: old bytes of the pages %v, on the server %x", old, onServer(rel))
					logf("file %d keeps old bytes:\n%s", n, strings.Join(did, "\n"))
				}
				slowest = max(slowest, took)
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		kept, dropped = kept+len(m.pages), dropped+m.drops
	}
	r.set("files", len(names))
	r.set("changes_of_the_teammate", theirs)
	r.set("pages_kept_at_the_end", kept)
	r.set("mac_forgot_its_pages", dropped)
	r.set("slowest_to_be_right_s", round(slowest.Seconds()))
	r.check("the Mac keeps nothing old", stale == 0, "%d of %d files", stale, len(names))
}
