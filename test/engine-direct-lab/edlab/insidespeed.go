//go:build linux

package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// How fast is a program that changes many bytes inside a file of the server: a
// database, `rsync --inplace`, `dd conv=notrunc`, the rest of an export?
//
// macOS cuts each write of a program into WRITEs of 128 KB to 1 MB (its `wsize`),
// sends up to 128 of them at the same time on one connection, each one once, and
// lets the program go on while fewer than 128 wait for their answer. The kernel's
// client of Linux sends far fewer at once, so the case sends the calls itself
// (-way mac). -way dd is the same change through the kernel's mount with that
// `wsize`. -way small is one small write alone, -rounds times: a line added to a
// file and 700 bytes changed in the middle of one.
//
// The files are made once, on a fast link (-way prepare -files N): 130 MiB each,
// in the folder inside-speed. A run changes -mb MiB from 10 MiB on in file number
// -run, and counts the round trips and the bytes on the link meanwhile.

const (
	speedFolder = "inside-speed"
	speedFile   = 130 * mib
	speedStart  = 10 * mib
)

func speedName(arm string, n int) string {
	return fmt.Sprintf("%s/%s-%d.bin", speedFolder, arm, n)
}

func caseInsideSpeed(l *lab, r *result) {
	if l.mb*mib+speedStart > speedFile-mib {
		fail("-mb is at most %d", (speedFile-speedStart)/mib-1)
	}
	switch l.way {
	case "prepare":
		must(os.MkdirAll(filepath.Join(mate, speedFolder), 0o755), "the folder of the files")
		made := 0
		for n := 1; n <= l.files; n++ {
			at := filepath.Join(mate, speedName(l.arm, n))
			if st, err := os.Stat(at); err == nil && st.Size() == speedFile && !l.again {
				continue
			}
			must(os.WriteFile(at, content(uint64(5000+n), speedFile), 0o644), "a file of the server")
			made++
		}
		must(os.WriteFile(filepath.Join(mate, speedFolder, l.arm+"-log.txt"), []byte("first\n"), 0o644), "a file of the server")
		must(os.WriteFile(filepath.Join(mate, speedFolder, l.arm+"-table.bin"), content(7, 4*mib), 0o644), "a file of the server")
		r.set("files_made", made)
		r.check("the files are on the server", true, "%d new", made)
	case "small":
		speedSmall(l, r)
	case "mac", "dd":
		speedMany(l, r)
	default:
		fail("-way is prepare, mac, dd or small")
	}
}

// speedMany changes l.mb MiB inside one file.
func speedMany(l *lab, r *result) {
	rpc.DefaultReadTimeout = 30 * time.Minute // nothing is sent twice
	rel := speedName(l.arm, l.options.run)
	old := content(uint64(5000+l.options.run), speedFile)
	size, each := l.mb*mib, l.part<<10
	piece := content(uint64(time.Now().UnixNano()), size)
	l.launch(serverOpts{})
	l.mount(fmt.Sprintf("wsize=%d", each))
	l.visible(rel, speedFile)
	time.Sleep(2 * time.Second) // the lists of the app are filled

	r.set("mib", l.mb)
	r.set("write_kb", l.part)
	var writes []float64
	var programs []float64
	var later int
	var werr error
	link := countLink()
	laterBefore := refused()
	begin := time.Now()
	if l.way == "dd" {
		werr = l.rec.do("write inside the file", func() error {
			f, err := os.OpenFile(filepath.Join(vol, rel), os.O_WRONLY, 0)
			if err != nil {
				return err
			}
			for off := 0; off < size && err == nil; off += mib {
				at := time.Now()
				_, err = f.WriteAt(piece[off:min(off+mib, size)], int64(speedStart+off))
				programs = append(programs, time.Since(at).Seconds())
			}
			at := time.Now()
			err = errors.Join(err, f.Sync(), f.Close())
			r.set("close_s", round(time.Since(at).Seconds()))
			return err
		})
	} else {
		calls := l.dialNFS()
		fh, err := calls.lookup(rel)
		must(err, "the file")
		unmountVol() // only this client asks now
		link.stop()
		link = countLink()
		begin = time.Now()
		writes, programs, later, werr = writeAsMac(fh, piece, speedStart, each, l.atOnce)
		at := time.Now()
		if werr == nil {
			werr = calls.commitOf(&timedCalls{}, fh)
		}
		r.set("close_s", round(time.Since(at).Seconds()))
	}
	took := time.Since(begin)
	counted := link.stop()
	r.check("the change ended without an error", werr == nil, "%s", errText(werr))
	r.set("seconds", round(took.Seconds()))
	r.set("mbit_per_s", round(float64(size)*8/1e6/took.Seconds()))
	r.set("longest_write_of_the_program_s", round(maxOf(programs)))
	if len(writes) > 0 {
		r.set("writes", len(writes))
		r.set("write_median_s", round(median(writes)))
		r.set("write_longest_s", round(maxOf(writes)))
		r.set("writes_told_try_later", later)
	}
	r.set("answers_try_later", refused()-laterBefore)
	r.set("trips_to_the_database", counted.databaseTrips)
	r.set("trips_to_the_blocks", counted.blockTrips)
	r.set("connections", counted.connections)
	r.set("sent_on_the_link_mb", round(counted.sentMB))
	r.set("sent_on_the_link_percent", round(counted.sentMB*1e6*100/float64(size)))
	r.set("sent_to_the_database_mb", round(counted.databaseMB))
	r.set("sent_to_the_blocks_mb", round(counted.blocksMB))
	r.set("answers_mb", round(counted.answersMB))
	r.set("packets_not_counted", counted.lost)

	// The teammate's client keeps attributes for a second.
	time.Sleep(1500 * time.Millisecond)
	got, err := os.ReadFile(filepath.Join(mate, rel))
	wrong := "ok"
	switch {
	case err != nil:
		wrong = err.Error()
	case len(got) != speedFile:
		wrong = fmt.Sprintf("%d bytes, want %d", len(got), speedFile)
	case !bytes.Equal(got[speedStart:speedStart+size], piece):
		wrong = fmt.Sprintf("other bytes in the changed part, first at %d", speedStart+firstDifference(got[speedStart:speedStart+size], piece))
	case !bytes.Equal(got[:speedStart], old[:speedStart]):
		wrong = "other bytes before the changed part"
	case !bytes.Equal(got[speedFile-10*mib:], old[speedFile-10*mib:]):
		wrong = "other bytes at the end of the file"
	}
	r.check("the server has exactly the bytes", wrong == "ok", "%s", wrong)
	l.rec.report(r)
}

func firstDifference(a, b []byte) int {
	for i := range a {
		if a[i] != b[i] {
			return i
		}
	}
	return -1
}

// macConn is one connection that sends calls in the order in which they are given,
// as macOS does, and takes the answers as they come. The client library sends
// from many goroutines, in the order in which they get its lock.
type macConn struct {
	conn net.Conn
	send sync.Mutex
	mu   sync.Mutex
	next uint32
	wait map[uint32]chan uint32 // xid -> the NFS status of the answer
	body map[uint32]chan []byte // xid -> what is behind the status, for a caller that asks
	err  error
	// answer, when set, sees each answer before its caller, in the order in which they come.
	answer func(xid, status uint32, body []byte)
}

func dialMac() *macConn {
	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", nfsPort))
	must(err, "NFS connection")
	c := &macConn{conn: conn, next: 1000, wait: map[uint32]chan uint32{}, body: map[uint32]chan []byte{}}
	go c.read()
	return c
}

func (c *macConn) read() {
	fail := func(err error) {
		c.mu.Lock()
		c.err = err
		for _, ch := range c.wait {
			close(ch)
		}
		c.wait = nil
		c.mu.Unlock()
	}
	r := bufio.NewReaderSize(c.conn, 1<<16)
	for {
		var reply []byte
		for last := false; !last; {
			var head [4]byte
			if _, err := io.ReadFull(r, head[:]); err != nil {
				fail(err)
				return
			}
			n := binary.BigEndian.Uint32(head[:])
			last = n>>31 == 1
			part := make([]byte, n&^(1<<31))
			if _, err := io.ReadFull(r, part); err != nil {
				fail(err)
				return
			}
			reply = append(reply, part...)
		}
		// xid, REPLY, accepted, verifier (flavor, length, bytes), accept status, NFS status
		if len(reply) < 20 {
			fail(errors.New("a short answer"))
			return
		}
		at := 20 + int(binary.BigEndian.Uint32(reply[16:])+3)&^3
		status := uint32(1 << 30) // not an NFS answer
		if binary.BigEndian.Uint32(reply[8:]) == 0 && len(reply) >= at+8 && binary.BigEndian.Uint32(reply[at:]) == 0 {
			status = binary.BigEndian.Uint32(reply[at+4:])
		}
		xid := binary.BigEndian.Uint32(reply)
		if at += 8; at > len(reply) {
			at = len(reply)
		}
		if c.answer != nil {
			c.answer(xid, status, reply[at:])
		}
		c.mu.Lock()
		ch, body := c.wait[xid], c.body[xid]
		delete(c.wait, xid)
		delete(c.body, xid)
		c.mu.Unlock()
		if body != nil {
			body <- reply[at:]
		}
		if ch != nil {
			ch <- status
		}
	}
}

// write sends one WRITE, now, and returns where its NFS status will come.
func (c *macConn) write(fh []byte, off int, part []byte) (chan uint32, error) {
	return c.call(&struct {
		rpc.Header
		FH            []byte
		Offset        uint64
		Count, Stable uint32
		Data          []byte
	}{nfsHeader(nfsc.NFSProc3Write), fh, uint64(off), uint32(len(part)), 0, part}, nil)
}

// call sends one call, now, and returns where its NFS status will come. sent, when set,
// hears its number before it goes.
func (c *macConn) call(args any, sent func(xid uint32)) (chan uint32, error) {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return nil, c.err
	}
	c.next++
	xid, ch := c.next, make(chan uint32, 1)
	c.wait[xid] = ch
	if sent != nil {
		sent(xid)
	}
	c.mu.Unlock()
	call := new(bytes.Buffer)
	call.Write([]byte{0, 0, 0, 0})
	err := xdr.Write(call, &struct {
		Xid, Type uint32
		Body      any
	}{xid, 0, args})
	if err != nil {
		return nil, err
	}
	frame := call.Bytes()
	binary.BigEndian.PutUint32(frame, 1<<31|uint32(len(frame)-4))
	c.send.Lock()
	_, err = c.conn.Write(frame)
	c.send.Unlock()
	return ch, err
}

// writeAsMac sends body to the file from start on, as a program on a Mac does that
// writes 1 MiB at a time: WRITEs of each bytes in the order of the file, on one
// connection, each one once, at most atOnce without an answer. After "try later" a
// WRITE comes again after 4, 8, 16 and then 30 s. It returns how long each WRITE
// took, how long each write of the program had to wait for free places, and how
// many answers were "try later".
func writeAsMac(fh, body []byte, start, each, atOnce int) (writes, programs []float64, later int, err error) {
	c := dialMac()
	defer c.conn.Close()
	places := make(chan struct{}, atOnce)
	var wg sync.WaitGroup
	var mu sync.Mutex
	failed := func() error { mu.Lock(); defer mu.Unlock(); return err }
	fail := func(e error) {
		mu.Lock()
		if err == nil {
			err = e
		}
		mu.Unlock()
	}
	for block := 0; block < len(body) && failed() == nil; block += mib {
		at := time.Now()
		end := min(block+mib, len(body))
		for off := block; off < end; off += each {
			part := body[off:min(off+each, end)]
			places <- struct{}{}
			sent := time.Now()
			answer, e := c.write(fh, start+off, part)
			if e != nil {
				fail(e)
				<-places
				break
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-places }()
				for pause := 4 * time.Second; ; pause = min(2*pause, 30*time.Second) {
					status, ok := <-answer
					if !ok {
						fail(errors.New("the connection ended"))
						return
					}
					if status != tryLater {
						if status != 0 {
							fail(fmt.Errorf("WRITE at %d: NFS status %d", start+off, status))
						}
						mu.Lock()
						writes = append(writes, time.Since(sent).Seconds())
						mu.Unlock()
						return
					}
					mu.Lock()
					later++
					mu.Unlock()
					time.Sleep(pause)
					if answer, e = c.write(fh, start+off, part); e != nil {
						fail(e)
						return
					}
				}
			}()
		}
		programs = append(programs, time.Since(at).Seconds())
	}
	wg.Wait()
	return writes, programs, later, err
}

// speedSmall is one small write alone, many times: what a program waits for.
func speedSmall(l *lab, r *result) {
	log, table := filepath.Join(speedFolder, l.arm+"-log.txt"), filepath.Join(speedFolder, l.arm+"-table.bin")
	must(os.WriteFile(filepath.Join(mate, log), []byte("first\n"), 0o644), "a file of the server")
	l.start(serverOpts{})
	l.visible(log, 6)
	l.visible(table, 4*mib)
	time.Sleep(2 * time.Second)
	rounds := l.rounds
	var lines, middles []float64
	bad := 0
	link := countLink()
	for i := range rounds {
		at := time.Now()
		if l.rec.do("echo >>", func() error { return appendLine(filepath.Join(vol, log), fmt.Sprintf("line %d\n", i)) }) != nil {
			bad++
		}
		lines = append(lines, time.Since(at).Seconds())
	}
	afterLines := link.now()
	for i := range rounds {
		piece := content(uint64(1000+i), 700)
		off := int64((i*37_123 + 5) % (4*mib - 700))
		at := time.Now()
		if l.rec.do("change in the middle", func() error {
			f, err := os.OpenFile(filepath.Join(vol, table), os.O_WRONLY, 0)
			if err != nil {
				return err
			}
			_, err = f.WriteAt(piece, off)
			return errors.Join(err, f.Close())
		}) != nil {
			bad++
		}
		middles = append(middles, time.Since(at).Seconds())
	}
	all := link.stop()
	sort.Float64s(lines)
	sort.Float64s(middles)
	r.set("rounds", rounds)
	r.set("line_added_median_s", round(median(lines)))
	r.set("line_added_p90_s", round(lines[len(lines)*9/10]))
	r.set("line_added_max_s", round(maxOf(lines)))
	r.set("middle_median_s", round(median(middles)))
	r.set("middle_p90_s", round(middles[len(middles)*9/10]))
	r.set("middle_max_s", round(maxOf(middles)))
	r.set("line_trips_each", round(float64(afterLines.databaseTrips+afterLines.blockTrips)/float64(rounds)))
	r.set("middle_trips_each", round(float64(all.databaseTrips+all.blockTrips-afterLines.databaseTrips-afterLines.blockTrips)/float64(rounds)))
	time.Sleep(1500 * time.Millisecond)
	b, err := os.ReadFile(filepath.Join(mate, log))
	n := strings.Count(string(b), "\n")
	r.check("every small write works", bad == 0 && err == nil && n == rounds+1, "%d failed; the log has %d lines, want %d; %s", bad, n, rounds+1, errText(err))
	l.rec.report(r)
}
