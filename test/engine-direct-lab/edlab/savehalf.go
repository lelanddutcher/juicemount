//go:build linux

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

// A save in place that ends in its middle: a program empties a file of 50 MB that the
// server has and writes it again, and the server is killed (killhalf) or the power goes
// (power half) before the last byte. The server must keep the whole old file, also after
// the next start, and the person must see what came of the new one.
//
// The writer sends the NFS calls itself, as macOS does for `cp x film.mov`: size 0,
// WRITEs that need not be safe yet, a COMMIT now and then. The kernel's client is not
// used: a program with unsent bytes for a dead server cannot end, and with it can stand
// the whole machine.

const (
	halfFilm = 50_000_000
	halfPart = 512 << 10 // one WRITE
)

// halfWays is how much of what came was asked to be safe when the end comes. In the last
// one the bytes end in the middle of a block. For a new file that COMMIT is the end; the
// server must know that this file is not new.
var halfWays = []string{"no COMMIT", "a COMMIT after each 4 MiB", "at once after a COMMIT in the middle of a block"}

type nfsCalls struct {
	v    *nfsc.Target
	conn *rpc.Client
}

func (l *lab) dialNFS() *nfsCalls {
	addr := fmt.Sprintf("127.0.0.1:%d", nfsPort)
	// An answer that comes after the limit of the library blocks its connection for ever.
	rpc.DefaultReadTimeout = 2 * time.Minute
	c, err := rpc.DialTCP("tcp", addr, false)
	for n := 0; err != nil && n < 50; n++ { // it picks a random port, maybe one in use
		c, err = rpc.DialTCP("tcp", addr, false)
	}
	must(err, "NFS connection")
	v, err := (&nfsc.Mount{Client: c}).Mount(l.export, rpc.NewAuthUnix("edlab", 0, 0).Auth())
	must(err, "NFS export")
	return &nfsCalls{v: v, conn: c}
}

func nfsHeader(proc uint32) rpc.Header {
	return rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: proc,
		Cred: rpc.NewAuthUnix("edlab", 0, 0).Auth(), Verf: rpc.AuthNull}
}

const tryLater = 10008 // NFS3ERR_JUKEBOX

// call sends a request until the answer is not "try later".
func (c *nfsCalls) call(what string, args any) (io.ReadSeeker, error) {
	for {
		r, err := c.v.Call(args)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", what, err)
		}
		switch st, err := xdr.ReadUint32(r); {
		case err != nil:
			return nil, err
		case st == 0:
			return r, nil
		case st != tryLater:
			return nil, fmt.Errorf("%s: NFS status %d", what, st)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *nfsCalls) lookup(rel string) ([]byte, error) {
	_, fh, err := c.v.Lookup("/")
	for _, name := range strings.Split(path.Clean(rel), "/") {
		if err != nil {
			return nil, err
		}
		var r io.ReadSeeker
		if r, err = c.call("LOOKUP "+name, &struct {
			rpc.Header
			Dir  []byte
			Name string
		}{nfsHeader(nfsc.NFSProc3Lookup), fh, name}); err == nil {
			fh, err = xdr.ReadOpaque(r)
		}
	}
	return fh, err
}

func (c *nfsCalls) empty(fh []byte) error {
	_, err := c.call("SETATTR of the length", &struct { // the library does not know "try later"
		rpc.Header
		FH    []byte
		Attr  nfsc.Sattr3
		Guard uint32
	}{nfsHeader(nfsc.NFSProc3SetAttr), fh, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true}}, 0})
	return err
}

// writeHalf empties the file and writes body in the given way until the part number
// stopAt was answered; then it calls there. Only a writer that sends no COMMIT after its
// bytes goes on: the end comes while it writes.
func (c *nfsCalls) writeHalf(rel string, body []byte, way, stopAt int, committed func(size int), there func()) error {
	fh, err := c.lookup(rel)
	if err != nil {
		return err
	}
	if err := c.empty(fh); err != nil {
		return err
	}
	for i, off := 0, 0; off < len(body); i, off = i+1, off+halfPart {
		part := body[off:min(off+halfPart, len(body))]
		if way == 2 && i == stopAt {
			part = part[:len(part)-1234]
		}
		if _, err := c.call("WRITE", &struct {
			rpc.Header
			FH            []byte
			Offset        uint64
			Count, Stable uint32
			Data          []byte
		}{nfsHeader(nfsc.NFSProc3Write), fh, uint64(off), uint32(len(part)), 0, part}); err != nil {
			return err
		}
		if way == 1 && i%8 == 7 || way == 2 && (i%8 == 7 || i == stopAt) {
			if _, err := c.call("COMMIT", &struct {
				rpc.Header
				FH     []byte
				Offset uint64
				Count  uint32
			}{nfsHeader(nfsc.NFSProc3Commit), fh, 0, 0}); err != nil {
				return err
			}
			committed(off + len(part))
		}
		if i == stopAt {
			there()
			if way == 2 {
				return nil
			}
		}
		time.Sleep(5 * time.Millisecond) // a program that reads what it copies
	}
	return nil
}

// caseKillHalf: 20 files, 20 kills in the middle of a save in place.
func caseKillHalf(l *lab, r *result) {
	rounds := 20
	if l.rounds != 10 {
		rounds = l.rounds
	}
	name := func(i int) string { return fmt.Sprintf("%s/film-%02d.mov", l.dir, i) }
	for i := range rounds {
		must(os.WriteFile(filepath.Join(mate, name(i)), content(uint64(i), halfFilm), 0o644), "a file of the server")
	}
	parts := (halfFilm + halfPart - 1) / halfPart
	var least, most, committedRounds int
	least = halfFilm
	for i := range rounds {
		l.start(serverOpts{})
		l.visible(name(i), halfFilm)
		calls := l.dialNFS()
		unmountVol()
		way, stopAt, safe := i%len(halfWays), 1+rand.IntN(parts-2), 0
		reached, ended := make(chan struct{}), make(chan error, 1)
		go func() {
			ended <- calls.writeHalf(name(i), content(uint64(500+i), halfFilm), way, stopAt, func(n int) { safe = n }, func() { close(reached) })
		}()
		select {
		case <-reached:
		case err := <-ended:
			fail("round %d: the save ended by itself: %v", i, err)
		}
		time.Sleep(time.Duration(rand.IntN(8)) * time.Millisecond)
		_ = l.server.Process.Signal(syscall.SIGKILL)
		<-l.exited
		l.server = nil
		eachProcess(func(pid, _ int, _, exe string) {
			if strings.HasPrefix(exe, binDir+"/") && pid != os.Getpid() {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		})
		if err := <-ended; way != 2 && err == nil {
			fail("round %d: the save came to its end before the kill", i)
		}
		if safe > 0 {
			committedRounds++
		}
		came := (stopAt + 1) * halfPart
		least, most = min(least, came), max(most, came)
		logf("round %d: %s, %d of %d bytes, %d of them safe", i, halfWays[way], came, halfFilm, safe)
	}
	l.start(serverOpts{})
	names := map[string]string{}
	for i := range rounds {
		names[name(i)] = sum(content(uint64(i), halfFilm))
	}
	r.set("kills", rounds)
	r.set("bytes_that_came_least", least)
	r.set("bytes_that_came_most", most)
	r.set("rounds_with_a_COMMIT", committedRounds)
	l.oldFilesStay(r, names, rounds)
}

// oldFilesStay waits for the time in which a save is closed and uploaded, and then
// looks at every file: on the server, and through this Mac.
func (l *lab) oldFilesStay(r *result, old map[string]string, wantAside int) {
	time.Sleep(9 * time.Second) // a save without a new byte is closed after 5 s
	drained := l.drained(2 * time.Minute)
	var bad, here []string
	for rel, want := range old {
		if got, n, err := sumFile(filepath.Join(mate, rel)); err != nil || got != want {
			bad = append(bad, fmt.Sprintf("%s: %d bytes %s", path.Base(rel), n, errText(err)))
		}
		if got, n, err := sumFile(filepath.Join(vol, rel)); err != nil || got != want {
			here = append(here, fmt.Sprintf("%s: %d bytes %s", path.Base(rel), n, errText(err)))
		}
	}
	entries, _ := os.ReadDir(filepath.Join(mate, l.dir))
	s := l.spoolStatus()
	r.set("parts_on_the_server", len(bad))
	r.set("set_aside", s.Failed)
	r.check("the server has the whole old file", len(bad) == 0 && drained == nil, "%d of %d not; %s %s", len(bad), len(old),
		strings.Join(bad[:min(4, len(bad))], "; "), errText(drained))
	r.check("no other file on the server", len(entries) == len(old), "%d files, want %d", len(entries), len(old))
	r.check("this Mac shows the old file too", len(here) == 0, "%d of %d not; %s", len(here), len(old), strings.Join(here[:min(4, len(here))], "; "))
	r.check("the person sees what came", s.Failed == wantAside, "%d set aside, want %d", s.Failed, wantAside)
}

// powerHalf is the writer of `run.sh power half`: the cut comes at its line Q.
func powerHalf(l *lab, j *powerJournal, end time.Time) {
	rel := l.dir + "/film.mov"
	must(os.WriteFile(filepath.Join(mate, rel), content(1, halfFilm), 0o644), "a file of the server")
	l.visible(rel, halfFilm)
	calls, way, stopAt := l.dialNFS(), rand.IntN(len(halfWays)), 1+rand.IntN(halfFilm/halfPart-1)
	j.put(powerLine{ID: 1, Ph: "B", Op: halfWays[way], Path: rel, Size: (stopAt + 1) * halfPart})
	err := calls.writeHalf(rel, content(501, halfFilm), way, stopAt,
		func(n int) { j.put(powerLine{ID: 1, Ph: "C", Size: n}) }, func() { j.put(powerLine{Ph: "Q"}) })
	if err != nil {
		j.put(powerLine{ID: 1, Ph: "E", Err: err.Error()})
	}
	time.Sleep(time.Until(end))
}

func powerHalfCheck(l *lab, r *result) {
	f, err := os.Open(l.journal)
	must(err, "journal")
	defer f.Close()
	begun, commits, failed := powerLine{}, 0, ""
	for sc := bufio.NewScanner(f); sc.Scan(); {
		var line powerLine
		if json.Unmarshal(sc.Bytes(), &line) != nil {
			continue // the last line can be cut
		}
		switch {
		case line.Dir != "":
			l.dir = line.Dir
		case line.Ph == "B":
			begun = line
		case line.Ph == "C" && line.T < l.cutNS:
			commits++
		case line.Ph == "E" && line.T < l.cutNS:
			failed = line.Err
		}
	}
	if begun.Path == "" || failed != "" {
		fail("the writer did not get to the middle of its save: %s", failed)
	}
	l.start(serverOpts{})
	r.set("cut_in_the_middle", begun.Op)
	r.set("bytes_that_came", begun.Size)
	r.set("COMMITs_before_the_cut", commits)
	aside := 1
	if commits == 0 {
		// Nothing was promised. The disk of the cut can have the row or not.
		aside = min(1, l.spoolStatus().Failed)
	}
	l.oldFilesStay(r, map[string]string{begun.Path: sum(content(1, halfFilm))}, aside)
}
