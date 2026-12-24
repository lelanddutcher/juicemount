package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
)

const nfs3Jukebox = 10008

// once sends one request with a handle and the words after it, one time, and
// returns its NFS status. "Try later" is not sent again.
func (c *saveClient) once(proc uint32, args interface{}) (status uint32, err error) {
	r, err := c.v.Call(args)
	if err != nil {
		return 0, err
	}
	return xdr.ReadUint32(r)
}

func (c *saveClient) header(proc uint32) rpc.Header {
	return rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: proc, Cred: rpc.NewAuthUnix("t", 0, 0).Auth(), Verf: rpc.AuthNull}
}

func (c *saveClient) writeOnce(fh []byte, off int64, data []byte) (status uint32, err error) {
	return c.once(nfsc.NFSProc3Write, c.writeCall(fh, off, data))
}

func (c *saveClient) writeCall(fh []byte, off int64, data []byte) any {
	return &struct {
		rpc.Header
		FH       []byte
		Offset   uint64
		Count    uint32
		How      uint32
		Contents []byte
	}{c.header(nfsc.NFSProc3Write), fh, uint64(off), uint32(len(data)), 2, data}
}

func (c *saveClient) getAttrOnce(fh []byte) (uint32, error) {
	return c.once(nfsc.NFSProc3GetAttr, &struct {
		rpc.Header
		FH []byte
	}{c.header(nfsc.NFSProc3GetAttr), fh})
}

func (c *saveClient) readOnce(fh []byte, off uint64, count uint32) (uint32, error) {
	return c.once(nfsc.NFSProc3Read, &struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{c.header(nfsc.NFSProc3Read), fh, off, count})
}

func (c *saveClient) commitOnce(fh []byte) (uint32, error) {
	const commit = 21
	return c.once(commit, &struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{c.header(commit), fh, 0, 0})
}

// slowWrites makes each write in place take d.
func (x *oldHandleCase) slowWrites(d time.Duration) {
	x.p.srv.Handler().testBeforeInPlaceMutation = func(string, string) error { time.Sleep(d); return nil }
}

// macOS sends up to 128 WRITEs of a file at once, and one that is refused comes
// again after 4 to 30 s. So each has to get through at its first try. While they
// wait, WRITEs of other files go on.
func TestWritesInPlaceTakeTurns(t *testing.T) {
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		const n, size = 128, 4 << 10
		x.uploadedFile()
		fh, other := x.c.handleOf(x.T, x.name), x.c.create(x.T, "/other.txt", nil)
		free := make(chan struct{})
		x.p.srv.Handler().testBeforeInPlaceMutation = func(string, string) error { <-free; return nil }
		want := patternedPayload(n*size, 3)
		var wg sync.WaitGroup
		for i := range n {
			c := x.p.dial()
			wg.Add(1)
			go func() {
				defer wg.Done()
				if status, err := c.writeOnce(fh, int64(i)*size, want[i*size:(i+1)*size]); status != 0 || err != nil {
					x.Errorf("WRITE %d: status %d, %v", i, status, err)
				}
			}()
		}
		x.waiting(n - 1)
		at := time.Now()
		if status, err := x.c.writeOnce(other, 0, oneLine); status != 0 || err != nil || time.Since(at) > 5*time.Second {
			x.Errorf("a WRITE of another file: status %d, %v, after %v", status, err, time.Since(at))
		}
		close(free)
		wg.Wait()
		if got := x.onVolume(x.name); !bytes.Equal(got, want) {
			x.Error("the file does not have the bytes that were written")
		}
	}})
}

// waiting returns when n WRITEs wait for their turn. It gives up before
// writeTurnPatience ends their wait.
func (x *oldHandleCase) waiting(n int) {
	x.Helper()
	gate := &x.p.srv.Handler().writeTurns
	for end := time.Now().Add(12 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		gate.mu.Lock()
		have := gate.waiters
		gate.mu.Unlock()
		if have == n {
			return
		}
		if time.Now().After(end) {
			x.Fatalf("%d WRITEs wait, want %d", have, n)
		}
	}
}

func (x *oldHandleCase) nothingInTheLine() {
	x.Helper()
	gate := &x.p.srv.Handler().writeTurns
	gate.mu.Lock()
	defer gate.mu.Unlock()
	if len(gate.lanes) != 0 || gate.waiters != 0 || gate.inFlight != 0 {
		x.Errorf("something is left in the line: %d lanes, %d waiters, %d in flight", len(gate.lanes), gate.waiters, gate.inFlight)
	}
}

// A WRITE whose connection is gone does not run later: the client has sent it
// again, and maybe a newer one, on the next connection.
func TestAWriteOfAClosedConnectionDoesNotRun(t *testing.T) {
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		body := x.uploadedFile()
		fh := x.c.handleOf(x.T, x.name)
		done, err := x.p.srv.Handler().writeTurns.acquire(x.name[1:], time.Now().Add(time.Second), nil)
		if err != nil {
			x.Fatal(err)
		}
		// Not the RPC client: its Close can panic.
		call, conn := new(bytes.Buffer), net.Conn(nil)
		if err = xdr.Write(call, &struct {
			Xid, Type uint32
			Body      any
		}{1, 0, x.c.writeCall(fh, 0, oneLine)}); err == nil {
			conn, err = net.Dial("tcp", x.p.srv.Addr())
		}
		if err == nil {
			_, err = conn.Write(append(binary.BigEndian.AppendUint32(nil, 1<<31|uint32(call.Len())), call.Bytes()...))
		}
		if err != nil {
			x.Fatal(err)
		}
		x.waiting(1)
		conn.Close()
		x.waiting(0)
		done()
		if got := x.onVolume(x.name); !bytes.Equal(got, body) {
			x.Error("the WRITE changed the file after its client had left")
		}
		// The client leaves in the moment in which the WRITE gets the turn.
		gone, leave := context.WithCancel(context.Background())
		leave()
		if _, err := (&juiceFS{handler: x.p.srv.Handler()}).WriteTurn(gone, x.name, nil); !errors.Is(err, errFUSETimeout) {
			x.Errorf("the turn of a WRITE whose client has left: %v", err)
		}
		x.nothingInTheLine()
	}})
}

// While a long save in place runs, other requests see the file. Each waits for
// one WRITE and not for the save.
func TestALookGetsBetweenWritesInPlace(t *testing.T) {
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		x.uploadedFile()
		fh := x.c.handleOf(x.T, x.name)
		const each = 100 * time.Millisecond
		x.slowWrites(each)
		var stop atomic.Bool
		var wg sync.WaitGroup
		for i := range 8 {
			c := x.p.dial()
			wg.Add(1)
			go func() {
				defer wg.Done()
				for !stop.Load() {
					if status, err := c.writeOnce(fh, int64(i)*64<<10, patternedPayload(64<<10, 3)); status != 0 || err != nil {
						x.Errorf("a WRITE: status %d, %v", status, err)
						return
					}
				}
			}()
		}
		time.Sleep(3 * each)
		look := x.p.dial()
		for name, call := range map[string]func() (uint32, error){
			"GETATTR": func() (uint32, error) { return look.getAttrOnce(fh) },
			"READ":    func() (uint32, error) { return look.readOnce(fh, 0, 4096) },
			"COMMIT":  func() (uint32, error) { return look.commitOnce(fh) },
			"LOOKUP": func() (uint32, error) {
				_, _, err := look.v.Lookup(x.name, false)
				return 0, err
			},
		} {
			for range 5 {
				at := time.Now()
				if status, err := call(); status != 0 || err != nil {
					x.Errorf("%s: status %d, %v", name, status, err)
				}
				if took := time.Since(at); took > 5*each {
					x.Errorf("%s took %v; one WRITE takes %v and 8 wait", name, took, each)
				}
			}
		}
		stop.Store(true)
		wg.Wait()
	}})
}

// A WRITE waits as long as the line moves, and is sent again by the client when
// the one before it hangs.
func TestAWriteWaitsWhileTheLineMoves(t *testing.T) {
	const patience, each, n = 400 * time.Millisecond, 100 * time.Millisecond, 10
	old := writeTurnPatience
	writeTurnPatience = patience
	t.Cleanup(func() { writeTurnPatience = old })
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		body := x.uploadedFile()
		fh := x.c.handleOf(x.T, x.name)
		gate := &x.p.srv.Handler().writeTurns
		done, err := gate.acquire(x.name[1:], time.Now().Add(time.Second), nil)
		if err != nil {
			x.Fatal(err)
		}
		if status, err := x.c.writeOnce(fh, 0, oneLine); status != nfs3Jukebox || err != nil {
			x.Errorf("a WRITE behind one that hangs: status %d, %v, want try later", status, err)
		}
		if got := x.onVolume(x.name); !bytes.Equal(got, body) {
			x.Error("the refused WRITE changed the file")
		}
		done()
		x.slowWrites(each)
		var wg sync.WaitGroup
		for i := range n {
			c := x.p.dial()
			wg.Add(1)
			go func() {
				defer wg.Done()
				if status, err := c.writeOnce(fh, 0, oneLine); status != 0 || err != nil {
					x.Errorf("WRITE %d of a line of %v: status %d, %v", i, n*each, status, err)
				}
			}()
		}
		wg.Wait()
		x.nothingInTheLine()
	}})
}

// The WRITEs of a save that waits in the local copy take no turn: they do not
// wait for the server.
func TestASaveInTheLocalCopyTakesNoTurn(t *testing.T) {
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		done, err := x.p.srv.Handler().writeTurns.acquire(x.name[1:], time.Now().Add(time.Second), nil)
		if err != nil {
			x.Fatal(err)
		}
		defer done()
		fh, at := x.c.create(x.T, x.name, nil), time.Now()
		if status, err := x.c.writeOnce(fh, 0, patternedPayload(64<<10, 5)); status != 0 || err != nil || time.Since(at) > 5*time.Second {
			x.Errorf("a WRITE of a new file: status %d, %v, after %v", status, err, time.Since(at))
		}
	}})
}

// A look goes before the WRITEs that wait, and a stop ends every wait.
func TestTheLineOfAFile(t *testing.T) {
	g := &continuationGate{}
	far := time.Now().Add(time.Minute)
	first, err := g.acquire("a", far, nil)
	if err != nil {
		t.Fatal(err)
	}
	order := make(chan string, 3)
	queued := make(chan struct{})
	wait := func(who string, front bool) {
		go func() {
			done, err := g.acquireAs("a", gateWait{deadline: far, look: front, onQueued: func() { queued <- struct{}{} }})
			if err != nil {
				order <- fmt.Sprint(who, " refused ", errors.Is(err, errFUSETimeout))
				return
			}
			order <- who
			done()
		}()
		<-queued
	}
	wait("write 1", false)
	wait("write 2", false)
	wait("look", true)
	first()
	for _, want := range []string{"look", "write 1", "write 2"} {
		if got := <-order; got != want {
			t.Errorf("%s, want %s", got, want)
		}
	}
	if first, err = g.acquire("a", far, nil); err != nil {
		t.Fatal(err)
	}
	wait("write 3", false)
	g.beginStop()
	if got := <-order; got != "write 3 refused true" {
		t.Error(got)
	}
	first()
	if !g.stop(time.Second) {
		t.Error("the line did not end")
	}
}

// Neither the WRITEs nor the looks take the places of the others.
func TestTheLineOfAFileHasTwoLimits(t *testing.T) {
	g := &continuationGate{limit: writeTurnWaiterCap}
	soon := time.Now().Add(20 * time.Second)
	first, err := g.acquire("a", soon, nil)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, kind := range []struct {
		name string
		look bool
		most int
	}{{"WRITEs", false, 256}, {"looks", true, 24}} {
		queued, refused := make(chan struct{}, 300), atomic.Int32{}
		for range kind.most + 5 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				done, err := g.acquireAs("a", gateWait{deadline: soon, look: kind.look, onQueued: func() { queued <- struct{}{} }})
				if err != nil {
					refused.Add(1)
					queued <- struct{}{}
					return
				}
				done()
			}()
		}
		for range kind.most + 5 {
			<-queued
		}
		if refused.Load() != 5 {
			t.Errorf("%d of %d %s were refused, want 5", refused.Load(), kind.most+5, kind.name)
		}
	}
	other, err := g.acquire("b", soon, nil)
	if err != nil {
		t.Errorf("a WRITE to another file: %v", err)
	} else {
		other()
	}
	first()
	wg.Wait()
	if g.waiters != 0 || g.looks != 0 || g.inFlight != 0 || len(g.lanes) != 0 {
		t.Errorf("left: %d waiters, %d looks, %d in flight, %d lines", g.waiters, g.looks, g.inFlight, len(g.lanes))
	}
}

// While a WRITE inside a file runs, GETATTR and LOOKUP show the file as it was.
// While one makes it longer they wait, and so does every READ.
func TestALookDoesNotWaitForAWriteInsideTheFile(t *testing.T) {
	for _, longer := range []bool{false, true} {
		runOldHandleCases(t, map[string]func(x *oldHandleCase){fmt.Sprint("longer=", longer): func(x *oldHandleCase) {
			body := x.uploadedFile()
			fh, off, want := x.c.handleOf(x.T, x.name), int64(0), uint64(len(body))
			if longer {
				off, want = int64(len(body)), want+uint64(len(oneLine))
			}
			began, free := make(chan struct{}), make(chan struct{})
			x.p.srv.Handler().testBeforeInPlaceMutation = func(string, string) error { close(began); <-free; return nil }
			wrote := make(chan error, 1)
			writer := x.p.dial()
			go func() {
				status, err := writer.writeOnce(fh, off, oneLine)
				if status != 0 {
					err = errors.Join(err, fmt.Errorf("status %d", status))
				}
				wrote <- err
			}()
			<-began
			answers := make(chan string, 4)
			for name, call := range map[string]func(c *saveClient) (uint32, error){
				"GETATTR": func(c *saveClient) (uint32, error) { return c.getAttrOnce(fh) },
				"LOOKUP": func(c *saveClient) (uint32, error) {
					info, _, err := c.v.Lookup(x.name, false)
					if err == nil && uint64(info.Size()) != want {
						err = fmt.Errorf("%d bytes, want %d", info.Size(), want)
					}
					return 0, err
				},
				"READ": func(c *saveClient) (uint32, error) { return c.readOnce(fh, 0, 10) },
			} {
				c := x.p.dial()
				go func() {
					status, err := call(c)
					if status != 0 || err != nil {
						x.Errorf("%s: status %d, %v", name, status, err)
					}
					answers <- name
				}()
			}
			var now []string
			for end := time.After(time.Second); end != nil; {
				select {
				case name := <-answers:
					now = append(now, name)
				case <-end:
					end = nil
				}
			}
			close(free)
			for range 3 - len(now) {
				<-answers
			}
			slices.Sort(now)
			if longer && len(now) != 0 || !longer && !slices.Equal(now, []string{"GETATTR", "LOOKUP"}) {
				x.Errorf("answered while the WRITE ran: %v", now)
			}
			if err := <-wrote; err != nil {
				x.Errorf("the WRITE: %v", err)
			}
		}})
	}
}

// The open of a request that timed out goes on and owns the name. The WRITEs that
// come next wait for its end, and so do the looks.
func TestAWriteWaitsForAnOpenThatTimedOut(t *testing.T) {
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		x.uploadedFile()
		fh := x.c.handleOf(x.T, x.name)
		lateOpen := func() {
			late := x.p.srv.Handler().namespace.begin([]string{x.name})
			if late == nil {
				x.Fatal("the name is not free")
			}
			time.AfterFunc(500*time.Millisecond, func() { late.finish(nil) })
		}
		lateOpen()
		var wg sync.WaitGroup
		for i := range 3 {
			c := x.p.dial()
			wg.Add(1)
			go func() {
				defer wg.Done()
				if status, err := c.writeOnce(fh, 0, oneLine); status != 0 || err != nil {
					x.Errorf("WRITE %d: status %d, %v", i, status, err)
				}
			}()
		}
		wg.Wait()
		lateOpen()
		if status, err := x.c.readOnce(fh, 0, 10); status != 0 || err != nil {
			x.Errorf("a READ behind the open: status %d, %v", status, err)
		}
		x.nothingInTheLine()
	}})
}

// A WRITE that has the turn waits longer for its own open than other changes do.
func TestAWriteWithTheTurnWaitsForItsOpen(t *testing.T) {
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		x.uploadedFile()
		fh := x.c.handleOf(x.T, x.name)
		x.p.srv.Handler().testWriteFDStat = func(f *os.File) (os.FileInfo, error) {
			time.Sleep(lanFUSEStatTimeout + 400*time.Millisecond)
			return f.Stat()
		}
		if status, err := x.c.writeOnce(fh, 0, oneLine); status != 0 || err != nil {
			x.Errorf("a WRITE with a slow open: status %d, %v", status, err)
		}
	}})
}
