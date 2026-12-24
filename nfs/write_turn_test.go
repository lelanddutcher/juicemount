package nfs

import (
	"bytes"
	"errors"
	"fmt"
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
	return c.once(nfsc.NFSProc3Write, &struct {
		rpc.Header
		FH       []byte
		Offset   uint64
		Count    uint32
		How      uint32
		Contents []byte
	}{c.header(nfsc.NFSProc3Write), fh, uint64(off), uint32(len(data)), 2, data})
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

// macOS sends up to 16 WRITEs of a file at once, and one that is refused comes
// again after 4 to 30 s. So each has to get through at its first try.
func TestWritesInPlaceTakeTurns(t *testing.T) {
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		x.uploadedFile()
		fh := x.c.handleOf(x.T, x.name)
		x.slowWrites(20 * time.Millisecond)
		want := patternedPayload(16*64<<10, 3)
		var wg sync.WaitGroup
		for i := range 16 {
			c := x.p.dial()
			wg.Add(1)
			go func() {
				defer wg.Done()
				if status, err := c.writeOnce(fh, int64(i)*64<<10, want[i*64<<10:(i+1)*64<<10]); status != 0 || err != nil {
					x.Errorf("WRITE %d: status %d, %v", i, status, err)
				}
			}()
		}
		wg.Wait()
		if got := x.onVolume(x.name); !bytes.Equal(got, want) {
			x.Errorf("the file has %d bytes and they are not the ones that were written", len(got))
		}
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

// A WRITE that does not get its turn in time is sent again by the client, and
// one that never ends does not hold the others for ever.
func TestAWriteThatWaitsTooLongIsSentAgain(t *testing.T) {
	old := writeTurnWait
	writeTurnWait = 200 * time.Millisecond
	t.Cleanup(func() { writeTurnWait = old })
	runOldHandleCases(t, map[string]func(x *oldHandleCase){"": func(x *oldHandleCase) {
		body := x.uploadedFile()
		fh := x.c.handleOf(x.T, x.name)
		gate := &x.p.srv.Handler().writeTurns
		if gate.limit != writeTurnWaiterCap {
			x.Errorf("%d WRITEs may wait, want %d", gate.limit, writeTurnWaiterCap)
		}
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
		if status, err := x.c.writeOnce(fh, 0, oneLine); status != 0 || err != nil {
			x.Errorf("the same WRITE later: status %d, %v", status, err)
		}
		gate.mu.Lock()
		defer gate.mu.Unlock()
		if len(gate.lanes) != 0 || gate.waiters != 0 || gate.inFlight != 0 {
			x.Errorf("something is left in the line: %d lanes, %d waiters, %d in flight", len(gate.lanes), gate.waiters, gate.inFlight)
		}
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
		if status, err := x.c.writeOnce(fh, 0, patternedPayload(64<<10, 5)); status != 0 || err != nil || time.Since(at) > writeTurnWait/2 {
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
			done, err := g.acquireAt("a", far, func() { queued <- struct{}{} }, front)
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

// WRITEs that wait leave slots for the WRITEs of other files, and neither they
// nor the looks take the places of the others.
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
	}{{"WRITEs", false, 48}, {"looks", true, 24}} {
		queued, refused := make(chan struct{}, 200), atomic.Int32{}
		for range kind.most + 5 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				done, err := g.acquireAt("a", soon, func() { queued <- struct{}{} }, kind.look)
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
