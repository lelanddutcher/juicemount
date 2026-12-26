package nfs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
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

func (c *saveClient) accessOnce(fh []byte) (uint32, error) {
	return c.once(nfsc.NFSProc3Access, &struct {
		rpc.Header
		FH     []byte
		Access uint32
	}{c.header(nfsc.NFSProc3Access), fh, 1})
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
		x.nothingInTheLine()
		other := x.p.srv.Handler().namespace.begin([]string{x.name})
		gone, leave := context.WithCancel(context.Background())
		time.AfterFunc(100*time.Millisecond, leave)
		at := time.Now()
		if _, err := (&juiceFS{handler: x.p.srv.Handler()}).WriteTurn(gone, x.name, nil); !errors.Is(err, errFUSETimeout) || time.Since(at) > 5*time.Second {
			x.Errorf("the client left while its WRITE waited for another operation: %v after %v", err, time.Since(at))
		}
		other.finish(nil)
		if got := x.onVolume(x.name); !bytes.Equal(got, body) {
			x.Error("the WRITE changed the file after its client had left")
		}
		// The client leaves in the moment in which the WRITE gets the turn.
		gone, leave = context.WithCancel(context.Background())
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
			var took []time.Duration
			for range 5 {
				at := time.Now()
				if status, err := call(); status != 0 || err != nil {
					x.Errorf("%s: status %d, %v", name, status, err)
				}
				took = append(took, time.Since(at))
			}
			// Behind the line each of them is slow. One or two can be the test machine.
			if slices.Sort(took); took[2] > 5*each {
				x.Errorf("%s took %v; one WRITE takes %v and 8 wait", name, took, each)
			}
		}
		stop.Store(true)
		wg.Wait()
	}})
}

// A WRITE waits as long as the line moves, and is sent again by the client when
// the one before it hangs.
func TestAWriteWaitsWhileTheLineMoves(t *testing.T) {
	// The line lasts longer than the patience, and one step may take a second more
	// than it should: a busy test machine stops for a moment now and then.
	const patience, each, n = 1200 * time.Millisecond, 200 * time.Millisecond, 10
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
			turn, err := g.acquireAs("a", gateWait{deadline: far, look: front, onQueued: func() { queued <- struct{}{} }})
			if err != nil {
				order <- fmt.Sprint(who, " refused ", errors.Is(err, errFUSETimeout))
				return
			}
			order <- who
			turn.done()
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

func newSpoolHandler(t *testing.T) *JuiceMountHandler {
	t.Helper()
	fs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	return fs.handler
}

// 256 WRITEs may wait, and 24 looks on the whole volume, at one name or at many.
func TestTheLineHasTwoLimits(t *testing.T) {
	old := writeTurnPatience
	writeTurnPatience = 20 * time.Second
	t.Cleanup(func() { writeTurnPatience = old })
	h := newSpoolHandler(t)
	folder := h.namespace.begin([]string{"dir"})
	var wg sync.WaitGroup
	for _, kind := range []struct {
		name string
		most int
		wait func(i int, queued func()) error
	}{
		{"WRITEs of one file", writeTurnWaiterCap + 1, func(i int, queued func()) error { // one has the turn
			done, err := (&juiceFS{handler: h}).WriteTurn(context.Background(), "dir/a", queued)
			if err == nil {
				done()
			}
			return err
		}},
		{"looks at many files", lookWaiterCap, func(i int, queued func()) error {
			done, err := h.namespace.busy(fmt.Sprint("dir/", i), false).(*busyName).AwaitName(context.Background())
			if err == nil {
				done()
			}
			return err
		}},
	} {
		refused := make(chan error, 300)
		for i := range kind.most + 5 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := kind.wait(i, func() {}); err != nil {
					refused <- err
				}
			}()
		}
		for range 5 {
			select {
			case <-refused:
			case <-time.After(10 * time.Second):
				t.Fatalf("%s: more than %d wait", kind.name, kind.most)
			}
		}
		select {
		case <-refused:
			t.Errorf("%s: fewer than %d wait", kind.name, kind.most)
		case <-time.After(200 * time.Millisecond):
		}
	}
	folder.finish(nil)
	wg.Wait()
	g := &h.writeTurns
	if g.waiters != 0 || g.looks != 0 || g.inFlight != 0 || len(g.lanes) != 0 {
		t.Errorf("left: %d waiters, %d looks, %d in flight, %d lines", g.waiters, g.looks, g.inFlight, len(g.lanes))
	}
}

// While a WRITE inside a file runs, GETATTR and LOOKUP show the file as it was.
// While one makes it longer they wait, and so does every READ. ACCESS never waits.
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
				"READ":   func(c *saveClient) (uint32, error) { return c.readOnce(fh, 0, 10) },
				"ACCESS": func(c *saveClient) (uint32, error) { return c.accessOnce(fh) },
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
			for range 4 - len(now) {
				<-answers
			}
			slices.Sort(now)
			if at := []string{"ACCESS", "GETATTR", "LOOKUP"}; !longer && !slices.Equal(now, at) || longer && !slices.Equal(now, at[:1]) {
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

// One WRITE of a save fails while the server is away for a moment. The Mac throws
// the bytes of a WRITE away when it gets an error, so those behind it wait until
// the name is settled. Only the WRITE that failed gets one, and none when the
// outage is known to be short.
func TestWritesBehindAFailedOneAreWritten(t *testing.T) {
	for _, short := range []bool{false, true} {
		runOldHandleCases(t, map[string]func(x *oldHandleCase){fmt.Sprint("short=", short): func(x *oldHandleCase) {
			const n, size, away = 20, 4 << 10, 2 * time.Second
			want := bytes.Clone(x.uploadedFile())
			fh, h := x.c.handleOf(x.T, x.name), x.p.srv.Handler()
			if short {
				h.blipHook = func() bool { return true }
			}
			var failed atomic.Bool
			h.testSyncOnlineMutation = func(f *os.File) error {
				if !failed.CompareAndSwap(false, true) {
					return f.Sync()
				}
				x.waiting(n - 1)
				pin.SetFUSEIdentityPath(filepath.Join(x.p.volume("/"), "mount-check"))
				time.AfterFunc(away, pin.ResetFUSEIdentityForTest)
				return syscall.EIO
			}
			defer pin.ResetFUSEIdentityForTest()
			var lost atomic.Int32
			var wg sync.WaitGroup
			for i := range n {
				c, block := x.p.dial(), bytes.Repeat([]byte{byte('a' + i)}, size)
				copy(want[i*size:], block)
				wg.Add(1)
				go func() {
					defer wg.Done()
					status, err := c.writeOnce(fh, int64(i)*size, block)
					if status == nfs3Jukebox {
						time.Sleep(4 * time.Second)
						status, err = c.writeOnce(fh, int64(i)*size, block)
					}
					if status != 0 || err != nil {
						lost.Add(1)
						x.Logf("WRITE %d: status %d, %v", i, status, err)
					}
				}()
			}
			wg.Wait()
			if got := lost.Load(); got > 1 || short && got != 0 {
				x.Errorf("%d of %d WRITEs gave the program an error", got, n)
			}
			if got := x.onVolume(x.name); !bytes.Equal(got[:n*size], want[:n*size]) {
				x.Error("the file does not have the bytes that were written")
			}
			x.nothingInTheLine()
		}})
	}
}

// failedFolder leaves the folder of the file as a rename does that failed after it
// changed something, age ago, while the server does not answer.
func (x *oldHandleCase) failedFolder(age time.Duration) (end func()) {
	x.Helper()
	c := &x.p.srv.Handler().namespace
	op := c.begin([]string{path.Dir(x.name)})
	if op == nil {
		x.Fatal("the folder is not free")
	}
	var back atomic.Bool
	op.poison = true
	op.settle = func() error {
		if back.Load() {
			return nil
		}
		return errors.New("the server does not answer")
	}
	op.finish(errors.New("the answer of the server was lost"))
	op.fails(age)
	return func() {
		back.Store(true)
		for end := time.Now().Add(20 * time.Second); c.has(op) && time.Now().Before(end); {
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// fails makes op one that failed that long ago, with no outage since.
func (op *namespaceOperation) fails(ago time.Duration) {
	op.owner.mu.Lock()
	defer op.owner.mu.Unlock()
	op.failedAt = time.Now().Add(-ago)
	op.owner.linkBack = func() time.Time { return time.Time{} }
}

func (c *namespaceCoordinator) has(op *namespaceOperation) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.active[op] != nil
}

// While the server is away, nobody waits long for a name that is not settled. The
// answer is "try later", and after settleGrace an I/O error.
func TestNobodyWaitsLongForAFailedName(t *testing.T) {
	const io = 5
	type answer struct {
		status uint32
		after  time.Duration
	}
	for _, tc := range []struct {
		name  string
		age   time.Duration
		write bool
		want  uint32
	}{
		{"a look, right after it", 0, false, nfs3Jukebox},
		{"a look, after the grace", settleGrace, false, io},
		{"a WRITE, 1 s before the end of the grace", settleGrace - time.Second, true, io},
		{"a WRITE, after the grace", settleGrace, true, io},
	} {
		runOldHandleCases(t, map[string]func(x *oldHandleCase){tc.name: func(x *oldHandleCase) {
			x.uploadedFile()
			fh := x.c.handleOf(x.T, x.name)
			end := x.failedFolder(tc.age)
			defer end()
			if !tc.write && tc.age == 0 {
				turn, err := x.p.srv.Handler().writeTurns.acquire(x.name[1:], time.Now().Add(time.Second), nil)
				if err != nil {
					x.Fatal(err)
				}
				defer x.nothingInTheLine()
				defer turn() // of a WRITE that waits until the name is settled
			} else {
				defer x.nothingInTheLine()
			}
			answers := make(chan answer, 6)
			for range cap(answers) {
				c, at := x.p.dial(), time.Now()
				go func() {
					call := func() (uint32, error) { return c.getAttrOnce(fh) }
					if tc.write {
						call = func() (uint32, error) { return c.writeOnce(fh, 0, oneLine) }
					}
					status, err := call()
					if err != nil {
						x.Error(err)
					}
					answers <- answer{status, time.Since(at)}
				}()
			}
			for range cap(answers) {
				if got := <-answers; got.status != tc.want || got.after > 4*time.Second {
					x.Errorf("status %d after %v, want %d", got.status, got.after, tc.want)
				}
			}
		}})
	}
}

// A look that waits for an operation hears at once when that one fails.
func TestALookHearsOfAFailure(t *testing.T) {
	h := newSpoolHandler(t)
	op := h.namespace.begin([]string{"a"})
	op.poison, op.settle = true, func() error { return errors.New("the server does not answer") }
	time.AfterFunc(100*time.Millisecond, func() { op.finish(nil) })
	at := time.Now()
	done, err := h.namespace.busy("a", false).(*busyName).AwaitName(context.Background())
	if err != nil || time.Since(at) > 5*time.Second {
		t.Fatalf("%v after %v", err, time.Since(at))
	}
	done()
	if err := h.namespace.servingError("a"); !errors.Is(err, errFUSETimeout) || errors.As(err, new(*busyName)) {
		t.Errorf("the second try: %v, want try later and no other wait", err)
	}
}

// The drainer looks again and again at a write that failed. The grace is of the
// first failure, or it would never end.
func TestTheGraceBeginsWithTheFirstFailure(t *testing.T) {
	c := &namespaceCoordinator{}
	op := c.begin([]string{"a"})
	op.setSettles()
	op.poison = true
	op.finish(nil)
	if held, _ := c.held("a", false); !held {
		t.Error("a WRITE does not wait for the drainer")
	}
	op.fails(settleGrace - 100*time.Millisecond)
	at := time.Now()
	if err := c.awaitFree("a", gateWait{patience: 20 * time.Second}, at); err != nil || time.Since(at) > 5*time.Second {
		t.Errorf("a WRITE that waits when the grace ends: %v after %v", err, time.Since(at))
	}
	if op = c.reclaim("a"); op == nil {
		t.Fatal("the drainer does not get the write")
	}
	op.poison = true
	op.finish(nil)
	if held, _ := c.held("a", false); held {
		t.Error("a WRITE waits again after the grace")
	}
}

// A write failed because the link died, and the outage was longer than the grace. When
// the link is back the drainer looks at the file within seconds: the next write and the
// next open wait for that, and do not hear of an I/O error.
func TestTheGraceBeginsAgainWhenTheLinkIsBack(t *testing.T) {
	c := &namespaceCoordinator{}
	op := c.begin([]string{"a"})
	op.setSettles()
	op.poison = true
	op.finish(nil)
	op.fails(5 * settleGrace)
	for _, tc := range []struct {
		what  string
		back  time.Time
		later bool
	}{
		{"no outage", time.Time{}, false},
		{"an outage before it", time.Now().Add(-6 * settleGrace), false},
		{"the link is back", time.Now(), true},
		{"the link is back for longer than the grace", time.Now().Add(-settleGrace), false},
	} {
		c.linkBack = func() time.Time { return tc.back }
		if held, _ := c.held("a", false); held != tc.later {
			t.Errorf("%s: a WRITE waits: %v", tc.what, held)
		}
		want := error(syscall.EIO)
		if tc.later {
			want = errFUSETimeout
		}
		if err := c.refusal("a"); !errors.Is(err, want) {
			t.Errorf("%s: a change hears %v, want %v", tc.what, err, want)
		}
		if err := c.servingError("a"); !errors.Is(err, want) {
			t.Errorf("%s: an open hears %v, want %v", tc.what, err, want)
		}
	}
}

// The answer during a WRITE keeps the size mark, as every other answer does.
func TestALookDuringAWriteKeepsTheSizeMark(t *testing.T) {
	fs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := fs.handler
	if err := h.store.Insert(metadata.MakeEntry("a", false, 10, time.Now(), 4711)); err != nil {
		t.Fatal(err)
	}
	h.setInPlaceSize("a", 20, 4711) // a late event made the row smaller
	op := h.namespace.begin([]string{"a"})
	defer op.finish(nil)
	for _, during := range []bool{false, true} {
		if during {
			op.blockReadsOf(true)
		}
		if info, err := fs.Lstat("a"); err != nil || info.Size() != 20 {
			t.Errorf("during the write %v: %v, %v, want 20 bytes", during, info, err)
		}
	}
}

// When the operation that holds a name hangs, those in the line end their wait
// together, and not one after another.
func TestTheLineGivesUpTogether(t *testing.T) {
	const patience, n = time.Second, 5
	old := writeTurnPatience
	writeTurnPatience = patience
	t.Cleanup(func() { writeTurnPatience = old })
	h := newSpoolHandler(t)
	file := uint64(7)
	h.refusedWrites.again(file)
	hangs := h.namespace.begin([]string{"dir"})
	defer hangs.finish(nil)
	at, ended := time.Now(), make(chan error, n)
	for range n {
		go func() {
			_, err := (&juiceFS{handler: h, file: file}).WriteTurn(context.Background(), "dir/a", nil)
			ended <- err
		}()
	}
	for range n {
		if err := <-ended; !errors.Is(err, errFUSETimeout) {
			t.Error(err)
		}
	}
	if took := time.Since(at); took > 2*patience {
		t.Errorf("%d WRITEs waited %v, one waits %v", n, took, patience)
	}
	if f := h.refusedWrites.files[file]; !f.wait {
		t.Error("the wait counts as a refusal of the file")
	}
}

// A stop of the service does not wait for the line, and ends after it.
func TestAStopEndsTheLine(t *testing.T) {
	h := newSpoolHandler(t)
	turn, err := h.writeTurns.acquire("a", time.Now().Add(time.Minute), nil)
	if err != nil {
		t.Fatal(err)
	}
	queued, ended := make(chan struct{}), make(chan error, 1)
	go func() {
		_, err := (&juiceFS{handler: h}).WriteTurn(context.Background(), "a", func() { close(queued) })
		ended <- err
	}()
	<-queued
	hangs := h.namespace.begin([]string{"b"})
	if h.stopHandlerWithDeadline(300 * time.Millisecond) {
		t.Error("the handler stopped while an operation ran")
	}
	select {
	case err := <-ended:
		if !errors.Is(err, errFUSETimeout) {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Error("a WRITE waits after the stop")
	}
	hangs.finish(nil)
	if h.stopHandlerWithDeadline(300 * time.Millisecond) {
		t.Error("the handler stopped while a WRITE had the turn")
	}
	turn()
	if !h.stopHandlerWithDeadline(5 * time.Second) {
		t.Error("the handler does not stop")
	}
}
