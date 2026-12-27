package nfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/metadata"
)

// A WRITE past the end of a save leaves a gap that reads as zeros. The running
// hash saw only the written bytes, so it is not the hash of the file. Once it
// was recorded as such, and the upload set a good save aside as damaged.
func TestSaveWithAGapIsUploaded(t *testing.T) {
	part := patternedPayload(4096, 5)
	for name, offs := range map[string][]int64{
		"gap in the middle": {0, 3 * 4096},
		"gap at the start":  {4096, 2 * 4096},
	} {
		t.Run(name, func(t *testing.T) {
			spool, d := newTestDrainer(t, DrainerConfig{})
			e, err := spool.OpenWrite("/gap.mov")
			if err != nil {
				t.Fatal(err)
			}
			want := make([]byte, offs[1]+4096)
			for _, off := range offs {
				copy(want[off:], part)
				if _, err := e.WriteAt(part, off); err != nil {
					t.Fatal(err)
				}
			}
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), drainPassDeadline)
			defer cancel()
			d.DrainOnceForTest(ctx)
			row, err := spool.Meta().Get(e.ID())
			if err != nil {
				t.Fatal(err)
			}
			if sum := sha256.Sum256(want); !bytes.Equal(row.SHA256, sum[:]) {
				t.Errorf("the recorded hash is not the hash of the file")
			}
			got, err := os.ReadFile(filepath.Join(d.fuseRoot, "gap.mov"))
			if row.DrainState != metadata.DrainDone || err != nil || !bytes.Equal(got, want) {
				t.Errorf("not uploaded: state %s %q, %v", row.DrainState, row.LastError, err)
			}
		})
	}
}

// lateApp is one run of the app over a plain folder that stands for the volume.
type lateApp struct {
	nas     string
	store   *metadata.Store
	srv     *Server
	spool   *SpoolStore
	drainer *Drainer
}

func startLateApp(t *testing.T, dir string) *lateApp {
	t.Helper()
	return startLateAppWith(t, dir, Config{})
}

func startLateAppWith(t *testing.T, dir string, cfg Config, opts ...HandlerOption) *lateApp {
	t.Helper()
	return startLateAppAs(t, dir, cfg, func(*Drainer) {}, opts...)
}

// startLateAppAs calls prepare before the uploads begin: they read what it sets.
func startLateAppAs(t *testing.T, dir string, cfg Config, prepare func(*Drainer), opts ...HandlerOption) *lateApp {
	t.Helper()
	a := &lateApp{nas: filepath.Join(dir, "nas")}
	err := os.MkdirAll(a.nas, 0o755)
	if err == nil {
		a.store, err = metadata.Open(filepath.Join(dir, "meta.db"))
	}
	if err != nil {
		t.Fatal(err)
	}
	initServerTestSpoolSchema(t, a.store)
	cfg.ListenAddr, cfg.FUSEPath = "127.0.0.1:0", a.nas
	a.srv = NewServerWithOptions(cfg, a.store, opts...)
	meta := metadata.NewSpoolStore(a.store.DB())
	a.store.SetSpoolStore(meta)
	if a.spool, err = NewSpoolStore(filepath.Join(dir, "spool"), 0, meta); err != nil {
		t.Fatal(err)
	}
	if a.drainer, err = NewDrainer(a.spool, DrainerConfig{FuseRoot: a.nas, PollFallback: 100 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.spool.RecoverOnBoot(context.Background()); err != nil {
		t.Fatal(err)
	}
	a.srv.Handler().SetSpool(a.spool, a.drainer)
	prepare(a.drainer)
	a.drainer.Start()
	if err := a.srv.Start(); err != nil {
		t.Fatal(err)
	}
	return a
}

func (a *lateApp) stop(t *testing.T) {
	t.Helper()
	if err := a.srv.Stop(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Error(err)
	}
	if !a.srv.Handler().StopHandler() {
		t.Error("the handler did not stop")
	}
	if err := a.store.Close(); err != nil {
		t.Error(err)
	}
}

func (a *lateApp) dial(t *testing.T) *nfsc.Target {
	t.Helper()
	c, err := rpc.DialTCP("tcp", a.srv.Addr(), false)
	for n := 0; err != nil && n < 50; n++ { // it picks a random port, maybe one in use
		c, err = rpc.DialTCP("tcp", a.srv.Addr(), false)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	v, err := (&nfsc.Mount{Client: c}).Mount(a.srv.Handler().ExportPath(), rpc.NewAuthUnix("t", 0, 0).Auth())
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// state is the upload state of name's save, "uploaded" when none waits.
func (a *lateApp) state(name string) string {
	if row, err := a.spool.Meta().LookupByPath(name); err == nil && row != nil {
		return string(row.DrainState)
	}
	return "uploaded"
}

// tryLater repeats call while the server answers NFS3ERR_JUKEBOX, which the
// client library reports as os.ErrInvalid. macOS repeats it too.
func tryLater(call func() error) error {
	for end := time.Now().Add(2 * time.Minute); ; time.Sleep(50 * time.Millisecond) {
		if err := call(); !errors.Is(err, os.ErrInvalid) || time.Now().After(end) {
			return err
		}
	}
}

// lateWrite sends one unstable WRITE, as macOS does for a copy.
func lateWrite(v *nfsc.Target, fh []byte, off int64, data []byte) error {
	type args struct {
		rpc.Header
		FH       []byte
		Offset   uint64
		Count    uint32
		How      uint32
		Contents []byte
	}
	return tryLater(func() error {
		r, err := v.Call(&args{Header: rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: nfsc.NFSProc3Write,
			Cred: rpc.NewAuthUnix("t", 0, 0).Auth(), Verf: rpc.AuthNull}, FH: fh, Offset: uint64(off), Count: uint32(len(data)), Contents: data})
		if err != nil {
			return err
		}
		status, err := xdr.ReadUint32(r)
		switch {
		case err != nil:
			return err
		case status == 10008:
			return os.ErrInvalid
		case status != 0:
			return fmt.Errorf("NFS status %d", status)
		}
		return nil
	})
}

// lateStep is one WRITE of a copy and the pause before it.
type lateStep struct {
	off   int64
	data  []byte
	pause time.Duration
}

const lateChunk = 32 << 10

var lateOrders = []string{"in order", "pairs swapped", "first part last", "parallel", "old parts again", "parts left out"}

// lateCopy plans copy n: its WRITEs and the file they make.
func lateCopy(n int, longest time.Duration) (steps []lateStep, want []byte) {
	rnd := rand.New(rand.NewPCG(uint64(n), 8))
	fill := func() []byte {
		b := make([]byte, lateChunk)
		for i := range b {
			b[i] = byte(1 + rnd.IntN(255))
		}
		return b
	}
	count := 6 + rnd.IntN(8)
	want = make([]byte, count*lateChunk)
	order := make([]int, count)
	for i := range order {
		order[i] = i
	}
	switch lateOrders[n%len(lateOrders)] {
	case "pairs swapped":
		for i := 1; i < count; i += 2 {
			order[i-1], order[i] = order[i], order[i-1]
		}
	case "first part last":
		order = append(order[1:], 0)
	case "parallel":
		rnd.Shuffle(count, func(i, j int) { order[i], order[j] = order[j], order[i] })
	case "old parts again":
		order = append(order, 0, count/2)
	case "parts left out":
		order = append(order[:2:2], order[4:]...)
	}
	for _, i := range order {
		s := lateStep{off: int64(i) * lateChunk, data: fill()}
		if s.pause = time.Duration(rnd.Int64N(int64(50 * time.Millisecond))); rnd.IntN(5) < 2 {
			s.pause = time.Duration(rnd.Int64N(int64(longest)))
		}
		copy(want[s.off:], s.data)
		steps = append(steps, s)
	}
	return steps, want
}

// lateHolds reports whether got has a gap and every byte of steps.
func lateHolds(got []byte, steps []lateStep) bool {
	bytesOf := 0
	for _, s := range steps {
		if int64(len(got)) < s.off+lateChunk || !bytes.Equal(got[s.off:s.off+lateChunk], s.data) {
			return false
		}
		bytesOf += lateChunk
	}
	return bytesOf < len(got)
}

func lateSetting(name string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return n
	}
	return def
}

// Copies with pauses: WRITEs come before, during and after the upload. Each
// must succeed, and every file on the volume must be the app's file. The idle
// time is 1 s here (5 s in the app for a small file), so a pause of up to 3 s
// stands for one of up to 15 s. JM_LATE_FILES and JM_LATE_WRITERS make it a lab.
func TestLateWritesAreNotLost(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart %v", restart), func(t *testing.T) { lateWrites(t, restart) })
	}
}

func lateWrites(t *testing.T, restart bool) {
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "1")
	files, writers := lateSetting("JM_LATE_FILES", 2*len(lateOrders)), lateSetting("JM_LATE_WRITERS", 12)
	// The stand-in for the volume is fast; make each upload take up to 1.4 s.
	opening, naming := drainPreOpenHook, drainPreInstallHook // atStep can have set them for good
	drainPreOpenHook = func(*metadata.SpoolRow) { time.Sleep(rand.N(700 * time.Millisecond)) }
	drainPreInstallHook = func(*metadata.SpoolRow) { time.Sleep(rand.N(700 * time.Millisecond)) }
	defer func() { drainPreOpenHook, drainPreInstallHook = opening, naming }()
	dir := t.TempDir()
	a := startLateApp(t, dir)
	name := func(n int) string { return fmt.Sprintf("copy%03d.mov", n) }

	var mu sync.Mutex
	during := map[string]int{}  // WRITEs by the state of the save when they were sent
	refused := map[int]string{} // by copy
	held := map[int]bool{}
	var slowest time.Duration
	run := func(part func(n int, v *nfsc.Target)) {
		t.Helper()
		work := make(chan int)
		var wg sync.WaitGroup
		for range writers {
			v := a.dial(t)
			wg.Add(1)
			go func() {
				defer wg.Done()
				for n := range work {
					part(n, v)
				}
			}()
		}
		for n := range files {
			work <- n
		}
		close(work)
		wg.Wait()
	}
	send := func(n int, v *nfsc.Target, fh []byte, steps []lateStep) {
		one := func(s lateStep) {
			time.Sleep(s.pause)
			state, start := a.state(name(n)), time.Now()
			err := lateWrite(v, fh, s.off, s.data)
			mu.Lock()
			defer mu.Unlock()
			during[state]++
			slowest = max(slowest, time.Since(start))
			if err != nil && refused[n] == "" {
				refused[n] = fmt.Sprintf("WRITE at %d (save %s): %v", s.off, state, err)
			}
		}
		if lateOrders[n%len(lateOrders)] != "parallel" {
			for _, s := range steps {
				one(s)
			}
			return
		}
		var wg sync.WaitGroup
		for _, s := range steps {
			wg.Add(1)
			go func() { defer wg.Done(); one(s) }()
		}
		wg.Wait()
	}
	const longest = 3 * time.Second
	begin := func(n int, v *nfsc.Target, steps []lateStep) {
		var fh []byte
		if err := tryLater(func() (err error) { fh, err = v.Create("/"+name(n), 0o644); return err }); err != nil {
			t.Errorf("CREATE %s: %v", name(n), err)
			return
		}
		send(n, v, fh, steps)
	}
	cut := func(n int) bool { return restart && n/len(lateOrders)%2 == 0 } // the restart comes in the middle of copy n
	run(func(n int, v *nfsc.Target) {
		if steps, _ := lateCopy(n, longest); !cut(n) {
			begin(n, v, steps)
		}
	})
	if restart {
		// These copies are complete, and the app has to know it before it stops: their client
		// sends no COMMIT, and a last WRITE can have stopped an upload (take_back.go).
		for n := range files {
			untilTrue(t, name(n)+" has ended", func() bool { return cut(n) || a.state(name(n)) != string(metadata.DrainWriting) })
		}
		// The first half of the other copies, without a pause: the app stops
		// while saves are open, wait for their upload or are being uploaded.
		run(func(n int, v *nfsc.Target) {
			if !cut(n) {
				return
			}
			steps, _ := lateCopy(n, longest)
			steps = steps[:len(steps)/2]
			for i := range steps {
				steps[i].pause = 0
			}
			begin(n, v, steps)
		})
		stopped := map[string]int{}
		for n := range files {
			stopped[a.state(name(n))]++
		}
		t.Logf("LAB stopped with saves in state %v", stopped)
		a.stop(t)
		a = startLateApp(t, dir)
		// A save that had a gap when the app stopped cannot be proved complete:
		// start-up holds it, with every byte it has, and does not upload it. A save
		// with a checksum was finished before: holding that one is a loss.
		for n := range files {
			if row, err := a.spool.Meta().LookupUndrainedByPath(name(n)); cut(n) && err == nil && row != nil && row.DrainState == metadata.DrainFailed && len(row.SHA256) == 0 {
				steps, _ := lateCopy(n, longest)
				if got, err := os.ReadFile(row.SpoolFile); err != nil || !lateHolds(got, steps[:len(steps)/2]) {
					t.Errorf("%s (%s): held without its bytes: %v", name(n), lateOrders[n%len(lateOrders)], err)
				}
				held[n] = true
			}
		}
		run(func(n int, v *nfsc.Target) {
			if !cut(n) || held[n] {
				return
			}
			var fh []byte
			if err := tryLater(func() (err error) { _, fh, err = v.Lookup("/" + name(n)); return err }); err != nil {
				t.Errorf("LOOKUP %s: %v", name(n), err)
				return
			}
			steps, _ := lateCopy(n, longest)
			send(n, v, fh, steps[len(steps)/2:])
		})
	}
	for end := time.Now().Add(3 * time.Minute); ; time.Sleep(100 * time.Millisecond) {
		pending, _, err := a.spool.Meta().PendingStats()
		if err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			break
		}
		if time.Now().After(end) {
			t.Errorf("%d saves still wait for their upload", pending)
			break
		}
	}

	lost, bad := 0, map[string]int{}
	for n := range files {
		if held[n] {
			continue
		}
		_, want := lateCopy(n, longest)
		got, err := os.ReadFile(filepath.Join(a.nas, name(n)))
		if err != nil || sha256.Sum256(got) != sha256.Sum256(want) {
			lost++
			bad[lateOrders[n%len(lateOrders)]]++
			t.Errorf("%s (%s): not the app's file on the volume: %d bytes, want %d, %v", name(n), lateOrders[n%len(lateOrders)], len(got), len(want), err)
		}
	}
	for n, why := range refused {
		t.Errorf("%s (%s): refused: %s", name(n), lateOrders[n%len(lateOrders)], why)
	}
	rows, err := a.spool.Meta().ListAll()
	if err != nil {
		t.Fatal(err)
	}
	var failed []string
	for _, row := range rows {
		if n := 0; row.DrainState == metadata.DrainFailed {
			if _, err := fmt.Sscanf(row.NFSPath, "copy%d.mov", &n); err == nil && held[n] {
				continue
			}
			failed = append(failed, row.NFSPath+": "+row.LastError)
		}
	}
	sort.Strings(failed)
	for _, f := range failed {
		t.Errorf("failed save: %s", f)
	}
	t.Logf("LAB restart=%v | files %d, writers %d | lost %d, refused %d, failed saves %d, held at start with a gap %d | WRITEs by state %v | slowest WRITE %s | bad by order %v",
		restart, files, writers, lost, len(refused), len(failed), len(held), during, slowest.Round(time.Millisecond), bad)
	a.stop(t)
}
