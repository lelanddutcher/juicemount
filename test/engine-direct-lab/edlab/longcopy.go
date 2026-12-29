//go:build linux

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
	"golang.org/x/sys/unix"
)

// A large copy over a slow link: a program writes a part, macOS sends a COMMIT in the
// middle of the file, and nothing comes for some seconds. The save must not end there.
// If its upload begins all the same, the next WRITE stops the upload.
//
// The case sends the NFS calls itself, each one once, on one connection, as macOS does:
// up to copyAtOnce WRITEs at the same time, and after "try later" a call comes again
// after 4, 8, 16 and then 30 s. The kernel's client of Linux comes back at once and
// would hide the wait.

const copyAtOnce = 16

// timedCalls keeps how long the calls of each kind took, with the waits after
// "try later".
type timedCalls struct {
	mu    sync.Mutex
	took  map[string][]time.Duration
	later map[string]int
}

func (t *timedCalls) note(what string, d time.Duration, later int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.took == nil {
		t.took, t.later = map[string][]time.Duration{}, map[string]int{}
	}
	t.took[what] = append(t.took[what], d)
	t.later[what] += later
}

func (t *timedCalls) longest(what string) (longest time.Duration, over2s, calls, later int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, d := range t.took[what] {
		longest = max(longest, d)
		if d > 2*time.Second {
			over2s++
		}
	}
	return longest, over2s, len(t.took[what]), t.later[what]
}

// asMac sends a call once, and again as macOS does after "try later". The answer comes
// back as it is when the server refuses for another reason.
func (c *nfsCalls) asMac(t *timedCalls, what string, args any) (reply func() (uint32, error), _ error) {
	begin, wait, later := time.Now(), 4*time.Second, 0
	for {
		r, err := c.v.Call(args)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", what, err)
		}
		st, err := xdr.ReadUint32(r)
		if err != nil {
			return nil, err
		}
		if st != tryLater {
			t.note(what, time.Since(begin), later)
			if st != 0 {
				return nil, fmt.Errorf("%s: NFS status %d", what, st)
			}
			return func() (uint32, error) { return xdr.ReadUint32(r) }, nil
		}
		later++
		time.Sleep(wait)
		wait = min(2*wait, 30*time.Second)
	}
}

func (c *nfsCalls) create(dir []byte, name string) error {
	_, err := c.call("CREATE "+name, &struct {
		rpc.Header
		Dir  []byte
		Name string
		How  uint32
		Attr nfsc.Sattr3
	}{nfsHeader(nfsc.NFSProc3Create), dir, name, 0, nfsc.Sattr3{Mode: nfsc.SetMode{SetIt: true, Mode: 0o644}}})
	return err
}

func (c *nfsCalls) remove(dir []byte, name string) error {
	_, err := c.call("REMOVE "+name, &struct {
		rpc.Header
		Dir  []byte
		Name string
	}{nfsHeader(nfsc.NFSProc3Remove), dir, name})
	return err
}

func (c *nfsCalls) commitOf(t *timedCalls, fh []byte) error {
	_, err := c.asMac(t, "COMMIT", &struct {
		rpc.Header
		FH     []byte
		Offset uint64
		Count  uint32
	}{nfsHeader(nfsc.NFSProc3Commit), fh, 0, 0})
	return err
}

// dateOf sets the date of a file, as cp -p and Finder do after the last byte. The app
// takes it for a sign that the file is complete.
func (c *nfsCalls) dateOf(t *timedCalls, fh []byte, at time.Time) error {
	_, err := c.asMac(t, "SETATTR", &struct {
		rpc.Header
		FH    []byte
		Attr  nfsc.Sattr3
		Guard uint32
	}{nfsHeader(nfsc.NFSProc3SetAttr), fh, nfsc.Sattr3{Mtime: nfsc.SetTime{SetIt: nfsc.SetToClientTime,
		Time: nfsc.NFS3Time{Seconds: uint32(at.Unix()), Nseconds: uint32(at.Nanosecond())}}}, 0})
	return err
}

// writeParts sends body[first*each:last*each] in WRITEs of each bytes.
func (c *nfsCalls) writeParts(t *timedCalls, fh, body []byte, each, first, last int) error {
	parts, errs := make(chan int), make(chan error, copyAtOnce)
	for range copyAtOnce {
		go func() {
			var failed error
			for i := range parts {
				part := body[i*each : min((i+1)*each, len(body))]
				if failed != nil {
					continue
				}
				_, failed = c.asMac(t, "WRITE", &struct {
					rpc.Header
					FH            []byte
					Offset        uint64
					Count, Stable uint32
					Data          []byte
				}{nfsHeader(nfsc.NFSProc3Write), fh, uint64(i * each), uint32(len(part)), 0, part})
			}
			errs <- failed
		}()
	}
	for i := first; i < last; i++ {
		parts <- i
	}
	close(parts)
	var err error
	for range copyAtOnce {
		if e := <-errs; e != nil {
			err = e
		}
	}
	return err
}

// besides asks about the volume and about other files until stop, each question in its
// own line.
func (c *nfsCalls) besides(t *timedCalls, root, dir, other []byte, film string, stop chan struct{}) *sync.WaitGroup {
	handle := func(proc uint32, fh []byte) any {
		return &struct {
			rpc.Header
			FH []byte
		}{nfsHeader(proc), fh}
	}
	named := func(proc uint32, name string) any {
		return &struct {
			rpc.Header
			Dir  []byte
			Name string
		}{nfsHeader(proc), dir, name}
	}
	questions := map[string]any{
		"GETATTR of the root":   handle(nfsc.NFSProc3GetAttr, root),
		"FSSTAT":                handle(18, root),
		"GETATTR of the folder": handle(nfsc.NFSProc3GetAttr, dir),
		"list of the folder": &struct {
			rpc.Header
			FH                 []byte
			Cookie, Verf       uint64
			DirCount, MaxCount uint32
		}{nfsHeader(nfsc.NFSProc3ReadDirPlus), dir, 0, 0, 32 << 10, 64 << 10},
		"LOOKUP of another file":  named(nfsc.NFSProc3Lookup, "other.txt"),
		"GETATTR of another file": handle(nfsc.NFSProc3GetAttr, other),
		"READ of another file": &struct {
			rpc.Header
			FH     []byte
			Offset uint64
			Count  uint32
		}{nfsHeader(nfsc.NFSProc3Read), other, 0, 4096},
		"LOOKUP of the copy": named(nfsc.NFSProc3Lookup, film),
	}
	var wg sync.WaitGroup
	for what, args := range questions {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				case <-time.After(250 * time.Millisecond):
				}
				if _, err := c.asMac(t, what, args); err != nil {
					logf("%v", err)
				}
			}
		}()
	}
	// A save of another file: a WRITE and its COMMIT.
	wg.Add(1)
	go func() {
		defer wg.Done()
		body := content(9, 4096)
		for n := 0; ; n++ {
			select {
			case <-stop:
				return
			case <-time.After(time.Second):
			}
			name := "small-" + strconv.Itoa(n) + ".txt"
			if err := c.create(dir, name); err != nil {
				logf("%v", err)
				continue
			}
			fh, err := c.lookupIn(dir, name)
			if err != nil {
				logf("%v", err)
				continue
			}
			if _, err := c.asMac(t, "WRITE of another file", &struct {
				rpc.Header
				FH            []byte
				Offset        uint64
				Count, Stable uint32
				Data          []byte
			}{nfsHeader(nfsc.NFSProc3Write), fh, 0, uint32(len(body)), 2, body}); err != nil {
				logf("%v", err)
			}
		}
	}()
	return &wg
}

func (c *nfsCalls) lookupIn(dir []byte, name string) ([]byte, error) {
	r, err := c.call("LOOKUP "+name, &struct {
		rpc.Header
		Dir  []byte
		Name string
	}{nfsHeader(nfsc.NFSProc3Lookup), dir, name})
	if err != nil {
		return nil, err
	}
	return xdr.ReadOpaque(r)
}

// sentBytes is what this machine has sent on its link.
func sentBytes() int64 {
	b, err := os.ReadFile("/sys/class/net/eth0/statistics/tx_bytes")
	must(err, "count the bytes on the link")
	n, _ := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	return n
}

func caseLongCopy(l *lab, r *result) {
	// A look that waits is no lost answer: nothing is sent twice.
	rpc.DefaultReadTimeout = 30 * time.Minute
	size := l.mb * 1_000_000
	const film = "film.mov"
	rel := l.dir + "/" + film
	mountWatch("--read-only") // else JuiceFS writes the parts that a look read again as one
	defer func() { _ = unix.Unmount(watchDir, unix.MNT_DETACH) }()
	body, old := content(1, size), content(2, size)
	must(os.WriteFile(filepath.Join(mate, l.dir, "other.txt"), content(3, 4096), 0o644), "another file")
	if l.over {
		must(os.WriteFile(filepath.Join(mate, rel), old, 0o644), "a file of the server")
	}
	l.start(serverOpts{})
	l.visible(l.dir+"/other.txt", 4096)
	if l.over {
		l.visible(rel, int64(size))
	}
	calls, t := l.dialNFS(), &timedCalls{}
	unmountVol()
	_, root, err := calls.v.Lookup("/")
	must(err, "the root")
	dir, err := calls.lookup(l.dir)
	must(err, "the folder")
	other, err := calls.lookup(l.dir + "/other.txt")
	must(err, "another file")
	each := l.part << 10
	parts := (size + each - 1) / each

	// The same copy without a pause, removed before its upload begins.
	must(calls.create(dir, "alone.mov"), "the copy to compare")
	alone, err := calls.lookupIn(dir, "alone.mov")
	must(err, "the copy to compare")
	begin := time.Now()
	must(calls.writeParts(&timedCalls{}, alone, body, each, 0, parts), "the copy to compare")
	aloneTook := time.Since(begin)
	must(calls.remove(dir, "alone.mov"), "remove the copy to compare")

	if !l.over {
		must(calls.create(dir, film), "the copy")
	}
	fh, err := calls.lookupIn(dir, film)
	must(err, "the copy")
	seen := look(rel, false)
	if !l.over {
		// Before allow, which holds the lock while it sums the file: else the first look
		// can come between the two and count "no such file" as a half file.
		seen.mu.Lock()
		seen.ok["stat "+filepath.Join(watchDir, rel)+": no such file or directory"] = true
		seen.mu.Unlock()
	}
	seen.allow(body)
	if l.over {
		seen.allow(old)
		must(calls.empty(fh), "empty the file")
	}
	stop := make(chan struct{})
	beside := calls.besides(t, root, dir, other, film, stop)
	sent := sentBytes()
	begin = time.Now()
	var active time.Duration
	var werr error
	for n := 0; n <= l.pauses && werr == nil; n++ {
		if n > 0 {
			time.Sleep(l.pause)
		}
		step := time.Now()
		werr = calls.writeParts(t, fh, body, each, n*parts/(l.pauses+1), (n+1)*parts/(l.pauses+1))
		if werr == nil {
			werr = calls.commitOf(t, fh)
		}
		if werr == nil && l.dated && n == l.pauses {
			werr = calls.dateOf(t, fh, begin.Add(-time.Hour))
		}
		active += time.Since(step)
		logf("part %d of %d after %.1f s, %.1f MB sent on the link", n+1, l.pauses+1, time.Since(begin).Seconds(), float64(sentBytes()-sent)/1e6)
	}
	ended := time.Now()
	r.check("the copy ended without an error", werr == nil, "%s", errText(werr))
	r.set("seconds_alone", round(aloneTook.Seconds()))
	r.set("seconds_of_the_copy_without_its_pauses", round(active.Seconds()))
	r.check("the link does not slow the copy", active <= aloneTook*12/10+time.Second, "%.1f s, alone %.1f s", active.Seconds(), aloneTook.Seconds())

	// The upload of a file of this size alone takes size/rate.
	own := time.Duration(0)
	if mbit := map[string]float64{"thin-far": 10, "far-20": 20, "far-100": 100}[l.profile]; mbit != 0 {
		own = time.Duration(float64(size) * 8 / (mbit * 1e6) * float64(time.Second))
	}
	r.set("seconds_of_one_upload_at_full_rate", round(own.Seconds()))
	whole := false
	for end := time.Now().Add(own*3 + time.Minute); !whole && time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		got, n, err := sumFile(filepath.Join(watchDir, rel))
		whole = err == nil && n == int64(size) && got == sum(body)
	}
	onServer := time.Since(ended)
	close(stop)
	beside.Wait()
	r.set("seconds_until_the_server_has_it", round(onServer.Seconds()))
	r.check("the server has the whole file", whole, "after %.1f s", onServer.Seconds())
	uploaded := sentBytes() - sent
	r.set("sent_on_the_link_percent", round(float64(uploaded)*100/float64(size)))
	writeLongest, writesOver, writes, later := t.longest("WRITE")
	r.set("writes", writes)
	r.set("writes_over_2s", writesOver)
	r.set("writes_told_try_later", later)
	r.set("longest_write_s", round(writeLongest.Seconds()))
	r.check("no WRITE of the copy waits", writesOver == 0, "%d of %d took more than 2 s, the longest %.1f s; %d answers \"try later\"",
		writesOver, writes, writeLongest.Seconds(), later)
	var slow []string
	var worst time.Duration
	t.mu.Lock()
	kinds := make([]string, 0, len(t.took))
	for what := range t.took {
		kinds = append(kinds, what)
	}
	t.mu.Unlock()
	sort.Strings(kinds)
	for _, what := range kinds {
		if what == "WRITE" || what == "COMMIT" || what == "SETATTR" {
			continue
		}
		longest, over, n, later := t.longest(what)
		logf("%-26s %4d calls, longest %.2f s, %d over 2 s, %d times \"try later\"", what, n, longest.Seconds(), over, later)
		worst = max(worst, longest)
		if over > 0 {
			slow = append(slow, fmt.Sprintf("%s %.1f s", what, longest.Seconds()))
		}
	}
	r.set("longest_other_call_s", round(worst.Seconds()))
	r.check("the volume and other files answer", len(slow) == 0, "%s", strings.Join(slow, "; "))
	looks, bad, what := seen.end()
	r.set("looks_at_the_server", looks)
	r.set("looks_that_saw_a_half_file", bad)
	r.check("nobody sees a half file", bad == 0, "%d of %d looks: %s", bad, looks, what)
	drained := l.drained(l.drainLimit())
	entries, _ := os.ReadDir(filepath.Join(mate, l.dir))
	odd := 0
	for _, e := range entries {
		if e.Name() != film && e.Name() != "other.txt" && !strings.HasPrefix(e.Name(), "small-") {
			odd++
		}
	}
	r.check("no other file on the server", odd == 0 && drained == nil, "%d; %s", odd, errText(drained))
}
