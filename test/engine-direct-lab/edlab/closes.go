//go:build linux

package main

import (
	"bufio"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// A save ends when its program closes the file (nfs/who_writes.go). Here real programs
// write through the kernel's NFS client, the server asks the kernel of the same machine
// who has which file open (/proc, as libproc on a Mac), and a second client looks at the
// server's folder every 100 ms, as a teammate's Mac does.
//
//	pause    a program writes 24 of 40 MB, flushes them, is silent for -pause with the
//	         file open, writes the rest and closes. Nobody may see the file before the
//	         close, and it must be there soon after
//	copy     100 MB with `dd conv=fsync`, without a date at its end: how long after its
//	         close the teammate has the file. Its bytes reach the server while the
//	         program has the file open, as those of every copy on a Mac do: macOS sends
//	         each full block at once
//	cp       the same with `cp`. Linux keeps all of a file of this size in its memory
//	         until the close, so the server gets the first byte when no program has
//	         the file any more. Nobody is ever seen, and the save ends by silence
//	small    a file of 10 KB: the same time. Small files end as they did
//	orders   -rounds programs at once, each with its own random order of writes, flushes,
//	         pauses, looks of other programs, a new name, a delete and a kill. Nobody
//	         may see a file of a program that still has it open
//
// `edlab program FILE STEP...` is the program. It says what it did on its output, with
// the time, so that the case knows when the file was closed.

const (
	closesMiB    = 40
	closesFirst  = 24
	closesCopyMB = 100
)

// runProgram: open FILE for writing, do the steps, close it.
//
//	write=N     N MiB more, in writes of 1 MiB
//	bytes=N     N bytes more, in one write
//	flush       fsync
//	pause=D     sleep
//	rename=NEW  give the open file another name in its folder
//	remove      delete the open file
//	wait        say "waiting" and sleep until killed
func runProgram(args []string) error {
	if len(args) < 1 {
		return errors.New("usage: edlab program FILE STEP...")
	}
	name := args[0]
	seed, _ := strconv.ParseUint(os.Getenv("ED_SEED"), 10, 64)
	out := bufio.NewWriter(os.Stdout)
	say := func(what string, n int64) {
		fmt.Fprintf(out, "%s %d %d\n", what, n, time.Now().UnixNano())
		_ = out.Flush()
	}
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	say("opened", 0)
	var wrote int64
	buf := make([]byte, mib)
	for _, step := range args[1:] {
		what, arg, _ := strings.Cut(step, "=")
		switch what {
		case "write":
			n, _ := strconv.Atoi(arg)
			for ; n > 0; n-- {
				fill(buf, seed, uint64(wrote/mib))
				if _, err := f.Write(buf); err != nil {
					return err
				}
				wrote += mib
				say("wrote", wrote)
			}
		case "bytes":
			n, _ := strconv.Atoi(arg)
			b := content(seed, n)
			if _, err := f.Write(b); err != nil {
				return err
			}
			wrote += int64(n)
			say("wrote", wrote)
		case "flush":
			if err := f.Sync(); err != nil {
				return err
			}
			say("flushed", wrote)
		case "pause":
			d, _ := time.ParseDuration(arg)
			time.Sleep(d)
		case "rename":
			to := filepath.Join(filepath.Dir(name), arg)
			if err := os.Rename(name, to); err != nil {
				return err
			}
			name = to
			say("renamed", wrote)
		case "remove":
			if err := os.Remove(name); err != nil {
				return err
			}
			say("removed", wrote)
		case "wait":
			say("waiting", wrote)
			time.Sleep(time.Hour)
		default:
			return fmt.Errorf("unknown step %q", step)
		}
	}
	say("closing", wrote)
	if err := f.Close(); err != nil {
		return err
	}
	say("closed", wrote)
	return nil
}

// program is one that runs, and what it has said.
type program struct {
	cmd  *exec.Cmd
	seed uint64
	mu   sync.Mutex
	// What it said last of each kind, and when (its own clock: the same machine).
	said   map[string]time.Time
	wrote  int64
	done   chan struct{}
	err    error
	killed time.Time
}

func startProgram(file string, seed uint64, steps ...string) *program {
	self, err := os.Executable()
	must(err, "the lab's own program")
	p := &program{cmd: exec.Command(self, append([]string{"program", file}, steps...)...), seed: seed,
		said: map[string]time.Time{}, done: make(chan struct{})}
	p.cmd.Env = append(os.Environ(), "ED_SEED="+strconv.FormatUint(seed, 10))
	p.cmd.Stderr = os.Stderr
	out, err := p.cmd.StdoutPipe()
	must(err, "the program's output")
	must(p.cmd.Start(), "start a program")
	go func() {
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			var what string
			var n, at int64
			if _, err := fmt.Sscan(sc.Text(), &what, &n, &at); err != nil {
				continue
			}
			p.mu.Lock()
			p.said[what], p.wrote = time.Unix(0, at), n
			p.mu.Unlock()
		}
		p.err = p.cmd.Wait()
		close(p.done)
	}()
	return p
}

func (p *program) when(what string) (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	at, ok := p.said[what]
	return at, ok
}

func (p *program) written() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.wrote
}

// until waits until the program said what, or ended.
func (p *program) until(what string) bool {
	for {
		if _, ok := p.when(what); ok {
			return true
		}
		select {
		case <-p.done:
			_, ok := p.when(what)
			return ok
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// kill ends the program at once. The kernel closes its file, and sends what it holds.
func (p *program) kill() {
	p.killed = time.Now()
	_ = p.cmd.Process.Signal(syscall.SIGKILL)
	<-p.done
}

// sighting is one look at the server's folder that found a file.
type sighting struct {
	at   time.Time
	size int64
}

// folderWatch lists a folder of the server every 100 ms, as a teammate's Mac shows it.
type folderWatch struct {
	mu    sync.Mutex
	seen  map[string][]sighting
	looks int
	stop  chan struct{}
	done  chan struct{}
}

func watchFolder(rel string) *folderWatch {
	w := &folderWatch{seen: map[string][]sighting{}, stop: make(chan struct{}), done: make(chan struct{})}
	dir := filepath.Join(watchDir, rel)
	go func() {
		defer close(w.done)
		for tick := time.NewTicker(100 * time.Millisecond); ; {
			select {
			case <-w.stop:
				tick.Stop()
				return
			case <-tick.C:
			}
			at := time.Now()
			entries, err := os.ReadDir(dir)
			if err != nil {
				continue
			}
			w.mu.Lock()
			w.looks++
			for _, e := range entries {
				// A Mac does not list the hidden files of the app's own uploads.
				if strings.HasPrefix(e.Name(), "._.juicemount-") {
					continue
				}
				if fi, err := e.Info(); err == nil && !fi.IsDir() {
					w.seen[e.Name()] = append(w.seen[e.Name()], sighting{at, fi.Size()})
				}
			}
			w.mu.Unlock()
		}
	}()
	return w
}

func (w *folderWatch) of(name string) []sighting {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]sighting(nil), w.seen[name]...)
}

func (w *folderWatch) names() (names []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for name := range w.seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (w *folderWatch) end() int {
	close(w.stop)
	<-w.done
	return w.looks
}

// whole waits until the folder shows name with size bytes, and returns when that was.
func (w *folderWatch) whole(name string, size int64, limit time.Duration) (time.Time, bool) {
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		for _, s := range w.of(name) {
			if s.size == size {
				return s.at, true
			}
		}
	}
	return time.Time{}, false
}

// before counts the sightings of name that are no whole file of size bytes, or came
// before the moment end.
func (w *folderWatch) before(name string, size int64, end time.Time) (bad int, what string) {
	for _, s := range w.of(name) {
		if s.size != size || s.at.Before(end) {
			if bad++; what == "" {
				what = fmt.Sprintf("%d bytes, %.1f s before the close", s.size, end.Sub(s.at).Seconds())
			}
		}
	}
	return bad, what
}

// lookCost reads from the server's log what its looks at open files took so far.
func lookCost() (walks, shorts int, spentMS, overS float64, ok bool) {
	log, _ := os.ReadFile(state + "/server.log")
	var last string
	for _, line := range strings.Split(string(log), "\n") {
		if strings.Contains(line, "what the looks at open files took") {
			last = line
		}
	}
	field := func(name string) float64 {
		m := regexp.MustCompile(name + `[":= ]+([0-9.]+)`).FindStringSubmatch(last)
		if m == nil {
			return 0
		}
		v, _ := strconv.ParseFloat(m[1], 64)
		return v
	}
	return int(field("walks")), int(field("short_questions")), field("spent_ms"), field("while_saves_waited_s"), last != ""
}

func caseCloses(l *lab, r *result) {
	mountWatch("--read-only")
	defer func() { _ = unix.Unmount(watchDir, unix.MNT_DETACH) }()
	l.env = append([]string{"JM_VOLUME_PATH=" + vol}, l.env...) // a flag of the case can take it out again
	l.start(serverOpts{})
	must(os.MkdirAll(filepath.Join(vol, l.dir), 0o755), "the folder of the run")
	watch := watchFolder(l.dir)
	pause := l.pause
	if pause == 6500*time.Millisecond { // the default of longcopy
		pause = 25 * time.Second
	}
	if l.long {
		pause = 5 * time.Minute
	}
	want := expected{}
	if l.files > 0 {
		l.manySmall(r, want)
		watch.end()
		l.compare(r, "equal SHA-256 on the server", want)
		return
	}

	// pause: a program that is silent in the middle of its file, with the file open.
	file := filepath.Join(vol, l.dir, "pause.bin")
	p := startProgram(file, 31, "write="+strconv.Itoa(closesFirst), "flush", "pause="+pause.String(),
		"write="+strconv.Itoa(closesMiB-closesFirst))
	stopLooks := make(chan struct{})
	var looks sync.WaitGroup
	looks.Add(1)
	go func() { // a window of the folder is open: other programs look at the file
		defer looks.Done()
		for {
			select {
			case <-stopLooks:
				return
			case <-time.After(2 * time.Second):
			}
			_, _ = os.ReadDir(filepath.Join(vol, l.dir))
			if f, err := os.Open(file); err == nil {
				_, _ = f.Stat()
				_ = f.Close()
			}
		}
	}()
	<-p.done
	close(stopLooks)
	looks.Wait()
	closed, _ := p.when("closed")
	r.check("the program wrote its file", p.err == nil && !closed.IsZero(), "%s", errText(p.err))
	at, there := watch.whole("pause.bin", closesMiB*mib, 3*time.Minute)
	bad, what := watch.before("pause.bin", closesMiB*mib, closed)
	r.set("pause_s", round(pause.Seconds()))
	r.set("pause_looks_that_saw_a_half_file", bad)
	r.check("nobody sees the file while its program has it open", bad == 0, "%d looks: %s", bad, what)
	r.set("pause_seconds_from_the_close_to_the_server", round(at.Sub(closed).Seconds()))
	r.check("the server has the file after the close", there, "after %.1f s", at.Sub(closed).Seconds())
	asks := !contains(l.env[1:], "JM_VOLUME_PATH=") // the case ran with the question to the kernel
	if asks && l.profile == "lan" {
		r.check("the save ended by its close, not by silence", there && at.Sub(closed) < 10*time.Second, "the server had it %.1f s after the close", at.Sub(closed).Seconds())
	}
	want.set(l.dir+"/pause.bin", sum(content(31, closesMiB*mib)))

	// Two copies without a date at their end: one whose bytes reach the server while its
	// program has the file open, and a plain cp.
	src := state + "/copy-source.bin"
	body := content(32, closesCopyMB*mib)
	must(os.WriteFile(src, body, 0o600), "the file to copy")
	for _, c := range []struct {
		name string
		cmd  *exec.Cmd
	}{
		{"copy", exec.Command("dd", "if="+src, "of="+filepath.Join(vol, l.dir, "copy.mov"), "bs=1M", "conv=fsync", "status=none")},
		{"cp", exec.Command("cp", src, filepath.Join(vol, l.dir, "cp.mov"))},
	} {
		begin := time.Now()
		out, err := c.cmd.CombinedOutput()
		closed = time.Now()
		r.check(c.name+" ended without an error", err == nil, "%s %s", errText(err), lastLine(out))
		r.set(c.name+"_s", round(closed.Sub(begin).Seconds()))
		at, there = watch.whole(c.name+".mov", int64(len(body)), 3*time.Minute)
		bad, what = watch.before(c.name+".mov", int64(len(body)), closed)
		r.set(c.name+"_seconds_from_the_close_to_the_server", round(at.Sub(closed).Seconds()))
		r.check("the server has the "+c.name+" after the close", there && bad == 0, "after %.1f s; %d looks saw a part: %s", at.Sub(closed).Seconds(), bad, what)
		want.set(l.dir+"/"+c.name+".mov", sum(body))
	}

	// small: a file of 10 KB.
	p = startProgram(filepath.Join(vol, l.dir, "small.txt"), 33, "bytes=10000")
	<-p.done
	closed, _ = p.when("closed")
	at, there = watch.whole("small.txt", 10000, time.Minute)
	r.set("small_seconds_from_the_close_to_the_server", round(at.Sub(closed).Seconds()))
	r.check("the server has the small file", p.err == nil && there, "%s", errText(p.err))
	want.set(l.dir+"/small.txt", sum(content(33, 10000)))

	if l.rounds > 0 {
		l.randomOrders(r, watch, want)
	}
	if n, shorts, spent, over, ok := lookCost(); ok {
		r.set("walks_over_the_programs", n)
		r.set("short_questions", shorts)
		r.set("look_time_ms", spent)
		r.set("look_time_percent_of_one_processor", round(spent/10/max(over, 1)))
	}
	r.set("looks_at_the_server", watch.end())
	if l.broken {
		l.spoil(l.dir + "/pause.bin")
	}
	l.compare(r, "equal SHA-256 on the server", want)
}

// order is one program with a random order of steps, and what must come of it.
// manySmall: what the question costs a copy of small files. A program has a file of 4 MiB
// open the whole time, so the server asks about it four times a second, and -files files
// of 10 KB are copied one after the other. Run it in pairs, against a build without the
// question, or with `-env JM_VOLUME_PATH=`.
func (l *lab) manySmall(r *result, want expected) {
	held := startProgram(filepath.Join(vol, l.dir, "held.bin"), 41, "write=4", "flush", "pause=30m")
	held.until("flushed")
	time.Sleep(2 * time.Second) // the first look is over
	dir := filepath.Join(vol, l.dir, "many")
	must(os.MkdirAll(dir, 0o755), "the folder of the small files")
	bodies := make([][]byte, 16)
	for n := range bodies {
		bodies[n] = content(uint64(100+n), 10000)
	}
	begin := time.Now()
	var failed error
	for n := range l.files {
		name := fmt.Sprintf("f%05d.txt", n)
		if err := os.WriteFile(filepath.Join(dir, name), bodies[n%len(bodies)], 0o644); err != nil && failed == nil {
			failed = err
		}
		want.set(l.dir+"/many/"+name, sum(bodies[n%len(bodies)]))
	}
	copied := time.Now()
	r.check("the copy of the small files ended without an error", failed == nil, "%s", errText(failed))
	there := 0
	for limit := time.Now().Add(10 * time.Minute); time.Now().Before(limit); time.Sleep(100 * time.Millisecond) {
		there = 0
		list, _ := os.ReadDir(filepath.Join(watchDir, l.dir, "many"))
		for _, f := range list {
			if fi, err := f.Info(); err == nil && fi.Size() == 10000 && !strings.HasPrefix(f.Name(), "._") {
				there++
			}
		}
		if there == l.files {
			break
		}
	}
	all := time.Now()
	r.set("small_files", l.files)
	r.set("small_files_copy_s", round(copied.Sub(begin).Seconds()))
	r.set("small_files_seconds_until_the_server_has_all", round(all.Sub(begin).Seconds()))
	r.check("the server has every small file", there == l.files, "%d of %d", there, l.files)
	held.kill()
	<-held.done
	_ = os.Remove(filepath.Join(vol, l.dir, "held.bin"))
	time.Sleep(2 * time.Second) // the log line of the cost comes when the last save has left
	if n, shorts, spent, over, ok := lookCost(); ok {
		r.set("walks_over_the_programs", n)
		r.set("short_questions", shorts)
		r.set("look_time_ms", spent)
		r.set("look_time_percent_of_one_processor", round(spent/10/max(over, 1)))
	}
}

type order struct {
	n       int
	name    string // the name at its end; "" when the program removed the file
	names   []string
	steps   []string
	killAt  int // MiB after which it is killed; 0: it closes the file itself
	p       *program
	ended   time.Time
	size    int64
	removed bool
}

func newOrder(n int, rng *rand.Rand) *order {
	o := &order{n: n, name: fmt.Sprintf("order-%03d.bin", n)}
	o.names = []string{o.name}
	total := 18 + rng.IntN(20) // more than 16 MiB: a large save
	renameAt, removeAt := -1, -1
	switch rng.IntN(10) {
	case 0, 1:
		renameAt = rng.IntN(total)
	case 2:
		removeAt = 17 + rng.IntN(total-17)
	case 3:
		o.killAt = 17 + rng.IntN(total-17)
	}
	for at := 0; at < total; {
		step := min(1+rng.IntN(12), total-at)
		if o.killAt > at && o.killAt <= at+step {
			step = o.killAt - at
		}
		o.steps = append(o.steps, "write="+strconv.Itoa(step))
		at += step
		if o.killAt == at {
			o.steps = append(o.steps, "flush", "wait")
			break
		}
		if rng.IntN(2) == 0 {
			o.steps = append(o.steps, "flush")
		}
		switch pause := rng.IntN(20); {
		case pause == 0:
			o.steps = append(o.steps, "pause=50s") // longer than any silence that ended a save
		case pause < 8:
			o.steps = append(o.steps, fmt.Sprintf("pause=%dms", 300+rng.IntN(8000)))
		}
		if renameAt >= 0 && at > renameAt {
			renameAt = -1
			o.name = fmt.Sprintf("order-%03d-named.bin", n)
			o.names = append(o.names, o.name)
			o.steps = append(o.steps, "rename="+o.name)
		}
		if removeAt >= 0 && at >= removeAt {
			removeAt, o.removed = -1, true
			o.steps = append(o.steps, "remove")
		}
	}
	return o
}

// randomOrders runs l.rounds programs, 20 at a time.
func (l *lab) randomOrders(r *result, watch *folderWatch, want expected) {
	rng := rand.New(rand.NewPCG(uint64(l.options.run), 69))
	var orders []*order
	for n := range l.rounds {
		orders = append(orders, newOrder(n, rng))
	}
	stop := make(chan struct{})
	var others sync.WaitGroup
	others.Add(1)
	go func() { // other programs look at the folder and at its files
		defer others.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(700 * time.Millisecond):
			}
			entries, _ := os.ReadDir(filepath.Join(vol, l.dir))
			for _, e := range entries {
				if f, err := os.Open(filepath.Join(vol, l.dir, e.Name())); err == nil {
					_, _ = f.Stat()
					_ = f.Close()
				}
			}
		}
	}()
	slots := make(chan struct{}, 20)
	var wg sync.WaitGroup
	for _, o := range orders {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer func() { <-slots; wg.Done() }()
			o.p = startProgram(filepath.Join(vol, l.dir, fmt.Sprintf("order-%03d.bin", o.n)), uint64(1000+o.n), o.steps...)
			if o.killAt > 0 {
				if o.p.until("waiting") {
					time.Sleep(time.Duration(rand.IntN(3000)) * time.Millisecond)
				}
				o.p.kill()
				o.ended = time.Now()
			} else {
				<-o.p.done
				o.ended, _ = o.p.when("closed")
			}
			o.size = o.p.written()
		}()
	}
	wg.Wait()
	// Every file that has to come is there, whole.
	failed, late := 0, 0
	var first string
	note := func(format string, args ...any) {
		if failed++; first == "" {
			first = fmt.Sprintf(format, args...)
		}
	}
	var after []float64
	for _, o := range orders {
		if o.killAt == 0 && (o.p.err != nil || o.ended.IsZero()) {
			note("order %d: the program failed: %s (%s)", o.n, errText(o.p.err), strings.Join(o.steps, " "))
			continue
		}
		if o.removed {
			continue
		}
		at, there := watch.whole(o.name, o.size, 3*time.Minute)
		if !there {
			late++
			note("order %d: the server never had %s with %d bytes (%s)", o.n, o.name, o.size, strings.Join(o.steps, " "))
			continue
		}
		after = append(after, at.Sub(o.ended).Seconds())
		want.set(l.dir+"/"+o.name, sum(content(uint64(1000+o.n), int(o.size))))
	}
	_ = l.drained(l.drainLimit())
	time.Sleep(2 * time.Second) // the last looks
	close(stop)
	others.Wait()
	// Nobody saw a file of a program that had it open, under any name.
	half := 0
	mine := map[string]*order{}
	for _, o := range orders {
		for _, name := range o.names {
			mine[name] = o
		}
	}
	for _, name := range watch.names() {
		o := mine[name]
		switch {
		case name == "pause.bin" || name == "copy.mov" || name == "cp.mov" || name == "small.txt":
		case o == nil:
			half++
			note("the server showed a file that no program named: %s", name)
		case o.removed || name != o.name:
			half++
			note("order %d: the server showed %s, which its program gave up (%s)", o.n, name, strings.Join(o.steps, " "))
		default:
			if bad, what := watch.before(name, o.size, o.ended); bad != 0 {
				half++
				note("order %d: %d looks saw %s: %s (%s)", o.n, bad, name, what, strings.Join(o.steps, " "))
			}
		}
	}
	sort.Float64s(after)
	r.set("orders", len(orders))
	r.set("orders_with_a_half_file", half)
	r.set("orders_whose_file_never_came", late)
	if len(after) != 0 {
		r.set("orders_median_seconds_from_the_close_to_the_server", round(after[len(after)/2]))
		r.set("orders_longest_seconds_from_the_close_to_the_server", round(after[len(after)-1]))
	}
	r.check("no order of steps shows a half file", failed == 0, "%d of %d orders: %s", failed, len(orders), first)
}
