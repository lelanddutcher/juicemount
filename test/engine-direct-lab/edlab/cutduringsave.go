//go:build linux

package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

// saver is a program that saves in one way, over one of its files after another, so
// that most saves meet a file that is on the server. Each one has a folder of its own:
// the kernel lets one call at a time change a folder.
type saver struct {
	name string
	save func(dir, file string, n int, body []byte) error
}

const saverFiles = 24

func saverFile(n int) string { return fmt.Sprintf("work-%02d.bin", n%saverFiles) }

var savers = []saver{
	{"new", func(dir, _ string, n int, body []byte) error { // another name each time
		return writeSynced(filepath.Join(dir, newName(n)), body)
	}},
	{"cp", func(dir, file string, _ int, body []byte) error { // empties the file, then writes it
		return writeSynced(filepath.Join(dir, file), body)
	}},
	{"bincp", func(dir, file string, _ int, body []byte) error {
		from := filepath.Join(os.TempDir(), "bincp.src")
		if err := os.WriteFile(from, body, 0o600); err != nil {
			return err
		}
		return copier.run("cp " + from + " " + filepath.Join(dir, file))
	}},
	{"rename", func(dir, file string, _ int, body []byte) error {
		return saveByRename(filepath.Join(dir, file), body)
	}},
	{"swap", func(dir, file string, n int, body []byte) error { // the old file moves away first
		x := filepath.Join(dir, file)
		tmp, old := fmt.Sprintf("%s.sb-%04x-new", x, n), fmt.Sprintf("%s.sb-%04x-old", x, n)
		return inOrder(
			func() error { return writeSynced(tmp, body) },
			func() error { return os.Rename(x, old) },
			func() error { return os.Rename(tmp, x) },
			func() error { return os.Remove(old) })
	}},
	{"hidden", func(dir, file string, n int, body []byte) error { // macOS, when a program has the old file open
		x := filepath.Join(dir, file)
		hidden := filepath.Join(dir, fmt.Sprintf(".nfs.%08x.4617", 0x20051000+n))
		if err := writeSynced(x+".tmp", body); err != nil {
			return err
		}
		if err := os.Rename(x, hidden); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := os.Rename(x+".tmp", x); err != nil {
			return err
		}
		if err := os.Remove(hidden); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil // macOS deletes it when the program closes the file; nobody hears of an error
		}
		return nil
	}},
	{"inplace", func(dir, file string, _ int, body []byte) error {
		f, err := os.OpenFile(filepath.Join(dir, file), os.O_WRONLY, 0)
		if err != nil {
			return err
		}
		_, err = f.WriteAt(body, 0)
		return errors.Join(err, f.Sync(), f.Close())
	}},
}

// outside is a shell that was started before any file of the volume was open. This
// process must not start another one while the server does not answer: the new process
// has copies of the open files, the kernel sends their bytes to the server when it
// closes them, and both wait.
type outside struct {
	mu  sync.Mutex
	in  io.Writer
	out *bufio.Reader
}

var copier *outside

func newOutside() *outside {
	cmd := exec.Command("sh")
	in, err := cmd.StdinPipe()
	must(err, "shell")
	out, err := cmd.StdoutPipe()
	must(err, "shell")
	must(cmd.Start(), "shell")
	return &outside{in: in, out: bufio.NewReader(out)}
}

func (o *outside) run(command string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, err := fmt.Fprintf(o.in, "echo $( { %s; } 2>&1 )\n", command); err != nil {
		return err
	}
	said, err := o.out.ReadString('\n')
	if said = strings.TrimSpace(said); err == nil && said != "" {
		return errors.New(said)
	}
	return err
}

// unreachable is when the app's log said last that the server does not answer, zero
// when it answers. The app's status page can wait for the mount.
func unreachable() (at time.Time) {
	log, _ := os.ReadFile(state + "/server.log")
	i := bytes.LastIndex(log, []byte(`"msg":"reachability transition"`))
	if i < 0 {
		return at
	}
	line := log[bytes.LastIndexByte(log[:i], '\n')+1:]
	if j := bytes.IndexByte(line, '\n'); j > 0 {
		line = line[:j]
	}
	var l struct {
		Time  time.Time `json:"time"`
		State string    `json:"state"`
	}
	if json.Unmarshal(line, &l) == nil && l.State == "unreachable" {
		return l.Time
	}
	return at
}

func newName(n int) string { return fmt.Sprintf("new-%04d.bin", n) }

// saverRun is one program in one round.
type saverRun struct {
	saver
	dir     string // of the volume's root
	round   int
	mu      sync.Mutex
	want    map[string][]string // file -> the sums that it may have
	saves   int
	failed  []string
	refused int
	slow    time.Duration
	slowAt  time.Time
	online  []float64 // seconds of each save before the cut
	backAt  time.Time // the app is online again
}

// cutRound is what happens to the link in a round.
type cutRound struct {
	after, cut time.Duration
}

// caseCutDuringSave: every program saves over its file without a pause, and the link
// is cut 0, 0.2, 1 and 2.5 s after they began. They go on: first in the seconds in
// which the app does not know it, then offline. Then the link is back. In addition a
// file that is not on this Mac is read, and a folder is listed, in the same moment.
//
// No save may take longer than 10 s or fail, and in the end the server has the last
// save of each program and no other name. -seconds is the length of a cut (0: long
// enough for the app to notice), -rounds how many times each moment.
// With -again the app is ended offline and starts again without a link.
func caseCutDuringSave(l *lab, r *result) {
	cut := 25 * time.Second
	if l.seconds > 0 {
		cut = time.Duration(l.seconds) * time.Second
	}
	var rounds []cutRound
	for range min(l.rounds, 10) {
		for _, after := range []time.Duration{0, 200 * time.Millisecond, time.Second, 2500 * time.Millisecond} {
			rounds = append(rounds, cutRound{after, cut})
		}
	}
	if l.files > 0 { // only so many rounds, for a quick look
		rounds = rounds[:min(l.files, len(rounds))]
	}
	copier, l.outside = newOutside(), newOutside()
	l.startApp(4000)
	first := content(77, 60_000)
	unread := content(78, 3*mib)
	for i := range rounds {
		for _, s := range savers {
			dir := filepath.Join(mate, l.dir, fmt.Sprintf("%02d", i), s.name)
			must(os.MkdirAll(dir, 0o777), "a program's folder")
			for n := 0; n < saverFiles && s.name != "new"; n++ {
				must(os.WriteFile(filepath.Join(dir, saverFile(n)), first, 0o666), "a file of the server")
			}
		}
		for _, name := range []string{"unread-1", "unread-2"} {
			must(writeSynced(filepath.Join(mate, l.dir, fmt.Sprintf("%02d", i), name), unread), "a file of the server")
		}
	}
	time.Sleep(3 * time.Second)

	var all []*saverRun
	var known, readEnds []float64
	copies, other, lost, wrong, late := 0, 0, 0, 0, []string{}
	var said []string
	for i, round := range rounds {
		top := filepath.Join(vol, l.dir, fmt.Sprintf("%02d", i))
		var runs []*saverRun
		for _, s := range savers { // the Mac has seen these files
			run := &saverRun{saver: s, dir: fmt.Sprintf("%s/%02d/%s", l.dir, i, s.name), round: i, want: map[string][]string{}}
			for n := 0; n < saverFiles && s.name != "new"; n++ {
				_, _ = readUncached(filepath.Join(top, s.name, saverFile(n)))
				run.want[saverFile(n)] = []string{sum(first)}
			}
			runs = append(runs, run)
		}
		_, _ = os.ReadDir(top)
		all = append(all, runs...)

		stop := make(chan struct{})
		var busy sync.WaitGroup
		start := time.Now()
		cutAt := start.Add(round.after)
		for k, run := range runs {
			busy.Go(func() {
				for n := 1; ; n++ {
					select {
					case <-stop:
						return
					default:
					}
					run.once(l, n, uint64(1_000_000+i*100_000+k*10_000+n), cutAt)
					time.Sleep(150 * time.Millisecond)
				}
			})
		}
		time.Sleep(time.Until(cutAt))
		l.link(false)
		cutAt = time.Now()
		readDone := make(chan time.Duration, 2)
		for n, name := range []string{"unread-1", "unread-2"} {
			go func() { // one at once, one a second later
				time.Sleep(time.Duration(n) * time.Second)
				_, _ = readUncached(filepath.Join(top, name))
				readDone <- time.Since(cutAt)
			}()
		}
		knew := time.Duration(0)
		for time.Since(cutAt) < round.cut {
			if at := unreachable(); knew == 0 && at.After(cutAt) {
				knew = at.Sub(cutAt)
			}
			time.Sleep(100 * time.Millisecond)
		}
		if knew > 0 {
			known = append(known, knew.Seconds())
		}
		if l.again {
			close(stop)
			_ = within(5*time.Minute, "the programs", func() error { busy.Wait(); return nil })
			l.restartAlone()
			stop = make(chan struct{})
			for _, run := range runs {
				run.once(l, 9000, uint64(5_000_000+i), cutAt)
			}
		}
		l.cut = true
		l.link(true)
		back := time.Now()
		// The log says it first; the app is offline until it has looked at its cache.
		for time.Since(back) < 30*time.Second && (!unreachable().IsZero() || l.offline()) {
			time.Sleep(50 * time.Millisecond) // they save while the link comes back
		}
		for _, run := range runs {
			run.mu.Lock()
			run.backAt = time.Now()
			run.mu.Unlock()
		}
		time.Sleep(3 * time.Second)
		if !l.again {
			close(stop)
		}
		if err := waitGroup(&busy, 5*time.Minute); err != nil {
			fail("round %d: a program never came back", i)
		}
		for range 2 {
			select {
			case d := <-readDone:
				if knew > 0 {
					readEnds = append(readEnds, max(0, d.Seconds()-knew.Seconds()))
				}
			case <-time.After(2 * time.Minute):
				fail("round %d: a read never came back", i)
			}
		}
		// The server has the last save of each one, and nothing else.
		for _, run := range runs {
			bad := ""
			var names []string
			for end := back.Add(90 * time.Second); ; time.Sleep(300 * time.Millisecond) {
				if bad, names = run.onServer(); bad == "" && len(names) == 0 || time.Now().After(end) {
					break
				}
			}
			if bad != "" {
				if strings.Contains(bad, "not there") {
					lost++
				} else {
					wrong++
				}
			}
			for _, name := range names {
				if strings.Contains(name, " (conflict ") {
					copies++
				} else {
					other++
				}
			}
			if bad != "" || len(names) > 0 {
				late = append(late, fmt.Sprintf("round %d (%v), %s: %s other names: %s", i, round.after, run.name, bad, strings.Join(names, ", ")))
			}
		}
		for _, run := range runs {
			logf("round %d, cut after %v, %s: %d saves, slowest %.1f s (began %.1f s after the cut), %d failed %s", i, round.after, run.name, run.saves,
				run.slow.Seconds(), run.slowAt.Sub(cutAt).Seconds(), len(run.failed), strings.Join(run.failed[:min(1, len(run.failed))], ""))
		}
		logf("round %d: the app knew after %.1f s", i, knew.Seconds())
	}

	saves, failed, refused, slowest := 0, 0, 0, time.Duration(0)
	var slows, online []float64
	for _, s := range savers {
		var mine []float64
		for _, run := range all {
			if run.name == s.name {
				mine = append(mine, run.slow.Seconds())
				online = append(online, run.online...)
			}
		}
		r.set("slowest_"+s.name+"_s", round2(slices.Max(mine)))
		slows = append(slows, mine...)
	}
	for _, run := range all {
		saves += run.saves
		refused += run.refused
		failed += len(run.failed)
		slowest = max(slowest, run.slow)
		for _, f := range run.failed {
			said = append(said, fmt.Sprintf("round %d %s: %s", run.round, run.name, f))
		}
	}
	r.set("rounds", len(rounds))
	r.set("saves", saves)
	r.set("saves_failed", failed)
	r.set("refused_inside_a_file", refused)
	r.set("slowest_program_s", round2(slowest.Seconds()))
	r.set("median_program_s", round2(median(slows)))
	r.set("online_save_median_s", round(median(online)))
	r.set("online_saves", len(online))
	r.set("known_after_s", fmt.Sprintf("%.1f to %.1f", minOf(known), maxOf(known)))
	r.set("read_ends_after_known_s", round2(maxOf(readEnds)))
	r.set("lost", lost)
	r.set("wrong", wrong)
	r.set("conflict_copies", copies)
	r.set("other_names", other)
	r.check("no program waits longer than 10 s", slowest <= 10*time.Second, "%.1f s", slowest.Seconds())
	r.check("every save works", failed == 0, "%d of %d failed; %s", failed, saves, strings.Join(said[:min(6, len(said))], "; "))
	r.check("the server has the last save of each program and no other name", len(late) == 0, "%s", strings.Join(late, "; "))
	r.check("a read of a file that is not here ends within 2 s after the app knows", maxOf(readEnds) <= 2.2, "%.1f s", maxOf(readEnds))
	l.rec.report(r)
}

// once is one save. n names it in this round.
func (s *saverRun) once(l *lab, n int, seed uint64, cutAt time.Time) {
	body := content(seed, 60_000)
	if s.name != "inplace" { // which cannot make a file shorter
		body = body[:40_000+int(seed%7)*1000]
	}
	file := saverFile(n)
	begin := time.Now()
	err := l.rec.do("save "+s.name, func() error { return s.save(filepath.Join(vol, s.dir), file, n, body) })
	took := time.Since(begin)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saves++
	if took > s.slow {
		s.slow, s.slowAt = took, begin
	}
	if begin.Add(took).Before(cutAt) {
		s.online = append(s.online, took.Seconds())
	}
	if s.name == "new" {
		file = newName(n)
	}
	if err != nil && s.name == "inplace" && (l.arm == "direct" || s.backAt.IsZero() || begin.Before(s.backAt)) {
		s.refused++ // without a link, or a mount, a write inside a file of the server is refused
		s.want[file] = append(s.want[file], sum(body))
		return
	}
	if err != nil {
		s.failed = append(s.failed, errText(err))
		s.want[file] = append(s.want[file], sum(body)) // it can have happened
		return
	}
	s.want[file] = []string{sum(body)}
}

// onServer says what is wrong with the program's folder on the server.
func (s *saverRun) onServer() (bad string, other []string) {
	dir := filepath.Join(mate, s.dir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err.Error(), nil
	}
	for _, e := range entries {
		if s.want[e.Name()] == nil {
			other = append(other, e.Name())
		}
	}
	for file, sums := range s.want {
		if got, _, err := sumFile(filepath.Join(dir, file)); err != nil {
			bad += file + " is not there; "
		} else if !contains(sums, got) {
			bad += file + " has other bytes; "
		}
	}
	return bad, other
}

// restartAlone ends the app without a link and starts it again.
func (l *lab) restartAlone() {
	if l.arm == "direct" {
		_ = l.server.Process.Signal(syscall.SIGTERM)
		select {
		case <-l.exited:
		case <-time.After(60 * time.Second):
			_ = l.server.Process.Kill()
			<-l.exited
		}
		l.server = nil
		unmountVol()
	} else { // see caseOfflineMove
		unmountVol()
		l.stop()
		cleanProcesses()
		must(errors.Join(os.RemoveAll(state+"/fuse.generations"), os.RemoveAll(state+"/fuse.generations.anchor")), "restart")
	}
	l.away = true
	l.startApp(4000)
	l.away = false
	for end := time.Now().Add(time.Minute); !l.offline() && time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
	}
}

func waitGroup(wg *sync.WaitGroup, limit time.Duration) error {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-time.After(limit):
		return errors.New("still running")
	}
}

func median(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	v = slices.Clone(v)
	sort.Float64s(v)
	return v[len(v)/2]
}

func maxOf(v []float64) (m float64) {
	for _, x := range v {
		m = max(m, x)
	}
	return m
}

func minOf(v []float64) float64 {
	m := math.Inf(1)
	for _, x := range v {
		m = min(m, x)
	}
	if math.IsInf(m, 1) {
		return 0
	}
	return m
}

func round2(f float64) float64 { return math.Round(f*100) / 100 }
