//go:build linux

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// Saves that are larger than the room for local copies. The room is 64 MB here
// (largeRoomMB), and the files have -mb MB: 200 or more.
//
// largesave: each round saves one file in one of largeWays, while a teammate looks at its
// name every 100 ms and another program saves a small file every second. With -seconds N
// the old file is new too: its bytes came N/10 s after its name, just before the save.
// With -files N, N small files wait for their upload when a save begins (use it with a room
// in which the save fits: -env JM_SPOOL_SIZE_MB=240).
// largekill: the server is killed at a random moment of such a save.
// largecut: the link is dead for -seconds in the middle of such a save.

const largeRoomMB = 64

// largeWays: what a program, or a person, does.
var largeWays = map[string]func(w *largeSave) error{
	"new":  func(w *largeSave) error { return w.write(w.path(), w.body, false) },
	"over": func(w *largeSave) error { return w.write(w.path(), w.body, false) },
	"rename": func(w *largeSave) error {
		return errors.Join(w.write(w.path()+".tmp", w.body, false), os.Rename(w.path()+".tmp", w.path()))
	},
	"copy":      (*largeSave).finder,
	"faststart": (*largeSave).faststart,
	"mac":       (*largeSave).mac,
	"moved":     (*largeSave).moved,
	"deleted":   (*largeSave).deleted,
	"second":    (*largeSave).second,
	"teammate":  (*largeSave).teammate,
	"quit":      (*largeSave).quit,
}

const largeDefault = "new,over,rename,copy,faststart"

// largeSave is one round.
type largeSave struct {
	l     *lab
	name  string
	body  []byte
	old   []byte // what the server had at the name, or nil
	pause time.Duration

	want   []byte // what the server must have at the end; nil: nothing
	beside []byte // a conflict copy that must be there too
	end    string // the last name
}

func (w *largeSave) path() string { return filepath.Join(vol, w.l.dir, w.name) }

// write writes body from the start as an exporter does: 1 MiB at a time, and it waits in
// the middle when the round has a pause.
func (w *largeSave) write(to string, body []byte, half bool) error {
	f, err := os.OpenFile(to, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	return errors.Join(w.fill(f, body, half), f.Close())
}

func (w *largeSave) fill(f *os.File, body []byte, half bool) error {
	for off := 0; off < len(body); off += mib {
		if off/mib == len(body)/mib/2 {
			if half {
				return f.Sync()
			}
			time.Sleep(w.pause)
		}
		if _, err := f.WriteAt(body[off:min(off+mib, len(body))], int64(off)); err != nil {
			return err
		}
		if off%(8*mib) == 7*mib { // as macOS does: the bytes leave, and nobody waits
			_ = unix.SyncFileRange(int(f.Fd()), 0, 0, unix.SYNC_FILE_RANGE_WRITE)
		}
	}
	return f.Sync()
}

// finder copies as a file manager does: the "._" file, the size first, the bytes, the date.
func (w *largeSave) finder() error {
	side := filepath.Join(vol, w.l.dir, "._"+w.name)
	if err := os.WriteFile(side, content(5, 4096), 0o644); err != nil {
		return err
	}
	f, err := os.OpenFile(w.path(), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	when := time.Now().Add(-24 * time.Hour)
	return errors.Join(f.Truncate(int64(len(w.body))), w.fill(f, w.body, false), f.Close(), os.Chtimes(w.path(), when, when))
}

// faststart writes the media, then moves all of it on by the length of the header, as
// ffmpeg -movflags +faststart does, and writes the header.
func (w *largeSave) faststart() error {
	const header = 700_001
	media := w.body[header:]
	f, err := os.OpenFile(w.path(), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := w.fill(f, media, false); err != nil {
		return err
	}
	read := func(off int) ([]byte, error) {
		b := make([]byte, min(mib, len(media)-off))
		_, err := f.ReadAt(b, int64(off))
		return b, err
	}
	next, err := read(0)
	for off := 0; off < len(media) && err == nil; off += mib {
		this := next
		if off+mib < len(media) {
			next, err = read(off + mib)
		}
		if err == nil {
			_, err = f.WriteAt(this, int64(header+off))
		}
	}
	if err != nil {
		return err
	}
	_, err = f.WriteAt(w.body[:header], 0)
	return errors.Join(err, f.Sync())
}

// mac sends the NFS calls itself, as macOS does: 16 WRITEs at once, and long waits after
// "try later".
func (w *largeSave) mac() error {
	calls := w.l.dialNFS()
	dir, err := calls.lookup(w.l.dir)
	if err != nil {
		return err
	}
	if err := calls.create(dir, w.name); err != nil {
		return err
	}
	fh, err := calls.lookupIn(dir, w.name)
	if err != nil {
		return err
	}
	t := &timedCalls{}
	return errors.Join(calls.writeParts(t, fh, w.body, mib, 0, (len(w.body)+mib-1)/mib), calls.commitOf(t, fh))
}

func (w *largeSave) moved() error {
	f, err := os.Create(w.path())
	if err != nil {
		return err
	}
	defer f.Close()
	if err := w.fill(f, w.body, true); err != nil {
		return err
	}
	w.end = "other-" + w.name
	if err := os.Rename(w.path(), filepath.Join(vol, w.l.dir, w.end)); err != nil {
		return err
	}
	return w.fill(f, w.body, false)
}

func (w *largeSave) deleted() error {
	w.want = nil
	return errors.Join(w.write(w.path(), w.body, true), os.Remove(w.path()))
}

// second saves the same name again at once, with another length.
func (w *largeSave) second() error {
	again := content(uint64(len(w.name))+77, len(w.body)-3*mib-5)
	w.want = again
	return errors.Join(w.write(w.path(), w.body, false), w.write(w.path(), again, false))
}

func (w *largeSave) teammate() error {
	theirs := content(99, 3*mib)
	f, err := os.OpenFile(w.path(), os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := w.fill(f, w.body, true); err != nil {
		return err
	}
	at := filepath.Join(mate, w.l.dir, w.name)
	if err := errors.Join(writeSynced(at+".mate", theirs), os.Rename(at+".mate", at)); err != nil {
		return err
	}
	w.want, w.beside = theirs, w.body
	return w.fill(f, w.body, false)
}

// volumeAway: the errors of the programs beside do not count now.
var volumeAway atomic.Bool

// volumeStarts counts the starts of the app in a round. Each has another export, and does
// not know the handles of the one before.
var volumeStarts atomic.Int64

// quit ends the app while the rest goes up, and starts it again.
func (w *largeSave) quit() error {
	if err := w.write(w.path(), w.body, false); err != nil {
		return err
	}
	volumeAway.Store(true)
	defer volumeAway.Store(false)
	unmountVol()
	if !w.l.stop() {
		return errors.New("the server did not stop by itself")
	}
	volumeStarts.Add(1)
	w.l.start(serverOpts{})
	return nil
}

// spoolView is what /spool says about the room and the saves.
type spoolView struct {
	Used    int64 `json:"capacity_used"`
	Total   int64 `json:"capacity_total"`
	Entries []struct {
		Path     string `json:"path"`
		State    string `json:"drain_state"`
		OnServer int64  `json:"on_server"`
		Error    string `json:"last_error"`
	} `json:"entries"`
}

func viewSpool() (v spoolView) {
	if b, err := httpGet("http://" + httpAddr + "/spool"); err == nil {
		_ = json.Unmarshal(b, &v)
	}
	return v
}

// besideLarge is what goes on beside the large saves.
type besideLarge struct {
	mu       sync.Mutex
	saves    []float64 // seconds of each small save, with NFS calls of its own
	kernel   []float64 // of one through this machine's kernel
	lists    []float64
	failed   int
	mostUsed int64
	total    int64
	moved    int64
	stop     chan struct{}
	wg       sync.WaitGroup
}

func (l *lab) startBeside() *besideLarge {
	b := &besideLarge{stop: make(chan struct{})}
	every := func(gap time.Duration, do func(n int)) {
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			for n := 0; ; n++ {
				select {
				case <-b.stop:
					return
				case <-time.After(gap):
					do(n)
				}
			}
		}()
	}
	timed := func(to *[]float64, do func() error) {
		began, away := time.Now(), volumeAway.Load()
		err := do()
		if away || volumeAway.Load() {
			return
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		if *to = append(*to, time.Since(began).Seconds()); err != nil {
			b.failed++
			logf("beside: %v", err)
		}
	}
	calls, start := l.dialNFS(), volumeStarts.Load()
	every(time.Second, func(n int) {
		if volumeAway.Load() {
			return
		}
		if now := volumeStarts.Load(); now != start {
			calls, start = nil, now
		}
		if calls == nil {
			calls = l.dialNFS()
		}
		timed(&b.saves, func() error {
			err := calls.saveSmall(l.dir+"/beside", fmt.Sprintf("small-%d.txt", n%20), content(uint64(n), 10_000))
			if err != nil {
				calls = nil // the server was started again
			}
			return err
		})
	})
	// The kernel here adds waits of its own: it holds back every program that writes to a
	// mount with too much unsent data. So these times are shown, and not judged.
	every(time.Second, func(n int) {
		timed(&b.kernel, func() error {
			return writeSynced(filepath.Join(vol, l.dir, "beside", fmt.Sprintf("kernel-%d.txt", n%20)), content(uint64(n), 10_000))
		})
	})
	every(500*time.Millisecond, func(int) {
		timed(&b.lists, func() error { _, err := os.ReadDir(filepath.Join(vol, l.dir)); return err })
	})
	every(100*time.Millisecond, func(int) {
		v := viewSpool()
		b.mu.Lock()
		defer b.mu.Unlock()
		b.mostUsed, b.total = max(b.mostUsed, v.Used), max(b.total, v.Total)
		for _, e := range v.Entries {
			b.moved = max(b.moved, e.OnServer)
		}
	})
	return b
}

func (b *besideLarge) end(r *result, limit float64) {
	close(b.stop)
	b.wg.Wait()
	r.set("small_saves", len(b.saves))
	r.set("small_save_median_s", round2(median(b.saves)))
	r.set("small_save_longest_s", round2(maxOf(b.saves)))
	r.set("small_save_by_the_kernel_longest_s", round2(maxOf(b.kernel)))
	r.set("list_longest_s", round2(maxOf(b.lists)))
	r.set("room_mb", b.total/mib)
	r.set("most_used_mb", b.mostUsed/mib)
	r.set("most_on_server_before_the_end_mb", b.moved/mib)
	r.check("small saves and lists go on", b.failed == 0 && len(b.saves) > 0 && maxOf(b.saves) <= limit && maxOf(b.lists) <= limit, "%d failed, the longest %.1f s and %.1f s", b.failed, maxOf(b.saves), maxOf(b.lists))
	r.check("the local copies stay in the room", b.total == 0 || b.mostUsed <= b.total, "%d of %d MB", b.mostUsed/mib, b.total/mib)
}

// writeWithGap makes a file as a teammate on a slow link does: its bytes come after gap.
func writeWithGap(to string, body []byte, gap time.Duration) error {
	f, err := os.Create(to)
	if err != nil {
		return err
	}
	time.Sleep(gap)
	_, err = f.Write(body)
	return errors.Join(err, f.Close())
}

func caseLargeSave(l *lab, r *result) {
	l.env = append([]string{fmt.Sprintf("JM_SPOOL_SIZE_MB=%d", largeRoomMB)}, l.env...) // -env goes before it
	mountWatch("--read-only")
	defer func() { _ = unix.Unmount(watchDir, unix.MNT_DETACH) }()
	size := l.mb * mib
	ways := strings.Split(l.then, ",")
	if l.then == "" {
		ways = strings.Split(largeDefault, ",")
	}
	must(os.MkdirAll(filepath.Join(mate, l.dir, "beside"), 0o755), "a folder")
	l.start(serverOpts{})
	bare := l.bareLink(size)
	r.set("bare_link_s", round1(bare.Seconds()))

	slowest := map[string]float64{}
	var wrong, seen, failed []string
	judges, judged := make(chan *largeSave, l.rounds), make(chan struct{})
	judgedOne := make(chan struct{}, l.rounds)
	go func() {
		defer close(judged)
		for w := range judges {
			why := l.judge(w)
			if why != "" {
				wrong = append(wrong, w.name+": "+why)
			}
			logf("%s: right=%v %s", w.name, why == "", why)
			for _, name := range []string{w.name, w.end} { // room on the lab's disk
				_ = os.Remove(filepath.Join(mate, l.dir, name))
			}
			judgedOne <- struct{}{}
		}
	}()
	b := l.startBeside()
	for i := range l.rounds {
		way := ways[i%len(ways)]
		w := &largeSave{l: l, name: fmt.Sprintf("%s-%02d.mov", way, i), body: content(uint64(1000+i), size+i*4321)}
		w.want, w.end = w.body, w.name
		if l.again {
			w.pause = 30 * time.Second
		}
		if way == "over" || way == "rename" || way == "teammate" {
			w.old = content(uint64(i), 5*mib+i)
			gap := time.Duration(l.seconds) * time.Second / 10
			must(writeWithGap(filepath.Join(mate, l.dir, w.name), w.old, gap), "a file of the server")
			l.visible(l.dir+"/"+w.name, int64(len(w.old)))
			if gap == 0 {
				// This machine's mount can still have the file as empty, from the moment
				// before its bytes came. A save over it then goes beside it (baseNow).
				time.Sleep(11 * time.Second) // --attr-cache is 10
			}
		}
		k := look(l.dir+"/"+w.name, false)
		k.mu.Lock()
		k.ok["stat "+filepath.Join(watchDir, l.dir, w.name)+": no such file or directory"] = true
		k.mu.Unlock()
		for _, v := range [][]byte{w.old, w.body, content(99, 3*mib)} {
			if v != nil {
				k.allow(v)
			}
		}
		if way == "second" {
			k.allow(content(uint64(len(w.name))+77, len(w.body)-3*mib-5))
		}
		if l.files > 0 {
			must(l.backlog(i), "the small files before the save")
		}
		began := time.Now()
		if err := largeWays[way](w); err != nil {
			failed = append(failed, fmt.Sprintf("%s: %v", w.name, err))
		}
		programS := time.Since(began).Seconds()
		k.allow(w.want)
		took := l.untilThere(w, began, 4*bare+2*time.Minute)
		if _, bad, what := k.end(); bad != 0 {
			seen = append(seen, w.name+": "+what)
		}
		judges <- w                                     // it reads the file back
		for l.profile != "lan" && len(judgedOne) <= i { // not beside the next round: they share the link
			time.Sleep(100 * time.Millisecond)
		}
		took -= w.pause.Seconds()
		slowest[way] = max(slowest[way], took)
		logf("%s: the program %.1f s, on the server after %.1f s, bare %.1f s", w.name, programS, took, bare.Seconds())
	}
	if l.files > 0 {
		missing := l.backlogMissing(2 * time.Minute)
		r.set("small_files_before_each_save", l.files)
		r.check("the small files are on the server", missing == 0, "%d are not", missing)
		r.check("no save is in the app's list", kept(viewSpool()) == "", "%s", kept(viewSpool()))
	}
	b.end(r, 10)
	close(judges)
	<-judged
	r.set("rounds", l.rounds)
	r.set("right", l.rounds-len(wrong))
	r.check("the programs got no error", len(failed) == 0, "%s", strings.Join(failed, "; "))
	r.check("the server has the right bytes, and nothing else", len(wrong) == 0, "%d of %d wrong: %s", len(wrong), l.rounds, strings.Join(wrong, "; "))
	r.check("nobody sees a half file", len(seen) == 0, "%s", strings.Join(seen, "; "))
	names := make([]string, 0, len(slowest))
	for way := range slowest {
		names = append(names, way)
	}
	sort.Strings(names)
	for _, way := range names {
		r.set(way+"_by_bare_link", round2(slowest[way]/bare.Seconds()))
	}
	for _, way := range names {
		if l.profile == "lan" {
			break // the lab's own disks decide there
		}
		if way == "new" || way == "over" || way == "rename" || way == "copy" || way == "mac" {
			// One round trip and a rename at the end do not depend on the size.
			limit := 1.15*bare.Seconds() + 5
			r.check("the time of "+way, slowest[way] <= limit, "%.1f s, the bare link needs %.1f", slowest[way], bare.Seconds())
		}
	}
}

const backlogFile = 10_000 // bytes

// backlog saves -files small files, eight at a time, and waits for no upload.
func (l *lab) backlog(round int) error {
	dir := filepath.Join(vol, l.dir, fmt.Sprintf("backlog-%d", round))
	if err := os.Mkdir(dir, 0o755); err != nil {
		return err
	}
	errs := make([]error, 8)
	var wg sync.WaitGroup
	for k := range errs {
		wg.Go(func() {
			for n := k; n < l.files && errs[k] == nil; n += len(errs) {
				errs[k] = os.WriteFile(filepath.Join(dir, fmt.Sprintf("%04d.txt", n)), content(uint64(n), backlogFile), 0o644)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// backlogMissing is how many small files of all rounds the server does not have at the end.
func (l *lab) backlogMissing(limit time.Duration) (missing int) {
	for end := time.Now().Add(limit); ; time.Sleep(time.Second) {
		missing = l.rounds * l.files
		files, _ := filepath.Glob(filepath.Join(mate, l.dir, "backlog-*", "*.txt"))
		for _, name := range files {
			if fi, err := os.Stat(name); err == nil && fi.Size() == backlogFile {
				missing--
			}
		}
		if missing == 0 || time.Now().After(end) {
			return missing
		}
	}
}

// kept names the saves that the app has set aside.
func kept(v spoolView) (names string) {
	for _, e := range v.Entries {
		if e.State == "failed" {
			names += e.Path + ": " + e.Error + "; "
		}
	}
	return names
}

// bareLink is how long JuiceFS itself needs for as many bytes.
func (l *lab) bareLink(size int) time.Duration {
	at := filepath.Join(mate, l.dir, "bare.bin")
	began := time.Now()
	must(writeSynced(at, content(4, size)), "the copy to compare")
	took := time.Since(began)
	_ = os.Remove(at)
	return took
}

// untilThere waits until the server has the end of the round, and returns the seconds since
// began.
func (l *lab) untilThere(w *largeSave, began time.Time, limit time.Duration) float64 {
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		fi, err := os.Stat(filepath.Join(watchDir, l.dir, w.end))
		if w.want == nil {
			if l.settled(w, limit); err != nil {
				break
			}
		} else if err == nil && fi.Size() == int64(len(w.want)) {
			break
		}
	}
	took := time.Since(began).Seconds()
	l.settled(w, limit)
	return took
}

// settled waits until the app has no upload of this round left. Others go on beside it.
func (l *lab) settled(w *largeSave, limit time.Duration) {
	left := ""
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		left = ""
		v := viewSpool()
		for _, e := range v.Entries {
			if strings.Contains(e.Path, strings.TrimSuffix(w.name, ".mov")) && (e.State == "writing" || e.State == "ready" || e.State == "draining") {
				left = e.Path + " " + e.State + " " + e.Error
			}
		}
		if left == "" && v.Total != 0 {
			return
		}
	}
	logf("%s: not settled after %.0f s: %s", w.name, limit.Seconds(), left)
}

// judge compares the names of a round and their bytes with what is right.
func (l *lab) judge(w *largeSave) string {
	want := map[string]string{}
	if w.want != nil {
		want[w.end] = sum(w.want)
	}
	if strings.HasPrefix(w.name, "copy-") {
		want["._"+w.name] = sum(content(5, 4096))
	}
	var bad []string
	for n := 0; n < 40; n++ { // hidden files go a moment after the names
		entries, err := os.ReadDir(filepath.Join(watchDir, l.dir))
		must(err, "list the folder")
		bad = nil
		found := map[string]bool{}
		for _, e := range entries {
			name := e.Name()
			switch {
			case want[name] != "":
				found[name] = true
			case w.beside != nil && strings.HasPrefix(name, strings.TrimSuffix(w.name, path.Ext(w.name))) && strings.Contains(name, "conflict"):
				found["beside"] = true
				if n == 0 {
					want[name] = sum(w.beside)
				}
			case strings.Contains(name, strings.TrimSuffix(w.name, ".mov")): // also in a hidden name
				bad = append(bad, "also "+name)
			}
		}
		for name := range want {
			if !found[name] && !strings.Contains(name, "conflict") {
				bad = append(bad, "no "+name)
			}
		}
		if w.beside != nil && !found["beside"] {
			bad = append(bad, "no conflict copy")
		}
		if len(bad) == 0 {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	for name, s := range want {
		if got, n, err := sumFile(filepath.Join(watchDir, l.dir, name)); err != nil || got != s {
			bad = append(bad, fmt.Sprintf("%s has %d other bytes %s", name, n, errText(err)))
		}
	}
	for name := range want {
		if strings.HasPrefix(name, "._") || strings.Contains(name, "conflict") {
			_ = os.Remove(filepath.Join(mate, l.dir, name))
		}
	}
	return strings.Join(bad, ", ")
}

// caseLargeKill: -rounds kills at a random moment of a large save, the odd ones over a file
// of the server. In every second pair the mount stays, and the program goes on when the
// server is back. In the others the mount goes too: the save is set aside, or it was done.
func caseLargeKill(l *lab, r *result) {
	l.env = append([]string{fmt.Sprintf("JM_SPOOL_SIZE_MB=%d", largeRoomMB)}, l.env...) // -env goes before it
	mountWatch("--read-only")
	defer func() { _ = unix.Unmount(watchDir, unix.MNT_DETACH) }()
	size := l.mb * mib
	l.starter = newStarter()
	l.start(serverOpts{})
	bare := l.bareLink(size)
	var wrong, seen []string
	var done, aside, went int
	for i := range l.rounds {
		w := &largeSave{l: l, name: fmt.Sprintf("kill-%02d.mov", i), body: content(uint64(1000+i), size+i*4321)}
		w.want, w.end = w.body, w.name
		if i%2 == 1 {
			w.old = content(uint64(i), 5*mib+i)
			must(os.WriteFile(filepath.Join(mate, l.dir, w.name), w.old, 0o644), "a file of the server")
			l.visible(l.dir+"/"+w.name, int64(len(w.old)))
		}
		k := look(l.dir+"/"+w.name, false)
		k.allow(w.body)
		if w.old != nil {
			k.allow(w.old)
		} else {
			k.mu.Lock()
			k.ok["stat "+filepath.Join(watchDir, l.dir, w.name)+": no such file or directory"] = true
			k.mu.Unlock()
		}
		goesOn := i%4 < 2
		moment := time.Duration(rand.Int64N(int64(bare)*5/4)) + 300*time.Millisecond
		ended := make(chan error, 1)
		before := l.spoolStatus().Failed
		if goesOn {
			go func() { ended <- w.write(w.path(), w.body, false) }()
			time.Sleep(moment)
			l.killServer(2 * time.Second)
			if err := <-ended; err != nil {
				wrong = append(wrong, fmt.Sprintf("%s: the program got %v", w.name, err))
			}
			l.untilThere(w, time.Now(), 4*bare+2*time.Minute)
			if why := l.judge(w); why != "" {
				wrong = append(wrong, w.name+": "+why)
			} else {
				went++
			}
		} else {
			// The program is a process of its own: the NFS library crashes sometimes when its
			// server dies, and took the results of the case with it.
			cmd := exec.Command(os.Args[0], "stream", l.export, l.dir, w.name, fmt.Sprint(1000+i), fmt.Sprint(len(w.body)), fmt.Sprint(w.old != nil))
			cmd.Dir = "/"
			program := l.starter.start(cmd, state+"/program.log")
			time.Sleep(moment)
			unmountVol()
			_ = syscall.Kill(l.serverPid(), syscall.SIGKILL)
			<-l.exited
			_ = syscall.Kill(program, syscall.SIGKILL)
			l.server, l.pid = nil, 0
			eachProcess(func(pid, _ int, _, exe string) {
				if strings.HasPrefix(exe, binDir+"/") && pid != os.Getpid() {
					_ = syscall.Kill(pid, syscall.SIGKILL)
				}
			})
			if l.arm == "fuse" {
				l.dropFuse()
			}
			l.start(serverOpts{})
			time.Sleep(8 * time.Second)
			_ = l.drained(4*bare + 2*time.Minute)
			if why := l.judge(w); why == "" {
				done++
			} else {
				w.want = w.old
				listed := l.spoolStatus().Failed > before
				if why := l.judgeAside(w); why != "" || !listed {
					wrong = append(wrong, fmt.Sprintf("%s: %s, listed %v", w.name, why, listed))
				} else {
					aside++
				}
			}
		}
		if _, bad, what := k.end(); bad != 0 {
			seen = append(seen, w.name+": "+what)
		}
		logf("%s: killed after %.1f s; %d went on, %d were done, %d are set aside; wrong: %s", w.name, moment.Seconds(), went, done, aside, strings.Join(wrong, "; "))
		_ = os.Remove(filepath.Join(mate, l.dir, w.name))
	}
	r.set("kills", l.rounds)
	r.set("program_went_on_and_right", went)
	r.set("mount_gone_and_save_done", done)
	r.set("mount_gone_and_set_aside", aside)
	r.check("right bytes, the old file, or set aside", len(wrong) == 0, "%s", strings.Join(wrong, "; "))
	r.check("nobody sees a half file", len(seen) == 0, "%s", strings.Join(seen, "; "))
}

// judgeAside: the server has the old file at the name, or nothing. The hidden file of a
// save that is set aside stays: a part of the save is only there.
func (l *lab) judgeAside(w *largeSave) string {
	got, n, err := sumFile(filepath.Join(watchDir, l.dir, w.name))
	switch {
	case w.want == nil && os.IsNotExist(err):
		return ""
	case w.want == nil:
		return fmt.Sprintf("the server has %d bytes and must have none %s", n, errText(err))
	case err != nil || got != sum(w.want):
		return fmt.Sprintf("the server has %d bytes that are not the old file %s", n, errText(err))
	}
	return ""
}

// saveSmall saves one small file as macOS does.
func (c *nfsCalls) saveSmall(dir, name string, body []byte) error {
	in, err := c.lookup(dir)
	if err != nil {
		return err
	}
	if _, err := c.lookupIn(in, name); err != nil {
		if err := c.create(in, name); err != nil {
			return err
		}
	}
	fh, err := c.lookupIn(in, name)
	if err != nil {
		return err
	}
	t := &timedCalls{}
	return errors.Join(c.empty(fh), c.writeParts(t, fh, body, mib, 0, 1), c.commitOf(t, fh))
}

// streamLarge is the program of largekill: edlab stream EXPORT FOLDER NAME SEED BYTES OLD.
func streamLarge(args []string) error {
	if len(args) != 6 {
		return errors.New("usage: edlab stream EXPORT FOLDER NAME SEED BYTES OLD")
	}
	seed, err1 := strconv.ParseUint(args[3], 10, 64)
	size, err2 := strconv.Atoi(args[4])
	if err := errors.Join(err1, err2); err != nil {
		return err
	}
	w := &largeSave{name: args[2], body: content(seed, size)}
	if args[5] == "true" {
		w.old = []byte{}
	}
	calls := (&lab{export: args[0]}).dialNFS()
	dir, err := calls.lookup(args[1])
	if err != nil {
		return err
	}
	return calls.stream(dir, w)
}

// stream writes the save of w with NFS calls of its own, with a COMMIT after each 8 MiB.
func (c *nfsCalls) stream(dir []byte, w *largeSave) error {
	if w.old == nil {
		if err := c.create(dir, w.name); err != nil {
			return err
		}
	}
	fh, err := c.lookupIn(dir, w.name)
	if err != nil {
		return err
	}
	if w.old != nil {
		if err := c.empty(fh); err != nil {
			return err
		}
	}
	t := &timedCalls{}
	parts := (len(w.body) + mib - 1) / mib
	for at := 0; at < parts; at += 8 {
		if err := errors.Join(c.writeParts(t, fh, w.body, mib, at, min(at+8, parts)), c.commitOf(t, fh)); err != nil {
			return err
		}
	}
	return nil
}

// caseLargeCut: the link dies in the middle of a large save and stays dead for -seconds
// (600). The program gets an answer from every call, and an error after the limit of the
// app. Other programs go on. The old file stays, and the app lists the save. Then the
// program saves again.
func caseLargeCut(l *lab, r *result) {
	l.env = append([]string{fmt.Sprintf("JM_SPOOL_SIZE_MB=%d", largeRoomMB)}, l.env...) // -env goes before it
	mountWatch("--read-only")
	defer func() { _ = unix.Unmount(watchDir, unix.MNT_DETACH) }()
	dead := 600 * time.Second
	if l.seconds > 0 {
		dead = time.Duration(l.seconds) * time.Second
	}
	size := l.mb * mib
	w := &largeSave{l: l, name: "cut.mov", body: content(1001, size), old: content(1, 5*mib)}
	must(errors.Join(os.MkdirAll(filepath.Join(mate, l.dir, "beside"), 0o755), os.WriteFile(filepath.Join(mate, l.dir, w.name), w.old, 0o644)), "a file of the server")
	l.start(serverOpts{})
	l.visible(l.dir+"/"+w.name, int64(len(w.old)))
	bare := l.bareLink(size)
	time.Sleep(3 * time.Second)
	b := l.startBeside()
	calls := l.dialNFS()
	dir, err := calls.lookup(l.dir)
	must(err, "the folder")
	ended := make(chan error, 1)
	go func() { ended <- calls.stream(dir, w) }()
	time.Sleep(bare / 2)
	l.link(false)
	cut := time.Now()
	var answer error
	select {
	case answer = <-ended:
	case <-time.After(dead):
		answer = errors.New("none")
	}
	heard := time.Since(cut)
	logf("the program heard %v after %.0f s", answer, heard.Seconds())
	time.Sleep(time.Until(cut.Add(dead)))
	l.link(true)
	if heard >= dead {
		answer = <-ended
	}
	b.end(r, 10)
	r.set("seconds_until_the_error", round1(heard.Seconds()))
	short := dead < 150*time.Second
	if short {
		r.check("the program goes on after a short cut", answer == nil, "%v", answer)
	} else {
		r.check("the program hears of it", answer != nil && strings.Contains(answer.Error(), "28") && heard < 4*time.Minute, "%v after %.0f s", answer, heard.Seconds())
	}
	_ = l.drained(4*bare + 2*time.Minute)
	w.want, w.end = w.body, w.name
	if !short {
		listed := ""
		for end := time.Now().Add(time.Minute); time.Now().Before(end) && listed == ""; time.Sleep(time.Second) {
			for _, e := range viewSpool().Entries {
				if e.State == "failed" && strings.HasSuffix(e.Path, w.name) {
					listed = e.Error
				}
			}
		}
		r.set("the_app_says", listed)
		r.check("the app says what is safe", strings.Contains(listed, "are safe"), "%q", listed)
		w.want = w.old
		r.check("the old file stays", l.judgeAside(w) == "", "%s", l.judgeAside(w))
		w.want = w.body
		must(w.write(w.path(), w.body, false), "save again")
		l.untilThere(w, time.Now(), 4*bare+2*time.Minute)
	}
	got, n, err := sumFile(filepath.Join(watchDir, l.dir, w.name))
	r.check("the save at the end is right", err == nil && got == sum(w.body), "%d bytes %s", n, errText(err))
}
