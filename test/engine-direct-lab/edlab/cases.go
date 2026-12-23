//go:build linux

package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

const clipSeed = 1

// fixture writes, as the teammate, what every case reads.
func fixture() (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%v", p)
		}
	}()
	mountMate()
	root := mate + "/fixture"
	must(os.MkdirAll(root+"/many", 0o755), "fixture")
	var wg sync.WaitGroup
	var next atomic.Int64
	var failed atomic.Pointer[error]
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= bigFolder {
					return
				}
				if err := os.WriteFile(fmt.Sprintf("%s/many/file-%04d.xmp", root, i), content(uint64(1000+i), 512), 0o644); err != nil {
					failed.Store(&err)
					return
				}
			}
		}()
	}
	f, err := os.Create(root + "/clip.bin")
	must(err, "fixture clip")
	buf := make([]byte, mib)
	for n := 0; n < clipMiB; n++ {
		fill(buf, clipSeed, uint64(n))
		_, err = f.Write(buf)
		must(err, "fixture clip")
	}
	must(f.Close(), "fixture clip")
	wg.Wait()
	if e := failed.Load(); e != nil {
		return *e
	}
	return os.WriteFile(root+"/ready.txt", []byte("ready\n"), 0o644)
}

func (l *lab) timed(def int) time.Duration {
	if l.seconds > 0 {
		def = l.seconds
	}
	return time.Duration(def) * time.Second
}

// caseRewrite: change files that are already on the volume, and one new file
// with a pause of 60 s between two writes (an export that stops to think).
func caseRewrite(l *lab, r *result) {
	old := map[string]int{"over.bin": 4 * mib, "append.log": 64 << 10, "zero.txt": 64 << 10}
	for name, size := range old {
		must(os.WriteFile(filepath.Join(mate, l.dir, name), content(2, size), 0o644), "old file")
	}
	l.start(serverOpts{})
	for name, size := range old {
		l.visible(l.dir+"/"+name, int64(size))
	}
	dir := filepath.Join(vol, l.dir)
	want := expected{}
	step := func(name string, body []byte, f func() error) {
		err := l.rec.do(name, f)
		r.check(name, err == nil, "%v", errText(err))
		want.set(l.dir+"/"+strings.Fields(name)[len(strings.Fields(name))-1], sum(body))
	}
	var wg sync.WaitGroup
	pause := l.timed(60)
	var pauseErr error
	a, b := content(5, 8*mib), content(6, 8*mib)
	wg.Add(1)
	go func() {
		defer wg.Done()
		pauseErr = l.rec.do("write with a pause", func() error {
			f, err := os.Create(dir + "/paused.mov")
			if err != nil {
				return err
			}
			if _, err = f.Write(a); err == nil {
				err = f.Sync()
			}
			l.rec.pauseClock(pause)
			if err == nil {
				if _, err = f.Write(b); err == nil {
					err = f.Sync()
				}
			}
			return errors.Join(err, f.Close())
		})
	}()

	over := content(3, 6*mib)
	step("copy over over.bin", over, func() error {
		f, err := os.OpenFile(dir+"/over.bin", os.O_WRONLY|os.O_TRUNC, 0)
		if err != nil {
			return err
		}
		_, err = f.Write(over)
		return errors.Join(err, f.Close())
	})
	tail := content(4, 10_000)
	step("append to append.log", append(content(2, 64<<10), tail...), func() error {
		f, err := os.OpenFile(dir+"/append.log", os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return err
		}
		_, err = f.Write(tail)
		return errors.Join(err, f.Close())
	})
	step("truncate to 0 zero.txt", nil, func() error { return os.Truncate(dir+"/zero.txt", 0) })
	wg.Wait()
	r.check(fmt.Sprintf("write with a %.0f s pause", pause.Seconds()), pauseErr == nil, "%v", errText(pauseErr))
	want.set(l.dir+"/paused.mov", sum(append(a, b...)))
	if l.broken {
		l.spoil(l.dir + "/over.bin")
	}
	l.compare(r, "equal SHA-256 on the server", want)
	l.rec.report(r)
}

func errText(err error) string {
	if err == nil {
		return "ok"
	}
	return err.Error()
}

// pauseClock sleeps inside a call without counting as a slow call.
func (r *recorder) pauseClock(d time.Duration) {
	time.Sleep(d)
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, f := range r.inFlight {
		if f.what == "write with a pause" {
			f.since = f.since.Add(d)
			r.inFlight[id] = f
		}
	}
}

// caseKill: kill -9 the engine every 30 s while one application reads a clip,
// one copies files in and one saves projects.
func caseKill(l *lab, r *result) {
	length, copySize, copies := l.timed(60), 64*mib, 1000
	if l.long {
		length = l.timed(600)
	}
	if l.profile != "lan" {
		copySize, copies = 16*mib, 1 // the uplink carries no more in a minute
	}
	want := expected{}
	if l.broken { // on the server before the kills, which may keep a copy from getting there
		l.planted = l.dir + "/planted.bin"
		must(os.WriteFile(filepath.Join(mate, l.planted), content(9, mib), 0o644), "file to spoil")
		want.set(l.planted, sum(content(9, mib)))
	}
	l.start(serverOpts{})
	dir := filepath.Join(vol, l.dir)
	var mu sync.Mutex
	begin := time.Now()
	end := begin.Add(length)
	var wg sync.WaitGroup
	var read int64
	var wrong, copied int
	wg.Add(3)
	go func() { defer wg.Done(); read, wrong = l.play(end, 0) }()
	go func() {
		defer wg.Done()
		for i := 0; i < copies && time.Now().Before(end); i++ {
			rel := fmt.Sprintf("%s/copy-%03d.mov", l.dir, i)
			if l.copyIn(filepath.Join(vol, rel), uint64(100+i), copySize) == nil {
				copied++
				mu.Lock()
				want.set(rel, sum(content(uint64(100+i), copySize)))
				mu.Unlock()
			}
			time.Sleep(2 * time.Second)
		}
	}()
	projects := 10
	if l.files > 0 {
		projects = l.files
	}
	saves := l.saver(&wg, dir, 100, length/100, projects, want, &mu)
	kills := 0
	for at := 10 * time.Second; at < length; at += 30 * time.Second {
		time.Sleep(time.Until(begin.Add(at)))
		if pid := l.engine(); pid != 0 && syscall.Kill(pid, syscall.SIGKILL) == nil {
			kills++
			logf("killed the engine (pid %d)", pid)
		}
	}
	l.waitFor(&wg, end)
	r.set("kills", kills)
	r.set("read_mib", read/mib)
	r.set("copies", copied)
	r.set("saves", saves.Load())
	planned, note := int((length-10*time.Second+30*time.Second-1)/(30*time.Second)), ""
	if l.arm == "fuse" {
		note = "; the app can mount again after a kill only on macOS"
	}
	r.check("the engine was killed", kills == planned, "%d of %d kills%s", kills, planned, note)
	r.check("100 saves done", saves.Load() == 100, "%d of 100", saves.Load())
	if l.long && l.profile == "lan" {
		r.check("20 GB read", read >= 20_000_000_000, "%.1f GB", float64(read)/1e9)
	}
	l.rec.noErrors(r)
	l.rec.noHang(r)
	r.check("the clip read right", wrong == 0 && read > 0, "%d MiB read, %d MiB wrong", read/mib, wrong)
	mu.Lock()
	defer mu.Unlock()
	if l.broken {
		l.spoil(l.planted)
	}
	l.compare(r, "equal checksums on the server", want)
	l.rec.report(r)
}

func firstKey(e expected) string {
	keys := make([]string, 0, len(e))
	for k := range e {
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		fail("nothing was saved, so there is nothing to spoil")
	}
	sort.Strings(keys)
	return keys[0]
}

// saver saves n times, one save every gap, over `files` project files in turn.
// It counts good saves and keeps what each file must hold.
func (l *lab) saver(wg *sync.WaitGroup, dir string, n int, gap time.Duration, files int, want expected, mu *sync.Mutex) *atomic.Int64 {
	var good atomic.Int64
	wg.Add(1)
	rel := strings.TrimPrefix(dir, vol+"/")
	begin := time.Now()
	go func() {
		defer wg.Done()
		for i := 0; i < n; i++ {
			time.Sleep(time.Until(begin.Add(time.Duration(i) * gap)))
			name := fmt.Sprintf("%s/project-%02d.prproj", rel, i%files)
			body := content(uint64(10_000+i), 64<<10)
			err := l.save(filepath.Join(vol, name), body)
			mu.Lock()
			if err == nil {
				good.Add(1)
				want.set(name, sum(body))
			} else if _, saved := want[name]; saved {
				want.or(name, sum(body))
			}
			mu.Unlock()
		}
	}()
	return &good
}

// caseBusy: list a folder of 5,000 files in a loop, save 200 times and read a
// clip, all at once; then count the engine's open file handles.
func caseBusy(l *lab, r *result) {
	saves, savers := 200, 4
	if l.profile != "lan" && !l.long {
		saves = 48
	}
	files := saves
	if l.files > 0 {
		files = min(l.files, saves)
	}
	project := func(i int) string { return fmt.Sprintf("%s/project-%03d.prproj", l.dir, i) }
	parallel(16, files, func(i int) {
		must(os.WriteFile(filepath.Join(mate, project(i)), content(uint64(30_000+i), 64<<10), 0o644), "old project")
	})
	l.start(serverOpts{})
	l.visible(project(files-1), 64<<10)
	time.Sleep(2 * time.Second)
	before, pooledBefore, err := l.openHandles()
	must(err, "handle count")
	want := expected{}
	var mu sync.Mutex
	var wg, savesDone sync.WaitGroup
	var next, good, lists, short atomic.Int64
	stop, giveUp := make(chan struct{}), time.Now().Add(l.timed(180))
	for w := 0; w < savers; w++ {
		savesDone.Add(1)
		go func() {
			defer savesDone.Done()
			for i := int(next.Add(1)) - 1; i < saves && time.Now().Before(giveUp); i = int(next.Add(1)) - 1 {
				body := content(uint64(20_000+i), 64<<10)
				name := project(i % files)
				err := l.save(filepath.Join(vol, name), body)
				mu.Lock()
				if err == nil {
					good.Add(1)
				}
				if files < saves { // savers overlap: any version may be the last
					want.or(name, sum(body))
				} else if err == nil {
					want.set(name, sum(body))
				}
				mu.Unlock()
			}
		}()
	}
	wg.Add(2)
	go func() {
		defer wg.Done()
		for running(stop) {
			if n, err := l.list(vol + "/fixture/many"); err == nil {
				if lists.Add(1); n != bigFolder {
					short.Add(1)
				}
			}
		}
	}()
	var read int64
	var wrong int
	go func() {
		defer wg.Done()
		for running(stop) {
			n, w := l.play(time.Now().Add(time.Second), 100*time.Millisecond)
			read, wrong = read+n, wrong+w
		}
	}()
	begin := time.Now()
	l.waitFor(&savesDone, giveUp)
	r.set("saving_s", round(time.Since(begin).Seconds()))
	time.Sleep(3 * time.Second)
	close(stop)
	l.waitFor(&wg, time.Now())
	r.set("saves", good.Load())
	r.set("lists", lists.Load())
	r.set("read_mib", read/mib)
	r.check(fmt.Sprintf("%d saves done", saves), good.Load() == int64(saves), "%d of %d", good.Load(), saves)
	r.check("every list was whole", lists.Load() > 0 && short.Load() == 0, "%d lists, %d with another count than %d", lists.Load(), short.Load(), bigFolder)
	l.rec.noErrors(r)
	l.rec.noHang(r)
	r.check("the clip read right", wrong == 0 && read > 0, "%d MiB read, %d MiB wrong", read/mib, wrong)
	_ = l.drained(l.drainLimit())
	if l.broken {
		l.leakHandle()
	}
	// A handle the server's pool still holds is not lost: it closes when idle.
	// Whatever the engine holds beyond the pool, and beyond the start, is.
	leaked, engine, pooled := 0, 0, 0
	for i := 0; i < 20; i++ {
		engine, pooled, err = l.openHandles()
		must(err, "handle count")
		if leaked = (engine - pooled) - (before - pooledBefore); leaked <= 0 {
			break
		}
		time.Sleep(time.Second)
	}
	r.set("leaked_handles", max(leaked, 0))
	r.check("no leaked handles", leaked <= 0, "start %d (pool %d), end %d (pool %d): %d lost", before, pooledBefore, engine, pooled, max(leaked, 0))
	l.compare(r, "every save on the server", want)
	l.rec.report(r)
	if l.again {
		unmountVol()
		l.stop()
		cleanProcesses()
		func() {
			defer func() {
				if p := recover(); p != nil {
					r.check("the server starts again", false, "%v", p)
				}
			}()
			l.start(serverOpts{})
			r.check("the server starts again", true, "")
		}()
	}
}

func running(stop chan struct{}) bool {
	select {
	case <-stop:
		return false
	default:
		return true
	}
}

// leakHandle opens a file in the engine and forgets it (the planted fault).
func (l *lab) leakHandle() {
	if l.arm == "direct" {
		st, err := os.Stat(mate + "/fixture/ready.txt")
		must(err, "plant a leak")
		body := fmt.Sprintf(`{"inode":%d}`, st.Sys().(*syscall.Stat_t).Ino)
		_, err = l.helperCall(wire.ClassRead, wire.OpOpen, []byte(body))
		must(err, "plant a leak")
		return
	}
	mounts := fuseMounts()
	if len(mounts) == 0 {
		fail("plant a leak: the server has no FUSE mount")
	}
	f, err := os.Open(mounts[0] + "/fixture/ready.txt")
	must(err, "plant a leak")
	leaks = append(leaks, f)
}

var leaks []*os.File // kept open until the process ends

// caseReplace: a teammate replaces a file (a new file renamed over it, trash
// on); this client opens it at once. The first answer must be the new bytes.
func caseReplace(l *lab, r *result) {
	const n = 100
	name := func(i int) string { return fmt.Sprintf("%s/take-%03d.prproj", l.dir, i) }
	parallel(16, n, func(i int) {
		must(os.WriteFile(filepath.Join(mate, name(i)), content(uint64(i), 32<<10), 0o644), "old version")
	})
	l.launch(serverOpts{})
	// No name or attribute caching in the kernel, so each try asks the server.
	l.mount("lookupcache=none", "noac")
	parallel(16, n, func(i int) { l.visible(name(i), 32<<10) })
	for i := 0; i < n; i += 2 { // half of the files are open in the server already
		_ = l.rec.do("first read", func() error { _, err := readUncached(filepath.Join(vol, name(i))); return err })
	}
	const planted = 1 // a file that was not open before
	var fresh, old, bad atomic.Int64
	var caught atomic.Bool
	var mu sync.Mutex
	var late []float64
	never := 0
	parallel(12, n, func(i int) {
		v2 := content(uint64(500+i), 32<<10)
		if l.broken && i == planted {
			v2 = content(uint64(i), 32<<10) // the planted fault: nothing new to see
		}
		tmp := filepath.Join(mate, name(i)+".tmp")
		must(errors.Join(os.WriteFile(tmp, v2, 0o644), os.Rename(tmp, filepath.Join(mate, name(i)))), "teammate's save")
		time.Sleep(l.settle)
		saved := time.Now()
		v2 = content(uint64(500+i), 32<<10)
		var got []byte
		err := l.rec.do("read a teammate's save", func() (err error) { got, err = readUncached(filepath.Join(vol, name(i))); return })
		switch {
		case err != nil:
			bad.Add(1)
		case bytes.Equal(got, v2):
			fresh.Add(1)
			return
		default:
			old.Add(1)
			if l.broken && i == planted {
				caught.Store(true)
			}
		}
		for time.Since(saved) < 15*time.Second {
			if got, err = readUncached(filepath.Join(vol, name(i))); err == nil && bytes.Equal(got, v2) {
				logf("take-%03d: new after %.2f s", i, time.Since(saved).Seconds())
				mu.Lock()
				late = append(late, time.Since(saved).Seconds())
				mu.Unlock()
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		logf("take-%03d: not new after 15 s: %v", i, errText(err))
		mu.Lock()
		never++
		mu.Unlock()
	})
	sort.Float64s(late)
	r.set("new", fresh.Load())
	r.set("old", old.Load())
	r.set("read_errors", bad.Load())
	r.set("not_new_after_15s", never)
	if l.broken {
		r.set("planted_fault_caught", caught.Load())
	}
	if len(late) > 0 {
		r.set("late_median_s", round(late[len(late)/2]))
		r.set("late_max_s", round(late[len(late)-1]))
	}
	r.check("new bytes, never old, 100 of 100", fresh.Load() == n, "%d new, %d old, %d I/O errors", fresh.Load(), old.Load(), bad.Load())
	l.rec.report(r)
}

func parallel(workers, n int, f func(int)) {
	var wg sync.WaitGroup
	var next atomic.Int64
	var failure atomic.Pointer[labFailure]
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if p := recover(); p != nil {
					if f, ok := p.(labFailure); ok {
						failure.Store(&f)
						return
					}
					panic(p)
				}
			}()
			for i := int(next.Add(1)) - 1; i < n; i = int(next.Add(1)) - 1 {
				f(i)
			}
		}()
	}
	wg.Wait()
	if f := failure.Load(); f != nil {
		panic(*f)
	}
}

// caseRename: rename files in a folder eight levels deep, in 5 runs. The table
// (summary) compares the arms: direct may take 1.5 times the fuse time.
func caseRename(l *lab, r *result) {
	const runs = 5
	each := 100
	if !l.long {
		each = 6
	}
	deep := l.dir + "/1/2/3/4/5/6/7/8"
	must(os.MkdirAll(filepath.Join(mate, deep), 0o755), "deep folder")
	parallel(16, runs*each, func(i int) {
		must(os.WriteFile(fmt.Sprintf("%s/%s/a-%03d", mate, deep, i), []byte("x"), 0o644), "file to rename")
	})
	l.start(serverOpts{})
	parallel(16, runs*each, func(i int) { l.visible(fmt.Sprintf("%s/a-%03d", deep, i), 1) })
	var per []float64
	for run := 0; run < runs; run++ {
		begin := time.Now()
		for i := run * each; i < (run+1)*each; i++ {
			from, to := fmt.Sprintf("%s/%s/a-%03d", vol, deep, i), fmt.Sprintf("%s/%s/b-%03d", vol, deep, i)
			_ = l.rec.do("rename", func() error {
				if l.broken {
					time.Sleep(3 * time.Second) // the planted fault: a slow server
				}
				return os.Rename(from, to)
			})
		}
		per = append(per, round(time.Since(begin).Seconds()/float64(each)))
	}
	sorted := append([]float64(nil), per...)
	sort.Float64s(sorted)
	r.set("renames_per_run", each)
	r.set("s_per_rename_runs", per)
	r.set("s_per_rename", sorted[len(sorted)/2])
	l.rec.noErrors(r)
	time.Sleep(1500 * time.Millisecond)
	entries, err := os.ReadDir(filepath.Join(mate, deep))
	moved := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "b-") {
			moved++
		}
	}
	r.check("every file has its new name on the server", err == nil && moved == runs*each, "%d of %d", moved, runs*each)
	l.rec.report(r)
}

// caseSpool: copy one file that is larger than the local write buffer.
func caseSpool(l *lab, r *result) {
	const size = 1536 * mib
	l.uploads = 5 * time.Minute
	l.start(serverOpts{spoolGB: l.spoolGB})
	rel := l.dir + "/large.mov"
	begin := time.Now()
	ended := make(chan error, 1)
	go func() { ended <- l.copyIn(filepath.Join(vol, rel), 7, size) }()
	var err error
	for waiting := true; waiting; {
		select {
		case err = <-ended:
			waiting = false
		case <-time.After(time.Second):
			if d, _ := l.rec.longest(); d > l.hangLimit {
				err, waiting = errors.New("the copy stopped moving"), false
			}
		}
	}
	r.set("copy_s", round(time.Since(begin).Seconds()))
	r.check("the copy ended without an error", err == nil, "%s", errText(err))
	l.rec.noHang(r)
	if l.broken && err == nil {
		l.spoil(rel)
	}
	h := newHash()
	buf := make([]byte, mib)
	for n := 0; n < size/mib; n++ {
		fill(buf, 7, uint64(n))
		h.Write(buf)
	}
	if err == nil {
		l.compare(r, "equal SHA-256 on the server", expected{rel: {hexSum(h)}})
	}
	l.rec.report(r)
}

// disturbed runs a reader, a saver (one save a second) and a lister for the
// given time, and calls disturb once they run. It ends with the byte check.
func (l *lab) disturbed(r *result, length time.Duration, disturb func()) {
	l.start(serverOpts{})
	want := expected{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	end := time.Now().Add(length)
	var read int64
	var wrong int
	wg.Add(2)
	go func() { defer wg.Done(); read, wrong = l.play(end, 100*time.Millisecond) }()
	go func() {
		defer wg.Done()
		for time.Now().Before(end) {
			_, _ = l.list(filepath.Join(vol, l.dir))
			time.Sleep(time.Second)
		}
	}()
	n := int(length / time.Second)
	saves := l.saver(&wg, filepath.Join(vol, l.dir), n, time.Second, n, want, &mu)
	time.Sleep(5 * time.Second)
	disturb()
	l.waitFor(&wg, end)
	r.set("saves", saves.Load())
	r.set("saves_asked", n)
	r.set("read_mib", read/mib)
	r.check("the clip read right", wrong == 0, "%d MiB read, %d MiB wrong", read/mib, wrong)
	mu.Lock()
	defer mu.Unlock()
	if l.broken {
		l.planted = l.savedFile(want)
		must(os.Remove(filepath.Join(mate, l.planted)), "plant a fault")
	}
	l.rec.noHang(r)
	l.compare(r, "no lost save", want)
	l.rec.report(r)
}

// savedFile is a save that has reached the server.
func (l *lab) savedFile(want expected) string {
	_ = l.drained(l.drainLimit())
	return firstKey(want)
}

// caseFreeze: the engine stops answering (SIGSTOP) and stays that way until the
// app replaces it, or for 60 s.
func caseFreeze(l *lab, r *result) {
	l.disturbed(r, l.timed(45), func() {
		pid := l.engine()
		if pid == 0 {
			fail("no engine to freeze")
		}
		_ = syscall.Kill(pid, syscall.SIGSTOP)
		begin := time.Now()
		// Only a signal test here. While the FUSE mount is frozen, reading any
		// file of the server under /proc can block for as long (ps does, too).
		for time.Since(begin) < 60*time.Second && syscall.Kill(pid, 0) == nil {
			time.Sleep(100 * time.Millisecond)
		}
		replaced := syscall.Kill(pid, syscall.SIGCONT) != nil
		r.set("frozen_s", round(time.Since(begin).Seconds()))
		r.set("app_replaced_it", replaced)
	})
}

// caseLinkDown: no packet passes for 60 s.
func caseLinkDown(l *lab, r *result) {
	l.disturbed(r, l.timed(80), func() {
		l.link(false)
		time.Sleep(60 * time.Second)
		l.link(true)
	})
}

// caseRestart: quit right after 30 saves, start again, and find them all.
func caseRestart(l *lab, r *result) {
	l.start(serverOpts{})
	want := expected{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	saves := l.saver(&wg, filepath.Join(vol, l.dir), 30, 50*time.Millisecond, 30, want, &mu)
	wg.Wait()
	r.check("30 saves done", saves.Load() == 30, "%d of 30", saves.Load())
	unmountVol()
	r.set("not_uploaded_at_quit", l.spoolStatus().Files)
	begin := time.Now()
	clean := l.stop()
	r.set("quit_s", round(time.Since(begin).Seconds()))
	r.check("the server stopped by itself", clean, "within 60 s: %v", clean)
	if l.broken {
		_ = os.RemoveAll(state + "/spool") // the planted fault: what was not uploaded is gone
		must(os.RemoveAll(filepath.Join(mate, l.dir)), "plant a fault")
		l.planted = firstKey(want)
	}
	cleanProcesses()
	begin = time.Now()
	if l.then != "" {
		r.set("then", l.then)
	}
	l.start(serverOpts{engine: l.then})
	took := time.Since(begin)
	r.set("start_s", round(took.Seconds()))
	r.set("reads_failed_at_start", l.early)
	r.check("serving again", took <= l.hangLimit, "%.1f s, limit %.0f s", took.Seconds(), l.hangLimit.Seconds())
	for rel, ok := range want {
		var got []byte
		_ = l.rec.do("read back "+rel, func() (err error) { got, err = readUncached(filepath.Join(vol, rel)); return })
		if !contains(ok, sum(got)) {
			r.check("saves read back after the start", false, "%s", rel)
			break
		}
	}
	l.rec.noErrors(r)
	l.rec.noHang(r)
	l.compare(r, "no lost save", want)
	l.rec.report(r)
}
