//go:build linux

package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

// caseOpenProject: an editor opens a project. The program opens -files (500)
// small files at the same moment: waveforms, previews, project parts. All of
// them are in this machine's cache. A READ that is told "try later" costs the
// program about 5 s, so none may be.
//
// Rounds: right after a start of the app; after a teammate has put a file beside
// them and saved the project; after this machine has done so; 35 s later, when
// the lists of blocks are old; and one file after the other. Then four clips play
// while 200 of the files are opened at once.
func caseOpenProject(l *lab, r *result) {
	n := l.files
	if n == 0 {
		n = 500
	}
	const clips = 4
	clipSize := 64 * mib
	if l.profile != "lan" {
		clipSize = 16 * mib
	}
	sizes := []int{6 << 10, 40_000, 150_000}
	dir := l.dir + "/peaks"
	must(os.MkdirAll(filepath.Join(mate, dir), 0o755), "folder")
	name := func(i int) string { return fmt.Sprintf("%s/f-%04d.pek", dir, i) }
	want := make([][]byte, n)
	each(n, 64, func(i int) {
		want[i] = content(uint64(50_000+i), sizes[i%len(sizes)])
		must(os.WriteFile(filepath.Join(mate, name(i)), want[i], 0o644), "a small file")
	})
	// The clips are in a folder of their own: a save of the project says nothing
	// about their paths.
	must(os.MkdirAll(filepath.Join(mate, l.dir+"-clips"), 0o755), "folder")
	clip := func(i int) string { return fmt.Sprintf("%s-clips/clip-%d.mov", l.dir, i) }
	for i := range clips {
		must(os.WriteFile(filepath.Join(mate, clip(i)), content(uint64(60_000+i), clipSize), 0o644), "a clip")
	}
	l.start(serverOpts{})
	l.visible(name(n-1), int64(len(want[n-1])))
	l.visible(clip(clips-1), int64(clipSize))
	fill := func() { // everything into the cache, without haste
		each(n, 16, func(i int) { _, _ = os.ReadFile(filepath.Join(vol, name(i))) })
		for i := range clips {
			_, _, err := sumFile(filepath.Join(vol, clip(i)))
			must(err, "fill the cache")
		}
	}
	fill()
	time.Sleep(3 * time.Second) // juicefs writes its cache behind the reads
	fill()

	open := func(round string, count, atOnce int) {
		before := refused()
		began := time.Now()
		var wrong atomic.Int64
		took := make([]time.Duration, count)
		each(count, atOnce, func(i int) {
			start := time.Now()
			got, err := readDirect(filepath.Join(vol, name(i)), len(want[i]))
			took[i] = time.Since(start)
			if err != nil || !bytes.Equal(got, want[i]) {
				wrong.Add(1)
				logf("%s: %s: %d bytes, %v", round, name(i), len(got), err)
			}
		})
		all := time.Since(began)
		later := refused() - before
		slices.Sort(took)
		logf("RESULT %s: %d files, %d at once: all after %.3f s, median %.4f s, longest %.3f s, %d told try later, %d wrong", round, count, atOnce,
			all.Seconds(), took[count/2].Seconds(), took[count-1].Seconds(), later, wrong.Load())
		r.set(round+"_all_s", round3(all))
		r.set(round+"_median_ms", round3(took[count/2]*1000))
		r.set(round+"_try_later", later)
		r.check(round+": no READ is told try later", later == 0, "%d", later)
		r.check(round+": the right bytes", wrong.Load() == 0, "%d wrong", wrong.Load())
	}
	settle := func(rel string) { // this Mac has seen the new file, so the folder has a new date
		if _, err := os.Stat(filepath.Join(vol, rel)); err != nil {
			for end := time.Now().Add(60 * time.Second); err != nil && time.Now().Before(end); _, err = os.Stat(filepath.Join(vol, rel)) {
				time.Sleep(200 * time.Millisecond)
			}
			must(err, "the new file on this Mac")
		}
		_, _ = os.ReadDir(filepath.Join(vol, l.dir))
		time.Sleep(2 * time.Second)
	}

	l.stop()
	unmountVol()
	l.linkLater()
	l.start(serverOpts{})
	time.Sleep(3 * time.Second)
	open("after_start", n, n)

	// A new file in the folder, then the project itself is saved above it. This
	// machine reads the list above again and sees the folder's new date: the path
	// of each file in it must be proven again.
	beside := func(i int) string { return fmt.Sprintf("%s/new-%d.pek", dir, i) }
	above := func(i int) string { return fmt.Sprintf("%s/project-%d.prproj", l.dir, i) }
	uploaded := func(rel string) {
		for end := time.Now().Add(60 * time.Second); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
			if b, err := os.ReadFile(filepath.Join(mate, rel)); err == nil && len(b) > 0 {
				return
			}
		}
		fail("%s is not on the server", rel)
	}
	saved := func(root string, i int, what string) {
		must(os.WriteFile(filepath.Join(root, beside(i)), []byte(what), 0o644), "a file beside")
		uploaded(beside(i))
		settle(beside(i))
		must(os.WriteFile(filepath.Join(root, above(i)), []byte(what), 0o644), "the project")
		uploaded(above(i))
		settle(above(i))
	}
	for i, count := range []int{min(64, n), n} {
		saved(mate, i, "theirs")
		open(fmt.Sprintf("teammate_saved_%d", count), count, count)
	}
	saved(vol, 2, "ours")
	open("this_mac_saved", n, n)

	time.Sleep(31 * time.Second)
	open("old_lists", n, n)

	saved(mate, 3, "theirs")
	open("one_by_one", min(200, n), 1)

	// Four clips play, 8 READs of 1 MiB under way for each, 40 a second.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var longest, quiet, reads, busy atomic.Int64
	for i := range clips * 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f, err := os.OpenFile(filepath.Join(vol, clip(i%clips)), os.O_RDONLY|syscall.O_DIRECT, 0)
			must(err, "open a clip")
			defer f.Close()
			buf := aligned(mib)
			for at := i / clips; ; at = (at + 8) % (clipSize / mib) {
				select {
				case <-stop:
					return
				case <-time.After(200 * time.Millisecond):
				}
				start := time.Now()
				if _, err := f.ReadAt(buf, int64(at)*mib); err != nil {
					logf("a clip: %v", err)
				}
				took := int64(time.Since(start))
				reads.Add(1)
				which := &quiet
				if busy.Load() != 0 {
					which = &longest
				}
				for old := which.Load(); took > old && !which.CompareAndSwap(old, took); old = which.Load() {
				}
			}
		}()
	}
	time.Sleep(5 * time.Second)
	saved(mate, 4, "theirs")
	busy.Store(1)
	open("beside_four_clips", min(200, n), min(200, n))
	time.Sleep(time.Second)
	close(stop)
	wg.Wait()
	r.set("clip_reads", reads.Load())
	r.set("clip_longest_read_before_s", round3(time.Duration(quiet.Load())))
	r.set("clip_longest_read_beside_s", round3(time.Duration(longest.Load())))
	logf("RESULT clips: %d READs, longest %.3f s before and %.3f s beside the 200 files", reads.Load(), time.Duration(quiet.Load()).Seconds(), time.Duration(longest.Load()).Seconds())
	r.check("no clip waits", time.Duration(longest.Load()) <= 200*time.Millisecond, "%.3f s", time.Duration(longest.Load()).Seconds())
}

// caseOpenCold: a program opens -files (300) small files at the same moment that
// this machine has never read. They come from the server, so they take their
// time, but none may end in an error.
func caseOpenCold(l *lab, r *result) {
	n := l.files
	if n == 0 {
		n = 300
	}
	name := func(i int) string { return fmt.Sprintf("%s/cold-%04d.pek", l.dir, i) }
	const size = 40_000
	each(n, 64, func(i int) {
		must(os.WriteFile(filepath.Join(mate, name(i)), content(uint64(70_000+i), size), 0o644), "a small file")
	})
	l.linkLater()
	l.start(serverOpts{})
	l.visible(name(n-1), size)
	before, began := refused(), time.Now()
	var wrong atomic.Int64
	var first atomic.Pointer[string]
	each(n, n, func(i int) {
		got, err := readDirect(filepath.Join(vol, name(i)), size)
		if err != nil || !bytes.Equal(got, content(uint64(70_000+i), size)) {
			wrong.Add(1)
			why := fmt.Sprintf("%s: %d bytes, %v", name(i), len(got), err)
			first.CompareAndSwap(nil, &why)
		}
	})
	r.set("all_s", round3(time.Since(began)))
	r.set("try_later", refused()-before)
	r.set("wrong", wrong.Load())
	why := ""
	if w := first.Load(); w != nil {
		why = *w
	}
	logf("RESULT %d cold files at once: all after %.3f s, %d told try later, %d failed (%s)", n, time.Since(began).Seconds(), refused()-before, wrong.Load(), why)
	r.check("no file fails", wrong.Load() == 0, "%d of %d: %s", wrong.Load(), n, why)
}

// linkLater waits, with -link-later, until somebody has changed the link: the
// files of the case were made on a near one.
func (l *lab) linkLater() {
	const changed = "/var/ed-link-changed"
	if !l.later {
		return
	}
	_ = os.Remove(changed)
	logf("READY: change the link, then make %s", changed)
	for end := time.Now().Add(5 * time.Minute); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		if _, err := os.Stat(changed); err == nil {
			return
		}
	}
	fail("nobody changed the link")
}

func round3(d time.Duration) float64 { return round(d.Seconds()) }

// each runs do for 0 to n-1, width at a time.
func each(n, width int, do func(i int)) {
	var wg sync.WaitGroup
	var next atomic.Int64
	begin := make(chan struct{})
	for range min(width, n) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-begin
			for i := int(next.Add(1)) - 1; i < n; i = int(next.Add(1)) - 1 {
				do(i)
			}
		}()
	}
	close(begin)
	wg.Wait()
}

func aligned(size int) []byte {
	b := make([]byte, size+4096)
	skip := int(4096-uintptr(unsafe.Pointer(&b[0]))%4096) % 4096
	return b[skip : skip+size]
}

// readDirect reads a small file as a program does that opens it for the first
// time: one READ that goes over the end of the file. O_DIRECT leaves out what the
// kernel still knows.
func readDirect(path string, size int) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECT, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := aligned((size/4096 + 1) * 4096)
	n, err := f.ReadAt(buf, 0)
	if n == size {
		err = nil
	}
	return buf[:n], err
}
