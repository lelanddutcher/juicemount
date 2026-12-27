//go:build linux

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// caseFarMove: a laptop leaves the office. The app runs all the time. It opens a folder
// of -files (500) small files on the near link; then the link becomes slow, and -pause
// later a program asks for a folder that this machine has never read, 1 s after that for
// 200 files that are on this machine's disk, and then for a second new folder. Beside all
// of it somebody looks at one file each half second. Run it with -link-later.
//
//	near     the folder in the office
//	first    the first new folder, the first thing on the slow link
//	local    the 200 files
//	second   the next new folder, at once after the first
//	third    one more, -pause after the second; the link does not change any more
//	fourth   one more, -pause after the third
//	look     the longest look at the one file
func caseFarMove(l *lab, r *result) {
	n := l.files
	if n == 0 {
		n = 500
	}
	const local = 200
	sets := []string{"near", "first", "second", "third", "fourth"}
	size := func(i int) int { return 4000 + i*7919%146_001 }
	file := func(set string, i int) string { return fmt.Sprintf("%s/%s/f-%04d.pek", l.dir, set, i) }
	want := func(set string, i int) []byte {
		return content(uint64(700_000+10_000*slices.Index(sets, set)+i), size(i))
	}
	localFile := func(i int) string { return fmt.Sprintf("%s/local/p-%04d.pek", l.dir, i) }
	localWant := func(i int) []byte { return content(uint64(690_000+i), 40_000) }
	for _, set := range append([]string{"local"}, sets...) {
		must(os.MkdirAll(filepath.Join(mate, l.dir, set), 0o755), "folder")
	}
	each(local, 64, func(i int) {
		must(os.WriteFile(filepath.Join(mate, localFile(i)), localWant(i), 0o644), "a small file")
	})
	for _, set := range sets {
		each(n, 64, func(i int) {
			must(os.WriteFile(filepath.Join(mate, file(set, i)), want(set, i), 0o644), "a small file")
		})
	}

	l.start(serverOpts{})
	l.visible(localFile(local-1), 40_000)
	for _, set := range sets {
		l.visible(file(set, n-1), int64(size(n-1)))
		_, _ = os.ReadDir(filepath.Join(vol, l.dir, set))
	}
	for range 2 {
		each(local, 16, func(i int) { _, _ = os.ReadFile(filepath.Join(vol, localFile(i))) })
		time.Sleep(3 * time.Second) // juicefs writes its cache behind the reads
	}
	phase := func(name string) { logf("PHASE %s at %.3f", name, float64(time.Now().UnixNano())/1e9) }
	cold := func(set string) many {
		phase(set)
		return l.openMany(n, func(i int) string { return file(set, i) }, func(i int) []byte { return want(set, i) })
	}
	said := func(part string, m many) {
		m.note(r, part)
		var at []float64
		for _, p := range []int{0, 25, 50, 75, 95, 100} {
			at = append(at, round3(m.took[p*(len(m.took)-1)/100]))
		}
		r.set(part+"_at_0_25_50_75_95_100", at)
		logf("RESULT %s: 0, 25, 50, 75, 95 and 100 percent after %v s", part, at)
	}
	said("near", cold("near"))
	l.linkLater()
	phase("slow")
	time.Sleep(l.pause)
	stop, looked := make(chan struct{}), make(chan time.Duration)
	go func() {
		var longest time.Duration
		for {
			start := time.Now()
			_, _ = os.Lstat(filepath.Join(vol, localFile(0)))
			longest = max(longest, time.Since(start))
			select {
			case <-stop:
				looked <- longest
				return
			case <-time.After(500 * time.Millisecond):
			}
		}
	}()
	near := make(chan many)
	go func() {
		time.Sleep(time.Second)
		near <- l.openMany(local, localFile, localWant)
	}()
	first := cold("first")
	said("local", <-near)
	said("first", first)
	said("second", cold("second"))
	for _, set := range sets[3:] {
		time.Sleep(l.pause)
		said(set, cold(set))
	}
	close(stop)
	longest := <-looked
	r.set("look_longest_s", round3(longest))
	logf("RESULT look: the longest %.3f s", longest.Seconds())
	phase("end")
}
