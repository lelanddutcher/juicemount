//go:build linux

package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// caseFarFolder: an editor who is far from the server opens a project folder.
// It has -files (500) small files of 4 to 150 KB that this machine has never
// read: waveforms, previews, thumbnails. A program asks for all of them at the
// same moment. Run it with -link-later: the files are made on the near link.
//
// The parts, in this order:
//
//	one      20 such files, one after the other: what one file costs.
//	quiet    a film plays, a folder is listed and a small file is saved, with
//	         nothing else on the link. The numbers to compare the last part with.
//	alone    the 500 files at once.
//	cached   500 more at once, and 1 s later 200 files that are on this
//	         machine's disk.
//	film     a film of -film Mbit/s plays (0: no film), a folder is listed each
//	         second and a small file is saved every 2 s, and 500 more are asked
//	         for at once.
func caseFarFolder(l *lab, r *result) {
	n := l.files
	if n == 0 {
		n = 500
	}
	const local, single = 200, 20
	size := func(i int) int { return 4000 + i*7919%146_001 }
	sets := []string{"alone", "cached", "film"}
	file := func(set string, i int) string { return fmt.Sprintf("%s/%s/f-%04d.pek", l.dir, set, i) }
	seed := func(set string, i int) uint64 { return uint64(100_000*(1+slices.Index(sets, set)) + i) }
	filmBytes := func(seconds int) int { return l.film * 1_000_000 / 8 * seconds / mib * mib }
	quietFilm, longFilm := filmBytes(25), filmBytes(max(l.seconds, 100))

	for _, set := range sets {
		must(os.MkdirAll(filepath.Join(mate, l.dir, set), 0o755), "folder")
		each(n, 64, func(i int) {
			must(os.WriteFile(filepath.Join(mate, file(set, i)), content(seed(set, i), size(i)), 0o644), "a small file")
		})
	}
	for _, dir := range []string{"local", "one", "saves"} {
		must(os.MkdirAll(filepath.Join(mate, l.dir, dir), 0o755), "folder")
	}
	localFile := func(i int) string { return fmt.Sprintf("%s/local/p-%04d.pek", l.dir, i) }
	each(local, 64, func(i int) {
		must(os.WriteFile(filepath.Join(mate, localFile(i)), content(uint64(400_000+i), 40_000), 0o644), "a small file")
	})
	oneFile := func(i int) string { return fmt.Sprintf("%s/one/o-%04d.pek", l.dir, i) }
	each(single, 16, func(i int) {
		must(os.WriteFile(filepath.Join(mate, oneFile(i)), content(uint64(500_000+i), 40_000), 0o644), "a small file")
	})
	films := map[string]int{"quiet.mov": quietFilm, "long.mov": longFilm}
	if l.film > 0 {
		for name, length := range films {
			must(writeLarge(filepath.Join(mate, l.dir, name), uint64(len(name)), length), "a film")
		}
	}

	// The 200 files get into this machine's cache on the near link.
	l.start(serverOpts{})
	l.visible(localFile(local-1), 40_000)
	for range 2 {
		each(local, 16, func(i int) { _, _ = os.ReadFile(filepath.Join(vol, localFile(i))) })
		time.Sleep(3 * time.Second) // juicefs writes its cache behind the reads
	}
	l.stop()
	unmountVol()
	l.linkLater()
	l.start(serverOpts{})
	l.visible(file("film", n-1), int64(size(n-1)))
	l.visible(oneFile(single-1), 40_000)
	if l.film > 0 {
		l.visible(l.dir+"/long.mov", int64(longFilm))
	}
	// The editor has the folders on the screen.
	for _, dir := range append([]string{"local", "one"}, sets...) {
		_, _ = os.ReadDir(filepath.Join(vol, l.dir, dir))
	}
	time.Sleep(3 * time.Second)

	// What one file costs, with nothing beside it.
	phase := func(name string) { logf("PHASE %s at %.3f", name, float64(time.Now().UnixNano())/1e9) }
	phase("one")
	before, _ := l.engineMetrics()
	var each1 []time.Duration
	for i := range single {
		start := time.Now()
		got, err := readDirect(filepath.Join(vol, oneFile(i)), 40_000)
		each1 = append(each1, time.Since(start))
		if err != nil || !bytes.Equal(got, content(uint64(500_000+i), 40_000)) {
			r.check("one file: the right bytes", false, "%s: %d bytes, %v", oneFile(i), len(got), err)
		}
	}
	after, _ := l.engineMetrics()
	phase("one-end")
	logf("one file after the other: %v", each1)
	slices.Sort(each1)
	r.set("one_file_median_s", round3(each1[single/2]))
	r.set("one_file_fastest_s", round3(each1[0]))
	for _, line := range countersMoved(before, after) {
		logf("ENGINE for %d files: %s", single, line)
	}

	open := l.openMany
	note := func(part string, m many) { m.note(r, part) }
	cold := func(set string) many {
		return open(n, func(i int) string { return file(set, i) }, func(i int) []byte { return content(seed(set, i), size(i)) })
	}

	// The film, the list and the save by themselves.
	beside := func(part, film string, length int, during func() (from, to time.Time)) {
		stop := make(chan struct{})
		var wg sync.WaitGroup
		var fr filmRun
		if l.film > 0 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				fr = playFilm(filepath.Join(vol, l.dir, film), length, l.film, stop)
			}()
		}
		var lists, saves []time.Duration
		var saved []int
		wg.Add(2)
		go func() {
			defer wg.Done()
			for {
				start := time.Now()
				if ents, err := os.ReadDir(filepath.Join(vol, l.dir, "local")); err == nil {
					for _, e := range ents {
						_, _ = e.Info()
					}
				}
				lists = append(lists, time.Since(start))
				select {
				case <-stop:
					return
				case <-time.After(time.Second):
				}
			}
		}()
		go func() {
			defer wg.Done()
			for k := 0; ; k++ {
				id := len(part)*1000 + k
				start := time.Now()
				err := os.WriteFile(filepath.Join(vol, l.dir, "saves", fmt.Sprintf("s-%d.txt", id)), content(uint64(600_000+id), 20_000), 0o644)
				saves = append(saves, time.Since(start))
				if err != nil {
					logf("%s: a small save: %v", part, err)
				} else {
					saved = append(saved, id)
				}
				select {
				case <-stop:
					return
				case <-time.After(2 * time.Second):
				}
			}
		}()
		from, to := during()
		close(stop)
		wg.Wait()
		slices.Sort(lists)
		slices.Sort(saves)
		r.set(part+"_list_longest_s", round3(lists[len(lists)-1]))
		r.set(part+"_list_median_s", round3(lists[len(lists)/2]))
		r.set(part+"_save_longest_s", round3(saves[len(saves)-1]))
		r.set(part+"_save_median_s", round3(saves[len(saves)/2]))
		logf("RESULT %s: %d lists, longest %.3f s; %d small saves, longest %.3f s", part, len(lists), lists[len(lists)-1].Seconds(), len(saves), saves[len(saves)-1].Seconds())
		if l.film > 0 {
			r.set(part+"_film_played_s", round3(fr.played))
			r.set(part+"_film_stalls", fr.stalls)
			r.set(part+"_film_stalled_s", round3(fr.stalled))
			r.set(part+"_film_longest_read_s", round3(fr.longest))
			before, during := fr.stalledIn(time.Time{}, from), fr.stalledIn(from, to)
			r.set(part+"_film_stalled_before_s", round3(before))
			r.set(part+"_film_stalled_beside_s", round3(during))
			logf("RESULT %s: the film played %.1f s, stood still %d times for %.2f s in all (%.2f s before the files, %.2f s beside them), longest READ %.2f s, %d wrong",
				part, fr.played.Seconds(), fr.stalls, fr.stalled.Seconds(), before.Seconds(), during.Seconds(), fr.longest.Seconds(), fr.wrong)
			r.check(part+": the film has the right bytes", fr.wrong == 0, "%d wrong", fr.wrong)
		}
		// The saves are whole on this machine. Whether they reach the server is
		// not this case's question.
		for _, id := range saved {
			got, err := os.ReadFile(filepath.Join(vol, l.dir, "saves", fmt.Sprintf("s-%d.txt", id)))
			if err != nil || !bytes.Equal(got, content(uint64(600_000+id), 20_000)) {
				r.check(part+": a small save reads back", false, "s-%d: %d bytes, %v", id, len(got), err)
				break
			}
		}
	}
	phase("quiet")
	beside("quiet", "quiet.mov", quietFilm, func() (time.Time, time.Time) {
		time.Sleep(8 * time.Second)
		from := time.Now()
		time.Sleep(12 * time.Second)
		return from, time.Now()
	})

	phase("alone")
	alone := cold("alone")
	note("alone", alone)
	r.check("alone: no READ is told try later", alone.tryLater == 0, "%d", alone.tryLater)
	time.Sleep(3 * time.Second)

	// The files that are on this machine, asked for 1 s after 500 that are not.
	phase("cached")
	var wg sync.WaitGroup
	var far, near many
	wg.Add(2)
	go func() { defer wg.Done(); far = cold("cached") }()
	go func() {
		defer wg.Done()
		time.Sleep(time.Second)
		near = open(local, localFile, func(i int) []byte { return content(uint64(400_000+i), 40_000) })
	}()
	wg.Wait()
	note("cached_far", far)
	note("cached_local", near)
	r.check("cached: no READ is told try later", far.tryLater+near.tryLater == 0, "%d", far.tryLater+near.tryLater)
	time.Sleep(3 * time.Second)

	phase("film")
	beside("film", "long.mov", longFilm, func() (time.Time, time.Time) {
		time.Sleep(8 * time.Second) // the film plays first
		from := time.Now()
		note("film_far", cold("film"))
		to := time.Now()
		time.Sleep(5 * time.Second)
		return from, to
	})
	phase("end")
}

// many is what happened when a program asked for many files at once.
type many struct {
	all        time.Duration
	over, bad  int
	tryLater   int
	took       []time.Duration
	totalBytes int
}

// openMany reads count files at the same moment, each by a reader of its own.
func (l *lab) openMany(count int, name func(int) string, want func(int) []byte) many {
	var m many
	wants := make([][]byte, count)
	for i := range wants {
		wants[i] = want(i)
		m.totalBytes += len(wants[i])
	}
	refusedBefore, began := refused(), time.Now()
	m.took = make([]time.Duration, count)
	var wrong atomic.Int64
	each(count, count, func(i int) {
		start := time.Now()
		got, err := readDirect(filepath.Join(vol, name(i)), len(wants[i]))
		m.took[i] = time.Since(start)
		if err != nil || !bytes.Equal(got, wants[i]) {
			if wrong.Add(1) <= 3 {
				logf("%s: %d bytes, %v", name(i), len(got), err)
			}
		}
	})
	m.all, m.tryLater, m.bad = time.Since(began), refused()-refusedBefore, int(wrong.Load())
	for _, t := range m.took {
		if t > time.Second {
			m.over++
		}
	}
	slices.Sort(m.took)
	return m
}

func (m many) note(r *result, part string) {
	logf("RESULT %s: %d files, %.1f MB: all after %.2f s, median %.2f s, %d over 1 s, %d told try later, %d wrong",
		part, len(m.took), float64(m.totalBytes)/1e6, m.all.Seconds(), m.took[len(m.took)/2].Seconds(), m.over, m.tryLater, m.bad)
	r.set(part+"_all_s", round3(m.all))
	r.set(part+"_median_s", round3(m.took[len(m.took)/2]))
	r.set(part+"_over_1s", m.over)
	r.set(part+"_try_later", m.tryLater)
	r.set(part+"_mb", round(float64(m.totalBytes)/1e6))
	if line := farLineLine.Find(metricsText()); line != nil {
		logf("LINE after %s: %s", part, strings.Join(strings.Fields(string(line)), ""))
	}
	r.check(part+": the right bytes", m.bad == 0, "%d wrong", m.bad)
}

// writeLarge writes a file of content(seed) piece by piece.
func writeLarge(path string, seed uint64, size int) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	buf := make([]byte, mib)
	for off := 0; off < size; off += mib {
		fill(buf, seed, uint64(off/mib))
		if _, err := f.Write(buf[:min(mib, size-off)]); err != nil {
			f.Close()
			return err
		}
	}
	return f.Close()
}

type filmRun struct {
	played, stalled, longest time.Duration
	stalls, wrong            int
	late                     []filmLate
}

type filmLate struct {
	at   time.Time
	for_ time.Duration
}

// stalledIn is how long the picture stood still between two moments.
func (fr filmRun) stalledIn(from, to time.Time) (d time.Duration) {
	for _, l := range fr.late {
		if !l.at.Before(from) && l.at.Before(to) {
			d += l.for_
		}
	}
	return d
}

// playFilm reads a film as a player does: 1 MiB after the other, each no earlier
// than 2 s before the picture needs it, and at most 3 at the same time (the
// kernel reads ahead). A piece that comes after its moment stops the picture
// until it is there.
func playFilm(path string, size, mbit int, stop <-chan struct{}) (fr filmRun) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECT, 0)
	if err != nil {
		logf("the film: %v", err)
		fr.wrong++
		return fr
	}
	defer f.Close()
	const ahead, atOnce = 2 * time.Second, 3
	step := time.Duration(float64(mib) * 8 / float64(mbit*1_000_000) * float64(time.Second))
	var mu sync.Mutex
	var wg sync.WaitGroup
	defer wg.Wait()
	first := time.Now().Add(ahead) // the picture starts when 2 s are there
	places := make(chan struct{}, atOnce)
	for k := 0; k*mib < size; k++ {
		mu.Lock()
		ask := first.Add(time.Duration(k)*step - ahead)
		mu.Unlock()
		select {
		case <-stop:
			return fr
		case <-time.After(time.Until(ask)):
		}
		select {
		case <-stop:
			return fr
		case places <- struct{}{}:
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-places }()
			buf, want := aligned(mib), make([]byte, mib)
			start := time.Now()
			n, err := f.ReadAt(buf, int64(k)*mib)
			took := time.Since(start)
			fill(want, uint64(len(filepath.Base(path))), uint64(k))
			mu.Lock()
			defer mu.Unlock()
			fr.longest = max(fr.longest, took)
			if n != min(mib, size-k*mib) || !bytes.Equal(buf[:n], want[:n]) {
				if fr.wrong++; fr.wrong <= 3 {
					logf("the film at %d MiB: %d bytes, %v", k, n, err)
				}
			}
			if late := time.Since(first.Add(time.Duration(k) * step)); late > 0 {
				fr.stalls++
				fr.stalled += late
				fr.late = append(fr.late, filmLate{time.Now(), late})
				first = first.Add(late)
			}
			fr.played = max(fr.played, time.Duration(k+1)*step)
		}()
	}
	return fr
}

// farLineLine is the state of the line for the far server in the server's
// metrics (a build that has one).
var farLineLine = regexp.MustCompile(`"far_line": ?\{[^}]*\}`)

func metricsText() []byte {
	b, _ := httpGet("http://" + httpAddr + "/metrics")
	return b
}

var counterLine = regexp.MustCompile(`(?m)^(juicefs_[a-z_]+(?:_count|_total|_bytes)(?:\{[^}]*\})?) ([0-9.e+]+)$`)

// countersMoved lists the engine's counters that grew between two readings.
func countersMoved(before, after string) (lines []string) {
	read := func(text string) map[string]float64 {
		m := map[string]float64{}
		for _, c := range counterLine.FindAllStringSubmatch(text, -1) {
			v, _ := strconv.ParseFloat(c[2], 64)
			m[c[1]] = v
		}
		return m
	}
	was := read(before)
	for name, v := range read(after) {
		if d := v - was[name]; d > 0 && !strings.Contains(name, "go_") && !strings.Contains(name, "process_") {
			lines = append(lines, fmt.Sprintf("%s +%g", name, d))
		}
	}
	sort.Strings(lines)
	return lines
}
