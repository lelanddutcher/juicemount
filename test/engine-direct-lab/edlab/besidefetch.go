//go:build linux

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// caseBesideFetch: an editor far from the server has pinned a folder, and the
// app fetches it in the background. Then a person asks for something else. Run
// it with -link-later: the files are made on the near link.
//
// -then says which part (one part, one start of the app):
//
//	files  500 small files (-files) that this machine has never read, all at the
//	       same moment, with nothing beside them; then the same beside the fetch,
//	       -pause after the fetch began. -rounds of each, all in one session.
//	fetch  the fetch with nothing beside it.
//	film   a film of -film Mbit/s plays from 8 s before the fetch to its end. With
//	       -again there is no fetch, to compare: it plays for -seconds.
//	busy   small files one after the other, without a break, for the whole fetch:
//	       a program that always reads. The fetch must end all the same.
//
// With -moved (part files) the app and the fetch start on the near link, and the
// link changes while the fetch runs; with -again there is no fetch, to compare.
//
// The pinned folder has -mb MB in files of 25 MB (-part KB for another size).
func caseBesideFetch(l *lab, r *result) {
	n := l.files
	if n == 0 {
		n = 500
	}
	part := l.then
	if part == "" {
		part = "files"
	}
	if !slices.Contains([]string{"files", "fetch", "film", "busy"}, part) {
		fail("-then is files, fetch, film or busy")
	}
	each1 := 25 * 1000 * 1000
	if l.part != 1024 { // not the default of longcopy
		each1 = l.part * 1000
	}
	pins := max(l.mb*1000*1000/each1, 1)
	size := func(i int) int { return 4000 + i*7919%146_001 }
	rounds := 1
	if l.rounds != 10 { // not the default of pinchange
		rounds = l.rounds
	}
	name := func(set string, k int) string { return set + strings.Repeat("+", k) }
	sets := []string{"warm"}
	for k := range rounds {
		sets = append(sets, name("alone", k), name("beside", k))
	}
	file := func(set string, i int) string { return fmt.Sprintf("%s/%s/f-%04d.pek", l.dir, set, i) }
	seed := func(set string, i int) uint64 { return uint64(100_000*(1+slices.Index(sets, set)) + i) }
	pinned := l.dir + "/pinned"
	pin := func(i int) string { return fmt.Sprintf("%s/shot-%04d.mov", pinned, i) }

	l.startApp(20000) // now, because it needs a minute before it pins (below)
	for _, dir := range append([]string{"pinned"}, sets...) {
		must(os.MkdirAll(filepath.Join(mate, l.dir, dir), 0o755), "folder")
	}
	each(pins, 4, func(i int) {
		must(writeLarge(filepath.Join(mate, pin(i)), uint64(700_000+i), each1), "a file to pin")
	})
	filmLength := 0
	if part == "film" {
		filmLength = l.film * 1_000_000 / 8 * max(l.seconds, 300) / mib * mib
		must(writeLarge(filepath.Join(mate, l.dir, "long.mov"), uint64(len("long.mov")), filmLength), "a film")
	}
	if part == "files" || part == "busy" {
		for _, set := range sets {
			each(n, 64, func(i int) {
				must(os.WriteFile(filepath.Join(mate, file(set, i)), content(seed(set, i), size(i)), 0o644), "a small file")
			})
		}
	}

	l.visible(pin(pins-1), int64(each1))
	if part == "film" {
		l.visible(l.dir+"/long.mov", int64(filmLength))
	}
	for _, dir := range append([]string{"pinned"}, sets...) {
		_, _ = os.ReadDir(filepath.Join(vol, l.dir, dir)) // the editor has the folders on the screen
	}
	// A pin waits until the app knows how much its cache holds. After a start
	// that can take a minute (pin.CapacityLoop); it is not this case's question.
	for end := time.Now().Add(90 * time.Second); !capacityKnown(); time.Sleep(500 * time.Millisecond) {
		if time.Now().After(end) {
			fail("the app does not know the size of its cache")
		}
	}
	if !l.moved {
		l.linkLater() // the app was told that the link is a slow one (JM_NET_FORCE_CLASS)
	}
	time.Sleep(3 * time.Second)

	phase := func(name string) { logf("PHASE %s at %.3f", name, float64(time.Now().UnixNano())/1e9) }
	cold := func(set string) many {
		return l.openMany(n, func(i int) string { return file(set, i) }, func(i int) []byte { return content(seed(set, i), size(i)) })
	}
	note := func(part string, m many) {
		m.note(r, part)
		r.set(part+"_first_s", round3(m.took[0]))
		r.set(part+"_q1_s", round3(m.took[len(m.took)/4]))
		logf("RESULT %s: first %.2f s, a quarter %.2f s, half %.2f s, three quarters %.2f s, last %.2f s", part,
			m.took[0].Seconds(), m.took[len(m.took)/4].Seconds(), m.took[len(m.took)/2].Seconds(), m.took[len(m.took)*3/4].Seconds(), m.took[len(m.took)-1].Seconds())
	}
	var fetchFrom time.Time
	fetch := func() {
		phase("fetch")
		fetchFrom = time.Now()
		must(post("http://"+httpAddr+"/pin?path="+url.QueryEscape(appVolume+"/"+pinned)), "pin")
	}
	// ended waits for the whole fetch: every pin ready, and never more pins ready
	// than there are files on this machine.
	ended := func() time.Duration {
		limit := time.Duration(float64(l.mb)*8/map[string]float64{"thin-far": 10, "far-20": 20}[l.profile]*4)*time.Second + 2*time.Minute
		if limit < 0 || l.profile == "far-100" || l.profile == "lan" {
			limit = 15 * time.Minute
		}
		for time.Since(fetchFrom) < limit {
			if st := pinStatus(); st.Total >= pins && st.Ready >= pins {
				took := time.Since(fetchFrom)
				r.set("fetch_s", round3(took))
				logf("RESULT fetch: %d pins, %d MB, all ready after %.1f s", pins, l.mb, took.Seconds())
				return took
			}
			time.Sleep(200 * time.Millisecond)
		}
		r.check("the fetch ends", false, "%+v after %.0f s: %s", pinStatus(), time.Since(fetchFrom).Seconds(), pinReasons())
		return 0
	}
	r.set("pinned_mb", l.mb)

	if l.moved {
		l.besideMoved(r, fetch, cold, note)
		return
	}
	switch part {
	case "files":
		cold("warm") // the line for small far files learns the link, and the connections open
		var alone, beside []time.Duration
		var first time.Duration
		for k := range rounds {
			time.Sleep(3 * time.Second)
			phase("alone")
			m := cold(name("alone", k))
			note(name("alone", k), m)
			alone = append(alone, m.all)
		}
		time.Sleep(3 * time.Second)
		link := countLink()
		fetch()
		// The person comes when the fetch is well under way.
		for link.now().answersMB < 4 && time.Since(fetchFrom) < 90*time.Second {
			time.Sleep(100 * time.Millisecond)
		}
		var came float64
		for k := range rounds {
			time.Sleep(max(l.pause, time.Second))
			before := link.now().answersMB
			phase("beside")
			m := cold(name("beside", k))
			note(name("beside", k), m)
			beside, first = append(beside, m.all), max(first, m.took[0])
			mb := link.now().answersMB - before - float64(m.totalBytes)/1e6
			came += mb
			logf("%.1f MB of the fetch came beside %s, %.1f MB since the pin", mb, name("beside", k), before)
		}
		st := pinStatus()
		link.stop()
		slices.Sort(alone)
		slices.Sort(beside)
		r.set("alone_middle_s", round3(alone[len(alone)/2]))
		r.set("beside_middle_s", round3(beside[len(beside)/2]))
		r.set("beside_longest_s", round3(beside[len(beside)-1]))
		r.set("beside_first_longest_s", round3(first))
		r.set("beside_times_alone", round(beside[len(beside)/2].Seconds()/alone[len(alone)/2].Seconds()))
		r.set("fetch_mb_beside", round(came))
		logf("RESULT files: alone %v, beside the fetch %v; the first file at most after %.2f s; %.1f MB of the fetch came beside them", alone, beside, first.Seconds(), came)
		r.check("the fetch still ran", st.Ready < pins, "%d of %d ready when the files were there", st.Ready, pins)
		return
	case "film":
		phase("film")
		stop := make(chan struct{})
		var wg sync.WaitGroup
		var fr filmRun
		wg.Add(1)
		go func() {
			defer wg.Done()
			fr = playFilm(filepath.Join(vol, l.dir, "long.mov"), filmLength, l.film, stop)
		}()
		time.Sleep(8 * time.Second)
		from := time.Now()
		if l.again {
			time.Sleep(time.Duration(max(l.seconds, 65)) * time.Second)
		} else {
			fetch()
			ended()
		}
		to := time.Now()
		close(stop)
		wg.Wait()
		before, beside := fr.stalledIn(time.Time{}, from), fr.stalledIn(from, to)
		r.set("film_played_s", round3(fr.played))
		r.set("film_stalled_before_s", round3(before))
		r.set("film_stalled_beside_s", round3(beside))
		r.set("film_stalls", fr.stalls)
		r.set("film_longest_read_s", round3(fr.longest))
		logf("RESULT film: played %.1f s; it stood still %.2f s before the fetch and %.2f s beside it (%d times in all); longest READ %.2f s, %d wrong",
			fr.played.Seconds(), before.Seconds(), beside.Seconds(), fr.stalls, fr.longest.Seconds(), fr.wrong)
		r.set("beside_s", round3(to.Sub(from)))
		r.check("the film has the right bytes", fr.wrong == 0, "%d wrong", fr.wrong)
		if l.again {
			return
		}
	case "busy":
		stop := make(chan struct{})
		var wg sync.WaitGroup
		read, few := 0, sets[1:]
		wg.Add(1)
		cold("warm")
		fetch()
		go func() {
			defer wg.Done()
			for i := 0; i < len(few)*n; i++ {
				select {
				case <-stop:
					return
				default:
				}
				set := few[i/n]
				if got, err := readDirect(filepath.Join(vol, file(set, i%n)), size(i%n)); err != nil || !bytes.Equal(got, content(seed(set, i%n), size(i%n))) {
					logf("%s: %d bytes, %v", file(set, i%n), len(got), err)
				}
				read++
			}
			logf("the program ran out of files after %.0f s", time.Since(fetchFrom).Seconds())
		}()
		ended()
		close(stop)
		wg.Wait()
		r.set("files_read_beside", read)
	}
	if part == "fetch" {
		fetch()
		ended()
	}

	// Ready means: the bytes are here. Every pinned file reads right, and reading
	// them brings nothing from the server.
	// (First the read-ahead of the film or of the program must have ended.)
	was := l.objectBytes(false)
	for quiet, end := 0, time.Now().Add(30*time.Second); quiet < 6 && time.Now().Before(end); time.Sleep(500 * time.Millisecond) {
		if now := l.objectBytes(false); now != was {
			was, quiet = now, 0
		} else {
			quiet++
		}
	}
	// Something else can come from the server meanwhile, such as the read-ahead of
	// a film that fell behind. A block of a pinned file would show in the time of
	// its read: a trip is 0.2 s.
	wrong, longest := 0, time.Duration(0)
	for i := range pins {
		began := time.Now()
		got, err := readUncached(filepath.Join(vol, pin(i)))
		longest = max(longest, time.Since(began))
		if err != nil || !bytes.Equal(got, content(uint64(700_000+i), each1)) {
			if wrong++; wrong <= 3 {
				logf("%s: %d bytes, %v", pin(i), len(got), err)
			}
		}
	}
	down := (l.objectBytes(false) - was) / mib
	r.check("the pinned files read right", wrong == 0, "%d of %d wrong", wrong, pins)
	r.set("pin_read_longest_s", round3(longest))
	r.check("they come from this machine", down < 1, "%.1f MiB came from the server; the slowest pinned file took %.3f s", down, longest.Seconds())
	phase("end")
}

// besideMoved: a laptop leaves the office while the fetch runs. The app began it
// on the near link, and -pause after the change of the link the person asks for
// 500 small files. The app learns the new link in the same seconds, which costs
// time too. So the number to compare with is another run with -again: the same
// without a fetch.
func (l *lab) besideMoved(r *result, fetch func(), cold func(string) many, note func(string, many)) {
	link := countLink()
	if !l.again {
		fetch() // on the near link, as the app does there: several files and blocks at once
		for began := time.Now(); link.now().answersMB < 20; time.Sleep(5 * time.Millisecond) {
			if time.Since(began) > 30*time.Second {
				fail("the fetch did not begin: %+v %s", pinStatus(), pinReasons())
			}
		}
	}
	l.linkLater()
	changed := time.Now()
	logf("the link changed after %.1f MB of the fetch", link.now().answersMB)
	time.Sleep(l.pause)
	before := link.now()
	logf("%.1f s after the change of the link: %.1f MB of the fetch came in all", time.Since(changed).Seconds(), before.answersMB)
	m := cold("beside")
	note("beside", m)
	mb := link.now().answersMB - before.answersMB - float64(m.totalBytes)/1e6
	link.stop()
	r.set("fetch_mb_beside", round(mb))
	logf("RESULT moved: %.1f MB of the fetch came beside the files", mb)
	if st := pinStatus(); !l.again {
		r.check("the fetch still ran", st.Ready < st.Total, "%d of %d ready when the files were there", st.Ready, st.Total)
	}
}

type pinCounts struct {
	Total  int   `json:"total_files"`
	Ready  int   `json:"ready_files"`
	Failed int   `json:"failed_files"`
	Bytes  int64 `json:"cached_bytes"`
}

// pinStatus is what the app says about its pins.
func pinStatus() pinCounts {
	var s struct {
		Aggregate pinCounts `json:"aggregate"`
	}
	if b, err := httpGet("http://" + httpAddr + "/cache-status"); err == nil {
		_ = json.Unmarshal(b, &s)
	}
	return s.Aggregate
}

// capacityKnown reports whether the app knows how much its cache may hold.
func capacityKnown() bool {
	var s struct {
		Capacity struct {
			Budget int64 `json:"cache_capacity_bytes"`
		} `json:"capacity"`
	}
	b, err := httpGet("http://" + httpAddr + "/cache-status")
	return err == nil && json.Unmarshal(b, &s) == nil && s.Capacity.Budget > 0
}
