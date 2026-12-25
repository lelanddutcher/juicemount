//go:build linux

package main

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"slices"
	"sync"
	"syscall"
	"time"
)

// caseFolders: a 4 GiB file is open, and 100 small files are read again and
// again, while the teammate makes a folder every second elsewhere. All bytes are
// on this machine's disk, so what a read costs is a question to the server. A
// new folder changes no file and must add none. With -files N, N more files are
// pinned; they must stay ready, and none may be made again.
//
// The case prints the start and the end of the measured minute, so that the
// server's own log can count the questions in it.
func caseFolders(l *lab, r *result) {
	const small, chunks, chunk, piece = 100, 64, 64 << 20, 64 << 10
	seconds := 60
	if l.seconds > 0 {
		seconds = l.seconds
	}
	dir := mate + "/" + l.dir
	must(os.MkdirAll(dir, 0o755), "folder")
	parallel(16, small, func(i int) {
		must(os.WriteFile(fmt.Sprintf("%s/small-%03d", dir, i), content(uint64(5000+i), piece), 0o644), "small file")
	})
	big, err := os.Create(dir + "/big.mov") // 64 KiB of bytes in every 64 MiB, for a thin link
	must(err, "4 GiB file")
	must(big.Truncate(chunks*chunk), "4 GiB file")
	parallel(8, chunks, func(i int) {
		_, err := big.WriteAt(content(uint64(6000+i), piece), int64(i)*chunk)
		must(err, "4 GiB file")
	})
	must(big.Close(), "4 GiB file")
	pins := l.dir + "/pinned"
	must(os.MkdirAll(mate+"/"+pins, 0o755), "folder to pin")
	for i := range l.files {
		must(os.WriteFile(fmt.Sprintf("%s/%s/shot-%03d.mov", mate, pins, i), content(uint64(7000+i), piece), 0o644), "file to pin")
	}
	l.startApp(4000)
	l.visible(l.dir+"/big.mov", chunks*chunk)
	l.visible(fmt.Sprintf("%s/small-%03d", l.dir, small-1), piece)

	open, err := os.OpenFile(vol+"/"+l.dir+"/big.mov", os.O_RDONLY|syscall.O_DIRECT, 0)
	must(err, "open the 4 GiB file")
	defer open.Close()
	var mu sync.Mutex
	var took []float64
	wrong := 0
	read := func(want uint64, f func() ([]byte, error)) {
		begin := time.Now()
		got, err := f()
		s := time.Since(begin).Seconds()
		mu.Lock()
		defer mu.Unlock()
		took = append(took, s)
		if err != nil || sum(got) != sum(content(want, piece)) {
			wrong++
			logf("a read failed or gave other bytes: %v", err)
		}
	}
	pass := func() {
		parallel(8, chunks+small, func(i int) {
			if i < chunks {
				read(uint64(6000+i), func() ([]byte, error) {
					buf := make([]byte, piece)
					_, err := open.ReadAt(buf, int64(i)*chunk)
					return buf, err
				})
				return
			}
			read(uint64(5000+i-chunks), func() ([]byte, error) {
				return readUncached(fmt.Sprintf("%s/%s/small-%03d", vol, l.dir, i-chunks))
			})
		})
	}
	for range 3 { // the first passes fill the cache
		pass()
		time.Sleep(2 * time.Second)
	}
	if l.files > 0 {
		l.visible(fmt.Sprintf("%s/shot-%03d.mov", pins, l.files-1), piece)
		must(post("http://"+httpAddr+"/pin?path="+url.QueryEscape(appVolume+"/"+pins)), "pin")
		l.pinsReady(l.files)
		time.Sleep(2 * time.Second)
	}
	made, lowest := l.pinGenerations(), l.files
	took = nil
	stop := make(chan struct{})
	folders := make(chan int)
	go func() {
		n := 0
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				folders <- n
				return
			case <-tick.C:
				if os.Mkdir(fmt.Sprintf("%s/runs/other-%d", mate, time.Now().UnixNano()), 0o755) == nil {
					n++
				}
				if l.files > 0 {
					lowest = min(lowest, l.readyFiles())
				}
			}
		}
	}()
	begin, passes := time.Now(), 0
	for end := begin.Add(time.Duration(seconds) * time.Second); time.Now().Before(end); passes++ {
		next := time.Now().Add(time.Second)
		pass()
		time.Sleep(time.Until(next))
	}
	finish := time.Now()
	close(stop)
	r.set("folders", <-folders)
	r.set("from_unix", begin.Unix())
	r.set("to_unix", finish.Unix())
	r.set("passes_of_164_reads", passes)
	if l.files > 0 {
		again := 0
		for name, generation := range l.pinGenerations() {
			if made[name] != generation {
				again++
			}
		}
		r.set("pins", l.files)
		r.set("pins_ready_lowest", lowest)
		r.set("pins_made_again_at_the_end", again)
		r.check("the pinned files stayed ready", lowest == l.files && again == 0, "lowest %d of %d, %d made again", lowest, l.files, again)
	}
	slices.Sort(took)
	r.set("read_median_ms", round(took[len(took)/2]*1000))
	r.set("read_95_percent_ms", round(took[len(took)*95/100]*1000))
	r.set("read_longest_ms", round(took[len(took)-1]*1000))
	r.check("every read gave the right bytes", wrong == 0, "%d wrong", wrong)
	l.rec.report(r)
}

// caseReopen: 100 small files that are on this machine's disk are opened again
// after a pause, one after the other, as an application opens a folder. The
// server's list of a file's blocks counts for 30 s, so what this costs is the
// questions about them. -settle is the pause (31 s), -rounds how often.
func caseReopen(l *lab, r *result) {
	const small, piece = 100, 64 << 10
	pause := l.settle
	if pause == 0 {
		pause = 31 * time.Second
	}
	name := func(i int) string { return fmt.Sprintf("%s/small-%03d", l.dir, i) }
	parallel(16, small, func(i int) {
		must(os.MkdirAll(mate+"/"+l.dir, 0o755), "folder")
		must(os.WriteFile(mate+"/"+name(i), content(uint64(8000+i), piece), 0o644), "small file")
	})
	l.launch(serverOpts{})
	l.mount("actimeo=600") // the kernel asks nothing on its own
	parallel(16, small, func(i int) { l.visible(name(i), piece) })
	wrong := 0
	pass := func() (all, longest float64) {
		begin := time.Now()
		for i := range small {
			one := time.Now()
			got, err := readWhole(vol+"/"+name(i), piece)
			if err != nil || sum(got) != sum(content(uint64(8000+i), piece)) {
				wrong++
				logf("a read failed or gave other bytes: %v", err)
			}
			longest = max(longest, time.Since(one).Seconds())
		}
		return time.Since(begin).Seconds(), longest
	}
	for range 3 { // the first passes fill the cache
		pass()
		time.Sleep(time.Second)
	}
	young, _ := pass()
	var took, slowest []float64
	for range l.rounds {
		time.Sleep(pause)
		all, longest := pass()
		took, slowest = append(took, round(all)), append(slowest, round(longest))
	}
	r.set("seconds_for_100_files", took)
	r.set("longest_file_s", slowest)
	r.set("seconds_without_a_pause", round(young))
	r.check("every read gave the right bytes", wrong == 0, "%d wrong", wrong)
	l.rec.report(r)
}

// readWhole reads a small file with one request that goes past its end, as
// applications on a Mac do. io.ReadAll starts with 512 bytes, and the server
// answers such a read by another route.
func readWhole(path string, size int) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECT, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, 2*size)
	n, err := f.Read(buf)
	return buf[:n], err
}

// pinGenerations names each pin's incarnation: a pin that is made again gets
// another one.
func (l *lab) pinGenerations() map[string]string {
	out := map[string]string{}
	db, err := sql.Open("sqlite", "file:"+state+"/pin.db?mode=ro&_pragma=busy_timeout(2000)")
	if err != nil {
		return out
	}
	defer db.Close()
	rows, err := db.Query(`SELECT path,pin_generation FROM pinned_files`)
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var name, generation string
		if rows.Scan(&name, &generation) == nil {
			out[name] = generation
		}
	}
	return out
}
