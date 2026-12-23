//go:build linux

package main

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"syscall"
	"time"
)

// caseFolders: a 4 GiB file is open, and 100 small files are read again and
// again, while the teammate makes a folder every second elsewhere. All bytes are
// on this machine's disk, so what a read costs is a question to the server. A
// new folder changes no file and must add none.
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
	slices.Sort(took)
	r.set("read_median_ms", round(took[len(took)/2]*1000))
	r.set("read_95_percent_ms", round(took[len(took)*95/100]*1000))
	r.set("read_longest_ms", round(took[len(took)-1]*1000))
	r.check("every read gave the right bytes", wrong == 0, "%d wrong", wrong)
	l.rec.report(r)
}
