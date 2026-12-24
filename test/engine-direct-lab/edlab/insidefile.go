//go:build linux

package main

import (
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "modernc.org/sqlite"
)

// appendLine is `echo line >> path`. A program that looks at every answer sees the
// error of the close, which `echo` itself does not report.
func appendLine(path, line string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteString(line)
	return errors.Join(err, f.Close())
}

// lines counts each line of a file of the server.
func serverLines(path string) (map[string]int, error) {
	time.Sleep(1500 * time.Millisecond) // the teammate's client keeps attributes for a second
	b, err := os.ReadFile(path)
	seen := map[string]int{}
	for _, line := range strings.Split(strings.TrimSuffix(string(b), "\n"), "\n") {
		seen[line]++
	}
	return seen, err
}

// judge compares the lines that the program was told are written with the server's.
func judge(told map[string]bool, seen map[string]int) (lost, twice, other int) {
	for line, ok := range told {
		if n := seen[line]; ok && n == 0 {
			lost++
		} else if n > 1 {
			twice++
		}
	}
	for line := range seen {
		if _, mine := told[line]; !mine && line != "first" && line != "" {
			other++
		}
	}
	return lost, twice, other
}

var refusedLine = regexp.MustCompile(`"jukebox_total": ?(\d+)`)

// refused is how many requests got "try later" so far.
func refused() (n int) {
	b, _ := httpGet("http://" + httpAddr + "/metrics")
	for _, m := range refusedLine.FindAllSubmatch(b, -1) {
		v, _ := strconv.Atoi(string(m[1]))
		n += v
	}
	return n
}

func median(s []float64) float64 {
	sort.Float64s(s)
	return round(s[len(s)/2])
}

// caseInside: programs that change a part of a file of the server.
//
//   - A line added to a file, again and again: `echo >>`.
//   - A change in the middle, read back at once through another open file.
//   - A file that is made shorter, and longer, with writes before and after it.
//   - 60 MB written inside a file, as many WRITEs at once as the kernel sends.
//   - An export that pauses for 60 s and then writes a header at the start.
func caseInside(l *lab, r *result) {
	at := func(root, name string) string { return filepath.Join(root, l.dir, name) }
	rounds, big, pause := 200, 60*mib, l.timed(60)
	if l.profile != "lan" {
		rounds, big = 20, 6*mib
	}
	table := content(7, 4*mib)
	film := content(8, big+20*mib)
	for name, body := range map[string][]byte{"log.txt": []byte("first\n"), "table.bin": table, "film.bin": film, "length.bin": content(9, 300_000), "small.bin": content(11, 9000)} {
		must(os.WriteFile(at(mate, name), body, 0o644), "a file of the server")
	}
	l.start(serverOpts{})
	l.visible(l.dir+"/film.bin", int64(len(film)))
	l.visible(l.dir+"/log.txt", 6)
	l.visible(l.dir+"/table.bin", int64(len(table)))
	l.visible(l.dir+"/length.bin", 300_000)
	l.visible(l.dir+"/small.bin", 9000)
	time.Sleep(3 * time.Second)

	told, times := map[string]bool{}, []float64{}
	for i := range rounds {
		line := fmt.Sprintf("line %d", i)
		begin := time.Now()
		told[line] = l.rec.do("echo >>", func() error { return appendLine(at(vol, "log.txt"), line+"\n") }) == nil
		times = append(times, time.Since(begin).Seconds())
	}
	good := 0
	for _, ok := range told {
		if ok {
			good++
		}
	}
	seen, err := serverLines(at(mate, "log.txt"))
	lost, twice, other := judge(told, seen)
	r.set("line_added_median_s", median(times))
	r.set("line_added_max_s", round(times[len(times)-1]))
	r.check("every line is added", good == rounds && lost+twice+other == 0, "%d of %d told as done; %d lost, %d twice, %d others; %s", good, rounds, lost, twice, other, errText(err))

	times = nil
	stale := 0
	other2, err := os.Open(at(vol, "table.bin"))
	must(err, "open the table")
	wrong := 0
	for i := range rounds {
		piece := content(uint64(1000+i), 700)
		off := int64((i*37_123 + 5) % (len(table) - 700))
		begin := time.Now()
		err := l.rec.do("change in the middle", func() error {
			f, err := os.OpenFile(at(vol, "table.bin"), os.O_WRONLY, 0)
			if err != nil {
				return err
			}
			_, err = f.WriteAt(piece, off)
			return errors.Join(err, f.Close())
		})
		times = append(times, time.Since(begin).Seconds())
		if err != nil {
			wrong++
			continue
		}
		copy(table[off:], piece)
		got := make([]byte, 700)
		if _, err := other2.ReadAt(got, off); err != nil || !bytes.Equal(got, piece) {
			stale++
		}
	}
	_ = other2.Close()
	time.Sleep(1500 * time.Millisecond)
	got, n, err := sumFile(at(mate, "table.bin"))
	r.set("middle_median_s", median(times))
	r.set("middle_max_s", round(times[len(times)-1]))
	r.check("every change in the middle", wrong == 0 && got == sum(table), "%d failed; the server has %d bytes, equal: %v; %s", wrong, n, got == sum(table), errText(err))
	r.check("another open file sees it at once", stale == 0, "%d of %d reads were old", stale, rounds)

	// The kernel asks for whole pages, so for more than a small file has. After some
	// changes the reads come from the engine, not from the blocks on this disk.
	small := content(11, 9000)
	for i := range 6 {
		piece := content(uint64(20+i), 700)
		copy(small[i*900:], piece)
		if err := l.rec.do("change a small file", func() error {
			f, err := os.OpenFile(at(vol, "small.bin"), os.O_WRONLY, 0)
			if err != nil {
				return err
			}
			_, err = f.WriteAt(piece, int64(i*900))
			return errors.Join(err, f.Close())
		}); err != nil {
			break
		}
	}
	readBack := make(chan string, 1)
	go func() {
		b, err := os.ReadFile(at(vol, "small.bin"))
		readBack <- fmt.Sprintf("%d bytes, equal: %v; %s", len(b), bytes.Equal(b, small), errText(err))
	}()
	answer := "no answer in 4 s"
	select {
	case answer = <-readBack:
	case <-time.After(4 * time.Second):
	}
	r.check("a small file is changed and read", answer == "9000 bytes, equal: true; ok", "%s", answer)

	want := content(9, 300_000)
	step := func(what string, f func() error) {
		if err := l.rec.do(what, f); err != nil {
			r.check(what, false, "%s", err)
		}
	}
	tail := content(10, 5000)
	step("make shorter", func() error { return os.Truncate(at(vol, "length.bin"), 100_000) })
	step("write after the cut", func() error {
		f, err := os.OpenFile(at(vol, "length.bin"), os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return err
		}
		_, err = f.Write(tail)
		return errors.Join(err, f.Close())
	})
	step("make longer", func() error { return os.Truncate(at(vol, "length.bin"), 200_000) })
	want = append(append(want[:100_000:100_000], tail...), make([]byte, 95_000)...)
	step("write, cut, write in one program", func() error {
		f, err := os.OpenFile(at(vol, "length.bin"), os.O_RDWR, 0)
		if err != nil {
			return err
		}
		_, e1 := f.WriteAt(tail, 150_000)
		e2 := f.Truncate(152_000)
		_, e3 := f.WriteAt(tail, 151_000)
		return errors.Join(e1, e2, e3, f.Close())
	})
	want = append(append(want[:150_000:150_000], tail[:1000]...), tail...)
	time.Sleep(1500 * time.Millisecond)
	b, err := os.ReadFile(at(mate, "length.bin"))
	r.check("shorter and longer", err == nil && bytes.Equal(b, want), "the server has %d bytes, want %d, equal: %v; %s", len(b), len(want), bytes.Equal(b, want), errText(err))

	before := refused()
	piece := content(11, big)
	begin := time.Now()
	err = l.rec.do("write inside the film", func() error {
		f, err := os.OpenFile(at(vol, "film.bin"), os.O_WRONLY, 0)
		if err != nil {
			return err
		}
		_, err = f.WriteAt(piece, 10*mib)
		return errors.Join(err, f.Sync(), f.Close())
	})
	r.set("inside_mb", big/mib)
	r.set("inside_s", round(time.Since(begin).Seconds()))
	r.set("inside_refused", refused()-before)
	copy(film[10*mib:], piece)
	time.Sleep(1500 * time.Millisecond)
	got, n, serr := sumFile(at(mate, "film.bin"))
	r.check("many WRITEs at once", err == nil && got == sum(film), "%s; the server has %d bytes, equal: %v; %s", errText(err), n, got == sum(film), errText(serr))

	export := content(12, 9*mib)
	err = l.rec.do("write with a pause", func() error {
		f, err := os.Create(at(vol, "export.mov"))
		if err != nil {
			return err
		}
		_, e1 := f.WriteAt(export[4096:5*mib], 4096)
		e1 = errors.Join(e1, f.Sync())
		l.rec.pauseClock(pause)
		_, e2 := f.WriteAt(export[5*mib:], 5*mib)
		_, e3 := f.WriteAt(export[:4096], 0)
		return errors.Join(e1, e2, e3, f.Sync(), f.Close())
	})
	drained := l.drained(l.drainLimit())
	time.Sleep(1500 * time.Millisecond)
	got, n, serr = sumFile(at(mate, "export.mov"))
	r.check("an export with a pause, then a header", err == nil && got == sum(export), "%s; the server has %d bytes, equal: %v; %s %s", errText(err), n, got == sum(export), errText(serr), errText(drained))
	l.rec.report(r)
}

// caseInsideKill: the helper dies while programs change files of the server.
//
//   - SQLite: 500 transactions, the helper is killed five times.
//   - Lines are added for two minutes, the helper is killed every five seconds.
//
// The fuse arm has no kills: the app needs macOS to mount again.
func caseInsideKill(l *lab, r *result) {
	at := func(root, name string) string { return filepath.Join(root, l.dir, name) }
	must(os.WriteFile(at(mate, "log.txt"), []byte("first\n"), 0o644), "a file of the server")
	// The teammate makes the database: the transactions shall change a file of the server.
	// A new file gets another number after its upload, and SQLite then calls it "readonly".
	database := func(at string) *sql.DB {
		db, err := sql.Open("sqlite", at+"?_pragma=busy_timeout(60000)&_pragma=synchronous(FULL)")
		must(err, "database")
		db.SetMaxOpenConns(1)
		return db
	}
	db := database(at(mate, "app.db"))
	_, err := db.Exec(`CREATE TABLE rows (id INTEGER PRIMARY KEY, body BLOB); CREATE INDEX by_body ON rows(body)`)
	must(errors.Join(err, db.Close()), "database")
	l.start(serverOpts{})
	l.visible(l.dir+"/log.txt", 6)
	l.visible(l.dir+"/app.db", 12288)
	time.Sleep(2 * time.Second)
	kills := 0
	kill := func() {
		if l.arm != "direct" {
			return
		}
		if pid := l.engine(); pid != 0 {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			kills++
		}
	}

	transactions := 500
	if l.profile != "lan" {
		transactions = 20
	}
	db = database(at(vol, "app.db"))
	done := map[int]bool{}
	failed, first := 0, ""
	begin := time.Now()
	for i := range transactions {
		if i%(transactions/5) == transactions/10 {
			kill()
		}
		err := l.rec.do("transaction", func() error {
			tx, err := db.Begin()
			if err != nil {
				return err
			}
			if _, err = tx.Exec(`INSERT INTO rows VALUES (?,?)`, i, content(uint64(i), 900)); err == nil && i > 10 {
				_, err = tx.Exec(`UPDATE rows SET body=? WHERE id=?`, content(uint64(i), 1000), i-7)
			}
			if err != nil {
				return errors.Join(err, tx.Rollback())
			}
			return tx.Commit()
		})
		if done[i] = err == nil; err != nil {
			if failed++; first == "" {
				first = err.Error()
			}
		}
	}
	r.set("transactions_s", round(time.Since(begin).Seconds()))
	_ = db.Close()
	drained := l.drained(l.drainLimit())
	time.Sleep(1500 * time.Millisecond)
	b, err := os.ReadFile(at(mate, "app.db"))
	must(errors.Join(err, os.WriteFile("/var/ed-copy.db", b, 0o600)), "the server's database")
	_ = os.Remove("/var/ed-copy.db-journal")
	if j, err := os.ReadFile(at(mate, "app.db-journal")); err == nil {
		must(os.WriteFile("/var/ed-copy.db-journal", j, 0o600), "the server's journal")
	}
	check := "?"
	missing := 0
	if db, err = sql.Open("sqlite", "/var/ed-copy.db"); err == nil {
		if err = db.QueryRow(`PRAGMA integrity_check`).Scan(&check); err != nil {
			check = err.Error()
		}
		for i, ok := range done {
			var n int
			if err := db.QueryRow(`SELECT count(*) FROM rows WHERE id=?`, i).Scan(&n); ok && (err != nil || n != 1) {
				missing++
			}
		}
		_ = db.Close()
	}
	r.set("kills_in_the_database", kills)
	r.check("SQLite: the database is whole", check == "ok", "%.200s; %s", check, errText(drained))
	r.check("SQLite: no committed row is lost", missing == 0, "%d of %d", missing, transactions)
	r.check("SQLite: every transaction is done", failed == 0, "%d of %d failed: %s", failed, transactions, first)

	kills = 0
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for tick := time.NewTicker(5 * time.Second); ; {
			select {
			case <-stop:
				tick.Stop()
				return
			case <-tick.C:
				kill()
			}
		}
	}()
	told := map[string]bool{}
	errs, slow := 0, 0
	for i, end := 0, time.Now().Add(l.timed(120)); time.Now().Before(end); i++ {
		line := fmt.Sprintf("line %d", i)
		begin := time.Now()
		told[line] = l.rec.do("echo >>", func() error { return appendLine(at(vol, "log.txt"), line+"\n") }) == nil
		if !told[line] {
			errs++
		}
		if time.Since(begin) > 5*time.Second {
			slow++
		}
	}
	close(stop)
	wg.Wait()
	time.Sleep(3 * time.Second)
	seen, err := serverLines(at(mate, "log.txt"))
	lost, twice, other := judge(told, seen)
	r.set("kills_in_the_lines", kills)
	r.set("lines", len(told))
	r.set("lines_with_an_error", errs)
	r.set("lines_over_5_s", slow)
	r.check("lines are added", errs == 0, "%d of %d refused", errs, len(told))
	r.check("no line is lost or there twice", lost+twice+other == 0 && err == nil, "%d lines, %d kills: %d lost, %d twice, %d others, %d told as failed; %s", len(told), kills, lost, twice, other, errs, errText(err))
	l.rec.report(r)
}
