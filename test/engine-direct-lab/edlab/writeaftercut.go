//go:build linux

package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// caseWriteAfterCut: a program has a file of the server open and writes inside it, with
// fsync. The link dies during such a write, for -seconds (25). The write ends with an
// error, or it was in time. When the app is online again the next write must work at
// its first try: with the same open file, and with a new one. Nobody reads bytes that the
// server does not have, also not behind the end of a file that was to grow. -files N takes only
// the first N files.
func caseWriteAfterCut(l *lab, r *result) {
	cut := 25 * time.Second
	if l.seconds > 0 {
		cut = time.Duration(l.seconds) * time.Second
	}
	copier, l.outside = newOutside(), newOutside()
	l.startApp(4000)
	files := []struct {
		name  string
		size  int
		after time.Duration // the cut comes this long after the write began
		grow  int           // the write makes the file this much longer
	}{
		{"grow.bin", 8 * mib, 150 * time.Millisecond, 8 * mib},
		{"big-1.bin", 24 * mib, 150 * time.Millisecond, 0},
		{"small.bin", 60_000, 20 * time.Millisecond, 0},
		{"big-2.bin", 24 * mib, 600 * time.Millisecond, 0},
		{"big-0.bin", 24 * mib, 0, 0},
	}
	if l.profile == "abroad" { // one MiB inside a file takes about 14 s there
		for i := range files {
			files[i].size, files[i].grow = min(files[i].size, 2*mib), min(files[i].grow, mib)
		}
	}
	if l.files > 0 {
		files = files[:min(l.files, len(files))]
	}
	must(os.MkdirAll(filepath.Join(mate, l.dir), 0o777), "folder")
	for i, f := range files {
		must(writeSynced(filepath.Join(mate, l.dir, f.name), content(uint64(100+i), f.size)), "a file of the server")
	}
	time.Sleep(3 * time.Second)

	ended, lost, sameFile, newFile, shown, reads := 0, 0, 0, 0, 0, 0
	var slowest time.Duration
	var notes []string
	for i, f := range files {
		here, there := filepath.Join(vol, l.dir, f.name), filepath.Join(mate, l.dir, f.name)
		say := func(format string, args ...any) {
			notes = append(notes, f.name+": "+fmt.Sprintf(format, args...))
			logf("%s", notes[len(notes)-1])
		}
		bodies := map[string][]byte{"the old bytes": content(uint64(100+i), f.size)}
		for k, name := range []string{"the first write", "the write during the cut", "the same open file", "a new open file"} {
			bodies[name] = content(uint64(1000+10*i+k), f.size+min(k, 1)*f.grow)
		}
		server := func() []byte {
			_ = l.drained(2 * time.Minute)
			time.Sleep(1500 * time.Millisecond) // the teammate's own caches
			got, _ := readUncached(there)
			return got
		}
		fd, err := os.OpenFile(here, os.O_RDWR, 0)
		must(err, "open "+f.name)
		must(writeInside(fd, bodies["the first write"]), "a write online")
		must(l.drained(2*time.Minute), "upload")

		during := make(chan error, 1)
		began := time.Now()
		go func() { during <- writeInside(fd, bodies["the write during the cut"]) }()
		time.Sleep(f.after)
		l.link(false)
		cutAt := time.Now()
		l.cut = true
		time.AfterFunc(cut, func() { l.link(true) }) // an app that does not end its calls waits for this
		err = <-during
		took := time.Since(began)
		slowest = max(slowest, took)
		say("the write during the cut: %s after %.1f s", errText(err), took.Seconds())
		if err != nil {
			ended++
		}
		time.Sleep(time.Until(cutAt.Add(cut)))
		for end := time.Now().Add(90 * time.Second); (l.offline() || !unreachable().IsZero()) && time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		}
		say("the app is online %.1f s after the link", time.Since(cutAt.Add(cut)).Seconds())
		// What this Mac shows in the first seconds. An error is an answer; wrong bytes are not.
		for end := time.Now().Add(4 * time.Second); f.grow > 0 && time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
			got, rerr := readUncached(here)
			if reads++; rerr == nil && !eachPart(got, bodies) {
				shown++
				say("a read gives %d bytes that nobody wrote", len(got))
			}
		}
		if err == nil && !bytes.Equal(server(), bodies["the write during the cut"]) {
			lost++
			say("the program was told that its write is done, and the server does not have it")
		}
		// A write is many WRITEs, and the kernel reports the errors of the last ones at the
		// next fsync, also when nothing was written since. They are of the write during the cut.
		if err != nil {
			refused := writeErrors()
			say("an fsync with nothing written: %s, %d WRITEs refused", errText(fd.Sync()), writeErrors()-refused)
		}
		try := func(what string, count *int, write func(body []byte) error) {
			t, refused := time.Now(), writeErrors()
			err := within(3*time.Minute, what, func() error { return write(bodies[what]) })
			say("the next write, with %s: %s after %.1f s, %d WRITEs refused", what, errText(err), time.Since(t).Seconds(), writeErrors()-refused)
			if err != nil {
				*count++
			} else if !bytes.Equal(server(), bodies[what]) {
				lost++
				say("the server does not have that write")
			}
		}
		try("the same open file", &sameFile, func(body []byte) error { return writeInside(fd, body) })
		_ = fd.Close()
		try("a new open file", &newFile, func(body []byte) error {
			fd, err := os.OpenFile(here, os.O_RDWR, 0)
			if err != nil {
				return err
			}
			return errors.Join(writeInside(fd, body), fd.Close())
		})
	}
	r.set("files", len(files))
	r.set("writes_ended_by_the_cut", ended)
	r.set("slowest_write_s", round2(slowest.Seconds()))
	r.set("reads", reads)
	r.set("notes", notes)
	r.check("the server has every write that the program was told is done", lost == 0, "%d", lost)
	r.check("the same open file can be written at once when the app is online", sameFile == 0, "%d of %d", sameFile, len(files))
	r.check("a new open of the file can be written", newFile == 0, "%d of %d", newFile, len(files))
	r.check("nobody reads bytes that were never written", shown == 0, "%d of %d reads", shown, reads)
}

// writeErrors is how many WRITEs the kernel's client got an error for, "try later" too.
func writeErrors() (n int) {
	b, _ := os.ReadFile("/proc/self/mountstats")
	for line := range strings.Lines(string(b)) {
		if f := strings.Fields(line); len(f) == 10 && f[0] == "WRITE:" {
			n, _ = strconv.Atoi(f[9])
		}
	}
	return n
}

func writeInside(f *os.File, body []byte) error {
	if _, err := f.WriteAt(body, 0); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("fsync: %w", err)
	}
	return nil
}

// eachPart reports that every MiB of got is that of one of the bodies.
func eachPart(got []byte, bodies map[string][]byte) bool {
	for off := 0; off < len(got); off += mib {
		end, known := min(off+mib, len(got)), false
		for _, b := range bodies {
			known = known || end <= len(b) && bytes.Equal(got[off:end], b[off:end])
		}
		if !known {
			return false
		}
	}
	return true
}

// changer is a program that makes one kind of change to the volume, again and again.
type changer struct {
	name string
	step func(dir string, n int) (file, state string, err error) // state: what the server has then
	read func(path string) string
	old  bool // when made offline it does not reach the server later (an older fault)
}

func lookAt(say func(fi os.FileInfo) string) func(string) string {
	return func(p string) string {
		fi, err := os.Lstat(p)
		if err != nil {
			return "-"
		}
		return say(fi)
	}
}

var (
	isThere = lookAt(func(os.FileInfo) string { return "there" })
	modeOf  = lookAt(func(fi os.FileInfo) string { return fmt.Sprintf("%o", fi.Mode().Perm()) })
	sizeOf  = lookAt(func(fi os.FileInfo) string { return fmt.Sprint(fi.Size()) })
	dateOf  = lookAt(func(fi os.FileInfo) string { return fmt.Sprint(fi.ModTime().Unix()) })
)

func linkOf(p string) string {
	to, err := os.Readlink(p)
	if err != nil {
		return "-"
	}
	return to
}

var changers = []changer{
	{"mkdir", func(dir string, n int) (string, string, error) {
		file := fmt.Sprintf("d-%04d", n)
		return file, "there", os.Mkdir(filepath.Join(dir, file), 0o755)
	}, isThere, true},
	{"rmdir", func(dir string, n int) (string, string, error) {
		file := fmt.Sprintf("d-%03d", n%200)
		return file, "-", os.Remove(filepath.Join(dir, file))
	}, isThere, false},
	{"chmod", func(dir string, n int) (string, string, error) {
		file, mode := fmt.Sprintf("f-%02d", n%4), os.FileMode(0o600+n%64)
		return file, fmt.Sprintf("%o", mode), os.Chmod(filepath.Join(dir, file), mode)
	}, modeOf, true},
	{"truncate", func(dir string, n int) (string, string, error) {
		file, size := fmt.Sprintf("f-%02d", n%4), int64(10_000+(n*37)%40_000)
		return file, fmt.Sprint(size), os.Truncate(filepath.Join(dir, file), size)
	}, sizeOf, false},
	{"utimes", func(dir string, n int) (string, string, error) {
		file, at := fmt.Sprintf("f-%02d", n%4), time.Unix(1_600_000_000+int64(n)*3600, 0)
		return file, fmt.Sprint(at.Unix()), os.Chtimes(filepath.Join(dir, file), at, at)
	}, dateOf, true},
	{"symlink", func(dir string, n int) (string, string, error) {
		file, to := fmt.Sprintf("l-%04d", n), fmt.Sprintf("target-%04d", n)
		return file, to, os.Symlink(to, filepath.Join(dir, file))
	}, linkOf, false},
	{"delete", func(dir string, n int) (string, string, error) {
		file := fmt.Sprintf("f-%03d", n%200)
		return file, "-", os.Remove(filepath.Join(dir, file))
	}, isThere, false},
}

// programCount is what one program met.
type programCount struct {
	n, failed int
	exists    []string // the errors
	slowest   time.Duration
}

func (c *programCount) took(d time.Duration, err error) {
	c.n++
	c.slowest = max(c.slowest, d)
	if err != nil {
		c.failed++
	}
	if errors.Is(err, os.ErrExist) {
		c.exists = append(c.exists, errText(err))
	}
}

type waitCount struct {
	wg       sync.WaitGroup
	programs []*programCount
}

func (w *waitCount) start(run func(*programCount)) {
	c := &programCount{}
	w.programs = append(w.programs, c)
	w.wg.Go(func() { run(c) })
}

// changed is what the server may show for one file, folder or link.
type changed struct {
	allowed []string // empty: it can be as it was before
	offline bool     // a change was told done while the app was offline
}

// caseCutDuringChanges: programs that do not save. They make and remove folders, change
// modes, lengths and dates, make links and delete files. The link is cut 0.5 s after they
// began, for -seconds (25), -rounds times (at most 4).
//
// At the end the server has each thing as the last change left it that was told done, or
// a later one that got an error. Nobody hears "file exists" about a folder or link of
// its own. What the app is known to lose, modes, dates and folders made offline, is only
// counted.
func caseCutDuringChanges(l *lab, r *result) {
	cut := 25 * time.Second
	if l.seconds > 0 {
		cut = time.Duration(l.seconds) * time.Second
	}
	rounds := min(max(l.rounds, 1), 4)
	copier, l.outside = newOutside(), newOutside()
	l.startApp(4000)
	dirOf := func(root string, round int, c changer) string {
		return filepath.Join(root, l.dir, fmt.Sprintf("%02d", round), c.name)
	}
	for i := range rounds {
		for _, c := range changers {
			dir := dirOf(mate, i, c)
			must(os.MkdirAll(dir, 0o777), "folder")
			for n := range 200 {
				switch c.name {
				case "rmdir":
					must(os.Mkdir(filepath.Join(dir, fmt.Sprintf("d-%03d", n)), 0o755), "folder")
				case "delete":
					must(os.WriteFile(filepath.Join(dir, fmt.Sprintf("f-%03d", n)), []byte("x"), 0o644), "file")
				case "chmod", "truncate", "utimes":
					if n < 4 {
						must(os.WriteFile(filepath.Join(dir, fmt.Sprintf("f-%02d", n)), content(uint64(n), 60_000), 0o644), "file")
					}
				}
			}
		}
	}
	time.Sleep(3 * time.Second)

	changes, failed, known := 0, 0, 0
	var exists []string
	var slowest time.Duration
	var wrong []string
	for i := range rounds {
		states := make([]map[string]*changed, len(changers))
		stop := make(chan struct{})
		var busy waitCount
		for k, c := range changers {
			dir := dirOf(vol, i, c)
			entries, _ := os.ReadDir(dir) // the Mac has seen them
			for _, e := range entries {
				_, _ = os.Lstat(filepath.Join(dir, e.Name()))
			}
			states[k] = map[string]*changed{}
			busy.start(func(count *programCount) {
				for n := 0; ; n++ {
					select {
					case <-stop:
						return
					default:
					}
					alone := !unreachable().IsZero() || l.offline() // the log says "reachable" about a second before
					began := time.Now()
					var file, state string
					err := l.rec.do(c.name, func() (err error) { file, state, err = c.step(dir, n); return })
					count.took(time.Since(began), err)
					s := states[k][file]
					if s == nil {
						s = &changed{allowed: []string{""}}
						states[k][file] = s
					}
					if err == nil {
						s.allowed, s.offline = []string{state}, alone || l.offline()
					} else {
						s.allowed = append(s.allowed, state)
					}
					time.Sleep(100 * time.Millisecond)
				}
			})
		}
		time.Sleep(500 * time.Millisecond)
		l.link(false)
		time.Sleep(cut)
		l.cut = true
		l.link(true)
		time.Sleep(2 * time.Second)
		close(stop)
		if err := waitGroup(&busy.wg, 5*time.Minute); err != nil {
			fail("round %d: a program never came back", i)
		}
		for _, c := range busy.programs {
			changes, failed, exists, slowest = changes+c.n, failed+c.failed, append(exists, c.exists...), max(slowest, c.slowest)
		}
		_ = l.drained(3 * time.Minute)
		var bad []string
		lost := 0
		for end := time.Now().Add(30 * time.Second); ; time.Sleep(time.Second) {
			bad, lost = nil, 0
			for k, c := range changers {
				for file, s := range states[k] {
					there := c.read(filepath.Join(dirOf(mate, i, c), file))
					switch {
					case contains(s.allowed, there) || contains(s.allowed, ""):
					case c.old && s.offline:
						lost++
					default:
						bad = append(bad, fmt.Sprintf("round %d, %s %s: the server has %q, not %q", i, c.name, file, there, s.allowed))
					}
				}
				entries, _ := os.ReadDir(dirOf(mate, i, c))
				for _, e := range entries {
					if n := e.Name(); !strings.HasPrefix(n, "d-") && !strings.HasPrefix(n, "f-") && !strings.HasPrefix(n, "l-") {
						bad = append(bad, fmt.Sprintf("round %d, %s: the server also has %s", i, c.name, n))
					}
				}
			}
			if len(bad) == 0 || time.Now().After(end) {
				break
			}
		}
		wrong, known = append(wrong, bad...), known+lost
	}
	r.set("changes", changes)
	r.set("changes_with_an_error", failed)
	r.set("slowest_change_s", round2(slowest.Seconds()))
	r.set("made_offline_and_not_on_the_server", known)
	r.check("the server has what the programs were told", len(wrong) == 0, "%d: %s", len(wrong), strings.Join(wrong[:min(8, len(wrong))], "; "))
	r.check("nobody hears that its own new folder or link exists", len(exists) == 0, "%d %s", len(exists), strings.Join(exists, "; "))
}
