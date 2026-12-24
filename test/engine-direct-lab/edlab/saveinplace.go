//go:build linux

package main

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// watchDir is the volume for a look at the server's files as they are at this
// moment: the teammate's client keeps names and attributes for a second.
const watchDir = "/watch"

func mountWatch(more ...string) {
	_ = unix.Unmount(watchDir, unix.MNT_DETACH)
	must(os.MkdirAll(watchDir, 0o755), "watch folder")
	cmd := exec.Command("juicefs", append([]string{"mount", "-d", "redis://admin@" + proxyAddr(), watchDir, "--cache-dir", "/var/watch-cache",
		"--cache-size", "512", "--free-space-ratio", "0.01", "--no-usage-report", "--no-bgjob", "--log", "/var/watch.log",
		"--enable-xattr", "--attr-cache", "0", "--entry-cache", "0", "--dir-entry-cache", "0"}, more...)...)
	cmd.Env = append(os.Environ(), "META_PASSWORD="+secret("admin.pass"))
	if out, err := cmd.CombinedOutput(); err != nil {
		fail("mount for the looks: %v: %s", err, lastLine(out))
	}
}

// saveInPlace is `cat > path`: empty the file, write it again, flush, close.
func saveInPlace(path string, body []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	if _, err = f.Write(body); err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

// looker looks at one file of the server every 100 ms.
type looker struct {
	mu    sync.Mutex
	ok    map[string]bool // what a look may see
	looks int
	bad   map[string]int
	stop  chan struct{}
	done  chan struct{}
}

// look: whole reads every byte, else a look is only the size.
func look(rel string, whole bool) *looker {
	k := &looker{ok: map[string]bool{}, bad: map[string]int{}, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(k.done)
		for tick := time.NewTicker(100 * time.Millisecond); ; {
			select {
			case <-k.stop:
				tick.Stop()
				return
			case <-tick.C:
			}
			seen := ""
			if fi, err := os.Stat(filepath.Join(watchDir, rel)); err != nil {
				seen = err.Error()
			} else if seen = fmt.Sprint(fi.Size(), " bytes"); whole {
				b, err := os.ReadFile(filepath.Join(watchDir, rel))
				if seen = fmt.Sprintf("%d bytes %.8s", len(b), sum(b)); err != nil {
					seen = err.Error()
				}
			}
			k.mu.Lock()
			if k.looks++; !k.ok[seen] {
				k.bad[seen]++
			}
			k.mu.Unlock()
		}
	}()
	return k
}

func (k *looker) allow(body []byte) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.ok[fmt.Sprintf("%d bytes %.8s", len(body), sum(body))] = true
	k.ok[fmt.Sprint(len(body), " bytes")] = true
}

func (k *looker) end() (looks, bad int, what string) {
	close(k.stop)
	<-k.done
	var seen []string
	for s, n := range k.bad {
		bad += n
		seen = append(seen, fmt.Sprintf("%d x %s", n, s))
	}
	sort.Strings(seen)
	return k.looks, bad, strings.Join(seen[:min(4, len(seen))], "; ")
}

// caseSaveInPlace: programs that empty a file of the server and write it again.
//
//   - 50 MB (`cat > film.mov`): the program must not wait for the server.
//   - A file of 1 MB, 20 times, while the server's file is looked at every 100 ms:
//     each look sees a whole version.
//   - 20 files that a teammate changes at the same moment: the teammate's stays, and
//     the save becomes a conflict copy.
//   - A file with a mode and an attribute keeps both.
//   - A line added to a file, and a change in its middle, for the time they take.
func caseSaveInPlace(l *lab, r *result) {
	mountWatch()
	defer func() { _ = unix.Unmount(watchDir, unix.MNT_DETACH) }()
	at := func(root, name string) string { return filepath.Join(root, l.dir, name) }
	put := func(name string, body []byte) {
		tmp := at(mate, name) + ".tmp"
		must(errors.Join(os.WriteFile(tmp, body, 0o644), os.Rename(tmp, at(mate, name))), "a file of the server")
	}
	whole := l.profile == "lan"
	const film = 50_000_000
	put("film.mov", content(1, film))
	put("note.txt", content(2, 900_000))
	put("big.log", content(3, 8*mib))
	put("tagged.sh", content(4, 50_000))
	must(errors.Join(os.Chmod(at(mate, "tagged.sh"), 0o750), unix.Setxattr(at(watchDir, "tagged.sh"), "user.tag", []byte("red"), 0)), "a mode and an attribute")
	teammates := 20
	for i := range teammates {
		put(fmt.Sprintf("theirs-%02d.txt", i), content(uint64(100+i), 40_000))
	}
	l.start(serverOpts{})
	l.visible(l.dir+"/film.mov", film)
	l.visible(fmt.Sprintf("%s/theirs-%02d.txt", l.dir, teammates-1), 40_000)
	time.Sleep(3 * time.Second)

	// The other ways to write first: nothing else uses the link then. The engine
	// without a mount cannot change a file of the server.
	for what, off := range map[string]int64{"line_added_s": 8 * mib, "change_in_the_middle_s": 4 * mib} {
		if l.arm == "direct" {
			break
		}
		var times []float64
		n := 5
		if whole {
			n = 40
		}
		for i := range n {
			begin := time.Now()
			err := l.rec.do(what, func() error {
				f, err := os.OpenFile(at(vol, "big.log"), os.O_WRONLY, 0)
				if err != nil {
					return err
				}
				_, err = f.WriteAt([]byte("one more line\n"), off+int64(14*i))
				return errors.Join(err, f.Sync(), f.Close())
			})
			if err != nil {
				r.check(fmt.Sprintf("%s %d", what, i), false, "%s", err)
			}
			times = append(times, time.Since(begin).Seconds())
		}
		sort.Float64s(times)
		r.set(what, round(times[len(times)/2]))
	}

	next := content(11, film-1_000_000)
	k := look(l.dir+"/film.mov", false)
	k.allow(content(1, film))
	k.allow(next)
	begin := time.Now()
	done := make(chan error, 1)
	go func() {
		done <- l.rec.do("cat > film.mov", func() error { return saveInPlace(at(vol, "film.mov"), next) })
	}()
	limit := l.hangLimit
	if l.seconds > 0 {
		limit = time.Duration(l.seconds) * time.Second
	}
	var err error
	select {
	case err = <-done:
	case <-time.After(limit):
		err = fmt.Errorf("not done after %.0f s", limit.Seconds())
	}
	took := time.Since(begin).Seconds()
	r.set("film_saved_s", round(took))
	r.check("50 MB: the program is done in 2 s", err == nil && took < 2, "%.2f s, %s", took, errText(err))
	drained := l.drained(5 * time.Minute)
	r.set("film_on_server_s", round(time.Since(begin).Seconds()))
	looks, bad, seen := k.end()
	r.check("50 MB: every look sees a whole file", bad == 0 && looks > 0, "%d of %d looks: %s", bad, looks, seen)
	got, n, serr := sumFile(at(mate, "film.mov"))
	r.check("50 MB: the server has the new file", drained == nil && got == sum(next), "%d bytes, %s %s", n, errText(serr), errText(drained))

	k = look(l.dir+"/note.txt", whole)
	k.allow(content(2, 900_000))
	saves := 20
	if !whole {
		saves = 5
	}
	var last []byte
	var times []float64
	for i := range saves {
		last = content(uint64(20+i), 700_000+rand.IntN(400_000))
		k.allow(last)
		begin := time.Now()
		err := l.rec.do("cat > note.txt", func() error { return saveInPlace(at(vol, "note.txt"), last) })
		times = append(times, time.Since(begin).Seconds())
		if err != nil {
			r.check(fmt.Sprintf("1 MB, save %d", i), false, "%s", err)
		}
		if i%4 != 3 { // some saves meet the one before in its upload
			_ = l.drained(time.Minute)
		} else {
			time.Sleep(time.Duration(rand.IntN(6500)) * time.Millisecond)
		}
	}
	drained = l.drained(l.drainLimit())
	time.Sleep(500 * time.Millisecond)
	looks, bad, seen = k.end()
	sort.Float64s(times)
	r.set("note_saved_median_s", round(times[len(times)/2]))
	r.set("note_saved_max_s", round(times[len(times)-1]))
	r.check("1 MB: every look sees a whole file", bad == 0 && looks > 0, "%d of %d looks: %s", bad, looks, seen)
	got, n, serr = sumFile(at(mate, "note.txt"))
	r.check("1 MB: the server has the last save", drained == nil && got == sum(last), "%d bytes, %s %s", n, errText(serr), errText(drained))

	last = content(5, 40_000)
	err = l.rec.do("cat > tagged.sh", func() error { return saveInPlace(at(vol, "tagged.sh"), last) })
	drained = l.drained(l.drainLimit())
	time.Sleep(1500 * time.Millisecond) // the teammate's client keeps attributes for a second
	got, n, serr = sumFile(at(mate, "tagged.sh"))
	r.check("a file with an attribute: the server has the new bytes", err == nil && drained == nil && got == sum(last), "%d bytes, %s %s %s", n, errText(err), errText(serr), errText(drained))
	tag := make([]byte, 10)
	n2, terr := unix.Getxattr(at(watchDir, "tagged.sh"), "user.tag", tag)
	fi, serr := os.Stat(at(mate, "tagged.sh"))
	r.check("its mode and attribute stay", serr == nil && fi.Mode().Perm() == 0o750 && string(tag[:max(n2, 0)]) == "red", "%v, %q, %s %s", fi, tag[:max(n2, 0)], errText(terr), errText(serr))

	kept, copied := 0, 0
	var wrong []string
	for i := range teammates {
		name, mine, theirs := fmt.Sprintf("theirs-%02d.txt", i), content(uint64(200+i), 30_000), content(uint64(300+i), 40_000)
		if err := l.rec.do("cat > "+name, func() error { return saveInPlace(at(vol, name), mine) }); err != nil {
			wrong = append(wrong, name+": "+err.Error())
		}
		if i%2 == 0 {
			put(name, theirs) // a new file at the name
		} else {
			must(os.WriteFile(at(mate, name), theirs, 0o644), "the teammate's save") // the same file, the same length
		}
	}
	drained = l.drained(l.drainLimit())
	entries, _ := os.ReadDir(filepath.Join(mate, l.dir))
	for i := range teammates {
		name, mine, theirs := fmt.Sprintf("theirs-%02d.txt", i), content(uint64(200+i), 30_000), content(uint64(300+i), 40_000)
		if got, _, _ := sumFile(at(mate, name)); got == sum(theirs) {
			kept++
		} else {
			wrong = append(wrong, name+" does not have the teammate's bytes")
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), strings.TrimSuffix(name, ".txt")+" (conflict ") {
				if got, _, _ := sumFile(at(mate, e.Name())); got == sum(mine) {
					copied++
				}
			}
		}
	}
	r.check("a teammate's change stays", kept == teammates, "%d of %d; %s", kept, teammates, strings.Join(wrong[:min(3, len(wrong))], "; "))
	r.check("the save is beside it", copied == teammates, "%d of %d", copied, teammates)
	l.rec.report(r)
	r.check("no error in a program", l.rec.errs == 0, "%d", l.rec.errs)
}

// caseKillSave: kill -9 the server at a random moment after a program has saved in
// place, and start it again. The server has the old file or the new one, whole, and
// this Mac has the new one. Only at level direct: the fuse mount needs macOS for a
// start after a kill.
func caseKillSave(l *lab, r *result) {
	rounds := 30
	if l.rounds != 10 {
		rounds = l.rounds
	}
	at := func(root string, i int) string { return filepath.Join(root, l.dir, fmt.Sprintf("save-%02d.bin", i)) }
	size := func(i int) int { return []int{60_000, 3 * mib, 20 * mib}[i%3] }
	for i := range rounds {
		must(os.WriteFile(at(mate, i), content(uint64(i), size(i)), 0o644), "a file of the server")
	}
	l.start(serverOpts{})
	other, lost, late := 0, 0, 0
	var what []string
	for i := range rounds {
		old, body := content(uint64(i), size(i)), content(uint64(500+i), size(i)-7777)
		l.visible(fmt.Sprintf("%s/save-%02d.bin", l.dir, i), int64(size(i)))
		must(l.rec.do("save", func() error { return saveInPlace(at(vol, i), body) }), "the save before the kill")
		// The upload starts 5 s after the last byte.
		wait := time.Duration(4500+rand.IntN(2500)) * time.Millisecond
		if i%5 == 0 {
			wait = 0
		}
		time.Sleep(wait)
		unmountVol()
		_ = l.server.Process.Signal(syscall.SIGKILL)
		<-l.exited
		l.server = nil
		eachProcess(func(pid, _ int, _, exe string) {
			if strings.HasPrefix(exe, binDir+"/") && pid != os.Getpid() {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		})
		time.Sleep(1500 * time.Millisecond) // the teammate's client keeps attributes for a second
		b, err := os.ReadFile(at(mate, i))
		state := "other"
		switch {
		case err == nil && sum(b) == sum(old):
			state = "old"
		case err == nil && sum(b) == sum(body):
			state, late = "new", late+1
		default:
			other++
			what = append(what, fmt.Sprintf("round %d: the server has %d bytes, %s", i, len(b), errText(err)))
		}
		l.start(serverOpts{})
		if state != "new" && !l.keeps(fmt.Sprintf("save-%02d.bin", i), body) {
			lost++
			what = append(what, fmt.Sprintf("round %d: the save is nowhere", i))
		}
	}
	r.set("on_server_at_the_kill", late)
	r.check("the server has a whole file after each kill", other == 0, "%d of %d other; %s", other, rounds, strings.Join(what[:min(5, len(what))], "; "))
	r.check("no save is lost", lost == 0, "%d of %d", lost, rounds)
}

// keeps reports whether the save gets to the server, or lies in a file of the
// spool that the app's list names.
func (l *lab) keeps(name string, body []byte) bool {
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(500 * time.Millisecond) {
		if got, _, err := sumFile(filepath.Join(mate, l.dir, name)); err == nil && got == sum(body) {
			return true
		}
		list, _ := httpGet("http://" + httpAddr + "/spool")
		if !strings.Contains(string(list), name) {
			continue
		}
		found := false
		_ = filepath.WalkDir(state+"/spool", func(p string, d os.DirEntry, err error) error {
			if err == nil && d.Type().IsRegular() && !found {
				got, _, _ := sumFile(p)
				found = got == sum(body)
			}
			return nil
		})
		if found {
			return true
		}
	}
	return false
}
