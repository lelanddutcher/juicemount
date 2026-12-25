//go:build linux

package main

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// The cases that kill the server itself (jm5), not its helper. The kernel's
// NFS mount stays: it is a hard mount, so every call waits for the server and
// goes on when it is back.

// A starter starts the server from a process that has no file of the volume
// open. This program cannot do it itself while applications copy: a new process
// gets a copy of every open file, the kernel flushes each one when the new
// program begins, and a flush of a file on the volume waits for the server
// that is about to start. On a Mac the system starts the service, so there it
// cannot happen.
type starter struct {
	in  io.WriteCloser
	out *bufio.Reader
	cmd *exec.Cmd
}

func newStarter() *starter {
	cmd := exec.Command("/bin/sh")
	in, err := cmd.StdinPipe()
	must(err, "starter")
	out, err := cmd.StdoutPipe()
	must(err, "starter")
	cmd.Stderr = os.Stderr
	must(cmd.Start(), "starter")
	return &starter{in: in, out: bufio.NewReader(out), cmd: cmd}
}

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// start runs cmd with its output appended to log, and returns its process id.
func (s *starter) start(cmd *exec.Cmd, log string) int {
	line := "cd " + shellQuote(cmd.Dir) + " && env -i"
	for _, kv := range cmd.Env {
		line += " " + shellQuote(kv)
	}
	for _, arg := range cmd.Args {
		line += " " + shellQuote(arg)
	}
	line += " >>" + shellQuote(log) + " 2>&1 </dev/null & echo $!\n"
	_, err := io.WriteString(s.in, line)
	must(err, "starter")
	answer, err := s.out.ReadString('\n')
	must(err, "starter")
	pid, err := strconv.Atoi(strings.TrimSpace(answer))
	must(err, "starter: "+answer)
	return pid
}

func (s *starter) close() {
	if s != nil {
		_ = s.in.Close()
		_ = s.cmd.Wait()
	}
}

// alive reports whether any thread of process pid still runs. The process is
// not gone when its first thread is: a thread that is inside a long flush of
// the disk ends only when the flush does, and until then the process keeps
// its lock on the database. A start that comes earlier is refused ("metadata
// store already open"). macOS starts the service again when the whole process
// has ended.
func alive(pid int) bool {
	tasks, err := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid))
	if err != nil {
		return false
	}
	for _, t := range tasks {
		stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/task/%s/stat", pid, t.Name()))
		if err != nil {
			continue
		}
		after := stat[bytes.LastIndexByte(stat, ')')+1:]
		if len(after) < 2 || (after[1] != 'Z' && after[1] != 'X') {
			return true
		}
	}
	return false
}

// killServer ends jm5 as a crash does and starts it again on the same state
// after `down`. It returns how long the volume was away: until the server
// answered a call that the kernel cannot answer from its own memory, and until
// a file read through it.
func (l *lab) killServer(down time.Duration) (answer, read time.Duration) {
	begin := time.Now()
	_ = syscall.Kill(l.serverPid(), syscall.SIGKILL)
	<-l.exited
	l.worstExit = max(l.worstExit, time.Since(begin)) // how long the killed process took to end
	time.Sleep(down)
	if l.arm == "fuse" {
		l.dropFuse()
	}
	l.launch(serverOpts{})
	// A dead mount answers with an error at once and for ever: give up after 60 s.
	limit := begin.Add(down + 60*time.Second)
	var st unix.Statfs_t
	for unix.Statfs(vol, &st) != nil && time.Now().Before(limit) {
		time.Sleep(50 * time.Millisecond)
	}
	answer = time.Since(begin)
	for time.Now().Before(limit) {
		if _, err := readUncached(vol + "/fixture/ready.txt"); err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	return answer, time.Since(begin)
}

// dropFuse takes away the mount that a killed server left, with its process. In the app
// the helper does it; the server alone does not start beside it.
func (l *lab) dropFuse() {
	eachProcess(func(pid, _ int, _, exe string) {
		if exe == binDir+"/juicefs" {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	for _, m := range fuseMounts() {
		_ = unix.Unmount(m, unix.MNT_DETACH)
	}
	must(errors.Join(os.RemoveAll(state+"/fuse.generations"), os.RemoveAll(state+"/fuse.generations.anchor")), "take the old mount away")
}

// copySizes are the sizes of a copy of n files, 4 KB to `largest`: mostly small
// files, some clips and one large one, as a card of footage has.
func copySizes(n int, largest int) []int {
	sizes := make([]int, n)
	for i := range sizes {
		switch {
		case i == n/2:
			sizes[i] = largest
		case i%50 == 7:
			sizes[i] = min(largest, 256*mib)
		case i%8 == 3:
			sizes[i] = min(largest, (32+(i*37)%97)*mib)
		case i%4 == 1:
			sizes[i] = (1+(i*13)%16)*mib + 4096*(i%3)
		default:
			sizes[i] = 4096 + (i*7919)%(252<<10)
		}
	}
	return sizes
}

// appSave replaces path in the way of one real program (how they were recorded
// on a Mac: write beside the file, move the old one away, move the new one in).
func (l *lab) appSave(style int, path string, body []byte, later *sync.WaitGroup) error {
	name := strings.TrimPrefix(path, vol+"/")
	do := func(what string, f func() error) error { return l.rec.do(what+" "+name, f) }
	_, statErr := os.Stat(path)
	had := statErr == nil
	switch style % 4 {
	case 0: // a new file beside it, fsync, rename over the old one
		return l.save(path, body)
	case 1: // Blender: proj.blend@, the old one to proj.blend1, the new one in place
		if err := do("blender: write", func() error { return os.WriteFile(path+"@", body, 0o644) }); err != nil {
			return err
		}
		if had {
			if err := do("blender: keep the old one", func() error { return os.Rename(path, path+"1") }); err != nil {
				return err
			}
		}
		return do("blender: move in place", func() error { return os.Rename(path+"@", path) })
	default: // TextEdit and Preview: a folder for the new file, the old one aside, delete it
		tmpDir := fmt.Sprintf("%s.sb-%08x", path, uint32(time.Now().UnixNano()))
		if err := do("textedit: folder", func() error { return os.Mkdir(tmpDir, 0o755) }); err != nil {
			return err
		}
		tmp := filepath.Join(tmpDir, filepath.Base(path))
		if err := do("textedit: write", func() error { return writeSynced(tmp, body) }); err != nil {
			return err
		}
		aside := tmpDir + "-old"
		if had {
			if err := do("textedit: the old one aside", func() error { return os.Rename(path, aside) }); err != nil {
				return err
			}
		}
		if err := do("textedit: move in place", func() error { return os.Rename(tmp, path) }); err != nil {
			return err
		}
		if err := do("textedit: remove the folder", func() error { return os.Remove(tmpDir) }); err != nil {
			return err
		}
		if !had {
			return nil
		}
		remove := func() error { return do("textedit: delete the old one", func() error { return os.Remove(aside) }) }
		if style%4 == 2 {
			return remove()
		}
		later.Add(1) // Preview keeps the old file open and deletes it seconds later
		go func() { defer later.Done(); time.Sleep(8 * time.Second); _ = remove() }()
		return nil
	}
}

// caseCrash: kill -9 the server every 30 s while a file manager copies a card
// of files, programs save projects and a render writes one file for minutes.
// macOS starts the service again; here the lab does, after 2 s.
func caseCrash(l *lab, r *result) {
	length, files, largest, saves := l.timed(120), 40, 256*mib, 40
	if l.long {
		length, files, largest, saves = l.timed(600), 200, 1024*mib, 100
	}
	if l.files > 0 {
		files = l.files
	}
	l.uploads = 15 * time.Minute
	l.starter = newStarter()
	l.start(serverOpts{})
	dir := filepath.Join(vol, l.dir)
	want := expected{}
	var mu sync.Mutex
	var wg, later sync.WaitGroup
	begin := time.Now()
	end := begin.Add(length)

	// The copy: two files at a time, like Finder; a "._" file beside every fourth.
	sizes := copySizes(files, largest)
	var copied atomic.Int64
	must(os.MkdirAll(filepath.Join(dir, "card", "clips"), 0o755), "copy folder")
	next := make(chan int)
	go func() {
		for i := range sizes {
			next <- i
		}
		close(next)
	}()
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				rel := fmt.Sprintf("%s/card/clips/c%03d.mov", l.dir, i)
				if i%4 == 0 {
					side := fmt.Sprintf("%s/card/clips/._c%03d.mov", l.dir, i)
					if l.rec.do("copy: sidecar "+side, func() error { return os.WriteFile(filepath.Join(vol, side), content(uint64(5000+i), 4096), 0o644) }) == nil {
						mu.Lock()
						want.set(side, sum(content(uint64(5000+i), 4096)))
						mu.Unlock()
					}
				}
				if l.copyIn(filepath.Join(vol, rel), uint64(1000+i), sizes[i]) == nil {
					copied.Add(1)
					mu.Lock()
					want.set(rel, sum(content(uint64(1000+i), sizes[i])))
					mu.Unlock()
				}
			}
		}()
	}

	// The saves: four programs, each with its own way, over 8 project files.
	var saved atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		gap := length * 9 / 10 / time.Duration(saves)
		for i := 0; i < saves; i++ {
			time.Sleep(time.Until(begin.Add(time.Duration(i) * gap)))
			style := i % 4
			name := fmt.Sprintf("%s/project-%d-%d.prproj", l.dir, style, (i/4)%2)
			body := content(uint64(20_000+i), 48<<10+i*512)
			err := l.appSave(style, filepath.Join(vol, name), body, &later)
			mu.Lock()
			if err == nil {
				saved.Add(1)
				want.set(name, sum(body))
			} else if _, had := want[name]; had {
				want.or(name, sum(body))
			}
			mu.Unlock()
		}
	}()

	// The render: one file, 1 MiB five times a second, no fsync; at the end the
	// header is written again, as a movie file's index is.
	var rendered atomic.Int64
	renderRel := l.dir + "/render.mov"
	renderOK := false
	wg.Add(1)
	go func() {
		defer wg.Done()
		path := filepath.Join(vol, renderRel)
		var f *os.File
		if l.rec.do("render: create", func() (err error) { f, err = os.Create(path); return }) != nil {
			return
		}
		buf := make([]byte, mib)
		var err error
		n := uint64(0)
		for ; time.Now().Before(end.Add(-5*time.Second)) && err == nil; n++ {
			fill(buf, 777, n)
			err = l.rec.do("render: write", func() error { _, err := f.WriteAt(buf, int64(n)*mib); return err })
			// Apple's client sends a full block at once; the Linux client keeps
			// it up to 30 s. Start the block's way to the server now, without
			// waiting for it and without a COMMIT.
			_ = unix.SyncFileRange(int(f.Fd()), int64(n)*mib, mib, unix.SYNC_FILE_RANGE_WRITE)
			rendered.Add(mib)
			time.Sleep(200 * time.Millisecond)
		}
		if err == nil {
			fill(buf, 778, 0)
			err = l.rec.do("render: write the header", func() error { _, err := f.WriteAt(buf[:4096], 0); return err })
		}
		if cerr := l.rec.do("render: close", f.Close); err != nil || cerr != nil {
			return
		}
		body := make([]byte, 0, int(n)*mib)
		for i := uint64(0); i < n; i++ {
			fill(buf, 777, i)
			body = append(body, buf...)
		}
		fill(buf, 778, 0)
		copy(body, buf[:4096])
		mu.Lock()
		want.set(renderRel, sum(body))
		mu.Unlock()
		renderOK = true
	}()

	// The crashes.
	kills, worstAnswer, worstRead := 0, time.Duration(0), time.Duration(0)
	var backs []string
	for at := 10 * time.Second; at < length-5*time.Second && !l.again; at += 30 * time.Second { // -again: no kill, to compare
		time.Sleep(time.Until(begin.Add(at)))
		answer, read := l.killServer(2 * time.Second)
		kills++
		worstAnswer, worstRead = max(worstAnswer, answer), max(worstRead, read)
		backs = append(backs, fmt.Sprintf("%.1f", read.Seconds()))
		logf("killed the server; it answered after %.1f s and read after %.1f s", answer.Seconds(), read.Seconds())
	}
	done := make(chan struct{})
	go func() { wg.Wait(); later.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Until(end) + 20*time.Minute):
	}
	r.set("kills", kills)
	r.set("back_s", strings.Join(backs, " "))
	r.set("worst_answer_s", round(worstAnswer.Seconds()))
	r.set("worst_back_s", round(worstRead.Seconds()))
	r.set("worst_exit_s", round(l.worstExit.Seconds()))
	r.set("copies", copied.Load())
	r.set("saves", saved.Load())
	r.set("render_mib", rendered.Load()/mib)
	r.set("copy_s", round(time.Since(begin).Seconds()))
	r.check("the server was killed", kills > 0 || l.again, "%d kills", kills)
	r.check("the volume was back within 10 s each time", worstRead <= 10*time.Second, "worst %.1f s (answers after %.1f s)", worstRead.Seconds(), worstAnswer.Seconds())
	r.check("every file copied", copied.Load() == int64(files), "%d of %d", copied.Load(), files)
	r.check("every save done", saved.Load() == int64(saves), "%d of %d", saved.Load(), saves)
	r.check("the render ended", renderOK, "%d MiB written", rendered.Load()/mib)
	l.rec.noErrors(r)
	l.rec.noHang(r)
	mu.Lock()
	defer mu.Unlock()
	l.throughMount(r, want)
	l.compare(r, "equal checksums on the server", want)
	r.check("no conflict copies", r.Numbers["conflict_copies"] == nil, "%v", r.Numbers["conflict_copies"])
	s := l.spoolStatus()
	r.set("set_aside", s.Failed)
	r.check("nothing set aside", s.Failed == 0, "%d files", s.Failed)
	l.rec.report(r)
}

// throughMount reads every file back through the volume, past the kernel's pages.
func (l *lab) throughMount(r *result, want expected) {
	var bad []string
	for rel, ok := range want {
		got, _, err := sumFile(filepath.Join(vol, rel))
		if err != nil {
			bad = append(bad, err.Error())
		} else if !contains(ok, got) {
			bad = append(bad, rel+" holds other bytes")
		}
	}
	detail := fmt.Sprintf("%d files, %d wrong", len(want), len(bad))
	if len(bad) > 0 {
		detail += ": " + strings.Join(bad[:min(3, len(bad))], "; ")
	}
	r.check("every file is in its folder with the right bytes", len(bad) == 0, "%s", detail)
}

// caseCrashDone: four copies of 100 MB end, and the server is killed two
// seconds later, before it has closed their saves. The measured fault of
// 2026-12-23: three of four were gone from the folder after the start.
// With -again the mount is taken away too, as the app does today after a crash
// and as a restart of the machine does: no program can send anything again.
func caseCrashDone(l *lab, r *result) {
	l.uploads = 5 * time.Minute
	l.starter = newStarter()
	l.start(serverOpts{})
	want := expected{}
	size := 100 * mib
	for i := 0; i < 4; i++ {
		rel := fmt.Sprintf("%s/f%d.mov", l.dir, i)
		if l.copyIn(filepath.Join(vol, rel), uint64(300+i), size) == nil {
			want.set(rel, sum(content(uint64(300+i), size)))
		}
	}
	side := l.dir + "/new folder"
	_ = l.rec.do("mkdir", func() error { return os.Mkdir(filepath.Join(vol, side), 0o755) })
	moved := side + "/renamed.mov"
	_ = l.rec.do("rename", func() error { return os.Rename(filepath.Join(vol, l.dir, "f3.mov"), filepath.Join(vol, moved)) })
	want[moved] = want[l.dir+"/f3.mov"]
	delete(want, l.dir+"/f3.mov")
	r.check("four copies ended without an error", len(want) == 4, "%d of 4", len(want))
	time.Sleep(l.settle)
	r.set("still_writing_at_the_kill", l.spoolStatus().Files)
	if l.again {
		_ = syscall.Kill(l.serverPid(), syscall.SIGKILL)
		<-l.exited
		unmountVol()
		cleanProcesses()
		begin := time.Now()
		l.start(serverOpts{})
		r.set("back_s", round(time.Since(begin).Seconds()))
	} else {
		_, read := l.killServer(2 * time.Second)
		r.set("back_s", round(read.Seconds()))
	}
	if entries, err := os.ReadDir(filepath.Join(vol, l.dir)); err == nil {
		r.set("listed_after_the_start", len(entries))
	}
	l.rec.noErrors(r)
	l.throughMount(r, want)
	if _, err := os.Stat(filepath.Join(vol, l.dir, "f3.mov")); !errors.Is(err, syscall.ENOENT) {
		r.check("the renamed file is not at its old name", false, "%v", err)
	}
	l.compare(r, "equal checksums on the server", want)
	r.check("no conflict copies", r.Numbers["conflict_copies"] == nil, "%v", r.Numbers["conflict_copies"])
	s := l.spoolStatus()
	r.set("set_aside", s.Failed)
	r.check("nothing set aside", s.Failed == 0, "%d files", s.Failed)
	l.rec.report(r)
}

// caseSpeed: what crash safety costs. Five rounds of 300 small files (4 KB to
// 64 KB, one after another, as a file manager copies them) and of one file of
// 1 GiB. The numbers are files per second and MiB per second until close
// returns; the upload is not part of them.
func caseSpeed(l *lab, r *result) {
	l.uploads = 10 * time.Minute
	l.start(serverOpts{})
	rounds := 5
	var small, large, saves []float64
	want := expected{}
	for round := 0; round < rounds; round++ {
		dir := fmt.Sprintf("%s/small-%d", l.dir, round)
		must(os.MkdirAll(filepath.Join(vol, dir), 0o755), "folder")
		begin := time.Now()
		for i := 0; i < 300; i++ {
			size := 4096 + (i*7919)%(60<<10)
			if err := l.copyIn(filepath.Join(vol, dir, fmt.Sprintf("s%03d.jpg", i)), uint64(round*1000+i), size); err != nil {
				fail("small copy: %v", err)
			}
		}
		small = append(small, 300/time.Since(begin).Seconds())
		begin = time.Now()
		for i := 0; i < 50; i++ {
			if err := l.save(filepath.Join(vol, dir, "project.prproj"), content(uint64(i), 64<<10)); err != nil {
				fail("save: %v", err)
			}
		}
		saves = append(saves, 50/time.Since(begin).Seconds())
		rel := fmt.Sprintf("%s/large-%d.mov", l.dir, round)
		begin = time.Now()
		if err := l.copyIn(filepath.Join(vol, rel), uint64(9000+round), 1024*mib); err != nil {
			fail("large copy: %v", err)
		}
		large = append(large, 1024/time.Since(begin).Seconds())
		if round == 0 {
			want.set(rel, sum(content(9000, 1024*mib)))
		}
		logf("round %d: %.0f small files/s, %.0f saves/s, %.0f MiB/s", round, small[round], saves[round], large[round])
		if err := l.drained(l.uploads); err != nil {
			fail("%v", err)
		}
	}
	set := func(name string, v []float64) {
		s := spread(v)
		r.set(name+"_median", round(s[1]))
		r.set(name+"_min", round(s[0]))
		r.set(name+"_max", round(s[2]))
		r.set(name+"_all", fmt.Sprintf("%.1f", v))
	}
	set("small_files_per_s", small)
	set("saves_per_s", saves)
	set("large_mib_per_s", large)
	l.rec.noErrors(r)
	l.compare(r, "equal checksums on the server", want)
	l.rec.report(r)
}
