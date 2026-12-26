//go:build linux

package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// editor is a program that moves the old file away before it gives its name to the
// new one.
type editor struct {
	name string
	save func(dir string, n int, body []byte) error // the calls of the program, in its order
}

var editors = []editor{
	// NAME.sb-N is the old file, and goes at the end. macOS moves the "._" file along.
	{"letter.rtf", func(dir string, n int, body []byte) error {
		x := filepath.Join(dir, "letter.rtf")
		tmp, old := fmt.Sprintf("%s.sb-%04x-new", x, n), fmt.Sprintf("%s.sb-%04x-old", x, n)
		side := func(p string) string { return filepath.Join(filepath.Dir(p), "._"+filepath.Base(p)) }
		return inOrder(
			func() error { return writeSynced(tmp, body) },
			func() error { return os.Rename(x, old) },
			func() error { return os.Rename(side(x), side(old)) },
			func() error { return os.Rename(tmp, x) },
			func() error { return writeSynced(side(x), content(uint64(n), 4096)) },
			func() error { return os.Remove(old) },
			func() error { return os.Remove(side(old)) })
	}},
	// The program has the old file open all the time, so the kernel gives it a hidden
	// name instead of the delete, and deletes that when the program closes the file.
	{"scan.pdf", func(dir string, n int, body []byte) error {
		x := filepath.Join(dir, "scan.pdf")
		tmp, old := fmt.Sprintf("%s.sb-%04x-new", x, n), fmt.Sprintf("%s.sb-%04x-old", x, n)
		open, err := os.Open(x)
		if err != nil {
			return err
		}
		return inOrder(
			func() error { return writeSynced(tmp, body) },
			func() error { return os.Rename(x, old) },
			func() error { return os.Rename(tmp, x) },
			func() error { return os.Remove(old) },
			open.Close)
	}},
	// NAME1 is the version before, and stays.
	{"scene.blend", func(dir string, _ int, body []byte) error {
		x := filepath.Join(dir, "scene.blend")
		return inOrder(
			func() error { return writeSynced(x+"@", body) },
			func() error { return os.Rename(x, x+"1") },
			func() error { return os.Rename(x+"@", x) })
	}},
}

// stepTimes keeps the slowest call of the saves.
var stepTimes struct {
	sync.Mutex
	longest time.Duration
	which   string
}

func inOrder(steps ...func() error) error {
	for i, f := range steps {
		begin := time.Now()
		err := f()
		stepTimes.Lock()
		if took := time.Since(begin); took > stepTimes.longest {
			stepTimes.longest, stepTimes.which = took, fmt.Sprintf("call %d of %d at %s", i+1, len(steps), begin.UTC().Format("15:04:05.000"))
		}
		stepTimes.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// caseOfflineMove: TextEdit, Preview and Blender save over files of the server while
// the link is cut. The first save is before the app knows it. With -again the app is
// killed in the middle and starts without a link. Then the link is back.
//
// A file of the server that only gets another name stays readable from this Mac's
// cache. Every save works, each one after the first in half a second, and a minute after the
// link is back the server has exactly what the programs made.
func caseOfflineMove(l *lab, r *result) {
	cut := 40 * time.Second
	if l.seconds > 0 {
		cut = time.Duration(l.seconds) * time.Second
	}
	rounds := min(l.rounds, 5)
	l.startApp(4000) // cmd/jm5 does not start without a link
	dir := filepath.Join(vol, l.dir)
	want := map[string][]byte{"letter.rtf": nil, "scan.pdf": nil, "scene.blend": nil, "scene.blend1": nil, "._letter.rtf": nil, "clip-0.mov": nil}
	for name := range want {
		want[name] = content(uint64(len(name)), 60_000)
		must(writeSynced(filepath.Join(dir, name), want[name]), "a file of the server")
	}
	must(l.drained(l.drainLimit()), "the first upload")
	time.Sleep(3 * time.Second) // the list of the server's files is up to date

	var mu sync.Mutex
	var failed, saves int
	var slowest, first, right time.Duration
	var said []string
	n := 0
	// save lets every program save once, side by side.
	save := func(when string) (took time.Duration) {
		n++
		var all sync.WaitGroup
		for i, e := range editors {
			body := content(uint64(10_000*n+i), 50_000+1000*n+i)
			all.Go(func() {
				begin := time.Now()
				err := within(5*time.Minute, e.name, func() error { return l.rec.do("save "+e.name, func() error { return e.save(dir, n, body) }) })
				mu.Lock()
				defer mu.Unlock()
				saves++
				took = max(took, time.Since(begin))
				if err != nil {
					failed++
					said = append(said, fmt.Sprintf("%s, %s: %s", e.name, when, errText(err)))
					return
				}
				if e.name == "scene.blend" {
					want["scene.blend1"] = want[e.name]
				} else if e.name == "letter.rtf" {
					want["._letter.rtf"] = content(uint64(n), 4096)
				}
				want[e.name] = body
			})
		}
		all.Wait()
		return took
	}
	shown := func(when string) {
		for name, body := range want {
			got, err := readUncached(filepath.Join(dir, name))
			if err != nil || !bytes.Equal(got, body) {
				r.check("this Mac shows its own work "+when, false, "%s: %d bytes, %s", name, len(got), errText(err))
			}
		}
	}

	wrong, wrongNames, copies := 0, map[string]bool{}, 0
	if l.peer {
		_ = os.RemoveAll(peerDir)
		must(os.MkdirAll(peerDir, 0o755), "the peer's folder")
	}
	peerSaves, peerLost := 0, []string{}
	for turn := 1; turn <= rounds; turn++ {
		if l.peer {
			must(peerWrite(turn, "ask", peerAsk{Dir: l.dir, Most: 4, Also: []string{"scene.blend", "letter.rtf"}}), "ask the peer")
		}
		for name := range want { // this Mac has the bytes of the server's files
			_, _ = readUncached(filepath.Join(dir, name))
		}
		l.link(false)
		begin := time.Now()
		known := make(chan struct{})
		go func() {
			for !l.offline() && time.Since(begin) < 3*time.Minute {
				time.Sleep(200 * time.Millisecond)
			}
			close(known)
		}()
		first = max(first, save("the first one"))
		<-known
		must(errIf(!l.offline(), "the app does not notice that the link is gone"), "offline")
		stepTimes.Lock()
		stepTimes.longest = 0 // the first save waits for the server
		stepTimes.Unlock()
		// A file that only gets another name: its bytes are the server's, and here.
		clip, moved := fmt.Sprintf("clip-%d.mov", turn-1), fmt.Sprintf("clip-%d.mov", turn)
		err := os.Rename(filepath.Join(dir, clip), filepath.Join(dir, moved))
		r.check("a file of the server gets another name", err == nil, "%s", errText(err))
		want[moved] = want[clip]
		delete(want, clip)
		for range 3 {
			slowest = max(slowest, save("offline"))
			time.Sleep(500 * time.Millisecond)
		}
		shown("offline")

		if l.again { // the app ends in the middle, and starts without a link
			l.startAgainOffline()
			shown("after a start without a link")
			for range 2 {
				slowest = max(slowest, save("after a start without a link"))
			}
		}
		if left := cut - time.Since(begin); left > 0 {
			time.Sleep(left)
		}
		shown("before the link is back")

		l.cut = true // the new server has the old cut
		l.link(true)
		if l.peer {
			err := l.drained(l.drainLimit())
			r.check("nothing waits after the link is back", err == nil, "%s", errText(err))
			time.Sleep(2 * time.Second) // the peer's own caches
			lost, saves := l.peerRound(turn, want)
			peerSaves += saves
			for _, what := range lost {
				peerLost = append(peerLost, fmt.Sprintf("round %d: %s", turn, what))
			}
			// The next round has the same files in another folder. This Mac keeps showing its
			// own bytes under a name whose save became a conflict copy.
			l.dir = fmt.Sprintf("%s-%d", strings.TrimSuffix(l.dir, fmt.Sprintf("-%d", turn-1)), turn)
			dir = filepath.Join(vol, l.dir)
			must(os.MkdirAll(dir, 0o755), "the next folder")
			for name := range want {
				must(writeSynced(filepath.Join(dir, name), want[name]), "a file of the server")
			}
			must(l.drained(l.drainLimit()), "the upload for the next round")
			time.Sleep(3 * time.Second)
			continue
		}
		back := time.Now()
		var state string
		for {
			var other []string
			state, other = l.serverHas(want)
			if state == "" && len(other) == 0 {
				right = max(right, time.Since(back))
				break
			}
			if time.Since(back) > time.Minute {
				wrong++
				for _, name := range other {
					wrongNames[name] = true
					if strings.Contains(name, " (conflict ") {
						copies++
					}
				}
				said = append(said, fmt.Sprintf("round %d: %s; other names: %s", turn, state, strings.Join(other, ", ")))
				break
			}
			time.Sleep(500 * time.Millisecond)
		}
		_ = l.drained(l.drainLimit())
		shown("after the link is back")
	}
	r.set("saves", saves)
	r.set("saves_failed", failed)
	r.set("first_save_s", round(first.Seconds()))
	r.set("slowest_later_save_s", round(slowest.Seconds()))
	r.set("slowest_call", fmt.Sprintf("%.3f s, %s", stepTimes.longest.Seconds(), stepTimes.which))
	r.set("server_right_after_s", round(right.Seconds()))
	r.set("rounds_wrong", fmt.Sprintf("%d of %d", wrong, rounds))
	r.set("conflict_copies", copies)
	if l.peer {
		r.set("teammate_saves", peerSaves)
		r.check("a teammate saved in between", peerSaves > 0, "%d", peerSaves)
		r.check("nothing is lost, and no technical name is left", len(peerLost) == 0, "%d: %s", len(peerLost), strings.Join(peerLost[:min(6, len(peerLost))], "; "))
	}
	r.check("every save works", failed == 0, "%d of %d failed; %s", failed, saves, strings.Join(said[:min(4, len(said))], "; "))
	r.check("each save after the first takes less than 0.5 s", slowest < 500*time.Millisecond, "%.2f s", slowest.Seconds())
	r.check("the server is right within 60 s in every round", wrong == 0, "%d of %d wrong; slowest %.1f s; %s", wrong, rounds, right.Seconds(), strings.Join(said, "; "))
	r.check("the server has no other name", len(wrongNames) == 0, "%d: %v", len(wrongNames), wrongNames)
	l.rec.report(r)
}

// startAgainOffline ends the app and starts it while the link is cut.
func (l *lab) startAgainOffline() {
	if l.arm == "direct" {
		_ = l.server.Process.Kill() // the app only, as in a crash
		<-l.exited
		l.server = nil
		unmountVol()
	} else {
		// Without a link the JuiceFS mount stays after a quit, and only the Mac's app
		// can take it over. So this is a quit and a restart of the machine.
		unmountVol()
		l.stop()
		cleanProcesses()
		must(errors.Join(os.RemoveAll(state+"/fuse.generations"), os.RemoveAll(state+"/fuse.generations.anchor")), "restart")
	}
	l.away = true
	l.startApp(4000)
	l.away = false
	l.untilOffline()
}

// untilOffline waits until the app knows that the link is cut.
func (l *lab) untilOffline() {
	for end := time.Now().Add(3 * time.Minute); !l.offline(); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(end) {
			fail("the app does not notice that the link is gone")
		}
	}
}

func errIf(wrong bool, what string) error {
	if wrong {
		return errors.New(what)
	}
	return nil
}

// serverHas compares the server's folder with want: "" when each file is right, and
// the names that nobody asked for.
func (l *lab) serverHas(want map[string][]byte) (bad string, other []string) {
	entries, err := os.ReadDir(filepath.Join(mate, l.dir))
	if err != nil {
		return err.Error(), nil
	}
	for _, e := range entries {
		if _, ok := want[e.Name()]; !ok {
			other = append(other, e.Name())
		}
	}
	for name, body := range want {
		if got, _, err := sumFile(filepath.Join(mate, l.dir, name)); err != nil {
			bad += name + " is not there; "
		} else if got != sum(body) {
			bad += name + " has other bytes; "
		}
	}
	return bad, other
}
