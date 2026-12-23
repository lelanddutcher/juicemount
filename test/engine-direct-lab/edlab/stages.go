//go:build linux

package main

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	stageRounds = 5
	stageFiles  = 6
	stageLimit  = time.Minute
)

// stagesOnServer lists the hidden files that uploads fill (nfs/stage_sweep.go).
func (l *lab) stagesOnServer() map[string]bool {
	found := map[string]bool{}
	_ = filepath.WalkDir(filepath.Join(mate, l.dir), func(p string, e fs.DirEntry, err error) error {
		if err == nil && strings.Contains(e.Name(), ".juicemount-streaming-drain-") {
			found[p] = true
		}
		return nil
	})
	return found
}

// caseStages stops everything at once in the middle of uploads, five times. A
// minute after each start no stage of the stopped process is on the server, and
// no name is listed with 0 bytes.
func caseStages(l *lab, r *result) {
	l.start(serverOpts{})
	var left, stopped, empty int
	var took []float64
	for round := range stageRounds {
		dir := filepath.Join(l.dir, fmt.Sprintf("round%d", round+1))
		must(os.MkdirAll(filepath.Join(vol, dir), 0o755), "folder")
		var wg sync.WaitGroup
		for i := range stageFiles {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = l.copyIn(filepath.Join(vol, dir, fmt.Sprintf("clip%d.mov", i)), uint64(100*round+i), 48*mib)
			}()
		}
		wg.Wait()
		var old map[string]bool
		for end := time.Now().Add(30 * time.Second); time.Now().Before(end) && len(old) == 0; time.Sleep(20 * time.Millisecond) {
			old = l.stagesOnServer()
		}
		unmountVol()
		_ = l.server.Process.Kill()
		<-l.exited
		l.server = nil
		cleanProcesses()
		time.Sleep(3 * time.Second) // the teammate sees what the stop left
		old = l.stagesOnServer()
		stopped += len(old)
		l.start(serverOpts{})
		begin, rest := time.Now(), len(old)
		for rest > 0 && time.Since(begin) < stageLimit {
			time.Sleep(250 * time.Millisecond)
			now := l.stagesOnServer()
			rest = 0
			for p := range old {
				if now[p] {
					rest++
				}
			}
		}
		left += rest
		took = append(took, round1(time.Since(begin).Seconds()))
		names, err := os.ReadDir(filepath.Join(vol, dir))
		must(err, "list the folder")
		for _, e := range names {
			if fi, err := e.Info(); err == nil && fi.Size() == 0 {
				empty++
			}
		}
		logf("round %d: %d stages after the stop, %d left; %+v", round+1, len(old), rest, l.spoolStatus())
	}
	r.set("stages_after_the_stops", stopped)
	r.set("gone_after_s", took)
	r.set("set_aside", l.spoolStatus().Failed)
	r.check("the stops left stages", stopped > 0, "%d", stopped)
	r.check("no stage a minute after a start", left == 0, "%d left", left)
	r.check("no name with 0 bytes", empty == 0, "%d", empty)
	err := l.drained(3 * time.Minute)
	r.check("the finished copies uploaded", err == nil, "%v", err)
	rest := len(l.stagesOnServer())
	r.check("no stage at the end", rest == 0, "%d", rest)
}

func round1(v float64) float64 { return float64(int(v*10)) / 10 }
