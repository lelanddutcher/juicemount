//go:build linux

package main

import (
	"encoding/json"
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

type failedList struct {
	Items []struct {
		Path string `json:"path"`
		Kind string `json:"kind"`
		Size int64  `json:"size"`
	} `json:"items"`
}

func (l *lab) failedSaves() (list failedList) {
	b, err := httpGet("http://" + httpAddr + "/spool-recover?action=clear-failed")
	must(err, "list the failed saves")
	_ = json.Unmarshal(b, &list) // an older app answers with a number; the list stays empty
	return list
}

// caseStages stops the app at once in the middle of uploads, five times. A
// minute after each start no stage of the stopped process is on the server, and
// no name is listed with 0 bytes. At the end every finished copy is on the
// server or, after "Save to this Mac", whole in the home folder.
//
// It runs the app's own library (jmapp): its uploader starts before the volume
// is there, and cmd/jm5 does not.
func caseStages(l *lab, r *result) {
	const cacheMiB = 1000
	const each = 48 * mib
	want := map[string]string{} // the copies that ended without an error
	var mu sync.Mutex
	l.startApp(cacheMiB)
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
				name, seed := filepath.Join(dir, fmt.Sprintf("clip%d.mov", i)), uint64(100*round+i)
				if l.copyIn(filepath.Join(vol, name), seed, each) == nil {
					mu.Lock()
					defer mu.Unlock()
					want[name] = sum(content(seed, each))
				}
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
		l.startApp(cacheMiB)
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

	list, wrongSize := l.failedSaves(), 0
	for _, f := range list.Items {
		if f.Kind != "kept" || f.Size != each {
			wrongSize++
		}
	}
	r.check("every set-aside save is listed with its size", wrongSize == 0 && len(list.Items) == l.spoolStatus().Failed, "%+v", list.Items)
	err = post("http://" + httpAddr + "/spool-recover?action=save-kept")
	r.check("the set-aside saves go to this Mac", err == nil, "%v", err)
	r.set("saved_to_this_mac", len(list.Items))
	after := l.spoolStatus().Failed
	r.check("nothing is set aside any more", after == 0, "%d", after)
	folders, _ := filepath.Glob(filepath.Join(state, "JuiceMount files kept from lab", "*"))
	missing, twice := 0, 0
	for name, hash := range want {
		places := 0
		for _, root := range append(folders, mate) {
			if b, err := os.ReadFile(filepath.Join(root, name)); err == nil && sum(b) == hash {
				places++
			}
		}
		switch places {
		case 0:
			missing++
			logf("%s is nowhere", name)
		case 1:
		default:
			twice++
		}
	}
	r.set("finished_copies", len(want))
	r.check("every finished copy is whole in one place", missing == 0 && twice == 0, "%d missing, %d in both", missing, twice)
}

func round1(v float64) float64 { return float64(int(v*10)) / 10 }
