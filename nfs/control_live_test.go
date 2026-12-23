package nfs

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// The tests here need a private juicefs mount (JM_TEST_CONTROL_MOUNT): on
// Linux test/control-answers/run.sh makes one that acts as on macOS, on a Mac
// it is a real one. They make files on it.
func controlMount(t *testing.T) string {
	mount := os.Getenv("JM_TEST_CONTROL_MOUNT")
	if mount == "" {
		t.Skip("JM_TEST_CONTROL_MOUNT is not set")
	}
	if _, err := os.Lstat(filepath.Join(mount, ".control")); err != nil {
		t.Fatal(err)
	}
	return mount
}

func liveCount(name string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return n
	}
	return def
}

// childShares starts a child every so often that shares the descriptor of an
// exchange, as a helper process of the app does until its exec, but for hold.
func childShares(t *testing.T, every, hold time.Duration) *atomic.Int64 {
	var started, last atomic.Int64
	var children sync.WaitGroup
	controlExchangeHook = func(cf controlFile) {
		f, ok := cf.(*os.File)
		now := time.Now().UnixNano()
		if at := last.Load(); !ok || now-at < int64(every) || !last.CompareAndSwap(at, now) {
			return
		}
		cmd := exec.Command("sleep", strconv.FormatFloat(hold.Seconds(), 'f', 3, 64))
		cmd.ExtraFiles = []*os.File{f}
		if err := cmd.Start(); err != nil {
			t.Error(err)
			return
		}
		started.Add(1)
		children.Add(1)
		go func() { defer children.Done(); _ = cmd.Wait() }()
	}
	t.Cleanup(func() { controlExchangeHook = nil; children.Wait() })
	return &started
}

// Eight threads of the app at once, on both control files, while children
// share descriptors: every exchange gets its own answer.
func TestControlLiveThreadsAtOnce(t *testing.T) {
	mount := controlMount(t)
	each := liveCount("JM_TEST_CONTROL_EXCHANGES", 10000) / 8
	shared, lane := sharedJFSControl(mount), refreshJFSControl(mount)
	// The first range of a brand-new volume is shorter: juicefs keeps 0 and 1.
	if _, _, err := shared.reserveInodes(3); err != nil {
		t.Fatal(err)
	}
	children, share := new(atomic.Int64), os.Getenv("JM_TEST_CONTROL_HOLD") != "none"
	if share {
		children = childShares(t, 5*time.Millisecond, 5*time.Millisecond)
	}
	var mu sync.Mutex
	given := map[uint64]bool{}
	var wrong, unknown atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for th := 0; th < 8; th++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				ctl, n := shared, uint32(1+(th+i)%3)
				if (th+i)%2 == 1 {
					ctl = lane
				}
				first, count, err := ctl.reserveInodes(n)
				if err != nil {
					if unknown.Add(1) < 4 {
						t.Logf("no answer: %v", err)
					}
					continue
				}
				mu.Lock()
				if count != n || given[first] {
					if wrong.Add(1) < 4 {
						t.Logf("asked for %d numbers, got %d from %d (given before: %v)", n, count, first, given[first])
					}
				}
				given[first] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	took := time.Since(start)
	t.Logf("THREADS exchanges=%d wrong=%d unknown=%d children=%d ms_each=%.3f", 8*each, wrong.Load(), unknown.Load(), children.Load(),
		float64(took.Microseconds())/1000/float64(4*each))
	if wrong.Load()+unknown.Load() > 0 || (share && children.Load() == 0) {
		t.Fail()
	}
}

// Many small new files through the app's uploader while a child is started
// every 100 ms: no conflict copy, no failed upload, one try each, and the
// direct way is still on.
func TestControlLiveSmallFiles(t *testing.T) {
	mount := controlMount(t)
	files := liveCount("JM_TEST_CONTROL_FILES", 12000)
	hold, _ := time.ParseDuration(os.Getenv("JM_TEST_CONTROL_HOLD")) // empty or none: no children
	spool, d := newTestDrainer(t, DrainerConfig{})
	ctl := sharedJFSControl(mount)
	d.fuseRoot, d.direct, d.dirInodes = mount, newDirectPublisher(ctl), newDirInodePool(ctl)
	run := fmt.Sprintf("live-%d-%d", os.Getpid(), time.Now().UnixNano())
	const folders = 24
	ids := make([]int64, files)
	for i := range ids {
		ids[i] = writeSpoolEntry(t, spool, fmt.Sprintf("/%s/%02d/clip-%d.txt", run, i%folders, i), fmt.Appendf(nil, "%s %d\n", run, i)).ID()
	}
	for i := 0; i < folders; i++ {
		if err := os.MkdirAll(filepath.Join(mount, run, fmt.Sprintf("%02d", i)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	children := new(atomic.Int64)
	if hold > 0 {
		children = childShares(t, 100*time.Millisecond, hold)
	}
	start := time.Now()
	d.Start()
	defer d.Stop(time.Minute)
	deadline := start.Add(5 * time.Minute)
	var done, failed int
	for done+failed < files && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		done, failed = liveStates(t, spool)
	}
	took := time.Since(start)
	conflicts, missing, wrong := 0, 0, 0
	seen := map[string]bool{}
	for i := 0; i < folders; i++ {
		dir := filepath.Join(mount, run, fmt.Sprintf("%02d", i))
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.Contains(e.Name(), "conflict") {
				conflicts++
			}
			seen[fmt.Sprintf("%02d/%s", i, e.Name())] = true
		}
	}
	for i := range ids {
		name := fmt.Sprintf("%02d/clip-%d.txt", i%folders, i)
		if !seen[name] {
			missing++
		} else if got, err := os.ReadFile(filepath.Join(mount, run, name)); err != nil || string(got) != fmt.Sprintf("%s %d\n", run, i) {
			wrong++
		}
	}
	direct, on := d.metrics.DrainsDirect.Load(), d.direct.available()
	t.Logf("FILES files=%d done=%d failed=%d conflict_copies=%d missing=%d wrong_bytes=%d direct=%d direct_on=%v children=%d seconds=%.2f files_per_s=%.0f",
		files, done, failed, conflicts, missing, wrong, direct, on, children.Load(), took.Seconds(), float64(files)/took.Seconds())
	if done != files || failed+conflicts+missing+wrong > 0 || direct != int64(files) || !on || (hold > 0 && children.Load() == 0) {
		t.Fail()
	}
}

func liveStates(t *testing.T, spool *SpoolStore) (done, failed int) {
	t.Helper()
	rows, err := spool.Meta().Owner().DB().Query(`SELECT drain_state, COUNT(*) FROM spool_entries GROUP BY drain_state`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var state string
		var n int
		if err := rows.Scan(&state, &n); err != nil {
			t.Fatal(err)
		}
		switch metadata.DrainState(state) {
		case metadata.DrainDone:
			done = n
		case metadata.DrainFailed:
			failed = n
		}
	}
	return done, failed
}
