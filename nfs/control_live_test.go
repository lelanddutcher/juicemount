package nfs

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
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

// Messages of 70 KB, 300 KB and 1.9 MB, which the kernel hands on in parts.
// Every file is there with its bytes.
func TestControlLiveLargeMessages(t *testing.T) {
	mount := controlMount(t)
	ctl := sharedJFSControl(mount)
	if hold := os.Getenv("JM_TEST_CONTROL_HOLD"); hold != "" && hold != "none" {
		childShares(t, 20*time.Millisecond, 5*time.Millisecond)
	}
	dir := filepath.Join(mount, fmt.Sprintf("large-%d-%d", os.Getpid(), time.Now().UnixNano()))
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	parent := fi.Sys().(*syscall.Stat_t).Ino
	bad, messages := 0, 0
	start := time.Now()
	for round := 0; round < liveCount("JM_TEST_CONTROL_LARGE", 20); round++ {
		for _, sizes := range [][]int{{70_000}, {300_000}, {1 << 20, 850_000}} {
			var files []jfsNewFile
			for i, n := range sizes {
				files = append(files, jfsNewFile{parent: parent, name: fmt.Sprintf("%d-%d-%d", round, n, i), mode: 0o644, mtime: time.Now(), data: patternedPayload(n, byte(round+i))})
			}
			messages++
			res, err := ctl.createFiles(files)
			for i, f := range files {
				if err == nil {
					err = res[i].err
				}
				got, rerr := os.ReadFile(filepath.Join(dir, f.name))
				if err != nil || rerr != nil || !bytes.Equal(got, f.data) {
					if bad++; bad < 4 {
						t.Errorf("%d bytes: %v, %v, bytes equal %v", len(f.data), err, rerr, bytes.Equal(got, f.data))
					}
				}
			}
		}
	}
	t.Logf("LARGE messages=%d bad=%d short_only=%v ms_each=%.1f", messages, bad, ctl.onlyShort(), float64(time.Since(start).Milliseconds())/float64(messages))
	if ctl.onlyShort() {
		t.Error("this mount does not take long messages")
	}
}

// partedFile hands a write on in parts of 64 KiB, each at the place that at
// says, as a kernel might that numbers them in another way.
type partedFile struct {
	*os.File
	pos int64
	at  func(i int, off int64) int64
}

func (f *partedFile) Write(p []byte) (int, error) {
	for i, n := 0, 0; n < len(p); i, n = i+1, n+64<<10 {
		if _, err := f.WriteAt(p[n:min(len(p), n+64<<10)], f.at(i, f.pos+int64(n))); err != nil {
			return n, err
		}
	}
	f.pos += int64(len(p))
	return len(p), nil
}

func (f *partedFile) Read(p []byte) (int, error) {
	n, err := f.ReadAt(p, f.pos)
	f.pos += int64(n)
	return n, err
}

// The parts of a long message come in another way than juicefs expects. The
// uploads go in short messages and by the stage path, and all end.
func TestControlLivePartsNumberedOtherwise(t *testing.T) {
	mount := controlMount(t)
	for name, at := range notOnePart {
		t.Run(name, func(t *testing.T) {
			spool, d := newTestDrainer(t, DrainerConfig{})
			ctl := newJFSControl(mount)
			ctl.testOpen = func() (controlFile, uint64, error) {
				f, err := os.OpenFile(filepath.Join(mount, ".control"), os.O_RDWR, 0)
				if err != nil {
					return nil, 0, err
				}
				return &partedFile{File: f, at: at}, 1, nil
			}
			d.fuseRoot, d.direct, d.dirInodes = mount, newDirectPublisher(ctl), newDirInodePool(ctl)
			run := fmt.Sprintf("parts-%d-%d", os.Getpid(), time.Now().UnixNano())
			sizes := []int{100, 5_000, 70_000, 300_000, 1 << 20, 900_000}
			for i, n := range sizes {
				writeSpoolEntry(t, spool, fmt.Sprintf("/%s/f-%d", run, i), patternedPayload(n, byte(i+3)))
			}
			start := time.Now()
			drainAll(t, spool, d, len(sizes))
			for i, n := range sizes {
				if got, err := os.ReadFile(filepath.Join(mount, run, fmt.Sprintf("f-%d", i))); err != nil || !bytes.Equal(got, patternedPayload(n, byte(i+3))) {
					t.Errorf("%d bytes: %v", n, err)
				}
			}
			entries, _ := os.ReadDir(filepath.Join(mount, run))
			t.Logf("PARTS %q files=%d names=%d direct=%d short_only=%v seconds=%.1f", name, len(sizes), len(entries), d.metrics.DrainsDirect.Load(), ctl.onlyShort(), time.Since(start).Seconds())
			if len(entries) != len(sizes) || !ctl.onlyShort() {
				t.Fail()
			}
		})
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
