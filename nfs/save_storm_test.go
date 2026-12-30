package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/lelanddutcher/juicemount/metadata"
)

// Apps save by writing "x.tmp" and "._x.tmp" and renaming both over "x" and
// "._x", again and again under the same names. Here the change feed reports
// each rename late, the last step of some uploads fails, some renames find that
// the mirror changed under them, and the drainer renames as macOS does. Another
// Mac saves some of the main files again, and its macOS then deletes the "._"
// file that was just uploaded here. Every save that was answered "done" must be on the volume whole,
// no name may stay held, and no call may be told to try later without end.
//
// The other Mac's file has a number of its own. When it comes while a rename of this Mac to
// that name hears "try later", the program has not seen it: the same length and date do not
// make it this Mac's upload (late_rename.go). It keeps the name then, and the save is in a
// conflict copy beside it. Only then is a conflict copy right, and both versions are there.
//
// JM_SAVE_STORM makes the run longer. JM_SAVE_STORM_REDIS (a redis:// URL) sends the events through a real server;
// without it the test applies them itself, as the feed does.
func TestSavesByRenameWithFeedEventsAndFailures(t *testing.T) {
	const giveUp = 20 * time.Second
	files, rounds, seed := 10, 2, 1
	if v := os.Getenv("JM_SAVE_STORM"); v != "" { // "40 13 5": 40 files and their "._" files, 13 rounds, failures drawn with seed 5
		if _, err := fmt.Sscan(v, &files, &rounds, &seed); err != nil {
			t.Fatal(err)
		}
	}
	jfs, spool, drainer, root := newSpoolWiredHandler(t)
	macRenames(t)
	t.Cleanup(func() { discardFailedNamespaceForTest(jfs.handler) })

	var failMu sync.Mutex
	failures := rand.New(rand.NewSource(int64(seed)))
	uploadsHit, sidecarsTaken, renamesHit := 0, 0, 0
	hit := func(percent int, n *int) bool {
		failMu.Lock()
		defer failMu.Unlock()
		if failures.Intn(100) >= percent && *n > 0 { // the first one always
			return false
		}
		*n++
		return true
	}
	unseen := newUnseenFiles()
	effects := drainer.onDrainEffects
	drainer.onDrainEffects = func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
		failMu.Lock()
		take := sidecarsTaken == 0 || failures.Intn(100) < 10
		failMu.Unlock()
		if take && anotherMacSavesTheMainFile(t, jfs.handler, root, i.NFSPath, unseen) {
			failMu.Lock()
			sidecarsTaken++
			failMu.Unlock()
			return &os.PathError{Op: "chmod", Path: f.Name(), Err: syscall.EPERM}
		}
		if hit(10, &uploadsHit) {
			return &os.PathError{Op: "chmod", Path: f.Name(), Err: syscall.EPERM}
		}
		return effects(i, r, f, b)
	}
	jfs.handler.namespace.phase = func(phase, name string) {
		if phase == "publish" && filepath.Ext(name) == ".tmp" && hit(3, &renamesHit) {
			_ = jfs.handler.store.Delete(name)
		}
	}

	var feed sync.WaitGroup
	report := func(delay time.Duration, from, to string) {
		defer feed.Done()
		time.Sleep(delay)
		if !jfs.handler.store.ForegroundOwned(from) {
			_ = jfs.handler.store.Delete(from)
		}
	}
	url := os.Getenv("JM_SAVE_STORM_REDIS")
	truthfulRedis(t, jfs, root, url != "")
	if url != "" {
		report = lateRedisEvents(t, jfs, url, feed.Done)
	}

	stop := make(chan struct{})
	var sweeper sync.WaitGroup
	sweeper.Add(1)
	go func() {
		defer sweeper.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
				spool.sweepOnce(20 * time.Millisecond)
			}
		}
	}()

	var mu sync.Mutex
	longest, hung, errs := time.Duration(0), 0, 0
	// call repeats f while it is told to try later, as a client does.
	call := func(f func() error) error {
		start := time.Now()
		for {
			err := f()
			took := time.Since(start)
			if errors.Is(err, errFUSETimeout) || errors.Is(err, ErrSpoolBusy) {
				if took < giveUp {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				mu.Lock()
				hung++
				mu.Unlock()
			}
			mu.Lock()
			longest = max(longest, took)
			mu.Unlock()
			return err
		}
	}
	write := func(name string, body []byte) error {
		if err := call(func() error {
			f, err := jfs.Create(name)
			if errors.Is(err, os.ErrExist) {
				f, err = jfs.OpenFile(name, os.O_RDWR|os.O_TRUNC, 0)
			}
			if err != nil {
				return err
			}
			return f.Close()
		}); err != nil {
			return err
		}
		return call(func() error {
			f, err := jfs.OpenFile(name, os.O_RDWR, 0)
			if err != nil {
				return err
			}
			_, err = f.(io.WriterAt).WriteAt(body, 0)
			return errors.Join(err, f.Close())
		})
	}
	var saved sync.Map // name -> the bytes of the last save answered "done"
	var gaveUp sync.Map
	save := func(name string, body []byte) error {
		tmp := name + ".tmp"
		if err := write(tmp, body); err != nil {
			return err
		}
		beforeSeq := unseen.currentSeq(name)
		if err := call(func() error { return jfs.Rename(tmp, name) }); err != nil {
			return err
		}
		if ev, happened := unseen.complete(name, beforeSeq, body); happened {
			// Verify BOTH versions survive on disk (peer at name, our save in a
			// conflict copy) before any later save of name can supersede them.
			var peerOK, mineOK bool
			var gotLen int
			for deadline := time.Now().Add(giveUp); time.Now().Before(deadline); {
				got, err := os.ReadFile(filepath.Join(root, name))
				gotLen = len(got)
				peerOK = err == nil && (bytes.Equal(got, ev.peer) || bytes.Equal(got, unseen.latestPeer(name)))
				_, copyBodies := stormCopiesOf(root, name)
				mineOK = slices.ContainsFunc(copyBodies, func(b []byte) bool { return bytes.Equal(b, ev.mine) })
				if peerOK && mineOK && !jfs.handler.waitsHere(name) {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if !peerOK || !mineOK {
				t.Errorf("late rename of %s did not preserve both versions before next save: got=%d peerOK=%t (want %d) mineOK=%t (want %d)",
					name, gotLen, peerOK, len(ev.peer), mineOK, len(ev.mine))
			}
		}
		saved.Store(name, body)
		feed.Add(1)
		go report(time.Duration(len(body)%40)*time.Millisecond, tmp, name)
		return nil
	}
	if err := jfs.MkdirAll("d", 0o755); err != nil {
		t.Fatal(err)
	}
	const workers = 4
	var apps sync.WaitGroup
	for w := 0; w < workers; w++ {
		apps.Add(1)
		go func() {
			defer apps.Done()
			for r := 0; r < rounds; r++ {
				for f := w; f < files; f += workers {
					for _, name := range []string{fmt.Sprintf("d/._f%02d.mov", f), fmt.Sprintf("d/f%02d.mov", f)} {
						if _, bad := gaveUp.Load(name); bad {
							continue // reported once; every later save would wait as long
						}
						body := patternedPayload(3000+37*f+r, byte(f*31+r*7))
						var err error
						for try := 0; try < 3; try++ {
							err = save(name, body)
							if err == nil || errors.Is(err, errFUSETimeout) || errors.Is(err, ErrSpoolBusy) {
								break
							}
							mu.Lock()
							errs++
							mu.Unlock()
						}
						if err != nil {
							gaveUp.Store(name, err)
						}
					}
				}
			}
		}()
	}
	apps.Wait()
	// The other Mac needs a "._" file whose upload ends while nothing of its main
	// file waits here. A quick run can end without such a moment: make one.
	taken := func() bool { failMu.Lock(); defer failMu.Unlock(); return sidecarsTaken > 0 }
	for try := 0; try < 20 && !taken(); try++ {
		for _, name := range []string{"d/f00.mov", "d/._f00.mov"} {
			if err := save(name, patternedPayload(3000+rounds+try, byte(100+try))); err != nil {
				gaveUp.Store(name, err)
			}
			for end := time.Now().Add(giveUp); !taken() && jfs.handler.waitsHere(name) && time.Now().Before(end); {
				time.Sleep(5 * time.Millisecond)
			}
		}
	}
	feed.Wait()

	pending := func() int { n, _, _ := spool.Meta().PendingStats(); return n }
	counted := func() int64 { used, _ := spool.Capacity(); return used }
	clear, done := time.Duration(-1), time.Now() // until no name was held
	for deadline := done.Add(20 * time.Second); (pending() > 0 || counted() > 0 || len(heldNames(jfs.handler)) > 0) && time.Now().Before(deadline); {
		if clear < 0 && len(heldNames(jfs.handler)) == 0 {
			clear = time.Since(done)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if clear < 0 && len(heldNames(jfs.handler)) == 0 {
		clear = time.Since(done)
	}
	close(stop)
	sweeper.Wait()

	savedMap := map[string][]byte{}
	hidden := 0
	saved.Range(func(k, v any) bool {
		name := k.(string)
		savedMap[name] = v.([]byte)
		if _, ok := jfs.StatCacheOnly(name); !ok {
			hidden++
		}
		return true
	})
	eventsSnapshot, late := unseen.snapshot()
	check := checkStormFiles(root, savedMap, eventsSnapshot)
	for _, msg := range check.problems {
		t.Log(msg)
	}
	for _, msg := range check.besideNotes {
		t.Log(msg)
	}
	lost, wrong, conflicts, beside := check.lost, check.wrong, check.badCopies, check.beside
	refused := 0
	gaveUp.Range(func(k, v any) bool { refused++; t.Logf("gave up: %s: %v", k, v); return true })
	if beside > late {
		t.Errorf("%d conflict copies for %d files of the other Mac that came while a rename waited", beside, late)
	}
	_, listErr := jfs.ReadDir("d")
	used := counted()
	held := heldNames(jfs.handler)
	free := "never"
	if clear >= 0 {
		free = clear.Round(time.Millisecond).String()
	}
	aside := setAsideCount(t, spool)
	t.Logf("STORM saves=%d uploads_failed=%d sidecars_taken=%d renames_failed=%d unseen_by_a_rename=%d | set_aside=%d lost=%d wrong=%d not_found=%d gave_up=%d held=%d hung_calls=%d errors_to_app=%d conflict_copies=%d beside_unseen=%d listing=%v pending=%d capacity_used=%d longest_call=%v held_names_free_after=%v",
		2*files*rounds, uploadsHit, sidecarsTaken, renamesHit, late, aside, lost, wrong, hidden, refused, len(held), hung, errs, conflicts, beside, listErr, pending(), used, longest.Round(time.Millisecond), free)
	if aside+lost+wrong+hidden+refused+len(held)+hung+conflicts+pending() != 0 || listErr != nil || used != 0 {
		t.Error("see the STORM line")
	}
	if uploadsHit == 0 || sidecarsTaken == 0 || renamesHit == 0 {
		t.Error("the run forced no failure")
	}
}

// anotherMacSavesTheMainFile renames a new file over the main file of the "._"
// file name, as a Mac on an older version does, and deletes the "._" file, as
// its macOS then does. The list of this Mac hears of the new file and marks it
// as opened here when no rename waits, as when the app picks up the teammate's save:
// without that, the next save here would rightly become a conflict. It reports false when
// name has no main file on the volume that is free: a save of it on this Mac would then
// rightly become a conflict. unseen gets the file's bytes when a rename of this Mac to
// the name has heard "try later" and comes again: its program has not seen this file.
func anotherMacSavesTheMainFile(t *testing.T, h *JuiceMountHandler, root, name string, unseen *unseenFiles) bool {
	main, ok := mainFileOf(name)
	if !ok {
		return false
	}
	op := h.namespace.begin([]string{main})
	if op == nil {
		return false
	}
	defer op.finish(nil)
	var held int
	if err := h.store.DB().QueryRow(`SELECT count(*) FROM spool_completion_holds WHERE nfs_path=?`, main).Scan(&held); err != nil || held != 0 || h.waitsHere(main) {
		return false
	}
	p := filepath.Join(root, main)
	keepInode(t, p)
	fi, err := os.Stat(p)
	if err != nil {
		return false
	}
	body, err := os.ReadFile(p)
	if err != nil || os.WriteFile(p+".swap", body, 0o644) != nil || os.Chtimes(p+".swap", fi.ModTime(), fi.ModTime()) != nil {
		return false
	}
	if os.Rename(p+".swap", p) != nil {
		return false
	}
	if fi, err = os.Stat(p); err != nil {
		return false
	}
	e := metadata.MakeEntry(main, false, fi.Size(), fi.ModTime(), statInode(fi))
	e.MtimeNsecKnown = true
	if h.store.Insert(e) != nil {
		return false
	}
	if _, waits := h.firstTries.of((&juiceFS{handler: h}).mutationKey("rename", main+".tmp", main)); waits {
		unseen.record(main, body)
	} else {
		h.used.is(main, usedFile{file: statInode(fi), size: fi.Size(), mtimeNs: fi.ModTime().UnixNano(), exact: true})
	}
	return os.Remove(filepath.Join(root, name)) == nil
}

type unseenEvent struct {
	peer []byte
	mine []byte
}

// unseenFiles ties each peer file that arrived while a rename waited to the exact
// local save that was waiting on that rename, so both byte strings and every
// exempted conflict copy are verified strictly.
type unseenFiles struct {
	mu      sync.Mutex
	seq     map[string]int
	pending map[string][]byte
	events  map[string][]unseenEvent
	times   int
}

func newUnseenFiles() *unseenFiles {
	return &unseenFiles{
		seq:     map[string]int{},
		pending: map[string][]byte{},
		events:  map[string][]unseenEvent{},
	}
}

func (u *unseenFiles) currentSeq(name string) int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.seq[name]
}

func (u *unseenFiles) record(name string, peer []byte) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.seq[name]++
	u.pending[name] = bytes.Clone(peer)
}

func (u *unseenFiles) latestPeer(name string) []byte {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.pending[name]
}

func (u *unseenFiles) complete(name string, beforeSeq int, mine []byte) (unseenEvent, bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.seq[name] == beforeSeq {
		return unseenEvent{}, false
	}
	peer := u.pending[name]
	if bytes.Equal(peer, mine) {
		return unseenEvent{}, false
	}
	ev := unseenEvent{peer: bytes.Clone(peer), mine: bytes.Clone(mine)}
	u.events[name] = append(u.events[name], ev)
	u.times++
	return ev, true
}

func (u *unseenFiles) snapshot() (map[string][]unseenEvent, int) {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := make(map[string][]unseenEvent, len(u.events))
	for k, v := range u.events {
		out[k] = slices.Clone(v)
	}
	return out, u.times
}

func stormCopiesOf(root, name string) (names []string, bodies [][]byte) {
	entries, _ := os.ReadDir(filepath.Join(root, "d"))
	ext := filepath.Ext(name)
	prefix := strings.TrimSuffix(filepath.Base(name), ext) + " (conflict "
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), prefix) && filepath.Ext(e.Name()) == ext {
			body, _ := os.ReadFile(filepath.Join(root, "d", e.Name()))
			names = append(names, e.Name())
			bodies = append(bodies, body)
		}
	}
	return names, bodies
}

type stormCheckResult struct {
	lost, wrong, badCopies, beside int
	problems                       []string
	besideNotes                    []string
}

func checkStormFiles(root string, saved map[string][]byte, events map[string][]unseenEvent) stormCheckResult {
	var res stormCheckResult
	entries, _ := os.ReadDir(filepath.Join(root, "d"))
	matchedCopy := map[string]bool{}
	for name, want := range saved {
		got, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			res.lost++
			res.problems = append(res.problems, fmt.Sprintf("lost: %s: %v", name, err))
			continue
		}
		evs := events[name]
		copyNames, copyBodies := stormCopiesOf(root, name)

		finalLate := len(evs) > 0 && bytes.Equal(evs[len(evs)-1].mine, want)
		if finalLate {
			ev := evs[len(evs)-1]
			peerOK := bytes.Equal(got, ev.peer)
			mineInCopy := slices.ContainsFunc(copyBodies, func(b []byte) bool { return bytes.Equal(b, ev.mine) })
			if !peerOK || !mineInCopy {
				res.wrong++
				res.problems = append(res.problems, fmt.Sprintf("late save %s lost a version: got=%d peerOK=%t (want %d) mineInCopy=%t (want %d) copies=%v",
					name, len(got), peerOK, len(ev.peer), mineInCopy, len(ev.mine), copyNames))
			} else {
				res.besideNotes = append(res.besideNotes, fmt.Sprintf("beside: %s keeps the other Mac's %d bytes, and the save of %d bytes is in a conflict copy",
					name, len(got), len(ev.mine)))
			}
		} else if !bytes.Equal(got, want) {
			res.wrong++
			res.problems = append(res.problems, fmt.Sprintf("wrong: %s has %d bytes, want %d", name, len(got), len(want)))
		}

		usedEvent := make([]bool, len(evs))
		for i, cn := range copyNames {
			body := copyBodies[i]
			idx := -1
			for j, ev := range evs {
				if !usedEvent[j] && bytes.Equal(body, ev.mine) {
					idx = j
					break
				}
			}
			if idx < 0 {
				res.badCopies++
				res.problems = append(res.problems, fmt.Sprintf("unexpected conflict copy %s (%d bytes) for %s (%d late events)", cn, len(body), name, len(evs)))
				continue
			}
			usedEvent[idx] = true
			matchedCopy[cn] = true
			res.beside++
		}
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), "conflict") && !matchedCopy[e.Name()] {
			res.badCopies++
			res.problems = append(res.problems, fmt.Sprintf("unmatched conflict copy on disk: %s", e.Name()))
		}
	}
	return res
}

// TestStormCheckRejectsPeerLossAndJunkCopy verifies that checkStormFiles fails
// when simulated peer loss (moving the conflict copy over the peer) or a junk
// conflict copy (4 junk bytes) is injected after a late rename event.
func TestStormCheckRejectsPeerLossAndJunkCopy(t *testing.T) {
	peer := patternedPayload(3111, 1)
	mine := patternedPayload(3112, 2)
	later := patternedPayload(3113, 3)

	setup := func(t *testing.T) (string, string, string) {
		t.Helper()
		root := t.TempDir()
		if err := os.Mkdir(filepath.Join(root, "d"), 0o755); err != nil {
			t.Fatal(err)
		}
		mainPath := filepath.Join(root, "d/f03.mov")
		copyPath := filepath.Join(root, "d/f03 (conflict agents 2026-12-28 160000).mov")
		if err := os.WriteFile(mainPath, peer, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(copyPath, mine, 0o644); err != nil {
			t.Fatal(err)
		}
		return root, mainPath, copyPath
	}

	events := map[string][]unseenEvent{"d/f03.mov": {{peer: peer, mine: mine}}}

	t.Run("healthy late event passes", func(t *testing.T) {
		root, _, _ := setup(t)
		res := checkStormFiles(root, map[string][]byte{"d/f03.mov": mine}, events)
		if res.lost+res.wrong+res.badCopies != 0 || res.beside != 1 {
			t.Fatalf("unexpected failure on healthy state: %+v", res)
		}
	})

	t.Run("simulated peer loss fails", func(t *testing.T) {
		root, mainPath, copyPath := setup(t)
		if err := os.Rename(copyPath, mainPath); err != nil {
			t.Fatal(err)
		}
		res := checkStormFiles(root, map[string][]byte{"d/f03.mov": mine}, events)
		if res.wrong == 0 {
			t.Fatalf("storm check accepted simulated peer loss: %+v", res)
		}
	})

	t.Run("simulated peer loss with junk copy fails", func(t *testing.T) {
		root, mainPath, copyPath := setup(t)
		if err := os.Rename(copyPath, mainPath); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(copyPath, []byte("junk"), 0o644); err != nil {
			t.Fatal(err)
		}
		res := checkStormFiles(root, map[string][]byte{"d/f03.mov": mine}, events)
		if res.wrong == 0 || res.badCopies == 0 {
			t.Fatalf("storm check accepted loss+junk copy: %+v", res)
		}
	})

	t.Run("superseded main with junk copy fails", func(t *testing.T) {
		root, mainPath, copyPath := setup(t)
		if err := os.WriteFile(mainPath, later, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(copyPath, []byte("junk"), 0o644); err != nil {
			t.Fatal(err)
		}
		res := checkStormFiles(root, map[string][]byte{"d/f03.mov": later}, events)
		if res.badCopies == 0 {
			t.Fatalf("storm check accepted junk copy after superseding save: %+v", res)
		}
	})
}

// lateRedisEvents wires the handler to a real change feed. The product
// publishes each event itself; it is sent a second time, late.
func lateRedisEvents(t *testing.T, jfs *juiceFS, url string, done func()) func(time.Duration, string, string) {
	t.Helper()
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(opts)
	ctx := context.Background()
	rc, err := metadata.NewRedisClientDeferred(url, jfs.handler.store)
	if err != nil {
		t.Fatal(err)
	}
	jfs.handler.SetRedisClient(rc)
	rc.SetSpoolGuard(jfs.handler.spool.Load().HasPending)
	rc.Start()
	const channel = metadata.SubscribeChannel
	sub := client.Subscribe(ctx, channel)
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	sent := map[string]bool{}
	go func() {
		for m := range sub.Channel() {
			mu.Lock()
			again := !sent[m.Payload]
			sent[m.Payload] = true
			mu.Unlock()
			if again {
				payload := m.Payload
				time.AfterFunc(time.Duration(len(payload)%40)*time.Millisecond, func() { _ = client.Publish(ctx, channel, payload).Err() })
			}
		}
	}()
	t.Cleanup(func() { _ = sub.Close(); _ = client.Close(); rc.Stop() })
	return func(delay time.Duration, _, _ string) {
		time.Sleep(delay)
		done()
	}
}
