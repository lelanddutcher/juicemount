package nfs

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/liveness"
	"github.com/lelanddutcher/juicemount/metadata"
)

// The calls that end with a dead link, together with the other rules of a save.

// askingApps are the two engines with a Redis that says what the server has, and with a
// juicefs that compares inside the rename. Without them the app skips such questions.
func askingApps(t *testing.T, run func(t *testing.T, a *offlineApp)) {
	onBothEngines(t, func(t *testing.T, start func(*testing.T) *offlineApp) {
		a := start(t)
		a.asks()
		run(t, a)
	})
}

// asks gives the app its Redis, also after a restart. The stand-ins keep no bytes, so
// there are none to drop.
func (a *offlineApp) asks() {
	a.t.Helper()
	was := dropCachedBytes
	a.t.Cleanup(func() { dropCachedBytes = was })
	dropCachedBytes = func(*JuiceMountHandler, uint64, string) error {
		if a.cut.Load() {
			a.noAnswer()
			return syscall.EIO
		}
		return nil
	}
	root := a.nas
	if a.cl != nil {
		root = a.t.TempDir() // the helper answers, but the app needs a client
	} else {
		startComparing(a.t)
	}
	truthfulRedis(a.t, &juiceFS{handler: a.srv.Handler()}, root, false)
}

// "Another file has the name" is an answer, and "no free place for the call" is none.
// Both are EBUSY. The first makes a conflict copy at once, the second a second try.
func TestTwoKindsOfBusy(t *testing.T) {
	theirs, mine := []byte("the teammate's version"), []byte("mine, written over a long time")
	askingApps(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x", moveOld)
		a.known("x")
		a.onServer("/x.tmp", mine)
		a.known("x.tmp")
		a.teammate("x", theirs)
		a.c.log = nil
		began := time.Now()
		if !a.c.rename("/x.tmp", "/x") || a.c.triedAgain() {
			t.Fatalf("after %v:\n%s", time.Since(began), strings.Join(a.c.log, "\n"))
		}
		a.beside("x", theirs, mine)
	})
	for _, name := range []string{"/x", "/d/x"} { // the folder is asked for too
		t.Run("no place for the rename of "+name, func(t *testing.T) {
			a := startOfflineDirectApp(t)
			a.asks()
			if name == "/d/x" {
				if _, err := a.c.v.Mkdir("/d", 0o755); err != nil {
					t.Fatal(err)
				}
				a.idle()
			}
			a.onServer(name, moveOld)
			a.onServer(name+".tmp", mine)
			a.c.log = nil
			a.busy.Store(6)
			if !a.c.rename(name+".tmp", name) || a.c.triedAgain() {
				t.Fatal(strings.Join(a.c.log, "\n"))
			}
			if left := a.busy.Load(); left > 0 {
				t.Fatalf("%d calls less found no place than this test wants", left)
			}
			a.uploaded(20 * time.Second)
			if got, _ := a.cl.fileBytes(name[1:]); !bytes.Equal(got, mine) {
				t.Errorf("the server's %s has %d bytes", name, len(got))
			}
		})
	}
	t.Run("no place for the last step of an upload", func(t *testing.T) {
		noUploadSteps(t)
		soonLooksForStages(t)
		a := startOfflineDirectApp(t)
		a.asks()
		a.onServer("/x", moveOld)
		a.known("x")
		if !a.c.save("/x.tmp", mine) || !a.c.rename("/x.tmp", "/x") {
			t.Fatal(strings.Join(a.c.log, "\n"))
		}
		_, done := a.atStep("x", "naming", func() { a.busy.Store(3) })
		a.untilStep(done)
		a.ends(map[string][]byte{"x": mine}) // and no conflict copy
		if left := a.busy.Load(); left > 0 {
			t.Fatalf("%d calls less found no place than this test wants", left)
		}
	})
}

// Only the server's answer says that a name is taken.
func TestNoPlaceIsNoTakenName(t *testing.T) {
	if nameTaken(fmt.Errorf("rename: %w", enginehost.ErrNoPlace)) || !nameTaken(&os.LinkError{Op: "rename", Err: syscall.EBUSY}) {
		t.Error("the two kinds of busy are the same")
	}
}

// linkDies cuts the link while something waits for the server: a question to it gets no
// answer, and soon the app says "offline". A call that waits ends after the hang, and
// the server has done it or not (did).
func (a *offlineApp) linkDies(did bool) {
	a.hang = 700 * time.Millisecond
	a.didIt.Store(did)
	a.bytesDie.Store(true)
	a.callsEnd.Store(true)
	a.link(false)
	liveness.Unanswered(liveness.Now())
	time.AfterFunc(300*time.Millisecond, func() { pin.SetOffline(true) })
}

// linkComesBack is online, and no late call of before counts.
func (a *offlineApp) linkComesBack() {
	a.t.Helper()
	untilTrue(a.t, "the app is offline", pin.IsOffline)
	a.didIt.Store(false)
	a.online()
}

// soonLooksForStages looks for the hidden files of uploads, and begins an upload again,
// without the usual pauses.
func soonLooksForStages(t *testing.T) {
	was, pause := lostStageEvery, infraUnavailableBackoff
	lostStageEvery, infraUnavailableBackoff = 20*time.Millisecond, 200*time.Millisecond
	t.Cleanup(func() { lostStageEvery, infraUnavailableBackoff = was, pause })
}

// A copy goes on during its upload, and the link dies at that moment: the call of the
// upload ends because of the link, not because of the WRITE, and nobody knows whether the
// server did it. The app still knows its own first part and its hidden file. In the end
// the server has the whole file, once, and nothing else.
func TestTheLinkDiesWhenAWriteStopsTheUpload(t *testing.T) {
	const name = "clip.mov"
	first, rest, old := patternedPayload(3<<20, 1), patternedPayload(400<<10, 2), patternedPayload(200<<10, 3)
	whole := append(slices.Clone(first), rest...)
	for _, step := range uploadSteps {
		for _, over := range []bool{false, true} {
			for _, did := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/over %v/the server did it %v", step, over, did), func(t *testing.T) {
					soonLooksForStages(t)
					noUploadSteps(t)
					askingApps(t, func(t *testing.T, a *offlineApp) {
						if over {
							a.onServer("/"+name, old)
							a.known(name)
						}
						var fh []byte
						a.quick("the first part", func() bool {
							ok := a.c.save("/"+name, first)
							_, fh = a.c.lookup("/" + name)
							return ok && fh != nil
						})
						if step == "checksum" {
							a.quick("a byte again", func() bool { _, _, ok := a.c.writeAt(fh, 0, first[:4096]); return ok && a.c.commit(fh) == stOK })
						}
						c := a.dial()
						var longest time.Duration
						var ok bool
						_, done := a.atStep(name, step, func() {
							a.linkDies(did)
							longest, _, ok = c.writeAt(fh, len(first), rest)
						})
						a.untilStep(done)
						if longest > 10*time.Second {
							t.Errorf("a WRITE took %v", longest)
						}
						want := whole
						if !ok {
							want = first
							if step != "ending" { // then the save has left this Mac, and offline nobody can change it
								t.Errorf("the WRITEs failed:\n%s", strings.Join(c.log, "\n"))
							}
						}
						a.linkComesBack()
						a.ends(map[string][]byte{name: want})
						if failed := a.failedRows(); failed != "" {
							t.Error("failed saves: " + failed)
						}
						a.noneKept()
					})
				})
			}
		}
	}
}

// The same for a save that lost its name to a teammate. The file that was sent becomes the
// conflict copy, the program goes on, and the new upload of that copy has the same steps. The teammate's version keeps the name, and
// there is one copy, with all that the program wrote.
func TestTheLinkDiesWhenAWriteStopsTheUploadOfAConflictCopy(t *testing.T) {
	const name = "clip.mov"
	first, second, rest := patternedPayload(3<<20, 1), patternedPayload(100<<10, 4), patternedPayload(400<<10, 2)
	theirs, sent := patternedPayload(1<<20, 7), append(slices.Clone(first), second...)
	for _, step := range uploadSteps[1:] { // its checksum is there from the first upload
		for _, did := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/the server did it %v", step, did), func(t *testing.T) {
				soonLooksForStages(t)
				noUploadSteps(t)
				askingApps(t, func(t *testing.T, a *offlineApp) {
					var fh []byte
					a.quick("the first part", func() bool {
						ok := a.c.save("/"+name, first)
						_, fh = a.c.lookup("/" + name)
						return ok && fh != nil
					})
					a.atStep(name, "no such step", func() {}) // sets the hooks
					c := a.dial()
					var teammate, goesOn, again sync.Once
					var longest time.Duration
					var wentOn, ok bool
					wrote := make(chan struct{})
					at := func(now string, row *metadata.SpoolRow) {
						if now == "sent" && row.NFSPath == name {
							teammate.Do(func() { a.teammate(name, theirs) })
						}
						if !strings.Contains(row.NFSPath, " (conflict ") {
							return
						}
						took := false
						goesOn.Do(func() {
							took = true
							_, _, wentOn = c.writeAt(fh, len(first), second)
							wentOn = wentOn && c.commit(fh) == stOK
						})
						if took || now != step {
							return
						}
						again.Do(func() {
							go func() {
								defer close(wrote)
								a.linkDies(did)
								longest, _, ok = c.writeAt(fh, len(sent), rest)
							}()
							select {
							case <-wrote:
							case <-time.After(150 * time.Millisecond):
							}
						})
					}
					stepNow.Store(&at)
					a.untilStep(wrote)
					if !wentOn {
						t.Fatalf("the program could not go on\n%s", strings.Join(c.log, "\n"))
					}
					if longest > 10*time.Second {
						t.Errorf("a WRITE took %v", longest)
					}
					want := append(slices.Clone(sent), rest...)
					if !ok {
						want = sent
						if step != "ending" {
							t.Errorf("the WRITEs failed:\n%s", strings.Join(c.log, "\n"))
						}
					}
					a.linkComesBack()
					untilTrue(t, "no hidden file of an upload is left", func() bool {
						names, _ := a.server()
						return a.waiting() == 0 && !slices.ContainsFunc(names, drainStageName.MatchString)
					})
					a.beside(name, theirs, want)
					if failed := a.failedRows(); failed != "" {
						t.Error("failed saves: " + failed)
					}
					a.noneKept()
				})
			})
		}
	}
}

// answers sends WRITEs of each bytes of body from off on, many at once as macOS does, and
// reports every status and the longest wait. A WRITE is not sent again.
func (a *offlineApp) answers(clients []*macClient, fh []byte, off, each int, body []byte) (status []uint32, longest time.Duration) {
	status = make([]uint32, len(body)/each)
	var all sync.WaitGroup
	var most atomic.Int64
	for i := range status {
		all.Add(1)
		go func() {
			defer all.Done()
			start := time.Now()
			r, err := clients[i%len(clients)].v.Call(writeCallAt(fh, uint64(off+i*each), body[i*each:(i+1)*each]))
			if err == nil {
				status[i], err = xdr.ReadUint32(r)
			}
			if err != nil {
				status[i] = 999
			}
			for took := int64(time.Since(start)); ; {
				if was := most.Load(); took <= was || most.CompareAndSwap(was, took) {
					break
				}
			}
		}()
	}
	all.Wait()
	return status, time.Duration(most.Load())
}

// looksAt asks for name over and over until stop is called, which reports the longest
// answer. read: also for its bytes, which are on the server.
func (a *offlineApp) looksAt(name string, read bool) (stop func() time.Duration) {
	c, end, longest := a.dial(), make(chan struct{}), make(chan time.Duration, 1)
	_, fh := c.lookup(name)
	go func() {
		var most time.Duration
		for {
			for what, look := range map[string]func(){
				"LOOKUP":  func() { c.lookup(name) },
				"GETATTR": func() { _, _ = c.v.GetAttr(fh) },
				"READ": func() {
					if read {
						_, _, _ = c.read(name)
					}
				},
				"READDIR": func() { _, _ = c.v.ReadDirPlus("/") },
			} {
				start := time.Now()
				look()
				if took := time.Since(start); took > most {
					most = took
					if took > time.Second {
						a.t.Logf("%s took %v", what, took)
					}
				}
			}
			select {
			case <-end:
				longest <- most
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	return func() time.Duration { close(end); return <-longest }
}

// 128 WRITEs of one file are on their way, as macOS sends them, and the link dies. The app
// needs six seconds to know it, as in the lab. No WRITE waits longer than ten, and other
// files answer all the time. The line is open again when the link is back.
func TestManyWritesWhileTheLinkDies(t *testing.T) {
	const name, many, each = "clip.mov", 128, 32 << 10
	first, rest := patternedPayload(many*each, 1), patternedPayload(many*each, 2)
	dies := func(a *offlineApp) {
		a.hang = 6200 * time.Millisecond
		a.bytesDie.Store(true)
		a.callsEnd.Store(true)
		a.uploads(false) // a new one would hear "permission denied" of the folder that stands for the mount
		a.link(false)
		liveness.Unanswered(liveness.Now())
		time.AfterFunc(6*time.Second, func() { pin.SetOffline(true) })
	}
	clientsOf := func(a *offlineApp) (c []*macClient) {
		for range 16 {
			c = append(c, a.dial())
		}
		return c
	}
	t.Run("a copy whose upload gets its name", func(t *testing.T) {
		soonLooksForStages(t)
		noUploadSteps(t)
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/other", moveTag)
			a.known("other")
			var fh []byte
			a.quick("the first part", func() bool {
				ok := a.c.save("/"+name, first)
				_, fh = a.c.lookup("/" + name)
				return ok && fh != nil
			})
			clients, stop := clientsOf(a), a.looksAt("/other", false)
			var status []uint32
			var longest time.Duration
			_, done := a.atStep(name, "naming", func() {
				dies(a)
				status, longest = a.answers(clients, fh, len(first), each, rest)
			})
			a.untilStep(done)
			if longest > 10*time.Second {
				t.Errorf("a WRITE waited %v", longest)
			}
			if took := stop(); took > 2*time.Second {
				t.Errorf("another file answered after %v", took)
			}
			again := 0
			for i, st := range status {
				if st == stJukebox { // macOS sends it again
					again++
					_, _, ok := a.c.writeAt(fh, len(first)+i*each, rest[i*each:(i+1)*each])
					if ok {
						st = stOK
					}
				}
				if st != stOK {
					t.Errorf("WRITE %d: %d", i, st)
				}
			}
			t.Logf("the longest WRITE %v, %d told to come again", longest.Round(time.Millisecond), again)
			a.linkComesBack()
			a.uploads(true)
			a.ends(map[string][]byte{"other": moveTag, name: append(slices.Clone(first), rest...)})
			a.noneKept()
		})
	})
	t.Run("inside a file of the server", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			if a.cl == nil {
				t.Skip("an open file of this stand-in's mount goes on without the link")
			}
			a.onServer("/other", moveTag)
			a.known("other")
			a.onServer("/"+name, first)
			a.known(name)
			_, fh := a.c.lookup("/" + name)
			clients, stop := clientsOf(a), a.looksAt("/other", false)
			dies(a)
			status, longest := a.answers(clients, fh, 0, each, rest)
			if longest > 10*time.Second {
				t.Errorf("a WRITE waited %v", longest)
			}
			if took := stop(); took > 2*time.Second {
				t.Errorf("another file answered after %v", took)
			}
			count := map[uint32]int{}
			for _, st := range status {
				count[st]++
			}
			t.Logf("the longest WRITE %v, answers %v", longest.Round(time.Millisecond), count)
			if count[stOK] > 0 {
				t.Errorf("%d WRITEs are told as done without a link", count[stOK])
			}
			a.linkComesBack()
			a.uploads(true)
			start := time.Now()
			if _, _, ok := a.c.writeAt(fh, 0, rest); !ok || time.Since(start) > 3*time.Second {
				t.Errorf("the same bytes with the link: %v after %v\n%s", ok, time.Since(start), strings.Join(a.c.log, "\n"))
			}
			a.ends(map[string][]byte{"other": moveTag, name: rest})
		})
	})
}

// This Mac changed a part of a file on the server. That is no other version for the save
// that takes its name later: the comparison inside the rename knows the change. A
// teammate's change after it is one.
func TestARenameOverAFileThatThisMacChanged(t *testing.T) {
	mine := patternedPayload(9000, 5)
	for _, theirs := range [][]byte{nil, patternedPayload(7000, 6)} {
		t.Run(fmt.Sprintf("a teammate saves after it %v", theirs != nil), func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", moveOld)
				a.known("x")
				a.onServer("/x.tmp", mine)
				a.known("x.tmp")
				_, fh := a.c.lookup("/x")
				for i := range 3 {
					if st := a.c.writeOnceAt(fh, uint64(len(moveOld)+i*len(oneLine)), oneLine); st != stOK {
						t.Fatalf("line %d: %d", i, st)
					}
				}
				if theirs != nil {
					a.teammate("x", theirs)
				}
				if !a.c.rename("/x.tmp", "/x") {
					t.Fatal(strings.Join(a.c.log, "\n"))
				}
				// The program still has the old file open. Its next line is not for the new one.
				if st := a.c.writeOnceAt(fh, 0, oneLine); st == stOK && theirs != nil {
					t.Error("a line went into a version that nobody here has read")
				}
				if theirs != nil {
					a.beside("x", theirs, mine)
				} else {
					a.ends(map[string][]byte{"x": mine})
				}
			})
		})
	}
}

// Nothing holds a lock that a look needs while it writes to the database. Another writer
// has the database for five seconds, and all that a save does wants to write too. Looks at
// other files answer, and the writer itself, which asks who owns a name, gets its answer.
func TestLooksWhileTheDatabaseIsBusy(t *testing.T) {
	const name = "clip.mov"
	first, rest := patternedPayload(3<<20, 1), patternedPayload(256<<10, 2)
	noUploadSteps(t)
	askingApps(t, func(t *testing.T, a *offlineApp) {
		for _, n := range []string{"other", "x", "z"} {
			a.onServer("/"+n, moveOld)
			a.known(n)
		}
		var fh []byte
		a.quick("the first part", func() bool {
			ok := a.c.save("/"+name, first)
			_, fh = a.c.lookup("/" + name)
			return ok && fh != nil
		})
		_, inside := a.c.lookup("/x")
		h := a.srv.Handler()
		var changes sync.WaitGroup
		change := func(what string, do func(c *macClient) bool) {
			c := a.dial()
			changes.Add(1)
			go func() {
				defer changes.Done()
				if !do(c) {
					t.Errorf("%s: %s", what, strings.Join(c.log, "\n"))
				}
			}()
		}
		var looked, owned time.Duration
		_, done := a.atStep(name, "send", func() {
			conn, err := a.store.DB().Conn(context.Background())
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			if _, err := conn.ExecContext(context.Background(), "BEGIN IMMEDIATE"); err != nil {
				t.Error(err)
				return
			}
			change("a WRITE takes a save back", func(c *macClient) bool { _, _, ok := c.writeAt(fh, len(first), rest); return ok })
			change("a line inside a file", func(c *macClient) bool { return c.writeOnceAt(inside, uint64(len(moveOld)), oneLine) != 999 })
			change("a rename", func(c *macClient) bool { return c.rename("/z", "/z2") })
			change("a new file", func(c *macClient) bool { return c.save("/new", moveTag) })
			change("the record of a waiting name", func(*macClient) bool { return h.spool.Load().putMoves(nil, 4711) == nil })
			stop := a.looksAt("/other", true)
			// Hold the SQLite write lock strictly longer than the 2 s look/owned
			// threshold so any blocked read fails red, without burning 5 s of FUSE
			// retry storms per engine.
			for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
				start := time.Now()
				for _, n := range []string{"other", "x", "z", "new", name} {
					h.store.ForegroundOwned(n)
				}
				owned = max(owned, time.Since(start))
			}
			if _, err := conn.ExecContext(context.Background(), "ROLLBACK"); err != nil {
				t.Error(err)
			}
			looked = stop()
			changes.Wait()
		})
		a.untilStep(done)
		if looked > 2*time.Second || owned > 2*time.Second {
			t.Errorf("a look at another file took %v, the writer's question %v", looked, owned)
		}
		t.Logf("a look at another file took %v, the writer's question %v", looked, owned)
		untilTrue(t, "the whole file", func() bool {
			a.send()
			_, read := a.server()
			return len(read(name)) == len(first)+len(rest)
		})
	})
}

// The helper of the engine without a mount is not there for a moment, or dies while the
// app asks for the folder of a file. A line that is added then waits for the next helper,
// also in a file below a folder, whose path the app resolves in one call. An error would
// make macOS throw the line away.
func TestALineBelowAFolderWaitsForTheHelper(t *testing.T) {
	for _, op := range []string{"away", "lookup", "resolve"} {
		t.Run(op, func(t *testing.T) {
			a, c, _ := folderApp(t, []byte("1"))
			for _, dir := range []string{"/d", "/d/e"} {
				if _, err := c.v.Mkdir(dir, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			body := patternedPayload(9000, 3)
			fh := a.onVolume(c, "/d/e/log.txt", body)
			old := a.helper()
			dies := func() error {
				old.onCall.Store(nil)
				again := old.die()
				time.AfterFunc(500*time.Millisecond, again)
				return io.EOF
			}
			switch op {
			case "away":
				_ = dies()
			case "resolve": // asked for when the number of the folder in the list is of no use
				first := func(now string) error {
					if now == "resolve" {
						return dies()
					}
					if now == "lookup" {
						return syscall.ENOENT
					}
					return nil
				}
				old.onCall.Store(&first)
			default:
				old.at(op, 1, dies)
			}
			if st := c.writeOnceAt(fh, uint64(len(body)), oneLine); st != stOK {
				t.Errorf("the line: %d", st)
			}
			if got := a.volume("d/e/log.txt"); !bytes.Equal(got, append(body, oneLine...)) {
				t.Errorf("the server has %d bytes after the line", len(got))
			}
			a.closed()
		})
	}
}

// slowFlap is flap (hold_answer_test.go) with the times of a real link, for a call that
// asks the server first: the question is answered, and then nothing for longer than a
// second. A call does not end sooner. did: the server has done it.
func (a *offlineApp) slowFlap(did, looks bool, meanwhile func()) (known chan struct{}) {
	a.t.Cleanup(liveness.NoDoubt)
	a.didIt.Store(did)
	a.looksWork.Store(true)
	a.hang = 1300 * time.Millisecond
	a.link(false)
	known = make(chan struct{})
	go func() {
		defer close(known)
		for end := time.Now().Add(1700 * time.Millisecond); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			liveness.Unanswered(liveness.Now())
		}
		a.behindTheLink(func() error { meanwhile(); return nil })
		a.looksWork.Store(looks)
		a.link(looks)
		liveness.NoDoubt()
		time.Sleep(time.Second)
		a.link(true)
	}()
	return known
}

// A program moves the old version away, and a teammate had written into that file. Then
// the program deletes it, and the answer gets lost. Nobody here has seen the teammate's
// version, so it stays on the server, whether the server did the call or not.
func TestLinkDiesDuringTheDeleteOfAnUnreadVersion(t *testing.T) {
	const away = "x.sb-1a2b"
	for _, did := range []bool{false, true} {
		for _, looks := range []bool{false, true} {
			t.Run(fmt.Sprintf("the server did it %v, and says so %v", did, looks), func(t *testing.T) {
				askingApps(t, func(t *testing.T, a *offlineApp) {
					a.onServer("/x", teamOld)
					a.known("x")
					a.writesInto("x", teamTheirs)
					a.steps(stepSave("x.tmp", teamMine), stepMove("x", away), stepMove("x.tmp", "x"))
					known := a.slowFlap(did, looks, func() {})
					if st := a.c.remove("/" + away); st != stOK {
						t.Errorf("the delete: %d\n%s", st, strings.Join(a.c.log, "\n"))
					}
					<-known
					untilTrue(t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
					names, read := a.server()
					for _, body := range [][]byte{teamMine, teamTheirs} {
						if !slices.ContainsFunc(names, func(n string) bool { return bytes.Equal(read(n), body) }) {
							t.Errorf("the version of %d bytes is gone: %q", len(body), names)
						}
					}
					t.Logf("the server has %q", names)
				})
			})
		}
	}
}

// The grace for a name in doubt counts from the last of three moments: the failure, the
// return of the link, the return of the helper. The limit for a caller without a helper
// does not count an outage: nobody waits then, each call is refused at once.
func TestGraceAfterAnOutageAndWithoutAHelper(t *testing.T) {
	const never = -1
	for _, tc := range []struct {
		failed, link, helper time.Duration // ago; helper 0: it is away now
		want                 time.Duration
	}{
		{5 * time.Second, never, never, settleGrace - 5*time.Second},
		{time.Hour, never, never, 0},
		{time.Hour, 5 * time.Second, never, settleGrace - 5*time.Second},
		{time.Hour, 5 * time.Second, 0, settleGrace},
		{time.Hour, 15 * time.Second, 3 * time.Second, settleGrace - 3*time.Second},
		{time.Hour, 3 * time.Second, 15 * time.Second, settleGrace - 3*time.Second},
		{time.Hour, refusedRunLimit, 0, 0},
		{refusedRunLimit, never, 0, 0},
		{refusedRunLimit / 2, never, 0, settleGrace},
	} {
		now := time.Now()
		c := &namespaceCoordinator{away: func() bool { return tc.helper == 0 }, linkBack: func() (at time.Time) {
			if tc.link != never {
				at = now.Add(-tc.link)
			}
			return at
		}}
		op := &namespaceOperation{owner: c, failedAt: now.Add(-tc.failed)}
		if tc.helper > 0 {
			op.noHelper, op.backAt = true, now.Add(-tc.helper)
		}
		if got := max(0, op.graceLeftLocked()); (got - tc.want).Abs() > time.Second {
			t.Errorf("failed %v ago, link back %v, helper back %v: %v left, want %v", tc.failed, tc.link, tc.helper, got, tc.want)
		}
	}
}

// TextEdit moves the old version away, and the answer gets lost. A teammate saves at the
// free name. The program goes on and gives its new version that name: the teammate's
// stays, and the save is beside it.
func TestTheSecondHalfOfASaveAfterALostAnswer(t *testing.T) {
	for _, looks := range []bool{false, true} {
		t.Run(fmt.Sprintf("the server answers the look %v", looks), func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x", teamOld)
				a.known("x")
				if !a.c.save("/x.tmp", teamMine) {
					t.Fatal(a.c.log)
				}
				known := a.slowFlap(true, looks, func() { a.teammate("x", teamTheirs) })
				if !a.c.rename("/x", "/x.sb-1a2b") {
					t.Fatal("the first rename of the save\n" + strings.Join(a.c.log, "\n")) // the program ends here
				}
				<-known
				if !a.c.rename("/x.tmp", "/x") {
					t.Error("the second rename of the save")
				}
				untilTrue(t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
				names, read := a.server()
				if !bytes.Equal(read("x"), teamTheirs) || !bytes.Equal(read("x.sb-1a2b"), teamOld) {
					t.Errorf("a version is gone: %q", names)
				}
				if len(names) != 3 || !slices.ContainsFunc(names, func(n string) bool { return strings.Contains(n, "(conflict ") && bytes.Equal(read(n), teamMine) }) {
					t.Errorf("the save is not beside the teammate's: %q", names)
				}
			})
		})
	}
}

// The second try of a rename finds another file at the old name than the first one did.
func TestASecondTryRenamesOnlyTheSameFile(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		h := a.srv.Handler()
		a.onServer("/x", teamOld)
		a.onServer("/y", teamMine)
		a.known("x")
		a.known("y")
		ours, err := h.numberAt("x")
		if err != nil || ours == 0 {
			t.Fatal(ours, err)
		}
		a.teammate("x", teamTheirs)
		dest := shownFile{entry: h.store.LookupByPath("y")}
		if err := h.renameKnown("x", "y", dest, renameGuess{only: ours}); !os.IsNotExist(err) {
			t.Errorf("the rename: %v, want no such file", err)
		}
		if _, read := a.server(); !bytes.Equal(read("x"), teamTheirs) || !bytes.Equal(read("y"), teamMine) {
			t.Error("the teammate's file was renamed")
		}
		if ours, err = h.numberAt("x"); err != nil {
			t.Fatal(err)
		}
		if err := h.renameKnown("x", "y", dest, renameGuess{only: ours}); err != nil {
			t.Errorf("the rename of the same file: %v", err)
		}
	})
}

// The same, and the upload of x.tmp ends after the app has looked at what that upload made
// and before the second rename reaches the server. The teammate has the name, so the save
// goes beside it, and what the upload left under x.tmp goes away.
func TestAnUploadEndsWhileItsRenameIsRefused(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x", teamOld)
		a.known("x")
		if !a.c.save("/x.tmp", teamMine) {
			t.Fatal(a.c.log)
		}
		busy := make(chan struct{})
		free := sync.OnceFunc(func() { close(busy) })
		a.admission(func(admit func(string) *namespaceOperation, name string) *namespaceOperation {
			if name == "x.tmp" && strings.Contains(a.rows(), "x.tmp draining claimed") {
				<-busy
			}
			return admit(name)
		})
		defer a.atAdmission.Store(nil)
		defer free()
		known := a.slowFlap(true, true, func() { a.teammate("x", teamTheirs) })
		if !a.c.rename("/x", "/x.sb-1a2b") {
			t.Fatal("the first rename of the save\n" + strings.Join(a.c.log, "\n"))
		}
		<-known
		a.srv.Handler().testUploadedLook = func() { free(); time.Sleep(200 * time.Millisecond) }
		if !a.c.rename("/x.tmp", "/x") {
			t.Error("the second rename of the save")
		}
		untilTrue(t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
		var names []string
		untilTrue(t, "three files are left", func() bool { a.send(); names, _ = a.server(); return len(names) == 3 })
		_, read := a.server()
		if !bytes.Equal(read("x"), teamTheirs) || !bytes.Equal(read("x.sb-1a2b"), teamOld) ||
			!slices.ContainsFunc(names, func(n string) bool { return strings.Contains(n, "(conflict ") && bytes.Equal(read(n), teamMine) }) {
			t.Errorf("the server has %q", names)
		}
	})
}

// A save by rename waits over x, and its upload has not begun. The program gives it the
// name y, which a teammate has taken meanwhile. The file x is the version that the save
// was to replace, and not one that an upload of it left: it stays until the save is there.
func TestAWaitingSaveRenamedOntoATeammatesNameKeepsTheOldVersion(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x", teamOld)
		a.known("x")
		a.admission(func(admit func(string) *namespaceOperation, name string) *namespaceOperation {
			if name == "x" { // what is to be done at the former name may go on, and no upload
				return admit(name)
			}
			return nil
		})
		defer a.atAdmission.Store(nil)
		if !a.c.save("/x.tmp", teamMine) || !a.c.rename("/x.tmp", "/x") {
			t.Fatal(strings.Join(a.c.log, "\n"))
		}
		a.teammate("y", teamTheirs) // this Mac does not list it
		a.c.rename("/x", "/y")
		has := func(body []byte) bool {
			names, read := a.server()
			return slices.ContainsFunc(names, func(n string) bool { return bytes.Equal(read(n), body) })
		}
		for range 10 {
			a.send()
			time.Sleep(50 * time.Millisecond)
			if !has(teamOld) && !has(teamMine) {
				t.Fatalf("the server has neither the version that the save replaces nor the save; %s", a.rows())
			}
		}
		a.atAdmission.Store(nil)
		untilTrue(t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 })
		if !has(teamMine) || !has(teamTheirs) {
			t.Errorf("a version is gone; %s", a.rows())
		}
	})
}
