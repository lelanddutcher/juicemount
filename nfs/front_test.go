//go:build linux || darwin

package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

const (
	testRoom  = int64(12) << 20
	testLarge = 28 << 20 // the save of these tests: more than two rooms
	testHalf  = 20 << 20
)

// smallRoom gives the app a room of testRoom bytes, and a limit that no test reaches by
// chance.
func (a *offlineApp) smallRoom() {
	a.room(testRoom)
	capacityWaitDeadline = time.Minute // startStoppableApp puts it back
	roomPatience = 500 * time.Millisecond
}

func smallRoomApp(t *testing.T, direct bool) *offlineApp {
	t.Helper()
	was := roomPatience
	t.Cleanup(func() { roomPatience = was })
	noFrontSteps(t)
	a := startStoppableApp(t, direct)
	a.smallRoom()
	return a
}

func noFrontSteps(t *testing.T) { t.Cleanup(func() { testFrontStep.Store(nil) }) }

func eachSmallRoom(t *testing.T, run func(t *testing.T, a *offlineApp)) {
	for what, direct := range map[string]bool{"fuse": false, "direct": true} {
		t.Run(what, func(t *testing.T) { run(t, smallRoomApp(t, direct)) })
	}
}

// fronts are the hidden files of saves on the server.
func (a *offlineApp) fronts() (names []string) {
	all, _ := a.server()
	for _, name := range all {
		if strings.HasPrefix(name, frontNamePrefix) {
			names = append(names, name)
		}
	}
	return names
}

// watched looks at name on the server all the time, and at the room. It fails the test
// when a teammate sees anything but one of the versions. None: no file.
func (a *offlineApp) watched(name string, versions ...[]byte) (stop func()) {
	done, end := make(chan struct{}), make(chan struct{})
	most := int64(0)
	spool := a.spool
	go func() {
		defer close(done)
		for {
			names, read := a.server()
			if slices.Contains(names, name) {
				got := read(name)
				if !slices.ContainsFunc(versions, func(v []byte) bool { return bytes.Equal(v, got) }) {
					names, _ := a.server()
					if slices.Contains(names, name) { // else it was taken away between the two looks
						a.t.Errorf("the server shows %d bytes of %s that are no version of it", len(got), name)
						return
					}
				}
			}
			for range 25 { // a whole save can be over in 25 ms
				most = max(most, spool.used.Load())
				select {
				case <-end:
					return
				case <-time.After(2 * time.Millisecond):
				}
			}
		}
	}()
	over := sync.OnceFunc(func() {
		last := spool.used.Load() // a fast computer comes here before the second look
		defer func() { most = max(most, last) }()
		close(end)
		<-done
	})
	a.t.Cleanup(over) // of a test that stops earlier
	return func() {
		over()
		if most > testRoom {
			a.t.Errorf("the local copies took %d MiB of a room of %d", most>>20, testRoom>>20)
		}
		if most == 0 {
			a.t.Error("the room was never used")
		}
	}
}

// allSent waits for the uploads. The server has want then and nothing else, and this Mac
// has nothing of the saves any more.
func (a *offlineApp) allSent(want map[string][]byte) {
	a.t.Helper()
	untilTrue(a.t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 && len(a.fronts()) == 0 })
	a.ends(want)
	untilTrue(a.t, "the notes about hidden files go", func() bool {
		a.drainer.wakeNonBlocking()
		f, err := a.spool.meta.Fronts()
		if err != nil {
			a.t.Fatal(err)
		}
		return len(f) == 0
	})
	if used := a.spool.used.Load(); used != 0 {
		a.t.Errorf("%d bytes of the room are still taken; %s", used, a.rows())
	}
	a.spool.copies.mu.Lock()
	defer a.spool.copies.mu.Unlock()
	if n := len(a.spool.copies.byFile); n != 0 {
		a.t.Errorf("%d local copies are still known", n)
	}
}

// movedAlready checks that a part of the save went up while it was written.
func (a *offlineApp) movedAlready(name string) {
	a.t.Helper()
	e, ok := a.spool.LookupActive(name)
	if !ok || e.MovedBytes() == 0 {
		a.t.Fatalf("nothing of %s is on the server while it is written; %s", name, a.rows())
	}
}

// put writes body from off on.
func (a *offlineApp) put(fh []byte, off int, body []byte) {
	a.t.Helper()
	if _, _, ok := a.c.writeAt(fh, off, body); !ok {
		a.t.Fatal(a.c.log)
	}
}

// A file that is larger than the room for waiting files is saved: as a new file, over an
// old one, by rename, and as the Finder copies. Nobody ever sees a part of it.
func TestSaveLargerThanTheRoom(t *testing.T) {
	old, body := patternedPayload(3<<20, 9), patternedPayload(testLarge, 1)
	for how, save := range map[string]func(a *offlineApp){
		"new file": func(a *offlineApp) {
			fh := a.created("x.mov")
			if !a.c.fill(fh, body) {
				a.t.Fatal(a.c.log)
			}
		},
		"in place": func(a *offlineApp) {
			a.onServer("/x.mov", old)
			if !a.c.fill(a.emptied("x.mov"), body) {
				a.t.Fatal(a.c.log)
			}
		},
		"by rename": func(a *offlineApp) {
			a.onServer("/x.mov", old)
			if !a.c.fill(a.created("x.mov.tmp"), body) {
				a.t.Fatal(a.c.log)
			}
			a.movedAlready("x.mov.tmp")
			if !a.c.rename("/x.mov.tmp", "/x.mov") {
				a.t.Fatal(a.c.log)
			}
		},
		"with its size first": func(a *offlineApp) {
			fh := a.created("x.mov")
			if !a.c.cutAt(fh, testLarge) || !a.c.fill(fh, body) {
				a.t.Fatal(a.c.log)
			}
		},
	} {
		t.Run(how, func(t *testing.T) {
			eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
				// The link is slow at the end: the save ends while a part of it is only here.
				slow := func(step string, e *SpoolEntry) {
					a.spool.fronts.rate.Store(1) // the smallest pieces
					if step != "written" {
						return // some hold e.mu
					}
					e.mu.RLock()
					moved := extentBytes(e.movedLocked())
					e.mu.RUnlock()
					for end := time.Now().Add(20 * time.Second); moved >= testLarge-9<<20 && !e.IsClosed() && time.Now().Before(end); {
						time.Sleep(5 * time.Millisecond)
					}
				}
				testFrontStep.Store(&slow)
				stop := a.watched("x.mov", old, body)
				save(a)
				a.movedAlready("x.mov")
				a.holds(a.c, "before the upload has ended", "/x.mov", body, false)
				a.allSent(map[string][]byte{"x.mov": body})
				stop()
				a.holds(a.c, "after it", "/x.mov", body, false)
			})
		})
	}
}

// macOS sends 128 WRITEs at once and in any order, and a program goes back in its file.
func TestLargeSaveInAnyOrder(t *testing.T) {
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		const each = 256 << 10
		body, first := patternedPayload(testLarge, 1), patternedPayload(testLarge, 2)
		fh := a.created("x.mov")
		stop := a.watched("x.mov", body)
		send := func(body []byte, order []int) {
			parts := make(chan int)
			var wg sync.WaitGroup
			for range 12 {
				c := a.dial()
				wg.Go(func() {
					for n := range parts {
						if st, _ := c.call("WRITE", writeCallAt(fh, uint64(n*each), body[n*each:(n+1)*each])); st != stOK {
							t.Errorf("WRITE %d: %d", n, st)
						}
					}
				})
			}
			for _, n := range order {
				parts <- n
			}
			close(parts)
			wg.Wait()
		}
		rng := rand.New(rand.NewSource(7))
		near := func(n int) []int { // in order, but for the 64 places of the client
			order := make([]int, n)
			for i := range order {
				order[i] = i
			}
			for i := 0; i+64 <= n; i += 64 {
				rng.Shuffle(64, func(j, k int) { order[i+j], order[i+k] = order[i+k], order[i+j] })
			}
			return order
		}
		send(first, near(testLarge/each)) // these bytes are all written over
		a.movedAlready("x.mov")
		send(body, rng.Perm(testLarge/each)) // from the end to the start and back
		for range 200 {
			off := rng.Intn(testLarge - 300_000)
			n := 1 + rng.Intn(300_000)
			copy(body[off:off+n], patternedPayload(n, byte(off)))
			a.write(fh, off, body[off:off+n], stOK)
		}
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.holds(a.c, "before the upload has ended", "/x.mov", body, false)
		a.allSent(map[string][]byte{"x.mov": body})
		stop()
	})
}

// ffmpeg -movflags +faststart: at the end the whole file is read and written again, a
// little further on, and the header goes to the front.
func TestLargeSaveIsShiftedAtItsEnd(t *testing.T) {
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		const header, each = 300_001, 256 << 10
		media := patternedPayload(testLarge, 5)
		want := append(patternedPayload(header, 6), media...)
		fh := a.created("x.mov")
		stop := a.watched("x.mov", want)
		if !a.c.fill(fh, media) {
			t.Fatal(a.c.log)
		}
		a.movedAlready("x.mov")
		part := func(off int) []byte {
			b := make([]byte, min(each, testLarge-off))
			a.readAt(fh, off, b)
			return b
		}
		held := [][]byte{part(0), part(each)}
		for off := 0; off < testLarge; off += each {
			if next := off + 2*each; next < testLarge {
				held = append(held, part(next))
			}
			a.write(fh, header+off, held[0], stOK)
			held = held[1:]
		}
		a.write(fh, 0, want[:header], stOK)
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.allSent(map[string][]byte{"x.mov": want})
		stop()
	})
}

func (a *offlineApp) readAt(fh []byte, off int, p []byte) {
	a.t.Helper()
	fs, parts, err := a.srv.Handler().FromHandle(fh)
	if err != nil {
		a.t.Fatal(err)
	}
	f, err := fs.OpenFile(strings.Join(parts, "/"), os.O_RDONLY, 0)
	if err != nil {
		a.t.Fatal(err)
	}
	defer f.Close()
	if n, err := f.ReadAt(p, int64(off)); n != len(p) {
		a.t.Fatalf("a read of %d at %d: %d, %v", len(p), off, n, err)
	}
}

// Several large saves at once share the room, and a small one beside them does not wait.
func TestLargeSavesTogether(t *testing.T) {
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		want := map[string][]byte{}
		stop := a.watched("none")
		var wg sync.WaitGroup
		var running atomic.Int32
		for i := range 3 {
			name, body := fmt.Sprintf("large%d", i), patternedPayload(testHalf, byte(1+i))
			want[name] = body
			c := a.dial()
			running.Add(1)
			wg.Go(func() {
				defer running.Add(-1)
				if !c.save("/"+name, body) {
					t.Errorf("%s: %s", name, strings.Join(c.log[max(0, len(c.log)-5):], "\n"))
				}
			})
		}
		slowest := time.Duration(0)
		for i := 0; running.Load() > 0 && i < 40; i++ {
			name, body := fmt.Sprintf("small%d", i), patternedPayload(10_000, byte(i))
			began := time.Now()
			if !a.c.save("/"+name, body) {
				t.Fatal(a.c.log)
			}
			slowest = max(slowest, time.Since(began))
			want[name] = body
			time.Sleep(50 * time.Millisecond)
		}
		wg.Wait()
		if slowest > 5*time.Second {
			t.Errorf("a small save took %v", slowest)
		}
		a.allSent(want)
		stop()
	})
}

// A save that fits in the room never has a hidden file: it goes as before.
func TestSaveThatFitsHasNoFront(t *testing.T) {
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		var steps atomic.Int32
		count := func(string, *SpoolEntry) { steps.Add(1) }
		testFrontStep.Store(&count)
		a.room(64 << 20)
		body := patternedPayload(40<<20, 1)
		if !a.c.save("/x.mov", body) {
			t.Fatal(a.c.log)
		}
		time.Sleep(3 * frontPoll)
		a.allSent(map[string][]byte{"x.mov": body})
		if n := steps.Load(); n != 0 {
			t.Errorf("%d steps of a hidden file", n)
		}
	})
}

// The link dies in the middle. The program gets an answer from each call in time, "no
// space left" after the limit, and the app says what is safe. The old file stays.
func TestLinkDiesInALargeSave(t *testing.T) {
	// What comes after the cut is more than the room, also when all before it is on the server.
	const size = testHalf + int(testRoom)
	old, body := patternedPayload(3<<20, 9), patternedPayload(size, 1)
	for _, comesBack := range []bool{true, false} {
		t.Run(fmt.Sprintf("comes back=%v", comesBack), func(t *testing.T) {
			eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
				a.bytesDie.Store(true)
				a.onServer("/x.mov", old)
				fh := a.emptied("x.mov")
				a.put(fh, 0, body[:testHalf])
				a.movedAlready("x.mov")
				capacityWaitDeadline = 4 * time.Second
				a.offline()
				if comesBack {
					time.AfterFunc(2*time.Second, a.online)
				}
				off, st, longest := testHalf, uint32(stOK), time.Duration(0)
				for ; off < size && st == stOK; off += 256 << 10 {
					began := time.Now()
					for st = stJukebox; st == stJukebox; {
						one := time.Now()
						st = a.c.writeOnceAt(fh, uint64(off), body[off:off+256<<10])
						longest = max(longest, time.Since(one))
						if time.Since(began) > 20*time.Second {
							t.Fatal("no end of \"try later\"")
						}
					}
				}
				if longest > 3*time.Second {
					t.Errorf("one WRITE took %v", longest)
				}
				if comesBack {
					if st != stOK || a.c.commit(fh) != stOK {
						t.Fatalf("the save stopped with %d", st)
					}
					a.allSent(map[string][]byte{"x.mov": body})
					return
				}
				if st != stNoSpace {
					t.Fatalf("the save ended with %d at %d", st, off)
				}
				a.c.commit(fh)
				a.online()
				untilTrue(t, "the save is set aside", func() bool { a.send(); f, _ := a.spool.FailedSaves(); return len(f) == 1 })
				f, _ := a.spool.FailedSaves()
				for _, word := range []string{"the server", "are safe", "in a hidden file", "save or copy the file again"} {
					if !strings.Contains(f[0].LastError, word) {
						t.Errorf("the app's list says %q", f[0].LastError)
					}
				}
				if got, _ := a.serverFile("x.mov"); !bytes.Equal(got, old) {
					t.Errorf("the server has %d bytes, want the old file", len(got))
				}
			})
		})
	}
}

// A teammate saves the same file while the large save goes on: both versions stay.
func TestTeammateSavesDuringALargeSave(t *testing.T) {
	old, body, theirs := patternedPayload(3<<20, 9), patternedPayload(testLarge, 1), patternedPayload(2<<20, 8)
	for what, first := range map[string][]byte{"over a file": old, "a new name": nil} {
		t.Run(what, func(t *testing.T) {
			eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
				var fh []byte
				if first != nil {
					a.onServer("/x.mov", first)
					fh = a.emptied("x.mov")
				} else {
					fh = a.created("x.mov")
				}
				a.put(fh, 0, body[:testHalf])
				a.movedAlready("x.mov")
				a.teammate("x.mov", theirs)
				a.put(fh, testHalf, body[testHalf:])
				if a.c.commit(fh) != stOK {
					t.Fatal(a.c.log)
				}
				a.serverHasBoth("x.mov", theirs, body)
			})
		})
	}
}

// serverHasBoth waits for the uploads: the name has theirs, a conflict copy beside it has
// mine, and there is nothing else.
func (a *offlineApp) serverHasBoth(name string, theirs, mine []byte) {
	a.t.Helper()
	untilTrue(a.t, "the uploads end", func() bool { a.send(); return a.waiting() == 0 && len(a.fronts()) == 0 })
	names, read := a.server()
	if len(names) != 2 || !bytes.Equal(read(name), theirs) {
		a.t.Fatalf("the server has %q, with %d bytes at the name; %s", names, len(read(name)), a.rows())
	}
	for _, n := range names {
		if n != name && (!strings.Contains(n, " (conflict ") || !bytes.Equal(read(n), mine)) {
			a.t.Errorf("%q has %d bytes, want the save in a conflict copy", n, len(read(n)))
		}
	}
}

// What a person does with the file while a part of it is on the server.
func TestDuringALargeSave(t *testing.T) {
	body, again := patternedPayload(testLarge, 1), patternedPayload(testLarge-5, 2)
	half := func(a *offlineApp) []byte {
		fh := a.created("x.mov")
		a.put(fh, 0, body[:testHalf])
		a.movedAlready("x.mov")
		return fh
	}
	rest := func(a *offlineApp, fh []byte) {
		a.t.Helper()
		a.put(fh, testHalf, body[testHalf:])
		if a.c.commit(fh) != stOK {
			a.t.Fatal(a.c.log)
		}
	}
	for what, do := range map[string]func(a *offlineApp) map[string][]byte{
		"rename": func(a *offlineApp) map[string][]byte {
			fh := half(a)
			if !a.c.rename("/x.mov", "/y.mov") {
				a.t.Fatal(a.c.log)
			}
			rest(a, fh)
			return map[string][]byte{"y.mov": body}
		},
		"delete": func(a *offlineApp) map[string][]byte {
			half(a)
			if st := a.c.remove("/x.mov"); st != stOK {
				a.t.Fatal(st)
			}
			return nil
		},
		"delete during a piece": func(a *offlineApp) map[string][]byte {
			var gone, held atomic.Bool
			hold := func(step string, e *SpoolEntry) {
				for end := time.Now().Add(20 * time.Second); step == "written" && e.WrittenEnd() == testHalf && !gone.Load() && time.Now().Before(end); {
					held.Store(true)
					time.Sleep(5 * time.Millisecond)
				}
			}
			testFrontStep.Store(&hold)
			a.put(a.created("x.mov"), 0, body[:testHalf])
			untilTrue(a.t, "a piece is on its way", held.Load)
			if st := a.c.remove("/x.mov"); st != stOK {
				a.t.Fatal(st)
			}
			time.Sleep(300 * time.Millisecond) // the first look for hidden files without a save
			gone.Store(true)
			return nil
		},
		"cut to nothing and saved again": func(a *offlineApp) map[string][]byte {
			fh := half(a)
			if !a.c.cut(fh) || !a.c.fill(fh, again) {
				a.t.Fatal(a.c.log)
			}
			return map[string][]byte{"x.mov": again}
		},
		"saved a second time": func(a *offlineApp) map[string][]byte {
			rest(a, half(a))
			if !a.c.fill(a.emptied("x.mov"), again) {
				a.t.Fatal(a.c.log)
			}
			return map[string][]byte{"x.mov": again}
		},
		"quit": func(a *offlineApp) map[string][]byte {
			rest(a, half(a))
			a.restart()
			a.smallRoom()
			return map[string][]byte{"x.mov": body}
		},
	} {
		t.Run(what, func(t *testing.T) {
			eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
				stop := a.watched("x.mov", body, again)
				want := do(a)
				a.allSent(want)
				stop()
			})
		})
	}
}

// The app dies, or the Mac, at each step of the move. The program goes on after it, or
// the save is set aside. The old file is whole all the time.
func TestStopInALargeSave(t *testing.T) {
	old, body := patternedPayload(3<<20, 9), patternedPayload(testLarge, 1)
	for k, stop := range []string{"kill", "power cut"} {
		for i, step := range []string{"announced 1", "made 1", "written 1", "written 4", "sent 1", "sent 4", "recorded 1", "recorded 4", "freed 1", "freed 4"} {
			if raceEnabled && (i+k)%3 != 0 {
				continue
			}
			t.Run(stop+"/"+step, func(t *testing.T) {
				eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
					a.onServer("/x.mov", old)
					fh := a.emptied("x.mov")
					looks := a.watched("x.mov", old, body)
					dead := a.diesAt(step)
					safe, sent := 0, 0
					for sent < testLarge && !dead.Load() {
						if st := a.c.writeOnceAt(fh, uint64(sent), body[sent:sent+256<<10]); st == stJukebox {
							continue
						} else if st != stOK {
							t.Fatalf("WRITE at %d: %d", sent, st)
						}
						if sent += 256 << 10; sent%(6<<20) == 0 { // as a client does whose memory is full
							if a.c.commit(fh) != stOK {
								t.Fatal(a.c.log)
							}
							safe = sent
						}
					}
					if !dead.Load() {
						t.Fatal("the step never came")
					}
					looks()
					if stop == "power cut" {
						a.stopAndStart(everyStop["power cut"])
						a.smallRoom()
						if got, _ := a.serverFile("x.mov"); !bytes.Equal(got, old) {
							t.Errorf("the server has %d bytes, want the old file", len(got))
						}
						f, err := a.spool.FailedSaves()
						if err != nil || len(f) != 1 || f[0].Size < int64(safe) {
							t.Fatalf("set aside: %+v, %v; %s", f, err, a.rows())
						}
						return
					}
					a.stopAndStart(theStop{kept: true})
					a.smallRoom()
					looks = a.watched("x.mov", old, body)
					for off := safe; off < testLarge; off += 256 << 10 { // it sends again what was not committed
						a.write(fh, off, body[off:off+256<<10], stOK)
					}
					if a.c.commit(fh) != stOK {
						t.Fatal(a.c.log)
					}
					a.allSent(map[string][]byte{"x.mov": body})
					looks()
				})
			})
		}
	}
}

// diesAt ends the mover at the n-th time that it comes to step: "sent 4".
func (a *offlineApp) diesAt(when string) *atomic.Bool {
	var step string
	var nth int32
	if _, err := fmt.Sscan(when, &step, &nth); err != nil {
		a.t.Fatal(err)
	}
	var n atomic.Int32
	dead := new(atomic.Bool)
	at := func(now string, _ *SpoolEntry) {
		if dead.Load() || now == step && n.Add(1) == nth {
			dead.Store(true)
			testFrontStep.Store(nil)
			runtime.Goexit()
		}
	}
	testFrontStep.Store(&at)
	return dead
}

// halfUp leaves x.mov set aside with a part in its hidden file. It returns how much of it
// the program had saved.
func (a *offlineApp) halfUp(body []byte) (size int) {
	a.t.Helper()
	fh := a.created("x.mov")
	a.put(fh, 0, body[:testHalf])
	if a.c.commit(fh) != stOK {
		a.t.Fatal(a.c.log)
	}
	a.movedAlready("x.mov")
	a.stopAndStart(everyStop["power cut"])
	f, err := a.spool.FailedSaves()
	if err != nil || len(f) != 1 || f[0].Kind != FailedKept || f[0].Size != testHalf || f[0].OnServer == 0 || f[0].MaybeIncomplete {
		a.t.Fatalf("set aside: %+v, %v", f, err)
	}
	return testHalf
}

// A save that never ended is in two parts. "Save to this Mac" puts them together, also
// when it is stopped in between, and then the server has no hidden file any more.
func TestLargeSaveMovesToThisMac(t *testing.T) {
	body := patternedPayload(testLarge, 1)
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		a.bytesDie.Store(true)
		size := a.halfUp(body)
		home := t.TempDir()
		take := func() KeptResult {
			t.Helper()
			res, err := a.spool.TakeOutKept(home, "Studio", keptAt)
			if err != nil {
				t.Fatal(err)
			}
			return res
		}
		a.offline()
		if res := take(); len(res.Saved) != 0 || len(res.Left) != 1 || !strings.Contains(res.Left[0].Error, "Try again when it is back") {
			t.Fatalf("without a link: %+v", res)
		}
		a.online()
		if len(a.fronts()) != 1 {
			t.Fatalf("the hidden files: %q", a.fronts())
		}
		// The app stops when a part is back already: the record names less than before.
		f, _ := a.spool.FailedSaves()
		rec := recordOf(t, f[0].file)
		if err := a.spool.bringBack(f[0].file, "x.mov"); err != nil {
			t.Fatal(err)
		}
		rw, err := os.OpenFile(f[0].file, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		rec.Moved = []spoolExtent{{0, 4 << 20}}
		if _, err := punchBlocks(rw, rec.Moved); err != nil {
			t.Fatal(err)
		}
		if err := setFileAttr(rw, spoolRecordAttr, rec.encode()); err != nil {
			t.Fatal(err)
		}
		_ = rw.Close()
		a.stopAndStart(everyStop["power cut"])

		res := take()
		if len(res.Saved) != 1 || len(res.Left) != 0 || res.Saved[0].MaybeIncomplete {
			t.Fatalf("%+v", res)
		}
		if got, err := os.ReadFile(res.Saved[0].File); err != nil || !bytes.Equal(got, body[:size]) {
			t.Errorf("the file on this Mac has %d bytes, %v", len(got), err)
		}
		a.allSent(nil)
	})
}

// The file system calls a freed piece "data", so it looks like a piece that is still here.
// "Save to this Mac" goes by our own record and takes it from the server.
func TestLargeSaveComesBackWithoutTheWordOfTheDisk(t *testing.T) {
	body := patternedPayload(testLarge, 1)
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		size := a.halfUp(body)
		f, err := a.spool.FailedSaves()
		if err != nil || len(f) != 1 {
			t.Fatal(f, err)
		}
		rw, err := os.OpenFile(f[0].file, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		holes := holesOf(rw, int64(size))
		if len(holes) == 0 || holes[0].end < 4<<20 {
			t.Fatalf("setup: nothing is freed: %v", holes)
		}
		if _, err := rw.WriteAt(make([]byte, 4<<20), holes[0].start); err != nil { // zeros, with blocks
			t.Fatal(err)
		}
		_ = rw.Close()
		res, err := a.spool.TakeOutKept(t.TempDir(), "Studio", keptAt)
		if err != nil || len(res.Saved) != 1 {
			t.Fatalf("%+v, %v", res, err)
		}
		if got, err := os.ReadFile(res.Saved[0].File); err != nil || !bytes.Equal(got, body[:size]) {
			t.Errorf("the file on this Mac has %d bytes, and not those of the program (%v)", len(got), err)
		}
	})
}

// A person who deletes the failed save also gets rid of its part on the server.
func TestLargeSaveIsDiscarded(t *testing.T) {
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		a.halfUp(patternedPayload(testLarge, 1))
		time.Sleep(2 * frontPoll)
		if len(a.fronts()) != 1 {
			t.Fatalf("a listed save lost its part on the server: %q", a.fronts())
		}
		f, _ := a.spool.FailedSaves()
		if n, _, err := a.spool.DiscardFailed(FailedListID(f)); n != 1 || err != nil {
			t.Fatal(n, err)
		}
		a.allSent(nil)
	})
}

// The app dies in the upload of the rest, and in the steps that give the hidden file its
// name. After the next start the save has its name, once, and with its date.
func TestStopAtTheEndOfALargeSave(t *testing.T) {
	old, body := patternedPayload(3<<20, 9), patternedPayload(testLarge, 1)
	for k, stop := range []string{"kill", "power cut"} {
		for i, step := range []string{"opening", "send", "sent", "dated", "naming", "named", "ending"} {
			if raceEnabled && (i+k)%3 != 0 {
				continue
			}
			t.Run(stop+"/"+step, func(t *testing.T) {
				eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
					a.onServer("/x.mov", old)
					fh := a.emptied("x.mov")
					a.uploads(false)
					looks := a.watched("x.mov", old, body) // before the mover can empty the room
					a.put(fh, 0, body)
					save, _ := a.spool.LookupActive("x.mov")
					if done, err := save.setDate(time.Unix(1700000000, 0), true); !done || err != nil {
						t.Fatal(done, err)
					}
					a.atStep("x.mov", "never", func() {}) // the hooks
					var dead atomic.Bool
					at := func(now string, row *metadata.SpoolRow) {
						if row.NFSPath == "x.mov" && now == step && !dead.Swap(true) {
							runtime.Goexit()
						}
					}
					stepNow.Store(&at)
					a.uploads(true)
					a.send()
					untilTrue(t, "the upload comes to the step", dead.Load)
					a.stopAndStart(everyStop[stop])
					a.smallRoom()
					a.allSent(map[string][]byte{"x.mov": body})
					looks()
				})
			})
		}
	}
}

// The folder of a large save gets another name: here, from a teammate, or the file goes
// to another folder. The hidden file follows, and none stays behind.
func TestFolderOfALargeSaveMoves(t *testing.T) {
	body := patternedPayload(testLarge, 1)
	for what, tc := range map[string]struct {
		move func(a *offlineApp)
		want string
		dirs []string
	}{
		"the folder, here": {func(a *offlineApp) {
			if !a.c.rename("/d", "/e") {
				a.t.Fatal(a.c.log)
			}
		}, "e/x.mov", []string{"e/"}},
		"the file, to another folder": {func(a *offlineApp) {
			a.folder("e")
			if !a.c.rename("/d/x.mov", "/e/y.mov") {
				a.t.Fatal(a.c.log)
			}
		}, "e/y.mov", []string{"d/", "e/"}},
	} {
		t.Run(what, func(t *testing.T) {
			a := smallRoomApp(t, false)
			a.folder("d")
			fh := a.created("d/x.mov")
			a.put(fh, 0, body[:testHalf])
			a.movedAlready("d/x.mov")
			tc.move(a)
			a.put(fh, testHalf, body[testHalf:])
			if a.c.commit(fh) != stOK {
				t.Fatal(a.c.log)
			}
			want := map[string][]byte{tc.want: body}
			for _, d := range tc.dirs {
				want[d] = nil
			}
			untilTrue(t, "the hidden file goes", func() bool {
				a.send()
				f, _ := a.spool.meta.Fronts()
				return a.waiting() == 0 && len(f) == 0
			})
			a.treeIs(want)
		})
	}
}

// Somebody deletes the hidden file on the server. The app says that a part is lost, and
// uploads nothing that has a gap.
func TestHiddenFileOfALargeSaveIsDeleted(t *testing.T) {
	old, body := patternedPayload(3<<20, 9), patternedPayload(testLarge, 1)
	for _, ended := range []bool{false, true} {
		t.Run(fmt.Sprintf("ended=%v", ended), func(t *testing.T) {
			eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
				was := frontRetryWait
				frontRetryWait = 50 * time.Millisecond
				defer func() { a.stop(); a.run(); frontRetryWait = was }()
				a.onServer("/x.mov", old)
				fh := a.emptied("x.mov")
				a.uploads(false)
				size := testHalf
				if ended {
					size = testLarge
				}
				a.put(fh, 0, body[:size])
				if a.c.commit(fh) != stOK {
					t.Fatal(a.c.log)
				}
				a.movedAlready("x.mov")
				e, _ := a.spool.LookupActive("x.mov")
				f := e.frontNow()
				f.step.Lock() // the mover must not open it again before it is gone
				if f.w != nil {
					_ = f.w.Close()
					f.w = nil
				}
				a.gone(a.fronts()[0])
				f.step.Unlock()
				for off := size; off < testLarge; off += 256 << 10 {
					if st := a.c.writeOnceAt(fh, uint64(off), body[off:off+256<<10]); st != stOK && st != stJukebox {
						break // the program hears of it
					}
				}
				a.uploads(true) // if all of it found room, the upload finds it out
				untilTrue(t, "the save is set aside", func() bool { a.send(); f, _ := a.spool.FailedSaves(); return len(f) == 1 })
				if f, _ := a.spool.FailedSaves(); f[0].LastError != savedFrontGone || f[0].Kind != FailedKept {
					t.Errorf("listed as %+v", f[0])
				}
				if got, _ := a.serverFile("x.mov"); !bytes.Equal(got, old) {
					t.Errorf("the server has %d bytes, want the old file", len(got))
				}
			})
		})
	}
}

// gone removes a file of the server behind the app's back.
func (a *offlineApp) gone(name string) {
	a.t.Helper()
	if a.cl != nil {
		if err := a.cl.pubDoorClient.Unlink(context.Background(), 1, name); err != nil {
			a.t.Fatal(err)
		}
		return
	}
	if err := os.Remove(filepath.Join(a.nas, name)); err != nil {
		a.t.Fatal(err)
	}
}

// A teammate saves the file in the moment in which the hidden file gets the name.
func TestTeammateSavesAtTheEndOfALargeSave(t *testing.T) {
	old, body, theirs := patternedPayload(3<<20, 9), patternedPayload(testLarge, 1), patternedPayload(2<<20, 8)
	for _, step := range []string{"send", "dated"} {
		t.Run(step, func(t *testing.T) {
			eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
				a.onServer("/x.mov", old)
				fh := a.emptied("x.mov")
				a.put(fh, 0, body)
				if a.c.commit(fh) != stOK {
					t.Fatal(a.c.log)
				}
				came, _ := a.atStep("x.mov", step, func() { a.teammate("x.mov", theirs) })
				a.serverHasBoth("x.mov", theirs, body)
				if !came.Load() {
					t.Fatal("the step never came")
				}
			})
		})
	}
}

// A database writes small blocks here and there in a very large file. The record of the
// local copy has a limited size, and the app stays inside it.
func TestLargeSaveInVeryManyPieces(t *testing.T) {
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(testLarge, 1)
		fh := a.created("x.db")
		a.put(fh, 0, body)
		a.movedAlready("x.db")
		rng := rand.New(rand.NewSource(3))
		for i := range 1500 {
			off := rng.Intn(testLarge/8192) * 8192
			copy(body[off:off+8192], patternedPayload(8192, byte(i)))
			a.write(fh, off, body[off:off+8192], stOK)
			if i%100 == 0 && a.c.commit(fh) != stOK {
				t.Fatal(a.c.log)
			}
		}
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		e, _ := a.spool.LookupActive("x.db")
		e.mu.RLock()
		parts, rec := len(e.front.moved), recordOf(t, e.spoolFile)
		e.mu.RUnlock()
		if parts > frontMaxParts || len(rec.encode()) > recordMaxBytes {
			t.Errorf("%d parts, a record of %d bytes", parts, len(rec.encode()))
		}
		a.holds(a.c, "before the upload has ended", "/x.db", body, false)
		a.allSent(map[string][]byte{"x.db": body})
	})
}

// A file with a second name on the server is written in place, so a save over it must fit
// in the room. The program hears it at once, and the app says why.
func TestLargeSaveOverAFileWithTwoNames(t *testing.T) {
	a := smallRoomApp(t, false)
	old, body := patternedPayload(3<<20, 9), patternedPayload(testLarge, 1)
	a.onServer("/x.mov", old)
	fh := a.emptied("x.mov")
	a.twoNames("x.mov") // before that, the save would go into the server's file at once
	off, st := 0, uint32(stOK)
	for ; off < testLarge && (st == stOK || st == stJukebox); off += 256 << 10 {
		if st = a.c.writeOnceAt(fh, uint64(off), body[off:off+256<<10]); st == stJukebox {
			off -= 256 << 10
		}
	}
	if st != stNoSpace {
		t.Fatalf("the save ended with %d at %d", st, off)
	}
	if got, _ := a.serverFile("x.mov"); !bytes.Equal(got, old) {
		t.Errorf("the server has %d bytes, want the old file", len(got))
	}
	if n := a.fronts(); len(n) != 0 {
		t.Errorf("hidden files: %q", n)
	}
	e, _ := a.spool.LookupActive("x.mov")
	e.mu.Lock()
	defer e.mu.Unlock()
	if why := e.noRoomReasonLocked(); !strings.Contains(why, "the file on the server has other names") {
		t.Errorf("the reason: %q", why)
	}
}

// A program changes bytes in the moment in which they go up. The server must end with the
// new ones, whatever the hidden file got first.
func TestWriteDuringAPiece(t *testing.T) {
	for _, step := range []string{"written", "sent"} {
		t.Run(step, func(t *testing.T) {
			eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
				body := patternedPayload(testLarge, 1)
				var n atomic.Int32
				at := func(now string, e *SpoolEntry) {
					if now != step || n.Add(1) > 4 {
						return
					}
					e.mu.RLock()
					off := e.front.sending[0].start + 12_345
					e.mu.RUnlock()
					part := patternedPayload(100_000, byte(40+n.Load()))
					if _, err := e.WriteAt(part, off); err != nil {
						t.Error(err)
					}
					copy(body[off:], part) // the program does not send this part again
				}
				testFrontStep.Store(&at)
				fh := a.created("x.mov")
				sent := slices.Clone(body)
				a.put(fh, 0, sent)
				if a.c.commit(fh) != stOK {
					t.Fatal(a.c.log)
				}
				untilTrue(t, "the upload ends", func() bool { a.send(); return a.waiting() == 0 })
				a.allSent(map[string][]byte{"x.mov": body})
				if n.Load() < 4 {
					t.Errorf("only %d pieces", n.Load())
				}
			})
		})
	}
}

// A large save over a file keeps the mode of the file, and has the date that the program
// gave it.
func TestLargeSaveKeepsWhatTheOldFileHad(t *testing.T) {
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		body, date := patternedPayload(testLarge, 1), time.Unix(1700000000, 0)
		a.onServer("/x.mov", patternedPayload(3<<20, 9))
		a.chmod("x.mov", 0o600)
		mode := func() (os.FileMode, time.Time) {
			if a.cl != nil {
				attr, _ := a.cl.fileAttr("x.mov")
				return os.FileMode(attr.Mode).Perm(), time.Unix(0, attr.Mtime)
			}
			fi, err := os.Stat(filepath.Join(a.nas, "x.mov"))
			if err != nil {
				t.Fatal(err)
			}
			return fi.Mode().Perm(), fi.ModTime()
		}
		untilTrue(t, "the server has the mode", func() bool { m, _ := mode(); return m == 0o600 })
		file, tag := filepath.Join(a.nas, "x.mov"), make([]byte, 10)
		if a.cl == nil {
			if err := unix.Setxattr(file, "user.tag", []byte("red"), 0); err != nil {
				t.Fatal(err)
			}
		}
		a.put(a.emptied("x.mov"), 0, body)
		a.movedAlready("x.mov")
		save, _ := a.spool.LookupActive("x.mov")
		if done, err := save.setDate(date, true); !done || err != nil {
			t.Fatal(done, err)
		}
		a.allSent(map[string][]byte{"x.mov": body})
		if m, at := mode(); m != 0o600 || !at.Equal(date) {
			t.Errorf("mode %v, date %v", m, at)
		}
		if n, err := unix.Getxattr(file, "user.tag", tag); a.cl == nil && (err != nil || string(tag[:n]) != "red") {
			t.Errorf("the attribute: %q, %v", tag[:max(n, 0)], err)
		}
	})
}

// Another file has the hidden name: it is not a part of the save, and it stays.
func TestHiddenFileIsReplaced(t *testing.T) {
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		was := frontRetryWait
		frontRetryWait = 50 * time.Millisecond
		defer func() { a.stop(); a.run(); frontRetryWait = was }()
		a.uploads(false)
		fh := a.created("x.mov")
		a.put(fh, 0, patternedPayload(testLarge, 1))
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.movedAlready("x.mov")
		e, _ := a.spool.LookupActive("x.mov")
		e.frontNow().closeFiles()
		hidden, other := a.fronts()[0], patternedPayload(testLarge, 7)
		a.gone(hidden)
		a.teammate(hidden, other)
		a.uploads(true)
		untilTrue(t, "the save is set aside", func() bool { a.send(); f, _ := a.spool.FailedSaves(); return len(f) == 1 })
		if names, _ := a.server(); slices.Contains(names, "x.mov") {
			t.Error("the server has x.mov")
		}
		f, _ := a.spool.FailedSaves()
		if _, _, err := a.spool.DiscardFailed(FailedListID(f)); err != nil {
			t.Fatal(err)
		}
		untilTrue(t, "the note goes", func() bool { a.send(); f, _ := a.spool.meta.Fronts(); return len(f) == 0 })
		if got, _ := a.serverFile(hidden); !bytes.Equal(got, other) {
			t.Errorf("the other file has %d bytes", len(got))
		}
	})
}

// A WRITE was told to come later, and macOS comes back after half a minute at the latest.
// Until then the save is not taken for complete.
func TestSaveStaysOpenWhileItsWriteWaits(t *testing.T) {
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(2<<20, 1)
		fh := a.created("x")
		a.put(fh, 0, body[:1<<20])
		a.full(func() {
			if st := a.c.writeOnceAt(fh, 1<<20, body[1<<20:1<<20+4096]); st != stJukebox {
				t.Fatalf("a WRITE without room: %d", st)
			}
			if a.c.commit(fh) != stOK {
				t.Fatal(a.c.log)
			}
			for range 3 {
				a.spool.sweepOnce(0)
			}
			if e, ok := a.spool.LookupActive("x"); !ok || e.IsClosed() {
				t.Error("the save was closed without its last part")
			}
		})
		a.put(fh, 1<<20, body[1<<20:])
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.allSent(map[string][]byte{"x": body})
	})
}

// On a link that became slow, one flush takes longer than the limit. The bytes that go up
// count, but not those of requests that fail.
func TestSlowLinkIsNoDeadLink(t *testing.T) {
	for _, fails := range []bool{false, true} {
		t.Run(fmt.Sprintf("requests fail=%v", fails), func(t *testing.T) {
			a := smallRoomApp(t, false)
			was := capacityWaitDeadline
			roomPatience, capacityWaitDeadline = 8*time.Second, 6*time.Second
			a.spool.used.Add(testRoom) // else the limit is the longer one
			defer func() { capacityWaitDeadline = was; pin.SetBlockCacheMetricsSource(nil) }()
			var looks atomic.Int64
			pin.SetBlockCacheMetricsSource(func() ([]byte, bool) {
				n, bad := looks.Add(1), int64(0)
				if fails {
					bad = n
				}
				return fmt.Appendf(nil, "juicefs_object_request_data_bytes{method=\"PUT\"} %d\njuicefs_object_request_errors %d\n", n<<22, bad), true
			})
			want := errRoomLater
			if fails {
				want = ErrSpoolFull
			}
			if err := a.spool.waitForRoom(roomCall{name: "x"}, time.Now(), func() bool { return false }, nil); !errors.Is(err, want) || errors.Is(err, ErrSpoolFull) != fails {
				t.Errorf("the wait ended with %v after %d looks", err, looks.Load())
			}
		})
	}
}

// A save that has a hidden file goes on to it when there is room again, so the link does
// not stand still. A program that writes the same place again and again waits for its end.
func TestLargeSaveGoesOnWithRoom(t *testing.T) {
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(testLarge, 1)
		fh := a.created("x.mov")
		a.put(fh, 0, body[:testHalf])
		a.movedAlready("x.mov")
		e, _ := a.spool.LookupActive("x.mov")
		moved := func() int64 {
			e.mu.RLock()
			defer e.mu.RUnlock()
			return extentBytes(e.front.moved)
		}
		// Less than a block at the end can stay until the save ends.
		untilTrue(t, "the rest goes up", func() bool { return moved() > testHalf-frontAlign })
		const again = 5 << 20
		// Cross the rewrite threshold (again > moved/8), let any move admitted
		// before that threshold finish, then rewrite the range again if part of
		// it moved before the threshold so at least `again` bytes (>= frontAlign)
		// sit unmoved while steady is false.
		a.put(fh, 0, body[:again])
		untilTrue(t, "earlier move ends", func() bool {
			_, busy := a.spool.fronts.busy.Load(e.spoolFile)
			return !busy
		})
		if moved() > testHalf-again {
			a.put(fh, 0, body[:again])
		}
		for range 3 {
			e.lastWrite.Store(time.Now()) // keep the 1.5 s test sweeper from finalizing on a slow runner
			a.spool.wakeFronts()
			time.Sleep(frontPoll)
		}
		if e.IsClosed() {
			t.Fatal("the save closed while the program was still rewriting it")
		}
		if n := moved(); n > testHalf-again {
			t.Errorf("%d bytes are on the server, and the program writes them again", n)
		} else if n < testHalf-again-2*frontAlign {
			t.Errorf("%d bytes are on the server: more went away than the program writes again", n)
		}
		a.put(fh, testHalf, body[testHalf:])
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.allSent(map[string][]byte{"x.mov": body})
	})
}

// While all the WRITEs of a large save wait, macOS has no place for those of other files.
// So the last part of the room goes to them drop by drop, and the limit is longer.
func TestLastPartOfTheRoomGoesDropByDrop(t *testing.T) {
	a := smallRoomApp(t, false)
	const each = 256 << 10
	a.room(32 << 20) // the last part has 8 of these WRITEs
	fh := a.created("x.mov")
	a.offline()
	body := patternedPayload(32<<20, 1)
	off, fast, began := 0, 0, time.Now()
	var drops []time.Duration
	for ; off < len(body); off += each {
		one := time.Now()
		if st := a.c.writeOnceAt(fh, uint64(off), body[off:off+each]); st != stOK {
			break
		}
		if d := time.Since(one); d > dropEvery/2 {
			drops = append(drops, d)
		} else {
			fast++
		}
	}
	t.Logf("%d WRITEs at once, then %v, %v in all", fast, drops, time.Since(began))
	if off != 28<<20 || len(drops) < 6 || len(drops) > 8 {
		t.Errorf("%d MiB of the room were taken, %d WRITEs drop by drop", off>>20, len(drops))
	}
}

// The program pauses in the middle of a large save. That is not its end for the usual
// time, or a teammate would see half of the file under its name.
func TestPauseInALargeSaveIsNotItsEnd(t *testing.T) {
	eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
		body := patternedPayload(testLarge, 1)
		fh := a.created("x.mov")
		a.put(fh, 0, body[:testHalf])
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.movedAlready("x.mov")
		e, _ := a.spool.LookupActive("x.mov")
		for quiet, ends := range map[time.Duration]bool{31 * time.Second: false, 44 * time.Second: false, 46 * time.Second: true} {
			e.mu.Lock()
			was := e.lastWrite.Load()
			e.lastWrite.Store(time.Now().Add(-quiet))
			if got := e.idleLocked(30 * time.Second); got != ends {
				t.Errorf("after %v of silence the save has ended: %v, want %v", quiet, got, ends)
			}
			e.lastWrite.Store(was)
			e.mu.Unlock()
		}
		a.put(fh, testHalf, body[testHalf:])
		if a.c.commit(fh) != stOK {
			t.Fatal(a.c.log)
		}
		a.allSent(map[string][]byte{"x.mov": body})
	})
}

// A teammate deletes the file, or saves over it, before the last step of its upload has
// ended here. All of the save was on the server, so nothing of it is left to keep.
func TestFileOfALargeSaveChangesAtOnce(t *testing.T) {
	body, theirs := patternedPayload(testLarge, 1), patternedPayload(4096, 9)
	for what, want := range map[string]map[string][]byte{"deleted": nil, "saved over": {"x.mov": theirs}} {
		t.Run(what, func(t *testing.T) {
			a := smallRoomApp(t, false)
			ran := failLastStepOnce(a.drainer, "x.mov", func() {
				keepInode(t, filepath.Join(a.nas, "x.mov"))
				a.gone("x.mov")
				if want != nil {
					a.teammate("x.mov", theirs)
				}
			})
			if fh := a.created("x.mov"); !a.c.fill(fh, body) {
				t.Fatal(a.c.log)
			}
			a.allSent(want)
			if !*ran {
				t.Error("the last step did not fail, so this proves nothing")
			}
		})
	}
}

// The dispatcher waits for a slot, because slow uploads of small saves have them all. The
// hidden file of a deleted save goes all the same.
func TestHiddenFileGoesWhileSmallSavesCome(t *testing.T) {
	a := smallRoomApp(t, false)
	fh := a.created("x.mov")
	a.put(fh, 0, patternedPayload(testHalf, 1))
	a.movedAlready("x.mov")
	a.atStep("x.mov", "never", func() {}) // the hooks
	var waiting atomic.Int32
	release := make(chan struct{})
	t.Cleanup(func() { close(release) }) // before the app stops
	slow := func(step string, row *metadata.SpoolRow) {
		if strings.HasPrefix(row.NFSPath, "small") && step == "naming" {
			waiting.Add(1)
			<-release
		}
	}
	stepNow.Store(&slow)
	for n := range 40 {
		if !a.c.save(fmt.Sprintf("/small%d", n), []byte("x")) {
			t.Fatal(a.c.log)
		}
	}
	a.send()
	untilTrue(t, "uploads wait", func() bool { return waiting.Load() > 0 })
	time.Sleep(300 * time.Millisecond)
	if st := a.c.remove("/x.mov"); st != stOK {
		t.Fatal(st)
	}
	untilTrue(t, "the hidden file goes", func() bool { return len(a.fronts()) == 0 })
}
