package nfs

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/liveness"
	"github.com/lelanddutcher/juicemount/metadata"
)

func setOtherOwner(t *testing.T) {
	t.Helper()
	prev := derivClobberEUID
	derivClobberEUID = func() int { return os.Geteuid() + 1 }
	t.Cleanup(func() { derivClobberEUID = prev })
}

func teammateEditInPlace(t *testing.T, a *offlineApp, name string, body []byte) {
	t.Helper()
	if a.cl != nil {
		a.cl.mu.Lock()
		ino, ok := a.cl.resolveInoLocked(name)
		if !ok {
			a.cl.mu.Unlock()
			t.Fatalf("missing %s on engine", name)
		}
		a.cl.data[ino] = bytes.Clone(body)
		now := time.Now().UnixNano()
		attr := a.cl.attrs[ino]
		attr.Size = uint64(len(body))
		attr.Mtime = now
		attr.Ctime = now
		a.cl.attrs[ino] = attr
		a.cl.mu.Unlock()
		return
	}
	if err := os.WriteFile(filepath.Join(a.nas, name), body, 0o644); err != nil {
		t.Fatal(err)
	}
}

func makeServerReadOnly(t *testing.T, a *offlineApp, name string) {
	t.Helper()
	if a.cl != nil {
		a.cl.mu.Lock()
		ino, ok := a.cl.resolveInoLocked(name)
		if !ok {
			a.cl.mu.Unlock()
			t.Fatalf("missing %s on engine", name)
		}
		attr := a.cl.attrs[ino]
		attr.Mode = 0o444
		a.cl.attrs[ino] = attr
		a.cl.mu.Unlock()
	} else {
		p := filepath.Join(a.nas, name)
		if err := os.Chmod(p, 0o444); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(p, 0o644) })
	}
	if err := a.store.UpdateMode(name, 0o444); err != nil {
		t.Fatal(err)
	}
}

func TestWritableWholeFile(t *testing.T) {
	st := func(change func(st *unix.Stat_t)) *unix.Stat_t {
		s := &unix.Stat_t{Mode: unix.S_IFREG | 0o644, Uid: uint32(derivClobberEUID()), Nlink: 1} //nolint:gosec // test uid
		change(s)
		return s
	}
	for what, tc := range map[string]struct {
		st   *unix.Stat_t
		want bool
	}{
		"own file":           {st(func(*unix.Stat_t) {}), true},
		"another owner":      {st(func(s *unix.Stat_t) { s.Uid++ }), true},
		"private other user": {st(func(s *unix.Stat_t) { s.Uid++; s.Mode = unix.S_IFREG | 0o600 }), true},
		"two names":          {st(func(s *unix.Stat_t) { s.Nlink = 2 }), false},
		"may not be written": {st(func(s *unix.Stat_t) { s.Mode = unix.S_IFREG | 0o444 }), false},
		"a link":             {st(func(s *unix.Stat_t) { s.Mode = unix.S_IFLNK | 0o777 }), false},
	} {
		if got := writableWholeFile(tc.st); got != tc.want {
			t.Errorf("%s: got %v, want %v", what, got, tc.want)
		}
	}
}

// Emptying and rewriting a file owned by another user (as cp and /bin/cp do on a
// shared volume) goes through the local copy so concurrent teammate edits become
// conflict copies, while an uncontested upload writes into the existing file and
// keeps its owner.
func TestSaveInPlaceAnotherOwnerSpoolsAndKeepsConflict(t *testing.T) {
	old := patternedPayload(64<<10, 1)
	mine := patternedPayload(64<<10, 2)
	theirs := patternedPayload(64<<10, 7)

	t.Run("spools and keeps original inode when uncontested", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			setOtherOwner(t)
			a.onServer("/x.txt", old)
			_, before := a.serverFile("x.txt")
			a.uploads(false)
			a.saveOver("x.txt", mine)
			if got, _ := a.serverFile("x.txt"); !bytes.Equal(got, old) {
				t.Fatalf("cp over another owner's file mutated server immediately (%d bytes)", len(got))
			}
			if a.waiting() != 1 {
				t.Fatalf("waiting = %d, want 1", a.waiting())
			}
			a.uploads(true)
			a.ends(map[string][]byte{"x.txt": mine})
			if _, now := a.serverFile("x.txt"); now != before {
				t.Errorf("inode changed (%d -> %d): original owner was lost", before, now)
			}
		})
	})

	t.Run("teammate change while waiting produces conflict copy", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			setOtherOwner(t)
			a.onServer("/x.txt", old)
			a.uploads(false)
			a.saveOver("x.txt", mine)
			time.Sleep(20 * time.Millisecond)
			a.teammate("x.txt", theirs)
			a.uploads(true)
			a.beside("x.txt", theirs, mine)
		})
	})

	t.Run("unseen teammate edit in place before cp produces conflict copy", func(t *testing.T) {
		askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
			setOtherOwner(t)
			a.onServer("/x.txt", old)
			a.known("x.txt")
			time.Sleep(20 * time.Millisecond)
			teammateEditInPlace(t, a, "x.txt", theirs)
			a.saveOver("x.txt", mine)
			a.beside("x.txt", theirs, mine)
		})
	})

	t.Run("unseen teammate change before cp produces conflict copy", func(t *testing.T) {
		askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
			setOtherOwner(t)
			a.onServer("/x.txt", old)
			a.known("x.txt")
			time.Sleep(20 * time.Millisecond)
			a.teammate("x.txt", theirs)
			a.saveOver("x.txt", mine)
			a.beside("x.txt", theirs, mine)
		})
	})
}

// A read-only file owned by another user is still refused immediately for both cp
// (SETATTR size=0) and whole-file in-place writes.
func TestSaveInPlaceReadOnlyAnotherOwnerRefusedAtOnce(t *testing.T) {
	old := patternedPayload(16<<10, 1)
	mine := patternedPayload(16<<10, 2)

	eachEngine(t, func(t *testing.T, a *offlineApp) {
		setOtherOwner(t)
		a.onServer("/ro.txt", old)
		makeServerReadOnly(t, a, "ro.txt")
		_, fh := a.c.lookup("/ro.txt")
		if a.c.cut(fh) {
			t.Fatal("cut of read-only file succeeded; want refusal")
		}
		if a.waiting() != 0 {
			t.Fatalf("read-only cut spooled %d rows", a.waiting())
		}
		if st := a.c.writeOnceAt(fh, 0, mine); st == stOK {
			t.Fatal("whole-file write to read-only file succeeded; want refusal")
		}
		if a.waiting() != 0 {
			t.Fatalf("read-only write spooled %d rows", a.waiting())
		}
		if got, _ := a.serverFile("ro.txt"); !bytes.Equal(got, old) {
			t.Fatalf("read-only file bytes changed on server")
		}
	})
}

// A single WRITE from offset 0 that covers the entire file (an in-place save without
// O_TRUNC) leaves none of the old bytes, so it goes through the local copy atomically
// and preserves both versions on concurrent edits.
func TestWholeFileInPlaceWriteSpoolsAndKeepsConflict(t *testing.T) {
	old := patternedPayload(64<<10, 1)
	mine := patternedPayload(64<<10, 2)
	theirs := patternedPayload(64<<10, 7)

	for _, otherOwner := range []bool{false, true} {
		t.Run(fmt.Sprintf("otherOwner=%v", otherOwner), func(t *testing.T) {
			t.Run("spools and keeps conflict when teammate edits", func(t *testing.T) {
				eachEngine(t, func(t *testing.T, a *offlineApp) {
					if otherOwner {
						setOtherOwner(t)
					}
					a.onServer("/x.txt", old)
					_, fh := a.c.lookup("/x.txt")
					a.uploads(false)
					if st := a.c.writeOnceAt(fh, 0, mine); st != stOK {
						t.Fatalf("whole-file write: status %d", st)
					}
					if !a.c.cutAt(fh, uint64(len(mine))) {
						t.Fatalf("ftruncate to same size failed: %v", a.c.log)
					}
					if st := a.c.commit(fh); st != stOK {
						t.Fatalf("commit: status %d", st)
					}
					if got, _ := a.serverFile("x.txt"); !bytes.Equal(got, old) {
						t.Fatalf("whole-file in-place write mutated server immediately")
					}
					if a.waiting() != 1 {
						t.Fatalf("waiting = %d, want 1", a.waiting())
					}
					time.Sleep(20 * time.Millisecond)
					a.teammate("x.txt", theirs)
					a.uploads(true)
					a.beside("x.txt", theirs, mine)
				})
			})

			t.Run("unseen teammate edit before write produces conflict copy", func(t *testing.T) {
				askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
					if otherOwner {
						setOtherOwner(t)
					}
					a.onServer("/x.txt", old)
					a.known("x.txt")
					_, fh := a.c.lookup("/x.txt")
					time.Sleep(20 * time.Millisecond)
					a.teammate("x.txt", theirs)
					if st := a.c.writeOnceAt(fh, 0, mine); st != stOK {
						t.Fatalf("whole-file write: status %d", st)
					}
					if st := a.c.commit(fh); st != stOK {
						t.Fatalf("commit: status %d", st)
					}
					a.beside("x.txt", theirs, mine)
				})
			})

			t.Run("uncontested drains and preserves owner", func(t *testing.T) {
				eachEngine(t, func(t *testing.T, a *offlineApp) {
					if otherOwner {
						setOtherOwner(t)
					}
					a.onServer("/x.txt", old)
					_, before := a.serverFile("x.txt")
					_, fh := a.c.lookup("/x.txt")
					if st := a.c.writeOnceAt(fh, 0, mine); st != stOK {
						t.Fatalf("whole-file write: status %d", st)
					}
					if st := a.c.commit(fh); st != stOK {
						t.Fatalf("commit: status %d", st)
					}
					a.ends(map[string][]byte{"x.txt": mine})
					_, now := a.serverFile("x.txt")
					if otherOwner && now != before {
						t.Errorf("inode changed (%d -> %d): original owner was lost", before, now)
					}
					if !otherOwner && now == before {
						t.Errorf("own file was overwritten in place instead of replaced atomically")
					}
				})
			})
		})
	}
}

// Partial in-place writes and writes where the server grew past the write end still go
// directly to the server so untouched tail bytes are never dropped.
func TestWholeFileInPlaceFallbacksAndNoSpace(t *testing.T) {
	old := patternedPayload(64<<10, 1)
	patch := patternedPayload(4<<10, 5)
	longer := patternedPayload(80<<10, 6)

	t.Run("partial write at offset 0 preserves tail", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x.txt", old)
			_, fh := a.c.lookup("/x.txt")
			if st := a.c.writeOnceAt(fh, 0, patch); st != stOK {
				t.Fatalf("partial write: status %d", st)
			}
			if a.waiting() != 0 {
				t.Fatalf("partial write spooled %d rows", a.waiting())
			}
			got, _ := a.serverFile("x.txt")
			want := append(bytes.Clone(patch), old[len(patch):]...)
			if !bytes.Equal(got, want) {
				t.Fatalf("server bytes mismatch: got %d bytes", len(got))
			}
		})
	})

	t.Run("teammate grew file past mirror size keeps conflict copy", func(t *testing.T) {
		askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
			a.onServer("/x.txt", patch)
			a.known("x.txt")
			time.Sleep(20 * time.Millisecond)
			teammateEditInPlace(t, a, "x.txt", longer)
			_, fh := a.c.lookup("/x.txt")
			head := patternedPayload(8<<10, 9)
			if st := a.c.writeOnceAt(fh, 0, head); st != stOK {
				t.Fatalf("write: status %d", st)
			}
			if st := a.c.commit(fh); st != stOK {
				t.Fatalf("commit: status %d", st)
			}
			a.beside("x.txt", longer, head)
		})
	})

	t.Run("ENOSPC leaves no 0-byte row and keeps old file intact", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x.txt", old)
			was := capacityWaitDeadline
			capacityWaitDeadline = 50 * time.Millisecond
			t.Cleanup(func() { capacityWaitDeadline = was })
			_, fh := a.c.lookup("/x.txt")
			used := a.spool.used.Load()
			a.spool.used.Store(a.spool.capacity)
			t.Cleanup(func() { a.spool.used.Store(used) })

			const stNoSpace = 28
			if st := a.c.writeOnceAt(fh, 0, patternedPayload(64<<10, 3)); st != stNoSpace {
				t.Fatalf("write with full spool: status %d, want %d", st, stNoSpace)
			}
			if _, active := a.spool.LookupActive("x.txt"); active {
				t.Fatalf("failed write left an active 0-byte spool entry")
			}
			if a.waiting() != 0 {
				t.Fatalf("failed write left %d spool rows", a.waiting())
			}
			if got, _ := a.serverFile("x.txt"); !bytes.Equal(got, old) {
				t.Fatalf("server file was modified on ENOSPC")
			}
			a.holds(a.c, "after ENOSPC", "/x.txt", old, false)
			if info, err := (&juiceFS{handler: a.srv.Handler()}).Stat("x.txt"); err != nil || info.Size() != int64(len(old)) {
				t.Fatalf("mirror size after ENOSPC = %v, %v; want %d", info, err, len(old))
			}
		})
	})
}

// A whole-file in-place write over a teammate's version that nobody here has read goes
// beside it as a conflict copy, while a partial write is still refused with EROFS.
func TestWholeFileInPlaceOverUnreadVersionGoesBeside(t *testing.T) {
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.unread("x", teamMine)
		_, fh := a.c.lookup("/x")
		if st := a.c.writeOnceAt(fh, 0, []byte("short")); st != stRofs {
			t.Fatalf("partial write at offset 0: status %d, want %d", st, stRofs)
		}
		whole := patternedPayload(len(teamTheirs), 9)
		if st := a.c.writeOnceAt(fh, 0, whole); st != stOK {
			t.Fatalf("whole-file write over unread version: status %d", st)
		}
		if st := a.c.commit(fh); st != stOK {
			t.Fatalf("commit: status %d", st)
		}
		a.beside("x", teamTheirs, whole)
	})
}

// On a mount where stat reports the local UID for every file, Redis reports the true
// owner. Both cp and whole-file in-place writes spool when Redis says another user owns
// the file, preserve the original inode when uncontested, and save a conflict copy when a
// teammate changes the file first.
func TestSaveInPlaceAndWholeFileWithRedisOwner(t *testing.T) {
	skipRoot(t)
	old := patternedPayload(32<<10, 1)
	mine := patternedPayload(32<<10, 2)
	theirs := patternedPayload(32<<10, 7)
	otherOwner := uint32(os.Geteuid()) + 1

	for _, how := range []string{"cp", "whole-file inplace"} {
		for _, contested := range []bool{false, true} {
			name := fmt.Sprintf("%s/contested=%v", how, contested)
			t.Run(name, func(t *testing.T) {
				a := startOfflineApp(t)
				truthfulRedis(t, &juiceFS{handler: a.srv.Handler()}, a.nas, false)
				prev := redisFileAt
				redisFileAt = func(rc *metadata.RedisClient, ctx context.Context, folder uint64, entry string, inode uint64) (metadata.FileNow, error) {
					now, err := rc.FileAt(ctx, folder, entry, inode)
					now.Owner = otherOwner
					return now, err
				}
				t.Cleanup(func() { redisFileAt = prev })

				a.onServer("/x.txt", old)
				a.known("x.txt")
				_, before := a.serverFile("x.txt")

				a.uploads(false)
				if how == "cp" {
					a.saveOver("x.txt", mine)
				} else {
					_, fh := a.c.lookup("/x.txt")
					if st := a.c.writeOnceAt(fh, 0, mine); st != stOK {
						t.Fatalf("whole-file write: status %d", st)
					}
					if st := a.c.commit(fh); st != stOK {
						t.Fatalf("commit: status %d", st)
					}
				}
				if got, _ := a.serverFile("x.txt"); !bytes.Equal(got, old) {
					t.Fatalf("%s mutated server immediately", how)
				}
				if a.waiting() != 1 {
					t.Fatalf("waiting = %d, want 1", a.waiting())
				}

				if contested {
					time.Sleep(20 * time.Millisecond)
					a.teammate("x.txt", theirs)
					a.uploads(true)
					a.beside("x.txt", theirs, mine)
					return
				}
				a.uploads(true)
				a.ends(map[string][]byte{"x.txt": mine})
				if _, now := a.serverFile("x.txt"); now != before {
					t.Errorf("inode changed (%d -> %d): original owner was lost", before, now)
				}
			})
		}
	}
}

func startTwoAppsOn(t *testing.T, direct bool) (*offlineApp, *offlineApp) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root reads every folder")
	}
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "1")
	was := pin.IsUserOffline()
	liveness.Reset()

	sharedDir := memoryDir(t)
	sharedNas := filepath.Join(sharedDir, "nas")
	if err := os.MkdirAll(sharedNas, 0o755); err != nil {
		t.Fatal(err)
	}
	var sharedCL *pubDoorClient
	if direct {
		sharedCL = newPubDoorClient()
		sharedCL.children[1] = map[string]uint64{}
	}

	makeApp := func() *offlineApp {
		a := &offlineApp{timeoutApp: &timeoutApp{t: t, dir: memoryDir(t)}, hang: 1500 * time.Millisecond}
		a.nas = sharedNas
		if sharedCL != nil {
			a.cl = &cutClient{pubDoorClient: sharedCL, a: a}
		} else if err := os.Symlink(sharedNas, filepath.Join(a.dir, "nas")); err != nil {
			t.Fatal(err)
		}
		a.run()
		t.Cleanup(func() {
			pin.SetOffline(was)
			a.stop()
		})
		return a
	}
	return makeApp(), makeApp()
}

// Two apps saving to the same file owned by another user concurrently keep both versions
// (original + conflict copy) across cp+cp, rename+cp, and inplace+inplace on both engines.
func TestConcurrentTwoAppsKeepBothVersions(t *testing.T) {
	old := patternedPayload(64<<10, 1)
	verA := patternedPayload(64<<10, 2)
	verB := patternedPayload(64<<10, 7)

	doSave := func(t *testing.T, a *offlineApp, how string, body []byte) {
		t.Helper()
		switch how {
		case "cp":
			a.saveOver("x.txt", body)
		case "rename":
			a.saveByRename("x.txt", body)
		case "inplace":
			_, fh := a.c.lookup("/x.txt")
			if st := a.c.writeOnceAt(fh, 0, body); st != stOK {
				t.Errorf("inplace write: status %d", st)
				return
			}
			if !a.c.cutAt(fh, uint64(len(body))) {
				t.Errorf("inplace ftruncate failed: %v", a.c.log)
				return
			}
			if st := a.c.commit(fh); st != stOK {
				t.Errorf("inplace commit: status %d", st)
			}
		default:
			t.Errorf("unknown save mode %q", how)
		}
	}

	for _, tc := range []struct {
		name      string
		howA      string
		howB      string
		otherUser bool
	}{
		{"cp+cp other owner", "cp", "cp", true},
		{"rename+cp other owner", "rename", "cp", true},
		{"inplace+inplace other owner", "inplace", "inplace", true},
		{"inplace+inplace same owner", "inplace", "inplace", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, eng := range []struct {
				name   string
				direct bool
			}{{"fuse", false}, {"direct", true}} {
				t.Run(eng.name, func(t *testing.T) {
					if tc.otherUser {
						setOtherOwner(t)
					}
					a1, a2 := startTwoAppsOn(t, eng.direct)
					a1.onServer("/x.txt", old)
					a1.known("x.txt")
					row := *a1.store.LookupByPath("x.txt")
					row.Version = metadata.MirrorToken{}
					if err := a2.store.Insert(&row); err != nil {
						t.Fatal(err)
					}

					// Hold uploads while both clients save concurrently, modeling a tight
					// race where both Macs finish their local save before either upload lands.
					a1.uploads(false)
					a2.uploads(false)
					var wg sync.WaitGroup
					wg.Add(2)
					go func() {
						defer wg.Done()
						doSave(t, a1, tc.howA, verA)
					}()
					go func() {
						defer wg.Done()
						doSave(t, a2, tc.howB, verB)
					}()
					wg.Wait()

					if got, _ := a1.serverFile("x.txt"); !bytes.Equal(got, old) {
						t.Fatalf("concurrent saves mutated server before drain")
					}
					if a1.waiting() != 1 || a2.waiting() != 1 {
						t.Fatalf("waiting = (%d, %d), want (1, 1)", a1.waiting(), a2.waiting())
					}

					// Let a1 land first, then a2 (with a tick between so mtime advances on
					// in-place uploads that keep the original inode).
					time.Sleep(20 * time.Millisecond)
					a1.uploads(true)
					untilTrue(t, "a1 drains", func() bool { a1.send(); return a1.waiting() == 0 })
					a2.uploads(true)
					untilTrue(t, "a2 drains", func() bool { a2.send(); return a2.waiting() == 0 })

					names, read := a1.server()
					if len(names) != 2 {
						t.Fatalf("server has %q, want x.txt and 1 conflict copy", names)
					}
					var bodies [][]byte
					conflictCount := 0
					for _, n := range names {
						if strings.Contains(n, " (conflict ") {
							conflictCount++
						}
						bodies = append(bodies, read(n))
					}
					if conflictCount != 1 {
						t.Fatalf("expected 1 conflict copy, got names %q", names)
					}
					hasA := slices.ContainsFunc(bodies, func(b []byte) bool { return bytes.Equal(b, verA) })
					hasB := slices.ContainsFunc(bodies, func(b []byte) bool { return bytes.Equal(b, verB) })
					if !hasA || !hasB {
						t.Fatalf("lost a version: hasA=%v hasB=%v names=%q", hasA, hasB, names)
					}
				})
			}
		})
	}
}

// A whole-file WRITE from offset 0 that arrives as part of a concurrent in-place write
// stream must never break FIFO ordering of overlapping writes: when other WRITEs are
// already queued in writeTurns it stays on the direct in-place path, and if follow-up
// WRITEs arrive against a whole-file spool entry they remain serialized in writeTurns.
func TestWholeFileInPlaceWritePreservesFIFOOrderOfOverlappingWrites(t *testing.T) {
	initial := patternedPayload(1063, 1)
	head := patternedPayload(4064, 2)
	early := bytes.Repeat([]byte{0xAA}, 1730)
	late := bytes.Repeat([]byte{0xBB}, 9175)

	t.Run("queued batch stays on direct write path in FIFO order", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x", initial)
			_, fh := a.c.lookup("/x")
			free := a.holdLine("x")
			w0 := a.inLine(a.c, fh, 0, head)
			w1 := a.inLine(a.c, fh, 57571, early)
			w2 := a.inLine(a.c, fh, 55803, late)
			free()
			for i, ch := range []chan uint32{w0, w1, w2} {
				if st := <-ch; st != stOK {
					t.Fatalf("write %d: status %d", i, st)
				}
			}
			if _, active := a.spool.LookupActive("x"); active {
				t.Fatal("queued multi-write batch opened a spool entry instead of staying on writeTurns")
			}
			if a.waiting() != 0 {
				t.Fatalf("waiting = %d, want 0", a.waiting())
			}
			got, _ := a.serverFile("x")
			want := make([]byte, 55803+len(late))
			copy(want[0:], head)
			copy(want[57571:], early)
			copy(want[55803:], late)
			if !bytes.Equal(got, want) {
				t.Fatalf("server bytes mismatch: got %d bytes, first diff at %d", len(got), firstOther(got, want))
			}
		})
	})

	t.Run("follow-up overlapping writes stay ordered in writeTurns", func(t *testing.T) {
		eachEngine(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x", initial)
			_, fh := a.c.lookup("/x")
			if st := a.c.writeOnceAt(fh, 0, head); st != stOK {
				t.Fatalf("whole-file write: status %d", st)
			}
			if _, active := a.spool.LookupActive("x"); !active {
				t.Fatal("standalone whole-file write did not open a spool entry")
			}
			free := a.holdLine("x")
			before := a.entered()
			w1 := a.inLine(a.c, fh, 57571, early)
			w2 := a.inLine(a.c, fh, 55803, late)
			after := a.entered()
			if after-before != 2 {
				free()
				t.Fatalf("follow-up writes bypassed writeTurns (entered delta = %d, want 2)", after-before)
			}
			select {
			case st := <-w1:
				free()
				t.Fatalf("write 1 completed while writeTurns was held (status %d)", st)
			default:
			}
			free()
			for i, ch := range []chan uint32{w1, w2} {
				if st := <-ch; st != stOK {
					t.Fatalf("write %d: status %d", i+1, st)
				}
			}
			if st := a.c.commit(fh); st != stOK {
				t.Fatalf("commit: status %d", st)
			}
			want := make([]byte, 55803+len(late))
			copy(want[0:], head)
			copy(want[57571:], early)
			copy(want[55803:], late)
			a.ends(map[string][]byte{"x": want})
		})
	})
}

// F1 regression: this Mac shows x as empty; a teammate fills x (in place or by rename);
// a program here writes into the empty file it sees. Both versions must be kept (no
// overwrite of the teammate's bytes on resend, and no ESTALE on rename-over).
func TestEmptyShownTeammateFilledKeepsBothVersions(t *testing.T) {
	theirs := patternedPayload(10<<10, 7)
	ours := []byte("abc-our-bytes")
	for _, how := range []string{"in-place-resend", "rename-over"} {
		t.Run(how, func(t *testing.T) {
			askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
				a.onServer("/x", nil)
				a.known("x")
				_, fh := a.c.lookup("/x")
				time.Sleep(20 * time.Millisecond)
				if how == "rename-over" {
					a.teammate("x", theirs)
				} else {
					teammateEditInPlace(t, a, "x", theirs)
				}
				st := a.c.writeOnceAt(fh, 0, ours)
				if st == 10008 && how == "in-place-resend" {
					row := *a.store.LookupByPath("x")
					row.Size = int64(len(theirs))
					row.Mtime = time.Now()
					if err := a.store.Insert(&row); err != nil {
						t.Fatal(err)
					}
					st = a.c.writeOnceAt(fh, 0, ours)
				}
				if st != stOK {
					t.Fatalf("WRITE status = %d, want OK", st)
				}
				if cst := a.c.commit(fh); cst != stOK {
					t.Fatalf("COMMIT status = %d, want OK", cst)
				}
				for end := time.Now().Add(15 * time.Second); time.Now().Before(end); {
					a.send()
					if a.waiting() == 0 {
						break
					}
					time.Sleep(20 * time.Millisecond)
				}
				names, read := a.server()
				if got := read("x"); !bytes.Equal(got, theirs) {
					t.Fatalf("teammate's file at x was overwritten (len=%d, names=%v)", len(got), names)
				}
				foundOurs := false
				for _, n := range names {
					if n != "x" && bytes.Equal(read(n), ours) {
						foundOurs = true
						break
					}
				}
				if !foundOurs {
					t.Fatalf("our conflict copy missing from server (names=%v)", names)
				}
			})
		})
	}
}

// T4 guard: when the mirror is stale (4 KiB) and a teammate grew the file on the server
// (80 KiB) without Redis, a whole-looking 8 KiB WRITE at offset 0 must not truncate the
// teammate's 80 KiB file down to 8 KiB.
func TestWholeOverStaleMirrorLargerServerNeverTruncates(t *testing.T) {
	small := patternedPayload(4<<10, 5)
	longer := patternedPayload(80<<10, 6)
	head := patternedPayload(8<<10, 9)
	eachEngine(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x.txt", small)
		time.Sleep(20 * time.Millisecond)
		teammateEditInPlace(t, a, "x.txt", longer)
		_, fh := a.c.lookup("/x.txt")
		_ = a.c.writeOnceAt(fh, 0, head)
		_ = a.c.commit(fh)
		for end := time.Now().Add(15 * time.Second); time.Now().Before(end); {
			a.send()
			if a.waiting() == 0 {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		_, read := a.server()
		got := read("x.txt")
		if len(got) != len(longer) {
			t.Fatalf("server x.txt truncated to %d bytes, want %d", len(got), len(longer))
		}
		if !bytes.Equal(got, longer) {
			t.Fatalf("teammate's bytes in x.txt were overwritten")
		}
	})
}

// T8 guard: when a teammate's rename-over reaches the mirror between handle lookup and
// startOverWithBytes's checkHandleName re-check, the whole-file write must be rejected
// instead of replacing the teammate's file.
func TestWholeOverFeedBetweenOpenAndWriteKeepsTeammate(t *testing.T) {
	old := patternedPayload(8<<10, 1)
	theirs := patternedPayload(8<<10, 7)
	ours := patternedPayload(8<<10, 2)
	askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
		a.onServer("/x", old)
		a.known("x")
		_, fh := a.c.lookup("/x")
		time.Sleep(20 * time.Millisecond)
		a.teammate("x", theirs)
		var once sync.Once
		testWholeOverBeforeCheck = func(name string) {
			if name != "x" {
				return
			}
			once.Do(func() {
				_, ino := a.serverFile("x")
				if err := a.store.Insert(metadata.MakeEntry("x", false, int64(len(theirs)), time.Now(), ino)); err != nil {
					t.Error(err)
				}
			})
		}
		t.Cleanup(func() { testWholeOverBeforeCheck = nil })
		st := a.c.writeOnceAt(fh, 0, ours)
		testWholeOverBeforeCheck = nil
		_ = a.c.commit(fh)
		for end := time.Now().Add(15 * time.Second); time.Now().Before(end); {
			a.send()
			if a.waiting() == 0 {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		_, read := a.server()
		if !bytes.Equal(read("x"), theirs) {
			t.Fatalf("teammate's file at x was replaced (WRITE status=%d)", st)
		}
	})
}

// Whole-file write through an old handle after another client renamed over x (with Redis)
// must preserve the other client's file instead of overwriting it.
func TestWholeOverReplacedHandleAskingEnginesKeepsTeammate(t *testing.T) {
	old := patternedPayload(8<<10, 1)
	theirs := patternedPayload(8<<10, 7)
	ours := patternedPayload(8<<10, 2)
	askingEngines(t, func(t *testing.T, a *offlineApp, _ func()) {
		a.onServer("/x", old)
		_, fh := a.c.lookup("/x")
		a.teammate("x", theirs)
		_ = a.c.writeOnceAt(fh, 0, ours)
		_ = a.c.commit(fh)
		for end := time.Now().Add(15 * time.Second); time.Now().Before(end); {
			a.send()
			if a.waiting() == 0 {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		_, read := a.server()
		if !bytes.Equal(read("x"), theirs) {
			t.Fatalf("teammate's file at x was replaced")
		}
	})
}
