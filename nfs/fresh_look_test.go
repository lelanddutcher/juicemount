package nfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

// staleKernel stands for the kernel's cache of a FUSE mount. After change, which
// is a teammate's, lstat and fstat still answer what the file was before. The
// volume's Redis has the truth. This Mac's own renames are known at once.
type staleKernel struct {
	t     *testing.T
	root  string
	redis *volumeRedis
	mu    sync.Mutex
	was   map[string]unix.Stat_t
	drops atomic.Int64 // how often the cached bytes were dropped
}

func startStaleKernel(t *testing.T, root string) *staleKernel {
	t.Helper()
	k := &staleKernel{t: t, root: root, redis: startVolumeRedis(t, root), was: map[string]unix.Stat_t{}}
	lstat, fstat := kernelLstat, kernelFstat // offline_save_test.go has its own, for good
	kernelLstat = func(p string, st *unix.Stat_t) error {
		k.mu.Lock()
		old, ok := k.was[p]
		k.mu.Unlock()
		if ok {
			*st = old
			return nil
		}
		return unix.Lstat(p, st)
	}
	kernelFstat = func(fd int, st *unix.Stat_t) error {
		if err := unix.Fstat(fd, st); err != nil {
			return err
		}
		k.mu.Lock()
		defer k.mu.Unlock()
		for _, old := range k.was {
			if old.Ino == st.Ino {
				*st = old
			}
		}
		return nil
	}
	dropCachedBytes = func(*JuiceMountHandler, uint64, string) error { k.drops.Add(1); return nil }
	replace, noReplace := drainRenameReplace, drainRenameNoReplace
	own := func(rename func(string, string) error) func(string, string) error {
		return func(from, to string) error {
			err := rename(from, to)
			if err == nil {
				k.forget(from, to)
			}
			return err
		}
	}
	drainRenameReplace, drainRenameNoReplace = own(replace), own(noReplace)
	t.Cleanup(func() {
		kernelLstat, kernelFstat = lstat, fstat
		dropCachedBytes = (*JuiceMountHandler).refreshContentNow
		drainRenameReplace, drainRenameNoReplace = replace, noReplace
	})
	return k
}

// serve gives an app the volume's Redis.
func (k *staleKernel) serve(jfs *juiceFS, d *Drainer) *metadata.RedisClient {
	k.t.Helper()
	rc, err := metadata.NewRedisClient("redis://"+k.redis.ln.Addr().String()+"/1", jfs.handler.store)
	if err != nil {
		k.t.Fatal(err)
	}
	k.t.Cleanup(rc.Stop)
	jfs.handler.store.NoteHeard(time.Now()) // the app has its link
	jfs.handler.SetRedisClient(rc)
	d.ns = jfs.handler
	return rc
}

// truthfulRedis gives the app of a longer run a Redis that answers what the
// file at a name is. With events the app has another client already, for the
// events, and only that question goes to this one.
func truthfulRedis(t *testing.T, jfs *juiceFS, root string, events bool) {
	t.Helper()
	truth, err := metadata.NewRedisClient("redis://"+startVolumeRedis(t, root).ln.Addr().String()+"/1", jfs.handler.store)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(truth.Stop)
	if !events {
		jfs.handler.SetRedisClient(truth)
		// truthfulRedis stands in for an online Redis client backed by the local
		// test host without running Start()/syncServerTime; anchor server time at
		// zero offset so strict SAVE-71 ServerTimeAt guards see an online clock.
		now := time.Now()
		jfs.handler.store.NoteServerTime(now, now, now)
		return
	}
	redisFileAt = func(_ *metadata.RedisClient, ctx context.Context, folder uint64, name string, expect uint64) (metadata.FileNow, error) {
		return truth.FileAt(ctx, folder, name, expect)
	}
	t.Cleanup(func() { redisFileAt = (*metadata.RedisClient).FileAt })
}

func (k *staleKernel) forget(paths ...string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, p := range paths {
		delete(k.was, p)
	}
}

func (k *staleKernel) change(dest string, how func(dest string)) {
	var st unix.Stat_t
	if err := unix.Lstat(dest, &st); err != nil {
		k.t.Error(err)
	}
	k.mu.Lock()
	if _, ok := k.was[dest]; !ok {
		k.was[dest] = st
	}
	k.mu.Unlock()
	how(dest)
}

// teammatesChanges are the ways another client can change a file of ours.
func teammatesChanges(t *testing.T, theirs []byte) map[string]func(dest string) {
	return map[string]func(dest string){
		"in place":                    func(dest string) { overwrite(t, dest, theirs, false) },
		"in place, the old date back": func(dest string) { overwrite(t, dest, theirs, true) },
		"by a rename":                 func(dest string) { swapFile(t, dest, theirs) },
	}
}

func startStaleVolume(t *testing.T) (*juiceFS, *SpoolStore, *Drainer, string, *staleKernel) {
	t.Helper()
	jfs, spool, d, root := newSpoolWiredHandlerNoDrain(t)
	jfs.handler.drainer.Store(d)
	k := startStaleKernel(t, root)
	k.serve(jfs, d)
	return jfs, spool, d, root, k
}

// putListed puts a file of body on the volume and in the mirror, as the feed
// does (with nanoseconds).
func putListed(t *testing.T, jfs *juiceFS, dest, name string, body []byte) {
	t.Helper()
	if err := os.WriteFile(dest, body, 0o644); err != nil {
		t.Fatal(err)
	}
	listAsFeed(t, jfs, dest, name)
}

func listAsFeed(t *testing.T, jfs *juiceFS, dest, name string) {
	t.Helper()
	fi, err := os.Stat(dest)
	if err != nil {
		t.Fatal(err)
	}
	e := metadata.MakeEntry(name, false, fi.Size(), fi.ModTime(), statInode(fi))
	e.MtimeNsecKnown = true
	if err := jfs.handler.store.Insert(e); err != nil {
		t.Fatal(err)
	}
	// The next question to the feed was answered. Without that a save without a link
	// takes the file for a teammate's (metadata/last_heard.go).
	jfs.handler.store.NoteHeard(time.Now())
}

// wantFiles checks the file at dest, and the conflict copies beside it.
func wantFiles(t *testing.T, dest string, want []byte, copies ...[]byte) {
	t.Helper()
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, want) {
		t.Errorf("%s has %d bytes that are not the expected ones, %v", filepath.Base(dest), len(got), err)
	}
	ext := filepath.Ext(dest)
	found, _ := filepath.Glob(strings.TrimSuffix(dest, ext) + " (conflict*")
	if len(found) != len(copies) {
		t.Fatalf("conflict copies: %q, want %d", found, len(copies))
	}
	for i, c := range copies {
		if got, err := os.ReadFile(found[i]); err != nil || !bytes.Equal(got, c) {
			t.Errorf("the conflict copy has %d bytes that are not our save's, %v", len(got), err)
		}
	}
}

// A save by rename goes over the file that the application worked on, and over
// no change that a teammate made after the save. The kernel does not show it.
func TestChangeInTheKernelsBlindTimeStays(t *testing.T) {
	const name = "cut/edit.prproj" // the mirror does not list the folder
	ours, theirs := patternedPayload(900, 2), patternedPayload(900, 7)
	changes := teammatesChanges(t, theirs)
	changes["none"] = nil
	for what, change := range changes {
		for _, when := range []string{"before the upload", "directly before the rename"} {
			t.Run(what+", "+when, func(t *testing.T) {
				jfs, spool, d, root, k := startStaleVolume(t)
				dest := filepath.Join(root, name)
				if err := os.Mkdir(filepath.Dir(dest), 0o755); err != nil {
					t.Fatal(err)
				}
				putListed(t, jfs, dest, name, patternedPayload(900, 1))
				simulateNFSCreateThenWrite(t, jfs, name+".tmp", ours, 1<<20)
				if err := jfs.Rename(name+".tmp", name); err != nil {
					t.Fatal(err)
				}
				spool.sweepOnce(0)
				if change != nil && when == "before the upload" {
					k.change(dest, change)
				} else if change != nil {
					drainPreReplaceHook = func(dest string) { k.change(dest, change) }
					defer func() { drainPreReplaceHook = nil }()
				}
				drainAllForTest(t, d)
				if change == nil {
					wantFiles(t, dest, ours)
				} else {
					wantFiles(t, dest, theirs, ours)
				}
			})
		}
	}
}

// The same for a save that writes into the file itself (one made offline, or an
// upload that starts again): not one byte of the changed file is cut or written.
func TestChangeInTheKernelsBlindTimeStaysInPlace(t *testing.T) {
	const name = "clip.mov"
	ours, theirs := patternedPayload(900, 2), patternedPayload(900, 7)
	changes := teammatesChanges(t, theirs)
	changes["none"] = nil
	for what, change := range changes {
		for _, when := range []string{"before the upload", "after the decision", "after the chmod"} {
			for _, mode := range []os.FileMode{0o644, 0o444} {
				t.Run(fmt.Sprintf("%s, %s, mode %o", what, when, mode), func(t *testing.T) {
					if mode == 0o444 && (os.Geteuid() == 0 || what == "by a rename") {
						t.Skip("needs a file that refuses the write")
					}
					if when == "after the chmod" && (mode != 0o444 || what == "in place, the old date back") {
						t.Skip("only a read-only file has that step, and the chmod itself changes its change time")
					}
					jfs, spool, d, root, k := startStaleVolume(t)
					dest := filepath.Join(root, name)
					putListed(t, jfs, dest, name, patternedPayload(900, 1))
					if err := os.Chmod(dest, mode); err != nil {
						t.Fatal(err)
					}
					e := writeSpoolEntry(t, spool, name, ours) // its base is the file as it is
					if base, _, err := spool.Meta().DrainBase(e.ID()); err != nil || base.Kind != metadata.SpoolBasePresent {
						t.Fatalf("precondition: the base is %+v, %v", base, err)
					}
					do := func(dest string) {
						k.change(dest, func(dest string) {
							_ = os.Chmod(dest, 0o644)
							change(dest)
							if when != "after the chmod" { // else it can be written, as the upload made it
								_ = os.Chmod(dest, mode)
							}
						})
					}
					if change != nil && when == "before the upload" {
						do(dest)
					} else if change != nil && when == "after the chmod" {
						drainOwnReadOnlyHook = func(dest string) { drainOwnReadOnlyHook = nil; do(dest) }
						defer func() { drainOwnReadOnlyHook = nil }()
					} else if change != nil {
						drainCheckedHook = func(dest string) { drainCheckedHook = nil; do(dest) }
						defer func() { drainCheckedHook = nil }()
					}
					drainAllForTest(t, d)
					drainAllForTest(t, d)
					if change == nil {
						wantFiles(t, dest, ours)
					} else {
						wantFiles(t, dest, theirs, ours)
					}
				})
			}
		}
	}
}

// An upload whose last step was refused starts again, with or without a newer
// save. Its record of the file on the server holds only for that file.
func TestChangeInTheKernelsBlindTimeAfterARefusedEnd(t *testing.T) {
	for _, size := range []int{smallFile, largeFile} {
		theirs := patternedPayload(size, 7)
		for what, change := range teammatesChanges(t, theirs) {
			for _, then := range []string{"", "save again", "rename"} {
				t.Run(fmt.Sprintf("%d bytes, %s, %s", size, what, then), func(t *testing.T) {
					u := startEndless(t, "refused", size, false, nil)
					k := startStaleKernel(t, u.root)
					k.serve(u.jfs, u.d)
					k.change(u.dest, change)
					want := u.first
					switch then {
					case "save again":
						want = patternedPayload(size, 2)
						u.save(want)
					case "rename":
						if err := u.jfs.Rename(u.name, "final.mov"); err != nil {
							t.Fatal(err)
						}
						u.name = "final.mov"
						k.forget(u.dest) // this Mac's own rename
					}
					u.drain(3)
					if then == "rename" && what == "by a rename" {
						// The file under the old name was not ours any more.
						wantFiles(t, u.dest, theirs)
						wantFiles(t, filepath.Join(u.root, u.name), want)
						return
					}
					wantFiles(t, filepath.Join(u.root, u.name), theirs, want)
				})
			}
		}
	}
}

// Nobody else writes: no upload makes a conflict copy, also when it starts again.
func TestNoConflictWithTheVolumesOwnWord(t *testing.T) {
	for _, how := range []string{"refused", "failed", "released"} {
		for _, size := range []int{smallFile, largeFile} {
			for _, then := range []string{"", "save again", "rename", "rename, save again"} {
				t.Run(fmt.Sprintf("%s, %d bytes, %s", how, size, then), func(t *testing.T) {
					u := startEndless(t, how, size, false, nil)
					startStaleKernel(t, u.root).serve(u.jfs, u.d)
					want := u.first
					if strings.HasPrefix(then, "rename") {
						if err := u.jfs.Rename(u.name, "final.mov"); err != nil {
							t.Fatal(err)
						}
						u.name = "final.mov"
					}
					if strings.HasSuffix(then, "save again") {
						want = patternedPayload(size, 2)
						u.save(want)
					}
					u.ends(want, 0)
				})
			}
		}
	}
}

// JuiceFS keeps the bytes of a changed file as long as its date is the same. The
// comparison that lets an upload write over "its own" bytes drops them first.
func TestOwnBytesAreNotComparedFromTheCache(t *testing.T) {
	theirs := patternedPayload(smallFile, 7)
	for _, answers := range []bool{true, false} {
		t.Run(fmt.Sprintf("juicefs answers %v", answers), func(t *testing.T) {
			u := startEndless(t, "refused", smallFile, false, nil)
			if err := u.spool.Meta().ClaimDrainBaseStaged(u.id, inodeOfPath(t, u.dest)); err != nil {
				t.Fatal(err)
			}
			k := startStaleKernel(t, u.root)
			k.serve(u.jfs, u.d)
			// The change is on the server. A read shows it only after the drop.
			var shown bool
			dropCachedBytes = func(*JuiceMountHandler, uint64, string) error {
				k.drops.Add(1)
				if !answers {
					return errRefreshUnconfirmed
				}
				if !shown {
					shown = true
					k.change(u.dest, func(dest string) { overwrite(t, dest, theirs, true) })
				}
				return nil
			}
			u.save(patternedPayload(smallFile, 2))
			u.drain(1)
			if !answers {
				wantFiles(t, u.dest, u.first) // it waits; nothing is written
			}
			u.drain(directUnknownTries + 1)
			if k.drops.Load() == 0 {
				t.Fatal("the cached bytes were never dropped")
			}
			if answers {
				wantFiles(t, u.dest, theirs, patternedPayload(smallFile, 2))
			} else {
				wantFiles(t, u.dest, u.first, patternedPayload(smallFile, 2))
				if n := u.d.metrics.Uncompared.Load(); n != 1 {
					t.Errorf("counted %d times", n)
				}
			}
		})
	}
}

// Redis does not answer: that is never "unchanged". The save waits, keeps its
// tries, and arrives when Redis is back.
func TestSaveWaitsWhileTheServerDoesNotAnswer(t *testing.T) {
	shortServerPause(t)
	const name = "edit.prproj"
	ours, theirs := patternedPayload(900, 2), patternedPayload(900, 7)
	for _, inPlace := range []bool{false, true} {
		for _, changed := range []bool{false, true} {
			t.Run(fmt.Sprintf("in place %v, changed %v", inPlace, changed), func(t *testing.T) {
				jfs, spool, d, root, k := startStaleVolume(t)
				dest := filepath.Join(root, name)
				first := patternedPayload(900, 1)
				putListed(t, jfs, dest, name, first)
				if inPlace {
					writeSpoolEntry(t, spool, name, ours)
				} else {
					simulateNFSCreateThenWrite(t, jfs, name+".tmp", ours, 1<<20)
					if err := jfs.Rename(name+".tmp", name); err != nil {
						t.Fatal(err)
					}
					spool.sweepOnce(0)
				}
				now := first
				if changed {
					now = theirs
					k.change(dest, func(dest string) { overwrite(t, dest, theirs, false) })
				}
				rc := jfs.handler.redisClient.Load()
				away, err := metadata.NewRedisClientDeferred("redis://127.0.0.1:1/1", jfs.handler.store)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(away.Stop)
				jfs.handler.SetRedisClient(away)
				drainAllForTest(t, d)
				rows, err := spool.Meta().ListAll()
				if err != nil || len(rows) != 1 || rows[0].DrainState != metadata.DrainReady || rows[0].DrainAttempts != 0 {
					t.Fatalf("the row is not waiting with all its tries: %+v, %v", rows, err)
				}
				wantFiles(t, dest, now)
				jfs.handler.SetRedisClient(rc)
				untilTrue(t, "the save has an end", func() bool {
					drainAllForTest(t, d)
					rows, err := spool.Meta().ListAll()
					return err == nil && rows[0].DrainState != metadata.DrainReady
				})
				if changed {
					wantFiles(t, dest, theirs, ours)
				} else {
					wantFiles(t, dest, ours)
				}
			})
		}
	}
}

// An answer that makes no sense is not taken for a server that is away: the save
// uses its tries, and the app shows that it is paused. Its bytes stay here.
func TestSaveOverABrokenNameIsShown(t *testing.T) {
	const name = "edit.prproj"
	jfs, spool, d, root, k := startStaleVolume(t)
	dest := filepath.Join(root, name)
	first, ours := patternedPayload(900, 1), patternedPayload(900, 2)
	putListed(t, jfs, dest, name, first)
	simulateNFSCreateThenWrite(t, jfs, name+".tmp", ours, 1<<20)
	if err := jfs.Rename(name+".tmp", name); err != nil {
		t.Fatal(err)
	}
	spool.sweepOnce(0)
	k.redis.broken = name
	var row *metadata.SpoolRow
	untilTrue(t, "the save is shown", func() bool {
		drainAllForTest(t, d)
		rows, err := spool.Meta().ListAll()
		if err != nil || len(rows) != 1 {
			t.Fatal(rows, err)
		}
		row = rows[0]
		return !row.PauseSince.IsZero() && row.LastError != ""
	})
	if got, err := os.ReadFile(row.SpoolFile); err != nil || !bytes.Equal(got, ours) {
		t.Errorf("the save's bytes are not here any more: %d bytes, %v", len(got), err)
	}
	wantFiles(t, dest, first)
}

// The base of a save is the version that the application can have worked on. A
// teammate's change that this Mac had not shown yet is not in it.
func TestBaseOfASaveIsWhatThisMacShowed(t *testing.T) {
	const name = "edit.prproj"
	first, theirs := patternedPayload(900, 1), patternedPayload(950, 7)
	for what, tc := range map[string]struct {
		before func(t *testing.T, jfs *juiceFS, d *Drainer, k *staleKernel, dest string)
		theirs bool // the new version is the base
	}{
		"the mirror has the version before": {func(t *testing.T, jfs *juiceFS, d *Drainer, k *staleKernel, dest string) {
			overwrite(t, dest, theirs, false)
		}, false},
		"the kernel has the version before": {func(t *testing.T, jfs *juiceFS, d *Drainer, k *staleKernel, dest string) {
			k.change(dest, func(dest string) { overwrite(t, dest, theirs, false) })
			listAsFeed(t, jfs, dest, name)
		}, false},
		"the kernel has the change time before, as after a rename of ours": {func(t *testing.T, jfs *juiceFS, d *Drainer, k *staleKernel, dest string) {
			k.change(dest, func(dest string) { overwrite(t, dest, first, true) })
		}, true},
		"the kernel has the file before": {func(t *testing.T, jfs *juiceFS, d *Drainer, k *staleKernel, dest string) {
			k.change(dest, func(dest string) { swapFile(t, dest, theirs) })
			listAsFeed(t, jfs, dest, name)
		}, false},
		"both show the new one": {func(t *testing.T, jfs *juiceFS, d *Drainer, k *staleKernel, dest string) {
			overwrite(t, dest, theirs, false)
			listAsFeed(t, jfs, dest, name)
		}, true},
		"the kernel has the file before, and a program here opened the new one": {func(t *testing.T, jfs *juiceFS, d *Drainer, k *staleKernel, dest string) {
			k.change(dest, func(dest string) { swapFile(t, dest, theirs) })
			listAsFeed(t, jfs, dest, name)
			openedHere(t, jfs, dest)
		}, true},
		"it is this Mac's own write into the file": {func(t *testing.T, jfs *juiceFS, d *Drainer, k *staleKernel, dest string) {
			overwrite(t, dest, theirs, false)
			now := backendIdentity(t, dest)
			jfs.handler.store.NoteOwnBytes(name, now.Len, time.Unix(0, now.MtimeNs-1e6), time.Unix(0, now.MtimeNs+1e6))
		}, true},
		"it is an upload of ours that did not end": {func(t *testing.T, jfs *juiceFS, d *Drainer, k *staleKernel, dest string) {
			e := writeSpoolEntry(t, d.spool, name, theirs)
			k.change(dest, func(dest string) { swapFile(t, dest, theirs) })
			d.recordPlacedIdentity(e.ID(), 0, inodeOfPath(t, dest), 0)
		}, true},
		"it is a teammate's change of a file that we uploaded": {func(t *testing.T, jfs *juiceFS, d *Drainer, k *staleKernel, dest string) {
			e := writeSpoolEntry(t, d.spool, name, first)
			d.recordPlacedIdentity(e.ID(), 0, inodeOfPath(t, dest), 0)
			if _, err := d.spool.Meta().MarkDraining(e.ID()); err != nil {
				t.Fatal(err)
			}
			if _, err := d.spool.Meta().MarkDone(e.ID()); err != nil {
				t.Fatal(err)
			}
			d.spool.EvictIndex(name, e.ID())
			ownRow(t, jfs, name)
			k.change(dest, func(dest string) { overwrite(t, dest, theirs[:900], false) })
			k.forget(dest) // nothing but the mirror has the version before
		}, false},
		"the mirror has this Mac's own note of the file": {func(t *testing.T, jfs *juiceFS, d *Drainer, k *staleKernel, dest string) {
			ownRow(t, jfs, name)
		}, true},
	} {
		t.Run(what, func(t *testing.T) {
			jfs, _, d, root, k := startStaleVolume(t)
			dest := filepath.Join(root, name)
			putListed(t, jfs, dest, name, first)
			day := time.Now().Add(-24 * time.Hour).Truncate(time.Second).Add(700 * time.Millisecond)
			if err := os.Chtimes(dest, day, day); err != nil {
				t.Fatal(err)
			}
			listAsFeed(t, jfs, dest, name)
			was := backendIdentity(t, dest)
			tc.before(t, jfs, d, k, dest)
			now := backendIdentity(t, dest)
			got, _ := d.probeBase(name)
			if tc.theirs && got != now {
				t.Errorf("the base is %+v, want the file as it is: %+v", got, now)
			}
			was.CtimeNs = 0 // not known, so no file matches
			if e := jfs.handler.store.LookupByPath(name); e != nil && !e.MtimeNsecKnown {
				was.MtimeNs = e.Mtime.UnixNano()
			}
			if !tc.theirs && got != was {
				t.Errorf("the base is %+v, want the version before: %+v", got, was)
			}
		})
	}
}

// ownRow makes the mirror's row what an upload of this Mac leaves: whole seconds,
// without a word from Redis.
func ownRow(t *testing.T, jfs *juiceFS, name string) {
	t.Helper()
	was := jfs.handler.store.LookupByPath(name)
	e := metadata.MakeEntry(name, false, was.Size, was.Mtime.Truncate(time.Second), was.Inode)
	if err := errors.Join(jfs.handler.store.Delete(name), jfs.handler.store.Insert(e)); err != nil {
		t.Fatal(err)
	}
	if e := jfs.handler.store.LookupByPath(name); e == nil || e.MtimeNsecKnown {
		t.Fatalf("precondition: the row is %+v", e)
	}
}

// openedHere: a program on this Mac read the file that dest is now.
func openedHere(t *testing.T, jfs *juiceFS, dest string) {
	pool := jfs.handler.reads
	pool.mu.Lock()
	defer pool.mu.Unlock()
	pool.touched[inodeOfPath(t, dest)] = time.Now()
}

// The kernel can also be behind what this Mac's own save goes over. That is no
// reason for a conflict copy.
func TestOldAnswerOfTheKernelIsNoConflict(t *testing.T) {
	const name = "edit.prproj"
	jfs, spool, d, root, k := startStaleVolume(t)
	dest := filepath.Join(root, name)
	putListed(t, jfs, dest, name, patternedPayload(900, 1))
	k.change(dest, func(dest string) { swapFile(t, dest, patternedPayload(900, 3)) })
	listAsFeed(t, jfs, dest, name)
	openedHere(t, jfs, dest)
	simulateNFSCreateThenWrite(t, jfs, name+".tmp", patternedPayload(900, 2), 1<<20)
	if err := jfs.Rename(name+".tmp", name); err != nil {
		t.Fatal(err)
	}
	spool.sweepOnce(0)
	drainAllForTest(t, d)
	wantFiles(t, dest, patternedPayload(900, 2))
}

// The record of a large upload has the times that the server has. The kernel's
// can be older after the upload's own last steps, and then no look would match.
func TestRecordHasTheServersTimes(t *testing.T) {
	_, spool, d, root, k := startStaleVolume(t)
	const name = "clip.mov"
	dest := filepath.Join(root, name)
	body := patternedPayload(largeFile, 1)
	if err := os.WriteFile(dest, body, 0o644); err != nil {
		t.Fatal(err)
	}
	e := writeSpoolEntry(t, spool, name, body)
	if _, err := spool.Meta().MarkDraining(e.ID()); err != nil {
		t.Fatal(err)
	}
	row, err := spool.Meta().Get(e.ID())
	if err != nil {
		t.Fatal(err)
	}
	k.change(dest, func(dest string) {
		time.Sleep(5 * time.Millisecond)
		if err := os.Chmod(dest, 0o600); err != nil {
			t.Fatal(err)
		}
	})
	now := backendIdentity(t, dest)
	if !d.recordUploaded(d.nsRoute(), row, dest, now.Ino, time.Unix(0, now.MtimeNs)) {
		t.Fatal("no record")
	}
	if base, _, err := spool.Meta().DrainBase(row.ID); err != nil || base.CtimeNs != now.CtimeNs {
		t.Errorf("the record has the change time %d, the server %d, %v", base.CtimeNs, now.CtimeNs, err)
	}
}

// The comparison reads through the kernel, which can still have our file at the
// name when the server has a teammate's. These bytes prove nothing.
func TestBytesOfAnotherFileProveNothing(t *testing.T) {
	u := startEndless(t, "refused", smallFile, false, nil)
	if err := u.spool.Meta().ClaimDrainBaseStaged(u.id, inodeOfPath(t, u.dest)); err != nil {
		t.Fatal(err)
	}
	k := startStaleKernel(t, u.root)
	k.serve(u.jfs, u.d)
	overwrite(t, u.dest, patternedPayload(smallFile, 7), true)
	dropCachedBytes = func(*JuiceMountHandler, uint64, string) error {
		k.drops.Add(1)
		swapFile(t, u.dest, u.first) // what the kernel opens is not the file in question
		return nil
	}
	own, err := u.d.proveOwnBytes(u.d.nsRoute(), u.row(), u.base(), u.dest, u.stat(u.name))
	if err != nil || own.landed || own.why == "" || k.drops.Load() != 1 {
		t.Errorf("taken for our own bytes: %+v, %v", own, err)
	}
}

// What the looks cost: a new file asks the server nothing, and a save over a
// file asks once at the save and once before the rename.
func TestLooksOfOneSave(t *testing.T) {
	for _, name := range []string{"edit.prproj", "new.prproj", "cut/edit.prproj"} {
		over := name != "new.prproj"
		t.Run(name, func(t *testing.T) {
			jfs, spool, d, root, k := startStaleVolume(t)
			if err := os.Mkdir(filepath.Join(root, "cut"), 0o755); err != nil {
				t.Fatal(err)
			}
			listFolder(t, jfs, root, "cut")
			if over {
				putListed(t, jfs, filepath.Join(root, name), name, patternedPayload(900, 1))
			}
			var asked atomic.Int64
			k.redis.mu.Lock()
			k.redis.late = func(cmd, _ string) {
				if cmd == "HGET" {
					asked.Add(1)
				}
			}
			k.redis.mu.Unlock()
			simulateNFSCreateThenWrite(t, jfs, name+".tmp", patternedPayload(900, 2), 1<<20)
			if err := jfs.Rename(name+".tmp", name); err != nil {
				t.Fatal(err)
			}
			spool.sweepOnce(0)
			atSave := asked.Load()
			drainAllForTest(t, d)
			wantFiles(t, filepath.Join(root, name), patternedPayload(900, 2))
			want := int64(0)
			if over {
				want = 1
			}
			if atSave != want || asked.Load()-atSave != want {
				t.Errorf("%d questions at the save and %d at the upload, want %d and %d", atSave, asked.Load()-atSave, want, want)
			}
		})
	}
}

// The error of a silent server counts as a server that is away.
func TestSilentServerIsNotAFault(t *testing.T) {
	if !isInfraUnavailable(fmt.Errorf("open existing dest: %w", errServerSilent)) {
		t.Error("a silent server costs the save its tries")
	}
	if errors.Is(errServerSilent, os.ErrNotExist) {
		t.Error("a silent server is taken for a missing file")
	}
}
