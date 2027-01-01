//go:build linux || darwin

package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"
	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// renameOnceStatus sends a single NFS RENAME RPC without client retry so tests
// can observe an immediate NFS3ERR_JUKEBOX (10008) directly.
func (c *macClient) renameOnceStatus(from, to string) (uint32, time.Duration) {
	c.t.Helper()
	start := time.Now()
	r, err := c.v.Call(&struct {
		rpc.Header
		FromDir []byte
		From    string
		ToDir   []byte
		To      string
	}{hdr(nfsc.NFSProc3Rename), c.dir(from), path.Base(from), c.dir(to), path.Base(to)})
	if err != nil {
		c.t.Fatalf("RENAME %s->%s transport err: %v", from, to, err)
	}
	st, err := xdr.ReadUint32(r)
	if err != nil {
		c.t.Fatalf("RENAME %s->%s status read err: %v", from, to, err)
	}
	return st, time.Since(start)
}

// cutOnceStatus sends a single NFS SETATTR(size=0) RPC without retry so tests
// can observe an immediate NFS3ERR_JUKEBOX directly.
func (c *macClient) cutOnceStatus(fh []byte) (error, time.Duration) {
	c.t.Helper()
	start := time.Now()
	_, err := c.v.SetAttr(fh, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true}})
	return err, time.Since(start)
}

// SAVE-41: a rapid Cmd-S (save by rename) arriving right as the previous upload
// holds the namespace lease during install or completion waits briefly for the
// upload to finish instead of returning immediate JUKEBOX (which stalls macOS
// for 4–5 s).
func TestSave41RapidRenameDuringUploadFinish(t *testing.T) {
	for _, phase := range []string{"install", "complete"} {
		t.Run(phase, func(t *testing.T) {
			eachPauseApp(t, func(t *testing.T, a *offlineApp) {
				const finishHold = 120 * time.Millisecond
				v1 := patternedPayload(12<<10, 1)
				v2 := patternedPayload(14<<10, 2)

				inFinish := make(chan struct{}, 1)
				var armed atomic.Bool

				if phase == "install" {
					prev := drainPreInstallHook
					t.Cleanup(func() {
						a.stop()
						drainPreInstallHook = prev
					})
					drainPreInstallHook = func(row *metadata.SpoolRow) {
						if row.NFSPath == "doc.txt" && armed.CompareAndSwap(true, false) {
							inFinish <- struct{}{}
							time.Sleep(finishHold)
						}
						if prev != nil {
							prev(row)
						}
					}
				} else {
					a.stop()
					a.run()
					prevCommit := a.drainer.onDrainCommit
					a.drainer.SetOnDrainCommit(func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
						if item.NFSPath == "doc.txt" && armed.CompareAndSwap(true, false) {
							inFinish <- struct{}{}
							time.Sleep(finishHold)
						}
						return prevCommit(item)
					})
				}

				// Seed an existing file on server so v1 takes the replace/install path too.
				a.onServer("/doc.txt", patternedPayload(10<<10, 0))

				// Prepare save #1 (v1) and pre-write save #2's temp file (v2).
				if !a.c.save("/v1.tmp", v1) || !a.c.rename("/v1.tmp", "/doc.txt") {
					t.Fatalf("save v1: %v", a.c.log)
				}
				if !a.c.save("/v2.tmp", v2) {
					t.Fatalf("save v2.tmp: %v", a.c.log)
				}

				// Trigger save #1's upload and arm the finish-window hook.
				armed.Store(true)
				e1 := a.save("doc.txt")
				silentFor(e1, early)
				a.spool.sweepOnce(usualIdle)

				select {
				case <-inFinish:
				case <-time.After(5 * time.Second):
					t.Fatalf("drainer never reached %s phase for v1", phase)
				}

				// Fire save #2's RENAME right during upload finish!
				st, took := a.c.renameOnceStatus("/v2.tmp", "/doc.txt")
				t.Logf("SAVE-41 rename during %s finish: status=%d (jukebox=%v) took=%v",
					phase, st, st == stJukebox, took.Round(time.Millisecond))
				if st == stJukebox {
					t.Errorf("SAVE-41 regression: RENAME during %s got immediate JUKEBOX (took %v) — causes 4–5 s macOS stall", phase, took)
					return
				} else if st != stOK {
					t.Fatalf("RENAME during %s failed with status %d", phase, st)
				}
				if took > time.Second {
					t.Errorf("RENAME during %s took %v, want <= 1s", phase, took)
				}

				// Make sure v2 finalizes and lands on server intact.
				if e2, ok := a.spool.LookupActive("doc.txt"); ok {
					silentFor(e2, early)
					a.spool.sweepOnce(usualIdle)
				}
				untilTrue(t, "v2 reaches server", func() bool {
					got, ok := a.atName("doc.txt")
					return ok && bytes.Equal(got, v2)
				})
			})
		})
	}
}

// SAVE-41: a rapid Cmd-S in-place (SETATTR size=0 + WRITE) arriving right as the
// previous upload ends waits briefly instead of returning immediate JUKEBOX.
func TestSave41RapidInPlaceSaveDuringUploadFinish(t *testing.T) {
	for _, phase := range []string{"install", "complete"} {
		t.Run(phase, func(t *testing.T) {
			eachPauseApp(t, func(t *testing.T, a *offlineApp) {
				const finishHold = 120 * time.Millisecond
				v1 := patternedPayload(12<<10, 11)
				v2 := patternedPayload(15<<10, 22)

				inFinish := make(chan struct{}, 1)
				var armed atomic.Bool

				if phase == "install" {
					prev := drainPreInstallHook
					t.Cleanup(func() {
						a.stop()
						drainPreInstallHook = prev
					})
					drainPreInstallHook = func(row *metadata.SpoolRow) {
						if row.NFSPath == "doc.txt" && armed.CompareAndSwap(true, false) {
							inFinish <- struct{}{}
							time.Sleep(finishHold)
						}
						if prev != nil {
							prev(row)
						}
					}
				} else {
					prevCommit := a.drainer.onDrainCommit
					a.drainer.SetOnDrainCommit(func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
						if item.NFSPath == "doc.txt" && armed.CompareAndSwap(true, false) {
							inFinish <- struct{}{}
							time.Sleep(finishHold)
						}
						return prevCommit(item)
					})
				}

				a.onServer("/doc.txt", patternedPayload(10<<10, 9))
				st, fh := a.c.lookup("/doc.txt")
				if st != stOK {
					t.Fatalf("lookup doc.txt: %d", st)
				}

				// Save #1 in place.
				if !a.c.cut(fh) || !a.c.fill(fh, v1) || a.c.commit(fh) != stOK {
					t.Fatalf("in-place save v1 failed: %v", a.c.log)
				}

				armed.Store(true)
				e1 := a.save("doc.txt")
				silentFor(e1, early)
				a.spool.sweepOnce(usualIdle)

				select {
				case <-inFinish:
				case <-time.After(5 * time.Second):
					t.Fatalf("drainer never reached %s phase for in-place v1", phase)
				}

				// Fire save #2's SETATTR(size=0) right during upload finish!
				err, took := a.c.cutOnceStatus(fh)
				jukebox := errors.Is(err, errFUSETimeout) || (err != nil && err.Error() != "")
				t.Logf("SAVE-41 in-place truncate during %s finish: err=%v took=%v",
					phase, err, took.Round(time.Millisecond))
				if err != nil {
					t.Errorf("SAVE-41 regression: in-place truncate during %s failed (%v, jukebox=%v, took %v) — causes 4–5 s macOS stall",
						phase, err, jukebox, took)
					return
				}
				if took > time.Second {
					t.Errorf("in-place truncate during %s took %v, want <= 1s", phase, took)
				}

				// Write v2 and verify it reaches the server intact.
				if !a.c.fill(fh, v2) || a.c.commit(fh) != stOK {
					t.Fatalf("in-place fill v2 failed: %v", a.c.log)
				}
				if e2, ok := a.spool.LookupActive("doc.txt"); ok {
					silentFor(e2, early)
					a.spool.sweepOnce(usualIdle)
				}
				untilTrue(t, "v2 reaches server", func() bool {
					got, ok := a.atName("doc.txt")
					return ok && bytes.Equal(got, v2)
				})
			})
		})
	}
}

// SAVE-41: 8 files saved repeatedly (rename and in-place) while previous uploads
// finish with realistic 50 ms completion latency -> 0 JUKEBOX stalls (> 1 s on macOS).
func TestSave41RapidSaveStormZeroStalls(t *testing.T) {
	stallLimit := time.Second
	if raceEnabled {
		// Under -race, SQLite WAL commits + fsyncs run ~10x slower and an
		// individual drainer completion can exceed the 400 ms production bound.
		prev := drainFinishWait
		drainFinishWait = 900 * time.Millisecond
		stallLimit = 2 * time.Second
		t.Cleanup(func() { drainFinishWait = prev })
	}
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		const (
			numFiles = 8
			rounds   = 10
		)
		// Simulate realistic 30 ms upload-finish latency inside commit when not
		// running under -race (under -race, SQLite + instrumentation already
		// widens upload finish into the ~80–200 ms window naturally).
		var stormActive atomic.Bool
		prevCommit := a.drainer.onDrainCommit
		a.drainer.SetOnDrainCommit(func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
			if stormActive.Load() && !raceEnabled {
				time.Sleep(60 * time.Millisecond)
			}
			return prevCommit(item)
		})

		// Seed 8 files.
		for f := 0; f < numFiles; f++ {
			a.onServer(fmt.Sprintf("/f%d.txt", f), patternedPayload(8<<10, byte(f)))
		}
		stormActive.Store(true)

		// Background sweeper finalizing quickly so uploads overlap rapid saves.
		stopSweep := make(chan struct{})
		var sweepWG sync.WaitGroup
		sweepWG.Add(1)
		go func() {
			defer sweepWG.Done()
			for {
				select {
				case <-stopSweep:
					return
				case <-time.After(25 * time.Millisecond):
					for _, e := range a.spool.Index().Snapshot() {
						if !e.IsClosed() && !strings.HasSuffix(e.NFSPath(), ".tmp") && time.Since(e.LastWrite()) >= 20*time.Millisecond {
							silentFor(e, early)
						}
					}
					a.spool.sweepOnce(usualIdle)
				}
			}
		}()

		var jukeboxes atomic.Int64
		var stallsOver1s atomic.Int64
		var maxSave atomic.Int64
		wantFinal := make([][]byte, numFiles)

		const workers = 4
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				cl := a.dial()
				fhs := make([][]byte, numFiles)
				for idx := worker; idx < numFiles; idx += workers {
					_, fhs[idx] = cl.lookup(fmt.Sprintf("/f%d.txt", idx))
				}
				for r := 0; r < rounds; r++ {
					for idx := worker; idx < numFiles; idx += workers {
						name := fmt.Sprintf("f%d.txt", idx)
						body := patternedPayload(8<<10+r*256, byte(idx*17+r))
						wantFinal[idx] = body
						// Pause so the sweeper starts uploading the prior save right before we save again.
						time.Sleep(time.Duration(25+(idx*17+r*23)%35) * time.Millisecond)
						if idx%2 == 0 {
							// Save by rename.
							tmp := fmt.Sprintf("/%s.r%d.tmp", name, r)
							if !cl.save(tmp, body) {
								t.Errorf("file %s round %d save tmp failed", name, r)
								return
							}
							st, took := cl.renameOnceStatus(tmp, "/"+name)
							if st == stJukebox {
								t.Logf("JUKEBOX rename %s round %d took=%v", name, r, took.Round(time.Millisecond))
								jukeboxes.Add(1)
								stallsOver1s.Add(1) // macOS backs off 4–5 s on JUKEBOX
								// Retry so the test completes and verifies data integrity.
								if !cl.rename(tmp, "/"+name) {
									t.Errorf("file %s round %d retry rename failed", name, r)
									return
								}
							} else if st != stOK {
								t.Errorf("file %s round %d rename status=%d", name, r, st)
								return
							}
							if ns := int64(took); ns > maxSave.Load() {
								maxSave.Store(ns)
							}
							if took > stallLimit {
								stallsOver1s.Add(1)
							}
						} else {
							// Save in place (truncate + write + commit).
							fh := fhs[idx]
							err, took := cl.cutOnceStatus(fh)
							if err != nil {
								t.Logf("JUKEBOX cut %s round %d err=%v took=%v", name, r, err, took.Round(time.Millisecond))
								jukeboxes.Add(1)
								stallsOver1s.Add(1)
								if !cl.cut(fh) {
									t.Errorf("file %s round %d retry cut failed", name, r)
									return
								}
							}
							if ns := int64(took); ns > maxSave.Load() {
								maxSave.Store(ns)
							}
							if took > stallLimit {
								stallsOver1s.Add(1)
							}
							if !cl.fill(fh, body) || cl.commit(fh) != stOK {
								t.Errorf("file %s round %d fill/commit failed", name, r)
								return
							}
						}
					}
				}
			}(w)
		}
		wg.Wait()
		close(stopSweep)
		sweepWG.Wait()

		// Drain everything remaining and verify exact final bytes for all 8 files.
		for _, e := range a.spool.Index().Snapshot() {
			silentFor(e, early)
		}
		a.spool.sweepOnce(usualIdle)
		for f := 0; f < numFiles; f++ {
			name := fmt.Sprintf("f%d.txt", f)
			want := wantFinal[f]
			untilTrue(t, "final bytes for "+name, func() bool {
				got, ok := a.atName(name)
				return ok && bytes.Equal(got, want)
			})
		}

		t.Logf("SAVE-41 storm (%d files x %d rounds = %d saves): jukeboxes=%d stalls_gt_1s=%d max_call=%v",
			numFiles, rounds, numFiles*rounds, jukeboxes.Load(), stallsOver1s.Load(),
			time.Duration(maxSave.Load()).Round(time.Millisecond))
		if jukeboxes.Load() > 0 || stallsOver1s.Load() > 0 {
			t.Errorf("SAVE-41 storm had %d jukeboxes and %d stalls > 1s, want 0", jukeboxes.Load(), stallsOver1s.Load())
		}
	})
}

// SAVE-41 safety invariants:
//  1. Non-drain foreground overlap returns immediate JUKEBOX (no spurious wait).
//  2. Waiting for a wedged drain lease is strictly bounded by drainFinishWait (never hangs),
//     and unrelated files succeed immediately while waiters are parked.
//  3. Excess concurrent waiters above maxDrainWaiters fail fast immediately (no starvation).
//  4. Coordinator stop() wakes drain waiters immediately.
func TestSave41BoundedWaitAndNoStarvation(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler

	// 1. Foreground (non-drain) overlap returns immediate JUKEBOX (< 100 ms).
	fgOp := h.namespace.begin([]string{"fg.txt"})
	if fgOp == nil {
		t.Fatal("begin fg.txt failed")
	}
	startFG := time.Now()
	_, fgErr := runNamespaceOperation(h, []string{"fg.txt"}, func(op *namespaceOperation) (struct{}, error) {
		return struct{}{}, nil
	}, nil)
	fgTook := time.Since(startFG)
	fgOp.finish(nil)
	if !errors.Is(fgErr, errFUSETimeout) {
		t.Fatalf("foreground overlap err=%v, want errFUSETimeout", fgErr)
	}
	if fgTook > 100*time.Millisecond {
		t.Errorf("foreground overlap waited %v, want immediate refusal (< 100ms)", fgTook)
	}

	// 2. Wedged drain lease bounds wait to ~drainFinishWait (~400ms), never hangs.
	//    And unrelated files succeed immediately while waiters are parked.
	wedgedOp := h.namespace.beginDrain([]string{"wedged.txt"})
	if wedgedOp == nil {
		t.Fatal("beginDrain wedged.txt failed")
	}
	startWedged := time.Now()
	var unrelatedTook time.Duration
	var unrelatedErr error
	doneUnrelated := make(chan struct{})
	go func() {
		defer close(doneUnrelated)
		time.Sleep(30 * time.Millisecond)
		uStart := time.Now()
		_, unrelatedErr = runNamespaceOperation(h, []string{"unrelated.txt"}, func(op *namespaceOperation) (struct{}, error) {
			return struct{}{}, nil
		}, nil)
		unrelatedTook = time.Since(uStart)
	}()
	_, wedgedErr := runNamespaceOperation(h, []string{"wedged.txt"}, func(op *namespaceOperation) (struct{}, error) {
		return struct{}{}, nil
	}, nil)
	wedgedTook := time.Since(startWedged)
	<-doneUnrelated
	wedgedOp.finish(nil)

	if !errors.Is(wedgedErr, errFUSETimeout) {
		t.Fatalf("wedged drain err=%v, want errFUSETimeout", wedgedErr)
	}
	if wedgedTook < drainFinishWait/2 || wedgedTook > drainFinishWait+300*time.Millisecond {
		t.Errorf("wedged drain waited %v, want ~%v", wedgedTook, drainFinishWait)
	}
	if unrelatedErr != nil || unrelatedTook > 100*time.Millisecond {
		t.Errorf("unrelated file while drain waiter parked: err=%v took=%v", unrelatedErr, unrelatedTook)
	}

	// 3. Excess concurrent waiters above maxDrainWaiters fail fast immediately.
	capOp := h.namespace.beginDrain([]string{"cap.txt"})
	if capOp == nil {
		t.Fatal("beginDrain cap.txt failed")
	}
	var capWG sync.WaitGroup
	var fastRejects atomic.Int32
	total := maxDrainWaiters + 4
	for i := 0; i < total; i++ {
		capWG.Add(1)
		go func() {
			defer capWG.Done()
			s := time.Now()
			_, err := runNamespaceOperation(h, []string{"cap.txt"}, func(op *namespaceOperation) (struct{}, error) {
				return struct{}{}, nil
			}, nil)
			if errors.Is(err, errFUSETimeout) && time.Since(s) < drainFinishWait/2 {
				fastRejects.Add(1)
			}
		}()
	}
	capWG.Wait()
	capOp.finish(nil)
	if got := fastRejects.Load(); got < 4 {
		t.Errorf("expected at least 4 fast-rejected excess waiters above maxDrainWaiters (%d), got %d", maxDrainWaiters, got)
	}
	if got := drainWaiters.Load(); got != 0 {
		t.Errorf("drainWaiters leaked: got %d, want 0", got)
	}

	// 4. Coordinator stop() wakes waiting callers immediately.
	stopOp := h.namespace.beginDrain([]string{"stopping.txt"})
	if stopOp == nil {
		t.Fatal("beginDrain stopping.txt failed")
	}
	waitDone := make(chan time.Duration, 1)
	go func() {
		s := time.Now()
		_, _ = runNamespaceOperation(h, []string{"stopping.txt"}, func(op *namespaceOperation) (struct{}, error) {
			return struct{}{}, nil
		}, nil)
		waitDone <- time.Since(s)
	}()
	time.Sleep(30 * time.Millisecond)
	go func() {
		time.Sleep(50 * time.Millisecond)
		stopOp.finish(nil)
	}()
	h.namespace.stop(time.Second)
	stopWait := <-waitDone
	if stopWait > 200*time.Millisecond {
		t.Errorf("waiter did not wake promptly on stop: took %v", stopWait)
	}
}

// SAVE-41 regression (review #4): runNamespaceOperationUntil must never inflate
// a tight explicit caller deadline (< nameChangeTimeout()) to nameChangeTimeout()
// after waiting for an overlapping drain lease.
func TestSave41TightDeadlineNotInflated(t *testing.T) {
	jfs, _, _, _ := newSpoolWiredHandlerNoDrain(t)
	h := jfs.handler

	drainOp := h.namespace.beginDrain([]string{"tight.txt"})
	if drainOp == nil {
		t.Fatal("beginDrain tight.txt failed")
	}
	go func() {
		time.Sleep(40 * time.Millisecond)
		drainOp.finish(nil)
	}()

	const tightBudget = 150 * time.Millisecond
	start := time.Now()
	_, err := runNamespaceOperationUntil(h, []string{"tight.txt"}, start.Add(tightBudget), func(_ *namespaceOperation) (struct{}, error) {
		time.Sleep(450 * time.Millisecond)
		return struct{}{}, nil
	}, nil)
	took := time.Since(start)
	if !errors.Is(err, errFUSETimeout) {
		t.Fatalf("tight explicit deadline was inflated: err=%v (took %v), want errFUSETimeout", err, took.Round(time.Millisecond))
	}
	if took > 400*time.Millisecond {
		t.Errorf("tight explicit deadline took %v, want <= 400ms (capped to origBudget=%v, not nameChangeTimeout)", took.Round(time.Millisecond), tightBudget)
	}
}

// SAVE-41 regression (review #5): (*Drainer).settleStep and (*Drainer).keepName
// must acquire drain-tagged namespace leases (beginDrain) so overlapping
// foreground mutations wait briefly instead of failing with immediate JUKEBOX.
func TestSave41WaitingMovesSettleUsesDrainLease(t *testing.T) {
	t.Run("settleStep", func(t *testing.T) {
		eachPauseApp(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x", patternedPayload(8<<10, 1))
			a.offline()
			t.Cleanup(func() { pin.SetOffline(false) })
			if !a.c.rename("/x", "/y") {
				t.Fatalf("offline rename /x->/y failed: %v", a.c.log)
			}
			moves, err := a.spool.Meta().WaitingMoves()
			if err != nil || len(moves) != 1 {
				t.Fatalf("WaitingMoves = (%d, %v), want 1", len(moves), err)
			}
			ino := moves[0].File.Ino

			a.drainer.Stop(10 * time.Second)
			a.link(true)
			pin.SetOffline(false)

			inSettle := make(chan struct{}, 1)
			var armed atomic.Bool
			armed.Store(true)
			prevLook := settleLook
			t.Cleanup(func() {
				a.stop()
				settleLook = prevLook
			})
			settleLook = func(d *Drainer, rt drainRoute, name string) (unix.Stat_t, error) {
				if armed.CompareAndSwap(true, false) {
					inSettle <- struct{}{}
					time.Sleep(100 * time.Millisecond)
				}
				return prevLook(d, rt, name)
			}

			settleDone := make(chan error, 1)
			go func() {
				_, err := a.drainer.settleStep(a.drainer.nsRoute(), ino, false)
				settleDone <- err
			}()

			select {
			case <-inSettle:
			case <-time.After(5 * time.Second):
				t.Fatal("settleStep never reached settleLook")
			}

			start := time.Now()
			_, opErr := runNamespaceOperation(a.srv.Handler(), []string{"x"}, func(_ *namespaceOperation) (struct{}, error) {
				return struct{}{}, nil
			}, nil)
			took := time.Since(start)
			if err := <-settleDone; err != nil {
				t.Fatalf("settleStep error: %v", err)
			}
			if opErr != nil {
				t.Fatalf("foreground op overlapping settleStep failed with %v (took %v); want wait + success", opErr, took.Round(time.Millisecond))
			}
			if took < 50*time.Millisecond {
				t.Errorf("foreground op took %v, expected to wait for settleStep drain lease", took)
			}
		})
	})

	t.Run("keepName", func(t *testing.T) {
		eachPauseApp(t, func(t *testing.T, a *offlineApp) {
			a.onServer("/x", patternedPayload(8<<10, 2))
			a.offline()
			t.Cleanup(func() { pin.SetOffline(false) })
			if !a.c.rename("/x", "/y") {
				t.Fatalf("offline rename /x->/y failed: %v", a.c.log)
			}
			moves, err := a.spool.Meta().WaitingMoves()
			if err != nil || len(moves) != 1 {
				t.Fatalf("WaitingMoves = (%d, %v), want 1", len(moves), err)
			}
			ino := moves[0].File.Ino

			a.drainer.Stop(10 * time.Second)
			a.link(true)
			pin.SetOffline(false)

			// Hold the SQLite connection/write lock so keepName pauses inside
			// endMove while holding its namespace lease on moveNames(m).
			tx, err := a.store.DB().Begin()
			if err != nil {
				t.Fatalf("begin sqlite tx: %v", err)
			}
			if _, err := tx.Exec(`UPDATE waiting_moves SET shown = shown WHERE 0`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("acquire sqlite write lock: %v", err)
			}
			rolledBack := false
			rollback := func() {
				if !rolledBack {
					rolledBack = true
					_ = tx.Rollback()
				}
			}
			defer rollback()

			keepDone := make(chan error, 1)
			go func() {
				keepDone <- a.drainer.keepName(ino)
			}()

			h := a.srv.Handler()
			untilTrue(t, "keepName holds namespace lease on x", func() bool {
				h.namespace.mu.Lock()
				defer h.namespace.mu.Unlock()
				for _, names := range h.namespace.active {
					for _, n := range names {
						if n == "x" {
							return true
						}
					}
				}
				return false
			})

			type opResult struct {
				err  error
				took time.Duration
			}
			opRes := make(chan opResult, 1)
			go func() {
				start := time.Now()
				_, err := runNamespaceOperation(h, []string{"x"}, func(_ *namespaceOperation) (struct{}, error) {
					return struct{}{}, nil
				}, nil)
				opRes <- opResult{err: err, took: time.Since(start)}
			}()

			time.Sleep(80 * time.Millisecond)
			rollback()

			res := <-opRes
			if err := <-keepDone; err != nil {
				t.Fatalf("keepName error: %v", err)
			}
			if res.err != nil {
				t.Fatalf("foreground op overlapping keepName failed with %v (took %v); want wait + success", res.err, res.took.Round(time.Millisecond))
			}
			if res.took < 50*time.Millisecond {
				t.Errorf("foreground op took %v, expected to wait for keepName drain lease", res.took)
			}
		})
	})
}

// SAVE-41 regression: if a teammate updates the destination while RENAME waits
// inside SAVE-41's bounded ending-upload wait (op.waited), teammateSince must
// still detect the teammate's version and preserve both files (conflict copy)
// instead of treating the delayed RENAME as an unwaited first attempt.
func TestSave41TeammateEditDuringUploadWaitPreserved(t *testing.T) {
	eachPauseApp(t, func(t *testing.T, a *offlineApp) {
		v0 := patternedPayload(10<<10, 1)
		v1 := patternedPayload(12<<10, 2)
		v2 := patternedPayload(14<<10, 3)
		teammateBody := patternedPayload(11<<10, 99)

		a.onServer("/doc.txt", v0)
		a.known("doc.txt")

		if !a.c.save("/v1.tmp", v1) {
			t.Fatalf("save v1.tmp: %v", a.c.log)
		}
		if !a.c.rename("/v1.tmp", "/doc.txt") {
			t.Fatalf("rename v1: %v", a.c.log)
		}

		// Finish v1 first, then pause uploads and save v2.tmp so v2.tmp is not
		// concurrently drained while we hold a synthetic drain lease on it.
		a.send()
		untilTrue(t, "v1 reaches server", func() bool {
			got, ok := a.atName("doc.txt")
			return ok && bytes.Equal(got, v1)
		})
		a.uploads(false)
		if !a.c.save("/v2.tmp", v2) {
			t.Fatalf("save v2.tmp: %v", a.c.log)
		}

		h := a.srv.Handler()
		hold := h.namespace.beginDrain([]string{"v2.tmp"})
		if hold == nil {
			t.Fatal("beginDrain v2.tmp failed")
		}
		defer func() {
			if hold != nil {
				hold.finish(nil)
			}
		}()

		type renameRes struct {
			st   uint32
			took time.Duration
		}
		done := make(chan renameRes, 1)
		go func() {
			st, took := a.c.renameOnceStatus("/v2.tmp", "/doc.txt")
			done <- renameRes{st: st, took: took}
		}()

		// Wait until RENAME has recorded its firstTry and is parked waiting on hold.
		untilTrue(t, "RENAME parked in SAVE-41 wait", func() bool {
			return drainWaiters.Load() > 0
		})
		// Teammate updates /doc.txt while our RENAME is parked in SAVE-41!
		a.arrive("doc.txt", teammateBody)
		time.Sleep(30 * time.Millisecond)

		hold.finish(nil)
		hold = nil

		res := <-done
		if res.st != stOK {
			t.Fatalf("RENAME after SAVE-41 wait status=%d (took %v), want OK", res.st, res.took)
		}
		a.uploads(true)
		a.keeps(map[string][]byte{"doc.txt": teammateBody}, v2)
	})
}

// SAVE-41 regression: drainer admission callbacks must tag the lease as a drain
// lease atomically under namespaceCoordinator.mu. Pausing via a channel barrier
// immediately after the underlying admission callback returns (before any
// post-hoc markDrain could run) must still let concurrent foreground mutations
// observe waitDrain=true and park in SAVE-41 wait instead of receiving an
// immediate JUKEBOX refusal.
func TestSave41DrainLeaseMarkedAtomicallyAtAdmission(t *testing.T) {
	runCase := func(t *testing.T, name string, acquire func(*Drainer, string) *namespaceOperation, wrapDir bool) {
		t.Helper()
		jfs, spool, d, _ := newSpoolWiredHandlerNoDrain(t)
		reattachSpoolForTest(t, jfs.handler, spool, d)
		h := jfs.handler

		admitted := make(chan struct{})
		release := make(chan struct{})
		wrap := func(orig func(string) *namespaceOperation) func(string) *namespaceOperation {
			return func(p string) *namespaceOperation {
				op := orig(p)
				if op != nil {
					close(admitted)
					<-release
				}
				return op
			}
		}
		if wrapDir {
			d.SetOnDirAdmission(wrap(d.onDirAdmission))
		} else {
			d.SetOnDrainAdmission(wrap(d.onDrainAdmission))
		}

		drainDone := make(chan *namespaceOperation, 1)
		go func() {
			drainDone <- acquire(d, name)
		}()

		select {
		case <-admitted:
		case <-time.After(5 * time.Second):
			t.Fatal("drainer admission hook was never reached")
		}

		// 1. Direct coordinator check at the exact post-admission boundary.
		if op2, waitDrain, changed, quit := h.namespace.beginOrWaitDrain([]string{name}); op2 != nil || !waitDrain || changed == nil || quit == nil {
			close(release)
			if op := <-drainDone; op != nil {
				op.finish(nil)
			}
			if op2 != nil {
				op2.finish(nil)
			}
			t.Fatalf("beginOrWaitDrain(%q) during admission gap = (op=%v, waitDrain=%v, changed=%v, quit=%v), want (nil, true, non-nil, non-nil)",
				name, op2 != nil, waitDrain, changed != nil, quit != nil)
		}

		// 2. Concurrent foreground mutation must park in SAVE-41 drain wait
		//    instead of bouncing immediately with errFUSETimeout (JUKEBOX).
		fgDone := make(chan error, 1)
		go func() {
			_, err := runNamespaceOperation(h, []string{name}, func(_ *namespaceOperation) (struct{}, error) {
				return struct{}{}, nil
			}, nil)
			fgDone <- err
		}()

		untilTrue(t, "foreground op parks in SAVE-41 wait (or fails early)", func() bool {
			if drainWaiters.Load() > 0 {
				return true
			}
			select {
			case err := <-fgDone:
				fgDone <- err
				return true
			default:
				return false
			}
		})

		select {
		case err := <-fgDone:
			close(release)
			if op := <-drainDone; op != nil {
				op.finish(nil)
			}
			t.Fatalf("foreground op returned early during drain admission gap: err=%v (want parked in SAVE-41 wait)", err)
		default:
		}

		// Release the drain lease and verify the parked foreground op completes.
		close(release)
		op := <-drainDone
		if op == nil {
			t.Fatal("drainer admission returned nil")
		}
		op.finish(nil)

		select {
		case err := <-fgDone:
			if err != nil {
				t.Fatalf("foreground op after drain lease release failed: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("foreground op never woke after drain lease release")
		}
	}

	t.Run("install_lease", func(t *testing.T) {
		runCase(t, "doc.txt", func(d *Drainer, name string) *namespaceOperation {
			op, ok := d.beginInstallLease(&metadata.SpoolRow{ID: 1, NFSPath: name})
			if !ok {
				return nil
			}
			return op
		}, false)
	})

	t.Run("completion_admit", func(t *testing.T) {
		runCase(t, "doc.txt", func(d *Drainer, name string) *namespaceOperation {
			return d.admit(name)
		}, false)
	})

	t.Run("dir_admission", func(t *testing.T) {
		runCase(t, "dir", func(d *Drainer, name string) *namespaceOperation {
			return d.onDirAdmission(name)
		}, true)
	})
}
