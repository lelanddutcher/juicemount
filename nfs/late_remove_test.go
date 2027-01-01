package nfs

import (
	"bytes"
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"

	"github.com/lelanddutcher/juicemount/internal/liveness"
	"github.com/lelanddutcher/juicemount/metadata"
)

// shortHoldFor bounds link-doubt hold waits in unit tests so doubt scenarios
// run in milliseconds rather than waiting 12 s per subtest.
func shortHoldFor(t *testing.T) {
	t.Helper()
	was := holdFor
	holdFor = 100 * time.Millisecond
	t.Cleanup(func() { holdFor = was })
}

func (a *offlineApp) trackedCount() int {
	a.srv.Handler().firstTries.mu.Lock()
	defer a.srv.Handler().firstTries.mu.Unlock()
	return len(a.srv.Handler().firstTries.all)
}

func (a *offlineApp) assertServerBody(name string, want []byte) {
	a.t.Helper()
	names, read := a.server()
	found := false
	for _, n := range names {
		if n == name {
			found = true
			break
		}
	}
	if !found {
		a.t.Fatalf("server missing %s; has %v", name, names)
	}
	if got := read(name); !bytes.Equal(got, want) {
		a.t.Fatalf("server %s has %d bytes (mismatch), want %d", name, len(got), len(want))
	}
}

func (a *offlineApp) assertServerAbsent(name string) {
	a.t.Helper()
	names, _ := a.server()
	for _, n := range names {
		if n == name {
			a.t.Fatalf("server still has %s; want absent (names=%v)", name, names)
		}
	}
}

// lateRemove sends REMOVE for name while something else holds the name (so the
// client hears "try later"), runs meanwhile after the first JUKEBOX reply, and
// then releases the hold so the retry completes.
func (a *offlineApp) lateRemove(name string, free func(), meanwhile func()) {
	a.t.Helper()
	free = sync.OnceFunc(free)
	a.t.Cleanup(free)
	c, done := a.dial(), make(chan uint32, 1)
	c.dir("/" + name)
	go func() { done <- c.remove("/" + name) }()
	untilTrue(a.t, "first try-later of remove", func() bool { return a.trackedCount() > 0 })
	time.Sleep(60 * time.Millisecond)
	meanwhile()
	time.Sleep(120 * time.Millisecond)
	free()
	if st := <-done; st != stOK || c.later() == 0 {
		a.t.Fatalf("late remove: status=%d after %d try-later replies", st, c.later())
	}
	if n := a.trackedCount(); n != 0 {
		a.t.Errorf("%d firstTries entries leaked after completed remove", n)
	}
}

// SAVE-93: a REMOVE that hears "try later" (JUKEBOX) must never delete a
// teammate's new or modified file that arrived before the retry — across
// replaced inodes, different/same sizes, preserved mtimes, with feed delivered
// or feed lagged. Also verifies mirror refresh, keptUnshown back-to-back
// protection, no delete event published, and clean post-LOOKUP deliberate delete.
func TestLateRemoveKeepsTeammatesFile(t *testing.T) {
	sameSize := patternedPayload(len(teamOld), 7)
	cases := []struct {
		name string
		do   func(t *testing.T, a *offlineApp, origMtime time.Time) []byte
	}{
		{
			name: "replaced inode different size",
			do: func(_ *testing.T, a *offlineApp, _ time.Time) []byte {
				a.arrive("x.json", teamTheirs)
				return teamTheirs
			},
		},
		{
			name: "replaced inode same size same mtime",
			do: func(_ *testing.T, a *offlineApp, origMtime time.Time) []byte {
				a.teammate("x.json", sameSize)
				a.dated("x.json", origMtime)
				a.hears("x.json")
				return sameSize
			},
		},
		{
			name: "in-place modified different size",
			do: func(_ *testing.T, a *offlineApp, _ time.Time) []byte {
				a.writtenInto("x.json", teamTheirs)
				a.hears("x.json")
				return teamTheirs
			},
		},
		{
			name: "in-place modified same size preserved mtime with feed",
			do: func(_ *testing.T, a *offlineApp, origMtime time.Time) []byte {
				a.writtenInto("x.json", sameSize)
				a.dated("x.json", origMtime)
				a.hears("x.json")
				return sameSize
			},
		},
		{
			name: "in-place modified same size preserved mtime feed lagged",
			do: func(_ *testing.T, a *offlineApp, origMtime time.Time) []byte {
				a.writtenInto("x.json", sameSize)
				a.dated("x.json", origMtime)
				return sameSize
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				orig := a.srv.Handler().shownRow("x.json")

				var told []metadata.MetadataEvent
				var toldMu sync.Mutex
				hear := func(evt metadata.MetadataEvent) {
					toldMu.Lock()
					told = append(told, evt)
					toldMu.Unlock()
				}
				a.srv.Handler().hearEvent.Store(&hear)
				beforeKept := deletesKept.Load()

				op := a.own("x.json")
				var want []byte
				a.lateRemove("x.json", func() { op.finish(nil) }, func() {
					want = tc.do(t, a, orig.Mtime)
				})
				a.srv.Handler().hearEvent.Store(nil)

				if got := deletesKept.Load() - beforeKept; got != 1 {
					t.Errorf("deletesKept delta = %d, want 1", got)
				}
				toldMu.Lock()
				for _, evt := range told {
					if evt.Op == "delete" && evt.Path == "x.json" {
						t.Errorf("published delete event for kept teammate file: %+v", evt)
					}
				}
				toldMu.Unlock()
				a.assertServerBody("x.json", want)
				if row := a.store.LookupByPath("x.json"); row == nil || row.Size != int64(len(want)) {
					t.Fatalf("mirror after kept late remove = %+v, want %d bytes", row, len(want))
				}
				// Back-to-back REMOVE before LOOKUP must also keep the teammate's file.
				if st := a.c.remove("/x.json"); st != stOK {
					t.Fatalf("back-to-back remove: status %d", st)
				}
				a.assertServerBody("x.json", want)
				// Deliberate REMOVE after LOOKUP deletes it cleanly.
				if st, _ := a.c.lookup("/x.json"); st != stOK {
					t.Fatalf("lookup after kept: status %d", st)
				}
				if st := a.c.remove("/x.json"); st != stOK {
					t.Fatalf("deliberate remove after lookup: status %d", st)
				}
				a.assertServerAbsent("x.json")
			})
		})
	}
}

// SAVE-93 link-doubt: first try runs during link doubt (skipping initial probe),
// teammate modifies x in place keeping size and mtime, doubt clears, and the
// first retry is admitted immediately (no refused fast retry to run lazy capture).
func TestLateRemoveAdmittedRetryAfterDoubt(t *testing.T) {
	shortHoldFor(t)
	for _, how := range []string{"feedLag", "withFeed"} {
		t.Run(how, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				t.Cleanup(liveness.NoDoubt)
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				orig := a.srv.Handler().shownRow("x.json")
				op := a.own("x.json")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				enterLinkDoubt(t)
				if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try in doubt: %v", err)
				}
				same := patternedPayload(len(teamOld), 7)
				a.writtenInto("x.json", same)
				a.dated("x.json", orig.Mtime)
				if how == "withFeed" {
					a.hears("x.json")
				}
				liveness.NoDoubt()
				free()
				if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
					t.Fatalf("retry after doubt: %v", err)
				}
				a.assertServerBody("x.json", same)
				if n := a.trackedCount(); n != 0 {
					t.Errorf("%d leaked firstTries entries", n)
				}
			})
		})
	}
}

// SAVE-93 link-doubt lazy capture: first try runs in doubt, teammate edits in
// place keeping size and mtime, doubt clears, a fast retry still hears try-later
// (lazy capture must latch theirs instead of adopting the teammate's bytes), and
// the subsequent admitted retry keeps the teammate's file.
func TestLateRemoveFeedLagAfterDoubt(t *testing.T) {
	shortHoldFor(t)
	for _, how := range []string{"feedLag", "control"} {
		t.Run(how, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				t.Cleanup(liveness.NoDoubt)
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				h := a.srv.Handler()
				orig := h.shownRow("x.json")
				op := a.own("x.json")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				enterLinkDoubt(t)
				if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try in doubt: %v", err)
				}
				key := a.fs().lateRemoveKey("x.json")
				same := patternedPayload(len(teamOld), 7)
				a.writtenInto("x.json", same)
				a.dated("x.json", orig.Mtime)
				liveness.NoDoubt()
				if how == "control" {
					a.hears("x.json")
				}
				if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("fast retry: %v", err)
				}
				was, _ := h.firstTries.of(key)
				if !was.sourceInfo.theirs {
					t.Fatalf("lazy capture failed to latch theirs: probed=%t theirs=%t", was.sourceInfo.probed, was.sourceInfo.theirs)
				}
				free()
				if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
					t.Fatalf("admitted retry: %v", err)
				}
				a.assertServerBody("x.json", same)
			})
		})
	}
}

// SAVE-93 retry during link doubt:
//   - with a teammate's preserved-mtime edit: retry in doubt returns try-later
//     instead of deleting, and the post-doubt retry keeps the teammate's file.
//   - with no teammate edit (both probed and unprobed first try): retry in doubt
//     returns try-later without latching theirs, and the post-doubt retry deletes
//     our file cleanly (no false keep).
func TestLateRemoveRetryInDoubt(t *testing.T) {
	shortHoldFor(t)
	t.Run("peer edit during doubt kept", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			t.Cleanup(liveness.NoDoubt)
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			orig := a.srv.Handler().shownRow("x.json")
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v", err)
			}
			same := patternedPayload(len(teamOld), 7)
			a.writtenInto("x.json", same)
			a.dated("x.json", orig.Mtime)
			a.hears("x.json")
			free()
			enterLinkDoubt(t)
			err := a.fs().Remove("x.json")
			liveness.NoDoubt()
			if !errors.Is(err, errFUSETimeout) {
				t.Fatalf("retry during link doubt: got %v, want errFUSETimeout", err)
			}
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry after doubt: %v", err)
			}
			a.assertServerBody("x.json", same)
		})
	})

	for _, how := range []string{"probed", "unprobed"} {
		t.Run("no peer "+how, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				t.Cleanup(liveness.NoDoubt)
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				op := a.own("x.json")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				if how == "unprobed" {
					enterLinkDoubt(t)
				}
				if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try (%s): %v", how, err)
				}
				liveness.NoDoubt()
				free()
				enterLinkDoubt(t)
				err := a.fs().Remove("x.json")
				liveness.NoDoubt()
				if !errors.Is(err, errFUSETimeout) {
					t.Fatalf("retry in doubt (%s): got %v, want errFUSETimeout", how, err)
				}
				beforeKept := deletesKept.Load()
				if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
					t.Fatalf("retry after doubt (%s): %v", how, err)
				}
				if got := deletesKept.Load() - beforeKept; got != 0 {
					t.Errorf("false keep after retry in doubt (%s): deletesKept=%d", how, got)
				}
				a.assertServerAbsent("x.json")
			})
		})
	}
}

// SAVE-93 transient stat error on retry: if lookNowBounded fails transiently
// (not ENOENT) during contentChangedOnServerCtime / unprobedChangedOnServerCtime,
// the retry must return try-later rather than skipping the check (which would
// delete a teammate's preserved-mtime edit) or falsely latching theirs.
func TestLateRemoveRetryTransientStatError(t *testing.T) {
	shortHoldFor(t)
	for _, how := range []string{"probed_peer", "probed_no_peer", "unprobed_no_peer"} {
		t.Run(how, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				t.Cleanup(liveness.NoDoubt)
				t.Cleanup(func() { a.link(true) })
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				orig := a.srv.Handler().shownRow("x.json")
				op := a.own("x.json")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				if how == "unprobed_no_peer" {
					enterLinkDoubt(t)
				}
				if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				liveness.NoDoubt()
				var same []byte
				if how == "probed_peer" {
					same = patternedPayload(len(teamOld), 7)
					a.writtenInto("x.json", same)
					a.dated("x.json", orig.Mtime)
				}
				free()

				// Inject a transient error in lookNowBounded (while link is not in doubt):
				// mount hits redisFileAt once; direct finds no place in the helper for as long
				// as the look waits for one (a single refusal is waited out, engine_places.go).
				if a.cl == nil {
					wasRedis := redisFileAt
					var failOnce atomic.Bool
					redisFileAt = func(rc *metadata.RedisClient, ctx context.Context, folder uint64, name string, inode uint64) (metadata.FileNow, error) {
						if name == "x.json" && failOnce.CompareAndSwap(false, true) {
							return metadata.FileNow{}, syscall.EIO
						}
						return wasRedis(rc, ctx, folder, name, inode)
					}
					t.Cleanup(func() { redisFileAt = wasRedis })
				} else {
					a.busy.Store(math.MaxInt32)
					t.Cleanup(func() { a.busy.Store(0) })
				}

				err := a.fs().Remove("x.json")
				if !errors.Is(err, errFUSETimeout) {
					t.Fatalf("retry with transient stat err (%s): got %v, want errFUSETimeout", how, err)
				}
				a.busy.Store(0)
				if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
					t.Fatalf("final retry (%s): %v", how, err)
				}
				if how == "probed_peer" {
					a.assertServerBody("x.json", same)
				} else {
					a.assertServerAbsent("x.json")
				}
			})
		})
	}
}

// SAVE-93 TOCTOU guard: on a retried REMOVE, teammateSinceRemove passes the
// verified server ctime into removeShown -> what=3 conditional unlink. Even if
// a teammate edits x in place keeping exact inode, size, and mtime right
// between teammateSinceRemove and what=3, what=3 rejects with EBUSY and
// removeShown fails closed instead of letting lookedAt bless the new ctime.
func TestLateRemoveTOCTOUInPlaceEditBeforeUnlink(t *testing.T) {
	for _, coarse := range []bool{false, true} {
		name := "exact_mtime"
		if coarse {
			name = "coarse_mtime"
		}
		t.Run(name, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				orig := a.srv.Handler().shownRow("x.json")
				if coarse {
					row := *orig
					row.MtimeNsecKnown = false
					if err := a.store.Insert(&row); err != nil {
						t.Fatal(err)
					}
				}
				op := a.own("x.json")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				free()

				same := patternedPayload(len(teamOld), 9)
				betweenLookAndUnlink = func(path string, over metadata.FileNow) {
					if path == "x.json" {
						betweenLookAndUnlink = nil
						if over.CtimeNs == 0 {
							t.Errorf("expected non-zero verified CtimeNs on retried remove, got 0")
						}
						a.writtenInto("x.json", same)
						a.dated("x.json", orig.Mtime)
					}
				}
				t.Cleanup(func() { betweenLookAndUnlink = nil })

				if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
					t.Fatalf("retry: %v", err)
				}
				a.assertServerBody("x.json", same)
			})
		})
	}

	t.Run("coarse_mtime_before_lookedAt", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			h := a.srv.Handler()
			orig := h.shownRow("x.json")
			row := *orig
			row.MtimeNsecKnown = false
			if err := a.store.Insert(&row); err != nil {
				t.Fatal(err)
			}
			d := a.drainer
			stBefore, err := d.lookNow(d.nsRoute(), d.backendPath("x.json"))
			if err != nil {
				t.Fatalf("lookNow before: %v", err)
			}
			same := patternedPayload(len(teamOld), 10)
			a.writtenInto("x.json", same)
			a.dated("x.json", orig.Mtime)
			err = h.removeShown("x.json", shownFile{entry: &row, ctimeNs: stBefore.Ctim.Nano()})
			if !errors.Is(err, errTheirs) {
				t.Fatalf("removeShown coarse mtime after ctime advance: got %v, want errTheirs", err)
			}
			a.assertServerBody("x.json", same)
		})
	})
}

// SAVE-93 lost answer & control-lost retry:
//   - When the server already deleted our file on the lost-answer first try and
//     no teammate arrived, retry succeeds cleanly (stOK), evicts the mirror, and
//     does not falsely count deletesKept.
//   - When the server already deleted our file (or kept it) and a teammate put
//     a new file at the name before the retry (feed delivered OR feed lagged),
//     the retry leaves the teammate's file intact.
func TestLateRemoveAfterLostAnswer(t *testing.T) {
	t.Run("server already deleted no peer", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			var lostOnce atomic.Bool
			was := tellUnlink
			tellUnlink = func(h *JuiceMountHandler, what byte, parent uint64, name string, fields ...uint64) error {
				if what == unlinkExpectNow && name == "x.json" && lostOnce.CompareAndSwap(false, true) {
					// Server executes the unlink, then the reply is lost.
					if err := was(h, what, parent, name, fields...); err != nil {
						return err
					}
					return errControlLost
				}
				return was(h, what, parent, name, fields...)
			}
			t.Cleanup(func() { tellUnlink = was })
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: got %v, want errFUSETimeout", err)
			}
			a.assertServerAbsent("x.json")
			beforeKept := deletesKept.Load()
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry after already-deleted lost answer: %v", err)
			}
			if got := deletesKept.Load() - beforeKept; got != 0 {
				t.Errorf("deletesKept=%d on already-deleted own file, want 0", got)
			}
			if row := a.store.LookupByPath("x.json"); row != nil {
				t.Errorf("stale mirror row left after retry: %+v", row)
			}
			a.assertServerAbsent("x.json")
		})
	})

	for _, tc := range []struct {
		name          string
		actuallyUnlnk bool
		deliverFeed   bool
	}{
		{"server deleted then teammate with feed", true, true},
		{"server deleted then teammate feed lagged", true, false},
		{"server kept then teammate with feed", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				var lostOnce atomic.Bool
				was := tellUnlink
				tellUnlink = func(h *JuiceMountHandler, what byte, parent uint64, name string, fields ...uint64) error {
					if what == unlinkExpectNow && name == "x.json" && lostOnce.CompareAndSwap(false, true) {
						if tc.actuallyUnlnk {
							if err := was(h, what, parent, name, fields...); err != nil {
								return err
							}
						}
						return errControlLost
					}
					return was(h, what, parent, name, fields...)
				}
				t.Cleanup(func() { tellUnlink = was })
				if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: got %v, want errFUSETimeout", err)
				}
				a.teammate("x.json", teamTheirs)
				if tc.deliverFeed {
					a.hears("x.json")
				}
				if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
					t.Fatalf("retry: %v", err)
				}
				a.assertServerBody("x.json", teamTheirs)
			})
		})
	}
}

// SAVE-93 offline transition: if a teammate's file arrives between try 1 and
// retry and the link then goes offline, the offline retry must NOT refuse or
// queue a WaitingMove (deleteAlone) that would delete the teammate's file once
// the link comes back.
func TestLateRemoveOfflineAfterTeammateArrived(t *testing.T) {
	for _, movedAway := range []bool{false, true} {
		name := "plain_file"
		if movedAway {
			name = "moved_away_file"
		}
		t.Run(name, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.volumeCompares()
				target := "x.json"
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				if movedAway {
					// Simulate save-by-move-away so deleteAlone would normally queue a WaitingMove offline.
					if !a.c.rename("/x.json", "/x.sb-old") {
						t.Fatalf("move away: %v", a.c.log)
					}
					if !a.c.save("/x.json", teamMine) {
						t.Fatalf("new save: %v", a.c.log)
					}
					a.hears("x.sb-old")
					target = "x.sb-old"
				}
				op := a.own(target)
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				if err := a.fs().Remove(target); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				a.arrive(target, teamTheirs)
				a.offline()
				free()
				if err := a.fs().Remove(target); err != nil {
					t.Fatalf("offline retry after teammate arrived: %v", err)
				}
				if row := a.store.LookupByPath(target); row == nil || row.Size != int64(len(teamTheirs)) {
					t.Fatalf("mirror row dropped offline: %+v", row)
				}
				h := a.srv.Handler()
				h.keptUnshownMu.Lock()
				keptIno := h.keptUnshown[target]
				h.keptUnshownMu.Unlock()
				if keptIno == 0 {
					t.Fatalf("keptTheirs offline did not record mirror inode for %s (got 0; may have probed unreachable backend)", target)
				}
				a.online()
				untilTrue(t, "uploads and waiting moves drain", func() bool {
					a.send()
					return a.waiting() == 0
				})
				a.assertServerBody(target, teamTheirs)
				// Immediate back-to-back REMOVE after reconnecting (before LOOKUP) must still keep teamTheirs.
				if st := a.c.remove("/" + target); st != stOK {
					t.Fatalf("back-to-back remove after online: status %d", st)
				}
				a.assertServerBody(target, teamTheirs)
			})
		})
	}
}

// SAVE-93 waiting save over teammate's file vs own file:
//   - teammate_base: try 1 saw V1, teammate replaced it with V2, another app
//     here opened V2 and created a waiting save M1 over V2, and then REMOVE
//     retries -> cancels M1 and keeps V2 on the server.
//   - own_base: try 1 saw V1, this Mac saved waiting M1 over V1 (no teammate),
//     and then REMOVE retries -> cancels M1 and deletes V1 cleanly.
func TestLateRemoveWaitingSaveOverTeammatesFile(t *testing.T) {
	for _, peer := range []bool{true, false} {
		sub := "own_base"
		if peer {
			sub = "teammate_base"
		}
		t.Run(sub, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				op := a.own("x.json")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				free()
				if peer {
					a.arrive("x.json", teamTheirs)
					// Open V2 so SAVE-38 allows save.base to be SpoolBasePresent(V2) rather than AtomicConflict.
					if _, _, err := a.c.read("/x.json"); err != nil {
						t.Fatalf("read V2: %v", err)
					}
				}
				a.uploads(false)
				a.saveOver("x.json", teamMine)
				if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
					t.Fatalf("retry: %v", err)
				}
				a.uploads(true)
				untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
				if peer {
					a.assertServerBody("x.json", teamTheirs)
				} else {
					a.assertServerAbsent("x.json")
				}
			})
		})
	}
}

// SAVE-93 macOS .nfs.* silly-rename deletes must never be broken by late-remove
// tracking:
//   - a hiddenHold .nfs.* whose first REMOVE hears try-later during link doubt
//     while the hold is active, then the hold settles (unlinking x and advancing
//     the shared inode's ctime past trackedAtNs!), and the retry deletes .nfs.*
//     cleanly instead of falsely treating the ctime bump as a teammate edit.
//   - an unmirrored .nfs.* that hears try-later on try 1 and retries cleanly.
func TestLateRemoveSillyRenameRetryStillDeletes(t *testing.T) {
	shortHoldFor(t)
	t.Run("hiddenHold settles before retry", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			t.Cleanup(liveness.NoDoubt)
			a.onServer("/x", teamOld)
			a.known("x")
			a.hears("x")
			hidden := ".nfs.2005111e.4617"
			if !a.c.rename("/x", "/"+hidden) {
				t.Fatalf("silly rename: %v", a.c.log)
			}
			// Hold x during link doubt so try 1 of REMOVE hidden returns JUKEBOX
			// (hiddenFirst waits for x to end the hold).
			op := a.own("x")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			enterLinkDoubt(t)
			if err := a.fs().Remove(hidden); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first remove while held: got %v, want errFUSETimeout", err)
			}
			liveness.NoDoubt()
			free()
			// Wait for the hiddenHold timer (500ms) to expire and unlink x (moving ctime!).
			untilTrue(t, "hidden hold settles", func() bool {
				return a.srv.Handler().heldName("x") == nil
			})
			beforeKept := deletesKept.Load()
			if err := a.asksAgain(func() error { return a.fs().Remove(hidden) }); err != nil {
				t.Fatalf("retry remove of %s: %v", hidden, err)
			}
			if got := deletesKept.Load() - beforeKept; got != 0 {
				t.Errorf("silly rename falsely kept: deletesKept=%d", got)
			}
			a.assertServerAbsent(hidden)
			a.assertServerAbsent("x")
		})
	})

	t.Run("unmirrored silly rename after JUKEBOX", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			hidden := ".nfs.2005111e.4618"
			a.teammate(hidden, teamOld)
			if a.store.LookupByPath(hidden) != nil {
				t.Fatal("precondition: hidden name should not be mirrored")
			}
			op := a.own(hidden)
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove(hidden); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first remove: %v", err)
			}
			free()
			if err := a.asksAgain(func() error { return a.fs().Remove(hidden) }); err != nil {
				t.Fatalf("retry remove of unmirrored %s: %v", hidden, err)
			}
			a.assertServerAbsent(hidden)
		})
	})
}

// SAVE-93 own changes and moves between tries must not cause false keeps, while
// an own rename away followed by a teammate creating the name MUST keep the
// teammate's file (exercising movedWithInfo's remove branch).
func TestLateRemoveOwnChangesAndMoves(t *testing.T) {
	shortHoldFor(t)
	t.Run("own changes still delete", func(t *testing.T) {
		cases := []struct {
			name   string
			doubt  bool
			change func(t *testing.T, a *offlineApp)
		}{
			{"unchanged probed", false, func(*testing.T, *offlineApp) {}},
			{"unchanged after doubt", true, func(*testing.T, *offlineApp) {}},
			{"unchanged after doubt with feed echo", true, func(_ *testing.T, a *offlineApp) { a.hears("x.json") }},
			{"own chmod", false, func(_ *testing.T, a *offlineApp) { a.setMode("x.json", 0o600) }},
			{"own date probed", false, func(_ *testing.T, a *offlineApp) { a.setDate("x.json", time.Unix(1700000000, 0)) }},
			{"own date after doubt", true, func(_ *testing.T, a *offlineApp) { a.setDate("x.json", time.Unix(1700000000, 0)) }},
			{"own in-place write", false, func(t *testing.T, a *offlineApp) {
				st, fh := a.c.lookup("/x.json")
				if st != stOK || a.c.writeOnceAt(fh, 0, patternedPayload(500, 4)) != stOK {
					t.Fatalf("in-place write failed: st=%d", st)
				}
				a.hears("x.json")
			}},
			{"own rename away and back", false, func(t *testing.T, a *offlineApp) {
				if !a.c.rename("/x.json", "/y.json") || !a.c.rename("/y.json", "/x.json") {
					t.Fatalf("rename away and back: %v", a.c.log)
				}
				a.hears("x.json")
			}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				askingApps(t, func(t *testing.T, a *offlineApp) {
					t.Cleanup(liveness.NoDoubt)
					a.volumeCompares()
					a.onServer("/x.json", teamOld)
					a.known("x.json")
					a.hears("x.json")
					op := a.own("x.json")
					free := sync.OnceFunc(func() { op.finish(nil) })
					t.Cleanup(free)
					if tc.doubt {
						enterLinkDoubt(t)
					}
					if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
						t.Fatalf("first try: %v", err)
					}
					liveness.NoDoubt()
					free()
					tc.change(t, a)
					beforeKept := deletesKept.Load()
					if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
						t.Fatalf("retry: %v", err)
					}
					if got := deletesKept.Load() - beforeKept; got != 0 {
						t.Errorf("false keep on %s: deletesKept=%d", tc.name, got)
					}
					a.assertServerAbsent("x.json")
				})
			})
		}
	})

	t.Run("own waiting save uploads then deletes cleanly or keeps later peer", func(t *testing.T) {
		for _, withPeer := range []bool{false, true} {
			sub := "own_upload_deleted"
			if withPeer {
				sub = "peer_after_own_upload_kept"
			}
			t.Run(sub, func(t *testing.T) {
				askingApps(t, func(t *testing.T, a *offlineApp) {
					a.volumeCompares()
					if !a.c.save("/x.json", teamMine) {
						t.Fatalf("save: %v", a.c.log)
					}
					free := a.uploadHas("x.json")
					if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
						t.Fatalf("first try while uploading: %v", err)
					}
					free()
					untilTrue(t, "upload completes", func() bool {
						a.send()
						return a.waiting() == 0 && !a.spool.waitsForUpload("x.json")
					})
					a.hears("x.json")
					same := patternedPayload(len(teamMine), 11)
					if withPeer {
						orig := a.srv.Handler().shownRow("x.json")
						a.writtenInto("x.json", same)
						a.dated("x.json", orig.Mtime)
					}
					if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
						t.Fatalf("retry: %v", err)
					}
					if withPeer {
						a.assertServerBody("x.json", same)
					} else {
						a.assertServerAbsent("x.json")
					}
				})
			})
		}
	})

	t.Run("own rename away then teammate replaces name with same inode/mtime via move", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v", err)
			}
			free()
			// Rename x.json -> y.json on this Mac; movedWithInfo clears tracked source for REMOVE x.json.
			if !a.c.rename("/x.json", "/y.json") {
				t.Fatalf("rename away: %v", a.c.log)
			}
			// Teammate puts y.json back at x.json externally (same inode/size/mtime!).
			if a.cl == nil {
				if err := os.Rename(filepath.Join(a.nas, "y.json"), filepath.Join(a.nas, "x.json")); err != nil {
					t.Fatal(err)
				}
			} else {
				a.cl.mu.Lock()
				ino := a.cl.children[1]["y.json"]
				delete(a.cl.children[1], "y.json")
				a.cl.children[1]["x.json"] = ino
				a.cl.mu.Unlock()
			}
			a.hears("x.json")
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.assertServerBody("x.json", teamOld)
		})
	})
}

// SAVE-93 moved-away file retry: when a program moves x -> x.sb-old and then
// REMOVE /x.sb-old hears try-later, an untouched moved-away file is still
// deleted on retry, while a teammate's file arriving at x.sb-old between tries
// (including same-size preserved-mtime edits right before unlink) is kept.
func TestLateRemoveMovedAwayFile(t *testing.T) {
	for _, how := range []string{"untouched", "peer_between_tries", "peer_before_look"} {
		t.Run(how, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				if !a.c.rename("/x.json", "/x.sb-old") {
					t.Fatalf("move away: %v", a.c.log)
				}
				if !a.c.save("/x.json", teamMine) {
					t.Fatalf("new save: %v", a.c.log)
				}
				a.hears("x.sb-old")
				orig := a.srv.Handler().shownRow("x.sb-old")
				op := a.own("x.sb-old")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				if err := a.fs().Remove("x.sb-old"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				same := patternedPayload(len(teamOld), 13)
				if how == "peer_between_tries" {
					a.writtenInto("x.sb-old", same)
					a.dated("x.sb-old", orig.Mtime)
				}
				free()
				if how == "peer_before_look" {
					// Modify x.sb-old right after teammateSinceRemove verifies it,
					// before moved_away.go's lookNow runs (via betweenLookAndUnlink on what=3
					// or directly via hook). Here we test via betweenLookAndUnlink after lookNow
					// as well as verifying untouched delete.
					betweenLookAndUnlink = func(name string, _ metadata.FileNow) {
						if name == "x.sb-old" {
							betweenLookAndUnlink = nil
							a.writtenInto("x.sb-old", same)
							a.dated("x.sb-old", orig.Mtime)
						}
					}
					t.Cleanup(func() { betweenLookAndUnlink = nil })
				}
				if err := a.asksAgain(func() error { return a.fs().Remove("x.sb-old") }); err != nil {
					t.Fatalf("retry: %v", err)
				}
				if how == "untouched" {
					a.assertServerAbsent("x.sb-old")
				} else {
					a.assertServerBody("x.sb-old", same)
				}
			})
		})
	}

	t.Run("peer between verify and moved lookNow", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			if !a.c.rename("/x.json", "/x.sb-old") {
				t.Fatalf("move away: %v", a.c.log)
			}
			if !a.c.save("/x.json", teamMine) {
				t.Fatalf("new save: %v", a.c.log)
			}
			a.hears("x.sb-old")
			h := a.srv.Handler()
			orig := h.shownRow("x.sb-old")
			d := a.drainer
			stBefore, err := d.lookNow(d.nsRoute(), d.backendPath("x.sb-old"))
			if err != nil {
				t.Fatalf("lookNow before: %v", err)
			}
			same := patternedPayload(len(teamOld), 14)
			a.writtenInto("x.sb-old", same)
			a.dated("x.sb-old", orig.Mtime)
			err = h.removeKnown("x.sb-old", orig, localSave{}, stBefore.Ctim.Nano())
			if !errors.Is(err, errTheirs) {
				t.Fatalf("removeKnown after ctime advance: got %v, want errTheirs", err)
			}
			a.assertServerBody("x.sb-old", same)
		})
	})
}

// replaceWithSymlink removes the entry at name on the server and creates a
// symlink with target there. This Mac hears nothing until hearsSymlink is called.
func (a *offlineApp) replaceWithSymlink(name, target string) {
	a.t.Helper()
	if a.cl == nil {
		full := filepath.Join(a.nas, name)
		if err := os.Remove(full); err != nil && !os.IsNotExist(err) {
			a.t.Fatal(err)
		}
		if err := os.Symlink(target, full); err != nil {
			a.t.Fatal(err)
		}
		return
	}
	a.cl.mu.Lock()
	defer a.cl.mu.Unlock()
	dir, base := filepath.Split(name)
	parent, ok := a.cl.resolveInoLocked(dir)
	if !ok {
		a.t.Fatalf("no folder %q", dir)
	}
	if old, ok := a.cl.children[parent][base]; ok {
		delete(a.cl.children[parent], base)
		delete(a.cl.attrs, old)
		delete(a.cl.data, old)
		delete(a.cl.links, old)
	}
	now := time.Now().UnixNano()
	made := a.cl.add(parent, base, wire.Attr{
		Type: 3, Mode: 0o777, Uid: uint32(os.Geteuid()), Gid: uint32(os.Getegid()), //nolint:gosec // a test's user
		Nlink: 1, Mtime: now, Ctime: now, Atime: now, Size: uint64(len(target)),
	})
	a.cl.links[made.Inode] = target
}

func (a *offlineApp) hearsSymlink(name string) {
	a.t.Helper()
	var row *metadata.Entry
	if a.cl != nil {
		at, ok := a.cl.fileAttr(name)
		if !ok || at.Type != 3 {
			a.t.Fatalf("server has no symlink %s (ok=%t type=%d)", name, ok, at.Type)
		}
		row = metadata.MakeEntry(name, false, int64(at.Size), time.Unix(0, at.Mtime), at.Inode) //nolint:gosec // test size
	} else {
		fi, err := os.Lstat(filepath.Join(a.nas, name))
		if err != nil || fi.Mode()&os.ModeSymlink == 0 {
			a.t.Fatalf("server has no symlink %s: fi=%v err=%v", name, fi, err)
		}
		row = metadata.MakeEntry(name, false, fi.Size(), fi.ModTime(), inodeOnVolume(fi))
	}
	row.Mode = os.ModeSymlink | 0o777
	row.MtimeNsecKnown = true
	if err := a.store.Insert(row); err != nil {
		a.t.Fatal(err)
	}
}

func (a *offlineApp) serverIsSymlink(name string) bool {
	a.t.Helper()
	if a.cl == nil {
		fi, err := os.Lstat(filepath.Join(a.nas, name))
		return err == nil && fi.Mode()&os.ModeSymlink != 0
	}
	attr, ok := a.cl.fileAttr(name)
	return ok && attr.Type == 3
}

// SAVE-93 Round 1 F1: a waiting local save over a teammate's in-place edit
// (different size, same size with preserved mtime, already-latched theirs, or
// weak base) or over a teammate's file created after a missing first try must
// NEVER let retried REMOVE cancel the save and delete the teammate's file.
func TestLateRemoveRound1_F1_WaitingSaveOverPeer(t *testing.T) {
	sameSize := patternedPayload(len(teamOld), 21)

	t.Run("inplace_diff_size", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v", err)
			}
			free()
			a.writtenInto("x.json", teamTheirs)
			a.hears("x.json")
			if _, _, err := a.c.read("/x.json"); err != nil {
				t.Fatalf("read peer edit: %v", err)
			}
			a.uploads(false)
			a.saveOver("x.json", teamMine)
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.uploads(true)
			untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
			a.assertServerBody("x.json", teamTheirs)
		})
	})

	t.Run("inplace_same_size_preserved_mtime", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			orig := a.srv.Handler().shownRow("x.json")
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v", err)
			}
			free()
			a.writtenInto("x.json", sameSize)
			a.dated("x.json", orig.Mtime)
			a.hears("x.json")
			if _, _, err := a.c.read("/x.json"); err != nil {
				t.Fatalf("read peer edit: %v", err)
			}
			a.uploads(false)
			a.saveOver("x.json", teamMine)
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.uploads(true)
			untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
			a.assertServerBody("x.json", sameSize)
		})
	})

	t.Run("latched_theirs_then_waiting_save_inplace", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v", err)
			}
			a.writtenInto("x.json", teamTheirs)
			a.hears("x.json")
			// Fast retry while still held explicitly latches info.theirs = true.
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("fast retry: %v", err)
			}
			key := a.fs().lateRemoveKey("x.json")
			if was, ok := a.srv.Handler().firstTries.of(key); !ok || !was.sourceInfo.theirs {
				t.Fatalf("precondition: expected latched theirs, ok=%t theirs=%t", ok, was.sourceInfo.theirs)
			}
			free()
			if _, _, err := a.c.read("/x.json"); err != nil {
				t.Fatalf("read peer edit: %v", err)
			}
			a.uploads(false)
			a.saveOver("x.json", teamMine)
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.uploads(true)
			untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
			a.assertServerBody("x.json", teamTheirs)
		})
	})

	t.Run("missing_first_then_peer_then_waiting_save", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try on missing name: %v", err)
			}
			free()
			a.arrive("x.json", teamTheirs)
			if _, _, err := a.c.read("/x.json"); err != nil {
				t.Fatalf("read peer file: %v", err)
			}
			a.uploads(false)
			a.saveOver("x.json", teamMine)
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.uploads(true)
			untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
			a.assertServerBody("x.json", teamTheirs)
		})
	})

	t.Run("missing_first_then_peer_then_atomic_rename_waiting_save", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try on missing name: %v", err)
			}
			free()
			a.arrive("x.json", teamTheirs)
			if _, _, err := a.c.read("/x.json"); err != nil {
				t.Fatalf("read peer file: %v", err)
			}
			a.uploads(false)
			a.saveByRename("x.json", teamMine)
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.uploads(true)
			untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
			a.assertServerBody("x.json", teamTheirs)
		})
	})

	t.Run("weak_base_waiting_save", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v", err)
			}
			free()
			a.writtenInto("x.json", teamTheirs)
			a.hears("x.json")
			if _, _, err := a.c.read("/x.json"); err != nil {
				t.Fatalf("read peer edit: %v", err)
			}
			a.uploads(false)
			a.saveOver("x.json", teamMine)
			row, err := a.spool.Meta().LookupByPath("x.json")
			if err != nil || row == nil {
				t.Fatalf("spool row: %v %v", row, err)
			}
			if _, err := a.store.DB().Exec(`UPDATE spool_entries SET base_ino=-2, base_ctime_ns=0 WHERE id=?`, row.ID); err != nil {
				t.Fatalf("set weak base: %v", err)
			}
			if base, _, err := a.spool.Meta().DrainBase(row.ID); err != nil || base.Kind != metadata.SpoolBaseWeak {
				t.Fatalf("precondition: drain base = %+v, err=%v; want SpoolBaseWeak", base, err)
			}
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.uploads(true)
			untilTrue(t, "drain", func() bool { a.send(); return a.waiting() == 0 })
			a.assertServerBody("x.json", teamTheirs)
		})
	})
}

// SAVE-93 Round 1 F2: after completeDrains fires uploadedHere while the Redis
// feed is lagged (so mirror row.LocalOnly is still true), a teammate's in-place
// preserved-mtime edit must NOT be deleted on retried REMOVE, nor may lagged
// LocalOnly bypass liveness.InDoubt() or clear a latched theirs flag.
func TestLateRemoveRound1_F2_PeerInPlaceAfterOwnUploadFeedLagged(t *testing.T) {
	shortHoldFor(t)
	same := patternedPayload(len(teamMine), 22)

	t.Run("preserved_mtime_feed_lagged", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			if !a.c.save("/x.json", teamMine) {
				t.Fatalf("save: %v", a.c.log)
			}
			free := a.uploadHas("x.json")
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try while uploading: %v", err)
			}
			free()
			untilTrue(t, "upload completes", func() bool {
				a.send()
				return a.waiting() == 0 && !a.spool.waitsForUpload("x.json")
			})
			// Deliberately do NOT call a.hears("x.json"): mirror row remains LocalOnly=true.
			orig := a.srv.Handler().shownRow("x.json")
			if orig == nil || !orig.LocalOnly {
				t.Fatalf("precondition: expected lagged LocalOnly row, got %+v", orig)
			}
			a.writtenInto("x.json", same)
			a.dated("x.json", orig.Mtime)
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.assertServerBody("x.json", same)
		})
	})

	t.Run("latched_theirs_on_lagged_localonly", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			if !a.c.save("/x.json", teamMine) {
				t.Fatalf("save: %v", a.c.log)
			}
			free := a.uploadHas("x.json")
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try while uploading: %v", err)
			}
			free()
			untilTrue(t, "upload completes", func() bool {
				a.send()
				return a.waiting() == 0 && !a.spool.waitsForUpload("x.json")
			})
			orig := a.srv.Handler().shownRow("x.json")
			if orig == nil || !orig.LocalOnly {
				t.Fatalf("precondition: expected lagged LocalOnly row, got %+v", orig)
			}
			a.writtenInto("x.json", same)
			a.dated("x.json", orig.Mtime)
			// Hold x.json so fast retry latches theirs while row.LocalOnly is still true.
			op := a.own("x.json")
			freeOp := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(freeOp)
			key := a.fs().lateRemoveKey("x.json")
			a.srv.Handler().firstTries.latchTheirs(key, true, a.store.UploadSeq())
			freeOp()
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry with latched theirs on lagged LocalOnly: %v", err)
			}
			a.assertServerBody("x.json", same)
		})
	})

	t.Run("retry_in_doubt_after_own_upload_feed_lagged", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			t.Cleanup(liveness.NoDoubt)
			a.volumeCompares()
			if !a.c.save("/x.json", teamMine) {
				t.Fatalf("save: %v", a.c.log)
			}
			free := a.uploadHas("x.json")
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try while uploading: %v", err)
			}
			free()
			untilTrue(t, "upload completes", func() bool {
				a.send()
				return a.waiting() == 0 && !a.spool.waitsForUpload("x.json")
			})
			orig := a.srv.Handler().shownRow("x.json")
			if orig == nil || !orig.LocalOnly {
				t.Fatalf("precondition: expected lagged LocalOnly row, got %+v", orig)
			}
			a.writtenInto("x.json", same)
			a.dated("x.json", orig.Mtime)
			enterLinkDoubt(t)
			err := a.fs().Remove("x.json")
			liveness.NoDoubt()
			if !errors.Is(err, errFUSETimeout) {
				t.Fatalf("retry during link doubt on lagged LocalOnly: got %v, want errFUSETimeout", err)
			}
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry after doubt: %v", err)
			}
			a.assertServerBody("x.json", same)
		})
	})
}

// SAVE-93 Round 1 F3: offline retry on a probed (or unprobed post-doubt)
// moved-away file after a teammate's same-size preserved-mtime in-place edit
// (with production NoteHeard advancing past the edit) must NEVER delete the
// teammate's edit on reconnect.
func TestLateRemoveRound1_F3_OfflineRetryProbedMovedAwayInPlacePeer(t *testing.T) {
	shortHoldFor(t)
	same := patternedPayload(len(teamOld), 23)

	cases := []struct {
		name     string
		doubt    bool
		withFeed bool
	}{
		{"probed_with_feed_and_note_heard", false, true},
		{"probed_feed_lagged_raced_note_heard", false, false},
		{"unprobed_feed_lagged_raced_note_heard", true, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				t.Cleanup(liveness.NoDoubt)
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				if !a.c.rename("/x.json", "/x.sb-old") {
					t.Fatalf("move away: %v", a.c.log)
				}
				if !a.c.save("/x.json", teamMine) {
					t.Fatalf("new save: %v", a.c.log)
				}
				a.hears("x.sb-old")
				orig := a.srv.Handler().shownRow("x.sb-old")
				op := a.own("x.sb-old")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				if tc.doubt {
					enterLinkDoubt(t)
				}
				if err := a.fs().Remove("x.sb-old"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				liveness.NoDoubt()
				time.Sleep(15 * time.Millisecond)
				a.writtenInto("x.sb-old", same)
				a.dated("x.sb-old", orig.Mtime)
				if tc.withFeed {
					a.hears("x.sb-old")
				}
				a.store.NoteHeard(time.Now().Add(time.Second))
				a.offline()
				free()
				if err := a.fs().Remove("x.sb-old"); err != nil {
					t.Fatalf("offline retry: %v", err)
				}
				a.online()
				untilTrue(t, "drain after reconnect", func() bool {
					a.send()
					return a.waiting() == 0
				})
				a.assertServerBody("x.sb-old", same)
			})
		})
	}
}

// SAVE-93 Round 1 F4: teammate replacing a regular file with a symlink (with
// feed) or replacing a moved-away file with an empty directory or symlink
// (feed lagged) must NEVER be deleted on retried or single-try REMOVE.
func TestLateRemoveRound1_F4_ReplacedBySymlinkOrEmptyDir(t *testing.T) {
	t.Run("plain_replaced_by_symlink_with_feed", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v", err)
			}
			a.replaceWithSymlink("x.json", "peer-target")
			a.hearsSymlink("x.json")
			free()
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			if !a.serverIsSymlink("x.json") {
				t.Fatal("teammate's symlink x.json was deleted on retried REMOVE")
			}
			// Immediate back-to-back REMOVE before LOOKUP must also keep the symlink.
			if st := a.c.remove("/x.json"); st != stOK {
				t.Fatalf("back-to-back remove: status %d", st)
			}
			if !a.serverIsSymlink("x.json") {
				t.Fatal("teammate's symlink x.json was deleted on back-to-back REMOVE before LOOKUP")
			}
			// Deliberate REMOVE after LOOKUP removes it cleanly.
			if st, _ := a.c.lookup("/x.json"); st != stOK {
				t.Fatalf("lookup symlink: status %d", st)
			}
			if st := a.c.remove("/x.json"); st != stOK {
				t.Fatalf("deliberate remove after lookup: status %d", st)
			}
			if a.serverIsSymlink("x.json") {
				t.Fatal("deliberate REMOVE after LOOKUP did not delete symlink")
			}
		})
	})

	t.Run("moved_away_replaced_by_empty_dir_feed_lagged", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			if !a.c.rename("/x.json", "/x.sb-old") {
				t.Fatalf("move away: %v", a.c.log)
			}
			if !a.c.save("/x.json", teamMine) {
				t.Fatalf("new save: %v", a.c.log)
			}
			a.hears("x.sb-old")
			op := a.own("x.sb-old")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.sb-old"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v", err)
			}
			a.replaceWithEmptyDir("x.sb-old")
			free()
			if err := a.asksAgain(func() error { return a.fs().Remove("x.sb-old") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			if !a.serverIsDir("x.sb-old") {
				t.Fatal("teammate's empty directory x.sb-old was deleted on retried REMOVE")
			}
		})
	})

	t.Run("moved_away_replaced_by_symlink_feed_lagged", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			if !a.c.rename("/x.json", "/x.sb-old") {
				t.Fatalf("move away: %v", a.c.log)
			}
			if !a.c.save("/x.json", teamMine) {
				t.Fatalf("new save: %v", a.c.log)
			}
			a.hears("x.sb-old")
			op := a.own("x.sb-old")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.sb-old"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v", err)
			}
			a.replaceWithSymlink("x.sb-old", "peer-target")
			free()
			if err := a.asksAgain(func() error { return a.fs().Remove("x.sb-old") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			if !a.serverIsSymlink("x.sb-old") {
				t.Fatal("teammate's symlink x.sb-old was deleted on retried REMOVE")
			}
		})
	})

	t.Run("single_try_moved_away_replaced_by_empty_dir_feed_lagged", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			if !a.c.rename("/x.json", "/x.sb-old") {
				t.Fatalf("move away: %v", a.c.log)
			}
			if !a.c.save("/x.json", teamMine) {
				t.Fatalf("new save: %v", a.c.log)
			}
			a.hears("x.sb-old")
			a.replaceWithEmptyDir("x.sb-old")
			if st := a.c.remove("/x.sb-old"); st != stOK {
				t.Fatalf("single-try remove: status %d", st)
			}
			if !a.serverIsDir("x.sb-old") {
				t.Fatal("teammate's empty directory x.sb-old was deleted on single-try moved-away REMOVE")
			}
		})
	})
}

// SAVE-93 Round 1 F5: offline kept-delete must clear spool.moves.recent and
// protect back-to-back offline REMOVE (via isKeptUnshown), and over a waiting
// LocalOnly save must evict the dead LocalOnly row and avoid storing a
// synthetic inode in keptUnshown.
func TestLateRemoveRound1_F5_OfflineKeptBackToBackAndWaitingSave(t *testing.T) {
	t.Run("moved_away_offline_back_to_back_remove", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			// Teammate-created x.json (not in h.used) moved away to x.sb-old.
			a.arrive("x.json", teamOld)
			if !a.c.rename("/x.json", "/x.sb-old") {
				t.Fatalf("move away: %v", a.c.log)
			}
			if !a.c.save("/x.json", teamMine) {
				t.Fatalf("new save: %v", a.c.log)
			}
			a.hears("x.sb-old")
			op := a.own("x.sb-old")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.sb-old"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v", err)
			}
			a.arrive("x.sb-old", teamTheirs)
			a.store.NoteHeard(time.Now().Add(time.Second))
			a.offline()
			free()
			if err := a.fs().Remove("x.sb-old"); err != nil {
				t.Fatalf("offline retry 1: %v", err)
			}
			// Immediate back-to-back offline REMOVE before LOOKUP must also keep teamTheirs.
			if st := a.c.remove("/x.sb-old"); st != stOK {
				t.Fatalf("back-to-back offline remove: status %d", st)
			}
			a.online()
			untilTrue(t, "drain after reconnect", func() bool {
				a.send()
				return a.waiting() == 0
			})
			a.assertServerBody("x.sb-old", teamTheirs)
		})
	})

	t.Run("offline_late_over_waiting_save_back_to_back_after_online", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try: %v", err)
			}
			free()
			a.arrive("x.json", teamTheirs)
			if _, _, err := a.c.read("/x.json"); err != nil {
				t.Fatalf("read V2: %v", err)
			}
			a.uploads(false)
			a.saveByRename("x.json", teamMine)
			rowBefore := a.store.LookupByPath("x.json")
			if rowBefore == nil || !rowBefore.LocalOnly || !syntheticInode(rowBefore.Inode) {
				t.Fatalf("precondition: expected synthetic LocalOnly row after saveByRename, got %+v", rowBefore)
			}
			a.offline()
			if err := a.fs().Remove("x.json"); err != nil {
				t.Fatalf("offline retry over waiting save: %v", err)
			}
			if rowAfter := a.store.LookupByPath("x.json"); rowAfter != nil && rowAfter.LocalOnly {
				t.Fatalf("dead LocalOnly row left in mirror after offline cancel+keep: %+v", rowAfter)
			}
			h := a.srv.Handler()
			h.keptUnshownMu.Lock()
			keptIno, hasKept := h.keptUnshown["x.json"]
			h.keptUnshownMu.Unlock()
			if !hasKept || syntheticInode(keptIno) {
				t.Fatalf("keptUnshown[x.json] = (%d, %t); want non-synthetic (0)", keptIno, hasKept)
			}
			a.online()
			a.uploads(true)
			a.hears("x.json")
			// Immediate back-to-back REMOVE after reconnect (before LOOKUP) must still keep teamTheirs.
			if st := a.c.remove("/x.json"); st != stOK {
				t.Fatalf("back-to-back remove after online: status %d", st)
			}
			a.assertServerBody("x.json", teamTheirs)
		})
	})
}

// SAVE-93 Round 1 F6A/F6B/F6C: verify zero false-keep regressions on:
//   - F6A: own uploaded files fast-path via post-upload ctimeNs (no re-hashing,
//     working for > 32 MiB files too), and transient hash timeouts retry via
//     errFUSETimeout without latching a permanent false keep.
//   - F6B: own chmod after link doubt or on a hashless probed file deletes
//     cleanly, while a teammate edit before own chmod is still caught and kept.
//   - F6C: PR #316 F1 (restart + rename) followed by retried REMOVE with feed
//     arrival between tries deletes cleanly, while peer replacement is kept.
func TestLateRemoveRound1_F6_NoFalseKeepRegressions(t *testing.T) {
	shortHoldFor(t)

	t.Run("F6A_own_upload_fast_paths_ctime", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			if !a.c.save("/x.json", teamMine) {
				t.Fatalf("save: %v", a.c.log)
			}
			free := a.uploadHas("x.json")
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try while uploading: %v", err)
			}
			free()
			untilTrue(t, "upload completes", func() bool {
				a.send()
				return a.waiting() == 0 && !a.spool.waitsForUpload("x.json")
			})
			var hashCalls atomic.Int32
			delay := func(ctx context.Context, _ string) {
				hashCalls.Add(1)
				<-ctx.Done()
			}
			testHashServerReadDelay.Store(&delay)
			t.Cleanup(func() { testHashServerReadDelay.Store(nil) })

			beforeKept := deletesKept.Load()
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			if got := deletesKept.Load() - beforeKept; got != 0 {
				t.Errorf("false keep on own uploaded file: deletesKept=%d", got)
			}
			if got := hashCalls.Load(); got != 0 {
				t.Errorf("hashServerFile called %d times on untouched uploaded file; want 0 (ctime fast-path)", got)
			}
			a.assertServerAbsent("x.json")
		})
	})

	t.Run("F6A_own_upload_hash_timeout_retries_without_false_keep", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			if !a.c.save("/x.json", teamMine) {
				t.Fatalf("save: %v", a.c.log)
			}
			free := a.uploadHas("x.json")
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try while uploading: %v", err)
			}
			free()
			untilTrue(t, "upload completes", func() bool {
				a.send()
				return a.waiting() == 0 && !a.spool.waitsForUpload("x.json")
			})
			// Own chmod clears recorded ctime so retry must verify via SHA-256.
			a.setMode("x.json", 0o600)
			var once atomic.Bool
			delay := func(ctx context.Context, _ string) {
				if once.CompareAndSwap(false, true) {
					<-ctx.Done()
				}
			}
			testHashServerReadDelay.Store(&delay)
			t.Cleanup(func() { testHashServerReadDelay.Store(nil) })

			err := a.fs().Remove("x.json")
			if !errors.Is(err, errFUSETimeout) {
				t.Fatalf("retry on hash timeout: got %v, want errFUSETimeout", err)
			}
			beforeKept := deletesKept.Load()
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry after hash timeout: %v", err)
			}
			if got := deletesKept.Load() - beforeKept; got != 0 {
				t.Errorf("false keep after transient hash timeout: deletesKept=%d", got)
			}
			a.assertServerAbsent("x.json")
		})
	})

	t.Run("F6B_own_chmod_after_doubt", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			t.Cleanup(liveness.NoDoubt)
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			enterLinkDoubt(t)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try in doubt: %v", err)
			}
			liveness.NoDoubt()
			free()
			a.setMode("x.json", 0o600)
			beforeKept := deletesKept.Load()
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry after own chmod: %v", err)
			}
			if got := deletesKept.Load() - beforeKept; got != 0 {
				t.Errorf("false keep after own chmod post-doubt: deletesKept=%d", got)
			}
			a.assertServerAbsent("x.json")
		})
	})

	t.Run("F6B_peer_before_own_chmod_after_doubt_kept", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			t.Cleanup(liveness.NoDoubt)
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			orig := a.srv.Handler().shownRow("x.json")
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			enterLinkDoubt(t)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try in doubt: %v", err)
			}
			liveness.NoDoubt()
			free()
			same := patternedPayload(len(teamOld), 24)
			time.Sleep(15 * time.Millisecond)
			a.writtenInto("x.json", same)
			a.dated("x.json", orig.Mtime)
			// Own chmod after teammate's edit must NOT bless the teammate's bytes.
			a.setMode("x.json", 0o600)
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.assertServerBody("x.json", same)
		})
	})

	for _, withPeer := range []bool{false, true} {
		sub := "F6B_own_chmod_on_hashless_probed_file"
		if withPeer {
			sub = "F6B_peer_before_own_chmod_on_hashless_probed_file"
		}
		t.Run(sub, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				orig := a.srv.Handler().shownRow("x.json")
				op := a.own("x.json")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				// Force captureTracked to record ctimeNs without blocks/hash (like > 32 MiB).
				delay := func(ctx context.Context, _ string) { <-ctx.Done() }
				testHashServerReadDelay.Store(&delay)
				if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				testHashServerReadDelay.Store(nil)
				free()
				key := a.fs().lateRemoveKey("x.json")
				if was, ok := a.srv.Handler().firstTries.of(key); !ok || !was.sourceInfo.probed || was.sourceInfo.ctimeNs == 0 || was.sourceInfo.blocks != nil {
					t.Fatalf("precondition: expected hashless probed entry with ctimeNs, ok=%t info=%+v", ok, was.sourceInfo)
				}
				same := patternedPayload(len(teamOld), 25)
				if withPeer {
					time.Sleep(15 * time.Millisecond)
					a.writtenInto("x.json", same)
					a.dated("x.json", orig.Mtime)
				}
				a.setMode("x.json", 0o600)
				beforeKept := deletesKept.Load()
				if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
					t.Fatalf("retry: %v", err)
				}
				if withPeer {
					a.assertServerBody("x.json", same)
				} else {
					if got := deletesKept.Load() - beforeKept; got != 0 {
						t.Errorf("false keep on hashless probed chmod: deletesKept=%d", got)
					}
					a.assertServerAbsent("x.json")
				}
			})
		})
	}

	for _, withPeer := range []bool{false, true} {
		sub := "F6C_restart_rename_retried_remove_with_feed"
		if withPeer {
			sub = "F6C_restart_rename_retried_remove_peer_replaced"
		}
		t.Run(sub, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.volumeCompares()
				a.onServer("/a.json", teamOld)
				a.restart()
				a.move("a.json", "b.json")
				op := a.own("b.json")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				if err := a.fs().Remove("b.json"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				if withPeer {
					a.arrive("b.json", teamTheirs)
				} else {
					a.hears("b.json")
				}
				free()
				beforeKept := deletesKept.Load()
				if err := a.asksAgain(func() error { return a.fs().Remove("b.json") }); err != nil {
					t.Fatalf("retry: %v", err)
				}
				if withPeer {
					a.assertServerBody("b.json", teamTheirs)
				} else {
					if got := deletesKept.Load() - beforeKept; got != 0 {
						t.Errorf("false keep on restart+rename+feed retried remove: deletesKept=%d", got)
					}
					a.assertServerAbsent("b.json")
				}
			})
		})
	}
}

// SAVE-93 hiddenHold at x: when a silly-rename holds x on the server and a
// retried REMOVE on x collides with a teammate's file arriving/modifying x,
// the teammate's file stays intact, no hiddenHold leaks, and the .nfs.* cleanup
// deletes only .nfs.*.
func TestLateRemoveHiddenHoldAtX(t *testing.T) {
	same := patternedPayload(len(teamOld), 26)
	cases := []struct {
		name    string
		inplace bool
		feed    bool
	}{
		{"replace_with_feed", false, true},
		{"replace_feed_lag", false, false},
		{"inplace_with_feed", true, true},
		{"inplace_feed_lag", true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.volumeCompares()
				a.onServer("/x", teamOld)
				a.known("x")
				a.hears("x")
				orig := a.srv.Handler().shownRow("x")
				hidden := ".nfs.2005111e.5100"
				if !a.c.rename("/x", "/"+hidden) {
					t.Fatalf("silly rename: %v", a.c.log)
				}
				op := a.own("x")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				if err := a.fs().Remove("x"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try: %v", err)
				}
				var want []byte
				if tc.inplace {
					want = same
					a.writtenInto("x", same)
					a.dated("x", orig.Mtime)
				} else {
					want = teamTheirs
					a.teammate("x", teamTheirs)
				}
				if tc.feed {
					a.hears("x")
				}
				free()
				if err := a.asksAgain(func() error { return a.fs().Remove("x") }); err != nil {
					t.Fatalf("retry remove x: %v", err)
				}
				a.assertServerBody("x", want)
				untilTrue(t, "hidden hold settles", func() bool {
					return a.srv.Handler().heldName("x") == nil
				})
				if st := a.c.remove("/" + hidden); st != stOK {
					t.Fatalf("remove hidden %s: status %d", hidden, st)
				}
				a.assertServerAbsent(hidden)
				a.assertServerBody("x", want)
			})
		})
	}
}

// SAVE-93 Round 2 F1: when try 1 of REMOVE observes an active waiting local
// save M0 (SpoolBaseAbsent or SpoolBaseReplace(V1)), M0 conflicts with
// teammate's V2 (moving M0 to a conflict copy), and another local app writes a
// new waiting save M1 over V2, the retried REMOVE must cancel M1 and NEVER
// delete V2. Also verifies same-size preserved-mtime peer edits under a waiting
// save and confirms untouched own waiting saves over V1 still delete cleanly.
func TestLateRemoveRound2_F1_WaitingSaveConflictThenNewWaitingSave(t *testing.T) {
	m1Body := patternedPayload(len(teamMine), 31)
	sameSize := patternedPayload(len(teamOld), 33)

	t.Run("absent_save_conflicts_then_waiting_save_over_peer", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.uploads(false)
			if !a.c.save("/x.json", teamMine) {
				t.Fatalf("save M0: %v", a.c.log)
			}
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try over M0: %v", err)
			}
			free()
			a.teammate("x.json", teamTheirs)
			a.uploads(true)
			untilTrue(t, "M0 moves to conflict copy", func() bool {
				a.send()
				return a.waiting() == 0 && !a.spool.waitsForUpload("x.json")
			})
			a.hears("x.json")
			if _, _, err := a.c.read("/x.json"); err != nil {
				t.Fatalf("read V2: %v", err)
			}
			a.uploads(false)
			a.saveOver("x.json", m1Body)
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.uploads(true)
			untilTrue(t, "drain after retry", func() bool { a.send(); return a.waiting() == 0 })
			a.assertServerBody("x.json", teamTheirs)
		})
	})

	t.Run("replace_save_over_V1_conflicts_then_waiting_save_over_V2", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			a.uploads(false)
			a.saveByRename("x.json", teamMine)
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try over M0: %v", err)
			}
			free()
			a.teammate("x.json", teamTheirs)
			a.uploads(true)
			untilTrue(t, "M0 moves to conflict copy", func() bool {
				a.send()
				return a.waiting() == 0 && !a.spool.waitsForUpload("x.json")
			})
			a.hears("x.json")
			if _, _, err := a.c.read("/x.json"); err != nil {
				t.Fatalf("read V2: %v", err)
			}
			a.uploads(false)
			a.saveOver("x.json", m1Body)
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.uploads(true)
			untilTrue(t, "drain after retry", func() bool { a.send(); return a.waiting() == 0 })
			a.assertServerBody("x.json", teamTheirs)
		})
	})

	t.Run("waiting_save_over_V1_inplace_preserved_mtime_peer_edit", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			orig := a.srv.Handler().shownRow("x.json")
			a.uploads(false)
			a.saveByRename("x.json", teamMine)
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try over M0: %v", err)
			}
			free()
			time.Sleep(15 * time.Millisecond)
			a.writtenInto("x.json", sameSize)
			a.dated("x.json", orig.Mtime)
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.uploads(true)
			untilTrue(t, "drain after retry", func() bool { a.send(); return a.waiting() == 0 })
			a.assertServerBody("x.json", sameSize)
		})
	})

	t.Run("replace_save_over_V1_conflicts_with_inplace_peer_then_waiting_save", func(t *testing.T) {
		askingApps(t, func(t *testing.T, a *offlineApp) {
			a.volumeCompares()
			a.onServer("/x.json", teamOld)
			a.known("x.json")
			a.hears("x.json")
			orig := a.srv.Handler().shownRow("x.json")
			a.uploads(false)
			a.saveOver("x.json", teamMine)
			op := a.own("x.json")
			free := sync.OnceFunc(func() { op.finish(nil) })
			t.Cleanup(free)
			if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
				t.Fatalf("first try over M0: %v", err)
			}
			free()
			time.Sleep(15 * time.Millisecond)
			a.writtenInto("x.json", sameSize)
			a.dated("x.json", orig.Mtime)
			a.uploads(true)
			untilTrue(t, "M0 moves to conflict copy", func() bool {
				a.send()
				return a.waiting() == 0 && !a.spool.waitsForUpload("x.json")
			})
			a.hears("x.json")
			if _, _, err := a.c.read("/x.json"); err != nil {
				t.Fatalf("read V1': %v", err)
			}
			a.uploads(false)
			a.saveOver("x.json", m1Body)
			if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
				t.Fatalf("retry: %v", err)
			}
			a.uploads(true)
			untilTrue(t, "drain after retry", func() bool { a.send(); return a.waiting() == 0 })
			a.assertServerBody("x.json", sameSize)
		})
	})

	for _, how := range []string{"saveOver", "saveByRename"} {
		t.Run("own_waiting_save_over_V1_no_peer_"+how, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")
				a.uploads(false)
				if how == "saveOver" {
					a.saveOver("x.json", teamMine)
				} else {
					a.saveByRename("x.json", teamMine)
				}
				op := a.own("x.json")
				free := sync.OnceFunc(func() { op.finish(nil) })
				t.Cleanup(free)
				if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first try over M0: %v", err)
				}
				free()
				beforeKept := deletesKept.Load()
				if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
					t.Fatalf("retry: %v", err)
				}
				if got := deletesKept.Load() - beforeKept; got != 0 {
					t.Errorf("false keep on own waiting save over V1 (%s): deletesKept=%d", how, got)
				}
				a.uploads(true)
				untilTrue(t, "drain after retry", func() bool { a.send(); return a.waiting() == 0 })
				a.assertServerAbsent("x.json")
			})
		})
	}
}

// SAVE-93 Round 2 F2: when Drainer.settleDate updates the server mtime after
// drainRow/finishPublished captured postCtimeNs (and before uploadedHere runs),
// settleDate must refresh p.ctimeNs so retried REMOVE still fast-paths on ctime
// with zero re-hashing on both mount and direct engines.
func TestLateRemoveRound2_F2_SettleDateRefreshesUploadCtime(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		a.volumeCompares()
		a.uploads(false)
		if !a.c.save("/x.json", teamMine) {
			t.Fatalf("save: %v", a.c.log)
		}
		op := a.own("x.json")
		free := sync.OnceFunc(func() { op.finish(nil) })
		t.Cleanup(free)
		if err := a.fs().Remove("x.json"); !errors.Is(err, errFUSETimeout) {
			t.Fatalf("first try: %v", err)
		}
		free()

		newDate := time.Unix(1700000123, 456000000)
		var datedOnce atomic.Bool
		testUploadStep = func(step string, row *metadata.SpoolRow) {
			if step == "named" && row.NFSPath == "x.json" && datedOnce.CompareAndSwap(false, true) {
				if e, ok := a.spool.LookupActive("x.json"); ok {
					_, _ = e.setDate(newDate, false)
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
		t.Cleanup(func() { testUploadStep = nil })

		a.uploads(true)
		untilTrue(t, "upload with settleDate completes", func() bool {
			a.send()
			return a.waiting() == 0 && !a.spool.waitsForUpload("x.json")
		})
		if !datedOnce.Load() {
			t.Fatal("precondition: uploadStep(named) did not fire")
		}

		var hashCalls atomic.Int32
		delay := func(ctx context.Context, _ string) {
			hashCalls.Add(1)
			<-ctx.Done()
		}
		testHashServerReadDelay.Store(&delay)
		t.Cleanup(func() { testHashServerReadDelay.Store(nil) })

		beforeKept := deletesKept.Load()
		if err := a.asksAgain(func() error { return a.fs().Remove("x.json") }); err != nil {
			t.Fatalf("retry after settleDate upload: %v", err)
		}
		if got := deletesKept.Load() - beforeKept; got != 0 {
			t.Errorf("false keep after settleDate upload: deletesKept=%d", got)
		}
		if got := hashCalls.Load(); got != 0 {
			t.Errorf("hashServerFile called %d times after settleDate; want 0 (ctime fast-path)", got)
		}
		a.assertServerAbsent("x.json")
	})
}

// SAVE-93 Round 3 F1: when noteTheirsMoved recorded a moved-away file with
// f.shown.entry == nil (f.theirs != 0), an unprobed movedLateConflict retry
// (removeKnown(..., -1)) or single-try REMOVE must NEVER delete a teammate's
// symlink or empty directory that replaced the moved-away name.
func TestLateRemoveRound3_F1_NoteTheirsMovedReplacedByNonRegular(t *testing.T) {
	shortHoldFor(t)
	cases := []struct {
		name      string
		kind      string // "symlink" or "dir"
		singleTry bool
	}{
		{"noteTheirsMoved_movedLateConflict_replaced_by_symlink", "symlink", false},
		{"noteTheirsMoved_movedLateConflict_replaced_by_empty_dir", "dir", false},
		{"noteTheirsMoved_single_try_replaced_by_symlink", "symlink", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			askingApps(t, func(t *testing.T, a *offlineApp) {
				t.Cleanup(liveness.NoDoubt)
				a.volumeCompares()
				a.onServer("/x.json", teamOld)
				a.known("x.json")
				a.hears("x.json")

				// Trigger a late rename of x.json -> x.sb-old where teammate puts
				// teamTheirs at x.json before retry so handler.go calls noteTheirsMoved
				// (storing f.theirs != 0 with f.shown.entry == nil).
				opRename := a.own("x.json")
				freeRename := sync.OnceFunc(func() { opRename.finish(nil) })
				t.Cleanup(freeRename)
				if err := a.fs().Rename("x.json", "x.sb-old"); !errors.Is(err, errFUSETimeout) {
					t.Fatalf("first rename try: %v", err)
				}
				a.arrive("x.json", teamTheirs)
				freeRename()
				if err := a.asksAgain(func() error { return a.fs().Rename("x.json", "x.sb-old") }); err != nil {
					t.Fatalf("retry rename: %v", err)
				}
				if !a.c.save("/x.json", teamMine) {
					t.Fatalf("new save x.json: %v", a.c.log)
				}
				a.hears("x.sb-old")

				f, moved := a.srv.Handler().movedForASave("x.sb-old")
				if !moved || f.theirs == 0 || f.shown.entry != nil {
					t.Fatalf("precondition: expected noteTheirsMoved entry (moved=%t theirs=%d shown.entry=%v)", moved, f.theirs, f.shown.entry)
				}

				if !tc.singleTry {
					// Unprobed try 1 of REMOVE x.sb-old during link doubt.
					opRem := a.own("x.sb-old")
					freeRem := sync.OnceFunc(func() { opRem.finish(nil) })
					t.Cleanup(freeRem)
					enterLinkDoubt(t)
					if err := a.fs().Remove("x.sb-old"); !errors.Is(err, errFUSETimeout) {
						t.Fatalf("first remove try in doubt: %v", err)
					}
					liveness.NoDoubt()
					freeRem()
				}

				if tc.kind == "symlink" {
					a.replaceWithSymlink("x.sb-old", "peer-target")
				} else {
					a.replaceWithEmptyDir("x.sb-old")
				}

				if err := a.asksAgain(func() error { return a.fs().Remove("x.sb-old") }); err != nil {
					t.Fatalf("remove x.sb-old: %v", err)
				}
				if tc.kind == "symlink" {
					if !a.serverIsSymlink("x.sb-old") {
						t.Fatal("teammate's symlink x.sb-old was deleted by removeKnown when f.shown.entry == nil")
					}
				} else {
					if !a.serverIsDir("x.sb-old") {
						t.Fatal("teammate's empty directory x.sb-old was deleted by removeKnown when f.shown.entry == nil")
					}
				}
			})
		})
	}
}
