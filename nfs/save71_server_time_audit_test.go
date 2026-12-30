//go:build linux || darwin

package nfs

import (
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/metadata"
)

// TestAuditFinding3WaitingMoveEndedNsAndTrackedAtServerTimeSkew verifies that
// WaitingMove.EndedNs (afterFailedRename and renameFound) and unprobed late-rename
// trackedAtNs operate in Redis server time rather than skewed Mac local wall time.
func TestAuditFinding3WaitingMoveEndedNsAndTrackedAtServerTimeSkew(t *testing.T) {
	t.Run("afterFailedRename_uses_server_time_under_10m_forward_skew", func(t *testing.T) {
		clearOwnNamesForTest(t)
		a := startStoppableApp(t, true)
		a.follows()
		a.onServer("/a", teamOld)
		a.known("a")

		const serverOffset = -10 * time.Minute // Mac A is +10m ahead of Redis/server
		t1 := time.Now()
		t0 := t1.Add(-time.Millisecond)
		if !a.store.NoteServerTime(t0, t1.Add(serverOffset), t1) {
			t.Fatal("NoteServerTime failed")
		}
		if !a.store.NoteHeardLocal(time.Now()) {
			t.Fatal("NoteHeardLocal failed")
		}

		h := a.srv.Handler()
		src := a.store.LookupByPath("a")
		if src == nil {
			t.Fatal("missing row for a")
		}
		if ok := h.afterFailedRename("a", "b", src, nil, localSave{}); !ok {
			t.Fatal("afterFailedRename returned ok=false")
		}
		moves, err := a.spool.Meta().WaitingMoves()
		if err != nil || len(moves) != 1 {
			t.Fatalf("WaitingMoves = (%d, %v), want 1 move", len(moves), err)
		}
		wantServer := time.Now().Add(serverOffset)
		gotEnded := time.Unix(0, moves[0].EndedNs)
		if diff := gotEnded.Sub(wantServer).Abs(); diff > 5*time.Second {
			t.Fatalf("WaitingMove.EndedNs = %v, want within 5s of server time %v (diff=%v)", gotEnded, wantServer, diff)
		}

		// Teammate edits /b in place (same size & mtime) at T_server + 30s:
		// isAsKnown MUST return false so the teammate's edit is never overwritten.
		peerCtime := wantServer.Add(30 * time.Second)
		st := unix.Stat_t{
			Mode: unix.S_IFREG | 0o644,
			Ino:  moves[0].File.Ino,
			Size: moves[0].File.Len,
			Mtim: unix.NsecToTimespec(moves[0].File.MtimeNs),
			Ctim: unix.NsecToTimespec(peerCtime.UnixNano()),
		}
		if isAsKnown(moves[0], "b", &st) {
			t.Fatalf("isAsKnown returned true for teammate edit at %v > server EndedNs %v", peerCtime, gotEnded)
		}
	})

	t.Run("afterFailedRename_fails_safe_when_server_time_unavailable", func(t *testing.T) {
		clearOwnNamesForTest(t)
		a := startStoppableApp(t, true)
		a.follows()
		a.onServer("/a", teamOld)
		a.known("a")
		a.store.NoteServerTimeFailed()

		h := a.srv.Handler()
		src := a.store.LookupByPath("a")
		if ok := h.afterFailedRename("a", "b", src, nil, localSave{}); !ok {
			t.Fatal("afterFailedRename returned ok=false")
		}
		moves, err := a.spool.Meta().WaitingMoves()
		if err != nil || len(moves) != 1 {
			t.Fatalf("WaitingMoves = (%d, %v), want 1 move", len(moves), err)
		}
		if moves[0].EndedNs != 1 {
			t.Fatalf("unanchored WaitingMove.EndedNs = %d, want 1 (fail-safe)", moves[0].EndedNs)
		}
		st := unix.Stat_t{
			Mode: unix.S_IFREG | 0o644,
			Ino:  moves[0].File.Ino,
			Size: moves[0].File.Len,
			Mtim: unix.NsecToTimespec(moves[0].File.MtimeNs),
			Ctim: unix.NsecToTimespec(time.Now().UnixNano()),
		}
		if isAsKnown(moves[0], "b", &st) {
			t.Fatal("isAsKnown returned true with fail-safe EndedNs=1")
		}
	})

	t.Run("renameFound_uses_server_time_under_10m_forward_skew", func(t *testing.T) {
		clearOwnNamesForTest(t)
		a := startStoppableApp(t, true)
		a.follows()
		a.onServer("/a", teamOld)
		a.known("a")

		const serverOffset = -10 * time.Minute
		t1 := time.Now()
		t0 := t1.Add(-time.Millisecond)
		if !a.store.NoteServerTime(t0, t1.Add(serverOffset), t1) {
			t.Fatal("NoteServerTime failed")
		}

		// Simulate a rename on the server whose resulting ctime is T_server + 30s
		// (i.e. a teammate modified the file right after our rename).
		rt := a.drainer.nsRoute()
		stBefore, err := settleLook(a.drainer, rt, "a")
		if err != nil {
			t.Fatalf("settleLook(a): %v", err)
		}
		prevLook := settleLook
		t.Cleanup(func() { settleLook = prevLook })
		peerCtime := time.Now().Add(serverOffset + 30*time.Second)
		settleLook = func(d *Drainer, rt drainRoute, name string) (unix.Stat_t, error) {
			st, err := prevLook(d, rt, name)
			if err == nil && name == "b" {
				st.Ctim = unix.NsecToTimespec(peerCtime.UnixNano())
			}
			return st, err
		}

		fm := foundMove{
			WaitingMove: metadata.WaitingMove{
				Places: []string{"a"},
				To:     "b",
				File: metadata.SpoolBase{
					Kind:    metadata.SpoolBasePresent,
					Ino:     uint64(stBefore.Ino),
					Len:     stBefore.Size,
					MtimeNs: stBefore.Mtim.Nano(),
				},
			},
			at:    "a",
			st:    stBefore,
			known: true,
		}
		same, err := a.drainer.renameFound(rt, &fm, "b")
		if err != nil || !same {
			t.Fatalf("renameFound = (%v, %v), want (true, nil)", same, err)
		}
		if fm.known {
			t.Fatalf("renameFound left fm.known=true despite post-rename ctime %v > server EndedNs %v",
				peerCtime, time.Unix(0, fm.EndedNs))
		}
	})

	t.Run("trackedAtNow_uses_server_time_and_fails_closed_when_unanchored", func(t *testing.T) {
		a := startStoppableApp(t, true)
		a.follows()
		h := a.srv.Handler()

		// Pre-sync followed store: must fail closed (0).
		if got := h.trackedAtNow(); got != 0 {
			t.Fatalf("pre-sync trackedAtNow() = %d, want 0", got)
		}

		const serverOffset = -10 * time.Minute
		t1 := time.Now()
		t0 := t1.Add(-time.Millisecond)
		if !a.store.NoteServerTime(t0, t1.Add(serverOffset), t1) {
			t.Fatal("NoteServerTime failed")
		}
		got := h.trackedAtNow()
		want := time.Now().Add(serverOffset)
		if got == 0 || time.Unix(0, got).Sub(want).Abs() > 5*time.Second {
			t.Fatalf("anchored trackedAtNow() = %v, want within 5s of server time %v", time.Unix(0, got), want)
		}

		b := startStoppableApp(t, true)
		b.follows()
		b.store.NoteServerTimeFailed()
		if got := b.srv.Handler().trackedAtNow(); got != 0 {
			t.Fatalf("failed-time trackedAtNow() = %d, want 0", got)
		}
	})
}

// TestAuditFinding4PreSyncOwnNamesAndAnchorExpiryRevert verifies that:
//  1. A fresh or upgraded followed store before the first NoteServerTime does NOT stamp
//     skewed Mac local wall time into ownNames or hidden_holds.
//  2. If the Redis TIME anchor expires/drifts during ownNameChange before ownNameChanged,
//     ownNameChange reverts the +ownRenameTakes future pre-stamp instead of leaving it behind.
func TestAuditFinding4PreSyncOwnNamesAndAnchorExpiryRevert(t *testing.T) {
	t.Run("pre_sync_followed_store_never_stamps_skewed_local_ownNames", func(t *testing.T) {
		clearOwnNamesForTest(t)
		a := startStoppableApp(t, true)
		a.follows()
		a.onServer("/x", teamOld)
		a.known("x")
		row := a.store.LookupByPath("x")
		if row == nil {
			t.Fatal("missing row for x")
		}
		ino := a.srv.Handler().fileOf(row.Inode)

		// Before first NoteServerTime, ServerTimeAt must fail closed (ok=false).
		if _, ok := a.store.ServerTimeAt(time.Now()); ok {
			t.Fatal("ServerTimeAt succeeded on fresh followed store before NoteServerTime")
		}

		// Trigger noteVerifiedOwnAttr and ownNameChange during the pre-sync window.
		a.srv.Handler().noteVerifiedOwnAttr(ino)
		if err := a.srv.Handler().ownNameChange(ino, func() error { return nil }); err != nil {
			t.Fatalf("ownNameChange: %v", err)
		}
		if got := ownNames.of(ino); got != 0 {
			t.Fatalf("pre-sync ownNames[%d] = %d, want 0 (must not stamp skewed Mac local time)", ino, got)
		}

		// Now anchor Redis TIME with Mac A +10m ahead of server, and verify a teammate
		// edit at T_server + 10s is NOT hidden by any stale ownNames timestamp.
		const serverOffset = -10 * time.Minute
		t1 := time.Now()
		t0 := t1.Add(-time.Millisecond)
		if !a.store.NoteServerTime(t0, t1.Add(serverOffset), t1) {
			t.Fatal("NoteServerTime failed")
		}
		if !a.store.NoteHeardLocal(time.Now()) {
			t.Fatal("NoteHeardLocal failed")
		}
		heard := a.store.HeardUntil(ino, time.Now())
		base := metadata.SpoolBase{
			Kind:    metadata.SpoolBaseReplace,
			Ino:     ino,
			Len:     row.Size,
			MtimeNs: row.Mtime.UnixNano(),
			CtimeNs: -heard.UnixNano(),
		}
		peerEdit := unix.Stat_t{
			Mode: unix.S_IFREG | 0o644,
			Ino:  ino,
			Size: row.Size,
			Mtim: unix.NsecToTimespec(row.Mtime.UnixNano()),
			Ctim: unix.NsecToTimespec(t1.Add(serverOffset + 10*time.Second).UnixNano()),
		}
		if expectOf(base).matches(&peerEdit) {
			t.Fatal("expectOf(base).matches returned true for teammate edit after pre-sync own attr change")
		}
	})

	t.Run("ownNameChange_reverts_prestamped_future_bound_if_anchor_expires", func(t *testing.T) {
		clearOwnNamesForTest(t)
		a := startStoppableApp(t, true)
		a.follows()
		// Stop the background drainer before swapping Handler().store so
		// dispatchLoop/foldersReady cannot race with the store swap or cleanup.
		a.drainer.Stop(5 * time.Second)
		const ino uint64 = 4242

		const serverOffset = -10 * time.Minute
		t1 := time.Now()
		t0 := t1.Add(-time.Millisecond)
		if !a.store.NoteServerTime(t0, t1.Add(serverOffset), t1) {
			t.Fatal("NoteServerTime failed")
		}

		var sawPreStamp int64
		err := a.srv.Handler().ownNameChange(ino, func() error {
			sawPreStamp = ownNames.of(ino)
			// Verify that when ownTime fails inside ownNameChanged, the +5s pre-stamp reverts.
			db2 := filepath.Join(t.TempDir(), "unanchored.db")
			s2, serr := metadata.Open(db2)
			if serr != nil {
				return serr
			}
			t.Cleanup(func() { _ = s2.Close() })
			rc2, rerr := metadata.NewRedisClientDeferred("redis://127.0.0.1:1/1", s2)
			if rerr != nil {
				return rerr
			}
			t.Cleanup(rc2.Stop)
			s2.NoteServerTimeFailed()
			prevStore := a.srv.Handler().store
			a.srv.Handler().store = s2
			t.Cleanup(func() { a.srv.Handler().store = prevStore })
			return nil
		})
		if err != nil {
			t.Fatalf("ownNameChange: %v", err)
		}
		if sawPreStamp == 0 {
			t.Fatal("precondition: expected ownNameChange to pre-stamp ownNames before change()")
		}
		if got := ownNames.of(ino); got != 0 {
			t.Fatalf("ownNames[%d] = %d after anchor expiry during ownNameChange, want 0 (reverted)", ino, got)
		}
	})
}

// Regression test: when Redis TIME has non-zero RTT (or macOS microsecond wall
// quantization), NoteServerTime anchors trackedAtNow conservatively behind true
// server time. After our own online SETATTR date change on an unprobed tracked
// rename destination, changedHere must advance trackedAtNs strictly past our
// observed post-change ctime so retries do not create false conflict copies,
// while still catching any subsequent teammate rewrite.
func TestChangedHereAdvancesTrackedAtPastOwnDateCtimeUnderRTT(t *testing.T) {
	askingApps(t, func(t *testing.T, a *offlineApp) {
		a.onServer("/x", teamOld)
		a.known("x")
		a.hears("x")
		a.onServer("/x.tmp", teamMine)
		a.known("x.tmp")
		h := a.srv.Handler()
		// Anchor with 20ms RTT so trackedAtNow() lags true server time by 20ms.
		time.Sleep(30 * time.Millisecond)
		t1 := time.Now()
		if !a.store.NoteServerTime(t1.Add(-20*time.Millisecond), t1.Add(-20*time.Millisecond), t1) {
			t.Fatal("NoteServerTime failed")
		}
		origX := h.shownRow("x")
		origTmp := h.shownRow("x.tmp")
		key := a.fs().mutationKey("rename", "x.tmp", "x")
		h.firstTries.put(key, firstTry{
			source:     origTmp,
			dest:       origX,
			sourceInfo: h.initialTrackedInfo("x.tmp", origTmp),
			destInfo:   h.initialTrackedInfo("x", origX),
			at:         time.Now(),
		}, h.firstTries.words(), false)
		a.setDate("x", time.Unix(1700000000, 0))
		was, ok := h.firstTries.of(key)
		if !ok {
			t.Fatal("tracked rename disappeared after own setDate")
		}
		if was.destInfo.theirs {
			t.Fatal("own setDate erroneously latched destInfo.theirs")
		}
		changed, err := h.unprobedChangedOnServer("x", was.dest, was.destInfo)
		if err != nil {
			t.Fatalf("unprobedChangedOnServer: %v", err)
		}
		if changed {
			t.Fatalf("unprobedChangedOnServer = true after own setDate (trackedAtNs=%d), want false", was.destInfo.trackedAtNs)
		}
		// A teammate rewrite AFTER our own setDate must still be caught.
		time.Sleep(5 * time.Millisecond)
		peer := patternedPayload(len(teamOld), 9)
		a.writtenInto("x", peer)
		a.dated("x", time.Unix(1700000000, 0))
		changed, err = h.unprobedChangedOnServer("x", was.dest, was.destInfo)
		if err != nil {
			t.Fatalf("unprobedChangedOnServer after peer write: %v", err)
		}
		if !changed {
			t.Fatal("unprobedChangedOnServer = false after subsequent teammate rewrite, want true")
		}
	})
}
