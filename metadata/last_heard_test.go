package metadata

import (
	"context"
	"encoding/binary"
	"errors"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// What a run of the app that has heard nothing yet goes by, for a save without a link.
func TestLastHeardOfTheRunBefore(t *testing.T) {
	never := time.Unix(0, neverHeard)
	heard := time.Now().Add(-time.Hour)
	for name, tc := range map[string]struct {
		before func(t *testing.T, s *Store)
		want   time.Time
	}{
		"the app stopped":    {func(_ *testing.T, s *Store) { s.NoteHeard(heard.Add(-time.Hour)); s.NoteHeard(heard); s.SaveHeard() }, heard},
		"the app was killed": {func(_ *testing.T, s *Store) { s.NoteHeard(heard); s.NoteHeard(heard.Add(time.Second)) }, heard},
		"no run wrote it":    {func(*testing.T, *Store) {}, never},
		"an older version": {func(t *testing.T, s *Store) {
			if err := s.SetMeta(metaKeyLastSyncTime, strconv.FormatInt(heard.Unix(), 10)); err != nil {
				t.Fatal(err)
			}
		}, time.Unix(heard.Unix(), 0).Add(-scanLongest)},
		"the clock was set back": {func(_ *testing.T, s *Store) { s.NoteHeard(time.Now().Add(time.Hour)) }, never},
		"a file on the disk is damaged": {func(t *testing.T, s *Store) {
			if err := s.SetMeta(metaKeyLastHeard, strconv.FormatInt(heard.UnixNano(), 10)+" 7= x=3 8"); err != nil {
				t.Fatal(err)
			}
		}, heard},
		"it is damaged": {func(t *testing.T, s *Store) {
			if err := s.SetMeta(metaKeyLastHeard, "yesterday"); err != nil {
				t.Fatal(err)
			}
		}, never},
	} {
		t.Run(name, func(t *testing.T) {
			db := filepath.Join(t.TempDir(), "m.db")
			s, err := Open(db)
			if err != nil {
				t.Fatal(err)
			}
			tc.before(t, s)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if s, err = Open(db); err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			start := time.Now()
			rc, err := NewRedisClientDeferred("redis://127.0.0.1:1/1", s)
			if err != nil {
				t.Fatal(err)
			}
			defer rc.Stop()
			if got := s.HeardUntil(7, start); !got.Equal(tc.want) {
				t.Errorf("heard until %v, want %v", got, tc.want)
			}
			if got := s.HeardUntil(7, tc.want.Add(-1)); !got.Equal(tc.want.Add(-1)) {
				t.Errorf("the link went before that, and the answer is %v", got)
			}
			s.NoteUploaded(7)
			if got := s.HeardUntil(7, start); !got.Equal(start) { // the link went before the upload was noted
				t.Errorf("its own upload: heard until %v, want %v", got, start)
			}
			if got := s.HeardUntil(8, start); !got.Equal(tc.want) {
				t.Errorf("another file than the upload: heard until %v, want %v", got, tc.want)
			}
			s.NoteHeard(start.Add(-time.Minute)) // from now on it goes by its own answers
			if got := s.HeardUntil(8, start); !got.Equal(start.Add(-time.Minute)) {
				t.Errorf("after the server answered this run: heard until %v, want a minute before %v", got, start)
			}
		})
	}
}

func (l *feedLab) lastHeard() time.Time {
	l.rc.store.heard.mu.Lock()
	defer l.rc.store.heard.mu.Unlock()
	return time.Unix(0, l.rc.store.heard.at)
}

func (l *feedLab) lastHeardOnDisk() time.Time {
	l.t.Helper()
	at, _, _, _, _, _ := l.rc.store.heardBefore(time.Now())
	return time.Unix(0, at)
}

// The time goes on with each answer of a feed that is trusted, also of a busy one. It
// stops with the answers, at the time of the last question that was answered, and not when
// the app notices; then it is on the disk. It stands still while the feed is not trusted
// and in offline mode.
func TestLastHeardFollowsTheFeed(t *testing.T) {
	l := newFeedLab(t)
	l.start()
	soon := func(what string, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(15 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("not within 15 s: %s", what)
			}
		}
	}
	began := time.Now()
	stop, done := make(chan struct{}), make(chan struct{})
	quiet := sync.OnceFunc(func() { close(stop); <-done })
	defer quiet()
	go func() { // a teammate is at work all the time
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
				l.srv.event("i11")
			}
		}
	}()
	soon("a busy feed says up to when it was heard", func() bool { return l.lastHeard().After(began) })
	quiet()

	was := pin.IsUserOffline()
	defer pin.SetOffline(was)
	pin.SetOffline(true)
	at := time.Now()
	soon("offline mode writes it down", func() bool { h := l.lastHeard(); return h.Equal(l.lastHeardOnDisk()) })
	time.Sleep(5 * testFeedPing)
	if h := l.lastHeard(); h.After(at) {
		t.Errorf("it went on in offline mode: %v after its beginning", h.Sub(at))
	}
	pin.SetOffline(false)
	soon("it goes on after offline mode", func() bool { return l.lastHeard().After(at) })

	hold := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	defer release()
	l.onScan(func(int32) { <-hold }) // the next session is not trusted until then
	l.srv.set(func(s *feedServer) { s.mute = true })
	mute := time.Now()
	soon("the app notices", func() bool { return l.state() == keyspaceDegraded })
	soon("the time is on the disk", func() bool { return l.lastHeardOnDisk().Equal(l.lastHeard()) })
	if h := l.lastHeard(); h.After(mute) {
		t.Errorf("heard %v after the server's last answer", h.Sub(mute))
	}
	sessions := l.srv.sessions()
	l.srv.set(func(s *feedServer) { s.mute = false })
	soon("a new session", func() bool { return l.srv.sessions() > sessions })
	time.Sleep(5 * testFeedPing)
	if h := l.lastHeard(); h.After(mute) {
		t.Errorf("a feed that is not trusted yet moved it by %v", h.Sub(mute))
	}
	release()
	l.onScan(nil)
	soon("it goes on when the list is whole", func() bool { return l.lastHeard().After(mute) })
	l.rc.Stop()
	if disk, h := l.lastHeardOnDisk(), l.lastHeard(); !disk.Equal(h) {
		t.Errorf("the app stopped, and the disk has %v instead of %v", disk, h)
	}
}

// An answer says that every change from before its question has arrived, and nothing about
// the time that it needed itself.
func TestAnswerCountsFromItsQuestion(t *testing.T) {
	old := testFeedPing
	testFeedPing = 30 * time.Millisecond
	defer func() { testFeedPing = old }()
	s := newFeedServer(t)
	s.slow = 80 * time.Millisecond // several questions are open at once
	rdb := redis.NewClient(&redis.Options{Addr: s.ln.Addr().String()})
	defer rdb.Close()
	sub := rdb.PSubscribe(t.Context(), "__keyspace@0__:d*")
	if _, err := sub.ReceiveTimeout(t.Context(), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	var asked []time.Time
	_ = readFeed(ctx, sub, 0, func(*redis.Message) bool { return true }, func(at time.Time) {
		if asked = append(asked, at); len(asked) == 5 {
			stop()
		}
	})
	if len(asked) != 5 {
		t.Fatalf("%d answers", len(asked))
	}
	s.set(func(s *feedServer) {
		for i, at := range asked {
			if at.After(s.pinged[i]) {
				t.Errorf("question %d counts from %v after the server had it", i, at.Sub(s.pinged[i]))
			}
		}
	})
}

// A start of the app over a far link can trust the feed without a SCAN. Then nothing has
// read what changed while the app did not run, and the answers of the feed must not count.
func TestAStartWithoutAScanHasNotHeard(t *testing.T) {
	l := newFeedLab(t)
	driveNetprofileHighLatency(t)
	bootGapFillEvaluated.Store(false)
	for key, v := range map[string]string{
		metaKeyPushSessionDirty: "0", metaKeyIncompleteBaseline: "0",
		metaKeyPushLastAlive: strconv.FormatInt(time.Now().Add(-10*time.Minute).Unix(), 10),
	} {
		if err := l.rc.store.SetMeta(key, v); err != nil {
			t.Fatal(err)
		}
	}
	began, later := time.Now(), time.Now().Add(time.Hour)
	l.rc.Start()
	l.wait("the feed is trusted", func() bool { return l.state() == keyspaceEnabled })
	time.Sleep(8 * testFeedPing) // some answers of the feed
	if n := l.scans.Load(); n != 0 {
		t.Fatalf("%d SCANs ran, and this test is about a start without one", n)
	}
	if h := l.rc.store.HeardUntil(11, later); h.After(began) {
		t.Errorf("without a SCAN this run has heard everything until %v after its start", h.Sub(began))
	}
	if h := l.lastHeardOnDisk(); h.After(began) {
		t.Errorf("and the next run goes by %v after the start of this one", h.Sub(began))
	}
	// Somebody changes something: now the SCAN comes, and then the answers count.
	l.srv.event("i11")
	l.wait("the SCAN that the start went without", func() bool { return l.scans.Load() > 0 && l.state() == keyspaceEnabled })
	l.wait("after the SCAN the answers count", func() bool { return l.rc.store.HeardUntil(11, later).After(began) })
	n := l.scans.Load()
	l.srv.event("i11")
	time.Sleep(8 * testFeedPing)
	if again := l.scans.Load(); again != n {
		t.Errorf("the next change brought %d more SCANs", again-n)
	}
}

// The link cuts a SCAN, and it goes on later from where it was. What its first piece read
// is as old as that piece.
func TestAScanInPiecesCountsFromItsFirstPiece(t *testing.T) {
	l := newFeedLab(t)
	l.tree.put(10, "b.mov", feedChild{inode: 12, size: 100})
	rows := l.tree.rows() // "0", then one row for each of: media, a.mov, b.mov
	calls := 0
	l.rc.testScanBatch = func(_ context.Context, cursor string, _ string) ([]string, error) {
		calls++
		switch {
		case calls == 1:
			return []string{"7", rows[1], rows[2]}, nil
		case calls == 3 && cursor == "7":
			return append([]string{"0"}, rows[3:]...), nil
		}
		return nil, errors.New("the link is cut")
	}
	if err := l.rc.SyncOnce(); err == nil {
		t.Fatal("the first SCAN was to fail")
	}
	time.Sleep(20 * time.Millisecond)
	teammate := time.Now() // a file of the first piece is changed now
	time.Sleep(20 * time.Millisecond)
	if err := l.rc.SyncOnce(); err != nil {
		t.Fatal(err)
	}
	if h := l.lastHeard(); h.After(teammate) || h.Before(teammate.Add(-10*time.Second)) {
		t.Errorf("heard until %v after a change that no piece of the SCAN read", h.Sub(teammate))
	}
}

// A feed that does not report changes of files says nothing about them: only a SCAN does.
func TestAFeedWithoutChangesOfFilesDoesNotCount(t *testing.T) {
	t.Setenv("JM_METADATA_ATTR_PUSH", "0")
	l := newFeedLab(t)
	l.start()
	scanned := time.Now()
	time.Sleep(8 * testFeedPing) // some answers of the feed
	if h := l.lastHeard(); h.After(scanned) || h.Before(scanned.Add(-time.Minute)) {
		t.Errorf("heard until %v after the only SCAN", h.Sub(scanned))
	}
}

// Also an app that starts with its link goes by the run before it, until it has read what
// changed in between.
func TestAStartWithALinkHasNotHeardYet(t *testing.T) {
	l := newFeedLab(t)
	if h := l.rc.store.HeardUntil(11, time.Now()); h.UnixNano() != neverHeard {
		t.Errorf("a new list has heard until %v", h)
	}
	l.start()
	began := time.Now()
	l.wait("it has heard", func() bool { return l.rc.store.HeardUntil(11, time.Now()).After(began) })
}

// The app notices a lost link late, after a sleep of the Mac hours late. What counts is the
// last answer, and for a file that this Mac sent after it the end of the upload.
func TestHeardIsTheLastAnswerNotTheNotice(t *testing.T) {
	s := openTestStore(t)
	s.followServer()
	answer, notice := time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	s.NoteHeard(answer)
	if got := s.HeardUntil(7, notice); !got.Equal(answer) {
		t.Errorf("heard until %v, want the last answer %v", got, answer)
	}
	before := time.Now()
	s.NoteUploaded(7)
	sent := s.HeardUntil(7, notice)
	if sent.Before(before) || sent.After(time.Now()) {
		t.Errorf("a file that was sent just now is known until %v", sent)
	}
	if got := s.HeardUntil(8, notice); !got.Equal(answer) {
		t.Errorf("the upload of one file makes another known until %v", got)
	}
	s.NoteHeard(before.Add(-time.Second)) // an answer to a question from before the upload
	if got := s.HeardUntil(7, notice); !got.Equal(sent) {
		t.Errorf("an older answer sets the file that was sent back to %v", got)
	}
	s.NoteHeard(sent.Add(time.Second))
	if len(s.heard.own) != 0 {
		t.Error("the upload is still remembered after a newer answer")
	}
	s.NoteHeard(answer) // a SCAN that began long ago ends beside the feed
	if got := s.HeardUntil(7, notice); got.Before(sent) {
		t.Errorf("a SCAN sets the last answer back to %v", got)
	}
}

// This Mac gives a file another name, rights or a date. While the feed answers, the file is
// known as of then. While it does not, a teammate's change of hours ago could be under it.
func TestAnOwnChangeCountsWhileTheFeedAnswers(t *testing.T) {
	notice := time.Now().Add(time.Hour)
	for name, tc := range map[string]struct {
		before func(s *Store)
		counts bool
	}{
		"the feed answers":             {func(s *Store) { s.NoteHeard(time.Now().Add(-3 * time.Second)) }, true},
		"the feed is cut":              {func(s *Store) { s.NoteHeard(time.Now().Add(-time.Minute)) }, false},
		"this run has not caught up":   {func(*Store) {}, false},
		"the file has no known number": {func(s *Store) { s.NoteHeard(time.Now()) }, false},
	} {
		t.Run(name, func(t *testing.T) {
			s := openTestStore(t)
			s.followServer()
			tc.before(s)
			inode := uint64(7)
			if name == "the file has no known number" {
				inode = 0
			}
			began := time.Now()
			s.NoteOwnChange(inode)
			if got := !s.HeardUntil(inode, notice).Before(began); got != tc.counts {
				t.Errorf("it counts: %v, want %v", got, tc.counts)
			}
		})
	}
}

// Save, and quit at once: the stop comes before the next answer of the feed. The next run
// knows that this Mac sent the file, and when.
func TestTheNextRunKnowsTheLastUploads(t *testing.T) {
	db := filepath.Join(t.TempDir(), "m.db")
	open := func() *Store {
		s, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	heard, notice := time.Now().Add(-time.Second), time.Now().Add(time.Hour)
	s := open()
	s.followServer()
	s.NoteHeard(heard) // on the disk now
	sent := time.Now()
	s.NoteUploaded(7)
	s.SaveHeard()
	for run := range 3 { // the runs after it hear nothing; the second one sends a file too
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s = open()
		s.followServer()
		if got := s.HeardUntil(7, notice); got.Before(sent) || got.After(time.Now()) {
			t.Errorf("run %d: the file that was sent is known until %v, want %v", run, got, sent)
		}
		if got := s.HeardUntil(9, notice); !got.Equal(heard) {
			t.Errorf("run %d: another file is known until %v, want the last answer %v", run, got, heard)
		}
		if run == 1 {
			s.NoteUploaded(8)
		}
		if got := s.HeardUntil(8, notice); (run >= 1) != got.After(sent) {
			t.Errorf("run %d: the file of the second run is known until %v", run, got)
		}
		s.SaveHeard()
	}
	_ = s.Close()
}

// A verified own attr change (compared against the server file right before the change)
// counts even when the feed is late or not whole yet, persists across a clean restart,
// ignores inode 0, leaves unrelated inodes unchanged, and clears once the feed passes it.
func TestNoteVerifiedOwnChangePersistsAcrossRestart(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before func(s *Store, heard time.Time)
		want   func(heard time.Time) time.Time
	}{
		{
			name:   "feed late",
			before: func(s *Store, heard time.Time) { s.NoteHeard(heard) },
			want:   func(heard time.Time) time.Time { return heard },
		},
		{
			name:   "feed not whole",
			before: func(*Store, time.Time) {},
			want:   func(time.Time) time.Time { return time.Unix(0, neverHeard) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := filepath.Join(t.TempDir(), "m.db")
			open := func() *Store {
				s, err := Open(db)
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			heard := time.Now().Add(-time.Minute)
			notice := time.Now().Add(time.Hour)

			s := open()
			s.followServer()
			tc.before(s, heard)
			began := time.Now()
			s.NoteVerifiedOwnChange(0)
			s.NoteVerifiedOwnChange(7)
			if got := s.HeardUntil(7, notice); got.Before(began) || got.After(time.Now()) {
				t.Fatalf("verified own change not recorded in memory: got %v, began %v", got, began)
			}
			if got := s.HeardUntil(9, notice); !got.Equal(tc.want(heard)) {
				t.Fatalf("unrelated inode affected: got %v, want %v", got, tc.want(heard))
			}
			s.SaveHeard()
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}

			s = open()
			s.followServer()
			if got := s.HeardUntil(7, notice); got.Before(began) || got.After(time.Now()) {
				t.Fatalf("verified own change lost after restart: got %v, began %v", got, began)
			}
			if got := s.HeardUntil(9, notice); !got.Equal(tc.want(heard)) {
				t.Fatalf("unrelated inode after restart: got %v, want %v", got, tc.want(heard))
			}
			s.NoteHeard(time.Now().Add(time.Second))
			if len(s.heard.own) != 0 {
				t.Fatalf("verified own change not cleared after newer NoteHeard: %+v", s.heard.own)
			}
			_ = s.Close()
		})
	}
}

// SAVE-71: last_heard is anchored to Redis TIME so +10m forward skew, -10m backward skew,
// and same-clock runs all record and persist freshness in server time.
func TestLastHeardServerTimeSkew(t *testing.T) {
	for name, offset := range map[string]time.Duration{
		"mac_10m_ahead_of_server": -10 * time.Minute,
		"mac_10m_behind_server":   +10 * time.Minute,
		"same_clock_as_server":    0,
	} {
		t.Run(name, func(t *testing.T) {
			settleNetprofileLAN(t)
			oldSilence, oldPing, oldPause, oldStep := testFeedSilence, testFeedPing, feedRetryPause, feedStepTimeout
			oldSpread := catchUpSpread
			catchUpSpread = func() time.Duration { return 0 }
			feedStepTimeout = time.Second
			testFeedSilence, testFeedPing, feedRetryPause = 400*time.Millisecond, 60*time.Millisecond, 20*time.Millisecond
			t.Cleanup(func() {
				testFeedSilence, testFeedPing, feedRetryPause, feedStepTimeout = oldSilence, oldPing, oldPause, oldStep
				catchUpSpread = oldSpread
			})
			db := filepath.Join(t.TempDir(), "m.db")
			s, err := Open(db)
			if err != nil {
				t.Fatal(err)
			}
			srv := newFeedServer(t)
			srv.set(func(fs *feedServer) { fs.clockOffset = offset })
			tree := &feedTree{dirs: map[uint64]map[string]feedChild{}}
			tree.put(1, "media", feedChild{inode: 10, dir: true})
			tree.put(10, "a.mov", feedChild{inode: 11, size: 100})
			rc, err := NewRedisClient("redis://"+srv.ln.Addr().String()+"/0", s)
			if err != nil {
				t.Fatal(err)
			}
			rc.testScanBatch = func(_ context.Context, _ string, _ string) ([]string, error) {
				return tree.rows(), nil
			}
			rc.testReadDirRaw = tree.readDir
			rc.testReadAttrs = tree.readAttrs
			rc.Start()

			wait := func(what string, ok func() bool) {
				t.Helper()
				for end := time.Now().Add(15 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
					if time.Now().After(end) {
						t.Fatalf("timed out waiting for: %s", what)
					}
				}
			}
			wait("feed enabled", func() bool { return keyspaceEngagement(rc.engaged.Load()) == keyspaceEnabled })
			wait("last_heard anchored to server time", func() bool {
				s.heard.mu.Lock()
				whole, at := s.heard.whole, s.heard.at
				s.heard.mu.Unlock()
				return whole && at > neverHeard
			})

			if gotOff, ok := s.ServerClockOffset(); !ok || (gotOff-offset).Abs() > 2*time.Second {
				t.Fatalf("ServerClockOffset() = (%v, %v), want ~%v", gotOff, ok, offset)
			}

			// HeardUntil must be in server time (~now + offset), even when since is local time.Now().
			nowLocal := time.Now()
			wantServer := nowLocal.Add(offset)
			heard := s.HeardUntil(11, nowLocal)
			if diff := heard.Sub(wantServer).Abs(); diff > 5*time.Second {
				t.Fatalf("HeardUntil = %v, want within 5s of server time %v (diff %v)", heard, wantServer, diff)
			}
			if heard.After(wantServer.Add(50 * time.Millisecond)) {
				t.Fatalf("HeardUntil %v lies ahead of server time %v", heard, wantServer)
			}

			// NoteOwnChange must work under both +10m and -10m skew (heardJust in server time).
			s.NoteOwnChange(42)
			ownUntil := s.HeardUntil(42, time.Now().Add(time.Minute))
			if diff := ownUntil.Sub(wantServer).Abs(); diff > 5*time.Second {
				t.Fatalf("NoteOwnChange under skew %v: HeardUntil = %v, want ~%v", offset, ownUntil, wantServer)
			}

			rc.Stop()
			savedAt := s.HeardUntil(11, time.Now().Add(time.Hour))
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}

			// Restart offline: persisted server time must survive even when server time is
			// +10m ahead of Mac A's local wall clock (mac_10m_behind_server).
			s2, err := Open(db)
			if err != nil {
				t.Fatal(err)
			}
			defer s2.Close()
			rc2, err := NewRedisClientDeferred("redis://127.0.0.1:1/1", s2)
			if err != nil {
				t.Fatal(err)
			}
			defer rc2.Stop()

			afterRestart := s2.HeardUntil(11, time.Now())
			if !afterRestart.Equal(savedAt) {
				t.Fatalf("after restart: HeardUntil = %v, want persisted server time %v", afterRestart, savedAt)
			}
			// If offline started 1 minute before savedAt in local time, HeardUntil clamps to that server time.
			earlierLocal := time.Now().Add(-time.Minute)
			wantEarlierServer := earlierLocal.Round(0).Add(offset)
			if got := s2.HeardUntil(11, earlierLocal); (got.Sub(wantEarlierServer)).Abs() > 2*time.Second {
				t.Fatalf("after restart with earlier since: got %v, want ~%v", got, wantEarlierServer)
			}
		})
	}
}

// SAVE-71: when Redis TIME is unavailable, last_heard must fail safe (not advance using
// unverified local wall clock) and recover cleanly once TIME succeeds again.
func TestLastHeardFailsSafeWhenRedisTimeUnavailable(t *testing.T) {
	l := newFeedLab(t)
	l.srv.set(func(s *feedServer) { s.noTime = true })
	l.start()
	time.Sleep(8 * testFeedPing)

	if h := l.lastHeard(); h.UnixNano() > neverHeard {
		t.Fatalf("last_heard advanced to %v while Redis TIME was unavailable", h)
	}
	if got := l.rc.store.HeardUntil(11, time.Now()); got.UnixNano() != neverHeard {
		t.Fatalf("HeardUntil = %v while Redis TIME unavailable, want neverHeard", got)
	}

	// Re-enable Redis TIME with a -10m offset; feed should self-heal and anchor to server time.
	l.srv.set(func(s *feedServer) {
		s.noTime = false
		s.clockOffset = -10 * time.Minute
	})
	l.wait("last_heard recovers when Redis TIME returns", func() bool {
		return l.lastHeard().UnixNano() > neverHeard
	})
	want := time.Now().Add(-10 * time.Minute)
	if diff := l.lastHeard().Sub(want).Abs(); diff > 5*time.Second {
		t.Fatalf("recovered last_heard = %v, want ~%v", l.lastHeard(), want)
	}
}

// SAVE-71: deterministic bounds, drift, sleep, server rollback, and restart safety checks.
func TestLastHeardServerTimeBoundsAndDrift(t *testing.T) {
	t.Run("wide_rtt_rejected", func(t *testing.T) {
		s := openTestStore(t)
		s.followServer()
		t0 := time.Now()
		if ok := s.NoteServerTime(t0, t0, t0.Add(serverTimeMaxRTT+time.Second)); ok {
			t.Fatal("expected NoteServerTime to reject RTT > serverTimeMaxRTT")
		}
		if s.NoteHeardLocal(t0) {
			t.Fatal("expected NoteHeardLocal to fail safe without valid TIME sample")
		}
	})

	t.Run("stale_anchor_stops_advancing", func(t *testing.T) {
		s := openTestStore(t)
		base := time.Unix(1_750_000_000, 0).UTC()
		cur := base
		s.heard.clockNow = func() time.Time { return cur }
		s.followServer()

		// Anchor with -10m offset (Mac +10m ahead of server).
		if !s.NoteServerTime(base, base.Add(-10*time.Minute), base.Add(2*time.Millisecond)) {
			t.Fatal("NoteServerTime failed")
		}
		if !s.NoteHeardLocal(base.Add(time.Second)) {
			t.Fatal("NoteHeardLocal should succeed with fresh anchor")
		}
		first := s.HeardUntil(7, base.Add(time.Hour))

		// Advance past serverTimeMaxAge without refreshing TIME.
		cur = base.Add(serverTimeMaxAge + time.Minute)
		if !s.ServerTimeNeedsRefresh() {
			t.Fatal("expected ServerTimeNeedsRefresh after max age")
		}
		if s.NoteHeardLocal(cur) {
			t.Fatal("expected NoteHeardLocal to fail safe when anchor is stale")
		}
		if got := s.HeardUntil(7, cur.Add(time.Hour)); !got.Equal(first) {
			t.Fatalf("HeardUntil advanced to %v while stale, want %v", got, first)
		}
	})

	t.Run("server_clock_rollback_resets_safely", func(t *testing.T) {
		db := filepath.Join(t.TempDir(), "m.db")
		s, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		base := time.Unix(1_750_000_000, 0).UTC()
		cur := base
		s.heard.clockNow = func() time.Time { return cur }
		s.followServer()

		if !s.NoteServerTime(base, base, base.Add(time.Millisecond)) {
			t.Fatal("initial NoteServerTime failed")
		}
		if !s.NoteHeardLocal(base.Add(time.Second)) {
			t.Fatal("initial NoteHeardLocal failed")
		}
		s.SaveHeard()

		// Server clock jumps backward by 10 minutes.
		cur = base.Add(10 * time.Second)
		if !s.NoteServerTime(cur, base.Add(-10*time.Minute), cur.Add(time.Millisecond)) {
			t.Fatal("rollback NoteServerTime failed")
		}
		if got := s.HeardUntil(7, cur.Add(time.Hour)); got.UnixNano() != neverHeard {
			t.Fatalf("after server clock rollback, HeardUntil = %v, want neverHeard", got)
		}
		// Disk must also hold neverHeard, not the stale future time.
		at, _, _, _, _, _ := s.heardBefore(cur)
		if at != neverHeard {
			t.Fatalf("persisted last_heard after rollback = %d, want neverHeard (%d)", at, neverHeard)
		}
		// Next answer advances cleanly in the new server time.
		if !s.NoteHeardLocal(cur.Add(time.Second)) {
			t.Fatal("NoteHeardLocal after rollback failed")
		}
		want := base.Add(-10*time.Minute + time.Second - time.Millisecond)
		if got := s.HeardUntil(7, cur.Add(time.Hour)); !got.Equal(want) {
			t.Fatalf("HeardUntil after recovery = %v, want %v", got, want)
		}
	})

	t.Run("upgrade_from_skewed_legacy_record_resets", func(t *testing.T) {
		db := filepath.Join(t.TempDir(), "m.db")
		s, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		// Legacy version wrote Mac A's local clock (which was +10m ahead of Redis).
		now := time.Now()
		s.NoteHeard(now.Add(-time.Second))
		s.SaveHeard()
		_ = s.Close()

		s2, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		s2.followServer()
		// Redis TIME reveals the server clock is 10 minutes behind Mac A's wall clock.
		t0 := time.Now()
		if !s2.NoteServerTime(t0, t0.Add(-10*time.Minute), t0.Add(time.Millisecond)) {
			t.Fatal("NoteServerTime failed")
		}
		if got := s2.HeardUntil(7, time.Now().Add(time.Hour)); got.UnixNano() != neverHeard {
			t.Fatalf("legacy skewed record not reset: HeardUntil = %v, want neverHeard", got)
		}
	})

	t.Run("restart_after_local_clock_stepped_back_fails_safe", func(t *testing.T) {
		db := filepath.Join(t.TempDir(), "m.db")
		s, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		base := time.Unix(1_750_000_000, 0).UTC()
		s.heard.clockNow = func() time.Time { return base }
		s.followServer()
		s.NoteServerTime(base, base.Add(10*time.Minute), base.Add(time.Millisecond))
		s.NoteHeardLocal(base.Add(time.Second))
		s.SaveHeard()
		_ = s.Close()

		s2, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		// Local clock stepped back 5 minutes between runs.
		s2.heard.clockNow = func() time.Time { return base.Add(-5 * time.Minute) }
		s2.followServer()
		if got := s2.HeardUntil(7, base); got.UnixNano() != neverHeard {
			t.Fatalf("after backward clock step: HeardUntil = %v, want neverHeard", got)
		}
	})

	t.Run("corrupted_srv_record_fails_safe", func(t *testing.T) {
		db := filepath.Join(t.TempDir(), "m.db")
		s, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if err := s.SetMeta(metaKeyLastHeard, strconv.FormatInt(time.Now().Add(-time.Minute).UnixNano(), 10)+" srv=notanumber"); err != nil {
			t.Fatal(err)
		}
		s.followServer()
		if got := s.HeardUntil(7, time.Now()); got.UnixNano() != neverHeard {
			t.Fatalf("corrupted srv record: HeardUntil = %v, want neverHeard", got)
		}
	})

	t.Run("monotonic_protects_against_wall_forward_jump_and_sleep", func(t *testing.T) {
		s := openTestStore(t)
		s.followServer()
		// Real time.Now() has monotonic readings.
		t0 := time.Now()
		srv := t0.Add(-10 * time.Minute)
		t1 := time.Now()
		if !s.NoteServerTime(t0, srv, t1) {
			t.Fatal("NoteServerTime failed")
		}
		// Simulate wallAt being 10 minutes earlier (equivalent to a +10m local wall jump
		// or a 10m sleep after the anchor while monotonic clock only advanced ~10ms).
		s.heard.mu.Lock()
		s.heard.clock.wallAt = s.heard.clock.wallAt.Add(-10 * time.Minute)
		s.heard.mu.Unlock()

		if !s.ServerTimeNeedsRefresh() {
			t.Fatal("expected ServerTimeNeedsRefresh on wall-vs-monotonic drift")
		}
		asked := time.Now()
		if !s.NoteHeardLocal(asked) {
			t.Fatal("NoteHeardLocal should still produce conservative monotonic lower bound")
		}
		got := s.HeardUntil(7, time.Now().Add(time.Hour))
		// Must NOT jump forward by +10m; must stay near srv (~now - 10m).
		if got.After(srv.Add(5 * time.Second)) {
			t.Fatalf("wall jump pushed last_heard ahead to %v (srv=%v)", got, srv)
		}
	})

	t.Run("time_failed_clears_unverified_own", func(t *testing.T) {
		s := openTestStore(t)
		s.followServer()
		s.NoteUploaded(7)
		s.NoteServerTimeFailed()
		if got := s.HeardUntil(7, time.Now()); got.UnixNano() != neverHeard {
			t.Fatalf("after NoteServerTimeFailed without synced TIME, HeardUntil = %v, want neverHeard", got)
		}
	})

	t.Run("wide_rtt_enters_server_domain_and_clears_unverified_own", func(t *testing.T) {
		s := openTestStore(t)
		s.followServer()
		// Mac A is +10m ahead of server; NoteUploaded runs before first TIME probe.
		s.NoteUploaded(7)
		t0 := time.Now()
		if ok := s.NoteServerTime(t0, t0.Add(-10*time.Minute), t0.Add(serverTimeMaxRTT+time.Second)); ok {
			t.Fatal("expected wide RTT TIME sample to be rejected")
		}
		if got := s.HeardUntil(7, t0.Add(time.Hour)); got.UnixNano() != neverHeard {
			t.Fatalf("after rejected wide-RTT TIME, HeardUntil = %v, want neverHeard", got)
		}
	})

	t.Run("note_uploaded_rejects_stale_earlier_offset_after_restart", func(t *testing.T) {
		db := filepath.Join(t.TempDir(), "m.db")
		s, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		// Run 1: Mac A was 10 minutes behind server (offset = +10m).
		tRun1 := time.Unix(1_750_000_000, 0).UTC()
		trueSrv1 := tRun1.Add(10 * time.Minute)
		s.heard.clockNow = func() time.Time { return tRun1 }
		s.followServer()
		if !s.NoteServerTime(tRun1, trueSrv1, tRun1.Add(time.Millisecond)) {
			t.Fatal("Run 1 NoteServerTime failed")
		}
		if !s.NoteHeardLocal(tRun1) {
			t.Fatal("Run 1 NoteHeardLocal failed")
		}
		s.SaveHeard()
		_ = s.Close()

		// Between runs, NTP fixes Mac A's clock (+10m forward: now synced to server at trueSrv2).
		s2, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		trueSrv2 := trueSrv1.Add(time.Minute)
		s2.heard.clockNow = func() time.Time { return trueSrv2 }
		s2.followServer()

		// Before live TIME succeeds, drainer finishes uploading inode 42.
		// Must NOT stamp h.own[42] with trueSrv2 + 10m from stale persisted earlierOffset!
		s2.NoteUploaded(42)
		teammateCtime := trueSrv2.Add(30 * time.Second)
		heard := s2.HeardUntil(42, trueSrv2.Add(time.Hour))
		if heard.After(trueSrv1.Add(time.Second)) || !heard.Before(teammateCtime) {
			t.Fatalf("NoteUploaded trusted stale earlierOffset: HeardUntil=%v (trueSrv1=%v, teammate=%v)",
				heard, trueSrv1, teammateCtime)
		}
	})

	t.Run("legacy_upgrade_ahead_clock_stopped_earlier_resets", func(t *testing.T) {
		db := filepath.Join(t.TempDir(), "m.db")
		s, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		// Run 1 (legacy local-clock): Mac A was +10m ahead and stopped 15m before T0,
		// so persisted local-clock last_heard is T0 - 5m (<= T0, yet 10m ahead of true T0-15m).
		t0 := time.Unix(1_750_000_000, 0).UTC()
		s.heard.clockNow = func() time.Time { return t0.Add(-5 * time.Minute) }
		s.NoteHeard(t0.Add(-5 * time.Minute))
		s.NoteUploaded(9)
		s.SaveHeard()
		_ = s.Close()

		s2, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		s2.heard.clockNow = func() time.Time { return t0.Add(10 * time.Minute) }
		s2.followServer()

		// Live Redis TIME at server T0 (local wall is T0+10m, offset=-10m).
		if !s2.NoteServerTime(t0.Add(10*time.Minute), t0, t0.Add(10*time.Minute+time.Millisecond)) {
			t.Fatal("NoteServerTime failed")
		}
		if got := s2.HeardUntil(7, t0.Add(time.Hour)); got.UnixNano() != neverHeard {
			t.Fatalf("legacy earlier stopped before skew was not reset: HeardUntil=%v, want neverHeard", got)
		}
		if got := s2.HeardUntil(9, t0.Add(time.Hour)); got.UnixNano() != neverHeard {
			t.Fatalf("legacy own entry was not cleared on upgrade: HeardUntil=%v, want neverHeard", got)
		}
		if at, _, _, _, _, _ := s2.heardBefore(t0.Add(10 * time.Minute)); at != neverHeard {
			t.Fatalf("disk still held legacy last_heard %d after upgrade reset", at)
		}
	})

	t.Run("sleep_does_not_persist_fake_offset_and_wall_only_subtracts_small_drift", func(t *testing.T) {
		db := filepath.Join(t.TempDir(), "m.db")
		s, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		s.followServer()
		t0 := time.Now()
		srv := t0.Round(0)
		t1 := time.Now()
		if !s.NoteServerTime(t0, srv, t1) {
			t.Fatal("NoteServerTime failed")
		}
		if !s.NoteHeardLocal(time.Now()) {
			t.Fatal("NoteHeardLocal failed")
		}

		// Small forward wall drift (1s <= serverTimeDriftLimit): wall-only timestamp
		// conversion must still subtract drift > 0.
		s.heard.mu.Lock()
		s.heard.clock.wallAt = s.heard.clock.wallAt.Add(-time.Second)
		s.heard.mu.Unlock()
		wallOnlyNow := time.Now().Round(0)
		if conv, ok := s.ServerTimeFor(wallOnlyNow); !ok {
			t.Fatal("ServerTimeFor failed on small drift")
		} else if conv.After(srv.Add(500 * time.Millisecond)) {
			t.Fatalf("wall-only ServerTimeFor did not subtract 1s forward drift: conv=%v srv=%v", conv, srv)
		}

		// Simulate 1-hour Mac sleep before shutdown SaveHeard().
		s.heard.mu.Lock()
		s.heard.clock.wallAt = s.heard.clock.wallAt.Add(-time.Hour)
		s.heard.dirty = true
		savedPreSleep := s.heard.at
		s.heard.mu.Unlock()
		if off, ok := s.ServerClockOffset(); ok {
			t.Fatalf("ServerClockOffset after 1h sleep = (%v, %v), want (_, false)", off, ok)
		}
		s.SaveHeard()
		_ = s.Close()

		// After offline restart: pre-sleep server-time at is preserved, no bogus -1h
		// offset is loaded, and ServerTimeFor fails safe until live TIME runs.
		s2, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		s2.followServer()
		if off, ok := s2.ServerClockOffset(); ok {
			t.Fatalf("restarted ServerClockOffset after sleep = (%v, %v), want (_, false)", off, ok)
		}
		if got := s2.HeardUntil(7, time.Now().Add(-30*time.Second)); got.UnixNano() != savedPreSleep {
			t.Fatalf("restarted HeardUntil = %v, want preserved pre-sleep server time %v", got, time.Unix(0, savedPreSleep))
		}
		if _, ok := s2.ServerTimeFor(time.Now()); ok {
			t.Fatal("expected ServerTimeFor to fail safe across restart after unrefreshed sleep")
		}
	})

	t.Run("concurrent_save_heard_serialized_across_rollback", func(t *testing.T) {
		db := filepath.Join(t.TempDir(), "m.db")
		s, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		base := time.Unix(1_750_000_000, 0).UTC()
		cur := base.Add(10 * time.Second)
		s.heard.clockNow = func() time.Time { return cur }
		s.followServer()
		if !s.NoteServerTime(base, base, base.Add(time.Millisecond)) {
			t.Fatal("initial NoteServerTime failed")
		}
		if !s.NoteHeardLocal(base.Add(time.Second)) {
			t.Fatal("initial NoteHeardLocal failed")
		}

		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 20 {
					s.heard.mu.Lock()
					s.heard.dirty = true
					s.heard.mu.Unlock()
					s.SaveHeard()
				}
			}()
		}
		// Trigger rollback while concurrent SaveHeard calls run.
		if !s.NoteServerTime(cur, base.Add(-10*time.Minute), cur.Add(time.Millisecond)) {
			t.Fatal("rollback NoteServerTime failed")
		}
		wg.Wait()

		at, _, _, _, _, _ := s.heardBefore(cur)
		if at != neverHeard {
			t.Fatalf("concurrent SaveHeard overwrote rollback on disk: got %d, want neverHeard (%d)", at, neverHeard)
		}
	})
}

// SAVE-91 failing-first reproduction: refreshing a single file (via reconcileDir
// or reconcileFileAttrsOwned) must advance HeardUntil for THAT file to the time
// the server query was sent (never after!), never touch unrelated files, and
// NEVER advance HeardUntil when the row was skipped because a local change owns it.
func TestSingleFileRefreshAdvancesHeardUntil(t *testing.T) {
	makeDirChild := func(inode uint32) string {
		v := make([]byte, 9)
		v[0] = jfsTypeFile
		binary.BigEndian.PutUint32(v[5:], inode)
		return string(v)
	}

	t.Run("reconcileDir records query-start time for updated file only", func(t *testing.T) {
		db := filepath.Join(t.TempDir(), "m.db")
		store, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		store.followServer()
		oldHeard := time.Now().Add(-5 * time.Second)
		store.NoteHeard(oldHeard)

		attr42 := encodeTestAttr(time.Now().Unix(), 4096)
		var queryEntered time.Time
		rc := &RedisClient{
			store:  store,
			stopCh: make(chan struct{}),
			testReadDirRaw: func(uint64) (map[string]string, error) {
				time.Sleep(25 * time.Millisecond)
				queryEntered = time.Now()
				time.Sleep(25 * time.Millisecond)
				return map[string]string{"a.mov": makeDirChild(42)}, nil
			},
			testReadAttrs: func(keys []string) ([]interface{}, error) {
				out := make([]interface{}, len(keys))
				for i := range keys {
					out[i] = string(attr42)
				}
				return out, nil
			},
		}
		defer close(rc.stopCh)

		before := time.Now()
		if err := rc.reconcileDir(1); err != nil {
			t.Fatal(err)
		}
		later := time.Now().Add(time.Hour)
		got42 := store.HeardUntil(42, later)
		if got42.Before(before) || got42.After(queryEntered) {
			t.Fatalf("HeardUntil(42) = %v, want in [%v, %v] (oldHeard=%v)", got42, before, queryEntered, oldHeard)
		}
		if got99 := store.HeardUntil(99, later); !got99.Equal(oldHeard) {
			t.Fatalf("unrelated file HeardUntil(99) = %v, want oldHeard %v", got99, oldHeard)
		}

		// Must survive SaveHeard + restart.
		store.SaveHeard()
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := Open(db)
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		reopened.followServer()
		if got := reopened.HeardUntil(42, later); !got.Equal(got42) {
			t.Fatalf("after restart HeardUntil(42) = %v, want %v", got, got42)
		}
		if got := reopened.HeardUntil(99, later); !got.Equal(oldHeard) {
			t.Fatalf("after restart HeardUntil(99) = %v, want %v", got, oldHeard)
		}
	})

	t.Run("reconcileFileAttrsOwned records query-start time for refreshed file only", func(t *testing.T) {
		store := openTestStore(t)
		store.followServer()
		attrA := encodeTestAttr(1700000000, 4096)
		attrB := encodeTestAttr(1700000000, 4096)
		var mu sync.Mutex
		var delayRead bool
		var queryEntered time.Time
		rc := &RedisClient{
			store:  store,
			stopCh: make(chan struct{}),
			testReadDirRaw: func(uint64) (map[string]string, error) {
				return map[string]string{"a.mov": makeDirChild(42), "b.mov": makeDirChild(43)}, nil
			},
			testReadAttrs: func(keys []string) ([]interface{}, error) {
				if delayRead {
					time.Sleep(25 * time.Millisecond)
					queryEntered = time.Now()
					time.Sleep(25 * time.Millisecond)
				}
				mu.Lock()
				defer mu.Unlock()
				out := make([]interface{}, len(keys))
				for i, k := range keys {
					if k == "i42" {
						out[i] = string(attrA)
					} else {
						out[i] = string(attrB)
					}
				}
				return out, nil
			},
		}
		defer close(rc.stopCh)
		if err := rc.reconcileDir(1); err != nil {
			t.Fatal(err)
		}
		oldHeard := time.Now().Add(time.Second) // strictly newer than initial reconcileDir
		store.NoteHeard(oldHeard)
		// Now set oldHeard back in time cleanly on a fresh store state by adjusting time base:
		// Re-seed using past NoteHeard before attr refresh so NoteFileHeard advances past it.
		store.heard.mu.Lock()
		oldHeard = time.Now().Add(-5 * time.Second)
		store.heard.at = oldHeard.UnixNano()
		store.heard.own = map[uint64]int64{}
		store.heard.mu.Unlock()

		mu.Lock()
		attrA = encodeTestAttr(1700000100, 8192)
		delayRead = true
		mu.Unlock()

		gen, _, _ := rc.backendAdmission()
		before := time.Now()
		retry, deferred, err := rc.reconcileFileAttrsOwned([]uint64{42}, gen)
		if err != nil || len(retry) != 0 || len(deferred) != 0 {
			t.Fatalf("reconcileFileAttrsOwned: retry=%v deferred=%v err=%v", retry, deferred, err)
		}
		later := time.Now().Add(time.Hour)
		got42 := store.HeardUntil(42, later)
		if got42.Before(before) || got42.After(queryEntered) {
			t.Fatalf("HeardUntil(42) = %v, want in [%v, %v]", got42, before, queryEntered)
		}
		if got43 := store.HeardUntil(43, later); !got43.Equal(oldHeard) {
			t.Fatalf("untouched file HeardUntil(43) = %v, want oldHeard %v", got43, oldHeard)
		}
	})

	t.Run("skipped locally-owned row never advances HeardUntil", func(t *testing.T) {
		store := openTestStore(t)
		store.followServer()
		attr42 := encodeTestAttr(1700000000, 4096)
		var mu sync.Mutex
		rc := &RedisClient{
			store:  store,
			stopCh: make(chan struct{}),
			testReadDirRaw: func(uint64) (map[string]string, error) {
				return map[string]string{"a.mov": makeDirChild(42)}, nil
			},
			testReadAttrs: func(keys []string) ([]interface{}, error) {
				mu.Lock()
				defer mu.Unlock()
				out := make([]interface{}, len(keys))
				for i := range keys {
					out[i] = string(attr42)
				}
				return out, nil
			},
		}
		defer close(rc.stopCh)
		if err := rc.reconcileDir(1); err != nil {
			t.Fatal(err)
		}
		oldHeard := time.Now().Add(-5 * time.Second)
		store.NoteHeard(oldHeard)
		store.heard.mu.Lock()
		store.heard.at = oldHeard.UnixNano()
		store.heard.own = map[uint64]int64{}
		store.heard.mu.Unlock()

		// 1) Foreground-owned row skipped during reconcileDir.
		store.SetForegroundOwner(func(p string) bool { return p == "a.mov" })
		mu.Lock()
		attr42 = encodeTestAttr(1700000100, 8192)
		mu.Unlock()
		if err := rc.reconcileDir(1); err != nil {
			t.Fatal(err)
		}
		later := time.Now().Add(time.Hour)
		if got := store.HeardUntil(42, later); !got.Equal(oldHeard) {
			t.Fatalf("foreground-owned reconcileDir advanced HeardUntil(42) to %v, want %v", got, oldHeard)
		}

		// 2) Foreground-owned row skipped inside reconcileFileAttrsOwned (even when
		// ownership is acquired mid-MGET, between the pre-check and SQLite write).
		var midOwn sync.Once
		store.SetForegroundOwner(nil)
		ownedNow := false
		store.SetForegroundOwner(func(p string) bool { return ownedNow && p == "a.mov" })
		rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
			midOwn.Do(func() { ownedNow = true })
			mu.Lock()
			defer mu.Unlock()
			return []interface{}{string(attr42)}, nil
		}
		gen, _, _ := rc.backendAdmission()
		_, deferred, err := rc.reconcileFileAttrsOwned([]uint64{42}, gen)
		if err != nil {
			t.Fatal(err)
		}
		if len(deferred) != 1 || deferred[0] != 42 {
			t.Fatalf("expected inode 42 deferred, got %v", deferred)
		}
		if got := store.HeardUntil(42, later); !got.Equal(oldHeard) {
			t.Fatalf("foreground-owned reconcileFileAttrsOwned advanced HeardUntil(42) to %v, want %v", got, oldHeard)
		}

		// 3) Pending spool upload guard skips row: must not advance HeardUntil.
		ownedNow = false
		rc.SetSpoolGuard(func(p string) bool { return p == "a.mov" })
		rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
			return []interface{}{string(attr42)}, nil
		}
		if err := rc.reconcileDir(1); err != nil {
			t.Fatal(err)
		}
		if got := store.HeardUntil(42, later); !got.Equal(oldHeard) {
			t.Fatalf("spool-guarded reconcileDir advanced HeardUntil(42) to %v, want %v", got, oldHeard)
		}
	})

	t.Run("offline mode never advances HeardUntil", func(t *testing.T) {
		was := pin.IsUserOffline()
		pin.SetOffline(true)
		defer pin.SetOffline(was)

		store := openTestStore(t)
		store.followServer()
		oldHeard := time.Now().Add(-5 * time.Second)
		store.NoteHeard(oldHeard)

		attr42 := encodeTestAttr(1700000100, 8192)
		rc := &RedisClient{
			store:  store,
			stopCh: make(chan struct{}),
			testReadDirRaw: func(uint64) (map[string]string, error) {
				return map[string]string{"a.mov": makeDirChild(42)}, nil
			},
			testReadAttrs: func(keys []string) ([]interface{}, error) {
				return []interface{}{string(attr42)}, nil
			},
		}
		defer close(rc.stopCh)
		if err := rc.reconcileDir(1); err != nil {
			t.Fatal(err)
		}
		if got := store.HeardUntil(42, time.Now().Add(time.Hour)); !got.Equal(oldHeard) {
			t.Fatalf("offline reconcileDir advanced HeardUntil(42) to %v, want %v", got, oldHeard)
		}
	})
}

func TestNoteFileHeardBoundsAndGuards(t *testing.T) {
	store := openTestStore(t)
	store.followServer()
	base := time.Now().Add(-time.Minute)
	store.NoteHeard(base)
	later := time.Now().Add(time.Hour)

	// Invalid / synthetic / stale timestamps must be ignored.
	t1 := time.Now().Add(-10 * time.Second)
	t2 := time.Now().Add(-5 * time.Second)
	store.NoteFileHeard(0, t1)
	store.NoteFileHeard((1<<63)|42, t1)
	store.NoteFileHeard(42, time.Time{})
	store.NoteFileHeard(42, base.Add(-time.Second))
	if got := store.HeardUntil(42, later); !got.Equal(base) {
		t.Fatalf("ignored inputs moved HeardUntil(42) to %v, want %v", got, base)
	}
	if got := store.HeardUntil((1<<63)|42, later); !got.Equal(base) {
		t.Fatalf("synthetic inode moved HeardUntil to %v, want %v", got, base)
	}

	// Never moves backward for the same inode.
	store.NoteFileHeard(42, t2)
	store.NoteFileHeard(42, t1)
	if got := store.HeardUntil(42, later); !got.Equal(t2) {
		t.Fatalf("older NoteFileHeard moved HeardUntil(42) back to %v, want %v", got, t2)
	}

	// Bounded in RAM by ownKept even without a feed tick advancing base.
	for i := 1; i <= ownKept+500; i++ {
		store.NoteFileHeard(uint64(1000+i), base.Add(time.Duration(i)*time.Microsecond))
	}
	store.heard.mu.Lock()
	n := len(store.heard.own)
	store.heard.mu.Unlock()
	if n > ownKept {
		t.Fatalf("h.own grew to %d, exceeds ownKept=%d", n, ownKept)
	}
	// Newest entry is retained; oldest dropped safely falls back to base.
	newestIno := uint64(1000 + ownKept + 500)
	wantNewest := base.Add(time.Duration(ownKept+500) * time.Microsecond)
	if got := store.HeardUntil(newestIno, later); !got.Equal(wantNewest) {
		t.Fatalf("newest inode HeardUntil = %v, want %v", got, wantNewest)
	}
	if got := store.HeardUntil(1001, later); !got.Equal(base) {
		t.Fatalf("evicted oldest inode HeardUntil = %v, want safe fallback %v", got, base)
	}
}

// SAVE-91 (91-3): when yieldInode rewrites an incoming server entry to a
// temporary synthetic inode inside bulkInsertBatchWithEpoch because a local save
// still holds the server inode at another path, reconcileDir and
// reconcileFileAttrsOwned must NEVER advance HeardUntil for that held inode.
func TestYieldedInodeReconcileDoesNotAdvanceHeardUntil(t *testing.T) {
	makeDirChild := func(inode uint32) string {
		v := make([]byte, 9)
		v[0] = jfsTypeFile
		binary.BigEndian.PutUint32(v[5:], inode)
		return string(v)
	}
	store := openTestStore(t)
	store.followServer()

	// Seed a local save holding server inode 42 at "a.mov".
	localSave := MakeEntry("a.mov", false, 4096, time.Unix(1700000000, 0), 42)
	localSave.LocalOnly = true
	if err := store.Insert(localSave); err != nil {
		t.Fatal(err)
	}
	oldHeard := time.Now().Add(-5 * time.Second)
	store.NoteHeard(oldHeard)
	store.heard.mu.Lock()
	store.heard.at = oldHeard.UnixNano()
	store.heard.own = map[uint64]int64{}
	store.heard.mu.Unlock()

	attr42 := encodeTestAttr(1700000100, 8192)
	rc := &RedisClient{
		store:  store,
		stopCh: make(chan struct{}),
		testReadDirRaw: func(uint64) (map[string]string, error) {
			// Teammate renamed the server file to "b.mov" while our local save
			// still holds inode 42 at "a.mov".
			return map[string]string{"b.mov": makeDirChild(42)}, nil
		},
		testReadAttrs: func(keys []string) ([]interface{}, error) {
			out := make([]interface{}, len(keys))
			for i := range keys {
				out[i] = string(attr42)
			}
			return out, nil
		},
	}
	defer close(rc.stopCh)

	if err := rc.reconcileDir(1); err != nil {
		t.Fatal(err)
	}
	bRow := store.LookupByPath("b.mov")
	if bRow == nil {
		t.Fatal("expected b.mov to be inserted with a yielded synthetic inode")
	}
	if bRow.Inode == 42 || !syntheticInode(bRow.Inode) {
		t.Fatalf("expected b.mov to receive a synthetic inode, got %d", bRow.Inode)
	}
	aRow := store.LookupByPath("a.mov")
	if aRow == nil || aRow.Inode != 42 {
		t.Fatalf("local save row at a.mov damaged: %+v", aRow)
	}
	later := time.Now().Add(time.Hour)
	if got := store.HeardUntil(42, later); !got.Equal(oldHeard) {
		t.Fatalf("yielded-inode reconcileDir advanced HeardUntil(42) to %v, want %v", got, oldHeard)
	}
	if got := store.HeardUntil(bRow.Inode, later); !got.Equal(oldHeard) {
		t.Fatalf("yielded-inode reconcileDir advanced HeardUntil(synthetic %d) to %v, want %v", bRow.Inode, got, oldHeard)
	}

	// Also verify reconcileFileAttrsOwned when yieldInode fires: construct a
	// non-LocalOnly server row for b.mov while a local save holds inode 42.
	// Insert a second path "c.mov" holding inode 42 with a newer attr query on
	// an entry mapped to inode 42 so yieldInode rewrites snapshots[i].Inode.
	store.SetForegroundOwner(nil)
	attr42New := encodeTestAttr(1700000200, 9000)
	rc.testReadAttrs = func(keys []string) ([]interface{}, error) {
		out := make([]interface{}, len(keys))
		for i := range keys {
			out[i] = string(attr42New)
		}
		return out, nil
	}
	// Simulate reconcileFileAttrsOwned with a row for b.mov whose snapshot yields
	// inode 42 because a.mov holds it.
	store.mu.Lock()
	cRow := MakeEntry("c.mov", false, 100, time.Unix(1700000000, 0), 42)
	store.pathCache["c.mov"] = cRow
	store.mu.Unlock()
	if err := store.Insert(cRow); err != nil {
		t.Fatal(err)
	}
	// Restore a.mov as the inodeCache holder of 42 (local save).
	if err := store.Insert(localSave); err != nil {
		t.Fatal(err)
	}
	gen, _, _ := rc.backendAdmission()
	if _, _, err := rc.reconcileFileAttrsOwned([]uint64{42}, gen); err != nil {
		t.Fatal(err)
	}
	if got := store.HeardUntil(42, later); !got.Equal(oldHeard) {
		t.Fatalf("yielded-inode reconcileFileAttrsOwned advanced HeardUntil(42) to %v, want %v", got, oldHeard)
	}
}
