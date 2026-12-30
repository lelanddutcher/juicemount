package metadata

import (
	"context"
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
	at, _ := l.rc.store.heardBefore(time.Now())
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
