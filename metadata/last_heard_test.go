package metadata

import (
	"context"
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
			if got := s.HeardUntil(7, start); !got.Equal(start) {
				t.Errorf("its own upload: heard until %v, want %v", got, start)
			}
			if got := s.HeardUntil(8, start); !got.Equal(tc.want) {
				t.Errorf("another file than the upload: heard until %v, want %v", got, tc.want)
			}
			s.NoteHeard(start.Add(-time.Minute)) // from now on it goes by its own link
			if got := s.HeardUntil(8, start); !got.Equal(start) {
				t.Errorf("after the server answered this run: heard until %v, want %v", got, start)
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
	return time.Unix(0, l.rc.store.heardBefore(time.Now()))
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
