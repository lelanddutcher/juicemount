package respproxy

import (
	"cmp"
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// lateSide changes the record after the proxy has read it. looks counts the
// reads: the engine makes one of its own when it starts.
type lateSide struct {
	sideDoer
	after atomic.Pointer[func()]
	looks atomic.Int32
}

func (s *lateSide) Do(db int, args ...[]byte) (Value, error) {
	v, err := s.sideDoer.Do(db, args...)
	if string(args[0]) == "HGET" && string(args[1]) == "x1" {
		if fn := s.after.Load(); fn != nil {
			(*fn)()
		}
		s.looks.Add(1)
	}
	return v, err
}

func TestFutureBackupRecordIsRemoved(t *testing.T) {
	side := &lateSide{}
	r := startLeaseRig(t, ModePassthrough, func(lc *LeaseConfig) { side.sideDoer, lc.Side = lc.Side, side })
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr(t, false), DB: testDB})
	defer rdb.Close()
	// The engine's own look is over: every later one in this test is ours.
	for end := time.Now().Add(10 * time.Second); side.looks.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the engine did not look at the record when it started")
		}
	}
	at := func(d time.Duration) string { return r.clk.Now().Add(d).Format(time.RFC3339) }
	record := func() string { return rdb.HGet(ctx, "x1", lastBackupField).Val() }
	lines := func() (n int) {
		r.tp.logs.mu.Lock()
		defer r.tp.logs.mu.Unlock()
		for _, l := range r.tp.logs.lines {
			if strings.Contains(l, "record of the last backup") {
				n++
			}
		}
		return n
	}
	rdb.HSet(ctx, "x1", "com.apple.FinderInfo", "x")

	var dropped time.Time
	r.eng.dropFutureRecord(&dropped) // there is no record
	if v, _ := rdb.HExists(ctx, "x1", lastBackupField).Result(); v || lines() != 0 {
		t.Errorf("no record: now there is %q, %d lines in the log", record(), lines())
	}
	for _, good := range []string{at(-7 * time.Hour), at(-time.Second), at(9 * time.Minute), "no date"} {
		rdb.HSet(ctx, "x1", lastBackupField, good)
		r.eng.dropFutureRecord(&dropped)
		if record() != good || lines() != 0 {
			t.Errorf("record %q is now %q, %d lines in the log; want it left alone", good, record(), lines())
		}
	}

	// The server writes a good record between the look and the removal.
	good := at(0)
	rdb.HSet(ctx, "x1", lastBackupField, at(8760*time.Hour))
	hook := func() { rdb.HSet(ctx, "x1", lastBackupField, good) }
	side.after.Store(&hook)
	r.eng.dropFutureRecord(&dropped)
	if side.after.Store(nil); record() != good || !dropped.IsZero() || lines() != 0 {
		t.Errorf("a good record written meanwhile: now %q, %d lines in the log; want %q", record(), lines(), good)
	}

	future := at(11 * time.Minute)
	rdb.HSet(ctx, "x1", lastBackupField, future)
	r.eng.dropFutureRecord(&dropped)
	if record() != "" || lines() != 1 || !r.tp.logs.contains(future) || !r.tp.logs.contains(at(0)+" by this proxy's clock") {
		t.Errorf("record %q stays as %q, %d lines in the log; want it gone and one line with both times", future, record(), lines())
	}
	if rdb.HGet(ctx, "x1", "com.apple.FinderInfo").Val() != "x" {
		t.Error("another attribute of the root folder is gone")
	}

	// The clock of the server's own mount is ahead: its next record is, too.
	own := at(time.Hour)
	rdb.HSet(ctx, "x1", lastBackupField, own)
	r.eng.dropFutureRecord(&dropped)
	if record() != own || lines() != 2 {
		t.Errorf("a second record ahead: now %q, %d lines in the log; want it left, and a line", record(), lines())
	}
	r.clk.Add(25 * time.Hour)
	rdb.HSet(ctx, "x1", lastBackupField, at(8760*time.Hour))
	r.eng.dropFutureRecord(&dropped)
	if record() != "" {
		t.Errorf("a day later the record %q stays", record())
	}
}

// TestBackupRecordIsLookedAt: at the start, and again while the proxy runs.
func TestBackupRecordIsLookedAt(t *testing.T) {
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr(t, false), DB: testDB})
	defer rdb.Close()
	for _, c := range []struct {
		what  string
		every time.Duration
	}{{"start", 0}, {"later look", 50 * time.Millisecond}} {
		plant := func() { rdb.HSet(ctx, "x1", lastBackupField, time.Now().AddDate(1, 0, 0).Format(time.RFC3339)) }
		r := startLeaseRig(t, ModePassthrough, func(lc *LeaseConfig) {
			if lc.RecordEvery = c.every; c.every == 0 {
				plant() // the engine starts after this
			}
		})
		if want := cmp.Or(c.every, time.Hour); r.eng.cfg.RecordEvery != want {
			t.Errorf("%s: a look every %s, want %s", c.what, r.eng.cfg.RecordEvery, want)
		}
		if c.every != 0 {
			time.Sleep(2 * c.every)
			plant()
		}
		for end := time.Now().Add(5 * time.Second); rdb.HExists(ctx, "x1", lastBackupField).Val(); time.Sleep(10 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%s: the record stays", c.what)
			}
		}
	}
}
