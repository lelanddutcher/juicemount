package respproxy

import (
	"context"
	"strings"
	"sync"
	"testing"
)

// TestSidePoolKeepsConnectionsOfParallelWrites: many requests at once, again
// and again, use the connections that are open. Each new one would hold a local
// port for a minute after it is closed.
func TestSidePoolKeepsConnectionsOfParallelWrites(t *testing.T) {
	const parallel, rounds = 64, 50
	addr := redisAddr(t, false)
	rdb := direct(t, addr)
	tp := startProxy(t, addr, ModeEnforce)
	opened := func() string {
		for _, l := range strings.Split(rdb.Info(context.Background(), "stats").Val(), "\r\n") {
			if n, ok := strings.CutPrefix(l, "total_connections_received:"); ok {
				return n
			}
		}
		t.Fatal("Redis does not count connections")
		return ""
	}
	round := func() {
		// All hold a connection at the same time, as writes in work do.
		var all, held sync.WaitGroup
		held.Add(parallel)
		for range parallel {
			all.Add(1)
			go func() {
				defer all.Done()
				sc, _, err := tp.Side().get()
				held.Done()
				held.Wait()
				if err != nil {
					t.Error(err)
					return
				}
				if _, _, err := tp.Side().doOn(sc, testDB, strArgs("PING")); err != nil {
					t.Error(err)
				}
				tp.Side().put(sc)
			}()
		}
		all.Wait()
	}
	round()
	before := opened()
	for range rounds {
		round()
	}
	// The proxy's own timers may use a connection in the middle of a round.
	if b, a := atoi(t, before), atoi(t, opened()); a-b > rounds {
		t.Fatalf("%d rounds of %d parallel requests opened %d new connections to Redis, want about none", rounds, parallel, a-b)
	}
}

func atoi(t *testing.T, s string) int {
	t.Helper()
	n, ok := digits(s)
	if !ok {
		t.Fatalf("%q is not a number", s)
	}
	return int(n)
}
