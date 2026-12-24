package health

import (
	"bufio"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// answeringRedis gives the same answer to every PING, and refuses the rest.
func answeringRedis(t *testing.T, ping string) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				lines := bufio.NewScanner(c)
				for lines.Scan() {
					switch strings.ToUpper(lines.Text()) {
					case "PING":
						c.Write([]byte(ping + "\r\n"))
					case "HELLO", "CLIENT":
						c.Write([]byte("-ERR unknown command\r\n"))
					}
				}
			}()
		}
	}()
	return l.Addr().String()
}

// Quit asks whether the server is away: the metadata server or the store, that
// refuses or is silent.
func TestServerAwayAsksBothServers(t *testing.T) {
	redisUp, redisAuth := answeringRedis(t, "+PONG"), answeringRedis(t, "-NOAUTH Authentication required.")
	store := httptest.NewServer(http.NotFoundHandler()) // any answer counts
	defer store.Close()
	silent, err := net.Listen("tcp", "127.0.0.1:0") // takes connections, never answers
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	refused, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	refused.Close()
	for name, tc := range map[string]struct {
		redis, store string
		away         bool
	}{
		"both answer":           {redisUp, store.URL, false},
		"an error is an answer": {redisAuth, store.URL, false},
		"no store configured":   {redisUp, "", false},
		"metadata refused":      {refused.Addr().String(), store.URL, true},
		"metadata silent":       {silent.Addr().String(), store.URL, true},
		"store refused":         {redisUp, "http://" + refused.Addr().String(), true},
		"store silent":          {redisUp, "http://" + silent.Addr().String(), true},
		"both silent":           {silent.Addr().String(), "http://" + silent.Addr().String(), true},
	} {
		t.Run(name, func(t *testing.T) {
			m := New(Config{RedisURL: tc.redis, MinIOURL: tc.store})
			began := time.Now()
			if got := m.ServerAway(500 * time.Millisecond); got != tc.away {
				t.Fatalf("away=%v", got)
			}
			if took := time.Since(began); took > 1500*time.Millisecond {
				t.Fatalf("took %s", took)
			}
		})
	}
}
