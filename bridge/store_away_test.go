package main

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/redis/go-redis/v9"
)

// The monitor that Start makes, with the app's default settings: "S3 endpoint
// override" is empty. It must notice that only the store is away. An override
// without "http://", which JuiceFS takes too, wins over the volume's own settings.
func TestTheAppsMonitorNoticesThatTheStoreIsAway(t *testing.T) {
	t.Run("no override", func(t *testing.T) { theAppsMonitorNoticesTheStore(t, false) })
	t.Run("override without a scheme", func(t *testing.T) { theAppsMonitorNoticesTheStore(t, true) })
}

func theAppsMonitorNoticesTheStore(t *testing.T, override bool) {
	store := httptest.NewServer(http.NotFoundHandler())
	defer store.Close()
	settings := fmt.Sprintf(`{"Storage":"minio","Bucket":"%s/zpool"}`, store.URL)
	cfg := ServerConfig{}
	if override {
		elsewhere := httptest.NewServer(http.NotFoundHandler())
		defer elsewhere.Close()
		settings = fmt.Sprintf(`{"Storage":"minio","Bucket":"%s/zpool"}`, elsewhere.URL)
		cfg.BucketOverride = strings.TrimPrefix(store.URL, "http://") + "/zpool"
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				for lines := bufio.NewScanner(c); lines.Scan(); {
					switch strings.ToLower(lines.Text()) {
					case "ping":
						fmt.Fprint(c, "+PONG\r\n")
					case "select":
						fmt.Fprint(c, "+OK\r\n")
					case "setting":
						fmt.Fprintf(c, "$%d\r\n%s\r\n", len(settings), settings)
					case "hello", "client":
						fmt.Fprint(c, "-ERR unknown command\r\n")
					}
				}
			}()
		}
	}()
	cfg.RedisURL = "redis://" + l.Addr().String() + "/1"
	opts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		t.Fatal(err)
	}
	m := health.New(monitorConfig(cfg, l.Addr().String(), opts))
	if m.ServerAway(time.Second) {
		t.Fatal("the store answers")
	}
	store.Close()
	if !m.ServerAway(time.Second) {
		t.Fatal("only the store is away, and the Quit would wait for it")
	}
}
