package health

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// answeringRedis gives the same answer to every PING, and refuses the rest.
func answeringRedis(t *testing.T, ping string) string { return volumeRedis(t, ping, nil) }

// volumeRedis also answers a question for the volume's settings.
func volumeRedis(t *testing.T, ping string, settings func() string) string {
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
					case "SETTING":
						if settings == nil {
							c.Write([]byte("-NOPERM\r\n"))
							continue
						}
						text := settings()
						fmt.Fprintf(c, "$%d\r\n%s\r\n", len(text), text)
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

// Without the setting "S3 endpoint override" the volume's own settings name the
// store, as they do for JuiceFS.
func TestServerAwayFindsTheStoreInTheVolumesSettings(t *testing.T) {
	var asked atomic.Value
	answer := func(w http.ResponseWriter, r *http.Request) {
		asked.Store(r.Host + r.URL.String() + r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusForbidden) // no access is an answer
	}
	plain, private := httptest.NewServer(http.HandlerFunc(answer)), httptest.NewTLSServer(http.HandlerFunc(answer))
	defer plain.Close()
	defer private.Close()
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	cut, err := net.Listen("tcp", "127.0.0.1:0") // a relay whose far end is gone
	if err != nil {
		t.Fatal(err)
	}
	defer cut.Close()
	go func() {
		for {
			c, err := cut.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	moved := httptest.NewServer(http.RedirectHandler("http://"+silent.Addr().String()+"/", http.StatusTemporaryRedirect))
	defer moved.Close()
	refuses := httptest.NewUnstartedServer(http.HandlerFunc(answer)) // ends the TLS talk with an alert
	refuses.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return nil, errors.New("no") }}
	refuses.Config.ErrorLog = log.New(io.Discard, "", 0)
	refuses.StartTLS()
	defer refuses.Close()
	host := func(l net.Listener) string { return l.Addr().String() }
	for name, tc := range map[string]struct {
		storage, bucket, override string
		away                      bool
	}{
		"answers":                          {"minio", plain.URL + "/zpool", "", false},
		"answers, address without http":    {"minio", host(plain.Listener) + "/zpool", "", false},
		"a certificate nobody here knows":  {"s3", private.URL + "/zpool", "", false},
		"https asked of a plain server":    {"s3", "https://" + host(plain.Listener) + "/zpool", "", false},
		"refuses the TLS talk":             {"s3", refuses.URL + "/zpool", "", false},
		"sends to a silent server":         {"minio", moved.URL + "/zpool", "", false},
		"a store without a web address":    {"ceph", host(silent), "", false},
		"silent":                           {"minio", "http://" + host(silent) + "/zpool", "", true},
		"silent, address without http":     {"minio", host(silent) + "/zpool", "", true},
		"silent, https":                    {"s3", "https://" + host(silent) + "/zpool", "", true},
		"a relay without its far end":      {"minio", "http://" + host(cut) + "/zpool", "", true},
		"a name that does not resolve":     {"minio", "http://store.invalid:9000/zpool", "", true},
		"a folder is no server":            {"file", "/var/jfs/", "", false},
		"only a bucket's name":             {"s3", "films", "", false},
		"the override counts, and is dead": {"minio", plain.URL + "/zpool", host(silent) + "/zpool", true},
		"the override counts, and answers": {"minio", "http://" + host(silent) + "/zpool", host(plain.Listener) + "/zpool", false},
	} {
		t.Run(name, func(t *testing.T) {
			asked.Store("")
			redis := volumeRedis(t, "+PONG", func() string {
				return fmt.Sprintf(`{"Name":"v","Storage":%q,"Bucket":%q,"AccessKey":"key-id","SecretKey":"key-secret"}`, tc.storage, tc.bucket)
			})
			m := New(Config{RedisURL: redis, StoreOverride: tc.override})
			if got := m.ServerAway(500 * time.Millisecond); got != tc.away {
				t.Fatalf("away=%v, asked %q", got, asked.Load())
			}
			if text := asked.Load().(string); strings.Contains(text, "key") {
				t.Fatalf("a login in the question: %s", text)
			}
		})
	}
}

// A login in the address stays out of the question.
func TestStoreAddressHoldsNoLogin(t *testing.T) {
	if got := storeBase("minio", "http://id:secret@nas:9000/zpool?token=x"); got != "http://nas:9000" {
		t.Fatal(got)
	}
}

// The metadata server was away at the start. The address is read when it is back,
// and it stays known when it goes away again.
func TestTheStoresAddressIsLearnedLater(t *testing.T) {
	store, err := net.Listen("tcp", "127.0.0.1:0") // silent
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	loads := 0
	settings := "not yet"
	m := New(Config{RedisURL: volumeRedis(t, "+PONG", func() string { loads++; return settings })})
	if m.ServerAway(200 * time.Millisecond) {
		t.Fatal("nobody knows the store's address, so nobody can say that it is away")
	}
	settings = `{"Storage":"minio","Bucket":"http://` + store.Addr().String() + `/v"}`
	for range 3 {
		if !m.checkRedis(context.Background()).Healthy {
			t.Fatal("the metadata server answers")
		}
	}
	if got, _ := m.store.Load().(string); got != "http://"+store.Addr().String() || loads != 2 {
		t.Fatalf("address %q after %d questions", got, loads)
	}
	if !m.ServerAway(200 * time.Millisecond) {
		t.Fatal("the store is silent")
	}
}
