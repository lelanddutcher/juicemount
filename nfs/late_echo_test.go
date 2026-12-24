package nfs

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
)

// echoServer speaks enough of the Redis protocol for PUBLISH and SUBSCRIBE. It
// keeps what the app publishes until the test delivers it, as a busy Redis
// link or a busy Mac does.
type echoServer struct {
	l    net.Listener
	mu   sync.Mutex
	subs []net.Conn
	held []string
}

func startEchoServer(t *testing.T) *echoServer {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &echoServer{l: l}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go s.serve(c)
		}
	}()
	return s
}

func (s *echoServer) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	number := func() int {
		line, err := r.ReadString('\n')
		if err != nil || len(line) < 3 {
			return -1
		}
		n, _ := strconv.Atoi(strings.TrimSpace(line[1:]))
		return n
	}
	for {
		var args []string
		for n := number(); n > 0; n-- {
			b := make([]byte, max(number(), 0)+2)
			if _, err := io.ReadFull(r, b); err != nil {
				return
			}
			args = append(args, string(b[:len(b)-2]))
		}
		if len(args) == 0 {
			return
		}
		answer := "-ERR not here\r\n"
		s.mu.Lock()
		switch strings.ToLower(args[0]) {
		case "ping":
			answer = "+PONG\r\n"
		case "publish":
			s.held, answer = append(s.held, args[2]), ":1\r\n"
		case "subscribe":
			answer = fmt.Sprintf("*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:1\r\n", len(args[1]), args[1])
			if args[1] == metadata.SubscribeChannel {
				s.subs = append(s.subs, c)
			}
		}
		_, _ = io.WriteString(c, answer)
		s.mu.Unlock()
	}
}

// deliver sends the held event with this operation to the app and gives it
// time to take it.
func (s *echoServer) deliver(t *testing.T, op string) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		s.mu.Lock()
		for i, m := range s.held {
			var evt metadata.MetadataEvent
			if json.Unmarshal([]byte(m), &evt) == nil && evt.Op == op && len(s.subs) > 0 {
				s.held = append(s.held[:i], s.held[i+1:]...)
				for _, c := range s.subs {
					fmt.Fprintf(c, "*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(metadata.SubscribeChannel), metadata.SubscribeChannel, len(m), m)
				}
				s.mu.Unlock()
				time.Sleep(200 * time.Millisecond)
				return
			}
		}
		s.mu.Unlock()
	}
	t.Fatalf("no %q event was published", op)
}

// saveAgain saves as macOS does over a name that it can find: it empties the
// file and writes it. A name that it cannot find becomes a new file.
func (c *macClient) saveAgain(name string, body []byte) bool {
	st, fh := c.lookup(name)
	if st != stOK {
		return c.save(name, body)
	}
	st, _ = c.call("SETATTR size=0 "+name, &struct {
		rpc.Header
		FH                                 []byte
		Mode, UID, GID, SetSize            uint32
		Size                               uint64
		Atime, Mtime, OnlyIfTheCtimeIsThis uint32
	}{hdr(nfsc.NFSProc3SetAttr), fh, 0, 0, 0, 1, 0, 0, 0, 0})
	return st == stOK && c.write(fh, body) == stOK
}

// Redis sends each of the app's own changes back to it, sometimes late. The
// name can hold a newer save by then, which the old change must not touch.
func TestLateEchoLeavesTheNewerSave(t *testing.T) {
	old, body := patternedPayload(500, 2), patternedPayload(20<<10, 3)
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, a *timeoutApp, c *macClient, s *echoServer) bool
	}{
		{"delete, while the new save waits for its upload", func(t *testing.T, a *timeoutApp, c *macClient, s *echoServer) bool {
			ok := c.save("/x", old) && a.uploaded(20*time.Second) == 0 && c.remove("/x") == stOK && c.save("/x", body)
			s.deliver(t, "delete")
			return ok
		}},
		{"rename, while a new save waits at the old name", func(t *testing.T, a *timeoutApp, c *macClient, s *echoServer) bool {
			ok := c.save("/x", old) && c.rename("/x", "/x.old") && c.save("/x", body)
			s.deliver(t, "rename")
			return ok
		}},
		{"delete, after the upload of the new save and before the next one", func(t *testing.T, a *timeoutApp, c *macClient, s *echoServer) bool {
			ok := c.save("/x", old) && a.uploaded(20*time.Second) == 0 && c.remove("/x") == stOK && c.save("/x", old) && a.uploaded(20*time.Second) == 0
			s.deliver(t, "delete")
			return ok && c.saveAgain("/x", body)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, c, s := startEchoApp(t, "1")
			if !tc.run(t, a, c, s) {
				t.Fatal(c.log)
			}
			a.holds(c, "at once", "/x", body, false)
			if n := a.uploaded(10 * time.Second); n != 0 {
				t.Errorf("%d uploads are stuck", n)
			}
			a.holds(c, "after the upload", "/x", body, true)
			if copies, _ := filepath.Glob(filepath.Join(a.dir, "nas/*conflict*")); len(copies) != 0 {
				t.Errorf("conflict copies of our own save: %v", copies)
			}
		})
	}
}

// The echo of a rename must not bring back a name that was deleted since.
func TestLateEchoBringsNoNameBack(t *testing.T) {
	_, c, s := startEchoApp(t, "1")
	if !c.save("/x.tmp", patternedPayload(500, 2)) || !c.rename("/x.tmp", "/x") || c.remove("/x") != stOK {
		t.Fatal(c.log)
	}
	s.deliver(t, "rename")
	if st, _ := c.lookup("/x"); st != stNoEnt {
		t.Errorf("LOOKUP of the deleted file: %d", st)
	}
}

// Each client knows its own events only: also two of the same kind, in one
// process, with the same start. With one id for all, no client would take what
// another one did.
func TestEventsOfAnotherClientApply(t *testing.T) {
	s := startEchoServer(t)
	url := "redis://" + s.l.Addr().String()
	var stores []*metadata.Store
	var clients []*metadata.RedisClient
	for _, connect := range []func(string, *metadata.Store) (*metadata.RedisClient, error){
		metadata.NewRedisClient, metadata.NewRedisClient, metadata.NewRedisClientDeferred, metadata.NewRedisClientDeferred,
	} {
		store, err := metadata.Open(filepath.Join(t.TempDir(), "meta.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		rc, err := connect(url, store)
		if err != nil {
			t.Fatal(err)
		}
		rc.Start()
		defer rc.Stop()
		stores, clients = append(stores, store), append(clients, rc)
	}
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		s.mu.Lock()
		n := len(s.subs)
		s.mu.Unlock()
		if n == len(clients) {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("%d of %d clients listen", n, len(clients))
		}
	}
	for from, rc := range clients {
		for _, store := range stores {
			if err := store.Insert(metadata.MakeEntry("x", false, 5, time.Now(), 9)); err != nil {
				t.Fatal(err)
			}
		}
		// The sender publishes after its own row changed. Here its row stays, to show that it takes nothing.
		if err := rc.PublishEvent(t.Context(), metadata.MetadataEvent{Op: "delete", Path: "x"}); err != nil {
			t.Fatal(err)
		}
		s.deliver(t, "delete")
		for to, store := range stores {
			for end := time.Now().Add(5 * time.Second); to != from && store.LookupByPath("x") != nil && time.Now().Before(end); {
				time.Sleep(5 * time.Millisecond)
			}
			if stays := store.LookupByPath("x") != nil; stays != (to == from) {
				t.Errorf("client %d deleted x: it stays at client %d: %v", from, to, stays)
			}
		}
	}
}

// startEchoApp starts the app over a stand-in for Redis. An unwritten save is
// uploaded after idle seconds.
func startEchoApp(t *testing.T, idle string) (*timeoutApp, *macClient, *echoServer) {
	t.Helper()
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", idle)
	t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "60000") // see startQuietApp
	a, s := startTimeoutApp(t, t.TempDir()), startEchoServer(t)
	rc, err := metadata.NewRedisClientDeferred("redis://"+s.l.Addr().String(), a.store)
	if err != nil {
		t.Fatal(err)
	}
	a.srv.Handler().SetRedisClient(rc)
	rc.SetSpoolGuard(a.spool.HasPending)
	rc.Start()
	// It says what the file at a name is: a save over a file asks (fresh_look.go).
	truthfulRedis(t, &juiceFS{handler: a.srv.Handler()}, filepath.Join(a.dir, "nas"), true)
	t.Cleanup(func() { rc.Stop(); a.stop() })
	return a, a.dial(), s
}
