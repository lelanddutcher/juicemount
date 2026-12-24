//go:build !noredis

/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package meta

import (
	"bytes"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmlink"
)

// Tests for patch 0051 (jm_link.go). They need JM_WATCH_BATCH_TEST_REDIS_URL, as
// redis_watch_batch_test.go does.

// deadLink stands between the client and Redis. When it is armed, the next command
// EXEC is the last that anybody hears of: it reaches Redis and the answer is lost, or
// it is lost itself. A connection says nothing about it, as on a dead link.
type deadLink struct {
	addr  string
	armed atomic.Bool
	takes bool // Redis gets the EXEC
	late  bool // it gets it when the link is back
	dead  atomic.Bool
}

func newDeadLink(t *testing.T, redis string, takes bool) *deadLink {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	d := &deadLink{addr: l.Addr().String(), takes: takes}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go d.serve(c, redis)
		}
	}()
	return d
}

func (d *deadLink) serve(c net.Conn, redis string) {
	defer c.Close()
	r, err := net.Dial("tcp", redis)
	if err != nil {
		return
	}
	defer r.Close()
	go func() { // the answers
		buf := make([]byte, 64<<10)
		for {
			n, err := r.Read(buf)
			if err != nil {
				_ = c.Close()
				return
			}
			if !d.dead.Load() {
				_, _ = c.Write(buf[:n])
			}
		}
	}()
	buf := make([]byte, 64<<10)
	for {
		n, err := c.Read(buf)
		if err != nil {
			return
		}
		last := d.armed.Load() && bytes.Contains(bytes.ToLower(buf[:n]), []byte("\r\nexec\r\n")) && !d.dead.Swap(true)
		for d.late && d.dead.Load() {
			time.Sleep(10 * time.Millisecond)
		}
		if last && d.takes || !d.dead.Load() {
			_, _ = r.Write(buf[:n])
		}
		if last && d.takes {
			time.Sleep(50 * time.Millisecond) // Redis does it before anything else happens
		}
	}
}

func (d *deadLink) back() { d.armed.Store(false); d.dead.Store(false) }

// linkedMeta is a new volume behind a link, with two files in the root.
func linkedMeta(t *testing.T, takes bool) (m *redisMeta, d *deadLink, sayGone func(bool)) {
	t.Helper()
	u, err := url.Parse(watchBatchURL(t))
	if err != nil {
		t.Fatal(err)
	}
	d = newDeadLink(t, u.Host, takes)
	file := filepath.Join(t.TempDir(), "server-gone")
	jmlink.Prepare(file)
	stop := jmlink.Start()
	store, err := newRedisMeta("redis", d.addr+u.Path, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	m = store.(*redisMeta)
	t.Cleanup(func() { _ = m.Shutdown(); stop() })
	if err := m.rdb.FlushDB(Background()).Err(); err != nil {
		t.Fatal(err)
	}
	if err := m.Init(&Format{Name: "link", UUID: "link-test", BlockSize: 4096}, true); err != nil {
		t.Fatal(err)
	}
	return m, d, func(gone bool) {
		if gone {
			if err := os.WriteFile(file, nil, 0o600); err != nil {
				t.Error(err)
			}
		} else {
			_ = os.Remove(file)
		}
	}
}

func mknod(t *testing.T, m *redisMeta, ino Ino, name string) {
	t.Helper()
	attr := &Attr{Typ: TypeFile, Mode: 0644, Nlink: 1, Parent: RootInode, Full: true}
	if st := m.doMknod(Background(), RootInode, name, TypeFile, 0644, 022, "", &ino, attr); st != 0 {
		t.Fatalf("mknod: %v", st)
	}
}

func (m *redisMeta) has(t *testing.T, name string) bool {
	t.Helper()
	switch st := m.doLookup(Background(), RootInode, name, new(Ino), new(Attr)); st {
	case 0:
		return true
	case syscall.ENOENT:
		return false
	default:
		t.Fatalf("look at %s: %v", name, st)
		return false
	}
}

// A rename that is on its way ends when the app says that the server is gone, and the
// error says nothing about the outcome. It is sent once: nothing happens later that
// had not happened then.
func TestJMCallEndsWhenTheServerIsGone(t *testing.T) {
	for _, tc := range []struct {
		name  string
		takes bool
	}{{"the server did it", true}, {"the server never got it", false}} {
		t.Run(tc.name, func(t *testing.T) {
			m, d, sayGone := linkedMeta(t, tc.takes)
			mknod(t, m, 1000, "save.tmp")
			d.armed.Store(true)
			ended := make(chan syscall.Errno, 1)
			go func() {
				ended <- m.Rename(Background(), RootInode, "save.tmp", RootInode, "save", 0, new(Ino), new(Attr))
			}()
			select {
			case st := <-ended:
				t.Fatalf("the rename ended before anybody said that the server is gone: %v", st)
			case <-time.After(2500 * time.Millisecond): // longer than the last bytes count
			}
			sayGone(true)
			said := time.Now()
			select {
			case st := <-ended:
				if st != syscall.EIO {
					t.Errorf("the rename ended with %v", st)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the rename still waits")
			}
			if took := time.Since(said); took > time.Second {
				t.Errorf("it ended %v after the app said it", took)
			}
			if st := m.doLookup(Background(), RootInode, "save", new(Ino), new(Attr)); st != syscall.EIO {
				t.Errorf("a new call: %v", st)
			}
			// It holds a lock that every new file needs, so it may not wait either.
			var id uint64
			if st := m.NewSlice(Background(), &id); st != syscall.EIO || time.Since(said) > 2*time.Second {
				t.Errorf("the number of a new slice after %v: %v", time.Since(said), st)
			}
			d.back()
			sayGone(false)
			for range 5 {
				if m.has(t, "save") != tc.takes || m.has(t, "save.tmp") == tc.takes {
					t.Fatalf("after the link is back: save %v, save.tmp %v", m.has(t, "save"), m.has(t, "save.tmp"))
				}
				time.Sleep(100 * time.Millisecond)
			}
			if st := m.NewSlice(Background(), &id); st != 0 {
				t.Errorf("the number of a new slice when the link is back: %v", st)
			}
		})
	}
}

// A commit of a big file waits for the link and is not lost.
func TestJMCommitOfABigFileWaits(t *testing.T) {
	m, d, sayGone := linkedMeta(t, false)
	d.late = true
	mknod(t, m, 1000, "big")
	d.armed.Store(true)
	ended := make(chan syscall.Errno, 1)
	go func() {
		ended <- m.Write(JMWaitsForLink(Background()), 1000, 0, 0, Slice{Id: 7, Size: 5, Len: 5}, time.Now())
	}()
	time.Sleep(2500 * time.Millisecond)
	sayGone(true)
	select {
	case st := <-ended:
		t.Fatalf("the commit ended: %v", st)
	case <-time.After(1500 * time.Millisecond):
	}
	if !jmlink.Down() {
		t.Fatal("nothing ended at all")
	}
	d.back()
	sayGone(false)
	select {
	case st := <-ended:
		if st != 0 {
			t.Fatalf("the commit: %v", st)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the commit never came back")
	}
}
