package nfs

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

// eventBus is a Redis with an empty database that passes messages on.
type eventBus struct {
	mu   sync.Mutex
	subs map[net.Conn]bool
}

func newEventBus(t *testing.T) (b *eventBus, url string) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	b = &eventBus{subs: map[net.Conn]bool{}}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go b.serve(c)
		}
	}()
	return b, "redis://" + ln.Addr().String() + "/1"
}

// heard reports that somebody listens. A message before that is lost, as in Redis.
func (b *eventBus) heard() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.subs) > 0
}

func (b *eventBus) serve(c net.Conn) {
	defer func() {
		b.mu.Lock()
		delete(b.subs, c)
		b.mu.Unlock()
		_ = c.Close()
	}()
	bulk := func(s string) string { return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s) }
	for r := bufio.NewReader(c); ; {
		args, err := readRESPArray(r)
		if err != nil {
			return
		}
		b.mu.Lock()
		switch strings.ToUpper(args[0]) {
		case "SUBSCRIBE":
			b.subs[c] = true
			_, err = io.WriteString(c, "*3\r\n"+bulk("subscribe")+bulk(args[1])+":1\r\n")
		case "PUBLISH":
			for s := range b.subs {
				_, _ = io.WriteString(s, "*3\r\n"+bulk("message")+bulk(args[1])+bulk(args[2]))
			}
			_, err = io.WriteString(c, ":1\r\n")
		case "PING", "SELECT", "CLIENT":
			_, err = io.WriteString(c, "+OK\r\n")
		default:
			_, err = io.WriteString(c, "-ERR not in this test\r\n")
		}
		b.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// Two Macs. A has files open that are not uploaded yet. B saves: a new file,
// renamed over the name. Then A writes on through its handles. Both apps have
// just started, so they give their new files the same temporary numbers if they
// count them, and B's numbers reach A with the rename.
func TestAWriteDoesNotLandInAnotherMacsFile(t *testing.T) {
	t.Setenv("JM_METADATA_KEYSPACE_PUSH", "0") // the events alone
	forceLinkClass(t, netprofile.ClassFast)
	bus, url := newEventBus(t)
	root := t.TempDir()
	app := func(folder string) (*juiceFS, *metadata.RedisClient) {
		if err := os.Mkdir(filepath.Join(root, folder), 0o755); err != nil {
			t.Fatal(err)
		}
		jfs, _, _ := newSpoolTestFSOn(t, root)
		rc, err := metadata.NewRedisClientDeferred(url, jfs.handler.store)
		if err != nil {
			t.Fatal(err)
		}
		rc.SetBackendQualified(true)
		jfs.handler.SetRedisClient(rc)
		t.Cleanup(rc.Stop)
		return jfs, rc
	}
	a, rcA := app("a")
	b, _ := app("b")
	for _, fs := range []*juiceFS{a, b} {
		for i, folder := range []string{"a", "b"} {
			if err := fs.handler.store.Insert(metadata.MakeEntry(folder, true, 0, time.Now(), uint64(100+i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	rcA.Start()
	untilTrue(t, "A listens", bus.heard)

	const files = 5
	take := func(i int) string { return fmt.Sprintf("a/take-%d.mov", i) }
	cut := func(i int) string { return fmt.Sprintf("b/cut-%d.prproj", i) }
	var handles [files][]byte
	for i := range files {
		f, err := a.Create(take(i))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		handles[i] = a.handler.ToHandle(a, strings.Split(take(i), "/"))
	}
	save := func(name string) {
		t.Helper()
		f, err := b.Create(name + ".tmp")
		if err == nil {
			_, err = f.Write([]byte("bytes of B"))
		}
		if err == nil {
			err = f.Close()
		}
		if err == nil {
			err = b.Rename(name+".tmp", name)
		}
		if err != nil {
			t.Fatal(err)
		}
		// What B's upload brings to the volume.
		if err := os.WriteFile(filepath.Join(root, name), []byte("bytes of B"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for i := range files {
		save(cut(i))
	}
	for i := range files { // A hears of every save; nothing is timed here
		for end := time.Now().Add(60 * time.Second); a.handler.store.LookupByPath(cut(i)) == nil; time.Sleep(20 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("A never heard of %s", cut(i))
			}
		}
		// Then A reads the folder, which has B's upload.
		fi, err := os.Lstat(filepath.Join(root, cut(i)))
		if err == nil {
			err = a.handler.store.Insert(metadata.MakeEntry(cut(i), false, fi.Size(), fi.ModTime(), uint64(200+i)))
		}
		if err != nil {
			t.Fatal(err)
		}
	}

	for i, h := range handles {
		fs, parts, err := a.handler.FromHandle(h)
		if err != nil {
			t.Errorf("the handle of %s: %v", take(i), err)
			continue
		}
		f, err := fs.OpenFile(fs.Join(parts...), os.O_RDWR, 0o644)
		if err == nil {
			_, err = f.(io.WriterAt).WriteAt([]byte("AAAA"), 0)
			err = errors.Join(err, f.Close())
		}
		if err != nil {
			t.Errorf("A's write to %s through %s: %v", take(i), fs.Join(parts...), err)
		}
	}
	for i := range files {
		if got, err := os.ReadFile(filepath.Join(root, cut(i))); err != nil || string(got) != "bytes of B" {
			t.Errorf("B's %s holds %q, %v", cut(i), got, err)
		}
		f, err := a.Open(take(i))
		if err != nil {
			t.Errorf("A's %s: %v", take(i), err)
			continue
		}
		got := make([]byte, 64)
		if n, err := f.ReadAt(got, 0); (err != nil && err != io.EOF) || string(got[:n]) != "AAAA" {
			t.Errorf("A's %s holds %q, %v", take(i), got[:n], err)
		}
		_ = f.Close()
	}
}
