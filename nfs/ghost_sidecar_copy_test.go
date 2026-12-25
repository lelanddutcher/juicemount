package nfs

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"

	"github.com/lelanddutcher/juicemount/metadata"
)

// A Finder copy of files with tags, while the feed reads the folder again and
// again and its answers arrive late: each is older than what this Mac has done
// since. No call may be told that a file is stale or not there, and no row of a
// "._" file may go.
//
// JM_COPY="1500 1000" copies 1,500 files under at least 1,000 folder reads.
func TestCopyWithTagsUnderFolderRefreshes(t *testing.T) {
	files, reads, folders := 120, 40, 10
	if v := os.Getenv("JM_COPY"); v != "" {
		if _, err := fmt.Sscan(v, &files, &reads); err != nil {
			t.Fatal(err)
		}
		folders = 40 // each is read about once a second
	}
	p := startPeerApp(t)
	defer p.stop()
	folder := map[string]string{} // Redis key -> name
	for i := range folders {
		name := fmt.Sprintf("d%02d", i)
		if err := os.Mkdir(p.volume("/"+name), 0o755); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Stat(p.volume("/" + name))
		if err != nil {
			t.Fatal(err)
		}
		folder[fmt.Sprintf("d%d ", inodeOf(fi))] = name
	}
	p.redis.changed("d", "/")
	if !pollUntil(t, 20*time.Second, func() bool { kids, _ := p.store.ListChildren("."); return len(kids) == folders }) {
		t.Fatal("setup: the folders are not listed")
	}
	var listings, judged atomic.Int64
	p.redis.mu.Lock()
	p.redis.late = func(cmd, key string) {
		dir := folder[key]
		if cmd != "HGETALL" || dir == "" || p.rc.RecentlyDegraded(time.Minute) {
			return // no row is judged then
		}
		listings.Add(1)
		kids, _ := p.store.ListChildren(dir)
		for _, e := range kids {
			if metadata.AppleDouble(e.Name) {
				if _, err := os.Lstat(p.volume("/" + e.Path)); err != nil {
					judged.Add(1) // listed here, and not on the volume
				}
			}
		}
		time.Sleep(time.Duration(rand.IntN(60)) * time.Millisecond)
	}
	p.redis.mu.Unlock()

	stop := make(chan struct{})
	var feed sync.WaitGroup
	feed.Add(1)
	go func() {
		defer feed.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				for _, dir := range folder {
					p.rc.RereadFolder(dir) // without the wait that joins events
				}
			}
		}
	}()

	var stale, notFound, other atomic.Int64
	note := func(what string, err error) {
		if err == nil {
			return
		}
		switch s := err.Error(); {
		case strings.Contains(s, "STALE") || strings.Contains(s, "status 70"):
			stale.Add(1)
		case os.IsNotExist(err) || strings.Contains(s, "status 2"):
			notFound.Add(1)
		default:
			other.Add(1)
		}
		t.Logf("%s: %v", what, err)
	}
	handles := make([][]byte, files)
	sidecar := func(i int) string { return fmt.Sprintf("/d%02d/._f%04d.mov", i%folders, i) }
	body := func(i int) []byte { return patternedPayload(4096, byte(i)) }
	var copies sync.WaitGroup
	const workers = 16
	for w := range workers {
		copies.Add(1)
		go func() {
			defer copies.Done()
			c := p.dial()
			for i := w; i < files; i += workers {
				for _, name := range []string{fmt.Sprintf("/d%02d/f%04d.mov", i%folders, i), sidecar(i)} {
					var fh []byte
					note("CREATE "+name, again(func() (err error) { fh, err = c.v.Create(name, 0o644); return err }))
					if status, err := c.writeAt(fh, 0, body(i)); err != nil || status != 0 {
						note("WRITE "+name, fmt.Errorf("status %d, %v", status, err))
					}
					note("SETATTR "+name, c.setAttr(fh, nfsc.Sattr3{Mode: nfsc.SetMode{SetIt: true, Mode: 0o600}}))
					note("GETATTR "+name, again(func() error { _, err := c.v.GetAttr(fh); return err }))
					note("LOOKUP "+name, again(func() error { _, _, err := c.v.Lookup(name); return err }))
					got, err := c.readAt(fh, 0, 4096)
					if note("READ "+name, err); err == nil && !bytes.Equal(got, body(i)) {
						note("READ "+name, fmt.Errorf("other bytes"))
					}
					handles[i] = fh // of the "._" file
				}
			}
		}()
	}
	copies.Wait()
	var names []string
	for i := range files {
		names = append(names, sidecar(i))
	}
	p.uploaded(names...)
	for end := time.Now().Add(2 * time.Minute); listings.Load() < int64(reads) && time.Now().Before(end); {
		time.Sleep(20 * time.Millisecond)
	}
	close(stop)
	feed.Wait()
	// The full scan judges them all once more. One that a last folder read
	// overtakes does not count.
	mark := time.Now()
	if !pollUntil(t, time.Minute, func() bool { _ = p.rc.SyncOnce(); return p.rc.LastSyncTime().After(mark) }) {
		t.Error("no full scan ended")
	}
	c, gone := p.dial(), 0
	for i, name := range names {
		note("GETATTR after "+name, again(func() error { _, err := c.v.GetAttr(handles[i]); return err }))
		if p.store.LookupByPath(name[1:]) == nil {
			gone++
		}
	}
	t.Logf("COPY files=%d folder_reads=%d sidecar_rows_judged=%d | stale=%d not_found=%d other=%d rows_gone=%d",
		files, listings.Load(), judged.Load(), stale.Load(), notFound.Load(), other.Load(), gone)
	if stale.Load()+notFound.Load()+other.Load() != 0 || gone != 0 {
		t.Error("see the COPY line")
	}
	if judged.Load() == 0 || listings.Load() < int64(reads) {
		t.Error("the run judged too little")
	}
}
