package nfs

import (
	"fmt"
	"maps"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// lateRename sends another client's late, older rename of name, and waits until
// it has lowered the mirror row to size.
func (p *peerApp) lateRename(t *testing.T, name string, size int64) metadata.MirrorToken {
	t.Helper()
	info, err := os.Stat(p.volume(name))
	if err != nil {
		t.Fatal(err)
	}
	// An event for a file that a call of our app still holds is dropped, so it is
	// sent again until it has worked.
	var sent time.Time
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(time.Millisecond) {
		if time.Since(sent) > time.Second {
			sent = time.Now()
			p.redis.teammate(metadata.MetadataEvent{Op: "rename", Path: name[1:], OldPath: name[1:] + ".tmp",
				Size: size, Mtime: info.ModTime().Unix(), Inode: inodeOf(info)})
		}
		if row := p.store.LookupByPath(name[1:]); row != nil && row.Size == size {
			return row.Version
		}
		if time.Now().After(end) {
			t.Fatal("the event did not lower the mirror row")
		}
	}
}

// Our app adds to a file right after its upload: the mirror row still has a
// local inode, and the mark is of that. The row then gets the volume's inode.
// It is the same file, so the mark still hides a late, smaller row.
func TestMarkOutlivesTheRowsLocalInode(t *testing.T) {
	p := startPeerApp(t)
	defer p.stop()
	c := p.dial()
	const name = "/fresh.mov"
	body := patternedPayload(150000, 5)
	c.create(t, name, body)
	p.uploaded(name)
	if row := p.store.LookupByPath(name[1:]); !syntheticInode(row.Inode) {
		t.Fatalf("the row has inode %d before a feed ran", row.Inode)
	}
	if err := c.append(name, int64(len(body)), oneLine); err != nil {
		t.Fatal(err)
	}
	want := int64(len(body) + len(oneLine))
	(&oldHandleCase{T: t, p: p, c: c, name: name}).fed(name)
	p.lateRename(t, name, int64(len(body)))
	if n := c.sizeOf(name); n != want {
		t.Errorf("the size stepped back to %d, want %d", n, want)
	}
}

// A feed's answer about our file is on its way; our app adds a line; a late
// event lowers the row to the size of that answer; then the answer lands. It
// has the row's size, so it is let in, but it is older than our write.
func TestLateAnswerAfterALateEventKeepsTheMark(t *testing.T) {
	for _, feed := range []string{"attribute push", "folder"} {
		t.Run(feed, func(t *testing.T) {
			// The answer must reach the Store, not wait for another reason: it
			// comes soon after a change that the push has shown.
			t.Setenv("JM_PEER_REFRESH_INTERVAL", "0")
			p := startPeerApp(t)
			defer p.stop()
			p.redis.mu.Lock()
			p.redis.noEcho = true // an echo that lands with the answer makes the feed drop it
			p.redis.mu.Unlock()
			c := p.dial()
			const name = "/grow.mov"
			x := &oldHandleCase{T: t, p: p, c: c, name: name}
			body := x.uploadedFile()
			if err := c.append(name, int64(len(body)), oneLine); err != nil {
				t.Fatal(err)
			}
			old := int64(len(body) + len(oneLine))
			x.fed(name)
			info, err := os.Stat(p.volume(name))
			if err != nil {
				t.Fatal(err)
			}
			// The feed has something to report about the file; its answer waits.
			at := info.ModTime().Add(time.Millisecond)
			if err := os.Chtimes(p.volume(name), at, at); err != nil {
				t.Fatal(err)
			}
			held, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			p.redis.mu.Lock()
			p.redis.late = func(cmd, keys string) {
				if cmd == "MGET" && strings.Contains(keys, fmt.Sprintf("i%d ", inodeOf(info))) {
					once.Do(func() { close(held); <-release })
				}
			}
			p.redis.mu.Unlock()
			if feed == "attribute push" {
				p.redis.changed("i", name)
			} else {
				p.redis.changed("d", "/")
			}
			select {
			case <-held:
			case <-time.After(20 * time.Second):
				t.Fatal("the feed did not read the file")
			}
			if err := c.append(name, old, oneLine); err != nil {
				t.Fatal(err)
			}
			want := old + int64(len(oneLine))
			lowered := p.lateRename(t, name, old)
			if n := c.sizeOf(name); n != want {
				t.Fatalf("before the answer: %d, want %d", n, want)
			}
			// From here on Redis has our line. What still says the old size is
			// the held answer, and it must not count as newer than our write.
			var reports atomic.Int32
			h := p.srv.Handler()
			p.store.SetOnFreshSize(func(path string, size int64, proven bool) bool {
				if path == name[1:] {
					if proven && size == old {
						t.Errorf("the held answer counts as newer than our write")
					}
					reports.Add(1)
				}
				return h.onFreshSize(path, size, proven)
			})
			close(release)
			// The size is right when the answer lands, and all the time until the
			// row is right too: the file is read again, without a new event.
			landed := false
			for end := time.Now().Add(20 * time.Second); ; time.Sleep(time.Millisecond) {
				row := p.store.LookupByPath(name[1:])
				landed = landed || row.Version != lowered
				if n := c.sizeOf(name); n != want {
					t.Fatalf("the size stepped back to %d, want %d (the answer has landed: %v)", n, want, landed)
				}
				if row.Size == want && reports.Load() > 0 {
					return
				}
				if time.Now().After(end) {
					t.Fatalf("the row still has %d bytes (the answer has landed: %v, reports: %d)", row.Size, landed, reports.Load())
				}
			}
		})
	}
}

// A local inode that no file of the volume is known for counts for any row:
// the row can get its real inode, or another temporary one.
func TestMarkOfAnUnknownLocalInode(t *testing.T) {
	const temporary = 1<<63 | 77
	h := &JuiceMountHandler{store: &metadata.Store{}, writeSizes: map[string]int64{}}
	h.setInPlaceSize("f.mov", 1500014, temporary)
	row := &metadata.Entry{Inode: 42, Size: 1500000}
	if got := h.markedSize("f.mov", row); got != 1500014 {
		t.Errorf("the row got its real inode: shows %d, want 1500014", got)
	}
	h.store.NoteFileInode("f.mov", temporary, 42)
	if got := h.markedSize("f.mov", row); got != 1500014 {
		t.Errorf("the inode is known: shows %d, want 1500014", got)
	}
	if got := h.markedSize("f.mov", &metadata.Entry{Inode: 43, Size: 700}); got != 700 {
		t.Errorf("another file at the name shows %d, want 700", got)
	}
}

// A folder renamed over another one takes its own marks along and none of the
// files it replaced.
func TestFolderRenameDropsTheMarksItReplaces(t *testing.T) {
	h := &JuiceMountHandler{store: &metadata.Store{}, writeSizes: map[string]int64{}}
	h.trackWriteSize("e/gone.mov", 1500000)
	h.setInPlaceSize("e/f.mov", 100, 42)
	h.setInPlaceSize("e2/f.mov", 20, 2)
	h.trackWriteSize("d/f.mov", 5000) // a save in the spool: no inode
	h.setInPlaceSize("d/sub/x.mov", 40, 4)
	h.moveWriteSize("d", "e", true)
	if want := map[string]int64{"e/f.mov": 5000, "e2/f.mov": 20, "e/sub/x.mov": 40}; !maps.Equal(h.writeSizes, want) {
		t.Errorf("sizes %v, want %v", h.writeSizes, want)
	}
	if want := map[string]uint64{"e2/f.mov": 2, "e/sub/x.mov": 4}; !maps.Equal(h.writeSizeIno, want) {
		t.Errorf("inodes %v, want %v", h.writeSizeIno, want)
	}
}
