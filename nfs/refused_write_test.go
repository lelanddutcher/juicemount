package nfs

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
)

func (c *macClient) write(fh, body []byte) uint32 {
	st, _ := c.call("WRITE", &struct {
		rpc.Header
		FH            []byte
		Offset        uint64
		Count, Stable uint32
		Data          []byte
	}{hdr(nfsc.NFSProc3Write), fh, 0, uint32(len(body)), 0, body})
	return st
}

// Finder makes the file first and writes it later. A WRITE that finds the row
// of its file changed since it was sent has written nothing yet. An I/O error
// then leaves an empty file that is uploaded as the finished copy, so the
// WRITE must be sent again.
func TestWriteOutlivesAChangedRow(t *testing.T) {
	body := patternedPayload(20<<10, 3)
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, a *timeoutApp, s *echoServer)
	}{
		{"the late echo of an earlier delete", func(t *testing.T, a *timeoutApp, s *echoServer) { s.deliver(t, "delete") }},
		{"a feed row with the inode of the volume", func(t *testing.T, a *timeoutApp, _ *echoServer) {
			if err := a.store.Insert(metadata.MakeEntry("x", false, 0, time.Now(), 4711)); err != nil {
				t.Fatal(err)
			}
		}},
		{"a row that is not saved yet", func(t *testing.T, a *timeoutApp, _ *echoServer) {
			e := metadata.MakeEntry("x", false, 0, time.Now(), a.store.LookupByPath("x").Inode)
			e.LocalOnly = true
			a.store.InsertToCache(e)
			time.AfterFunc(300*time.Millisecond, func() { _ = a.store.Insert(e) })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, c, s := startEchoApp(t, "5")
			if !c.save("/x", nil) || c.remove("/x") != stOK || !c.save("/x", nil) {
				t.Fatal(c.log)
			}
			st, fh := c.lookup("/x")
			if st != stOK {
				t.Fatal(st)
			}
			h := a.srv.Handler()
			free, err := h.continuations.acquire("x", time.Now().Add(5*time.Second), nil)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan uint32, 1)
			go func() { done <- c.write(fh, body) }()
			for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
				h.continuations.mu.Lock()
				n := h.continuations.waiters
				h.continuations.mu.Unlock()
				if n == 1 {
					break
				}
				if time.Now().After(end) {
					t.Fatal("the WRITE did not wait")
				}
			}
			tc.change(t, a, s)
			free()
			if st := <-done; st != stOK {
				t.Errorf("WRITE: %d", st)
			}
			if n := a.uploaded(20 * time.Second); n != 0 {
				t.Errorf("%d uploads are stuck", n)
			}
			if got, _ := os.ReadFile(filepath.Join(a.dir, "nas/x")); !bytes.Equal(got, body) {
				t.Errorf("the volume holds %d of %d bytes", len(got), len(body))
			}
		})
	}
}

// The same after the upload of the empty file: the WRITE goes to the volume,
// and the row changes between its open and its turn to write.
func TestWriteToTheVolumeOutlivesAChangedRow(t *testing.T) {
	a, c, _ := startEchoApp(t, "1")
	if !c.save("/x", nil) || a.uploaded(10*time.Second) != 0 {
		t.Fatal(c.log)
	}
	fs := &juiceFS{handler: a.srv.Handler()}
	f, err := fs.OpenFile("x", os.O_RDWR, 0)
	for end := time.Now().Add(5 * time.Second); errors.Is(err, errFUSETimeout) && time.Now().Before(end); { // the upload still owns the name
		time.Sleep(10 * time.Millisecond)
		f, err = fs.OpenFile("x", os.O_RDWR, 0)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := a.store.Insert(metadata.MakeEntry("x", false, 0, time.Now(), 4711)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.(*writeFile).WriteAt([]byte("x"), 0); !errors.Is(err, errFUSETimeout) {
		t.Errorf("WRITE after the row changed: %v", err)
	}
	_ = f.Close()
	if _, fh := c.lookup("/x"); c.write(fh, []byte("body")) != stOK {
		t.Error(c.log)
	}
	if got, _ := os.ReadFile(filepath.Join(a.dir, "nas/x")); string(got) != "body" {
		t.Errorf("the volume holds %q", got)
	}
}

// A row that never settles must not hang the save.
func TestRefusedWriteEnds(t *testing.T) {
	h := &JuiceMountHandler{}
	refused := func() bool { return !errors.Is(h.sendAgain("x", metadata.ErrMirrorConflict), errFUSETimeout) }
	for _, tc := range []struct {
		since time.Duration
		want  bool
	}{{0, false}, {refusedWriteLimit + time.Second, true}, {2*refusedWriteLimit + time.Second, false}, {0, false}} {
		if tc.since != 0 {
			h.refusedWrites.Store("x", time.Now().Add(-tc.since))
		}
		if got := refused(); got != tc.want {
			t.Errorf("%v after the first refusal: error %v, want %v", tc.since, got, tc.want)
		}
	}
	if h.sendAgain("x", nil) != nil {
		t.Error("an error for a call that worked")
	}
	if _, left := h.refusedWrites.Load("x"); left {
		t.Error("the first refusal outlives a call that worked")
	}
}
