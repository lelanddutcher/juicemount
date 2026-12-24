package nfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	nfsc "github.com/willscott/go-nfs-client/nfs"

	"github.com/lelanddutcher/juicemount/metadata"
)

// goneFiles makes the mount answer for a descriptor of a file that the server
// has no more. macFUSE says ENOENT once, and ENXIO from then on. The disk below
// these tests keeps such a file as long as it is open.
type goneFiles struct {
	mu   sync.Mutex
	asks map[*os.File]int
	gone func(inode uint64) bool
	says []syscall.Errno // one after the other, the last one for ever
}

func (g *goneFiles) stat(f *os.File) (os.FileInfo, error) {
	info, err := f.Stat()
	if err != nil || !g.gone(inodeOf(info)) {
		return info, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	n := min(g.asks[f], len(g.says)-1)
	g.asks[f]++
	return nil, &os.PathError{Op: "stat", Path: f.Name(), Err: g.says[n]}
}

// This Mac adds a line to a file, so the app keeps the file open for writing. A
// teammate saves the file by rename, and the server has no more of the old one.
// The next line of this Mac goes to the teammate's file (Mac gate, check 17).
func TestWriteAfterATeammateReplacedAFileThatIsKeptOpen(t *testing.T) {
	for answer, says := range map[string][]syscall.Errno{
		"no such file":          {syscall.ENOENT, syscall.ENXIO},
		"device not configured": {syscall.ENXIO},
		"stale":                 {syscall.ESTALE},
	} {
		var mu sync.Mutex
		gone := map[uint64]bool{}
		g := &goneFiles{asks: map[*os.File]int{}, says: says, gone: func(inode uint64) bool {
			mu.Lock()
			defer mu.Unlock()
			return gone[inode]
		}}
		cases := map[string]func(x *oldHandleCase){}
		for _, size := range []int{150014, 700} {
			for _, how := range []string{"write", "cut"} {
				cases[fmt.Sprintf("%s/%s/%d bytes", answer, how, size)] = func(x *oldHandleCase) {
					body := x.uploadedFile()
					fh := x.c.handleOf(x.T, x.name)
					if status, err := x.c.writeAt(fh, int64(len(body)), oneLine); status != 0 || err != nil {
						x.Fatalf("our own line: status %d, %v", status, err)
					}
					x.fed(x.name)
					info, err := os.Stat(x.p.volume(x.name))
					if err != nil {
						x.Fatal(err)
					}
					theirs := x.replaced(size)
					mu.Lock()
					gone[inodeOf(info)] = true
					mu.Unlock()
					x.fed(x.name)
					now := x.c.handleOf(x.T, x.name)
					want := append(bytes.Clone(theirs), oneLine...)
					if how == "write" {
						if status, err := x.c.writeAt(now, int64(size), oneLine); status != 0 || err != nil {
							x.Errorf("a line at the end of the teammate's file: status %d, %v", status, err)
						}
					} else {
						want = theirs[:200]
						if err := x.c.setAttr(now, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true, Size: 200}}); err != nil {
							x.Errorf("a cut of the teammate's file: %v", err)
						}
					}
					if got := x.onVolume(x.name); !bytes.Equal(got, want) {
						x.Errorf("the file has %d bytes, want %d", len(got), len(want))
					}
					// The old file's handle still reaches nothing.
					if status, err := x.c.writeAt(fh, 0, oneLine); status == 0 && err == nil {
						x.Errorf("a write through the old file's handle was accepted")
					}
				}
			}
		}
		runOldHandleCases(t, cases, func(h *JuiceMountHandler) { h.testWriteFDStat = g.stat })
	}
}

// The same between the open and the write: the write is a conflict, which the
// client sends again, and not an error for the application.
func TestWriteWhoseFileGoesAfterTheOpen(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	t.Cleanup(func() { discardFailedNamespaceForTest(jfs.handler) })
	original := patternedPayload(4096, 189)
	seedFile(t, jfs, store, root, "reel.mov", original)
	g := &goneFiles{asks: map[*os.File]int{}, says: []syscall.Errno{syscall.ENOENT}}
	var opened atomic.Bool
	g.gone = func(uint64) bool { return opened.Load() }
	jfs.handler.testWriteFDStat = g.stat
	f, err := jfs.OpenFile("reel.mov", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	opened.Store(true)
	if _, err := f.(io.WriterAt).WriteAt([]byte("growth"), 4096); !errors.Is(err, metadata.ErrMirrorConflict) || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("write = %v, want a conflict", err)
	}
	requireNoPathIntent(t, store)
	if got := onDisk(t, root, "reel.mov"); !bytes.Equal(got, original) {
		t.Fatal("the file changed")
	}
}
