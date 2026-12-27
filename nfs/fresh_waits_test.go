package nfs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"

	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// The waits for a teammate's change, over a real connection (fresh_folder.go,
// metadata/folder_waits.go). The feed's own pause is 1.5 s here (a slow link),
// and one request waits for at most 300 ms.

// freshApp is an app whose volume has the folders d00, d01 and so on, each with
// the file old.txt.
func freshApp(t *testing.T, folders int) *peerApp {
	t.Helper()
	forceLinkClass(t, netprofile.ClassMetered)
	wait := freshFolderWait
	freshFolderWait = 300 * time.Millisecond
	t.Cleanup(func() { freshFolderWait = wait })
	dir := t.TempDir()
	for i := range folders {
		d := filepath.Join(dir, "nas", fmt.Sprintf("d%02d", i))
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(d, "old.txt"), []byte("old"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	p := startPeerAppIn(t, dir)
	t.Cleanup(p.stop)
	if p.store.LookupByPath(fmt.Sprintf("d%02d/old.txt", folders-1)) == nil {
		t.Fatal("setup: the first scan lacks the files")
	}
	return p
}

// holdFolders makes each read of a folder's names wait until the test lets go.
// began gets a value for each one.
func (p *peerApp) holdFolders(t *testing.T) (began chan struct{}, letGo func()) {
	began, held := make(chan struct{}, 64), make(chan struct{})
	letGo = sync.OnceFunc(func() { close(held) })
	t.Cleanup(letGo) // before p.stop
	p.redis.mu.Lock()
	p.redis.late = func(cmd, key string) {
		if cmd == "HGETALL" && strings.HasPrefix(key, "d") {
			began <- struct{}{}
			<-held
		}
	}
	p.redis.mu.Unlock()
	return began, letGo
}

// lookIn is one LOOKUP by the folder's handle, as a client sends it that has
// the folder already.
func lookIn(c *saveClient, folder []byte, name string) error {
	st, err := c.once(nfsc.NFSProc3Lookup, &struct {
		rpc.Header
		FH   []byte
		Name string
	}{c.header(nfsc.NFSProc3Lookup), folder, name})
	switch {
	case err != nil:
		return err
	case st == 2:
		return os.ErrNotExist
	case st != 0:
		return fmt.Errorf("status %d", st)
	}
	return nil
}

// A teammate changes a folder twice. A LOOKUP gets the first read, for the
// attributes of the folder, and then waits in vain for the second one, for the
// name. Meanwhile another program of this Mac makes the file. The answer is not
// "no such file".
func TestALookupThatWaitedInVainLooksAgain(t *testing.T) {
	p := freshApp(t, 1)
	c, maker := p.dial(), p.dial()
	folder := maker.handleOf(t, "/d00")
	began, held := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(held) })
	var reads atomic.Int32
	p.redis.mu.Lock()
	p.redis.late = func(cmd, key string) {
		if cmd != "HGETALL" || !strings.HasPrefix(key, "d") {
			return
		}
		switch reads.Add(1) {
		case 1: // the second change comes while the first read runs
			p.redis.changed("d", "/d00")
			time.Sleep(50 * time.Millisecond)
		case 2:
			close(began)
			<-held
		}
	}
	p.redis.mu.Unlock()
	p.redis.changed("d", "/d00")
	if !pollUntil(t, 5*time.Second, p.rc.AnyFolderUnread) {
		t.Fatal("setup: no event")
	}
	got := make(chan error, 1)
	go func() { got <- lookIn(c, folder, "mine.txt") }()
	select {
	case <-began:
	case err := <-got:
		t.Fatalf("setup: the LOOKUP did not wait twice (%v)", err)
	}
	if st, err := maker.once(nfsc.NFSProc3Create, &struct {
		rpc.Header
		FH   []byte
		Name string
		How  uint32
		None [6]uint32
	}{maker.header(nfsc.NFSProc3Create), folder, "mine.txt", 0, [6]uint32{}}); err != nil || st != 0 {
		t.Fatal(st, err)
	}
	select {
	case err := <-got:
		t.Skipf("a slow machine: the LOOKUP ended before the file was made (%v)", err)
	default:
	}
	if err := <-got; errors.Is(err, os.ErrNotExist) {
		t.Fatal("the file is there, and the LOOKUP says that it is not")
	} else if err != nil {
		t.Fatal(err)
	}
}

// Redis goes silent just after it reported eight changed folders. A program
// that lists them one after the other stands still once, not eight times.
func TestSilentRedisCostsOneWait(t *testing.T) {
	p := freshApp(t, 8)
	c := p.dial()
	p.holdFolders(t)
	for i := range 8 {
		p.redis.changed("d", fmt.Sprintf("/d%02d", i))
	}
	if !pollUntil(t, 5*time.Second, p.rc.AnyFolderUnread) {
		t.Fatal("setup: no event")
	}
	time.Sleep(50 * time.Millisecond) // the other seven
	began := time.Now()
	for i := range 8 {
		if _, err := c.v.ReadDirPlus(fmt.Sprintf("/d%02d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if took := time.Since(began); took < freshFolderWait || took > 3*freshFolderWait {
		t.Fatalf("eight lists took %v, want one wait of %v", took, freshFolderWait)
	}
}

// 140 requests ask about a folder whose read hangs. The server works on 128
// requests at a time. Those that wait do not take all the places: a question
// about another folder has its answer at once.
func TestWaitingRequestsLeavePlacesForOthers(t *testing.T) {
	p := freshApp(t, 2)
	freshFolderWait = 1200 * time.Millisecond
	other := p.dial()
	busy, quiet := other.handleOf(t, "/d00"), other.handleOf(t, "/d01")
	began, _ := p.holdFolders(t)
	clients := make([]*saveClient, 140)
	for i := range clients {
		clients[i] = p.dial()
	}
	p.redis.changed("d", "/d00")
	if !pollUntil(t, 5*time.Second, p.rc.AnyFolderUnread) {
		t.Fatal("setup: no event")
	}
	var w sync.WaitGroup
	defer w.Wait()
	for _, c := range clients {
		w.Go(func() { _, _ = c.getAttrOnce(busy) })
	}
	<-began
	time.Sleep(200 * time.Millisecond)
	at := time.Now()
	if st, err := other.getAttrOnce(quiet); err != nil || st != 0 {
		t.Fatal(st, err)
	}
	if took := time.Since(at); took > 500*time.Millisecond {
		t.Fatalf("a question about another folder took %v", took)
	}
}

// The open of a file that the mirror has waits for its folder too: the program
// asks for the folder's attributes first. So it gets the teammate's new file and
// not the old one.
func TestAKnownFileThatWasReplacedIsNewAtOnce(t *testing.T) {
	p := freshApp(t, 1)
	c := p.dial()
	if err := os.WriteFile(p.volume("/d00/.tmp"), []byte("a longer text"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(p.volume("/d00/.tmp"), p.volume("/d00/old.txt")); err != nil {
		t.Fatal(err)
	}
	p.redis.changed("d", "/d00")
	if !pollUntil(t, 5*time.Second, p.rc.AnyFolderUnread) {
		t.Fatal("setup: no event")
	}
	fi, _, err := c.v.Lookup("/d00/old.txt")
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() != int64(len("a longer text")) {
		t.Fatalf("the open got the old file of %d bytes", fi.Size())
	}
}
