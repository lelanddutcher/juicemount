package controlport

import (
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

// keeperFor is a Keeper with the lines it logged and the writes it tried.
type keeperFor struct {
	*Keeper
	logged []error
	writes int
	fail   error // what the next writes return, nil for a real one
}

func newKeeper(t *testing.T, port string, fail error) *keeperFor {
	t.Helper()
	k := &keeperFor{fail: fail}
	k.Keeper = &Keeper{port: port, token: NewToken(), log: func(err error) { k.logged = append(k.logged, err) },
		write: func(path, token string) error {
			k.writes++
			if k.fail != nil {
				return k.fail
			}
			return Publish(path, token)
		}}
	k.put()
	return k
}

func (k *keeperFor) later() { k.next = time.Now() } // repairPause has passed

func (k *keeperFor) wantFile(t *testing.T, there bool) {
	t.Helper()
	got, err := ReadToken(tokenPath(t, k.port))
	if (err == nil && got == k.token) != there {
		t.Errorf("the file has the service's token: %v, want %v (%v)", !there, there, err)
	}
}

func TestKeeperTriesAgainAfterAFullDisk(t *testing.T) {
	testHome(t)
	k := newKeeper(t, "11050", syscall.ENOSPC)
	k.Repair() // the disk is still full
	for range 1000 {
		k.Repair()
	}
	if k.writes != 2 {
		t.Errorf("%d writes at the start and for 1001 refusals at once, want 2", k.writes)
	}
	k.later()
	k.Repair()
	if len(k.logged) != 1 || !errors.Is(k.logged[0], syscall.ENOSPC) {
		t.Errorf("logged %v, want the failure once", k.logged)
	}
	k.wantFile(t, false)
	k.fail = nil
	k.later()
	k.Repair()
	k.wantFile(t, true)
	if len(k.logged) != 2 || k.logged[1] != nil {
		t.Errorf("logged %v, want the failure and then that it works", k.logged)
	}
	for range 3 { // a file that is in order is not written again
		k.later()
		k.Repair()
	}
	if k.writes != 4 {
		t.Errorf("%d writes, want 4", k.writes)
	}
}

func TestKeeperWritesTheSameTokenAgain(t *testing.T) {
	testHome(t)
	k := newKeeper(t, "11050", nil)
	path := tokenPath(t, "11050")
	for name, damage := range map[string]func() error{
		"file deleted":       func() error { return os.Remove(path) },
		"folder deleted":     func() error { return os.RemoveAll(filepath.Dir(path)) },
		"file changed":       func() error { return os.WriteFile(path, []byte("x"), 0o600) },
		"readable by others": func() error { return os.Chmod(path, 0o644) },
	} {
		if err := damage(); err != nil {
			t.Fatal(name, err)
		}
		k.wantFile(t, false)
		k.later()
		k.Repair()
		k.wantFile(t, true)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	k.Stop()
	k.later()
	k.Repair() // a call that was on its way when the service stopped
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Error("the file came back after the stop")
	}
}

func TestKeeperManyRefusalsAtOnce(t *testing.T) {
	testHome(t)
	k := Keep("11050", NewToken(), func(err error) { t.Error(err) })
	if err := os.Remove(tokenPath(t, "11050")); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			k.Repair()
			if got, err := ReadToken(tokenPath(t, "11050")); err != nil || got != k.token {
				t.Errorf("a refused client finds no token: %v", err)
			}
		})
	}
	wg.Wait()
	k.Stop()
}

// The service writes the file before it answers the refusal, so the first call
// of a client already works.
func TestClientDoesNotNoticeADeletedFile(t *testing.T) {
	testHome(t)
	addr, g, _ := service(t, "127.0.0.1:0", false)
	_, port, _ := net.SplitHostPort(addr)
	k := Keep(port, g.Token, func(err error) { t.Error(err) })
	defer k.Stop()
	g.Refused = k.Repair
	if err := os.Remove(tokenPath(t, port)); err != nil {
		t.Fatal(err)
	}
	if code, body := call(t, Client(3*time.Second), addr, "x"); code != http.StatusOK || body != "ran x" {
		t.Errorf("%d %q", code, body)
	}
}
