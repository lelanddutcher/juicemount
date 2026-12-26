package health

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/juicedata/juicefs/pkg/jmlink"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// THE CALLS THAT WAIT FOR A SERVER THAT IS GONE.
//
// A call that is on its way to the server when the link dies waits in juicefs for a
// minute or more, and the program that made it stands still. juicefs ends such calls
// when this app tells it that the server is gone (patch 0051, pkg/jmlink).
//
// WHO DECIDES, AND HOW SURE IT IS. The reachability monitor, not the user's offline
// switch. It says "unreachable" after two questions to Redis without an answer, while
// no other answer of Redis is younger than 4 seconds. That is enough to refuse new
// work, but a server that only pauses for some seconds answers a call that waits. So
// this file asks goneLooks more times in the next goneLook, and one answer to any
// question is enough to leave the calls alone. So calls end when for about 5 seconds no
// answer came within 1.7 s. That is not silence: a server that answers each question, but
// needs longer than that for each, is taken for gone too.

const (
	goneLook  = 1700 * time.Millisecond // with the file and its reader, an ended call within 2 s
	goneLooks = 6
)

// ServerGonePath is the file that tells juicefs that the server is gone. It is beside
// the app's database, so the mount of an earlier start of this app reads the same one.
func ServerGonePath(dbPath string) string {
	if dbPath == "" {
		return ""
	}
	p, err := filepath.Abs(filepath.Join(filepath.Dir(dbPath), "server-gone"))
	if err != nil {
		return ""
	}
	return p
}

// serverGoneEnv is the environment of a juicefs that ends its calls by the file.
func serverGoneEnv(path string) []string {
	if path == "" {
		return nil
	}
	return []string{jmlink.Env + "=" + path}
}

// EndCallsWhenGone keeps the file at path while the server is gone. Call it before
// Start and before any other OnChange: the file has to be away before the app does
// anything online again.
func (r *Reachability) EndCallsWhenGone(path string) {
	if path == "" {
		return
	}
	_ = os.Remove(path) // of an app that crashed
	g := &goneFile{path: path, r: r}
	r.gone = g
	r.OnChange(func(reachable bool, _ string) {
		if reachable {
			g.back()
		} else {
			g.lost()
		}
	})
}

var writeGoneFile = os.WriteFile // tests: a slow disk

type goneFile struct {
	path string
	r    *Reachability
	mu   sync.Mutex
	stop context.CancelFunc
	done chan struct{}
}

// back ends what lost began and removes the file.
func (g *goneFile) back() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stop == nil {
		return
	}
	g.stop()
	<-g.done
	g.stop = nil
	if err := os.Remove(g.path); err != nil && !os.IsNotExist(err) {
		jmlog.Warn("cannot take back that the server is gone; juicefs forgets it by itself", "error", err.Error())
	}
}

func (g *goneFile) lost() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stop != nil {
		return
	}
	ctx, stop := context.WithCancel(context.Background())
	g.stop, g.done = stop, make(chan struct{})
	go func() {
		defer close(g.done)
		for !g.r.silent(ctx) {
			if ctx.Err() != nil {
				return
			}
		}
		if ctx.Err() == nil {
			jmlog.Warn("the server gave no answer in time for about 5 seconds; calls that wait for it end now", "target", g.r.target)
		}
		for ctx.Err() == nil {
			if err := writeGoneFile(g.path, []byte("the server is gone\n"), 0o600); err != nil {
				jmlog.Warn("cannot tell juicefs that the server is gone; its calls wait", "error", err.Error())
			}
			select {
			case <-ctx.Done():
			case <-time.After(jmlink.Renew):
			}
		}
	}()
}

// silent asks the server again for goneLook. false: it gave a sign, or ctx ended.
func (r *Reachability) silent(ctx context.Context) bool {
	began := time.Now()
	ctx, cancel := context.WithTimeout(ctx, r.goneLook)
	defer cancel()
	answers := make(chan struct{}, goneLooks)
	for i := range goneLooks {
		go func() {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Duration(i) * r.goneLook / goneLooks):
			}
			if _, _, ok := r.ask(ctx); ok {
				answers <- struct{}{}
			}
		}()
	}
	select {
	case <-answers:
		return false
	case <-ctx.Done():
	}
	for _, hook := range r.livenessHooks { // an answer that another client got meanwhile
		if since := hook(); r.livenessOverride && since >= 0 && since < time.Since(began) {
			return false
		}
	}
	return ctx.Err() == context.DeadlineExceeded
}
