package controlport

import (
	"crypto/subtle"
	"io"
	"net/http"
	"sync"
	"time"
)

const (
	logWindow   = time.Minute
	logsPerTime = 6
)

// refusal has the shape of the routes' own error answers. A client that knows
// nothing of the token then shows an error and not an empty success.
const refusal = `{"ok":false,"error":"this route needs the control token of the user who runs JuiceMount (docs/control-port.md)"}` + "\n"

// Guard lets a request through to mux when its route is open or when it
// carries the token. SelfAuth names patterns that check callers themselves
// (jm5's Manager pages, which have their own sign-in key).
type Guard struct {
	Mux      *http.ServeMux
	Token    string
	SelfAuth map[string]bool
	// Log gets one line per refusal, at most six in a minute. It never gets
	// the token, and the route is the registered pattern, not the caller's
	// text.
	Log func(route, why string, notLogged int)
	// Refused runs before a refusal is answered.
	Refused func()

	mu          sync.Mutex
	windowStart time.Time
	logged      int
	notLogged   int
}

func (g *Guard) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The route that is checked is the route that runs: asking the mux a
	// second time could find a route registered in between.
	h, pattern := g.Mux.Handler(r)
	private := !openPatterns[pattern] && !g.SelfAuth[pattern]
	if private {
		// A client's cache on disk would keep the answer, and the request with
		// its token.
		w.Header().Set("Cache-Control", "no-store")
	}
	if private && !g.Authorized(r) {
		why := "wrong token"
		if len(r.Header.Values(Header)) == 0 {
			why = "no token"
		}
		g.log(pattern, why)
		if g.Refused != nil {
			g.Refused()
		}
		w.Header().Set(RefusedHeader, "1")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, refusal)
		return
	}
	h.ServeHTTP(w, r)
}

// Authorized reports whether r carries the token, compared in constant time.
func (g *Guard) Authorized(r *http.Request) bool {
	sent := r.Header.Values(Header)
	return g != nil && g.Token != "" && len(sent) == 1 &&
		subtle.ConstantTimeCompare([]byte(sent[0]), []byte(g.Token)) == 1
}

func (g *Guard) log(route, why string) {
	if g.Log == nil {
		return
	}
	g.mu.Lock()
	now := time.Now()
	if now.Sub(g.windowStart) >= logWindow {
		g.windowStart, g.logged = now, 0
	}
	if g.logged >= logsPerTime {
		g.notLogged++
		g.mu.Unlock()
		return
	}
	g.logged++
	skipped := g.notLogged
	g.notLogged = 0
	g.mu.Unlock()
	g.Log(route, why, skipped)
}
