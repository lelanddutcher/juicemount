package main

import (
	"net/http"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/controlport"
	"github.com/lelanddutcher/juicemount/internal/metrics"
)

// With a sign-in key the Manager pages check their visitors themselves.
// Without one they need the control token.
func TestManagerPagesNeedAKeyOrTheToken(t *testing.T) {
	pages := []string{"/manager", "/manager/", "/migrator", "/migrator/"}
	for key, wantWithout := range map[string]int{"": http.StatusForbidden, "sign-in-key": http.StatusTeapot} {
		s := metrics.NewServer("127.0.0.1:0", metrics.NewRegistry())
		s.SelfAuth = selfAuthRoutes(key)
		s.ExtraRoutes = map[string]http.HandlerFunc{}
		for _, p := range append(pages, "/spool") {
			s.ExtraRoutes[p] = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) }
		}
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		defer s.Stop()
		get := func(path, token string) int {
			req, err := http.NewRequest(http.MethodGet, "http://"+s.Addr()+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			if token != "" {
				req.Header.Set(controlport.Header, token)
			}
			resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			return resp.StatusCode
		}
		for _, p := range pages {
			if got := get(p, ""); got != wantWithout {
				t.Errorf("key %q: %s without the token: %d, want %d", key, p, got, wantWithout)
			}
			if got := get(p, s.Token()); got != http.StatusTeapot {
				t.Errorf("key %q: %s with the token: %d", key, p, got)
			}
		}
		if got := get("/spool", ""); got != http.StatusForbidden {
			t.Errorf("key %q: /spool without the token: %d", key, got)
		}
	}
}
