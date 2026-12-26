//go:build !serviceclient

package main

import (
	"net/http"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/controlport"
	"github.com/lelanddutcher/juicemount/internal/metrics"
)

// Written out here and not read from controlport.Routes: a wrong row there must
// not change what this test expects.
var openControlRoutes = []string{"/", "/health", "/metrics"}

// A new route must get a row in controlport.Routes: open or not, and why. A
// row for a route that is gone must go too.
func TestEveryControlRouteHasADecision(t *testing.T) {
	s := metrics.NewServer("127.0.0.1:0", metrics.NewRegistry())
	s.RegisterRoutes(controlPlaneRoutes())
	var table []string
	for _, r := range controlport.Routes {
		if r.Why == "" {
			t.Errorf("%s has no reason", r.Pattern)
		}
		table = append(table, r.Pattern)
	}
	sort.Strings(table)
	if got := s.Patterns(); !slices.Equal(got, table) {
		for _, p := range got {
			if !slices.Contains(table, p) {
				t.Errorf("%s is not in controlport.Routes: decide who may call it", p)
			}
		}
		for _, p := range table {
			if !slices.Contains(got, p) {
				t.Errorf("%s is in controlport.Routes, but no route has this name", p)
			}
		}
	}
}

// Every route of the app, on the real listener: no token, a wrong one and the
// old header alone never reach the handler; the token does.
func TestControlRoutesNeedTheToken(t *testing.T) {
	const reached = http.StatusTeapot
	routes := controlPlaneRoutes()
	for path := range routes {
		routes[path] = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(reached) }
	}
	s := metrics.NewServer("127.0.0.1:0", metrics.NewRegistry())
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	s.RegisterRoutes(routes) // after Start, as the service does
	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	wrong := strings.Repeat("0", len(s.Token()))
	for _, route := range controlport.Routes {
		private := !slices.Contains(openControlRoutes, route.Pattern)
		for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodDelete} {
			for _, tc := range []struct {
				name   string
				header http.Header
				let    bool
			}{
				{"nothing", http.Header{}, false},
				{"old header", http.Header{localControlHeader: {"1"}}, false},
				{"wrong token", http.Header{localControlHeader: {"1"}, controlport.Header: {wrong}}, false},
				{"empty token", http.Header{localControlHeader: {"1"}, controlport.Header: {""}}, false},
				{"a wrong token and the token", http.Header{controlport.Header: {wrong, s.Token()}}, false},
				{"the token and a wrong token", http.Header{controlport.Header: {s.Token(), wrong}}, false},
				{"token", http.Header{controlport.Header: {s.Token()}}, true},
			} {
				req, err := http.NewRequest(method, "http://"+s.Addr()+route.Pattern+"?token="+s.Token(), nil)
				if err != nil {
					t.Fatal(err)
				}
				req.Header = tc.header
				resp, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				resp.Body.Close()
				if private && resp.Header.Get("Cache-Control") != "no-store" {
					t.Errorf("%s %s: a client may store the answer and the token", method, route.Pattern)
				}
				refused := resp.StatusCode == http.StatusForbidden && resp.Header.Get(controlport.RefusedHeader) == "1"
				if want := !tc.let && private; refused != want {
					t.Errorf("%s %s with %s: status %d, refused %v, want %v", method, route.Pattern, tc.name, resp.StatusCode, refused, want)
				}
				if tc.let && private && resp.StatusCode != reached {
					t.Errorf("%s %s with the token: status %d, the handler was not reached", method, route.Pattern, resp.StatusCode)
				}
			}
		}
	}
}
