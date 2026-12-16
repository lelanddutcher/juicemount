package manager

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	buildversion "github.com/lelanddutcher/juicemount/internal/version"
)

const wantManagerCSP = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; " +
	"img-src 'self' data:; connect-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'self'"

func assertBrowserHeaders(t *testing.T, what string, h http.Header, wantCSP string) {
	t.Helper()
	if got := h.Get("X-Frame-Options"); got != "DENY" {
		t.Errorf("%s: X-Frame-Options = %q, want DENY", what, got)
	}
	if got := h.Get("Referrer-Policy"); got != "no-referrer" {
		t.Errorf("%s: Referrer-Policy = %q, want no-referrer", what, got)
	}
	if got := h.Get("Content-Security-Policy"); got != wantCSP {
		t.Errorf("%s: Content-Security-Policy = %q, want %q", what, got, wantCSP)
	}
}

// Every Manager response carries the headers: the UI, a missing file, an
// API reply, and a refused one (no key, or an agent token).
func TestManagerSecurityHeadersOnUIAndAPI(t *testing.T) {
	mux, _, _, _ := newH8BAPINoProxy(t)
	get := func(path string, hdr map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.RemoteAddr = "192.0.2.10:51234"
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, req)
		return rr
	}
	for name, tc := range map[string]struct {
		path string
		hdr  map[string]string
		code int
		csp  string
	}{
		"index":          {"/", nil, 200, wantManagerCSP},
		"app.js":         {"/app.js", nil, 200, wantManagerCSP},
		"style.css":      {"/style.css", nil, 200, wantManagerCSP},
		"missing file":   {"/nope.html", nil, 404, wantManagerCSP},
		"api no key":     {"/api/overview", nil, 401, wantManagerCSP},
		"api with key":   {"/api/jobs", map[string]string{"X-JuiceMount-Admin-Key": h8bTestAdminKey}, 200, wantManagerCSP},
		"api agent deny": {"/api/jobs", map[string]string{"Authorization": "Bearer x"}, 403, wantManagerCSP},
		"enroll GET":     {"/api/principals/enroll", nil, 200, wantManagerCSP},
	} {
		rr := get(tc.path, tc.hdr)
		if rr.Code != tc.code {
			t.Errorf("%s: status %d, want %d", name, rr.Code, tc.code)
		}
		assertBrowserHeaders(t, name, rr.Header(), tc.csp)
	}
}

// The policy forbids inline script, so the pages must not need it. The two
// admin pages keep one inline <script> each: the policy names its hash.
func TestManagerCSPMatchesWhatPagesLoad(t *testing.T) {
	inlineHandler := regexp.MustCompile(`(?i)\son[a-z]+\s*=\s*["']`)
	for _, name := range []string{"index.html", "people.html", "principals.html"} {
		page, err := staticFS.ReadFile("static/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if inlineHandler.Match(page) || strings.Contains(strings.ToLower(string(page)), "javascript:") {
			t.Errorf("%s has an inline event handler or javascript: URL, which the CSP blocks", name)
		}
		rr := httptest.NewRecorder()
		(&API{}).handleStatic(rr, httptest.NewRequest(http.MethodGet, "/"+name, nil))
		blocks := inlineScriptRE.FindAllSubmatch(page, -1)
		csp := rr.Header().Get("Content-Security-Policy")
		if name == "index.html" {
			if len(blocks) != 0 || csp != wantManagerCSP {
				t.Errorf("index.html: %d inline scripts, CSP %q; want none and the plain policy", len(blocks), csp)
			}
			continue
		}
		if len(blocks) != 1 {
			t.Fatalf("%s: %d inline scripts, want 1", name, len(blocks))
		}
		sum := sha256.Sum256(blocks[0][1])
		want := "script-src 'self' 'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "';"
		if !strings.Contains(csp, want) {
			t.Errorf("%s: CSP %q lacks %q", name, csp, want)
		}
		if strings.Contains(csp, "'unsafe-inline'") && strings.Contains(strings.SplitN(csp, "style-src", 2)[0], "'unsafe-inline'") {
			t.Errorf("%s: script-src allows unsafe-inline", name)
		}
		assertBrowserHeaders(t, name, rr.Header(), csp)
	}
	js, err := staticFS.ReadFile("static/app.js")
	if err != nil {
		t.Fatal(err)
	}
	// Inline handlers in markup app.js builds (onclick=, onerror=, ...), eval, and
	// string timers are all blocked by the policy.
	for _, bad := range []*regexp.Regexp{
		regexp.MustCompile(`(?i)\son(click|error|load|change|submit|input|key[a-z]*|mouse[a-z]*)\s*=\s*\\?["']`),
		regexp.MustCompile(`\beval\(|new Function\(|set(Timeout|Interval)\(\s*['"]`),
	} {
		if loc := bad.FindIndex(js); loc != nil {
			t.Errorf("app.js uses something the CSP blocks: %q", js[loc[0]:loc[1]])
		}
	}
}

func TestEnrollRepliesCarryServerVersion(t *testing.T) {
	if buildversion.Version == "" {
		t.Fatal("version.Version is empty")
	}
	mux, _, _, _ := newH8BAPI(t)
	enroll := map[string]string{"instance_id": testInstanceID, "host": "Edit-Bay-2", "label": "Edit Bay 2", "secret": testMacSecret}
	decode := func(rr *httptest.ResponseRecorder, wantCode int, wantStatus PrincipalStatus) EnrollResponse {
		t.Helper()
		if rr.Code != wantCode {
			t.Fatalf("status %d %s, want %d", rr.Code, rr.Body, wantCode)
		}
		var raw map[string]any
		if err := json.Unmarshal(rr.Body.Bytes(), &raw); err != nil {
			t.Fatal(err)
		}
		if v, _ := raw["server_version"].(string); v == "" || v != buildversion.Version {
			t.Fatalf("server_version = %v, want %q (reply %s)", raw["server_version"], buildversion.Version, rr.Body)
		}
		var er EnrollResponse
		_ = json.Unmarshal(rr.Body.Bytes(), &er)
		if er.Status != wantStatus {
			t.Fatalf("status = %q, want %q", er.Status, wantStatus)
		}
		return er
	}
	pending := decode(doJSON(t, mux, http.MethodPost, "/api/principals/enroll", "", enroll), http.StatusAccepted, PrincipalPending)
	if rr := doJSON(t, mux, http.MethodPost, "/api/principals/approve", h8bTestAdminKey, map[string]string{"name": pending.Principal}); rr.Code != http.StatusOK {
		t.Fatalf("approve: %d %s", rr.Code, rr.Body)
	}
	decode(doJSON(t, mux, http.MethodPost, "/api/principals/enroll", "", enroll), http.StatusOK, PrincipalApproved)
	var get map[string]string
	rr := doJSON(t, mux, http.MethodGet, "/api/principals/enroll", "", nil)
	if err := json.Unmarshal(rr.Body.Bytes(), &get); err != nil || get["server_version"] != buildversion.Version || get["manager_id"] == "" {
		t.Fatalf("GET reply = %s (%v)", rr.Body, err)
	}
}

// ---- compact estimate: one scan, cached, cancellable ----

// fakeScan counts scans and blocks each until release is closed (or its
// context ends). A nil release does not block.
type fakeScan struct {
	calls   atomic.Int32
	release chan struct{}
	err     error
	ctxDone chan struct{} // closed when a scan sees its context end
	once    sync.Once
}

func (f *fakeScan) scan(ctx context.Context) (compactEstimate, error) {
	n := f.calls.Add(1)
	if f.release != nil {
		select {
		case <-f.release:
		case <-ctx.Done():
			if f.ctxDone != nil {
				f.once.Do(func() { close(f.ctxDone) })
			}
			return compactEstimate{}, ctx.Err()
		}
	}
	if f.err != nil {
		return compactEstimate{}, f.err
	}
	return compactEstimate{ChunksScanned: int64(n), Buckets: map[string]int64{}}, nil
}

func waitWaiters(t *testing.T, e *estimateRunner, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		got := 0
		if e.flight != nil {
			got = e.flight.waiters
		}
		e.mu.Unlock()
		if got == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiters = %d, want %d", got, n)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestCompactEstimateFiveConcurrentRequestsOneScan(t *testing.T) {
	var e estimateRunner
	f := &fakeScan{release: make(chan struct{})}
	var wg sync.WaitGroup
	results := make([]compactEstimate, 5)
	cachedFlags := make([]bool, 5)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			est, _, cached, err := e.get(context.Background(), i%2 == 0 /* refresh does not add a scan */, f.scan)
			if err != nil {
				t.Errorf("get %d: %v", i, err)
			}
			results[i], cachedFlags[i] = est, cached
		}()
	}
	waitWaiters(t, &e, 5)
	close(f.release)
	wg.Wait()
	if n := f.calls.Load(); n != 1 {
		t.Fatalf("%d scans for 5 concurrent requests, want 1", n)
	}
	for i, r := range results {
		if r.ChunksScanned != 1 || cachedFlags[i] {
			t.Errorf("waiter %d: %+v cached=%v, want the one fresh result", i, r, cachedFlags[i])
		}
	}
}

func TestCompactEstimateCachedWithinTTLThenRescans(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	e := estimateRunner{now: func() time.Time { return now }}
	f := &fakeScan{}
	first, at1, cached, err := e.get(context.Background(), false, f.scan)
	if err != nil || cached || first.ChunksScanned != 1 {
		t.Fatalf("first: %+v cached=%v err=%v", first, cached, err)
	}
	now = now.Add(compactEstimateTTL - time.Second)
	second, at2, cached, err := e.get(context.Background(), false, f.scan)
	if err != nil || !cached || second.ChunksScanned != 1 || !at2.Equal(at1) || f.calls.Load() != 1 {
		t.Fatalf("within the TTL: %+v cached=%v at=%v calls=%d err=%v", second, cached, at2, f.calls.Load(), err)
	}
	// refresh=1 with nothing running starts a new scan.
	third, _, cached, err := e.get(context.Background(), true, f.scan)
	if err != nil || cached || third.ChunksScanned != 2 || f.calls.Load() != 2 {
		t.Fatalf("refresh: %+v cached=%v calls=%d err=%v", third, cached, f.calls.Load(), err)
	}
	// Past the TTL the next request scans again.
	now = now.Add(compactEstimateTTL)
	fourth, _, cached, err := e.get(context.Background(), false, f.scan)
	if err != nil || cached || fourth.ChunksScanned != 3 {
		t.Fatalf("after the TTL: %+v cached=%v err=%v", fourth, cached, err)
	}
}

// refresh=1 while a scan runs joins it; it never adds a second one.
func TestCompactEstimateRefreshJoinsRunningScan(t *testing.T) {
	var e estimateRunner
	f := &fakeScan{release: make(chan struct{})}
	done := make(chan compactEstimate, 2)
	for _, refresh := range []bool{false, true} {
		go func() {
			est, _, _, _ := e.get(context.Background(), refresh, f.scan)
			done <- est
		}()
	}
	waitWaiters(t, &e, 2)
	close(f.release)
	<-done
	<-done
	if n := f.calls.Load(); n != 1 {
		t.Fatalf("%d scans, want 1", n)
	}
}

func TestCompactEstimateWaiterCancelDoesNotBreakOthers(t *testing.T) {
	var e estimateRunner
	f := &fakeScan{release: make(chan struct{}), ctxDone: make(chan struct{})}
	stayDone := make(chan error, 1)
	var stayEst compactEstimate
	go func() {
		est, _, _, err := e.get(context.Background(), false, f.scan)
		stayEst = est
		stayDone <- err
	}()
	leaveCtx, leave := context.WithCancel(context.Background())
	leaveDone := make(chan error, 1)
	go func() {
		_, _, _, err := e.get(leaveCtx, false, f.scan)
		leaveDone <- err
	}()
	waitWaiters(t, &e, 2)
	leave()
	select {
	case err := <-leaveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("the waiter that left got %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a cancelled waiter did not return promptly")
	}
	waitWaiters(t, &e, 1)
	select {
	case <-f.ctxDone:
		t.Fatal("the shared scan was cancelled while a waiter remained")
	default:
	}
	close(f.release)
	if err := <-stayDone; err != nil || stayEst.ChunksScanned != 1 {
		t.Fatalf("the remaining waiter got %+v, %v", stayEst, err)
	}
	if f.calls.Load() != 1 {
		t.Fatalf("%d scans, want 1", f.calls.Load())
	}
}

// When every waiter leaves the scan is cancelled, and the next request
// starts a new one instead of joining the dead scan.
func TestCompactEstimateAllWaitersLeaveCancelsScan(t *testing.T) {
	var e estimateRunner
	f := &fakeScan{release: make(chan struct{}), ctxDone: make(chan struct{})}
	ctx, leave := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, _, err := e.get(ctx, false, f.scan)
		done <- err
	}()
	waitWaiters(t, &e, 1)
	leave()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	select {
	case <-f.ctxDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the scan kept running with no waiter")
	}
	f2 := &fakeScan{}
	est, _, cached, err := e.get(context.Background(), false, f2.scan)
	if err != nil || cached || est.ChunksScanned != 1 {
		t.Fatalf("after all left: %+v cached=%v err=%v (a cancelled result must not be cached)", est, cached, err)
	}
}

func TestCompactEstimateErrorIsNotCached(t *testing.T) {
	var e estimateRunner
	boom := errors.New("scan chunks: redis down")
	f := &fakeScan{err: boom}
	for i := 0; i < 2; i++ {
		if _, _, cached, err := e.get(context.Background(), false, f.scan); !errors.Is(err, boom) || cached {
			t.Fatalf("attempt %d: err=%v cached=%v, want the scan error", i, err, cached)
		}
	}
	if f.calls.Load() != 2 {
		t.Fatalf("%d scans, want 2: an error must not be served from the cache", f.calls.Load())
	}
	f.err = nil
	if _, _, cached, err := e.get(context.Background(), false, f.scan); err != nil || cached {
		t.Fatalf("recovery: err=%v cached=%v", err, cached)
	}
	if _, _, cached, _ := e.get(context.Background(), false, f.scan); !cached {
		t.Fatal("a good result was not cached after recovery")
	}
}

func TestCompactEstimateHandlerAddsCachedFields(t *testing.T) {
	f := &fakeScan{}
	a := &API{maintenance: &MaintenanceManager{metaURL: "redis://unused"}}
	a.compactEst.scanOverride = f.scan
	call := func(query string) map[string]any {
		t.Helper()
		rr := httptest.NewRecorder()
		a.handleCompactEstimate(rr, httptest.NewRequest(http.MethodGet, "/api/maintenance/compact-meta/estimate"+query, nil))
		if rr.Code != http.StatusOK {
			t.Fatalf("status %d %s", rr.Code, rr.Body)
		}
		var m map[string]any
		if err := json.Unmarshal(rr.Body.Bytes(), &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	first := call("")
	if first["cached"] != false || first["chunks_scanned"] != float64(1) {
		t.Fatalf("first = %v", first)
	}
	if _, err := time.Parse(time.RFC3339, first["cached_at"].(string)); err != nil {
		t.Fatalf("cached_at = %v: %v", first["cached_at"], err)
	}
	if second := call(""); second["cached"] != true || second["chunks_scanned"] != float64(1) || second["cached_at"] != first["cached_at"] {
		t.Fatalf("second = %v, want the cached first result", second)
	}
	if third := call("?refresh=1"); third["cached"] != false || third["chunks_scanned"] != float64(2) {
		t.Fatalf("refresh = %v", third)
	}
	if f.calls.Load() != 2 {
		t.Fatalf("%d scans, want 2", f.calls.Load())
	}
}
