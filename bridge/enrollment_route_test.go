package main

// Review 2 finding F3: the approved-step login check, and the enrollment
// request to the Manager, take the route the mount takes. With JuiceMount
// Link that is the Link node (in this process) or the volume owner's
// loopback Redis proxy, never plain macOS networking to the NAS address.

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/enrollclient"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
)

// The NAS as configured: TEST-NET-1, unreachable from macOS networking, so a
// check that dials it directly cannot pass.
const routeNASRedis = "redis://192.0.2.10:6379/1"
const routeNASManager = "http://192.0.2.10:30190"

// fakeLink stands in for the Link node's adaptive dialer: it maps the NAS
// address:port to a local listener and records what it was asked to dial.
type fakeLink struct {
	mu     sync.Mutex
	routes map[string]string
	dialed []string
}

func (f *fakeLink) dial(ctx context.Context, network, address string) (net.Conn, error) {
	f.mu.Lock()
	f.dialed = append(f.dialed, address)
	to, ok := f.routes[address]
	f.mu.Unlock()
	if !ok {
		return nil, errors.New("fake link: no route to " + address)
	}
	var d net.Dialer
	return d.DialContext(ctx, network, to)
}

func (f *fakeLink) sawDial(address string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, a := range f.dialed {
		if a == address {
			return true
		}
	}
	return false
}

func installFakeLink(t *testing.T, link *fakeLink) {
	t.Helper()
	old := inProcessLinkDial
	if link == nil {
		inProcessLinkDial = func() contextDial { return nil }
	} else {
		inProcessLinkDial = func() contextDial { return link.dial }
	}
	t.Cleanup(func() { inProcessLinkDial = old })
}

// refusingDoer is the operating-system Manager client; it must not be used
// when Link is the route.
type refusingDoer struct{ calls int }

func (r *refusingDoer) Do(*http.Request) (*http.Response, error) {
	r.calls++
	return nil, errors.New("macOS networking cannot reach the NAS")
}

func TestH8BEnrollThroughInProcessLink(t *testing.T) {
	stub := &stubManager{}
	mgr := httptest.NewServer(stub)
	defer mgr.Close()
	osClient := &refusingDoer{}
	old := enrollHTTPClient
	enrollHTTPClient = osClient
	t.Cleanup(func() { enrollHTTPClient = old })
	db := filepath.Join(t.TempDir(), "metadata.db")

	link := &fakeLink{routes: map[string]string{"192.0.2.10:30190": mgr.Listener.Addr().String()}}
	installFakeLink(t, link)

	// Enrollment request and poll go to the Manager through Link.
	out := runEnrollStepWithRedis(t, routeNASManager, db, routeNASRedis, enrollclient.State{})
	out = runEnrollStepWithRedis(t, routeNASManager, db, routeNASRedis, out.State)
	if out.Phase != enrollclient.Waiting {
		t.Fatalf("enroll through Link: phase %s %q", out.Phase, out.Message)
	}
	if osClient.calls != 0 || !link.sawDial("192.0.2.10:30190") {
		t.Fatalf("Manager request did not use Link (OS client calls %d, Link dials %v)", osClient.calls, link.dialed)
	}

	// Approved: the login check reaches the proxy through Link too.
	stub.mu.Lock()
	stub.approved = true
	stub.mu.Unlock()
	proxy := newFakeRESP(t, out.State.Principal, out.State.Secret)
	link.mu.Lock()
	link.routes["192.0.2.10:6379"] = proxy.ln.Addr().String()
	link.mu.Unlock()
	got := runEnrollStepWithRedis(t, routeNASManager, db, routeNASRedis, out.State)
	if got.Phase != enrollclient.Approved || !got.CredentialsLive {
		t.Fatalf("approved through Link: phase %s live=%v check=%q", got.Phase, got.CredentialsLive, got.CredentialCheck)
	}
	if !link.sawDial("192.0.2.10:6379") {
		t.Fatalf("the login check did not dial the NAS Redis through Link: %v", link.dialed)
	}
	proxy.mu.Lock()
	users := append([]string(nil), proxy.authUsers...)
	proxy.mu.Unlock()
	if len(users) == 0 || users[len(users)-1] != out.State.Principal {
		t.Fatalf("the check did not log in as the principal: %v", users)
	}
}

func TestH8BPrincipalLoginCheckThroughVolumeOwner(t *testing.T) {
	installFakeLink(t, nil)
	const principal, secret = "mac-4f1c2a9e7b3d", "principal-check-fixture-aaaaaaaaaaaaaaaaaaaaaa"
	ownerProxy := newFakeRESP(t, principal, secret) // the owner's loopback Redis proxy
	owner := &ownerFacade{
		claimed:         volumeOwnerReceipt{LinkEnabled: true, RedisURL: "redis://jmclient@" + ownerProxy.ln.Addr().String() + "/1"},
		logicalRedisURL: "redis://jmclient@192.0.2.10:6379/1",
	}
	globalMu.Lock()
	oldOwner := globalOwner
	globalOwner = owner
	globalMu.Unlock()
	t.Cleanup(func() { globalMu.Lock(); globalOwner = oldOwner; globalMu.Unlock() })

	if r := currentPrincipalLoginRoute(routeNASRedis); r.Name != "owner-link" || r.Addr != ownerProxy.ln.Addr().String() {
		t.Fatalf("route = %+v, want the owner's loopback proxy", r)
	}
	if ok, why := verifyPrincipalLogin(routeNASRedis, principal, secret); !ok {
		t.Fatalf("check through the owner's loopback proxy: %s", why)
	}
	// The check's endpoint is another server than the one the owner was
	// claimed for: the owner's proxy is not its route.
	if r := currentPrincipalLoginRoute("redis://192.0.2.99:6379/1"); r.Name != "system" {
		t.Fatalf("other endpoint route = %+v, want system", r)
	}
	// An owner without Link: the mount uses macOS networking, so does the check.
	owner.mu.Lock()
	owner.claimed.LinkEnabled = false
	owner.mu.Unlock()
	if r := currentPrincipalLoginRoute(routeNASRedis); r.Name != "system" {
		t.Fatalf("owner without Link route = %+v, want system", r)
	}
	// A receipt whose proxy is not on loopback is never used.
	owner.mu.Lock()
	owner.claimed.LinkEnabled = true
	owner.claimed.RedisURL = "redis://192.0.2.50:6379/1"
	owner.mu.Unlock()
	if r := currentPrincipalLoginRoute(routeNASRedis); r.Name != "system" {
		t.Fatalf("non-loopback receipt route = %+v, want system", r)
	}
}

// A TLS Redis address is never checked over the Link route in plaintext.
func TestH8BPrincipalLoginCheckRefusesTLSOverLink(t *testing.T) {
	link := &fakeLink{routes: map[string]string{}}
	ok, why := verifyPrincipalLoginVia(principalLoginRoute{Name: "link", Dial: link.dial}, "rediss://192.0.2.10:6379/1", "mac-4f1c2a9e7b3d", "x")
	if ok || !strings.Contains(why, "TLS") || len(link.dialed) != 0 {
		t.Fatalf("TLS over Link: ok=%v %q dials=%v", ok, why, link.dialed)
	}
}

// The serving process answers "enroll-verify" with the check over its own
// route (desktop archive: the app forwards the check here).
func TestH8BServingProcessAnswersEnrollVerify(t *testing.T) {
	const principal, secret = "mac-4f1c2a9e7b3d", "principal-check-fixture-aaaaaaaaaaaaaaaaaaaaaa"
	proxy := newFakeRESP(t, principal, secret)
	link := &fakeLink{routes: map[string]string{"192.0.2.10:6379": proxy.ln.Addr().String()}}
	installFakeLink(t, link)
	setServingRedisURL(t, "redis://legacyuser@192.0.2.10:6379/1")
	res := dispatchServingRequest(servicecontrol.Request{Version: 1, Build: version.Commit, Method: "enroll-verify",
		Strings: []string{routeNASRedis, principal, secret}})
	if res.Error != "" {
		t.Fatal(res.Error)
	}
	var out enrollVerifyResult
	if err := json.Unmarshal([]byte(res.Text), &out); err != nil {
		t.Fatal(err)
	}
	if !out.Live || out.Route != "link" || !link.sawDial("192.0.2.10:6379") {
		t.Fatalf("enroll-verify = %+v (dials %v)", out, link.dialed)
	}
	if strings.Contains(res.Text, secret) {
		t.Fatal("the enroll-verify answer carries the secret")
	}
}

func setServingRedisURL(t *testing.T, url string) {
	t.Helper()
	old := servingRedisURL.Load()
	if url == "" {
		servingRedisURL.Store(nil)
	} else {
		noteServingRedisURL(url)
	}
	t.Cleanup(func() { servingRedisURL.Store(old) })
}

// Review 3 finding 4: "enroll-verify" must not let the caller choose the
// target. The serving process checks only the endpoint it was started with,
// and only as a Mac principal; anything else is refused before any dial, so
// it cannot be used as a login or port oracle through its Link node.
func TestH8BEnrollVerifyRefusesCallerChosenTarget(t *testing.T) {
	victim := newFakeRESP(t, "someuser", "guess-1")
	mine := newFakeRESP(t, "mac-4f1c2a9e7b3d", "principal-check-fixture-aaaaaaaaaaaaaaaaaaaaaa")
	link := &fakeLink{routes: map[string]string{
		"10.66.77.88:7000": victim.ln.Addr().String(),
		"192.0.2.10:6379":  mine.ln.Addr().String(),
	}}
	installFakeLink(t, link)
	call := func(url, user, pass string) enrollVerifyResult {
		res := dispatchServingRequest(servicecontrol.Request{Version: 1, Build: version.Commit, Method: "enroll-verify",
			Strings: []string{url, user, pass}})
		var out enrollVerifyResult
		if err := json.Unmarshal([]byte(res.Text), &out); err != nil {
			t.Fatalf("%s %s: %v %q", url, user, err, res.Error)
		}
		return out
	}
	// Never started: nothing is checked.
	setServingRedisURL(t, "")
	if out := call(routeNASRedis, "mac-4f1c2a9e7b3d", "principal-check-fixture-aaaaaaaaaaaaaaaaaaaaaa"); out.Live || out.Route != "refused" || !out.NotStarted {
		t.Fatalf("no configured endpoint: %+v", out)
	}
	if out := call(routeNASRedis, "admin", "guess-1"); out.Live || out.Route != "refused" || out.NotStarted {
		t.Fatalf("no configured endpoint, not a Mac principal: %+v", out)
	}
	setServingRedisURL(t, routeNASRedis)
	for _, tc := range []struct{ url, user, pass string }{
		{"redis://10.66.77.88:7000/0", "someuser", "guess-1"},         // another target, not a Mac
		{"redis://10.66.77.88:7000/0", "mac-4f1c2a9e7b3d", "guess-1"}, // another target
		{"redis://10.66.77.99:22/0", "mac-4f1c2a9e7b3d", "x"},          // a port probe
		{routeNASRedis, "someuser", "guess-1"},                         // the right endpoint, not a Mac principal
		{routeNASRedis, "admin", "guess-1"},
	} {
		if out := call(tc.url, tc.user, tc.pass); out.Live || out.Route != "refused" || out.NotStarted || strings.Contains(out.Reason, tc.pass) {
			t.Fatalf("%s as %s: %+v", tc.url, tc.user, out)
		}
	}
	if len(link.dialed) != 0 {
		t.Fatalf("refused checks dialled %v", link.dialed)
	}
	// The configured endpoint as a Mac principal is checked.
	if out := call("redis://192.0.2.10:6379/1", "mac-4f1c2a9e7b3d", "principal-check-fixture-aaaaaaaaaaaaaaaaaaaaaa"); !out.Live || out.Route != "link" {
		t.Fatalf("own endpoint: %+v", out)
	}
}

// stubServingProcess makes fn the serving process at the far end of
// control.sock and records each request it receives.
func stubServingProcess(t *testing.T, fn func(servicecontrol.Request) (servicecontrol.Response, error)) *[]servicecontrol.Request {
	t.Helper()
	var mu sync.Mutex
	got := &[]servicecontrol.Request{}
	oldCall, oldPath := callServingProcess, servingSocketPath
	callServingProcess = func(_ context.Context, _ string, req servicecontrol.Request) (servicecontrol.Response, error) {
		mu.Lock()
		*got = append(*got, req)
		mu.Unlock()
		return fn(req)
	}
	servingSocketPath = func() (string, error) { return "/private/fixture/control.sock", nil }
	t.Cleanup(func() { callServingProcess, servingSocketPath = oldCall, oldPath })
	return got
}

// servedByThisProcess answers control.sock with this process's real
// serving-side dispatch.
func servedByThisProcess(req servicecontrol.Request) (servicecontrol.Response, error) {
	return dispatchServingRequest(req), nil
}

func (f *fakeRESP) auths() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.authUsers...)
}

// Bug 2026-12-16 #2: first enrollment on a Mac whose JuiceMount service runs
// (LaunchAgent loaded) but was never started. Start needs the approved login;
// the service could not check the login until Start had run. It answered
// "refused", the app took that as the check's result, and the Mac stayed
// stuck. The service now marks that refusal NotStarted and the app checks
// over macOS networking itself.
func TestVerifyPrincipalUnstartedServingProcessFallsBackToApp(t *testing.T) {
	installFakeLink(t, nil)
	setServingRedisURL(t, "")
	const principal, secret = "mac-4f1c2a9e7b3d", "principal-check-fixture-aaaaaaaaaaaaaaaaaaaaaa"
	direct := newFakeRESP(t, principal, secret)
	got := stubServingProcess(t, servedByThisProcess)
	ok, why := verifyPrincipalLoginDesktop("redis://"+direct.ln.Addr().String()+"/1", principal, secret)
	if !ok {
		t.Fatalf("unstarted serving process: the app did not check itself: %q", why)
	}
	if len(*got) != 1 || (*got)[0].Method != "enroll-verify" {
		t.Fatalf("serving process requests = %+v", *got)
	}
	if a := direct.auths(); len(a) != 1 || a[0] != principal {
		t.Fatalf("direct check AUTH users = %v", a)
	}
	// A wrong secret is still a failed check, by the app's route.
	if ok, _ := verifyPrincipalLoginDesktop("redis://"+direct.ln.Addr().String()+"/1", principal, "wrong"); ok {
		t.Fatal("wrong secret accepted by the fallback check")
	}
}

// Review 3 finding 4 still holds: a started serving process with another
// Redis endpoint refuses, and the app does not check by another route.
func TestVerifyPrincipalStartedServingProcessOtherEndpointRefuses(t *testing.T) {
	installFakeLink(t, nil)
	const principal, secret = "mac-4f1c2a9e7b3d", "principal-check-fixture-aaaaaaaaaaaaaaaaaaaaaa"
	direct := newFakeRESP(t, principal, secret)
	setServingRedisURL(t, routeNASRedis)
	stubServingProcess(t, servedByThisProcess)
	ok, why := verifyPrincipalLoginDesktop("redis://"+direct.ln.Addr().String()+"/1", principal, secret)
	if ok || !strings.Contains(why, "not the one the JuiceMount service runs with") {
		t.Fatalf("other endpoint: ok=%v %q", ok, why)
	}
	// Unstarted, but not a Mac principal: refused, no fallback.
	setServingRedisURL(t, "")
	ok, why = verifyPrincipalLoginDesktop("redis://"+direct.ln.Addr().String()+"/1", "admin", secret)
	if ok || !strings.Contains(why, "only checks a Mac principal") {
		t.Fatalf("non-Mac principal: ok=%v %q", ok, why)
	}
	if a := direct.auths(); len(a) != 0 {
		t.Fatalf("refused checks were repeated by the app: %v", a)
	}
}

// Once the request was sent, a lost, late or unreadable answer, or a check
// that ran and failed, is the result: no second check by another route. A
// NotStarted mark on anything but a plain refusal for a Mac principal is
// ignored.
func TestVerifyPrincipalNoFallbackAfterSendOrCheck(t *testing.T) {
	installFakeLink(t, nil)
	setServingRedisURL(t, "")
	const principal, secret = "mac-4f1c2a9e7b3d", "principal-check-fixture-aaaaaaaaaaaaaaaaaaaaaa"
	direct := newFakeRESP(t, principal, secret)
	url := "redis://" + direct.ln.Addr().String() + "/1"
	for _, tc := range []struct {
		name      string
		principal string
		reply     func(servicecontrol.Request) (servicecontrol.Response, error)
	}{
		{"deadline", principal, func(servicecontrol.Request) (servicecontrol.Response, error) {
			return servicecontrol.Response{}, context.DeadlineExceeded
		}},
		{"lost reply", principal, func(servicecontrol.Request) (servicecontrol.Response, error) {
			return servicecontrol.Response{}, &net.OpError{Op: "read", Net: "unix", Err: errors.New("i/o timeout")}
		}},
		{"transport error", principal, func(servicecontrol.Request) (servicecontrol.Response, error) {
			return servicecontrol.Response{}, errors.New("service control response version mismatch")
		}},
		{"error answer", principal, func(servicecontrol.Request) (servicecontrol.Response, error) {
			return servicecontrol.Response{Version: 1, Error: "busy"}, nil
		}},
		{"unreadable", principal, func(servicecontrol.Request) (servicecontrol.Response, error) {
			return servicecontrol.Response{Version: 1, Text: "{"}, nil
		}},
		{"checked, not live", principal, func(servicecontrol.Request) (servicecontrol.Response, error) {
			return servicecontrol.Response{Version: 1, Text: `{"live":false,"route":"link","reason":"login refused"}`}, nil
		}},
		{"old serving process, unstarted", principal, func(servicecontrol.Request) (servicecontrol.Response, error) {
			return servicecontrol.Response{Version: 1, Text: `{"live":false,"route":"refused","reason":"not started"}`}, nil
		}},
		{"not-started mark on a checked route", principal, func(servicecontrol.Request) (servicecontrol.Response, error) {
			return servicecontrol.Response{Version: 1, Text: `{"live":false,"route":"link","not_started":true}`}, nil
		}},
		{"not-started mark for a non-Mac principal", "admin", func(servicecontrol.Request) (servicecontrol.Response, error) {
			return servicecontrol.Response{Version: 1, Text: `{"live":false,"route":"refused","not_started":true}`}, nil
		}},
	} {
		stubServingProcess(t, tc.reply)
		if ok, why := verifyPrincipalLoginDesktop(url, tc.principal, secret); ok {
			t.Fatalf("%s: accepted (%q)", tc.name, why)
		}
	}
	if a := direct.auths(); len(a) != 0 {
		t.Fatalf("the app checked by another route after the request was sent: %v", a)
	}
}

// A started serving process checks over its own route, as before, and the
// app does not check again.
func TestVerifyPrincipalStartedServingProcessChecksViaService(t *testing.T) {
	const principal, secret = "mac-4f1c2a9e7b3d", "principal-check-fixture-aaaaaaaaaaaaaaaaaaaaaa"
	proxy := newFakeRESP(t, principal, secret)
	link := &fakeLink{routes: map[string]string{"192.0.2.10:6379": proxy.ln.Addr().String()}}
	installFakeLink(t, link)
	setServingRedisURL(t, "redis://legacyuser@192.0.2.10:6379/1")
	var replies []enrollVerifyResult
	got := stubServingProcess(t, func(req servicecontrol.Request) (servicecontrol.Response, error) {
		res := dispatchServingRequest(req)
		var out enrollVerifyResult
		_ = json.Unmarshal([]byte(res.Text), &out)
		replies = append(replies, out)
		return res, nil
	})
	start := time.Now()
	if ok, why := verifyPrincipalLoginDesktop(routeNASRedis, principal, secret); !ok {
		t.Fatalf("started serving process: %q", why)
	}
	if len(*got) != 1 || len(replies) != 1 || !replies[0].Live || replies[0].Route != "link" || replies[0].NotStarted {
		t.Fatalf("serving process requests %d, replies %+v", len(*got), replies)
	}
	if a := proxy.auths(); len(a) != 1 || !link.sawDial("192.0.2.10:6379") {
		t.Fatalf("checks through the serving route = %v (dials %v)", a, link.dialed)
	}
	if d := time.Since(start); d > enrollVerifyDeadline {
		t.Fatalf("check took %v", d)
	}
}
