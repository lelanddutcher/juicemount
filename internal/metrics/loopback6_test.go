package metrics

import (
	"net"
	"testing"
)

// The service answers at the address it was given and at no other. It once also
// took ::1 when it could get it; when another user had it, clients of ::1 were
// talking to that user.
func TestServerListensOnlyAtItsAddress(t *testing.T) {
	if !hasIPv6Loopback(t) {
		t.Skip("no IPv6 loopback on this machine")
	}
	s := NewServer("127.0.0.1:0", nil)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	_, port, err := net.SplitHostPort(s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp6", net.JoinHostPort("::1", port))
	if err != nil {
		t.Fatalf("the service took ::1 as well: %v", err)
	}
	_ = l.Close()
}

func TestLoopbackHostRequiresIPLiteral(t *testing.T) {
	for host, want := range map[string]bool{
		"127.0.0.1": true, "127.0.0.2": true, "::1": true,
		"localhost": false, "0.0.0.0": false, "192.168.0.60": false,
		"::": false, "fe80::1%lo0": false, "::ffff:127.0.0.1": false, "": false,
	} {
		if got := isLoopbackHost(host); got != want {
			t.Errorf("isLoopbackHost(%q) = %v, want %v — a non-loopback bind must not "+
				"gain an extra listener", host, got, want)
		}
	}
}

func TestServerRejectsNonLoopbackListenAddressBeforeBind(t *testing.T) {
	for _, addr := range []string{
		"", ":0", "0.0.0.0:0", "[::]:0", "192.168.0.60:0",
		"localhost:0", "example.test:0", "127.0.0.1", "127.0.0.1:http",
		"127.0.0.1:-1", "127.0.0.1:65536", "[fe80::1%lo0]:0",
		"[::ffff:127.0.0.1]:0",
	} {
		t.Run(addr, func(t *testing.T) {
			s := NewServer(addr, nil)
			if err := s.Start(); err == nil {
				s.Stop()
				t.Fatal("non-loopback or malformed address accepted")
			}
			if s.listener != nil {
				t.Fatal("listener opened before address validation")
			}
		})
	}
}

func TestServerAcceptsExplicitLoopbackLiterals(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:0", "[::1]:0"} {
		t.Run(addr, func(t *testing.T) {
			s := NewServer(addr, nil)
			if err := s.Start(); err != nil {
				if addr == "[::1]:0" && !hasIPv6Loopback(t) {
					t.Skip("no IPv6 loopback on this machine")
				}
				t.Fatalf("loopback bind rejected: %v", err)
			}
			defer s.Stop()
			if !s.listener.Addr().(*net.TCPAddr).IP.IsLoopback() {
				t.Fatalf("bound outside loopback: %s", s.Addr())
			}
		})
	}
}

func hasIPv6Loopback(t *testing.T) bool {
	t.Helper()
	l, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		return false
	}
	_ = l.Close()
	return true
}
