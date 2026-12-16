package unmountd

import (
	"strings"
	"testing"
	"time"
)

func TestTokenCarriedNFS(t *testing.T) {
	accepted := []struct {
		name     string
		fromName string
	}{
		{"legacy-ipv4", "127.0.0.1:/jm-" + testToken},
		{"legacy-ipv6", "[::1]:/jm-" + testToken},
		{"legacy-localhost", "localhost:/jm-" + testToken},
		{"named-hyphen", "127.0.0.1:/jm-" + testToken + "/zpool-dev"},
		{"named-space", "127.0.0.1:/jm-" + testToken + "/Studio Media"},
		{"named-cafe-nfc", "127.0.0.1:/jm-" + testToken + "/Caf\u00e9"},
		{"named-cafe-nfd", "127.0.0.1:/jm-" + testToken + "/Cafe\u0301"},
		{"named-ipv6", "[::1]:/jm-" + testToken + "/Studio Media"},
		{"named-max-64", "127.0.0.1:/jm-" + testToken + "/" + strings.Repeat("a", 64)},
	}
	for _, tc := range accepted {
		t.Run("accept-"+tc.name, func(t *testing.T) {
			if !tokenCarried(TypeNFS, testToken, 0, testPath, tc.fromName) {
				t.Fatalf("tokenCarried(%q) = false, want true", tc.fromName)
			}
		})
	}

	rejected := []struct {
		name     string
		token    string
		fromName string
	}{
		{"spoofed-other-prefix-token-as-segment", testToken, "127.0.0.1:/jm-" + otherToken + "/" + testToken},
		{"spoofed-embedded-colon-slash", testToken, "127.0.0.1:/jm-" + otherToken + "/x:/jm-" + testToken},
		{"spoofed-non-jm-prefix", testToken, "127.0.0.1:/other:/jm-" + testToken},
		{"empty-host-legacy", testToken, ":/jm-" + testToken},
		{"empty-host-named", testToken, ":/jm-" + testToken + "/zpool-dev"},
		{"host-with-slash", testToken, "evil/host:/jm-" + testToken},
		{"host-with-space", testToken, "evil host:/jm-" + testToken},
		{"trailing-slash", testToken, "127.0.0.1:/jm-" + testToken + "/"},
		{"extra-slash", testToken, "127.0.0.1:/jm-" + testToken + "/a/b"},
		{"double-slash", testToken, "127.0.0.1:/jm-" + testToken + "//zpool"},
		{"named-trailing-slash", testToken, "127.0.0.1:/jm-" + testToken + "/zpool/"},
		{"dot", testToken, "127.0.0.1:/jm-" + testToken + "/."},
		{"dotdot", testToken, "127.0.0.1:/jm-" + testToken + "/.."},
		{"traversal", testToken, "127.0.0.1:/jm-" + testToken + "/../etc"},
		{"backslash", testToken, "127.0.0.1:/jm-" + testToken + `/a\b`},
		{"colon", testToken, "127.0.0.1:/jm-" + testToken + "/Edit:2026"},
		{"comma", testToken, "127.0.0.1:/jm-" + testToken + "/a,b"},
		{"semicolon", testToken, "127.0.0.1:/jm-" + testToken + "/a;b"},
		{"at", testToken, "127.0.0.1:/jm-" + testToken + "/a@b"},
		{"percent", testToken, "127.0.0.1:/jm-" + testToken + "/a%20b"},
		{"bidi-rlo", testToken, "127.0.0.1:/jm-" + testToken + "/\u202Eevil"},
		{"zwsp", testToken, "127.0.0.1:/jm-" + testToken + "/\u200B"},
		{"line-separator", testToken, "127.0.0.1:/jm-" + testToken + "/a\u2028b"},
		{"paragraph-separator", testToken, "127.0.0.1:/jm-" + testToken + "/a\u2029b"},
		{"nbsp", testToken, "127.0.0.1:/jm-" + testToken + "/a\u00a0b"},
		{"standalone-combining-mark", testToken, "127.0.0.1:/jm-" + testToken + "/\u0301abc"},
		{"nul", testToken, "127.0.0.1:/jm-" + testToken + "/a\x00b"},
		{"newline", testToken, "127.0.0.1:/jm-" + testToken + "/a\nb"},
		{"carriage-return", testToken, "127.0.0.1:/jm-" + testToken + "/a\rb"},
		{"tab", testToken, "127.0.0.1:/jm-" + testToken + "/a\tb"},
		{"del", testToken, "127.0.0.1:/jm-" + testToken + "/a\x7fb"},
		{"whitespace-only", testToken, "127.0.0.1:/jm-" + testToken + "/   "},
		{"leading-space", testToken, "127.0.0.1:/jm-" + testToken + "/ lead"},
		{"trailing-space", testToken, "127.0.0.1:/jm-" + testToken + "/trail "},
		{"overlong-65", testToken, "127.0.0.1:/jm-" + testToken + "/" + strings.Repeat("a", 65)},
		{"invalid-utf8", testToken, "127.0.0.1:/jm-" + testToken + "/bad\xffname"},
		{"suffix-no-slash", testToken, "127.0.0.1:/jm-" + testToken + "x"},
		{"different-token", otherToken, "127.0.0.1:/jm-" + testToken + "/zpool-dev"},
		{"invalid-zero-token", strings.Repeat("0", 32), "127.0.0.1:/jm-" + strings.Repeat("0", 32) + "/zpool-dev"},
		{"invalid-short-token", testToken[:31], "127.0.0.1:/jm-" + testToken[:31] + "/zpool-dev"},
	}
	for _, tc := range rejected {
		t.Run("reject-"+tc.name, func(t *testing.T) {
			if tokenCarried(TypeNFS, tc.token, 0, testPath, tc.fromName) {
				t.Fatalf("tokenCarried(%q, %q) = true, want false", tc.token, tc.fromName)
			}
		})
	}
}

func TestNamedNFSExportReceiptAndVerify(t *testing.T) {
	namedSource := "127.0.0.1:/jm-" + testToken + "/Studio Media"
	namedEntry := Entry{
		FSID:        ourFSID,
		Owner:       testUID,
		Type:        "nfs",
		MntOnName:   "/Volumes/Studio Media",
		MntFromName: namedSource,
	}
	k := newFake(rootEntry(), namedEntry)
	svc, _ := newTestService(t, k, nil)

	req := RegisterRequest{
		OpID:        "op-named",
		Type:        TypeNFS,
		FSID:        ourFSID,
		Token:       testToken,
		MntOnName:   namedEntry.MntOnName,
		MntFromName: namedSource,
	}
	r := mustRegister(t, svc, req)

	// Host prefix or display segment changes on the live mount must be refused.
	for _, tc := range []struct {
		name     string
		fromName string
	}{
		{"changed-host", "10.0.0.1:/jm-" + testToken + "/Studio Media"},
		{"changed-segment", "127.0.0.1:/jm-" + testToken + "/Other"},
		{"stripped-segment", "127.0.0.1:/jm-" + testToken},
	} {
		t.Run("refuse-"+tc.name, func(t *testing.T) {
			altered := namedEntry
			altered.MntFromName = tc.fromName
			snap := Snapshot{Boot: testBoot, Entries: []Entry{rootEntry(), altered}}
			if v := Verify(r, service(), snap); v.Kind != VerdictRefused {
				t.Fatalf("Verify(%s) = %s, want refused", tc.name, v.Kind)
			}
		})
	}

	out, err := retire(t, svc, "op-named", RetireRequest{Liveness: LivenessAlive}, 2*time.Second)
	if err != nil || out.State != StateRetired {
		t.Fatalf("retire named NFS export: out=%+v err=%v, want RETIRED", out, err)
	}
}
