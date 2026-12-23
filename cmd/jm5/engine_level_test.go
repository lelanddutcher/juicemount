package main

import (
	"strings"
	"testing"
)

func TestResolveJMEngineConfig(t *testing.T) {
	cases := []struct {
		raw        string
		wantLevel  string
		wantShadow bool
	}{
		{"", "", false},
		{"fuse", "fuse", false},
		{"shadow", "shadow", true},
		{"reads", "reads", false},
		{" CONTROL ", "control", false},
		{"meta", "meta", false},
		{" META ", "meta", false},
		{"writes", "writes", false},
		{" WRITES ", "writes", false},
		{"direct", "direct", false},
		{" DIRECT ", "direct", false},
	}
	for _, tc := range cases {
		lvl, sh, err := resolveJMEngineConfig(tc.raw, false)
		if err != nil || lvl != tc.wantLevel || sh != tc.wantShadow {
			t.Errorf("resolveJMEngineConfig(%q) = (%q, %v, %v), want (%q, %v)", tc.raw, lvl, sh, err, tc.wantLevel, tc.wantShadow)
		}
	}
	for _, tc := range []struct {
		raw    string
		noFUSE bool
		reason string
	}{{"bogus", false, `unknown engine level "bogus"`}, {"reads", true, "--no-fuse"}, {"writes", true, "--no-fuse"}} {
		if lvl, _, err := resolveJMEngineConfig(tc.raw, tc.noFUSE); err == nil || !strings.Contains(err.Error(), tc.reason) {
			t.Errorf("resolveJMEngineConfig(%q, noFUSE %v) = %q, %v; want a refusal naming %q", tc.raw, tc.noFUSE, lvl, err, tc.reason)
		}
	}
	for _, raw := range []string{"fuse", "shadow", "direct"} {
		if _, _, err := resolveJMEngineConfig(raw, true); err != nil {
			t.Errorf("%s with --no-fuse: %v", raw, err)
		}
	}
}
