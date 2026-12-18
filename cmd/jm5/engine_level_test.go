package main

import "testing"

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
		{"bogus", "fuse", false},
	}
	for _, tc := range cases {
		lvl, sh := resolveJMEngineConfig(tc.raw)
		if lvl != tc.wantLevel || sh != tc.wantShadow {
			t.Errorf("resolveJMEngineConfig(%q) = (%q, %v), want (%q, %v)", tc.raw, lvl, sh, tc.wantLevel, tc.wantShadow)
		}
	}
}
