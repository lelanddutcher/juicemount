package nfsexport

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestSanitizeNameAndValidSegment(t *testing.T) {
	cases := []struct {
		name      string
		raw       string
		wantSan   string
		wantValid bool
	}{
		{"hyphen", "zpool-dev", "zpool-dev", true},
		{"space", "Studio Media", "Studio Media", true},
		{"trimmed-space", "  Studio Media  ", "Studio Media", false},
		{"dots-underscores", "v1.2_backup", "v1.2_backup", true},
		{"cafe-nfc", "Caf\u00e9", "Caf\u00e9", true},
		{"cafe-nfd", "Cafe\u0301", "Cafe\u0301", true},
		{"colon-separator", "Edit:2026", "Edit-2026", false},
		{"comma-separator", "a,b", "a-b", false},
		{"semicolon-separator", "a;b", "a-b", false},
		{"at-separator", "a@b", "a-b", false},
		{"percent-separator", "a%20b", "a-20b", false},
		{"bidi-rlo", "\u202Eevil", "evil", false},
		{"zwsp-only", "\u200B", "", false},
		{"line-separator", "a\u2028b", "a-b", false},
		{"paragraph-separator", "a\u2029b", "a-b", false},
		{"nbsp", "a\u00a0b", "a-b", false},
		{"standalone-combining-mark", "\u0301abc", "abc", false},
		{"slashes-only", "///", "", false},
		{"dot", ".", "", false},
		{"dotdot", "..", "", false},
		{"traversal", "../etc", "etc", false},
		{"slash", "a/b", "a-b", false},
		{"backslash", `a\b`, "a-b", false},
		{"nul", "vol\x00name", "vol-name", false},
		{"newline", "vol\nname", "vol-name", false},
		{"del", "vol\x7fname", "vol-name", false},
		{"invalid-utf8", "bad\xffname", "", false},
		{"whitespace-only", "   ", "", false},
		{"overlong-ascii", strings.Repeat("a", 80), strings.Repeat("a", 64), false},
		{"overlong-nfc-boundary", strings.Repeat("a", 63) + "\u00e9", strings.Repeat("a", 63), false},
		{"overlong-nfd-boundary", strings.Repeat("a", 63) + "e\u0301", strings.Repeat("a", 63), false},
		{"exact-64-nfd", strings.Repeat("a", 61) + "e\u0301", strings.Repeat("a", 61) + "e\u0301", true},
		{"overlong-trims-edge-space", strings.Repeat("a", 60) + "    extra", strings.Repeat("a", 60), false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if gotValid := ValidSegment(tc.raw); gotValid != tc.wantValid {
				t.Errorf("ValidSegment(%q) = %v, want %v", tc.raw, gotValid, tc.wantValid)
			}
			gotSan := SanitizeName(tc.raw)
			if gotSan != tc.wantSan {
				t.Errorf("SanitizeName(%q) = %q, want %q", tc.raw, gotSan, tc.wantSan)
			}
			if gotSan != "" {
				if !ValidSegment(gotSan) {
					t.Errorf("SanitizeName(%q) = %q failed ValidSegment", tc.raw, gotSan)
				}
				if !utf8.ValidString(gotSan) || len(gotSan) > MaxSegmentBytes {
					t.Errorf("SanitizeName(%q) = %q violated UTF-8 or byte cap", tc.raw, gotSan)
				}
				if SanitizeName(gotSan) != gotSan {
					t.Errorf("SanitizeName not idempotent on %q -> %q", gotSan, SanitizeName(gotSan))
				}
			}
		})
	}
}
