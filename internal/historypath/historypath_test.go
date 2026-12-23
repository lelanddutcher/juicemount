package historypath

import (
	"strings"
	"testing"
)

func TestFormerName(t *testing.T) {
	for _, name := range []string{"shot.png", "caf\xe9.prproj", "1/2 no"[2:], " a b "} {
		if f, n, ok := ParseFormerName(FormerName(42, name)); !ok || f != 42 || n != name {
			t.Errorf("%q: %d %q %v", name, f, n, ok)
		}
	}
	for _, bad := range []string{"", "42", "42/", "/x", "0/x", "042/x", "+42/x", "-1/x", "42/a/b", "42/..", "42/.", "42/a\x00", "x/y", " 42/x",
		"99999999999999999999/x", "42/" + strings.Repeat("n", 256)} {
		if f, n, ok := ParseFormerName([]byte(bad)); ok {
			t.Errorf("%q is accepted: %d %q", bad, f, n)
		}
	}
}
