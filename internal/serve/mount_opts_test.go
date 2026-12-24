package serve

import (
	"strings"
	"testing"
)

func TestNFSMountOptsReadaheadEnvAndHelper(t *testing.T) {
	t.Setenv("JM_NFS_ACREG", "")
	t.Setenv("JM_NFS_ACDIR", "")
	t.Setenv("JM_NFS_LEGACY_ACTIMEO", "")

	for _, tc := range []struct {
		name string
		env  string
		want string
	}{
		{"default", "", "readahead=2,"},
		{"valid-zero", "0", "readahead=0,"},
		{"valid-4", " 4 ", "readahead=4,"},
		{"valid-16", "16", "readahead=16,"},
		{"clamps-above-16", "32", "readahead=16,"},
		{"invalid-negative", "-1", "readahead=2,"},
		{"invalid-nonint", "abc", "readahead=2,"},
		{"invalid-injection", "4,soft", "readahead=2,"},
		{"invalid-float", "4.5", "readahead=2,"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("JM_NFS_READAHEAD", tc.env)
			opts := NFSMountOpts("12049")
			if !strings.Contains(opts, tc.want) {
				t.Fatalf("NFSMountOpts with JM_NFS_READAHEAD=%q = %s, want %q", tc.env, opts, tc.want)
			}
			if strings.Contains(opts, "soft") {
				t.Fatalf("injection leaked into opts: %s", opts)
			}
		})
	}

	if got := NFSMountOptsWithReadahead("11049", 4); !strings.Contains(got, "readahead=4,") {
		t.Fatalf("NFSMountOptsWithReadahead(4) = %s, want readahead=4", got)
	}
	if got := NFSMountOptsWithReadahead("11049", -5); !strings.Contains(got, "readahead=0,") {
		t.Fatalf("NFSMountOptsWithReadahead(-5) = %s, want readahead=0", got)
	}
	if got := NFSMountOptsWithReadahead("11049", 64); !strings.Contains(got, "readahead=16,") {
		t.Fatalf("NFSMountOptsWithReadahead(64) = %s, want readahead=16", got)
	}
}

func TestNFSMountOptsDeadTimeout(t *testing.T) {
	for env, want := range map[string]string{
		"":         ",deadtimeout=300",
		"0":        "",
		" 600 ":    ",deadtimeout=600",
		"45":       ",deadtimeout=300", // too short: a busy Mac would lose its volume
		"3601":     ",deadtimeout=300",
		"300,soft": ",deadtimeout=300",
	} {
		t.Setenv("JM_NFS_DEADTIMEOUT", env)
		opts := NFSMountOpts("12049")
		if want == "" && strings.Contains(opts, "deadtimeout") || !strings.HasSuffix(opts, ",tcp"+want) {
			t.Errorf("JM_NFS_DEADTIMEOUT=%q: %s, want the end %q", env, opts, want)
		}
	}
}
