package enginehost

import (
	"strings"
	"testing"
)

func TestParseLevelWiredReadsAndControl(t *testing.T) {
	for in, want := range map[string]Level{
		"":          LevelFUSE,
		"fuse":      LevelFUSE,
		" FUSE ":    LevelFUSE,
		"shadow":    LevelShadow,
		"reads":     LevelReads,
		" READS ":   LevelReads,
		"control":   LevelControl,
		" CONTROL ": LevelControl,
		"meta":      LevelMeta,
		" META ":    LevelMeta,
		"writes":    LevelWrites,
		" WRITES ":  LevelWrites,
	} {
		got, err := ParseLevel(in)
		if err != nil || got != want {
			t.Fatalf("ParseLevel(%q) = %v, %v; want %v, nil", in, got, err, want)
		}
	}

	for _, bad := range []string{"direct", "unknown"} {
		got, err := ParseLevel(bad)
		if err == nil || got != LevelFUSE {
			t.Fatalf("ParseLevel(%q) = %v, %v; want LevelFUSE and error", bad, got, err)
		}
		if !strings.Contains(err.Error(), "writes") {
			t.Fatalf("ParseLevel(%q) error = %q; want hint listing writes", bad, err)
		}
	}

	if got, err := ParseLevelWithWrites("writes"); err != nil || got != LevelWrites {
		t.Fatalf("ParseLevelWithWrites(\"writes\") = %v, %v; want LevelWrites", got, err)
	}
	if got, err := ParseLevelWithMeta("meta"); err != nil || got != LevelMeta {
		t.Fatalf("ParseLevelWithMeta(\"meta\") = %v, %v; want LevelMeta", got, err)
	}
	if got, err := ParseLevelWithControl("control"); err != nil || got != LevelControl {
		t.Fatalf("ParseLevelWithControl(\"control\") = %v, %v; want LevelControl", got, err)
	}
	if got, err := ParseLevelWithReads("reads"); err != nil || got != LevelReads {
		t.Fatalf("ParseLevelWithReads(\"reads\") = %v, %v; want LevelReads", got, err)
	}
}
